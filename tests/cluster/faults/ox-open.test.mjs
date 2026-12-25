import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { oxFirstTerm, oxPosition } from './ox.mjs';
import { oxOpen, oxDrainPartner } from './ox-open.mjs';

// The process test only exercises framing, holds and teardown. The bucket
// case runs the native worker against an independently provisioned store.
const database = { namespaceId: 'ns', objectId: 'object', number: 0 };
const work = { database, requestId: 'one' };
const bucket = { port: 1, name: 'ox-disposable', format: '2', clusterId: 'expected',
  accessKey: 'fixture-only', secretKey: 'never-in-trace' };

async function fixture(t, mode = 'open') {
  const directory = await mkdtemp(join(tmpdir(), 'open-worker-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  const worker = join(directory, 'worker.mjs');
  await writeFile(worker, `#!/usr/bin/env node
import { createInterface } from 'node:readline';
import assert from 'node:assert/strict';
const lines = createInterface({input:process.stdin})[Symbol.asyncIterator]();
const input = [];
while (input.length < 11) input.push((await lines.next()).value);
const mode = ${JSON.stringify(mode)};
let index = 0;
const ops = ['first-open', 'cut-before', 'cut-after', 'cut-answer', 'read', 'serve'];
if (['pages', 'incomplete', 'repeated', 'foreign-page'].includes(mode)) ops.splice(1, 0, 'listing', 'listing');
if (mode === 'early') ops.splice(4, 0, 'commit');
if (mode === 'unanswered') ops.splice(3, 1);
if (mode === 'paired') assert.equal(input[10], 'paired');
if (['guarded', 'paired', 'orphan'].includes(input[10])) ops.push('admission-before', 'admission-granted', 'admission-live', 'local-commit');
if (input[10] !== 'open') ops.push('commit', 'confirmed', 'small-log-before', 'small-log-after');
if (input[10] === 'orphan') ops.splice(-3, 3, 'flush', 'partner-send', 'partner-flush', 'partner-ack', 'confirmed');
if (input[10] === 'partner-drain') {
  ops.splice(0, ops.length, 'partner-recovered', 'partner-hint-before', 'partner-hint-after',
    'partner-log-before', 'partner-log-after', 'partner-settled');
  if (mode === 'order') ops.splice(1, 2);
  if (mode === 'short') ops.pop();
}
if (mode === 'missing') ops.pop();
for (const operation of ops) {
  const receiptId = String(++index);
  const detail = {instance:input[8],term:input[9],key:'cut',through:'3',etag:'"exact"',offset:'7',size:'19'};
  if (operation === 'listing') {
    detail.offset = detail.size = '0';
    detail.storePage = {requestCursor: index === 2 ? '' : mode === 'foreign-page' ? 'other' : 'cursor-A',
      nextToken: index === 2 || mode === 'repeated' ? 'cursor-A' : mode === 'incomplete' ? 'cursor-B' : '',
      count: 0, firstKey: '', lastKey: '', success: true};
  }
  if (input[10] === 'partner-drain') {
    Object.assign(detail, {pageSize:4096, preChecksum:'9', postChecksum:'11'});
    if (index === 5 && mode === 'key') detail.key = 'wrong';
    if (index === 6 && mode === 'checksum') detail.postChecksum = '12';
  }
  if (index > 6 && ['guarded', 'paired', 'orphan'].includes(input[10])) {
    detail.walOpen = mode === 'stale' && operation === 'admission-live' ? '1' : '18446744073709551614';
    detail.walSequence = mode === 'replaced' && operation === 'confirmed' ? '8' : '7';
  }
  if (index === 3 && mode === 'late') detail.instance = 'old';
  if (index === 3 && mode === 'term') detail.term = '1';
  if (index === 3 && mode === 'other') detail.key = 'other';
  if (operation === 'commit' || (input[10] === 'orphan' &&
      ['flush', 'partner-send', 'partner-flush', 'partner-ack', 'confirmed'].includes(operation))) {
    Object.assign(detail, {preChecksum:'1', postChecksum:'2', pageSize:4096});
  }
  console.log(JSON.stringify({operation,receiptId:mode === 'repeat' && index === 3 ? '2':receiptId,detail}));
  const reply = await lines.next();
  if (reply.done) process.exit(1);
  assert.equal(reply.value,receiptId);
}
process.exit(0);
`, { mode: 0o700 });
  return { worker, options: { ...work, bucket, node: 'owner', attempt: 1,
    instance: 'live', term: 0xffffffffn, directory } };
}

test('an isolated worker waits for the exact receipt and keeps ranges scoped to the open', async t => {
  const { worker, options } = await fixture(t);
  await withBarriers('pipe', async b => {
    const position = oxPosition(work);
    const hold = b.hold(b.step('owner', 'cut-after', position, 1));
    const open = oxOpen(worker, b, options);
    assert.equal((await Promise.race([hold.reached, open])).start, 3n);
    assert.ok(!b.events.some(e => e.step.operation === 'cut-answer'));
    hold.release();
    await open;
    const rows = b.events.filter(e => e.action === 'reach');
    assert.deepEqual(rows.map(e => e.step.operation), ['first-open', 'cut-before', 'cut-after', 'cut-answer', 'read', 'serve']);
    const range = rows[4];
    assert.notEqual(range.step.position, position);
    assert.equal(range.detail.parent, position);
    assert.equal(range.detail.openAttempt, 1);
    assert.deepEqual([range.detail.begin, range.detail.end], [7, 26]);
    assert.equal(rows.at(-1).detail.term, options.term);
    for (const row of rows) {
      assert.ok(!Object.values(row.detail).includes(bucket.secretKey));
    }
  });
});

test('a stale, repeated or incomplete exchange cannot resume a first open', async t => {
  for (const mode of ['late', 'term', 'repeat', 'other', 'early', 'unanswered']) {
    const { worker, options } = await fixture(t, mode);
    await withBarriers(mode, async b => {
      await assert.rejects(oxOpen(worker, b, options), /foreign worker|foreign term|out-of-order|different cut|write before service|missing cut answer/);
      assert.ok(!b.events.some(e => e.step.operation === 'serve'));
    });
  }
});

test('the write attempt requires a complete publication response after service', async t => {
  for (const mode of ['complete', 'missing']) {
    const { worker, options } = await fixture(t, mode);
    await withBarriers(mode, async b => {
      const open = oxOpen(worker, b, { ...options, write: true });
      if (mode === 'missing') {
        await assert.rejects(open, /before completing/);
      } else {
        await open;
        const rows = b.events.filter(e => e.action === 'reach');
        assert.deepEqual(rows.slice(-4).map(e => e.step.operation),
          ['commit', 'confirmed', 'small-log-before', 'small-log-after']);
        assert.equal(rows.at(-4).detail.postChecksum, 2n);
        assert.equal(rows.at(-1).detail.number, 3n);
      }
    });
  }
});

test('guarded delivery stays bound to the original WAL open and proposal', async t => {
  for (const mode of ['guarded', 'paired', 'stale', 'replaced']) {
    const { worker, options } = await fixture(t, mode);
    await withBarriers(mode, async b => {
      const run = oxOpen(worker, b, { ...options, write: mode === 'paired' ? 'paired' : 'guarded' });
      if (mode !== 'guarded' && mode !== 'paired') {
        await assert.rejects(run, /different WAL attempt/);
        assert.ok(!b.events.some(e => e.step.operation === 'small-log-before'));
        return;
      }
      await run;
      const rows = b.events.filter(e => e.action === 'reach');
      for (const event of rows.slice(-8)) {
        assert.equal(event.detail.walOpen, 18446744073709551614n);
        assert.equal(event.detail.walSequence, 7n);
      }
      assert.equal(rows.at(-5).step.operation, 'local-commit');
      assert.equal(rows.at(-5).detail.number, 3n);
    });
  }
});

test('first writes reject delivery under another WAL attempt before the live check', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'first-write-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  const worker = join(directory, 'slot.mjs');
  await writeFile(worker, `#!/usr/bin/env node
import { createInterface } from 'node:readline';
const lines = createInterface({input:process.stdin})[Symbol.asyncIterator]();
for (let i = 0; i < 4; ++i) await lines.next();
for (const id of ['1/0/0/offer', '1/19/3/grant', '1/19/2/live']) {
  console.log('ox-write ' + id + ' 0');
  if ((await lines.next()).value !== id) process.exit(1);
}
`, { mode: 0o700 });
  const observed = [];
  await assert.rejects(oxFirstTerm(worker, null, {
    ...bucket, bucket: bucket.name, imageDirectory: directory,
    list: () => assert.fail('listed after mismatched delivery'),
    write: event => observed.push(event.phase),
  }), { code: 'ERR_ASSERTION' });
  assert.deepEqual(observed, ['offer', 'grant']);
});

test('the direct kernel probe requires distinct private admission and frame sockets', async () => {
  const run = (admission, frames) => oxFirstTerm('unused', 'unused', {
    ...bucket, bucket: bucket.name, list: () => [], imageDirectory: tmpdir(),
    writerSockets: { admission, frames, confirmed() {} },
  });
  for (const pair of [[3, 3], [2, 4], [4, 1], [4.5, 3]]) {
    await assert.rejects(run(...pair), { code: 'ERR_ASSERTION' });
  }
});

test('two tenants require a single active threaded generation', async () => {
  const base = { fd: 3, pid: 1, twoTenants: true };
  const active = { ...base, waitForReady() {}, dispatch() {}, waitForExit() {} };
  for (const process of [base, { ...active, waitForCheckpoint() {}, releaseExit() {} },
    { ...active, reopen: { fd: 4, start() {}, waitForReady() {}, dispatch() {}, waitForExit() {} } }]) {
    await assert.rejects(oxFirstTerm('unused', 'unused', {
      ...bucket, bucket: bucket.name, list: () => [], imageDirectory: tmpdir(),
      writerSockets: { process, confirmed() {} },
    }), { code: 'ERR_ASSERTION', message: 'two tenants share one active generation' });
  }
});

test('the alarm journal case kills only its dedicated active writer', async () => {
  const active = { fd: 3, pid: 1, alarmCommit: 'alarm', waitForReady() {}, dispatch() {}, waitForExit() {} };
  for (const process of [{ ...active, alarmCommit: 'unknown' }, { ...active, twoTenants: true },
    { ...active, alarmCommit: 'alarm-clear', splitLogs: true }, { ...active, reopen: {} }]) {
    await assert.rejects(oxFirstTerm('unused', 'unused', {
      ...bucket, bucket: bucket.name, list: () => [], imageDirectory: tmpdir(),
      writerSockets: { process, confirmed() {} },
    }), { code: 'ERR_ASSERTION', message: 'isolate the alarm commit' });
  }
});

test('a guarded clear reopens without injecting a pending marker', async () => {
  const process = { fd: 3, pid: 1, waitForReady() {}, dispatch() {}, waitForExit() {},
    reopen: { fd: 4, start() {}, waitForReady() {}, dispatch() {}, waitForExit() {}, cleared: true, blocked: true } };
  await assert.rejects(oxFirstTerm('unused', 'unused', {
    ...bucket, bucket: bucket.name, list: () => [], imageDirectory: tmpdir(),
    writerSockets: { process, confirmed() {} },
  }), { code: 'ERR_ASSERTION', message: 'isolate the guarded clear from marker recovery' });
});

test('the split upload uses its own active writer', async () => {
  const base = { fd: 3, pid: 1, splitLogs: true };
  const active = { ...base, waitForReady() {}, dispatch() {}, waitForExit() {} };
  for (const process of [base, { ...active, twoTenants: true }, { ...active, waitForCheckpoint() {}, releaseExit() {} },
    { ...active, reopen: { fd: 4, start() {}, waitForReady() {}, dispatch() {}, waitForExit() {} } }]) {
    await assert.rejects(oxFirstTerm('unused', 'unused', {
      ...bucket, bucket: bucket.name, list: () => [], imageDirectory: tmpdir(),
      writerSockets: { process, confirmed() {} },
    }), { code: 'ERR_ASSERTION', message: 'split the live writer alone' });
  }
});

test('a competing term is confined to the partner switch fixture', async () => {
  for (const settings of [{ contest: 'end' }, { switchPartners: true, contest: 'unknown' }]) {
    await assert.rejects(oxFirstTerm('unused', 'unused', {
      ...bucket, bucket: bucket.name, list: () => [], imageDirectory: tmpdir(),
      writerSockets: { admission: 3, frames: 4, confirmed() {}, ...settings },
    }), { code: 'ERR_ASSERTION' });
  }
});

test('a fenced delivery reports replay separately from confirmation', async () => {
  for (const settings of [{}, { confirmed() {}, replayed() {} }, { switchPartners: true, replayed() {} }]) {
    await assert.rejects(oxFirstTerm('unused', 'unused', {
      ...bucket, bucket: bucket.name, list: () => [], imageDirectory: tmpdir(),
      writerSockets: { admission: 3, frames: 4, fenceBeforeDelivery: true, ...settings },
    }), { code: 'ERR_ASSERTION' });
  }
});

test('owner return needs its own higher registration and live writer', async () => {
  for (const settings of [{ ownerReturn: 'same' }, { ownerReturn: 'release', switchPartners: true },
    { process: { fd: 3, pid: 1 } },
    { admission: undefined, frames: undefined, process: { fd: 2, pid: 1 } },
    { admission: undefined, frames: undefined, process: { fd: 3, pid: 0 } },
    { admission: undefined, frames: undefined, process: { fd: 3, pid: 1 }, coldSibling: true },
    { ownerReturn: 'reopen', coldSibling: true }, { retainedOwner: true },
    { ownerReturn: 'release', resume: { admission: 5, frames: 6, cursor: 7 } },
    { ownerReturn: 'reopen', resume: { admission: 4, frames: 6, cursor: 7 } },
    { ownerReturn: 'reopen', resume: { admission: 5, frames: 5, cursor: 7 } },
    { ownerReturn: 'reopen', resume: { admission: 5, frames: 6 } },
    { ownerReturn: 'reopen', resume: { admission: 5, frames: 6, cursor: 3 } },
    { ownerReturn: 'reopen', retainedOwner: true, resume: { admission: 5, frames: 6, cursor: 7 } }]) {
    await assert.rejects(oxFirstTerm('unused', 'unused', {
      ...bucket, bucket: bucket.name, list: () => [], imageDirectory: tmpdir(),
      writerSockets: { admission: 3, frames: 4, confirmed() {}, ...settings },
    }), { code: 'ERR_ASSERTION' });
  }
});

test('a confirmed orphan ends without an owner upload', async t => {
  const { worker, options } = await fixture(t);
  await withBarriers('orphan', async b => {
    await oxOpen(worker, b, { ...options, write: 'orphan' });
    const steps = b.events.filter(e => e.action === 'reach').map(e => e.step.operation);
    assert.deepEqual(steps.slice(-7), ['local-commit', 'commit', 'flush', 'partner-send',
      'partner-flush', 'partner-ack', 'confirmed']);
  });
});

test('a new partner attempt binds the hint, log and settlement to one recovered record', async t => {
  const commit = { number: 3n, pageSize: 4096, preChecksum: 9n, postChecksum: 11n };
  for (const mode of ['drain', 'order', 'key', 'checksum', 'short']) {
    const { worker, options } = await fixture(t, mode);
    await withBarriers(mode, async b => {
      const input = { ...options, node: 'second', instance: 'other', attempt: 2, commit };
      if (mode !== 'drain') {
        await assert.rejects(oxDrainPartner(worker, b, input),
          /wrong partner operation|different partner key|foreign partner commit|missing partner receipt/);
        return;
      }
      const position = oxPosition({ ...work, partnerId: input.node });
      const hold = b.hold(b.step(input.node, 'partner-log-after', position, 2));
      const run = oxDrainPartner(worker, b, input);
      const answer = await Promise.race([hold.reached, run]);
      assert.equal(answer.number, commit.number);
      assert.ok(!b.events.some(e => e.step.operation === 'partner-settled'));
      hold.release();
      await run;
      assert.equal(b.events.filter(e => e.action === 'reach').at(-1).step.operation, 'partner-settled');
    });
  }
});

test('equal empty LIST pages retain distinct store receipts before the cut', async t => {
  for (const mode of ['pages', 'incomplete', 'repeated', 'foreign-page']) {
    const { worker, options } = await fixture(t, mode);
    const seen = [];
    await withBarriers(mode, async b => {
      const run = oxOpen(worker, b, { ...options, onListing: page => seen.push(page) });
      if (mode !== 'pages') {
        const failures = { incomplete: /unfinished listing/, repeated: /repeated listing cursor/,
          'foreign-page': /foreign listing cursor/ };
        await assert.rejects(run, failures[mode]);
        assert.ok(!b.events.some(e => e.step.operation === 'cut-before'));
        return;
      }
      await run;
      const rows = b.events.filter(e => e.action === 'reach' && e.step.operation === 'listing');
      assert.equal(rows.length, 2);
      assert.deepEqual(seen.map(v => [v.requestCursor, v.nextToken]), [['', 'cursor-A'], ['cursor-A', '']]);
      assert.notEqual(rows[0].step.position, rows[1].step.position);
      assert.notEqual(rows[0].detail.pageId, rows[1].detail.pageId);
      for (const [i, { step, detail }] of rows.entries()) {
        assert.deepEqual(step, seen[i].step);
        assert.equal(detail.pageId, seen[i].pageId);
        assert.equal(seen[i].openAttempt, options.attempt);
        assert.deepEqual([detail.offset, detail.count], [0, 0]);
        assert.ok(!Object.values(detail).includes('cursor-A'));
      }
    });
  }
});
