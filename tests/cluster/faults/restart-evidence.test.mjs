import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { checkBroken, checkCold, checkForeign, checkOpen, checkPersistedReads, checkRestart } from './restart-evidence.mjs';
import { checksum, readLtx } from './restart-replay.mjs';

// Controls for the observations required from the live fixture. These
// traces exercise the assertions without claiming a daemon was restarted.
const node = 'node-1';
const a = Buffer.alloc(512, 'A');
const b = Buffer.alloc(512, 'B');
const c = Buffer.alloc(512, 'C');
const sample = new URL('../../../node/data/ltx-v0.5.2/snapshot.ltx', import.meta.url);
const data = readFileSync(sample);
const base = { kind: 'snapshot', key: 'base', term: 7n, etag: 'v1', bytes: data.length, ...readLtx(data) };
const endpoint = { key: 'base', etag: 'v1', bytes: 206, checksum: base.after, pageSize: 512, pageCount: 2 };
const suffix = { key: 'suffix', etag: 'v2', bytes: 174, first: 2n, last: 2n, term: 7n, size: 512, count: 1,
  changes: new Map([[1, c]]), before: base.after, after: checksum([c]), blocks: [[110, 140]] };
// Separate captures from the held WAL and the owner. Two recovered frames,
// two frames in the first new write and one uncommitted frame beyond it.
const header = Buffer.alloc(32, 7);
function frame(number, count, value) {
  const bytes = Buffer.alloc(24 + 512, value);
  bytes.writeUInt32BE(number);
  bytes.writeUInt32BE(count, 4);
  return bytes;
}
// The new write leaves page one intact, replaces page two and adds page three.
const recovered = [frame(1, 0, 'A'), frame(2, 2, 'B')];
const updated = frame(2, 0, 3);
const added = frame(3, 3, 4);
const tail = frame(1, 0, 5);
const after = checksum([a, Buffer.alloc(512, 3), Buffer.alloc(512, 4)]);
const wal = {
  prepared: Buffer.concat([header, ...recovered]),
  file: Buffer.concat([header, ...recovered, updated, added, tail]),
  receiver: {
    takeFrames(step) {
      assert.deepEqual(step, { case: 'restart-process', node, position: 'root', operation: 'commit', attempt: 1 });
      return Buffer.concat([updated, added]);
    },
  },
};
const match = { endpoint, wal, database: 'root', trigger: 'request', files: [base], local: Buffer.concat([a, b]),
  published: { key: 'root-cut', term: 8n, start: 2n, files: [base, suffix] },
  position: { term: 7n, through: 1n, checksum: base.after, frames: 2, pageSize: 512 }, result: 'stored value' };
const current = { instance: 'new', term: 8n };
const old = { instance: 'old', boot: 'boot1', directoryId: 'original', term: 7n,
  pending: 'withheld', partners: ['node-2', 'node-3'] };

async function trace(kind, { rebuild = false, prefix = false, refusal = false, ok = true,
  position = match.position, repair = true, stopAfterReads } = {}) {
  return withBarriers('restart-' + kind, async barriers => {
    const step = (operation, position = 'shard', id = node) => barriers.step(id, operation, position, 1);
    barriers.observe(step('owner'), old);
    if (refusal) {
      const database = prefix ? 'alarm' : 'root';
      barriers.clientResult(step('seed', 'setup'), { database, outcome: 'CONFIRMED', through: 1n });
      barriers.clientResult(step('attempt', 'setup'), { database, outcome: 'REFUSED' });
    }
    barriers.observe(step('restarting'), { ...old, reason: 'RESTART', at: 1, backBy: 20 });
    barriers.observe(step('exit'), { ...old, at: 2 });
    barriers.observe(step('start'), { instance: 'new', directoryId: 'original',
      boot: kind === 'process' ? 'boot1' : 'boot2', at: 3 });
    barriers.observe(step('partner-upload', 'shard', 'node-2'), { term: 7n, key: 'withheld' });
    barriers.observe(step('term-open'), current);
    function page(parent, id, fields) {
      barriers.observe(step('listing', parent + '/list/' + id), {
        ...current, parent, openAttempt: 1, ok: true, scan: 1, cursor: '', next: '', offset: 0, ...fields,
      });
    }
    const broken = operation => step(operation, 'broken');
    barriers.observe(broken('first-open'), { ...current, trigger: 'request' });
    for (const scan of [1, 2]) {
      page('broken', scan + '/1', { scan, count: 1, next: 'more', ranges: [[1n, 1n]] });
      page('broken', scan + '/2', { scan, count: 1, cursor: 'more', offset: 1, ranges: [[3n, 3n]] });
    }
    barriers.clientResult(broken('result'), { error: 'gap' });
    async function createCut(database, key, start) {
      const stepId = step('cut-after', database);
      const gate = barriers.hold(stepId);
      const answer = barriers.afterWrite(stepId, async () => {
        barriers.observe(step('cut-before', database), { ...current, key, start });
        return { ...current, key, start };
      });
      await gate.reached;
      gate.release();
      barriers.observe(step('cut-answer', database), await answer);
    }
    const empty = operation => step(operation, 'empty');
    barriers.observe(empty('first-open'), { ...current, trigger: 'request' });
    page('empty', 1, { count: 0 });
    await createCut('empty', 'empty-cut', 1n);
    barriers.observe(empty('position-saved'), { ...current, openId: 22n, recordedTerm: 0n,
      through: 0n, checksum: 0n, frames: 0, pageSize: 0 });
    barriers.observe(empty('shipper-prepared'), { ...current, openId: 22n, source: 'empty', frames: 0 });
    barriers.observe(empty('serve'), { ...current, openId: 22n, source: 'empty', through: 0n, pages: [] });
    barriers.observe(empty('commit'), { ...current, number: 1n, preChecksum: 0n });
    barriers.clientResult(empty('result'), null);
    const database = prefix ? 'alarm' : 'root';
    const record = (operation, data) => barriers.observe(step(operation, database), { ...current, ...data });
    record('first-open', { trigger: prefix ? 'alarm' : 'request' });
    page(database, 1, { count: prefix ? 2 : 1 });
    function range(key, begin, end) {
      barriers.observe(step('read', database + '/' + key + '/' + begin), {
        ...current, parent: database, openAttempt: 1, key, begin, end, etag: key === 'base' ? 'v1' : 'v2',
      });
    }
    await createCut(database, prefix ? 'alarm-cut' : 'root-cut', prefix ? 3n : 2n);
    const matching = !prefix && !rebuild;
    const open = { openId: 23n };
    const source = rebuild ? 'bucket' : 'local';
    if (kind === 'process' && position) {
      const { term, ...fields } = position;
      record('position-read', { ...open, recordedTerm: term, ...fields });
      if (repair) record('reopen-verified', { ...open, ok });
    }
    const reads = [['base', 0, rebuild ? 206 : 110]];
    if (prefix) reads.push(['suffix', 120, 174], ['suffix', 0, 123]);
    const saved = { ...open, recordedTerm: 7n, through: prefix ? 2n : 1n,
      checksum: prefix ? suffix.after : base.after, frames: matching ? 2 : 0, pageSize: 512 };
    for (const args of reads.slice(0, stopAfterReads)) range(...args);
    if (stopAfterReads !== undefined) {
      const id = step('position-saved', database);
      const gate = barriers.hold(id);
      const write = barriers.afterWrite(id, async () => ({ ...current, ...saved }));
      await gate.reached;
      await gate.stop('kill');
      const stopped = barriers.events;
      gate.release();
      await write;
      return stopped;
    }
    record('position-saved', saved);
    const cursor = { ...open, walGeneration: 'first' };
    record('shipper-prepared', { ...cursor, source, frames: matching ? 2 : 0 });
    record('serve', { ...open, source, pages: prefix ? [c] : [a, b], through: prefix ? 2n : 1n });
    const write = { ...cursor, request: 5n };
    if (matching) record('wal-published', { ...write, endFrame: 4 });
    record('commit', { ...write, number: prefix ? 3n : 2n, pageSize: 512,
      preChecksum: prefix ? suffix.after : base.after, postChecksum: after });
    if (matching) record('confirmed', { ...write, number: 2n, outcome: 'CONFIRMED' });
    barriers.clientResult(step('result', database), 'stored value');
    return barriers.events;
  }, { processes: new Map([[node, {
    stop(mode) { assert.equal(mode, 'kill'); },
    restore(mode) { assert.equal(mode, 'kill'); },
  }]]) });
}

function change(events, operation, update) {
  return events.flatMap(e => e.step.operation === operation && ['observe', 'reach', 'client'].includes(e.action)
    ? update(e) : e);
}

test('process restart needs a fresh owner term, the restart window and a partner upload', async () => {
  const events = await trace('process');
  const check = rows => checkRestart(rows, 'shard', 'process');
  check(events);
  const replace = (op, detail) => change(events, op, e => ({ ...e, detail: { ...e.detail, ...detail } }));
  assert.throws(() => check(change(events, 'restarting', () => [])), /expected one restarting/);
  assert.throws(() => check(replace('restarting', { backBy: 3 })), /outside restart mark/);
  assert.throws(() => check(replace('start', { instance: 'old' })), /old process/);
  assert.throws(() => check(replace('term-open', { term: 9n })), /intervening/);
  assert.throws(() => check(replace('partner-upload', { key: 'other' })), /unrelated upload/);
  assert.throws(() => check(replace('partner-upload', { term: 8n })), /wrong upload term/);
  for (const [before, after] of [['owner', 'restarting'], ['restarting', 'exit'], ['exit', 'start'],
    ['start', 'term-open'], ['partner-upload', 'term-open']]) {
    const sequence = events.find(e => e.step.operation === after).sequence;
    assert.throws(() => check(change(events, before, e => ({ ...e, sequence }))), /must precede/);
  }
  const exit = events.find(e => e.step.operation === 'exit');
  const upload = sequence => change(events, 'partner-upload', e => ({ ...e, sequence }));
  check(upload(exit.sequence + 0.5));
  assert.throws(() => check(upload(exit.sequence - 0.5)), /exit must precede partner-upload/);
  for (const op of ['restarting', 'exit', 'start', 'term-open']) {
    assert.throws(() => check(change(events, op, e => ({ ...e, step: { ...e.step, node: 'node-4' } }))),
      /different owner/);
    assert.throws(() => check(replace(op, { instance: 'unrelated' })), assert.AssertionError);
  }
  assert.throws(() => check(change(events, 'partner-upload', e =>
    ({ ...e, step: { ...e.step, node: 'node-4' } }))), /not a partner/);
  const self = replace('owner', { partners: [node] });
  assert.throws(() => check(change(self, 'partner-upload', e => ({ ...e, step: { ...e.step, node } }))),
    /not a partner/);
  assert.throws(() => check(change(events, 'partner-upload', e => ({ ...e, sequence: 9 }))), /must precede/);
  assert.throws(() => check(change(events, 'partner-upload', e => ({ ...e, step: { ...e.step, node } }))), /not a partner/);
  assert.throws(() => check(change(events, 'exit', e => [e, { ...e, step: { ...e.step, operation: 'released' } }])),
    /release on restart/);
});

test('both boot cases require a protected stop and the original data directory', async () => {
  for (const kind of ['process', 'host']) {
    const events = await trace(kind, { rebuild: kind === 'host' });
    const check = rows => checkRestart(rows, 'shard', kind);
    const replace = (op, detail) => change(events, op, e => ({ ...e, detail: { ...e.detail, ...detail } }));
    check(events);
    for (const reason of ['MAINTENANCE', 'PERMANENT', undefined]) {
      assert.throws(() => check(replace('restarting', { reason })), /protected stop/);
    }
    // A fresh directory would make a host rebuild look correct without
    // exercising the decision to discard a matching local image.
    for (const directoryId of ['replacement', undefined]) {
      assert.throws(() => check(replace('start', { directoryId })), /data directory/);
    }
    for (const directoryId of ['', undefined]) {
      const missing = change(replace('owner', { directoryId }), 'start',
        e => ({ ...e, detail: { ...e.detail, directoryId } }));
      assert.throws(() => check(missing), /data directory/);
    }
    for (const operation of ['restarting', 'exit', 'start', 'partner-upload', 'term-open']) {
      assert.throws(() => check(change(events, operation, e =>
        ({ ...e, step: { ...e.step, case: 'other' } }))), /restart case/);
    }
  }
});

test('matching image requires a cut, exact pages, next commit and no page download', async () => {
  const events = await trace('process');
  const owner = checkRestart(events, 'shard', 'process');
  const check = rows => checkOpen(rows, owner, match);
  check(events);
  const replace = (op, detail) => change(events, op, e => ({ ...e, detail: { ...e.detail, ...detail } }));
  assert.throws(() => check(replace('serve', { source: 'bucket' })), /wrong image source/);
  assert.throws(() => check(change(events, 'first-open', e => ({ ...e, sequence: owner.sequence }))),
    /opened before term/);
  assert.throws(() => check(change(events, 'result', e => ({ ...e, detail: 'wrong value' }))), /client result/);
  assert.throws(() => check(replace('first-open', { trigger: 'alarm' })), /alarm/);
  assert.throws(() => check(change(events, 'result', e => ({ ...e, step: { ...e.step, attempt: 2 } }))), /attempt/);
  assert.throws(() => check(replace('read', { openAttempt: 2 })), /wrong read attempt/);
  assert.throws(() => check(change(events, 'read', e => ({ ...e, sequence: 1 }))), /first-open must precede read/);
  assert.throws(() => check(replace('read', { key: 'foreign' })), /unexpected file/);
  for (const op of ['read', 'listing']) {
    assert.throws(() => checkCold(replace(op, { parent: 'cold' }), 'cold'), /cold database touched/);
  }
  assert.throws(() => check(replace('read', { end: 206 })), /downloaded cached/);
  assert.throws(() => check(replace('first-open', { instance: 'old' })), /wrong process/);
  assert.throws(() => check(replace('serve', { term: 7n })), /wrong term/);
  assert.throws(() => check(replace('serve', { pages: [a, b, c] })), /first served pages/);
  assert.equal(checksum([b, a]), base.after);
  assert.throws(() => check(replace('serve', { pages: [b, a] })), /first served pages/);
  assert.throws(() => check(replace('commit', { number: 3n })), /next commit/);
  assert.throws(() => check(change(events, 'cut-answer', () => [])), /expected one cut-answer/);
  assert.throws(() => check(change(events, 'cut-answer', e => ({ ...e, sequence: 99 }))), /must precede/);
  assert.throws(() => check(replace('cut-answer', { start: 1n })), /cut boundary/);
  assert.throws(() => check(events.filter(e => e.action !== 'release')), /cut-after/);
  assert.throws(() => check(change(events, 'cut-before', () => [])), /expected one cut-before/);
  assert.throws(() => check(replace('cut-before', { key: 'sibling' })), /cut dispatch key/);
  assert.throws(() => check(replace('cut-before', { start: 3n })), /cut dispatch start/);
  assert.throws(() => check(change(events, 'cut-before', e => ({ ...e, sequence: 999 }))),
    /cut-before must precede cut-after/);
  assert.throws(() => check(replace('cut-after', { key: 'sibling' })), /cut-create key/);
  assert.throws(() => check(replace('cut-answer', { key: 'sibling' })), /cut-answer key/);
  assert.throws(() => checkOpen(events, owner, { ...match, published: { ...match.published, files: [] } }),
    /history changed/);
  assert.throws(() => check(events.filter(e => e.step.operation !== 'cut-after')), /cut-after/);
  assert.throws(() => check(change(events, 'cut-after', () => [])), /cut-after/);
  assert.throws(() => check(replace('cut-after', { start: 1n })), /cut-create/);
  const held = events.find(e => e.step.position === 'root' && e.step.operation === 'cut-after' && e.action === 'reach');
  assert.throws(() => check(change(events, 'cut-answer', e => ({ ...e, sequence: held.sequence }))), /must precede/);
  assert.throws(() => check(change(events, 'first-open', e => ({ ...e, step: { ...e.step, case: 'other' } }))),
    /wrong restart case/);
  assert.throws(() => check(change(events, 'result', e => ({ ...e, action: 'observe' }))), /client/);
  checkCold(events, 'cold');
  assert.throws(() => checkCold(change(events, 'first-open', e => ({ ...e, step: { ...e.step, position: 'cold' } })),
    'cold'), /cold database touched/);
});

test('a nonempty scan belongs to the triggering open and finishes before creation', async () => {
  const events = await trace('process');
  const owner = checkRestart(events, 'shard', 'process');
  const check = rows => checkOpen(rows, owner, match);
  assert.throws(() => check(change(events, 'listing', () => [])), /listing/);
  for (const sequence of [1, 999]) {
    assert.throws(() => check(change(events, 'listing', e => ({ ...e, sequence }))), /listing/);
  }
  // Keep the total at one. A bad page count must fail independently
  // of the comparison with the directory's final file count.
  const split = count => change(events, 'listing', e => e.detail.parent !== 'root' ? e : [
    { ...e, detail: { ...e.detail, count, next: 'more' } },
    { ...e, step: { ...e.step, position: 'root/list/2' }, sequence: e.sequence + 0.5,
      detail: { ...e.detail, cursor: 'more', offset: count, count: 1 - count } },
  ]);
  check(split(0));
  check(split(1));
  for (const count of [-1, 0.5, 2]) assert.throws(() => check(split(count)), /listing count/);
  for (const bad of [{ count: 0 }, { cursor: 'resumed' }, { next: 'more' },
    { next: undefined }, { openAttempt: 2 }, { ok: false }, { scan: 2 }]) {
    assert.throws(() => check(change(events, 'listing', e => ({ ...e, detail: { ...e.detail, ...bad } }))), /listing/);
  }
});

test('the first save names the selected endpoint independently of the serving grant', async () => {
  for (const kind of ['process', 'host']) {
    const events = await trace(kind, { rebuild: kind === 'host' });
    const owner = checkRestart(events, 'shard', kind);
    const check = rows => checkOpen(rows, owner, match);
    check(events);
    const save = patch => change(events, 'position-saved', e => ({ ...e, detail: { ...e.detail, ...patch } }));
    // The selected file can predate even the last owner term.
    const earlier = { ...base, term: 6n };
    const earlierRows = change(save({ recordedTerm: 6n }), 'position-read', e =>
      ({ ...e, detail: { ...e.detail, recordedTerm: 6n } }));
    checkOpen(earlierRows, owner, { ...match, files: [earlier], position: { ...match.position, term: 6n },
      published: { ...match.published, files: [earlier, suffix] } });
    for (const bad of [{ recordedTerm: owner.term }, { through: 0n }, { checksum: 0n }]) {
      assert.throws(() => check(save(bad)), /saved position/);
    }
    assert.throws(() => check(save({ openId: 22n })), /save open/);
    if (kind === 'process') {
      const verification = events.find(e => e.step.operation === 'reopen-verified');
      const early = change(events, 'position-saved', e => ({ ...e, sequence: verification.sequence }));
      assert.throws(() => check(early), /reopen-verified must precede position-saved/);
    }
    assert.throws(() => check(change(events, 'position-saved', () => [])), /expected one position-saved/);
    for (const sequence of [1, 999]) {
      assert.throws(() => check(change(events, 'position-saved', e => ({ ...e, sequence }))),
        /must precede|expected one position-saved/);
    }
  }
});

test('an exact image still needs successful exclusive reopen on the same open', async () => {
  const events = await trace('process');
  const check = rows => checkOpen(rows, checkRestart(rows, 'shard', 'process'), match);
  const replace = (op, detail) => change(events, op, e => ({ ...e, detail: { ...e.detail, ...detail } }));
  // Keep the independently recovered bytes, even after truncate-and-verify fails.
  const rebuilt = await trace('process', { rebuild: true, ok: false });
  check(rebuilt);
  assert.throws(() => check(change(rebuilt, 'read', e => ({ ...e, detail: { ...e.detail, end: 110 } }))),
    /missing file bytes/);
  for (const op of ['shipper-prepared', 'serve']) {
    assert.throws(() => check(change(rebuilt, op, e => ({ ...e, detail: { ...e.detail, source: 'local' } }))),
      /source/);
  }
  for (const ok of [false, 'true', undefined]) {
    assert.throws(() => check(replace('reopen-verified', { ok })), /missing file bytes|verification outcome/);
  }
  for (const op of ['position-read', 'reopen-verified', 'shipper-prepared']) {
    assert.throws(() => check(change(events, op, () => [])), /expected one/);
    assert.throws(() => check(replace(op, { openId: 22n })), /open/);
    for (const sequence of [1, 999]) {
      assert.throws(() => check(change(events, op, e => ({ ...e, sequence }))), /must precede/);
    }
  }
  const verified = events.find(e => e.step.operation === 'reopen-verified');
  const early = change(events, 'shipper-prepared', e => ({ ...e, sequence: verified.sequence - 0.5 }));
  assert.throws(() => check(early), /reopen-verified must precede shipper-prepared/);
  assert.throws(() => check(replace('serve', { openId: 99n })), /prepared open/);
  for (const field of ['recordedTerm', 'through', 'checksum', 'pageSize', 'frames']) {
    assert.throws(() => check(replace('position-read', { [field]: 0 })), /recorded position/);
  }
});

test('a matching position needs the selected file and its retained proof', async () => {
  const reused = await trace('process');
  const rebuilt = await trace('process', { rebuild: true });
  const skipped = change(rebuilt, 'reopen-verified', () => []);
  const check = (rows, proof) => checkOpen(rows, checkRestart(rows, 'shard', 'process'), { ...match, endpoint: proof });
  const read = skipped.find(e => e.step.operation === 'position-read');
  assert.throws(() => check(change(skipped, 'position-saved', e => ({ ...e, sequence: read.sequence })), null),
    /position-read must precede position-saved/);
  // No exclusive attempt when the retained file is already ineligible.
  for (const proof of [null, { ...endpoint, key: 'replaced' }, { ...endpoint, etag: 'v0' },
    { ...endpoint, bytes: 205 }, { ...endpoint, checksum: 0n }]) {
    check(skipped, proof);
    assert.throws(() => check(reused, proof), /ineligible repair/);
  }
  // Geometry is checked on a returned pin. A failed repair also rebuilds,
  // but the same-open attempt must be visible in either case.
  const failed = await trace('process', { rebuild: true, ok: false });
  const foreign = change(rebuilt, 'reopen-verified', e => ({ ...e, detail: { ...e.detail, openId: 24n } }));
  for (const proof of [{ ...endpoint, pageSize: 1024 }, { ...endpoint, pageCount: 1 }]) {
    check(rebuilt, proof);
    check(failed, proof);
    assert.throws(() => check(skipped, proof), /expected one reopen-verified/);
    assert.throws(() => check(foreign, proof), /verification open/);
    assert.throws(() => check(reused, proof), /missing file bytes/);
  }
  assert.throws(() => check(skipped, undefined), /uncaptured endpoint/);
  const owner = checkRestart(skipped, 'shard', 'process');
  for (const bad of [{ etag: '' }, { bytes: 0 }]) {
    assert.throws(() => checkOpen(skipped, owner, { ...match, files: [{ ...base, ...bad }] }),
      /missing listed identity/);
  }
});

test('the first write on a matching WAL delivers just the new frames and waits for its own confirmation', async () => {
  const events = await trace('process');
  const owner = checkRestart(events, 'shard', 'process');
  const check = (rows, capture = wal) => checkOpen(rows, owner, { ...match, wal: capture });
  const replace = (op, detail) => change(events, op, e => ({ ...e, detail: { ...e.detail, ...detail } }));
  check(events);
  assert.throws(() => checkOpen(events, owner, { ...match, position: { ...match.position, frames: undefined } }),
    /missing recorded cursor/);
  assert.throws(() => checkOpen(events, owner, { ...match, position: { ...match.position, frames: 1 } }),
    /recorded position/);
  const checkpointed = events.map(e => ['shipper-prepared', 'position-read', 'position-saved'].includes(e.step.operation)
    ? { ...e, detail: { ...e.detail, frames: 0 } } : e)
    .filter(e => !['confirmed', 'wal-published'].includes(e.step.operation));
  const noWal = { ...match, position: { ...match.position, frames: 0 }, wal: undefined };
  checkOpen(checkpointed, owner, noWal);
  for (const [rows, fixture, frames] of [[events, match, 0], [checkpointed, noWal, 2]]) {
    for (const bad of [{ frames }, { pageSize: 1024 }]) {
      const wrong = change(rows, 'position-saved', e => ({ ...e, detail: { ...e.detail, ...bad } }));
      assert.throws(() => checkOpen(wrong, owner, fixture), /saved geometry/);
    }
  }
  const stale = change(checkpointed, 'shipper-prepared', e => ({ ...e, detail: { ...e.detail, frames: 2 } }));
  assert.throws(() => checkOpen(stale, owner, noWal), /prepared frame count/);
  assert.throws(() => check(events, null), /missing WAL/);
  assert.throws(() => check(replace('serve', { through: 2n })), /reopened position/);
  assert.throws(() => check(replace('shipper-prepared', { frames: 1 })), /prepared frame count/);
  assert.throws(() => check(events, { ...wal, prepared: wal.prepared.subarray(0, -1) }), /prepared frame count/);
  assert.throws(() => check(replace('commit', { pageSize: 1024 })), /commit page size/);
  assert.throws(() => check(replace('commit', { preChecksum: 0n })), /commit predecessor/);
  for (const postChecksum of [base.after, undefined]) {
    assert.throws(() => check(replace('commit', { postChecksum })), /commit result/);
  }
  assert.throws(() => check(replace('commit', { openId: 22n })), /commit open/);
  const other = Buffer.from(wal.file);
  other[16] ^= 1;
  assert.throws(() => check(events, { ...wal, file: other }), /WAL prefix/);
  assert.throws(() => check(change(events, 'wal-published', () => [])), /expected one wal-published/);
  for (const endFrame of [6, 2, 3.5]) {
    assert.throws(() => check(replace('wal-published', { endFrame })), /published frame/);
  }
  for (const sequence of [1, 999]) {
    assert.throws(() => check(change(events, 'wal-published', e => ({ ...e, sequence }))), /must precede/);
  }
  for (const endFrame of [3, 5]) {
    assert.throws(() => check(replace('wal-published', { endFrame })), /delivered frames/);
  }
  assert.throws(() => check(replace('wal-published', { openId: 22n })), /publication open/);
  assert.throws(() => check(replace('wal-published', { request: 6n })), /publication request/);
  for (const op of ['shipper-prepared', 'wal-published', 'commit', 'confirmed']) {
    assert.throws(() => check(replace(op, { walGeneration: 'other' })), /WAL generation/);
  }
  const resent = Buffer.concat([...recovered, updated, added]);
  const beyond = Buffer.concat([updated, added, tail]);
  function delivery(bytes, valid) {
    const received = Buffer.from(bytes);
    let calls = 0;
    const capture = { ...wal, receiver: { takeFrames() { ++calls; return received; } } };
    if (valid) check(events, capture);
    else assert.throws(() => check(events, capture), /delivered frames/);
    assert.equal(calls, 1);
    assert.deepEqual(received, Buffer.alloc(bytes.length));
  }
  delivery(Buffer.concat([updated, added]), true);
  for (const bytes of [resent, beyond, updated, added, Buffer.concat([added, updated])]) {
    delivery(bytes, false);
  }
  assert.throws(() => check(change(events, 'confirmed', () => [])), /expected one confirmed/);
  assert.throws(() => check(replace('confirmed', { outcome: 'NOT_CONFIRMED' })), /write not confirmed/);
  assert.throws(() => check(replace('confirmed', { openId: 22n })), /confirmation open/);
  assert.throws(() => check(replace('confirmed', { request: 4n })), /confirmation request/);
  assert.throws(() => check(replace('confirmed', { number: 1n })), /confirmed commit/);
  // Equality between two missing identifiers cannot bind the reply.
  const missing = (field, operations) => events.map(e => operations.includes(e.step.operation)
    ? { ...e, detail: { ...e.detail, [field]: undefined } } : e);
  assert.throws(() => check(missing('request', ['wal-published', 'commit', 'confirmed'])), /confirmation request/);
  assert.throws(() => check(missing('openId', ['position-read', 'reopen-verified', 'shipper-prepared', 'serve',
    'wal-published', 'commit', 'confirmed'])), /prepared open/);
  assert.throws(() => check(missing('walGeneration', ['shipper-prepared', 'wal-published', 'commit', 'confirmed'])),
    /WAL generation/);
  for (const sequence of [1, 999]) {
    assert.throws(() => check(change(events, 'confirmed', e => ({ ...e, sequence }))), /must precede/);
  }
});

test('the published WAL determines the owner checksum through the final commit marker', async () => {
  const events = await trace('process');
  const owner = checkRestart(events, 'shard', 'process');
  function check(parts, postChecksum = after) {
    const bytes = Buffer.concat(parts);
    const capture = { prepared: wal.prepared, file: Buffer.concat([wal.prepared, bytes]),
      receiver: { takeFrames: () => Buffer.from(bytes) } };
    const published = change(events, 'wal-published', e =>
      ({ ...e, detail: { ...e.detail, endFrame: match.position.frames + parts.length } }));
    const rows = change(published, 'commit', e => ({ ...e, detail: { ...e.detail, postChecksum } }));
    checkOpen(rows, owner, { ...match, wal: capture });
  }
  const page = (number, count) => frame(number, count, 4);
  const replaced = checksum([a, Buffer.alloc(512, 4)]);
  check([frame(1, 0, 'A'), updated, added]);
  check([page(2, 2)], replaced);
  check([updated, page(2, 2)], replaced);
  check([updated, page(1, 1)], checksum([Buffer.alloc(512, 4)]));
  assert.throws(() => check([updated, page(1, 1)]), /commit result/);
  assert.throws(() => check([updated, page(3, 0)]), /invalid commit size/);
  assert.throws(() => check([updated, page(3, 5)]), /invalid commit size/);
  assert.throws(() => check([recovered[1], added]), /multiple commits/);
  // The extra marker leaves the final page image unchanged.
  assert.throws(() => check([updated, frame(2, 2, 3), added]), /multiple commits/);
  assert.throws(() => check([updated, page(0, 3)]), /invalid page number/);
  assert.throws(() => check([updated, page(4, 4)]), /missing commit page/);
});

test('alarm reads only the needed suffix, including every byte across overlapping responses', async () => {
  const events = await trace('process', { prefix: true });
  const owner = checkRestart(events, 'shard', 'process');
  const check = rows => checkOpen(rows, owner, { ...match, database: 'alarm', trigger: 'alarm', files: [base, suffix],
    published: { key: 'alarm-cut', term: 8n, start: 3n, files: [base, suffix] } });
  check(events);
  assert.throws(() => check(change(events, 'listing', e =>
    ({ ...e, detail: { ...e.detail, count: 1 } }))), /listing count/);
  const rebuilt = await trace('process', { prefix: true, rebuild: true, ok: false });
  check(rebuilt);
  for (const rows of [events, rebuilt]) {
    assert.throws(() => check(change(rows, 'commit', e => ({ ...e, sequence: 1 }))), /must precede/);
    assert.throws(() => check(change(rows, 'position-saved', e =>
      ({ ...e, detail: { ...e.detail, through: 1n, checksum: base.after } }))), /saved position/);
    assert.throws(() => check(change(rows, 'serve', e => ({ ...e, detail: { ...e.detail, through: 1n } }))),
      /reopened position/);
    assert.throws(() => check(change(rows, 'commit', e => ({ ...e, detail: { ...e.detail, preChecksum: base.after } }))),
      /commit predecessor/);
  }
  assert.throws(() => check(change(events, 'cut-after', e =>
    ({ ...e, detail: { ...e.detail, start: 2n } }))), /cut-create/);
  assert.throws(() => check(change(events, 'read', e => e.detail.begin === 120 ? [] : e)), /missing file bytes/);
  assert.throws(() => check(change(events, 'read', e => e.detail.key === 'base' ?
    { ...e, detail: { ...e.detail, end: 111 } } : e)), /downloaded cached/);
});

test('suffix ranges need one listed version and cannot leave a one-byte hole', async () => {
  const rows = await trace('process', { prefix: true });
  const owner = checkRestart(rows, 'shard', 'process');
  const check = events => checkOpen(events, owner, { ...match, database: 'alarm', trigger: 'alarm', files: [base, suffix],
    published: { key: 'alarm-cut', term: 8n, start: 3n, files: [base, suffix] } });
  const range = patch => change(rows, 'read', e => e.detail.key === 'suffix' && e.detail.begin === 0 ?
    { ...e, detail: { ...e.detail, ...patch } } : e);
  check(range({ end: 120 }));
  assert.throws(() => check(range({ begin: 1 })), /missing file bytes/);
  assert.throws(() => check(range({ end: 119 })), /missing file bytes/);
  for (const etag of ['v3', undefined]) assert.throws(() => check(range({ etag })), /version/);
  assert.throws(() => check(range({ end: 175 })), /response range/);
});

test('a committed truncation needs the file even with no page blocks', async () => {
  const truncation = { ...suffix, bytes: 131, count: 0, after: checksum([]), changes: new Map(), blocks: [] };
  const files = [base, truncation];
  const rows = await trace('process', { prefix: true });
  const owner = checkRestart(rows, 'shard', 'process');
  const check = events => checkOpen(events, owner, { ...match, database: 'alarm', trigger: 'alarm', files,
    published: { key: 'alarm-cut', term: 8n, start: 3n, files } });
  const empty = rows.map(e => {
    if (e.step.position !== 'alarm') return e;
    const changes = { 'position-saved': { checksum: truncation.after }, serve: { pages: [] },
      commit: { preChecksum: truncation.after } };
    return changes[e.step.operation] ? { ...e, detail: { ...e.detail, ...changes[e.step.operation] } } : e;
  });
  const captured = change(empty, 'read', e => e.detail.key !== 'suffix' ? e :
    { ...e, detail: { ...e.detail, end: e.detail.begin === 0 ? 120 : 131 } });
  check(captured);
  assert.throws(() => check(change(captured, 'read', e => e.detail.key === 'suffix' ? [] : e)), /missing file/);
  assert.throws(() => check(change(captured, 'read', e => e.detail.key === 'suffix' && e.detail.end === 120 ?
    { ...e, detail: { ...e.detail, end: 119 } } : e)), /missing file/);
});

test('a host base and each alarm suffix response must precede persistence', async () => {
  for (const kind of ['host', 'process']) {
    const prefix = kind === 'process';
    const rows = await trace(kind, { prefix, rebuild: !prefix });
    const owner = checkRestart(rows, 'shard', kind);
    const fixture = prefix ? { ...match, database: 'alarm', trigger: 'alarm', files: [base, suffix],
      published: { key: 'alarm-cut', term: 8n, start: 3n, files: [base, suffix] } } : match;
    // A controlled F0B stop directly after persistence must expose the
    // missing bytes without relying on any later service event.
    const coverage = events => checkPersistedReads(events, owner, fixture.database, fixture.files, prefix ? 1n : 0n);
    for (const stopAfterReads of (prefix ? [1, 2, 3] : [0, 1])) {
      const stopped = await trace(kind, { prefix, rebuild: !prefix, stopAfterReads });
      assert.deepEqual(stopped.slice(-3).map(e => e.action), ['reach', 'stop', 'stopped']);
      assert.equal(stopped.at(-1).step.operation, 'position-saved');
      if (stopAfterReads === (prefix ? 3 : 1)) coverage(stopped);
      else assert.throws(() => coverage(stopped), /missing file bytes/);
    }
    for (const read of rows.filter(e => e.step.operation === 'read' && e.detail.key === (prefix ? 'suffix' : 'base'))) {
      const early = change(rows, 'position-saved', e => ({ ...e, sequence: read.sequence - 0.5 }));
      assert.throws(() => checkOpen(early, owner, fixture), /read must precede position-saved/);
    }
  }
});

test('a stop after a save requires header, index and trailer even when every page was read', async () => {
  const events = await trace('process', { prefix: true, stopAfterReads: 3 });
  const owner = checkRestart(events, 'shard', 'process');
  const coverage = rows => checkPersistedReads(rows, owner, 'alarm', [base, suffix], 1n);
  const ranges = parts => change(events, 'read', e => {
    if (e.detail.key !== 'suffix') return e;
    if (e.detail.begin !== 0) return [];
    return parts.map(([begin, end], i) => ({
      ...e, sequence: e.sequence + i / parts.length, step: { ...e.step, position: 'alarm/suffix/' + begin },
      detail: { ...e.detail, begin, end },
    }));
  });
  coverage(events);
  coverage(ranges([[0, 140], [140, 150], [150, 174]]));
  for (const parts of [[[105, 140]], [[1, 174]], [[0, 146], [147, 174]], [[0, 173]]]) {
    assert.throws(() => coverage(ranges(parts)), /missing file bytes/);
  }
  const host = await trace('host', { rebuild: true, stopAfterReads: 1 });
  const hostOwner = checkRestart(host, 'shard', 'host');
  const pagesOnly = change(host, 'read', e => ({ ...e, detail: { ...e.detail, begin: 110, end: 168 } }));
  assert.throws(() => checkPersistedReads(pagesOnly, hostOwner, 'root', [base], 0n), /missing file bytes/);
});

test('stopped reads and saves must belong to the returning owner and its opening', async () => {
  for (const kind of ['host', 'process']) {
    const alarm = kind === 'process';
    const database = alarm ? 'alarm' : 'root';
    const rows = await trace(kind, { prefix: alarm, rebuild: !alarm, stopAfterReads: alarm ? 3 : 1 });
    const owner = checkRestart(rows, 'shard', kind);
    const coverage = events => checkPersistedReads(events, owner, database, alarm ? [base, suffix] : [base],
      alarm ? 1n : 0n);
    coverage(rows);
    for (const op of ['first-open', 'read', 'position-saved']) {
      for (const [field, value, reason] of [['node', 'node-2', /wrong node/], ['case', 'foreign', /restart case/],
        ['attempt', 2, /wrong attempt/], ['instance', 'old', /wrong process/], ['term', 7n, /wrong term/]]) {
        const target = ['instance', 'term'].includes(field) ? 'detail' : 'step';
        const foreign = change(rows, op, e => e.step.position === database || e.detail.parent === database ?
          { ...e, [target]: { ...e[target], [field]: value } } : e);
        assert.throws(() => coverage(foreign), reason);
      }
    }
    const premature = change(rows, 'first-open', e => ({ ...e, sequence: owner.sequence }));
    assert.throws(() => coverage(premature), /opened before term/);
  }
});

test('a term 7 snapshot excludes a late term 6 alarm suffix before choosing the cut', async () => {
  const files = [base, { ...suffix, term: 6n }];
  const rows = await trace('process', { prefix: true });
  const owner = checkRestart(rows, 'shard', 'process');
  const alarm = { ...match, database: 'alarm', trigger: 'alarm', files,
    published: { key: 'alarm-cut', term: 8n, start: 3n, files } };
  const advanced = change(rows, 'position-saved', e => ({ ...e, detail: { ...e.detail, recordedTerm: 6n } }));
  assert.throws(() => checkOpen(advanced, owner, alarm), /saved position/);
  const expected = change(await trace('process'), 'first-open',
    e => ({ ...e, detail: { ...e.detail, trigger: 'alarm' } }));
  const listed = change(expected, 'listing', e => ({ ...e, detail: { ...e.detail, count: 2 } }));
  checkOpen(listed, owner, { ...match, trigger: 'alarm', files, published: { ...match.published, files } });
});

test('fallback still needs the actual recorded position or evidence consistent with absence', async () => {
  const contradictory = await trace('process', { rebuild: true });
  for (const position of [null, { ...match.position, term: 6n }, { ...match.position, checksum: 1n },
    { ...match.position, through: 3n }]) {
    const check = rows => checkOpen(rows, checkRestart(rows, 'shard', 'process'), { ...match, position });
    const rows = await trace('process', { rebuild: true, position, repair: false });
    check(rows);
    assert.throws(() => check(contradictory), /recorded position|absent position/);
    assert.throws(() => check(change(contradictory, 'reopen-verified', () => [])),
      /recorded position|absent position/);
    if (!position) {
      assert.throws(() => check(change(contradictory, 'position-read', () => [])), /ineligible repair/);
      continue;
    }
    assert.throws(() => check(change(rows, 'position-read', () => [])), /expected one position-read/);
    assert.throws(() => check(change(rows, 'position-read', e =>
      ({ ...e, detail: { ...e.detail, openId: 24n } }))), /position open/);
    const unexpected = await trace('process', { rebuild: true, position });
    assert.throws(() => check(unexpected), /ineligible repair/);
  }
});

test('corrupt local pages cannot hide a skipped or unrelated exclusive repair', async () => {
  const rebuilt = await trace('process', { rebuild: true, ok: false });
  const pinned = await trace('process', { rebuild: true });
  const reused = await trace('process');
  for (const local of [Buffer.concat([a, c]), Buffer.concat([b, a])]) {
    const check = rows => checkOpen(rows, checkRestart(rows, 'shard', 'process'), { ...match, local });
    check(rebuilt);
    check(pinned);
    assert.throws(() => check(reused), /missing file bytes/);
    assert.throws(() => check(change(rebuilt, 'reopen-verified', () => [])), /expected one reopen-verified/);
    assert.throws(() => check(change(rebuilt, 'reopen-verified', e =>
      ({ ...e, detail: { ...e.detail, openId: 24n } }))), /verification open/);
  }
});

test('a zero record skips repair even when the bucket has since advanced', async () => {
  const rows = await trace('process', { rebuild: true });
  const zero = { term: 0n, through: 0n, checksum: 0n, pageSize: 0, frames: 0 };
  const events = change(rows, 'position-read', e => ({ ...e, detail: {
    ...e.detail, recordedTerm: 0n, through: 0n, checksum: 0n, pageSize: 0, frames: 0,
  } }));
  const check = input => checkOpen(input, checkRestart(input, 'shard', 'process'),
    { ...match, position: zero, endpoint: null, local: Buffer.alloc(0) });
  check(change(events, 'reopen-verified', () => []));
  assert.throws(() => check(events), /repair at zero/);
});

test('a refused final write cannot advance even an internally consistent recovery history', async () => {
  const refusal = { position: 'setup', pages: [a, b] };
  const fixture = { ...match, refusal, published: { ...match.published, files: [base] } };
  const check = (rows, input = fixture) => checkOpen(rows, checkRestart(rows, 'shard', 'process'), input);
  const events = await trace('process', { refusal: true });
  check(events);
  const rebuilt = await trace('process', { refusal: true, rebuild: true, ok: false });
  check(rebuilt);

  // The same suffix is legitimate in the alarm case with a newer committed
  // log. Here the only operation after commit 1 was refused. Both the
  // listing and the served image include that change, so replay alone agrees.
  const advanced = await trace('process', { refusal: true, prefix: true });
  const later = { ...match, database: 'alarm', trigger: 'alarm', files: [base, suffix],
    published: { key: 'alarm-cut', term: 8n, start: 3n, files: [base, suffix] } };
  check(await trace('process', { prefix: true }), later);
  assert.throws(() => check(advanced, { ...later, refusal }), /confirmed position changed/);
  assert.throws(() => check(events, { ...match, refusal }), /refused write uploaded/);
  assert.throws(() => check(events, { ...fixture, refusal: { ...refusal, pages: [b, a] } }), /confirmed pages/);
  const replace = (op, detail) => change(events, op, e => ({ ...e, detail: { ...e.detail, ...detail } }));
  // Losing a confirmed commit is wrong even when it rewrote identical pages.
  assert.throws(() => check(replace('seed', { through: 2n })), /confirmed position changed/);
  for (const outcome of ['REFUSED', 'NOT_CONFIRMED', 'TIMEOUT']) {
    assert.throws(() => check(replace('seed', { outcome })), /unconfirmed seed/);
  }
  for (const outcome of ['CONFIRMED', 'NOT_CONFIRMED', 'TIMEOUT']) {
    assert.throws(() => check(replace('attempt', { outcome })), /no definite refusal/);
  }
  for (const op of ['seed', 'attempt']) {
    assert.throws(() => check(replace(op, { database: 'sibling' })), /setup database/);
    assert.throws(() => check(change(events, op, e => ({ ...e, action: 'observe' }))), /setup receipt/);
    for (const [field, value] of [['case', 'other'], ['node', 'node-2']]) {
      assert.throws(() => check(change(events, op, e =>
        ({ ...e, step: { ...e.step, [field]: value } }))), /setup case|setup node/);
    }
  }
  for (const sequence of [1, 99]) {
    assert.throws(() => check(change(events, 'attempt', e => ({ ...e, sequence }))), /must precede/);
  }
});

test('a changed boot rebuilds even an exact match', async () => {
  const rows = await trace('host', { rebuild: true });
  checkOpen(rows, checkRestart(rows, 'shard', 'host'), match);
  for (const operation of ['position-read', 'reopen-verified']) {
    const probed = change(rows, 'shipper-prepared', e => [e, { ...e, step: { ...e.step, operation } }]);
    assert.throws(() => checkOpen(probed, checkRestart(probed, 'shard', 'host'), match), /host cache probe/);
  }
  assert.throws(() => checkRestart(rows, 'shard', 'process'), /wrong boot/);
  const trusted = await trace('host');
  assert.throws(() => checkOpen(trusted, checkRestart(trusted, 'shard', 'host'), match), /missing file bytes/);
});

test('foreign directory refuses startup before reuse', () => withBarriers('foreign', async barriers => {
  const event = name => barriers.step(node, name, 'directory', 1);
  barriers.observe(event('start'), { instance: 'new', cluster: 'one', directory: 'two' });
  barriers.observe(event('startup-refused'), { instance: 'new', reason: 'cluster-mismatch' });
  checkForeign(barriers.events, node);
  for (const [op, detail] of [['start', { directory: 'one' }], ['startup-refused', { instance: 'other' }]]) {
    assert.throws(() => checkForeign(change(barriers.events, op, e =>
      ({ ...e, detail: { ...e.detail, ...detail } })), node), assert.AssertionError);
  }
  const rows = change(barriers.events, 'start', e => [e, { ...e, step: event('first-open') }]);
  assert.throws(() => checkForeign(rows, node), /work before refusal/);
}));

test('a repeated gap fails while an empty directory starts at one', async () => {
  const events = await trace('process');
  const owner = checkRestart(events, 'shard', 'process');
  const empty = { database: 'empty', files: [], result: null, trigger: 'request',
    published: { key: 'empty-cut', term: 8n, start: 1n, files: [] } };
  const checkEmpty = rows => checkOpen(rows, owner, empty);
  checkEmpty(events);
  for (const bad of [{ recordedTerm: owner.term }, { checksum: checksum([]) }, { through: 1n }]) {
    assert.throws(() => checkEmpty(change(events, 'position-saved', e =>
      ({ ...e, detail: { ...e.detail, ...bad } }))), /saved position/);
  }
  function twoPages(second, token = 'more') {
    return change(events, 'listing', e => e.detail.parent !== 'empty' ? e : [
      { ...e, detail: { ...e.detail, next: token } },
      { ...e, step: { ...e.step, position: 'empty/list/2' }, sequence: e.sequence + 0.5,
        detail: { ...e.detail, cursor: token, ...second } },
    ]);
  }
  checkEmpty(twoPages({}));
  const sent = events.find(e => e.step.position === 'empty' && e.step.operation === 'cut-before');
  const unfinished = twoPages({}).map(e => e.step.position === 'empty/list/2' ?
    { ...e, sequence: sent.sequence + 0.5 } : e);
  assert.throws(() => checkEmpty(unfinished), /unfinished listing/);
  function walk(tokens) {
    return change(events, 'listing', e => e.detail.parent !== 'empty' ? e : tokens.map((next, i) => ({
      ...e, step: { ...e.step, position: 'empty/list/' + (i + 1) }, sequence: e.sequence + i / tokens.length,
      detail: { ...e.detail, cursor: tokens[i - 1] ?? '', next },
    })));
  }
  checkEmpty(walk(['x', 'y', '']));
  assert.throws(() => checkEmpty(walk(['x', 'x', ''])), /repeated listing token/);
  assert.throws(() => checkEmpty(walk(['x', 'y', 'x', ''])), /repeated listing token/);
  assert.throws(() => checkEmpty(twoPages({}, 1)), /listing continuation/);
  // A second scan after the cut sees the marker. It cannot establish
  // emptiness, and must not invalidate the completed initial walk.
  const answered = events.find(e => e.step.position === 'empty' && e.step.operation === 'cut-answer');
  const initial = events.find(e => e.detail?.parent === 'empty');
  const after = { ...initial, sequence: answered.sequence + 0.5,
    step: { ...initial.step, position: 'empty/list/after' },
    detail: { ...initial.detail, scan: 2, count: 1 } };
  checkEmpty([...events, after]);
  for (const bad of [{ ok: false, error: 'timeout' }, { count: 1 }, { cursor: 'wrong' }, { next: 'more' }]) {
    assert.throws(() => checkEmpty(twoPages(bad)), /listing/);
  }
  assert.throws(() => checkEmpty(change(events, 'listing', () => [])), /listing/);
  for (const bad of [{ offset: 1 }, { count: 1 }, { openAttempt: 2 }]) {
    assert.throws(() => checkEmpty(change(events, 'listing', e =>
      ({ ...e, detail: { ...e.detail, ...bad } }))), /listing/);
  }
  for (const sequence of [1, 999]) {
    assert.throws(() => checkEmpty(change(events, 'listing', e => ({ ...e, sequence }))), /listing/);
  }
  assert.throws(() => checkEmpty(change(events, 'position-saved', e =>
    [e, { ...e, step: { ...e.step, operation: 'reopen-verified' } }])), /repair at zero/);
  assert.throws(() => checkOpen(change(events, 'commit', e =>
    ({ ...e, detail: { ...e.detail, number: 2n } })), owner, empty), /next commit/);
  const check = rows => checkBroken(rows, owner, 'broken', 'gap');
  check(events);
  assert.throws(() => check(change(events, 'result', e => ({ ...e, detail: { value: '' } }))), /error/);
  for (const operation of ['serve', 'commit']) {
    const served = change(events, 'first-open', e => [e, { ...e, step: { ...e.step, operation } }]);
    assert.throws(() => check(served), /served broken chain/);
  }
  assert.throws(() => check(events.filter(e => e.detail?.scan !== 1)), /listing/);
  for (const scan of [1, 2]) {
    const revise = (id, update) => change(events, 'listing',
      e => e.step.position === 'broken/list/' + scan + '/' + id ? update(e) : e);
    for (const bad of [{ offset: 1 }, { cursor: 'resumed' }, { openAttempt: 2 }]) {
      assert.throws(() => check(revise(1, e => ({ ...e, detail: { ...e.detail, ...bad } }))), /listing/);
    }
    assert.throws(() => check(revise(2, () => [])), /listing/);
    assert.throws(() => check(revise(2, e => ({ ...e, detail: { ...e.detail, ranges: [[2n, 2n]] } }))),
      /gap ranges/);
    for (const bad of [{ next: 'unfinished' }, { offset: 0 }, { cursor: 'other' }, { count: 2 }]) {
      assert.throws(() => check(revise(2, e => ({ ...e, detail: { ...e.detail, ...bad } }))), /listing/);
    }
  }
  assert.throws(() => check(change(events, 'listing', e => ({ ...e, detail: { ...e.detail, scan: 1 } }))),
    /listing/);
});
