import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { oxPosition, oxReceiver } from './ox.mjs';

// Only the disposable worker reads the bucket credentials. Keep them
// out of arguments, the environment and the barrier trace.
async function runWorker(binary, barriers, {
  node, database, instance, term, directory, bucket, shards = 1,
}, action, onEvent) {
  assert.equal(database.number, 0, 'this probe opens a root');
  const input = [bucket.port, bucket.name, bucket.accessKey, bucket.secretKey, bucket.format,
    bucket.clusterId, database.namespaceId, database.objectId, instance, term,
    action];
  assert.ok(input.every(v => v != null && String(v) && !/[\r\n\0]/.test(v)), 'invalid worker input');
  assert.ok(/^ox-[a-z0-9-]+$/.test(bucket.name), 'expected disposable bucket');
  const channel = oxReceiver(barriers, node);
  assert.ok(Number.isSafeInteger(shards) && shards > 0 && shards <= 0xffffffff);
  const args = shards === 1 ? [] : [String(shards)];
  const child = spawn(binary, args, { cwd: directory, stdio: ['pipe', 'pipe', 'inherit'],
    env: { PATH: process.env.PATH }, signal: barriers.signal });
  const closed = once(child, 'close');
  // An early spawn failure or disconnect can race a held observation.
  closed.then(channel.close, channel.close);
  child.stdin.on('error', () => channel.close());
  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  try {
    child.stdin.write(input.join('\n') + '\n');
    let sequence = 0;
    for await (const line of lines) {
      const { receiptId, operation, detail } = JSON.parse(line);
      assert.equal(receiptId, String(++sequence), 'out-of-order open event');
      assert.equal(detail.instance, instance, 'foreign worker');
      assert.equal(detail.term, String(term), 'foreign term');
      const { step, value } = await onEvent(operation, receiptId, detail, sequence);
      const reply = await channel.receive({ step, receiptId, detail: value });
      assert.ok(reply && !child.stdin.destroyed, 'closed open channel');
      child.stdin.write(reply.receiptId + '\n');
    }
    const [code] = await closed;
    assert.equal(code, 0, 'first open failed');
  } finally {
    channel.close();
    lines.close();
    child.stdin.destroy();
    if (child.exitCode === null && child.signalCode === null) child.kill();
    await closed.catch(() => {});
  }
}

// A replacement process always gets a different attempt.
export async function oxOpen(binary, barriers, options) {
  const { node, requestId, database, attempt, instance, write = false, broken = false, persist = false, prune = false } = options;
  const guarded = ['guarded', 'paired', 'orphan'].includes(write);
  assert.ok(write === true || write === false || guarded, 'unknown write mode');
  assert.ok([broken, persist, write, prune].filter(Boolean).length <= 1,
    'choose one first-open fixture');
  const action = broken ? 'broken' : persist ? 'persist' : prune ? 'prune' : guarded ? write : write ? 'write' : 'open';
  const work = { requestId, database };
  const parent = oxPosition(work);
  let served = false, answered = false, cut;
  let refused = false;
  const publication = ['commit', 'confirmed', 'small-log-before', 'small-log-after'];
  const orphanHistory = ['commit', 'flush', 'partner-send', 'partner-flush', 'partner-ack', 'confirmed'];
  const admission = ['admission-before', 'admission-granted', 'admission-live', 'local-commit'];
  const after = write === 'orphan' ? orphanHistory : publication;
  const tail = guarded ? [...admission, ...after] : write ? [...after] : [];
  let wal, cursor = '';
  const tokens = new Set();
  await runWorker(binary, barriers, options, action, async (operation, receiptId, detail, sequence) => {
    assert.ok(!refused, 'open continued after refusal');
    if (sequence === 1) assert.equal(operation, 'first-open', 'missing open trigger');
    if (served) assert.equal(operation, tail.shift(), 'invalid post-open sequence');
    else assert.ok(!publication.includes(operation) && !admission.includes(operation) &&
      !orphanHistory.includes(operation), 'write before service');
    if (operation !== 'listing') assert.equal(cursor, '', 'unfinished listing');
    if (operation === 'cut-before') cut = detail.key;
    if (operation === 'cut-after' || (operation === 'cut-answer' && cut)) {
      assert.equal(detail.key, cut, 'different cut');
    }
    if (operation === 'cut-answer') answered = true;
    if (operation === 'read' || operation === 'serve') assert.ok(answered, 'missing cut answer');
    const part = ['read', 'listing'].includes(operation) ? receiptId : undefined;
    const position = part ? oxPosition({ ...work, part }) : parent;
    const step = barriers.step(node, operation, position, attempt);
    const value = { instance, term: BigInt(detail.term), key: detail.key };
    if (guarded && served) {
      const id = { walOpen: BigInt(detail.walOpen), walSequence: BigInt(detail.walSequence) };
      if (operation === 'admission-before') wal = id;
      assert.deepEqual(id, wal, 'different WAL attempt');
      Object.assign(value, id);
    }
    if (part) Object.assign(value, { parent, openAttempt: attempt });
    switch (operation) {
      case 'first-open': value.trigger = 'request'; break;
      case 'listing': {
        const page = detail.storePage;
        assert.equal(page?.success, true, 'missing store response');
        assert.equal(page.requestCursor, cursor, 'foreign listing cursor');
        assert.equal(typeof page.nextToken, 'string');
        if (!cursor) tokens.clear();
        cursor = page.nextToken;
        if (cursor) {
          assert.ok(!tokens.has(cursor), 'repeated listing cursor');
          tokens.add(cursor);
        }
        value.offset = Number(detail.offset);
        value.count = Number(detail.size);
        value.pageId = receiptId;
        assert.ok(Number.isSafeInteger(page.count) && page.count >= value.count && value.count >= 0);
        if (page.count) {
          assert.ok(page.firstKey.startsWith(detail.key) && page.lastKey.startsWith(detail.key));
        } else assert.ok(page.firstKey === '' && page.lastKey === '');
        // Keep raw store cursors in the fixture, outside the barrier trace.
        options.onListing?.({ ...page, pageId: receiptId, step, openAttempt: attempt });
        break;
      }
      case 'read':
        value.begin = Number(detail.offset);
        value.end = value.begin + Number(detail.size);
        assert.ok(Number.isSafeInteger(value.begin) && value.begin >= 0 &&
          Number.isSafeInteger(value.end) && value.end > value.begin && detail.etag, 'bad range');
        value.etag = detail.etag;
        break;
      case 'cut-before':
      case 'cut-after':
      case 'cut-answer':
        value.start = BigInt(detail.through);
        break;
      case 'serve':
        assert.equal(broken, false, 'served a broken history');
        value.through = BigInt(detail.through);
        served = true;
        break;
      case 'recovery-error':
        assert.ok(broken && !served && !answered && detail.key, 'unexpected recovery error');
        refused = true;
        barriers.clientResult(barriers.step(node, 'result', parent, attempt), { error: detail.key });
        break;
      case 'position-saved':
        assert.ok(persist && answered && !served && detail.key && detail.etag, 'unexpected position save');
        value.through = BigInt(detail.through);
        value.etag = detail.etag;
        value.bytes = Number(detail.size);
        break;
      case 'covered-delete':
        assert.ok(prune && answered && !served && detail.key, 'unexpected covered deletion');
        break;
      case 'admission-before':
      case 'admission-granted':
      case 'admission-live':
        break;
      case 'local-commit':
        value.number = BigInt(detail.through);
        break;
      case 'commit':
      case 'flush':
      case 'partner-send':
      case 'partner-flush':
      case 'partner-ack':
        value.preChecksum = BigInt(detail.preChecksum);
        value.postChecksum = BigInt(detail.postChecksum);
        value.pageSize = detail.pageSize;
        value.number = BigInt(detail.through);
        break;
      case 'confirmed':
        value.number = BigInt(detail.through);
        value.outcome = 'CONFIRMED';
        break;
      case 'small-log-before':
      case 'small-log-after':
        value.number = BigInt(detail.through);
        break;
      default: throw new Error('unexpected open event');
    }
    if (write === 'orphan' && orphanHistory.includes(operation)) {
      const partner = operation.startsWith('partner-') ? detail.key : undefined;
      const record = { term: BigInt(detail.term), number: BigInt(detail.through),
        before: BigInt(detail.preChecksum), after: BigInt(detail.postChecksum),
        size: detail.pageSize, time: BigInt.asIntN(64, BigInt(detail.offset)), bytes: Number(detail.size) };
      await options.onCommitObservation?.({ op: operation, partner, record, live: true });
    }
    return { step, value };
  });
  assert.ok((broken ? refused : served) && !tail.length, 'worker exited before completing the open');
}

// Start a new partner process after both producers have exited. A caller
// can stop it after the conditional PUT, then retry from the same journal.
export async function oxDrainPartner(binary, barriers, options) {
  const { node, instance, database, requestId, attempt, commit } = options;
  assert.equal(node, 'second');
  assert.equal(instance, 'other');
  const position = oxPosition({ database, requestId, partnerId: node });
  const events = ['partner-recovered', 'partner-hint-before', 'partner-hint-after',
    'partner-log-before', 'partner-log-after', 'partner-settled'];
  let name;
  await runWorker(binary, barriers, options, 'partner-drain', (operation, receiptId, detail) => {
    assert.equal(operation, events.shift(), 'wrong partner operation');
    const point = {
      number: BigInt(detail.through), pageSize: detail.pageSize,
      preChecksum: BigInt(detail.preChecksum), postChecksum: BigInt(detail.postChecksum),
    };
    for (const [field, value] of Object.entries(point)) {
      assert.equal(value, commit[field], 'foreign partner commit');
    }
    if (operation.endsWith('-before')) {
      assert.ok(detail.key, 'missing partner key');
      name = detail.key;
    }
    if (operation.endsWith('-after')) assert.equal(detail.key, name, 'different partner key');
    const step = barriers.step(node, operation, position, attempt);
    return { step, value: { instance, term: BigInt(detail.term), key: detail.key, ...point } };
  });
  assert.equal(events.length, 0, 'missing partner receipt');
}
