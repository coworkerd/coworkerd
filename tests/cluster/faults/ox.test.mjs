import assert from 'node:assert/strict';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { oxPosition, oxReceiver, oxRestart, oxShardPosition } from './ox.mjs';

const database = { namespaceId: 'ns', objectId: 'obj', number: 7 };
const shard = { namespaceId: 'ns', shard: 2, generation: 1, term: 18446744073709551615n };
const work = { requestId: 'tester/3', database };

test('positions preserve the full database, partner, term and range', () => {
  assert.equal(oxPosition(work), '["tester/3","ns","obj",7,"",""]');
  assert.equal(oxPosition({ ...work, partnerId: 'q', part: 'a/b' }),
    '["tester/3","ns","obj",7,"q","a/b"]');
  assert.notEqual(oxPosition({ ...work, partnerId: 'p', part: 'a/b' }),
    oxPosition({ ...work, partnerId: 'p/a', part: 'b' }));
  assert.equal(oxShardPosition(shard), '["ns",2,1,"18446744073709551615","0","",""]');
  assert.equal(oxShardPosition({ ...shard, term: '12', commit: 9n, partnerId: 'p', part: 'x' }),
    '["ns",2,1,"12","9","p","x"]');
  for (const term of [2 ** 60, 1n << 64n, '07', -1, null]) assert.throws(() => oxShardPosition({ ...shard, term }));
  assert.throws(() => oxPosition({ ...work, database: { ...database, number: 2 ** 32 } }));
  assert.throws(() => oxPosition({ ...work, requestId: '' }));
});

test('a held start neither stalls a partner nor answers a competing proposal', async () => {
  await withBarriers('ox-open', async b => {
    const channel = oxReceiver(b, 'candidate');
    const step = b.step('candidate', 'start-before', oxShardPosition({ ...shard, part: 'first' }), 1);
    const other = b.step('candidate', 'start-before', oxShardPosition({ ...shard, part: 'next' }), 1);
    const retry = b.step('candidate', 'start-before', step.position, 2);
    const hold = b.hold(step);
    const message = { step: { ...step }, receiptId: 'open', detail: { start: 'OPEN' } };
    let answered = false;
    const pending = channel.receive(message).then(receipt => {
      answered = true;
      return receipt;
    });
    message.step.attempt++;
    message.receiptId = 'new';
    message.detail.start = 'VOID';
    assert.deepEqual(await hold.reached, { start: 'OPEN' });
    const partner = oxReceiver(b, 'peer');
    const page = b.step('peer', 'finish-page', oxPosition({ ...work, part: '2' }), 1);
    assert.deepEqual(await partner.receive({ step: page, receiptId: 'finish', detail: { next: '' } }),
      { step: page, receiptId: 'finish' });
    assert.deepEqual(await channel.receive({ ...message, step: other }), { step: other, receiptId: 'new' });
    assert.deepEqual(await channel.receive({ step: retry, receiptId: 'retry' }), { step: retry, receiptId: 'retry' });
    await assert.rejects(channel.receive({ step: page, receiptId: 'bad' }), /foreign/);
    await assert.rejects(channel.receive({ step: { ...step, case: 'other' }, receiptId: 'bad' }), /foreign/);
    await assert.rejects(channel.receive({ step: { ...retry, attempt: 3 }, receiptId: 'open' }), /repeated/);
    const repeated = assert.rejects(channel.receive({ step, receiptId: 'copy' }), /repeated/);
    assert.equal(answered, false, 'answered a held operation');
    hold.release();
    await repeated;
    assert.deepEqual(await pending, { step, receiptId: 'open' });
    assert.deepEqual(b.clientResults, []);
  });
});

test('a callback from an old process cannot answer its replacement', async () => {
  await withBarriers('ox-return', async b => {
    const first = oxReceiver(b, 'holder');
    const step = b.step('holder', 'cut-after', oxPosition(work), 1);
    const old = b.hold(step);
    const late = first.receive({ step, receiptId: 'old', detail: { term: '5' } });
    await old.reached;
    first.close();
    const next = oxReceiver(b, 'holder');
    const retry = b.step('holder', 'cut-after', oxPosition(work), 2);
    const gate = b.hold(retry);
    const reused = assert.rejects(next.receive({ step, receiptId: 'again' }), /repeated/);
    const pending = next.receive({ step: retry, receiptId: 'next', detail: { term: '6' } });
    assert.deepEqual(await Promise.race([gate.reached, pending]), { term: '6' });
    old.release();
    await reused;
    assert.equal(await late, null);
    assert.equal(await first.receive({ step: retry, receiptId: 'stale' }), null);
    gate.release();
    assert.deepEqual(await pending, { step: retry, receiptId: 'next' });
  });
});

test('teardown unblocks a held hint without sending a successful receipt', async () => {
  let pending;
  await withBarriers('ox-hint', async b => {
    const step = b.step('candidate', 'hint-before', oxPosition(work), 1);
    const hold = b.hold(step);
    pending = oxReceiver(b, 'candidate').receive({ step, receiptId: 'hint' });
    // Cleanup runs in reverse order. Check cancellation while this
    // connection is still open, before the receiver's close callback.
    b.onCleanup(async () => assert.equal(await pending, null));
    await hold.reached;
  });
  assert.equal(await pending, null);
});

const processOpen = { instance: 'new', term: 8n, openId: 23n };
const recorded = { ...processOpen, recordedTerm: 7n, through: 1n, checksum: 1n << 63n, frames: 2, pageSize: 512 };
const prepared = { ...processOpen, source: 'local', frames: 2, walGeneration: 'first' };
const write = { ...prepared, request: 5n, number: 2n, preChecksum: recorded.checksum, postChecksum: 9n, pageSize: 512 };

function restart(b, sameBoot = true) {
  const position = oxPosition(work);
  const step = op => b.step('candidate', op, position, 1);
  const probe = oxRestart(b, { node: 'candidate', position, attempt: 1, ...processOpen, sameBoot });
  return { step, probe, record: (op, ...args) => probe.observe(step(op), ...args) };
}

test('restart isolates delivery from WAL publication, persistence and confirmation', async () => {
  await withBarriers('ox-write', async b => {
    const { step, probe, record } = restart(b);
    const bytes = Buffer.alloc(536, 73);
    assert.throws(() => record('reopen-verified', { ...processOpen, ok: true }), /unbound/);
    record('position-read', recorded);
    record('checkpoint-request', prepared);
    assert.throws(() => record('shipper-prepared', prepared), /unverified/);
    record('reopen-verified', { ...processOpen, ok: true });
    assert.throws(() => record('commit', write, bytes), /unprepared/);
    record('shipper-prepared', prepared);
    record('wal-published', { ...write, endFrame: 3 });
    for (const patch of [{ instance: 'old' }, { openId: 22n }, { term: 7n }, { request: 6n }, { walGeneration: 'next' }]) {
      assert.throws(() => record('commit', { ...write, ...patch }, bytes), /wrong/);
    }
    for (const patch of [{ position: oxPosition({ ...work, database: { ...database, number: 8 } }) }, { attempt: 2 }]) {
      assert.throws(() => probe.observe({ ...step('commit'), ...patch }, write, bytes), /foreign/);
    }
    assert.throws(() => record('commit', write), /missing/);
    record('commit', { ...write, bytes }, bytes);
    bytes.fill(0);
    assert.throws(() => record('commit', write, bytes), /duplicate/);
    record('position-saved', { ...recorded, recordedTerm: 8n, through: 2n, checksum: 9n, frames: 3 });
    assert.deepEqual(b.events.map(e => e.step.operation), ['position-read', 'checkpoint-request',
      'reopen-verified', 'shipper-prepared', 'wal-published', 'commit', 'position-saved']);
    const delivery = b.events.at(-2);
    const { source, frames, ...expected } = write;
    assert.deepEqual(delivery.detail, expected);
    assert.equal(b.events.at(-3).detail.endFrame, 3);
    assert.throws(() => probe.takeFrames({ ...step('commit'), attempt: 2 }), /wrong delivery/);
    assert.deepEqual(probe.takeFrames(delivery.step), Buffer.alloc(536, 73));
    assert.throws(() => probe.takeFrames(delivery.step), /no pending/);
    assert.throws(() => record('confirmed', { ...write, number: 1n, outcome: 'CONFIRMED' }), /wrong confirmation/);
    record('confirmed', { ...write, outcome: 'NOT_CONFIRMED' });
    assert.equal(b.events.at(-1).detail.outcome, 'NOT_CONFIRMED');
    record('backfill-complete', { ...prepared, frames: 3 });
    assert.equal(b.events.at(-1).detail.frames, 3);
    assert.deepEqual(b.clientResults, []);
  });
});

test('restart distinguishes failed verification and changed boot from verified reuse', async () => {
  for (const sameBoot of [true, false]) {
    let take;
    await withBarriers('ox-rebuild', async b => {
      const { step, probe, record } = restart(b, sameBoot);
      record('position-read', recorded);
      record('reopen-verified', { ...processOpen, ok: !sameBoot });
      assert.throws(() => record('shipper-prepared', prepared), /unverified/);
      record('shipper-prepared', { ...prepared, source: 'bucket', frames: 0 });
      assert.equal(b.events.at(-1).detail.source, 'bucket');
      assert.equal(b.events.at(-2).detail.ok, !sameBoot);
      record('commit', write, Buffer.alloc(536, 12));
      take = () => probe.takeFrames(step('commit'));
    });
    assert.throws(take, /no pending/);
  }
});
