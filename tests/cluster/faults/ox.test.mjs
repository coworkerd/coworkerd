import assert from 'node:assert/strict';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { oxPosition, oxReceiver, oxShardPosition } from './ox.mjs';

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
