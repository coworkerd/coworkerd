import assert from 'node:assert/strict';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { loseReply } from './owner-reply.mjs';

const row = { id: 7, value: 'seven' };

test('only the caller sees the lost reply and the owner stops after the write', async () => {
  let stored, stopped = false;
  const processes = new Map([['owner', {
    stop() { assert.deepEqual(stored, row); stopped = true; },
    restore() { stopped = false; },
  }]]);
  await withBarriers('lost-reply', async b => {
    const step = b.step('owner', 'reply-before', row.id, 2);
    await loseReply(b, step, row, input => {
      assert.equal(stopped, false);
      stored = input;
      return { saved: input.id };
    }, receipt => {
      assert.equal(stopped, true);
      assert.deepEqual(receipt, { saved: row.id });
      assert.deepEqual(b.clientResults, []);
    });
    assert.equal(stopped, false);
    assert.deepEqual(b.events.map(e => e.action),
      ['hold', 'reach', 'stop', 'stopped', 'release', 'client', 'restore', 'restored']);
    const [client] = b.clientResults;
    assert.deepEqual(client.step, b.step('owner', 'write', row.id, 2));
    assert.deepEqual(client.detail, { database: 0, ...row, outcome: 'uncertain', error: 'ECONNRESET' });
  }, { processes });
});

test('a failed upstream request is not a lost successful response', async () => {
  await assert.rejects(withBarriers('bad-write', b => loseReply(b, b.step('owner', 'reply-before', row.id, 1),
    row, () => { throw new Error('upstream failed'); }, () => assert.fail())), /upstream failed/);
});
