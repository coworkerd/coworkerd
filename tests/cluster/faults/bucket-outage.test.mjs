import assert from 'node:assert/strict';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { bucketOutage } from './bucket-outage.mjs';

const reads = ['GET', 'HEAD', 'LIST'];
const writes = ['PUT', 'POST', 'DELETE'];

test('read, write and combined cuts refuse only the selected bucket operations', async () => {
  await withBarriers('bucket-directions', async barriers => {
    const bucket = bucketOutage(barriers);
    for (const [change, mode, refused] of [
      [1, 'read', reads], [2, 'write', writes], [3, 'both', [...reads, ...writes]], [4, 'connected', []],
    ]) {
      bucket.set(mode);
      for (const op of [...reads, ...writes]) {
        const step = barriers.step('node-1', op, 'probe', change);
        let calls = 0;
        const reply = await bucket.request(step, () => {
          ++calls;
          return { status: 200, bytes: 'fixture bytes' };
        });
        const blocked = refused.includes(op);
        assert.equal(calls, blocked ? 0 : 1, mode + ' ' + op);
        assert.equal(reply?.status, blocked ? undefined : 200);
        const last = barriers.events.at(-1);
        assert.deepEqual(last.step, step);
        assert.deepEqual(last.detail, { mode, change, outcome: blocked ? 'refused' : 'returned' });
      }
    }
    assert.ok(!JSON.stringify(barriers.events).includes('fixture bytes'));
    assert.throws(() => bucket.set('other'), /unknown bucket fault/);
    await assert.rejects(bucket.request(barriers.step('node-1', 'other', 'probe', 1),
        () => assert.fail('unexpected dispatch')), /unknown bucket operation/);
  });
});

test('cut and restore while a poll, a cold read and a completed upload await replies', async () => {
  for (const mode of ['read', 'write', 'both']) {
    await withBarriers('bucket-in-flight', async barriers => {
      const bucket = bucketOutage(barriers);
      const steps = [['LIST', 'poll'], ['GET', 'cold'], ['PUT', 'log']].map(
          ([op, position]) => barriers.step('node-1', op, position, 1));
      const holds = steps.map(step => barriers.hold(step));
      const requests = steps.map(step => bucket.request(step, () => ({ status: 200 })));
      // A refusal or rejection before the operation cannot reach its
      // response hold. Surface that result instead of waiting for the gate.
      await Promise.all(holds.map(async (gate, i) => {
        const receipt = await Promise.race([gate.reached, requests[i]]);
        assert.deepEqual(receipt, { status: 200 });
      }));
      bucket.set(mode);
      bucket.set('connected');
      for (const gate of holds) gate.release();
      const results = (await Promise.all(requests)).map(reply => reply?.status);
      const read = mode === 'write' ? 200 : undefined;
      assert.deepEqual(results, [read, read, mode === 'read' ? 200 : undefined]);
      for (const [i, step] of steps.entries()) {
        const events = barriers.events.filter(e => e.action === 'observe' && e.step.position === step.position);
        assert.deepEqual(events.map(e => e.detail.outcome), ['sent', results[i] ? 'returned' : 'lost']);
      }
    }, { timeoutMs: 5000 });
  }
});
