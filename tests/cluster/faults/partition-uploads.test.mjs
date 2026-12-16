import assert from 'node:assert/strict';
import test from 'node:test';
import { UploadGate } from './partition-uploads.mjs';

const namespaceId = 'a'.repeat(64);
const roots = ['node-1', 'node-2'].map((nodeId, i) => ({ nodeId, namespaceId, objectId: String(i).repeat(64) }));
const upload = ({ objectId }) => 'do/' + namespaceId + '/objects/' + objectId + '/opaque';

test('only the selected owner uploads wait, including later attempts, and snapshots are immutable', async () => {
  const gate = new UploadGate();
  const [a, b] = roots;
  assert.equal(gate.put(a.nodeId, upload(a)).wait, undefined);
  gate.arm(roots);
  for (const [node, key] of [
    [a.nodeId, 'members/node-1/update'], [a.nodeId, 'do/' + namespaceId + '/shards/76/opaque'],
    [a.nodeId, upload(b)], [b.nodeId, upload(a)], ['node-3', upload(a)],
    [a.nodeId, upload({ objectId: 'c'.repeat(64) })],
  ]) assert.equal(gate.put(node, key).wait, undefined);
  const attempts = [a, b, b].map(root => gate.put(root.nodeId, upload(root)));
  const parked = attempts.map(async event => {
    await event.wait;
    event.forward();
    event.finish(200);
  });
  await new Promise(resolve => setImmediate(resolve));
  const held = gate.status().events.filter(e => e.held);
  assert.equal(held.length, 3);
  assert.ok(held.every(e => !e.sent && !e.end));
  gate.release();
  await Promise.all(parked);
  assert.ok(held.every(e => !e.sent && !e.end));
  const completed = gate.status().events.filter(e => e.held);
  assert.ok(completed.every(e => e.sent > held.at(-1).arrival && e.sent < e.end && e.status === 200));
  assert.equal(gate.put(a.nodeId, upload(a)).wait, undefined);
  assert.throws(() => gate.arm(roots));
});

test('an invalid, duplicate or ambiguous owner cannot arm a partial gate', () => {
  const [a, b] = roots;
  const gate = new UploadGate();
  for (const invalid of [[a, a], [a, { ...b, objectId: a.objectId }], [a, { ...b, objectId: '' }], [a]]) {
    assert.throws(() => gate.arm(invalid));
    assert.equal(gate.status().state, 'open');
  }
  gate.arm(roots);
  gate.release();
  gate.release();
  assert.equal(gate.status().state, 'released');
});
