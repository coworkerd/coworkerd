import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { termName } from './ownership-chain.mjs';
import { checkReplay } from './ownership-receipts.case.mjs';

const root = { namespaceId: 'a'.repeat(64), shard: 7 };
const old = { nodeId: 'a', instance: 'first', epoch: '1' };
const current = { nodeId: 'a', instance: 'second', epoch: '2' };
const key = termName(root, 1);
function fixture(outcome) {
  const other = outcome === 'other';
  const fields = { format: 2, ...root, nodeId: 'a', nodeEpoch: '1', term: 1 };
  const original = { ...fields, instance: 'first', confirmations: 0, partners: [], nonce: 'b'.repeat(32) };
  const hash = r => createHash('sha256').update(JSON.stringify(r)).digest('hex');
  const winner = other ? { ...original, nodeId: 'b', instance: 'foreign' } : original;
  const entries = [{ key, body: JSON.stringify(winner) }];
  if (!other) entries.push(
    { key: key + '.end', body: JSON.stringify({ ...fields, kind: 'continued', nodeEpoch: '2' }) },
    { key: termName(root, 2), body: JSON.stringify({ ...original, term: 2, instance: 'second', nodeEpoch: '2' }) });
  const put = { node: 'a', key, method: 'PUT', conditional: true, digest: hash(original) };
  const get = { node: 'a', key, method: 'GET' };
  const events = [{ ...put, fault: other ? 'absent' : outcome, start: 1, held: 2 }];
  if (outcome === 'absent') events.push({ ...get, start: 3, end: 4, status: 404 }, { ...put, start: 5, end: 6 });
  events.push({ ...get, start: 7, status: 200, digest: hash(winner) });
  const check = () => checkReplay({ entries, traffic: { events } }, root, old, current, 'b', outcome, 2);
  return { check, events, entries, put };
}

for (const outcome of ['absent', 'landed', 'other']) {
  test('R1: audit read-back and receipt disposition for ' + outcome, () => {
    const { check, events, put } = fixture(outcome);
    check();
    const last = events.pop();
    assert.throws(check, /never read back/);
    events.push(last);
    if (outcome === 'absent') {
      events[2].digest = 'another proposal';
      assert.throws(check, /changed replay/);
      events[2].digest = put.digest;
      events[1].end = 6;
      assert.throws(check, /negative read/);
    } else {
      events.push({ ...put, start: 9 });
      assert.throws(check, /replayed/);
      events.pop();
    }
    if (outcome !== 'other') {
      const cold = fixture(outcome);
      cold.entries[2].body = cold.entries[2].body.replace('second', 'first');
      assert.throws(cold.check, /dead epoch/);
    }
  });
}
