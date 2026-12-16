import assert from 'node:assert/strict';
import test from 'node:test';
import { checkRotation, matchingFire, publication } from './combined-alarm.mjs';
import { requireCold } from './combined-root.mjs';

const expected = { id: 'a'.repeat(64), namespaceId: 'b'.repeat(64), node: 'n', epoch: '7', due: 4321, shard: 4 };

test('cold catalog evidence must precede the first request', () => {
  const catalog = (...residentTenants) => requireCold({ deployment: { residentTenants } }, ['smoke']);
  catalog('default');
  assert.throws(() => catalog('default', 'smoke'), /already resident/);
  assert.throws(() => catalog(), /missing resident/);
});

test('a warm drain must replace just the durable process on the same node', () => {
  const state = (generation, pid, epoch = 1, startedAtUnixMs = 100) => ({
    processes: { entries: [{ processClass: 'durable', state: 'ready', generation, pid }] },
    server: { startedAtUnixMs }, membership: { epoch },
  });
  const report = { oldGeneration: 3, oldPid: 11, newGeneration: 4, newPid: 12, drainOutcome: 'drained', sigkill: false };
  const check = (current, fields) => checkRotation(state(3, 11), current, { ...report, ...fields });
  const after = state(4, 12);
  assert.deepEqual(check(after), { from: 3, to: 4 });
  for (const other of [state(4, 12, 2), state(4, 12, 1, 101), state(4, 13), state(5, 12)]) {
    assert.throws(() => check(other));
  }
  for (const fields of [{ drainOutcome: 'timeout' }, { sigkill: true }, { oldPid: 9 }, { oldGeneration: 2 }]) {
    assert.throws(() => check(after, fields));
  }
  assert.throws(() => check(state(4, 11), { newPid: 11 }));
  assert.throws(() => check(state(5, 12), { newGeneration: 5 }));
});

test('the exact hint must precede the first file covering the alarm', () => {
  const shard = { namespaceId: expected.namespaceId, shard: 4, term: '19' };
  const position = { ...shard, objectId: expected.id, generation: 1 };
  const writes = [
    { ...shard, kind: 'locator', nodeId: 'n', memberEpoch: '7' },
    { ...shard, kind: 'start' },
    { ...position, kind: 'hint', commit: '2', dueUnixMs: '4321' },
    { ...position, kind: 'small-log', number: 0, first: '1', last: '2' },
  ].map((parsed, i) => ({ parsed, key: parsed.kind, method: 'PUT', status: 200, client: 'node',
    start: i * 3 + 1, end: i * 3 + 2 }));
  const check = rows => publication(rows, expected);
  assert.equal(check(writes).commit, '2');
  assert.throws(() => publication(writes, { ...expected, shard: 3 }));
  for (const row of writes) assert.throws(() => check(writes.filter(e => e !== row)));
  const [locator, start, hint, file] = writes;
  const change = (row, fields) => writes.map(e => e === row ? { ...e, parsed: { ...e.parsed, ...fields } } : e);
  for (const [event, fields] of [
    [locator, { memberEpoch: '6' }], [start, { shard: 3 }], [hint, { shard: 3 }], [hint, { term: '18' }],
    [hint, { dueUnixMs: '0' }], [hint, { namespaceId: 'c'.repeat(64) }], [file, { number: 1 }],
    [file, { objectId: 'b'.repeat(64) }], [file, { last: '1' }],
  ]) assert.throws(() => check(change(event, fields)));
  assert.throws(() => check([...writes, { ...file, start: hint.start }]), /prior hint/);
  assert.throws(() => check([...writes, { key: hint.key, method: 'DELETE', start: 9 }]), /dropped/);
});

test('another alarm or another outcome cannot open the first-read barrier', () => {
  const line = fields => '[do-log] ' + JSON.stringify({ event: 'alarm-fired', namespaceId: expected.namespaceId,
    objectId: expected.id.slice(0, 12), atUnixMs: expected.due, facet: 0, ...fields });
  assert.ok(matchingFire(line({}), expected));
  for (const fields of [{ event: 'alarm-done' }, { objectId: 'other' }, { namespaceId: 'other' },
    { facet: 1 }, { atUnixMs: 4322 }]) assert.ok(!matchingFire(line(fields), expected));
});
