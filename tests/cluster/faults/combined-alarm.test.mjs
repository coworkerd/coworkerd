import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { checkRotation, matchingFire, publication, recovery } from './combined-alarm.mjs';
import { alarmRelay, alarmTrace } from './combined-alarm-relay.mjs';
import { requireCold } from './combined-root.mjs';

const expected = { id: 'a'.repeat(64), namespaceId: 'b'.repeat(64), node: 'n', epoch: '7', due: 4321, shard: 4 };

test('all three alarm relay listeners reach the same store and identify the writer', async t => {
  async function listen(server) {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => server.close());
    return server.address().port;
  }
  const seen = [];
  const store = createServer((req, res) => {
    seen.push(req.url);
    req.resume();
    res.end('ok');
  });
  const relay = alarmRelay('127.0.0.1', await listen(store));
  for (const name of ['init', 'api', 'node']) {
    const port = await listen(relay[name]);
    const url = 'http://127.0.0.1:' + port + '/coworkerd/do/test/' + name;
    assert.equal(await (await fetch(url, { method: 'PUT', body: name })).text(), 'ok');
  }
  assert.deepEqual(seen, ['init', 'api', 'node'].map(name => '/coworkerd/do/test/' + name));
  const trace = await (await fetch('http://127.0.0.1:' + await listen(relay.control))).json();
  assert.deepEqual(trace.events.map(e => e.client), ['init', 'api', 'node']);
});

test('the cold relay keeps deletes and original positions across polling traffic', () => {
  const prefix = { key: 'alarm-wake/by-owner/n', method: 'PUT', start: 1, end: 2 };
  const hint = { key: 'do/test/alarms/one', method: 'PUT', start: 5001, end: 5002 };
  const removed = { ...hint, method: 'DELETE', start: 5003, end: 5004 };
  const polls = Array(2499).fill({ key: 'do/test/', method: 'LIST' });
  const events = [prefix, ...polls, hint, removed, { key: 'nodes/n', method: 'PUT' }];
  assert.deepEqual(alarmTrace({ order: 5006, events }), {
    order: 5006, total: events.length, events: [prefix, hint, removed],
  });
  assert.deepEqual(alarmTrace({ overflow: true }), { overflow: true });
});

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

test('only the returning member can reopen the original shard after shutdown', () => {
  const { namespaceId, node, shard, epoch, id } = expected;
  const old = { namespaceId, shard, term: '1' };
  const next = { ...old, term: '2' };
  const file = { ...old, objectId: id, generation: 1 };
  const events = [
    { ...old, kind: 'locator', nodeId: node, memberEpoch: epoch },
    { ...old, kind: 'start' },
    { ...file, kind: 'hint', commit: '1', dueUnixMs: '4321' },
    { ...file, kind: 'small-log', number: 0, first: '1', last: '1' },
    { ...next, kind: 'locator', nodeId: node, memberEpoch: '8' },
    { ...next, kind: 'start' },
  ].map((parsed, i) => ({ parsed, key: parsed.kind, method: 'PUT', status: 200, client: 'node',
    start: i * 3 + 1, end: i * 3 + 2 }));
  const check = (rows, stop = 6, member = '8') => recovery(rows, expected, stop, member);
  assert.equal(check(events).uploadedBeforeStop, false);
  assert.equal(check(events, 12).uploadedBeforeStop, true);
  assert.equal(check(events).nextTerm, '2');
  assert.throws(() => check(events, 1));
  assert.throws(() => check(events, 15));
  const sameEpoch = structuredClone(events);
  sameEpoch[4].parsed.memberEpoch = '7';
  assert.throws(() => check(sameEpoch, 6, '7'));
  const sameTerm = structuredClone(events);
  sameTerm[4].parsed.term = sameTerm[5].parsed.term = '1';
  assert.throws(() => check(sameTerm));
  for (const i of [4, 5]) {
    assert.throws(() => check(events.filter((_, j) => j !== i)));
    for (const fields of [{ namespaceId: 'other' }, { shard: 8 }, { term: '1' }, { term: '3' }]) {
      assert.throws(() => check(events.map((e, j) => j === i ? { ...e, parsed: { ...e.parsed, ...fields } } : e)));
    }
  }
  for (const fields of [{ nodeId: 'other' }, { memberEpoch: epoch }]) {
    const rows = structuredClone(events);
    Object.assign(rows[4].parsed, fields);
    assert.throws(() => check(rows));
  }
  const rows = structuredClone(events);
  rows[4].end = rows[5].start;
  assert.throws(() => check(rows));
});

test('another alarm or another outcome cannot open the first-read barrier', () => {
  const line = fields => '[do-log] ' + JSON.stringify({ event: 'alarm-fired', namespaceId: expected.namespaceId,
    objectId: expected.id.slice(0, 12), atUnixMs: expected.due, facet: 0, ...fields });
  assert.ok(matchingFire(line({}), expected));
  for (const fields of [{ event: 'alarm-done' }, { objectId: 'other' }, { namespaceId: 'other' },
    { facet: 1 }, { atUnixMs: 4322 }]) assert.ok(!matchingFire(line(fields), expected));
});
