import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { checkPublishedRoot } from './takeover-publish.mjs';

const root = { id: 'b'.repeat(64), value: 'first write' };
const scope = { namespaceId: 'a'.repeat(64), shard: 888 };
const owner = { nodeId: 'a', epoch: '7' };
const successor = { nodeId: 'b', epoch: '4' };
const format = 1879048193;
const reply = { status: 200, text: JSON.stringify(root) };
const start = JSON.stringify({ format, start: 'open' });
const hash = body => createHash('sha256').update(body).digest('hex');
function opened(member, epoch, partners, previous) {
  const key = 'do/' + scope.namespaceId + '/shards/888/epochs/' + epoch.padStart(16, '0');
  const body = JSON.stringify({ ...scope, format, epoch, nodeId: member.nodeId, nodeEpoch: member.epoch,
    previous, partners, nonce: epoch.repeat(32), confirmations: 1 });
  return [{ key, body }, { key: key + '.start', body: start }];
}

function sample() {
  const before = { entries: opened(owner, '1', ['b', 'c']), traffic: { seq: 5 } };
  const entries = [...before.entries, ...opened(successor, '2', ['c'], { nodeId: 'a', nodeEpoch: '7', epoch: '1' })];
  const parsed = [
    { key: entries[3].key, parsed: { kind: 'start', ...scope, term: '2' } },
    { key: 'hint', parsed: { kind: 'hint', ...scope, term: '2', objectId: root.id, generation: 1,
      commit: '0', dueUnixMs: '0' } },
    { key: 'log', parsed: { kind: 'small-log', namespaceId: scope.namespaceId, term: '1',
      objectId: root.id, generation: 1, number: 0, first: '1', last: '1' } },
  ];
  const events = [
    { node: 'b', method: 'PUT', status: 200, start: 6, end: 7, key: 'log', digest: hash('log') },
    { node: 'b', method: 'PUT', status: 200, start: 8, end: 9, key: 'hint' },
    { node: 'b', method: 'PUT', status: 200, start: 10, end: 11, key: entries[3].key, digest: hash(start) },
    { node: 'b', method: 'GET', status: 206, start: 12, end: 13, key: 'log', digest: hash('log') },
  ];
  const after = { entries, keys: parsed.map(row => row.key), traffic: { events, seq: 13, overflow: false } };
  return { before, after, parsed, owner, successor, confirmed: reply, recovered: reply,
    journals: ['b', 'c'].map(node => ({ node, fenced: true })) };
}

test('a final bucket listing cannot prove publication before the successor opened', () => {
  checkPublishedRoot(sample());
  for (const [index, change] of [
    [0, { status: 412 }], [0, { node: 'd' }], [0, { end: 12 }], [1, { end: 12 }],
    [1, { node: 'a' }], [2, { digest: hash('void') }], [2, { status: 412 }],
    [3, { node: 'c' }], [3, { start: 10 }], [3, { digest: hash('different') }],
  ]) {
    const input = sample();
    Object.assign(input.after.traffic.events[index], change);
    assert.throws(() => checkPublishedRoot(input), assert.AssertionError);
  }
  for (const change of [
    input => { input.parsed[1].parsed.term = '1'; },
    input => { input.parsed[1].parsed.dueUnixMs = '10'; },
    input => { input.parsed[2].parsed.objectId = 'd'.repeat(64); },
    input => { input.journals[1].node = 'b'; },
    input => { input.journals[1].fenced = false; },
    input => { input.recovered = { status: 200, text: JSON.stringify({ id: root.id }) }; },
    input => { input.after.traffic.overflow = true; },
  ]) {
    const input = sample();
    change(input);
    assert.throws(() => checkPublishedRoot(input), assert.AssertionError);
  }
});

test('the sole partner suffices for two members and two of three suffice for four', () => {
  for (const members of [2, 4]) {
    const input = sample();
    input.members = members;
    const bytes = JSON.parse(input.before.entries[0].body);
    if (members === 2) {
      bytes.partners = ['b'];
      input.journals.pop();
    } else {
      bytes.partners = ['b', 'c', 'd'];
      bytes.confirmations = 2;
      input.absent = 'd';
    }
    input.before.entries[0].body = JSON.stringify(bytes);
    checkPublishedRoot(input);
    assert.throws(() => checkPublishedRoot({ ...input, members: 3 }), assert.AssertionError);
    assert.throws(() => checkPublishedRoot({ ...input, journals: input.journals.slice(1) }), assert.AssertionError);
    assert.throws(() => checkPublishedRoot({ ...input, absent: 'b' }), assert.AssertionError);
    if (members === 4) {
      assert.throws(() => checkPublishedRoot({ ...input, absent: 'outside' }), assert.AssertionError);
      bytes.confirmations = 1;
      input.before.entries[0].body = JSON.stringify(bytes);
      assert.throws(() => checkPublishedRoot(input), assert.AssertionError);
    }
  }
});
