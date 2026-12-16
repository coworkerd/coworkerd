import assert from 'node:assert/strict';
import test from 'node:test';
import { checkSoleHold, checkTermWait, readTerms } from './takeover-terms.mjs';

const scope = { namespaceId: 'a'.repeat(64), shard: 7 };
const prefix = 'do/' + scope.namespaceId + '/shards/7/epochs/';
const nodeEpoch = '9007199254740993';
const member = (nodeId, epoch) => ({ epoch: String(epoch), nodeId, nodeEpoch });
function file(epoch, suffix, record) {
  return { key: prefix + epoch.toString(16).padStart(16, '0') + suffix, body: JSON.stringify({ format: 1879048193, ...record }) };
}
const start = (epoch, value) => file(epoch, '.start', { start: value });
const term = (node, epoch, previous, partners = []) => file(epoch, '', {
  ...scope, ...member(node, epoch), previous, partners, confirmations: Math.ceil(partners.length / 2),
  instance: 'test', reason: previous ? 'timeout' : 'first', acquiredAtUnixMs: 10,
  nonce: String(epoch).padStart(32, '0'),
});
const old = term('a', 1, undefined, ['b', 'c']);
const lost = term('x', 2, member('a', 1));
const next = term('y', 3, member('x', 2));
const entries = [old, start(1, 'open'), lost, start(2, 'void'), next];
const wait = { ...scope, candidateTerm: '3', lastOpenTerm: '1', requiredAnswers: 2,
  receivedAnswers: 1, missingPartners: ['c'] };
function evidence(row = wait) {
  return { entries, node: 'y', nodeEpoch, completed: new Set(['b']), waiting: [row], writes: [],
    response: { status: 503, body: { ...row, code: 'DO_SHARD_WAITING', dispatched: false, retryable: true } } };
}

test('a waiting successor must match the durable chain even when both node views agree', () => {
  checkTermWait(evidence());
  for (const change of [
    { lastOpenTerm: '2' }, { requiredAnswers: 1 }, { receivedAnswers: 2 }, { missingPartners: ['x'] },
  ]) assert.throws(() => checkTermWait(evidence({ ...wait, ...change })), assert.AssertionError);
  for (const change of [
    { nodeEpoch: '9007199254740992' }, { node: 'x' }, { waiting: [wait, wait] },
    { entries: entries.filter(row => row !== entries[3]) },
    { entries: [...entries, start(3, 'open')] },
    { entries: [...entries, file(1, '.released', { ...scope, ...member('a', 1) })] },
    { entries: [...entries, file(3, '.released', { ...scope, ...member('y', 3) })] },
  ]) assert.throws(() => checkTermWait({ ...evidence(), ...change }), assert.AssertionError);
});

test('a sole holder remains missing until its own release', () => {
  const first = term('a', 1);
  const row = { ...wait, candidateTerm: '2', requiredAnswers: 1, receivedAnswers: 0, missingPartners: ['a'] };
  const sample = { ...evidence(row), entries: [first, start(1, 'open'), lost], completed: new Set(), node: 'x' };
  checkTermWait(sample);
  sample.response.body.retryable = false;
  assert.throws(() => checkTermWait(sample), assert.AssertionError);
  const release = file(1, '.released', { ...scope, ...member('a', 1) });
  assert.ok(readTerms([...sample.entries, release])[0].released);
  assert.throws(() => readTerms([...sample.entries, file(1, '.released',
    { ...scope, ...member('a', 1), nodeEpoch: '5' })]), /foreign release/);
});

test('bind term bytes to each key, registration and predecessor', () => {
  const bad = [
    [{ ...old, body: old.body.replace('"format":1879048193', '"format":1') }],
    [{ ...old, body: old.body.replace('"format":1879048193', '"format":1879048193.00000000000000001') }],
    [{ ...old, body: old.body.replace('"shard":7', '"shard":7.00000000000000001') }],
    [{ ...old, body: old.body.replace(nodeEpoch, '18446744073709551616') }],
    [...entries, next], [old, next], [old, term('x', 2, member('wrong', 1))],
    [old, term('x', 2, { ...member('a', 1), nodeEpoch: '1' })],
    [old, start(1, 'unknown')], [{ ...old, body: next.body }],
    [{ ...old, key: old.key.replace('/7/', '/8/') }], [old, { ...next, key: next.key.replace('/7/', '/8/') }],
    [term('a', 1, undefined, ['a'])], [term('a', 1, undefined, ['b', 'b'])],
    [term('a', 1, undefined, [''])], [term('a', 1, undefined, [42])],
    [{ ...old, body: old.body.replace('"confirmations":1', '"confirmations":3') }],
    [{ ...old, body: old.body.replace('"nonce":"0', '"nonce":"X') }],
  ];
  for (const rows of bad) assert.throws(() => readTerms(rows), assert.AssertionError);
});

test('rejected write and read leave the same sole candidate undecided', () => {
  const first = term('a', 1);
  const before = { entries: [first, start(1, 'open')], keys: [] };
  const response = { status: 503, body: { code: 'DO_SHARD_WAITING', dispatched: false, retryable: true } };
  const snapshot = { entries: [...before.entries, lost], keys: [] };
  const sample = { before, holder: { nodeId: 'a', epoch: nodeEpoch }, successor: { nodeId: 'x', epoch: nodeEpoch },
    write: { response, snapshot }, read: { response, snapshot } };
  checkSoleHold(sample);
  for (const side of ['write', 'read']) {
    for (const change of [
      { response: { ...response, body: { ...response.body, code: 'STORAGE_UNAVAILABLE' } } },
      { response: { ...response, status: 200 } },
      { response: { ...response, body: { ...response.body, dispatched: true } } },
      { response: { ...response, body: { ...response.body, retryable: false } } },
      { snapshot: { ...snapshot, entries: [{ ...first, body: first.body.replace('test', 'other') },
        start(1, 'open'), lost] } },
      { snapshot: { ...snapshot, keys: ['do/' + scope.namespaceId + '/objects/db/log'] } },
      { snapshot: { ...snapshot, entries: [...snapshot.entries, start(2, 'open')] } },
      { snapshot: { ...snapshot, entries: [...snapshot.entries, file(1, '.released', { ...scope, ...member('a', 1) })] } },
      { snapshot: { ...snapshot, entries: [...before.entries,
        { ...lost, body: JSON.stringify({ ...JSON.parse(lost.body), nonce: 'a'.repeat(32) }) }] } },
    ]) assert.throws(() => checkSoleHold({ ...sample, [side]: { ...sample[side], ...change } }), assert.AssertionError);
  }
});
