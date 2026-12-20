import assert from 'node:assert/strict';
import test from 'node:test';
import { checkPartitionHistory } from './partition-history.mjs';

function fixture() {
  const scope = { namespaceId: 'a'.repeat(64), shard: 9 };
  const owner = { nodeId: 'node-1', nodeEpoch: '9', instance: 'first' };
  const root = { ...scope, ...owner, objectId: 'b'.repeat(64), partners: ['node-3', 'node-2'] };
  const term = {
    ...scope, ...owner, term: 1, format: 2, partners: [...root.partners],
    nonce: '1'.repeat(32), confirmations: 1,
  };
  const cut = {
    kind: 'cut', namespaceId: root.namespaceId, objectId: root.objectId,
    number: 0, first: '1', generation: 1, term: '1', previousCut: null,
  };
  const rows = [{ key: 'term', parsed: { ...scope, kind: 'term', term: '1' } }];
  rows.push({ parsed: cut });
  const bodies = new Map([['term', term]]);
  return { rows, cut, term, check: () => checkPartitionHistory(rows, bodies, root, 2) };
}

test('a remaining partner suffices under the original term', () => fixture().check());

for (const [name, mutate] of [
  ['takeover', ({ term }) => { term.nodeId = 'node-2'; }],
  ['restart', ({ term }) => { term.nodeEpoch = '10'; }],
  ['release', ({ rows }) => rows.push({ parsed: { ...rows[0].parsed, kind: 'end' } })],
  ['second cut', ({ rows, cut }) => rows.push({ parsed: cut })],
  ['foreign object', ({ cut }) => { cut.objectId = 'c'.repeat(64); }],
  ['foreign namespace', ({ cut }) => { cut.namespaceId = 'd'.repeat(64); }],
  ['wrong term', ({ term }) => { term.term = 2; }],
  ['downgrade in place', ({ term }) => { term.confirmations = 0; }],
  ['wrong partner order', ({ term }) => term.partners.reverse()],
  ['another term', ({ rows }) => { rows[0].parsed.term = '2'; }],
  ['missing term', ({ rows }) => rows.shift()],
]) {
  test('reject ' + name, () => {
    const f = fixture();
    mutate(f);
    assert.throws(f.check, { code: 'ERR_ASSERTION' });
  });
}
