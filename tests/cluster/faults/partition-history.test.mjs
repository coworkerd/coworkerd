import assert from 'node:assert/strict';
import test from 'node:test';
import { checkPartitionHistory } from './partition-history.mjs';

function fixture() {
  const scope = { namespaceId: 'a'.repeat(64), shard: 9 };
  const owner = { nodeId: 'node-1', nodeEpoch: '9', instance: 'first' };
  const root = { ...scope, ...owner, objectId: 'b'.repeat(64), partners: ['node-3', 'node-2'] };
  const term = {
    ...scope, ...owner, epoch: '1', format: 1, partners: [...root.partners],
    nonce: '1'.repeat(32), confirmations: 1, reason: 'first',
  };
  const start = { format: 1, start: 'open' };
  const cut = {
    kind: 'cut', namespaceId: root.namespaceId, objectId: root.objectId,
    number: 0, first: '1', generation: 1, term: '1', previousCut: null,
  };
  const rows = ['term', 'start'].map(kind => ({ key: kind, parsed: { ...scope, kind, term: '1' } }));
  rows.push({ parsed: cut });
  const bodies = new Map([['term', term], ['start', start]]);
  return { rows, cut, term, start, check: () => checkPartitionHistory(rows, bodies, root, 1) };
}

test('a remaining partner suffices under the original OPEN', () => fixture().check());

for (const [name, mutate] of [
  ['takeover', ({ term }) => { term.nodeId = 'node-2'; }],
  ['restart', ({ term }) => { term.nodeEpoch = '10'; }],
  ['release', ({ rows }) => rows.push({ parsed: { ...rows[0].parsed, kind: 'release' } })],
  ['second cut', ({ rows, cut }) => rows.push({ parsed: cut })],
  ['foreign object', ({ cut }) => { cut.objectId = 'c'.repeat(64); }],
  ['foreign namespace', ({ cut }) => { cut.namespaceId = 'd'.repeat(64); }],
  ['void', ({ start }) => { start.start = 'void'; }],
  ['downgrade in place', ({ term }) => { term.confirmations = 0; }],
  ['wrong partner order', ({ term }) => term.partners.reverse()],
  ['another term', ({ rows }) => { rows[0].parsed.term = '2'; }],
  ['missing start', ({ rows }) => rows.splice(1, 1)],
]) {
  test('reject ' + name, () => {
    const f = fixture();
    mutate(f);
    assert.throws(f.check, { code: 'ERR_ASSERTION' });
  });
}
