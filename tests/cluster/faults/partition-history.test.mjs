import assert from 'node:assert/strict';
import test from 'node:test';
import { checkPartitionHistory } from './partition-history.mjs';

const scope = { namespaceId: 'a'.repeat(64), shard: 9 };
const owner = { nodeId: 'node-1', nodeEpoch: '9', instance: 'first' };
const target = { ...scope, ...owner, objectId: 'b'.repeat(64), format: 1 };
const history = [['node-2'], [], ['node-2']];

function fixture(partnersByTerm = history) {
  const rows = [], records = new Map();
  for (const [i, partners] of partnersByTerm.entries()) {
    const epoch = String(i + 1);
    const term = {
      ...scope, ...owner, epoch, format: 1, partners: [...partners],
      nonce: epoch.repeat(32), confirmations: Math.ceil(partners.length / 2), reason: i ? 'partners' : 'first',
    };
    if (i) term.previous = { epoch: String(i), nodeId: owner.nodeId, nodeEpoch: owner.nodeEpoch };
    for (const [kind, record] of [['term', term], ['start', { format: 1, start: 'open' }]]) {
      const key = kind + epoch;
      rows.push({ key, parsed: { ...scope, kind, term: epoch } });
      records.set(key, record);
    }
  }
  const cut = { parsed: {
    kind: 'cut', namespaceId: target.namespaceId, objectId: target.objectId,
    number: 0, first: '1', generation: 1, term: '1', previousCut: null,
  } };
  rows.push(cut, { parsed: { ...scope, shard: 8, kind: 'release' } });
  return { rows, records, cut, check: () => checkPartitionHistory(rows, key => records.get(key), target, partnersByTerm) };
}

test('a fresh root has one cut across both changes and an idle root keeps its original partners', async () => {
  await fixture().check();
  await fixture([['node-3', 'node-2']]).check();
});

for (const [name, mutate] of [
  ['takeover', ({ records }) => { records.get('term2').nodeId = 'node-2'; }],
  ['restart', ({ records }) => { records.get('term2').nodeEpoch = '10'; }],
  ['release', ({ rows }) => rows.push({ parsed: { ...scope, kind: 'release', term: '2' } })],
  ['second cut', ({ rows, cut }) => rows.push({ parsed: { ...cut.parsed, term: '2' } })],
  ['void', ({ records }) => { records.get('start2').start = 'void'; }],
  ['downgrade in place', ({ records }) => { records.get('term1').confirmations = 0; }],
  ['first term skipped', ({ rows }) => rows.shift()],
  ['gap', ({ rows }) => { rows[2].parsed.term = '4'; }],
  ['wrong predecessor', ({ records }) => { records.get('term3').previous.epoch = '1'; }],
  ['missing start', ({ rows }) => rows.splice(3, 1)],
  ['false recovery', ({ records }) => { records.get('term3').partners = []; }],
  ['nonce reused', ({ records }) => { records.get('term3').nonce = records.get('term1').nonce; }],
]) {
  test('reject ' + name, async () => {
    const f = fixture();
    mutate(f);
    await assert.rejects(f.check(), { code: 'ERR_ASSERTION' });
  });
}
