import assert from 'node:assert/strict';
import { fixtureStore } from './fixture-store.mjs';

// Check the order returned by the store, including shards unrelated to the
// object used to drive the case. Never sort or fill in missing positions.
export function checkChains({ keys, records }) {
  const chains = new Map();
  for (const key of keys) {
    if (key.includes('/cut-')) continue;
    const match = /^do\/([a-f0-9]{64})\/shards\/(0|[1-9]\d*)\/terms\/([a-f0-9]{8})(\.end)?$/.exec(key);
    assert.ok(match, key);
    const [, namespaceId, shard, hex, end] = match;
    const id = namespaceId + '/' + shard;
    if (!chains.has(id)) chains.set(id, []);
    const chain = chains.get(id);
    const number = 1 + Math.floor(chain.length / 2);
    assert.equal(parseInt(hex, 16), number, key);
    assert.equal(Boolean(end), chain.length % 2 === 1, key);
    const row = records[key];
    assert.equal(row.format, 2, key);
    assert.equal(row.namespaceId, namespaceId, key);
    assert.equal(row.shard, Number(shard), key);
    assert.equal(row.term, number, key);
    if (end) assert.ok(['taken', 'released', 'continued'].includes(row.kind), key);
    else assert.ok(Array.isArray(row.partners), key);
    chain.push(row);
  }
  return chains;
}

export async function ownership(cluster, namespaceId, shard) {
  const listing = await fixtureStore(cluster, 'chains', 'do/');
  const chain = checkChains(listing).get(namespaceId + '/' + shard);
  assert.ok(chain, 'no terms for ' + namespaceId + '/' + shard);
  return { chain, cuts: listing.keys.filter(key => key.startsWith('do/' + namespaceId + '/') && key.includes('/cut-')) };
}

export function transition(chain, owner, kind) {
  const [old, end, next] = chain.slice((Number(owner.epoch) - 1) * 2);
  assert.equal(old.nodeId, owner.nodeId);
  assert.equal(end?.kind, kind, JSON.stringify(chain));
  assert.ok(next, 'missing successor');
  if (kind !== 'taken') assert.equal(end.nodeId, old.nodeId);
  return { old, end, next };
}
