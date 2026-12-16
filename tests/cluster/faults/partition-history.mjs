import assert from 'node:assert/strict';

// rows are the complete result of oxKeys on an independent bucket listing.
// Fetch each selected immutable term and start. A name alone cannot tell an
// OPEN from a VOID. The namespace and all three roots are fresh for the case.
export async function checkPartitionHistory(rows, read, target, partnersByTerm) {
  const { namespaceId, shard, objectId, nodeId, nodeEpoch, instance, format } = target;
  const terms = new Map(), starts = new Map(), cuts = [];
  for (const { key, parsed: p } of rows) {
    if (!p || p.namespaceId !== namespaceId) continue;
    if (p.kind === 'cut' && p.objectId === objectId && p.number === 0) cuts.push(p);
    if (p.shard !== shard) continue;
    assert.notEqual(p.kind, 'release', 'owner released the shard during a partner change');
    if (p.kind !== 'term' && p.kind !== 'start') continue;
    const records = p.kind === 'term' ? terms : starts;
    assert.ok(!records.has(p.term), 'duplicate record in the shard listing');
    records.set(p.term, key);
  }
  assert.equal(terms.size, partnersByTerm.length, 'unexpected highest term');
  assert.equal(starts.size, terms.size, 'missing or extra start');
  assert.equal(cuts.length, 1, 'same process created another cut');
  const [cut] = cuts;
  assert.deepEqual([cut.generation, cut.term, cut.first, cut.previousCut], [1, '1', '1', null]);
  const nonces = new Set();
  for (const [i, partners] of partnersByTerm.entries()) {
    const epoch = String(i + 1);
    assert.ok(terms.has(epoch) && starts.has(epoch), 'term sequence has a gap');
    const term = await read(terms.get(epoch));
    const start = await read(starts.get(epoch));
    assert.deepEqual([term.format, term.namespaceId, term.shard, term.epoch], [format, namespaceId, shard, epoch]);
    assert.deepEqual([term.nodeId, term.nodeEpoch, term.instance], [nodeId, nodeEpoch, instance], 'owner changed');
    assert.equal(term.reason, i ? 'partners' : 'first');
    assert.deepEqual(term.previous, i ? { epoch: String(i), nodeId, nodeEpoch } : undefined);
    assert.match(term.nonce, /^[0-9a-f]{32}$/);
    assert.ok(!nonces.has(term.nonce), 'reused a proposal');
    nonces.add(term.nonce);
    assert.deepEqual(term.partners, partners, 'wrong partner order');
    assert.equal(term.confirmations, Math.ceil(partners.length / 2), 'wrong default confirmation count');
    assert.deepEqual([start.format, start.start], [format, 'open'], 'shard did not open');
  }
}
