import assert from 'node:assert/strict';

// Each tenant has one fresh namespace, one shard and one database. Losing
// one of two partners still leaves the original confirmation count reachable.
export function checkPartitionHistory(rows, bodies, root, format) {
  const { namespaceId, shard, nodeId, nodeEpoch, instance, partners, objectId } = root;
  function only(kind) {
    const matches = rows.filter(({ parsed }) => parsed.kind === kind);
    assert.equal(matches.length, 1, 'expected one ' + kind);
    return matches[0];
  }
  for (const { parsed: p } of rows) {
    assert.equal(p.namespaceId, namespaceId);
    if (p.shard !== undefined) assert.equal(p.shard, shard);
    if (p.objectId !== undefined) assert.equal(p.objectId, objectId);
    if (p.number !== undefined) assert.equal(p.number, 0);
    if (p.generation !== undefined) assert.equal(p.generation, 1);
    if (p.term !== undefined) assert.equal(p.term, '1');
    assert.notEqual(p.kind, 'release', 'owner released its shard');
  }
  const { parsed: cut } = only('cut');
  assert.deepEqual([cut.number, cut.generation, cut.term, cut.first, cut.previousCut], [0, 1, '1', '1', null]);
  const term = bodies.get(only('term').key);
  const start = bodies.get(only('start').key);
  assert.deepEqual([term.format, term.namespaceId, term.shard, term.epoch], [format, namespaceId, shard, '1']);
  assert.deepEqual([term.nodeId, term.nodeEpoch, term.instance], [nodeId, nodeEpoch, instance], 'owner changed');
  assert.equal(term.reason, 'first');
  assert.equal(term.previous, undefined);
  assert.match(term.nonce, /^[0-9a-f]{32}$/);
  assert.deepEqual(term.partners, partners, 'wrong partner order');
  assert.equal(term.confirmations, 1, 'wrong default confirmation count');
  assert.deepEqual([start.format, start.start], [format, 'open'], 'shard did not open');
}
