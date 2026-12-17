import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { checksum, readLtx } from './restart-replay.mjs';

const digest = bytes => createHash('sha256').update(bytes).digest('hex');
const format = 0x70000001;

export function checkReads(roots) {
  assert.equal(roots.length, 2);
  for (const field of ['namespaceId', 'object', 'value']) assert.notEqual(roots[0][field], roots[1][field]);
  for (const root of roots) {
    for (const reply of [root.confirmed, root.before, root.recovered]) {
      assert.deepEqual(reply, { id: root.object, value: root.value }, 'lost or crossed tenant value');
    }
  }
}

function record(entry) {
  const value = JSON.parse(entry.body, (name, value, token) => {
    if (['format', 'shard', 'confirmations'].includes(name)) {
      assert.ok(Number.isSafeInteger(value) && token.source === String(value), 'invalid numeric token');
    }
    return value;
  });
  assert.equal(value.format, format);
  return value;
}

export function checkLog(bytes) {
  const log = readLtx(bytes);
  assert.equal(log.first, 1n);
  assert.equal(log.last, 1n);
  assert.equal(log.changes.size, log.count);
  assert.equal(checksum([...log.changes.values()]), log.after, 'wrong database checksum');
}

// The owner pointer may lag or be rewritten. Validate the registration
// it names, but derive both OPENs from the immutable term records below.
function checkOwnerHint(entry, owner, successor) {
  const hint = JSON.parse(entry.body);
  const member = hint.epoch === '1' ? owner : hint.epoch === '2' ? successor : undefined;
  assert.ok(member, 'owner hint outside the observed history');
  assert.equal(hint.nodeId, member.nodeId);
  assert.equal(hint.nodeEpoch, member.epoch);
  assert.equal(hint.released, false);
  assert.ok(Number.isSafeInteger(hint.writtenAtUnixMs) && hint.writtenAtUnixMs >= 0);
}

// Consume the entire two-root listing. Each lookup requires a unique key
// decoded by the native parser and a separate GET of the stored bytes.
export function checkBucket({ roots, owner, successor, before, after, parsed }) {
  assert.equal(after.traffic.overflow, false);
  assert.deepEqual(parsed.map(row => row.key), after.entries.map(row => row.key));
  const remaining = new Map(after.entries.map(row => [row.key, row]));
  assert.equal(remaining.size, parsed.length);
  const hints = new Map(roots.map(({ namespaceId, shard }) => [
    'do/' + namespaceId + '/shards/' + shard + '/owner', { kind: 'owner-hint', namespaceId, shard },
  ]));
  for (const entry of before.entries) {
    if (hints.has(entry.key)) checkOwnerHint(entry, owner);
    else assert.deepEqual(remaining.get(entry.key), entry, 'changed prior record');
  }
  for (const { key, parsed: fields } of parsed) {
    if (!hints.has(key)) continue;
    assert.deepEqual(fields, hints.get(key));
    checkOwnerHint(remaining.get(key), owner, successor);
    remaining.delete(key);
  }
  const events = after.traffic.events.filter(e => e.end > e.start && e.end <= after.traffic.seq);
  for (const root of roots) {
    const { namespaceId, object, shard, order } = root;
    const scope = { namespaceId, shard };
    function take(kind, fields) {
      const rows = parsed.filter(row => row.parsed?.kind === kind && row.parsed.namespaceId === namespaceId &&
        row.parsed.term === fields.term);
      assert.equal(rows.length, 1, 'expected one ' + kind + ' in term ' + fields.term);
      assert.deepEqual(rows[0].parsed, { kind, ...fields });
      const entry = remaining.get(rows[0].key);
      assert.ok(remaining.delete(entry.key));
      return entry;
    }
    const term = take('term', { ...scope, term: '1' });
    const prior = take('start', { ...scope, term: '1' });
    const proposal = take('term', { ...scope, term: '2' });
    const start = take('start', { ...scope, term: '2' });
    assert.ok(before.entries.some(row => row.key === term.key));
    assert.ok(before.entries.some(row => row.key === prior.key));
    for (const [entry, epoch, member, partners, previous] of [
      [term, '1', owner, order.slice(1), undefined],
      [proposal, '2', successor, order.slice(2), { epoch: '1', nodeId: owner.nodeId, nodeEpoch: owner.epoch }],
    ]) {
      const row = record(entry);
      assert.equal(row.namespaceId, namespaceId);
      assert.equal(row.shard, shard);
      assert.equal(row.epoch, epoch);
      assert.equal(row.nodeId, member.nodeId);
      assert.equal(row.nodeEpoch, member.epoch);
      assert.deepEqual(row.previous, previous);
      assert.deepEqual(row.partners, partners);
      assert.equal(row.confirmations, 1);
      assert.match(row.nonce, /^[a-f0-9]{32}$/);
    }
    for (const entry of [prior, start]) assert.deepEqual(record(entry), { format, start: 'open' });
    const db = { namespaceId, objectId: object, number: 0, generation: 1 };
    const cut = take('cut', { ...db, term: '1', first: '1', last: '1', previousCut: null });
    const nextCut = take('cut', { ...db, term: '2', first: '2', last: '2', previousCut: { generation: 1, term: '1' } });
    const alarm = { ...scope, objectId: object, generation: 1, dueUnixMs: '0' };
    const hint = take('hint', { ...alarm, term: '2', commit: '0' });
    const firstHint = take('hint', { ...alarm, term: '1', commit: '1' });
    for (const entry of [cut, nextCut, hint, firstHint]) assert.deepEqual(record(entry), { format });
    const log = take('small-log', { ...db, term: '1', first: '1', last: '1' });
    const bytes = Buffer.from(log.body, 'base64');
    checkLog(bytes);

    function put(entry, nodes, payload = entry.body) {
      const event = events.find(e => e.method === 'PUT' && e.key === entry.key && e.status === 200 &&
        nodes.includes(e.node) && e.digest === digest(payload));
      assert.ok(event, 'missing successful publication ' + entry.key);
      return event;
    }
    const open = put(start, [successor.nodeId]);
    assert.ok(before.traffic.seq < open.start, 'successor already open before loss');
    assert.ok(put(hint, [successor.nodeId]).end < open.start, 'OPEN before successor hint');
    const upload = put(log, order.slice(1), bytes);
    assert.ok(put(firstHint, order.slice(1)).end < upload.start, 'partner upload before hint');
    assert.ok(upload.end < open.start, 'OPEN before partner upload');
    assert.ok(events.some(e => e.method === 'GET' && [200, 206].includes(e.status) && e.node === successor.nodeId &&
      e.key === log.key && e.start > open.end && e.digest === upload.digest), 'missing successor log read');
  }
  assert.equal(remaining.size, 0, 'unexpected durable data key');
}
