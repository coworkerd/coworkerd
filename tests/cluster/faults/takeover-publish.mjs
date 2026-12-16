import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readTerms } from './takeover-terms.mjs';

const digest = text => createHash('sha256').update(text).digest('hex');

// One fresh root and one confirmed commit. Match the keys decoded by oxKeys
// to a successful request on the storage relay. A later GET, an attempt
// still in flight or a failed conditional create cannot prove publication.
export function checkPublishedRoot({ before, after, parsed, confirmed, recovered, owner, successor, journals,
  members = 3, absent }) {
  const [old, extra] = readTerms(before.entries);
  assert.ok(old && !extra && old.start === 'open' && !old.released);
  assert.equal(old.owner, owner.nodeId);
  assert.equal(old.nodeEpoch, owner.epoch);
  assert.ok([2, 3, 4].includes(members));
  assert.equal(old.partners.length, members - 1);
  assert.equal(old.confirmations, members === 4 ? 2 : 1);
  if (members === 4) assert.ok(old.partners.includes(absent) && absent !== successor.nodeId);
  else assert.equal(absent, undefined);
  assert.ok(old.partners.includes(successor.nodeId));
  const history = readTerms(after.entries);
  assert.equal(history.length, 2);
  assert.deepEqual(history[0], old);
  const next = history[1];
  assert.equal(next.owner, successor.nodeId);
  assert.equal(next.nodeEpoch, successor.epoch);
  assert.equal(next.start, 'open');
  assert.ok(!next.released);
  assert.equal(confirmed.status, 200);
  assert.equal(recovered.status, 200);
  const root = JSON.parse(confirmed.text);
  assert.match(root.id, /^[a-f0-9]{64}$/);
  assert.ok(root.value);
  assert.deepEqual(JSON.parse(recovered.text), root, 'lost or replaced confirmed value');
  assert.equal(after.traffic.overflow, false);
  assert.deepEqual(parsed.map(row => row.key), after.keys);
  function key(kind, match) {
    const rows = parsed.filter(({ parsed: p }) => p?.kind === kind && p.namespaceId === old.namespaceId && match(p));
    assert.equal(rows.length, 1, 'expected one ' + kind);
    return rows[0].key;
  }
  const start = key('start', p => p.shard === old.shard && p.term === next.number);
  const hint = key('hint', p => p.objectId === root.id && p.shard === old.shard &&
    p.generation === 1 && p.term === next.number && p.commit === '0' && p.dueUnixMs === '0');
  const log = key('small-log', p => p.objectId === root.id && p.number === 0 && p.generation === 1 &&
    p.term === old.number && p.first === '1' && p.last === '1');

  const events = after.traffic.events.filter(e => e.end > e.start && e.end <= after.traffic.seq);
  const put = (key, nodes) => events.find(e => e.key === key && e.method === 'PUT' &&
    e.status === 200 && nodes.includes(e.node));
  const open = put(start, [next.owner]);
  assert.ok(open && open.start > before.traffic.seq, 'missing successor OPEN');
  const marker = after.entries.find(row => row.key === start);
  assert.equal(open.digest, digest(marker.body));
  const due = put(hint, [next.owner]);
  assert.ok(due && due.end < open.start, 'OPEN before due-now hint');
  const upload = put(log, [old.owner, ...old.partners]);
  assert.ok(upload && upload.end < open.start, 'OPEN before publication');
  assert.match(upload.digest, /^[a-f0-9]{64}$/);
  assert.ok(events.some(e => e.method === 'GET' && [200, 206].includes(e.status) && e.node === next.owner &&
    e.start > open.end && e.key === log && e.digest === upload.digest), 'missing bucket read of the published log');

  // These disk receipts are sampled after service. They cannot establish
  // the order of earlier finish replies or replace the missing-peer case.
  const expected = old.partners.filter(node => node !== absent);
  assert.deepEqual(journals.map(row => row.node).sort(), expected.sort());
  for (const row of journals) assert.equal(row.fenced, true, 'missing partner fence');
}
