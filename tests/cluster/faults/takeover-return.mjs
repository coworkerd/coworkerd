import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readTerms } from './takeover-terms.mjs';

const digest = body => createHash('sha256').update(body).digest('hex');

// These checks concern a sole holder and its already waiting successor.
// The release is read by exact key before the first client request after
// return. The successor must separately read the same bytes before OPEN.
export function checkReturn({ pending, returned, release, after, parsed, object }) {
  const [old, next, extra] = readTerms(pending.entries);
  assert.ok(old && next && !extra && old.start === 'open' && !old.released);
  assert.deepEqual(old.partners, []);
  assert.equal(old.owner, returned.nodeId);
  assert.ok(BigInt(returned.epoch) > BigInt(old.nodeEpoch), 'holder registration did not advance');
  assert.notEqual(next.owner, old.owner);
  assert.ok(!next.start && !next.released, 'proposal already decided');
  const released = { ...old, released: true };
  assert.deepEqual(readTerms([...pending.entries, release]), [released, next]);
  assert.deepEqual(readTerms(after.entries), [released, { ...next, start: 'open' }]);
  for (const entry of [...pending.entries, release]) {
    assert.deepEqual(after.entries.find(row => row.key === entry.key), entry, 'changed term or release bytes');
  }

  assert.equal(after.traffic.overflow, false);
  assert.deepEqual(parsed.map(row => row.key), after.keys);
  function key(kind, match) {
    const rows = parsed.filter(({ parsed: p }) => p?.kind === kind && p.namespaceId === old.namespaceId && match(p));
    assert.equal(rows.length, 1, 'expected one ' + kind);
    return rows[0].key;
  }
  const start = key('start', p => p.shard === old.shard && p.term === next.number);
  const log = key('small-log', p => p.objectId === object && p.number === 0 && p.generation === 1 &&
    p.term === old.number && p.first === '1' && p.last === '1');
  assert.ok(!pending.keys.includes(log), 'log already published before the return');

  const events = after.traffic.events.filter(e => e.end > e.start && e.end <= after.traffic.seq);
  function receipt(node, method, key, status = [200]) {
    const event = events.find(e => e.node === node && e.method === method && e.key === key && status.includes(e.status));
    assert.ok(event, 'missing ' + node + ' ' + method + ' ' + key);
    return event;
  }
  const upload = receipt(old.owner, 'PUT', log);
  const put = receipt(old.owner, 'PUT', release.key);
  const observed = receipt(next.owner, 'GET', release.key);
  const open = receipt(next.owner, 'PUT', start);
  const read = receipt(next.owner, 'GET', log, [200, 206]);
  assert.ok(upload.start > pending.traffic.seq && upload.end < put.start, 'missing retained upload before release');
  assert.equal(put.digest, digest(release.body));
  assert.equal(observed.digest, put.digest);
  // An overlapping GET can see a completed create before its reply arrives.
  assert.ok(put.start < observed.end && observed.end < open.start, 'missing release observation before OPEN');
  assert.equal(open.digest, digest(after.entries.find(row => row.key === start).body));
  assert.ok(open.end < read.start, 'bucket read before OPEN');
  assert.match(upload.digest, /^[a-f0-9]{64}$/);
  assert.equal(read.digest, upload.digest, 'bucket read differs from returned log');
}
