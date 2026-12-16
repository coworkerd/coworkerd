import assert from 'node:assert/strict';
import { checkWaiting } from './takeover.mjs';

// The small disposable shard starts at term one. Read the whole epochs/
// prefix from the bucket independently of both the route and the wait report.
// Keep decimal epochs as strings, including those outside Number's range.
export function readTerms(entries) {
  const files = new Map();
  let prefix;
  for (const { key, body } of entries) {
    const part = /^(do\/([a-f0-9]{64})\/shards\/(0|[1-9]\d*)\/epochs\/)([a-f0-9]{16})(?:\.(start|released))?$/.exec(key);
    assert.ok(part, 'unexpected epoch key');
    prefix ??= part[1];
    assert.equal(part[1], prefix, 'mixed shards');
    const epoch = BigInt('0x' + part[4]).toString();
    // This reader only sees canonical writes from our disposable product.
    // A rounded JSON number must not turn another format or shard into this one.
    const row = JSON.parse(body, (name, value, token) => {
      if (['format', 'shard', 'confirmations'].includes(name)) {
        assert.ok(Number.isSafeInteger(value) && token.source === String(value), 'invalid number token');
      }
      return value;
    });
    assert.equal(row.format, 0x70000001, 'expected fresh bucket format');
    if (part[5] === 'start') {
      assert.ok(row.start === 'open' || row.start === 'void', 'unknown start');
    } else {
      assert.equal(row.namespaceId, part[2]);
      assert.equal(String(row.shard), part[3]);
      assert.equal(row.epoch, epoch);
      assert.match(row.nodeEpoch, /^[1-9]\d{0,19}$/);
      assert.ok(BigInt(row.nodeEpoch) < 2n ** 64n);
      assert.ok(typeof row.nodeId === 'string' && row.nodeId);
    }
    const name = part[5] ?? 'term';
    const group = files.get(epoch) ?? {};
    assert.ok(!group[name], 'repeated epoch key');
    group[name] = row;
    files.set(epoch, group);
  }
  const history = [];
  for (let i = 1; i <= files.size; ++i) {
    const { term, start, released } = files.get(String(i)) ?? {};
    assert.ok(term, 'missing term');
    const prior = history.at(-1);
    assert.deepEqual(term.previous, prior && {
      epoch: prior.number, nodeId: prior.owner, nodeEpoch: prior.nodeEpoch,
    }, 'wrong predecessor');
    assert.match(term.nonce, /^[a-f0-9]{32}$/);
    assert.ok(Array.isArray(term.partners) && term.partners.every(id => typeof id === 'string' && id));
    assert.equal(new Set([term.nodeId, ...term.partners]).size, term.partners.length + 1);
    assert.ok(Number.isInteger(term.confirmations) && term.confirmations >= (term.partners.length ? 1 : 0) &&
      term.confirmations <= term.partners.length);
    if (released) {
      assert.equal(released.nodeId, term.nodeId, 'foreign release');
      assert.equal(released.nodeEpoch, term.nodeEpoch, 'foreign release');
    }
    history.push({ namespaceId: term.namespaceId, shard: term.shard, number: term.epoch,
      owner: term.nodeId, nodeEpoch: term.nodeEpoch, nonce: term.nonce, partners: term.partners,
      confirmations: term.confirmations, start: start?.start, released: !!released });
  }
  return history;
}

// A second successor can have several VOID predecessors. Never let the
// waiting node select the previous OPEN or supply the vote count to the test.
export function checkTermWait({ entries, node, nodeEpoch, waiting, response, ...observations }) {
  const history = readTerms(entries);
  const candidate = history.pop();
  assert.equal(candidate?.owner, node, 'wrong candidate');
  assert.equal(candidate.nodeEpoch, nodeEpoch, 'wrong candidate registration');
  assert.ok(!candidate.released, 'released candidate');
  while (history.at(-1)?.start === 'void') history.pop();
  const old = history.at(-1);
  assert.equal(old?.start, 'open', 'missing last OPEN');
  assert.ok(!old.released, 'released predecessor');
  const rows = waiting.filter(row => row.namespaceId === old.namespaceId && row.shard === old.shard);
  assert.equal(rows.length, 1, 'expected one wait for this shard');
  checkWaiting({ ...observations, old, candidate, response, status: rows[0] });
  assert.equal(response.body.retryable, true);
}

// The sole holder is down. No other node has a copy to upload. A request
// can create the successor's term, but cannot create a database file or
// decide its start. Check the first refusal and a separate read on retry.
export function checkSoleHold({ before, holder, successor, write, read }) {
  const [old, extra] = readTerms(before.entries);
  assert.ok(old && !extra && !old.released && old.start === 'open', 'expected just one OPEN');
  assert.equal(old.owner, holder.nodeId);
  assert.equal(old.nodeEpoch, holder.epoch);
  assert.deepEqual(old.partners, []);
  assert.notEqual(successor.nodeId, holder.nodeId);

  const files = snap => snap.keys.filter(key => key.startsWith('do/' + old.namespaceId + '/objects/')).sort();
  let proposal;
  for (const { snapshot, response } of [write, read]) {
    const history = readTerms(snapshot.entries);
    assert.equal(history.length, 2, 'expected one successor');
    assert.equal(history[0].released, false, 'unexpected release');
    for (const entry of before.entries) {
      assert.deepEqual(snapshot.entries.find(row => row.key === entry.key), entry, 'original term changed');
    }
    const candidate = history[1];
    assert.equal(candidate.owner, successor.nodeId);
    assert.equal(candidate.nodeEpoch, successor.epoch);
    assert.deepEqual(candidate.partners, []);
    assert.equal(candidate.start, undefined, 'candidate decided before release');
    assert.equal(candidate.released, false);
    const record = snapshot.entries.find(row => row.key.endsWith('/0000000000000002'));
    proposal ??= record;
    assert.deepEqual(record, proposal, 'candidate changed on retry');
    assert.deepEqual(files(snapshot), files(before), 'database files changed while waiting');
    assert.equal(response.status, 503);
    assert.equal(response.body.code, 'DO_SHARD_WAITING');
    assert.equal(response.body.dispatched, false);
    assert.equal(response.body.retryable, true);
  }
}
