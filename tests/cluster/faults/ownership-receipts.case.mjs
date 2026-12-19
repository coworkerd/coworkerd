import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually, json, request } from '../cluster.mjs';
import lookup from './owner-lookup.case.mjs';
import { historyOf, readChains, termName } from './ownership-chain.mjs';
import { deploy, place } from './takeover-live.mjs';

const hash = body => createHash('sha256').update(body).digest('hex');

// The relay holds the original reply and any retry on this key until the
// daemon has died. An empty-shard GET creates a receipt without user data.
export function checkReplay(snapshot, root, old, current, other, outcome, boundary) {
  const key = termName(root, 1);
  const result = historyOf(readChains(snapshot.entries), root);
  const events = snapshot.traffic.events.filter(e => e.key === key && e.node === old.nodeId);
  const initial = events.find(e => e.held && e.held <= boundary);
  assert.equal(initial?.fault, outcome === 'landed' ? 'landed' : 'absent', 'R1: wrong injection');
  assert.equal(initial.conditional, true, 'R1: first proposal was unconditional');
  const later = events.filter(e => e.start > boundary);
  const reads = later.filter(e => e.method === 'GET');
  const creates = later.filter(e => e.method === 'PUT');
  const bytes = hash(snapshot.entries.find(e => e.key === key).body);
  assert.ok(reads.some(e => e.status === 200 && e.digest === bytes), 'R1: winner never read back');
  const first = result[0].record;
  assert.equal(first.partners.length, 0, 'R1: not a sole holder');
  if (outcome === 'other') {
    assert.equal(first.nodeId, other, 'R1: foreign winner displaced');
    assert.notEqual(bytes, initial.digest);
    assert.equal(creates.length, 0, 'R1: replayed against the foreign term');
    return;
  }
  assert.equal(bytes, initial.digest, 'R1: original proposal changed');
  assert.deepEqual([first.nodeId, first.nodeEpoch, first.instance],
    [old.nodeId, old.epoch, old.instance], 'R1: foreign receipt');
  if (outcome === 'absent') {
    assert.ok(creates.length, 'R1: missing replay');
    assert.ok(reads.some(e => e.status === 404 && e.end < creates[0].start), 'R1: no negative read before replay');
    assert.ok(creates.every(e => e.conditional && e.digest === initial.digest), 'R1: changed replay');
  } else {
    assert.equal(creates.length, 0, 'R1: replayed a landed create');
  }
  assert.deepEqual([result[0].end?.kind, result[0].end?.nodeEpoch], ['continued', current.epoch],
    'R1/E1: no continuation under the new live epoch');
  assert.deepEqual([result[1]?.record.nodeId, result[1]?.record.nodeEpoch, result[1]?.record.instance],
    [old.nodeId, current.epoch, current.instance], 'R1: served under a dead epoch');
}

async function run(cluster, barriers) {
  const [owner, other] = cluster.nodes;
  const base = await deploy(cluster, 'receipts');
  const command = (...args) => cluster.compose(['exec', '-T', 'takeover-store', 'node',
    '/takeover-store.mjs', ...args]);
  const snapshot = async () => JSON.parse(await command('snapshot'));
  const used = new Set();
  async function active(node, expected) {
    return eventually('R1: membership on ' + node, async () => {
      const { membership } = await cluster.state(node);
      assert.equal(membership.leaseStatus, 'active');
      assert.deepEqual(membership.members.filter(m => m.state === 'active' && m.durableProcesses > 0)
        .map(m => m.nodeId).sort(), [...expected].sort());
      return { nodeId: node, epoch: membership.epoch, instance: membership.instance };
    }, { timeout: 50000 });
  }
  async function serve(node, root) {
    const response = await eventually('R1: live term after restart', async () => {
      const reply = await request(cluster.urls[node], root.route, { timeout: 20000 });
      assert.notEqual(reply.status, 503);
      return reply;
    }, { timeout: 50000 });
    assert.deepEqual(json(response, 200, 'R1 read'), { id: root.object });
  }

  await cluster.compose(['stop', '--timeout', '45', other], { timeout: 70000 });
  for (const outcome of ['landed', 'absent', 'other']) {
    const old = await active(owner, [owner]);
    let root;
    for (let i = 0; i < 1000; ++i) {
      root = place(base, outcome + i, [owner]);
      if (!used.has(root.shard)) break;
    }
    assert.ok(!used.has(root.shard));
    used.add(root.shard);
    const one = termName(root, 1);
    await command('arm', one, outcome === 'landed' ? 'landed' : 'absent');
    const pending = request(cluster.urls[owner], root.route, { timeout: 45000 }).catch(() => null);
    const held = await eventually('R1: unresolved ' + outcome, async () => {
      const trace = JSON.parse(await command('trace'));
      const put = trace.events.find(e => e.node === owner && e.key === one && e.held);
      assert.ok(put);
      return put;
    });
    const step = barriers.step(owner, 'receipt', outcome, 1);
    const gate = barriers.hold(step);
    const reach = barriers.reach(step, { digest: held.digest });
    await gate.reached;
    try {
      await gate.stop('kill');
    } finally {
      gate.release();
      await reach;
      await command('arm', one, 'resume');
    }
    const unconfirmed = await pending;
    assert.ok(!unconfirmed || unconfirmed.status === 503, 'R1: service before receipt resolution');
    if (outcome === 'other') {
      await cluster.compose(['start', other]);
      await cluster.refreshUrl(other);
      await active(other, [other]);
      await serve(other, root);
    }
    const prior = await snapshot();
    const onDisk = prior.entries.find(e => e.key === one);
    if (outcome === 'absent') assert.equal(onDisk, undefined, 'R1: the absent create landed');
    else assert.equal(JSON.parse(onDisk.body).nodeId, outcome === 'other' ? other : owner);
    await gate.restore();
    const current = await active(owner, outcome === 'other' ? [owner, other] : [owner]);
    assert.notEqual(current.instance, old.instance);
    assert.ok(BigInt(current.epoch) > BigInt(old.epoch));
    await serve(owner, root);
    checkReplay(await snapshot(), root, old, current, other, outcome, prior.traffic.seq);
  }
}

export default { name: 'ownership-receipts', options: lookup.options, run, timeoutMs: 360000 };
