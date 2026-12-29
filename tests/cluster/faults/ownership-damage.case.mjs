import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { join } from 'node:path';
import { durableAnswer, eventually, json, notReady, request } from '../cluster.mjs';
import lookup from './owner-lookup.case.mjs';
import { historyOf, readChains, termName, termsPrefix } from './ownership-chain.mjs';
import { oxKeys } from './ox.mjs';
import { deploy, place } from './takeover-live.mjs';

// Manufacture the exceptional *input*, never the observed result. A fresh
// shard for each history keeps every first lookup cold. The third node has a
// live membership but no durable process. All requests go to real nodes.
export async function coldShards(cluster, barriers) {
  const base = await deploy(cluster, 'damage');
  const nodes = cluster.nodes;
  const hosts = nodes.slice(0, 2);
  const idle = nodes[2];
  const members = new Map();
  for (const node of nodes) {
    const { membership } = await cluster.state(node);
    assert.equal(membership.leaseStatus, 'active');
    const member = membership.members.find(m => m.nodeId === node);
    assert.equal(member.state, 'active');
    assert.equal(member.durableProcesses, node === idle ? 0 : 1);
    members.set(node, { nodeId: node, nodeEpoch: membership.epoch, instance: membership.instance });
  }
  const used = new Set();
  function fresh(name) {
    for (let i = 0; i < 1000; ++i) {
      const root = place(base, name + i, hosts);
      if (used.has(root.shard)) continue;
      used.add(root.shard);
      const all = place(base, name + i, nodes).order;
      return { ...root, afterIdle: all[(all.indexOf(idle) + 1) % all.length] };
    }
    assert.fail('could not place an independent shard');
  }
  const command = (...args) => cluster.compose(['exec', '-T', 'takeover-store', 'node',
    '/takeover-store.mjs', ...args]);
  const snapshot = async () => JSON.parse(await command('snapshot'));
  const seed = (key, record) => command('seed', key, JSON.stringify(record));
  function term({ namespaceId, shard }, number, node) {
    return { format: 2, namespaceId, shard, term: number, ...members.get(node),
      nonce: randomBytes(16).toString('hex'), partners: [], confirmations: 0 };
  }
  function mark({ namespaceId, shard, term }, node, kind) {
    const { nodeEpoch } = members.get(node);
    return { format: 2, namespaceId, shard, term, nodeId: node, nodeEpoch, kind };
  }
  async function refuse(root, label, gap = false) {
    const before = await snapshot();
    for (const host of hosts) {
      const reply = await request(cluster.urls[host], root.route, {
        method: 'POST', body: `refused-${host}-${root.value}`, timeout: 20000,
      });
      barriers.clientResult(barriers.step(host, 'client', label, 1), reply);
      assert.equal(reply.status, 503, label + ': served a blocked shard');
    }
    const after = await snapshot();
    const shardData = ({ key }) => key.startsWith(termsPrefix(root)) ||
      key.startsWith('do/' + root.namespaceId + '/objects/' + root.object + '/');
    assert.deepEqual(after.entries.filter(shardData), before.entries.filter(shardData), label + ': bucket changed');
    const trace = after.traffic.events.filter(e => e.start > before.traffic.seq &&
      e.key.startsWith(termsPrefix(root)));
    assert.ok(trace.some(e => e.method === 'LIST' && e.status === 200), label + ': no listing');
    assert.ok(!trace.some(e => ['PUT', 'DELETE'].includes(e.method)), label + ': attempted a change');
    if (gap) assert.ok(trace.some(e => e.omitted === termName(root, 1) + '.end'), 'I3: gap never delivered');
    if (!label.startsWith('S3')) {
      const readers = new Set(trace.filter(e => e.method === 'LIST' && (!gap || e.omitted)).map(e => e.node));
      for (const node of readers) await damage(node, root, true);
      return readers;
    }
  }
  async function damage(node, root, expected) {
    await eventually('I3: damage state on ' + node, async () => {
      const { damaged } = (await cluster.state(node)).durableLog.data;
      assert.ok(Array.isArray(damaged), 'I3: missing damage diagnostics');
      if (damaged.some(d => d.namespaceId === root.namespaceId && d.shard === root.shard) !== expected) {
        notReady(`waiting for damage flag ${expected} on ${node}`);
      }
    });
  }

  async function empty(root, label) {
    for (const host of root.order) {
      await eventually(label + ': empty on ' + host, async () => {
        const reply = await request(cluster.urls[host], root.route, { timeout: 20000 });
        assert.deepEqual(durableAnswer(reply, label, ['DO_SHARD_WAITING', 'DO_RECOVERING']), { id: root.object });
      });
    }
  }

  return { empty, fresh, term, mark, seed, refuse, damage, command, snapshot, idle };
}

async function run(cluster, barriers) {
  const { empty, fresh, term, mark, seed, refuse, damage, command, snapshot, idle } =
    await coldShards(cluster, barriers);
  const unavailable = fresh('idle');
  const held = term(unavailable, 1, idle);
  Object.assign(held, { partners: [unavailable.order[1]], confirmations: 1 });
  await seed(termName(unavailable, 1), held);
  await refuse(unavailable, 'S3 present without durable processes');
  const { membership } = await cluster.state(idle);
  assert.equal(membership.leaseStatus, 'active');
  assert.equal(membership.epoch, held.nodeEpoch);
  await seed(termName(unavailable, 1) + '.end', mark(held, idle, 'released'));
  await empty(unavailable, 'S3 after release');
  const resumed = historyOf(readChains((await snapshot()).entries), unavailable);
  assert.equal(resumed[0].end.kind, 'released');
  assert.equal(resumed[1].record.nodeId, unavailable.afterIdle);

  // The first owner releases to the other host. The recorded second
  // owner never dispatched this proposal, so T4 cannot justify adopting it.
  for (const variant of ['gap', 'partnered']) {
    const root = fresh(variant);
    const [owner, other] = root.order;
    const first = term(root, 1, other);
    const end = termName(root, 1) + '.end';
    await seed(termName(root, 1), first);
    await seed(end, mark(first, other, 'released'));
    const dropped = term(root, 2, owner);
    if (variant === 'partnered') Object.assign(dropped, { partners: [other], confirmations: 1 });
    await seed(termName(root, 2), dropped);
    await command('arm', end, 'omit');
    let readers;
    try {
      readers = await refuse(root, 'I3 missing predecessor end ' + variant, true);
    } finally {
      await command('arm', end, 'restore');
    }

    const restored = await eventually('I3 whole listing', async () => {
      const response = await request(cluster.urls[owner], root.route, { timeout: 20000 });
      return durableAnswer(response, 'I3 whole listing', ['DO_SHARD_WAITING', 'DO_RECOVERING']);
    });
    assert.deepEqual(restored, { id: root.object });
    const write = await request(cluster.urls[owner], root.route, { method: 'POST', body: root.value, timeout: 20000 });
    barriers.clientResult(barriers.step(owner, 'client', 'O4 confirmed ' + variant, 1), write);
    const expected = { id: root.object, value: root.value };
    assert.deepEqual(json(write, 200, 'O4 first write'), expected);
    assert.deepEqual(json(await request(cluster.urls[other], root.route), 200, 'O4 read back'), expected);
    for (const node of readers) await damage(node, root, false);
    const good = await snapshot();
    const chain = historyOf(readChains(good.entries), root);
    assert.equal(chain.length, 3, 'O4: dropped term must not serve');
    assert.equal(chain[1].end.kind, 'continued', 'O4: wrong handoff');
    assert.equal(chain[2].record.nodeId, owner, 'O4: wrong owner');
    assert.equal(chain[2].end, undefined);
    const binary = join(process.env.COWORKERD_CLUSTER_BIN_DIR ?? 'build', 'coworkerd-data-ox-keys');
    const rows = await oxKeys(binary, good.entries.map(e => e.key), { signal: barriers.signal });
    const cuts = rows.filter(({ parsed: p }) => p?.kind === 'cut' && p.objectId === root.object);
    assert.deepEqual(cuts.map(({ parsed: p }) => [p.term, p.first]), [['3', '1']], 'O3: missing cold cut');
  }
}

export default { name: 'ownership-damage', options: lookup.options, run, timeoutMs: 180000 };
