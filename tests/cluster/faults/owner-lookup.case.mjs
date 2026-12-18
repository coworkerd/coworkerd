import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { eventually, json, request } from '../cluster.mjs';
import { deploy, place } from './takeover-live.mjs';

const reader = 'node-3';

// The original owner ranks first again after rejoining. Falling back to
// rendezvous order must now give a different answer from reading the term.
export function checkOwnerLookup(root, before, after) {
  const [first, next] = root.order;
  assert.notEqual(first, next);
  const prefix = 'do/' + root.namespaceId + '/shards/' + root.shard + '/epochs/';
  const prior = prefix + '0000000000000001';
  const current = prefix + '0000000000000002';
  for (const snap of [before, after]) {
    assert.equal(snap.traffic.overflow, false);
    const entries = new Map(snap.entries.filter(e => e.key.startsWith(prefix)).map(e => [e.key, JSON.parse(e.body)]));
    assert.equal(entries.get(prior).nodeId, first);
    assert.equal(entries.get(prior + '.start').start, 'open');
    assert.equal(entries.get(prior + '.released').nodeId, first);
    assert.equal(entries.get(current).nodeId, next);
    assert.equal(entries.get(current).previous.epoch, '1');
    assert.equal(entries.get(current).previous.nodeId, first);
    assert.equal(entries.get(current + '.start').start, 'open');
    assert.equal(entries.size, 5, 'unexpected release or change of term');
  }
  const events = after.traffic.events.filter(e => e.node === reader);
  for (const event of events) {
    assert.doesNotMatch(event.key, /\/epochs\/\d{20}(?:\.|$)/, 'legacy epoch lookup');
    assert.ok(['GET', 'LIST', 'HEAD'].includes(event.method), 'non-hosting node wrote ' + event.key);
  }
  assert.ok(events.some(e => e.start > before.traffic.seq && e.method === 'GET' &&
    e.key === current && e.status === 200), 'non-hosting node never read the winning term');
}

async function run(cluster, barriers) {
  const root = place(await deploy(cluster, 'lookup'), 'one', cluster.nodes.filter(n => n !== reader));
  const [first, next] = root.order;
  async function agree(expected) {
    for (const node of Object.keys(expected)) {
      await eventually('active registrations on ' + node, async () => {
        const { membership, processes } = await cluster.state(node);
        assert.equal(membership.leaseStatus, 'active');
        const members = membership.members.filter(m => m.state === 'active');
        assert.deepEqual(Object.fromEntries(members.map(m => [m.nodeId, m.epoch])), expected);
        for (const member of members) assert.equal(member.durableProcesses, member.nodeId === reader ? 0 : 1);
        if (node === reader) assert.ok(!processes.entries.some(p => p.processClass === 'durable'));
      });
    }
  }
  async function call(node, stage, write = false) {
    const response = await request(cluster.urls[node], root.route,
      { timeout: 20000, ...(write && { method: 'POST', body: root.value }) });
    barriers.clientResult(barriers.step(node, 'client', stage, 1), response);
    assert.deepEqual(json(response, 200, stage), { id: root.object, value: root.value });
  }
  async function snapshot() {
    return JSON.parse(await cluster.compose(['exec', '-T', 'takeover-store', 'node',
      '/takeover-store.mjs', 'snapshot']));
  }

  await agree({ [first]: '1', [next]: '1', [reader]: '1' });
  await call(first, 'confirm', true);
  await call(reader, 'initial owner');
  await cluster.compose(['stop', '--timeout', '45', first], { timeout: 70000 });
  await agree({ [next]: '1', [reader]: '1' });
  await call(next, 'take over');
  await call(reader, 'new owner');
  await cluster.compose(['start', first]);
  await cluster.refreshUrl(first);
  await agree({ [first]: '2', [next]: '1', [reader]: '1' });
  await call(next, 'incumbent after rejoin');
  const before = await snapshot();
  const response = await request(cluster.urls[reader], root.route, { timeout: 20000 });
  barriers.clientResult(barriers.step(reader, 'client', 'lookup after rejoin', 1), response);
  const after = await snapshot();
  barriers.observe(barriers.step(reader, 'bucket', 'lookup', 1),
    after.traffic.events.filter(e => e.node === reader));
  assert.deepEqual(json(response, 200, 'lookup after rejoin'), { id: root.object, value: root.value });
  checkOwnerLookup(root, before, after);
}

export default {
  name: 'owner-lookup',
  options: {
    nodeComposeResources: { cpus: 2 },
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3000, listIntervalMs: 200 },
    composeOverlay: fileURLToPath(new URL('./takeover-store.yml', import.meta.url)),
    configureNode: node => ({
      ...(node === reader && { durableObjects: { processes: 0 } }),
      storage: { endpoint: 'http://takeover-store:' + (8334 + Number(node.at(-1))),
        credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
    }),
  },
  run,
};
