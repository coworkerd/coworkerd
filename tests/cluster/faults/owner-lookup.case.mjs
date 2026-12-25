import { historyOf, readChains, termName } from './ownership-chain.mjs';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { eventually, json, request } from '../cluster.mjs';
import { deploy, place } from './takeover-live.mjs';

const reader = 'node-3';

// The original owner ranks first again after rejoining. Falling back to
// rendezvous order must now give a different answer from reading the term.
// The node that found the owner keeps it, so it reads nothing between `found`
// and `kept`. After its restart, between `before` and `after`, it has to read.
export function checkOwnerLookup(root, { found, kept, before, after }) {
  const [first, next] = root.order;
  assert.notEqual(first, next);
  const winners = new Set();
  for (const snap of [found, kept, before, after]) {
    assert.equal(snap.traffic.overflow, false);
    const chain = historyOf(readChains(snap.entries), root);
    assert.ok(chain.length >= 2, 'S2: no successor');
    assert.equal(chain[0].record.nodeId, first, 'S2: wrong first owner');
    assert.equal(chain[0].end?.kind, 'released', 'E1: maintenance must release');
    // The successor can take the original owner back as a partner. That is another term of the same owner.
    for (const [i, { record, end }] of chain.entries()) if (i > 0) {
      assert.equal(record.nodeId, next, 'S2: wrong successor');
      if (end || i + 1 < chain.length) assert.equal(end?.kind, 'continued', 'S3: incumbent must stay current');
      winners.add(termName(root, i + 1));
    }
  }
  const events = after.traffic.events.filter(e => e.node === reader);
  for (const event of events) {
    assert.doesNotMatch(event.key, /\/shards\/\d+\/(?:epochs\/|owner$)/, 'legacy epoch lookup');
    assert.ok(['GET', 'LIST', 'HEAD'].includes(event.method), 'non-hosting node wrote ' + event.key);
  }
  const reads = events.filter(e => e.method === 'GET' && winners.has(e.key) && e.status === 200);
  assert.ok(!reads.some(e => e.start > found.traffic.seq && e.start <= kept.traffic.seq),
    'non-hosting node looked for an owner that it had found');
  assert.ok(reads.some(e => e.start > before.traffic.seq), 'non-hosting node never read the winning term');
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
  const found = await snapshot();
  await call(reader, 'kept owner after rejoin');
  const kept = await snapshot();
  // Only now, with the original owner back, does a lookup have to tell the two apart.
  await cluster.compose(['stop', '--timeout', '45', reader], { timeout: 70000 });
  await cluster.compose(['start', reader]);
  await cluster.refreshUrl(reader);
  await agree({ [first]: '2', [next]: '1', [reader]: '2' });
  const before = await snapshot();
  const response = await request(cluster.urls[reader], root.route, { timeout: 20000 });
  barriers.clientResult(barriers.step(reader, 'client', 'lookup after rejoin', 1), response);
  const after = await snapshot();
  barriers.observe(barriers.step(reader, 'bucket', 'lookup', 1),
    after.traffic.events.filter(e => e.node === reader));
  assert.deepEqual(json(response, 200, 'lookup after rejoin'), { id: root.object, value: root.value });
  checkOwnerLookup(root, { found, kept, before, after });
}

export default {
  name: 'owner-lookup',
  options: {
    nodeComposeResources: { cpus: 2 },
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
    composeOverlay: fileURLToPath(new URL('./takeover-store.yml', import.meta.url)),
    configureNode: node => ({
      ...(node === reader && { durableObjects: { processes: 0 } }),
      storage: { endpoint: 'http://takeover-store:' + (8334 + Number(node.at(-1))),
        credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
    }),
  },
  run,
};
