import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { request } from '../cluster.mjs';
import { historyOf, readChains, termName } from './ownership-chain.mjs';
import { active, deploy, place, stop } from './takeover-live.mjs';
import { checkWaiting } from './takeover.mjs';

async function run(cluster, barriers) {
  const root = place(await deploy(cluster, 'takeover-wait'), 'held', cluster.nodes);
  const [owner, ...peers] = root.order;
  const snapshot = async () => JSON.parse(await cluster.compose(['exec', '-T', 'takeover-store', 'node',
    '/takeover-store.mjs', 'snapshot']));

  await active(cluster, owner, cluster.nodes);
  const initial = await request(cluster.urls[owner], root.route,
    { method: 'POST', body: root.value, timeout: 20_000 });
  assert.equal(initial.status, 200);
  assert.deepEqual(JSON.parse(initial.text), { id: root.object, value: root.value });

  const before = await snapshot();
  const [term, ...otherTerms] = historyOf(readChains(before.entries), root);
  assert.deepEqual(otherTerms, []);
  assert.equal(term.end, undefined);
  assert.equal(term.record.nodeId, owner);
  assert.equal(term.record.partners.length, 2);
  const [candidate] = peers.filter(node => !term.record.partners.includes(node));
  assert.ok(candidate);

  // Leave a proposer with no access to either old confirming partner.
  // Their observed exits give an independent empty set of finish answers.
  const victims = [owner, ...term.record.partners];
  await Promise.all(victims.map(node => stop(barriers, node, 'before-takeover', root.object, {})));
  await active(cluster, candidate, [candidate]);

  const response = await request(cluster.urls[candidate], root.route,
    { method: 'POST', body: 'must not be committed', timeout: 30_000 });
  barriers.clientResult(barriers.step(candidate, 'refusal', root.object, 1), response);
  const { durableLog } = await cluster.state(candidate);
  const status = durableLog.data.waiting.find(row => row.namespaceId === root.namespaceId && row.shard === root.shard);
  assert.ok(status, 'missing waiting status after the attempted write');
  const after = await snapshot();
  assert.equal(after.traffic.overflow, false);
  const created = after.entries.some(({ key }) => key === termName(root, 2));
  const writes = after.traffic.events.filter(event => event.node === candidate && event.start > before.traffic.seq &&
    event.method === 'PUT' && event.key.startsWith('do/' + root.namespaceId + '/objects/' + root.object + '/'));
  checkWaiting({
    old: { namespaceId: root.namespaceId, shard: root.shard, owner, number: term.record.term,
      partners: term.record.partners, confirmations: term.record.confirmations },
    candidate: { number: 2, created },
    completed: new Set(),
    status,
    response: { status: response.status, body: JSON.parse(response.text) },
    writes,
  });
}

export default {
  name: 'takeover-waiting', run, timeoutMs: 120_000,
  options: {
    fourNodes: true, nodeComposeResources: { cpus: 2 },
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
    composeOverlay: fileURLToPath(new URL('./takeover-store.yml', import.meta.url)),
    configureNode: node => ({
      durableObjects: { processes: 1, peers: 2 },
      storage: { endpoint: 'http://takeover-store:' + (8334 + Number(node.at(-1))),
        credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
    }),
  },
};
