// node tests/cluster/faults/takeover-live.mjs <kernel> core
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { eventually, json, notReady, request } from '../cluster.mjs';
import { withBarriers } from './barriers.mjs';
import { fixtureProcesses } from './register.mjs';
import { oxKeys } from './ox.mjs';
import { checkBucket, checkReads } from './takeover-publish.mjs';

const source = `import { DurableObject } from 'cloudflare:workers';
export class Root extends DurableObject {
  async fetch(req) {
    const store = this.ctx.storage;
    if (req.method === 'POST') await store.put('value', await req.json());
    return Response.json({ id: this.ctx.id.toString(), value: await store.get('value') });
  }
}
export default { fetch(req, env) { return env.DB.getByName(new URL(req.url).searchParams.get('name')).fetch(req); } };`;

export async function deploy(cluster, name) {
  const tenant = await cluster.tenant(name);
  await cluster.deploy(tenant, 'probe', source, { wrangler: {
    durable_objects: { bindings: [{ name: 'DB', class_name: 'Root' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Root'] }],
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Root',
    { token: tenant.token });
  assert.match(namespaceId, /^[a-f0-9]{64}$/);
  return { name, namespaceId, shards, value: randomUUID() };
}

// Pick one name for both tenants so one stop loses both owners and
// the same two partners must finish both independent histories.
export function place(root, name, nodes) {
  const { namespaceId, shards } = root;
  const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name' + name).digest();
  const shard = Number(id.readBigUInt64BE() % BigInt(shards));
  const score = node => createHash('sha256').update(namespaceId + '/' + shard + '\0' + node).digest().readBigUInt64BE();
  const order = [...nodes].sort((a, b) => score(a) > score(b) ? -1 :
    score(a) < score(b) ? 1 : a.localeCompare(b));
  return { ...root, order, shard, route: '/' + root.name + '/probe?name=' + name, object: id.toString('hex') };
}

export async function stop(barriers, node, operation, position, detail) {
  const step = barriers.step(node, operation, position, 1);
  const gate = barriers.hold(step);
  const reach = barriers.reach(step, detail);
  await gate.reached;
  try {
    await gate.stop('kill');
  } finally {
    gate.release();
    await reach;
  }
  return gate;
}

export async function active(cluster, node, expected) {
  return eventually('active members on ' + node, async () => {
    const { membership } = await cluster.state(node);
    if (membership.selfExpired || membership.leaseStatus !== 'active') notReady(`${node} lease ${membership.leaseStatus}`);
    assert.equal(membership.selfExpired, false);
    assert.equal(membership.leaseStatus, 'active');
    const members = membership.members.filter(m => m.state === 'active' && m.durableProcesses > 0);
    const seen = members.map(m => m.nodeId).sort();
    if (seen.length !== expected.length || !expected.every(id => seen.includes(id))) {
      notReady(`${node} sees ${seen}, waiting for ${expected}`);
    }
    assert.deepEqual(seen, [...expected].sort());
    const self = members.find(m => m.nodeId === node);
    assert.equal(self.epoch, membership.epoch);
    return { nodeId: node, epoch: self.epoch };
  }, { timeout: 50000, interval: 500 });
}

async function run(cluster, barriers) {
  const tenants = [await deploy(cluster, 'takeover-a'), await deploy(cluster, 'takeover-b')];
  assert.notEqual(tenants[0].namespaceId, tenants[1].namespaceId);
  let roots;
  for (let i = 0; i < 256; i++) {
    roots = tenants.map(root => place(root, 'shared' + i, cluster.nodes));
    if (roots[0].order.join() === roots[1].order.join()) break;
  }
  assert.deepEqual(roots[0].order, roots[1].order);
  const [first, next, partner] = roots[0].order;
  const owner = await active(cluster, first, cluster.nodes);

  async function call(root, node, action, write = false) {
    const result = await request(cluster.urls[node], root.route, {
      ...(write && { method: 'POST', body: root.value }), timeout: 20000,
    });
    barriers.clientResult(barriers.step(node, action, root.namespaceId, 1), result);
    return json(result, 200, action);
  }
  async function snapshot(label) {
    const snap = JSON.parse(await cluster.compose(['exec', '-T', 'takeover-store', 'node',
      '/takeover-store.mjs', 'snapshot']));
    const keys = snap.entries.map(row => row.key);
    barriers.observe(barriers.step('storage', label, 'roots', 1), keys);
    return snap;
  }

  // Both use the same Worker, class, object name, database number and
  // storage key. Only the tenant in the route distinguishes the requests.
  for (const root of roots) {
    const empty = await call(root, first, 'before-write');
    assert.deepEqual(empty, { id: root.object });
    root.confirmed = await call(root, first, 'confirmed', true);
    assert.deepEqual(root.confirmed, { id: root.object, value: root.value });
  }
  for (const root of roots) root.before = await call(root, first, 'before-loss');
  const before = await snapshot('before');
  await stop(barriers, first, 'after-confirmation', 'both-roots', { owner });
  const successor = await active(cluster, next, [next, partner]);
  await active(cluster, partner, [next, partner]);
  for (const root of roots) root.recovered = await call(root, next, 'recovered');
  checkReads(roots);
  const after = await snapshot('after');
  const parser = join(process.env.COWORKERD_CLUSTER_BIN_DIR ?? 'build', 'coworkerd-data-ox-keys');
  const parsed = await oxKeys(parser, after.entries.map(row => row.key), { signal: barriers.signal });
  checkBucket({ roots, owner, successor, before, after, parsed });
  console.log('Takeover', { owner, successor, shards: roots.map(r => r.shard), keys: parsed.length });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { runSuite } = await import('../run.mjs');
  const [kernel, mode] = process.argv.slice(2);
  assert.ok(kernel && mode === 'core', 'expected kernel directory and core');
  const name = 'takeover-core';
  const probe = cluster => withBarriers(name, b => run(cluster, b),
    { signal: cluster.signal, processes: fixtureProcesses(cluster) });
  const options = {
    nodeComposeResources: { cpus: 2 },
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
    composeOverlay: fileURLToPath(new URL('./takeover-store.yml', import.meta.url)),
    configureNode: node => ({ storage: { endpoint: 'http://takeover-store:' + (8334 + Number(node.at(-1))),
      credentialsFile: '/var/lib/coworkerd-secrets/server.json' } }),
  };
  process.exitCode = await runSuite([[name, probe]], kernel, new AbortController().signal, options);
}
