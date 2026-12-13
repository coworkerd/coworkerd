// Run from the fixture checkout. See release-reading.md for the build and image layout.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { appendFile, mkdtemp, readFile } from 'node:fs/promises';
import { arch, cpus, release, tmpdir, totalmem } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Cluster, eventually, json, request } from '../../tests/cluster/cluster.mjs';
import { profileOperations } from '../../tests/cluster/main-thread-profile/profile.mjs';

const [path, label, roundArg, output, mode] = process.argv.slice(2);
const round = Number(roundArg), smoke = mode === '--smoke';
assert.ok(['baseline', 'candidate'].includes(label) && [1, 2].includes(round) && (!mode || smoke));
const product = resolve(path);
const source = (await readFile(join(product, 'source'), 'utf8')).trim();
assert.match(source, /^[a-f0-9]{40}$/);
const pin = JSON.parse(await readFile(join(product, 'src/kernel/artifacts.json')));
const fixture = fileURLToPath(new URL('../../tests/cluster/', import.meta.url));
const client = join(fixture, 'database-throughput-client.mjs');
const clientImage = 'node:22-trixie@sha256:f92a4668ece057eff6b83ed531b5f6277892b5c8fa8c1df4ea4ef470bf92b91e';
const settings = { clients: 32, warmMs: smoke ? 250 : 8000, measureMs: smoke ? 750 : 10000 };
const hash = bytes => createHash('sha256').update(bytes).digest('hex');
const record = row => appendFile(output, JSON.stringify({ at: new Date().toISOString(), label, round, source, smoke, ...row }) + '\n');
const abort = new AbortController();
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => abort.abort(new Error(signal)));
const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'release-')), null, abort.signal, {
  productRoot: join(product, 'src'), useComposeNodeConfig: true, nodeComposeResources: { cpus: 4 },
});
cluster.releaseImage = 'coworkerd:reading-' + source.slice(0, 12);
const exec = (node, ...args) => cluster.compose(['exec', '-T', node, ...args]);

// Use the default rendezvous ranking. Choose names on the database's preferred node
// and check actual placement, so a peer hop cannot silently change the comparison.
function home(key) {
  const rank = node => hash(key + '\0' + node).slice(0, 16);
  return [...cluster.nodes].sort((a, b) => rank(b).localeCompare(rank(a)))[0];
}

async function deploy() {
  const tenant = await cluster.tenant('reading');
  const { database, revision } = await cluster.api(tenant.path + '/databases/sample',
    { method: 'POST', token: tenant.token });
  const node = home(database.namespaceId + '/0');
  const names = Array.from({ length: 128 }, (_, i) => String(i).padStart(3, '0'));
  const local = prefix => names.map(id => prefix + id).find(id => home(tenant.name + '/' + id) === node);
  const plain = local('plain'), bound = local('bound');
  assert.ok(plain && bound);
  await cluster.deploy(tenant, plain, 'export default { fetch() { return new Response(\'[{"value":1}]\'); } };');
  // Use the platform D1 binding. Drop the unused stand-in SQL object class.
  const worker = 'import { DurableObject } from "cloudflare:workers";\nconst useD1Binding = true;\n' +
    (await readFile(join(fixture, 'database-home-worker.js'), 'utf8'))
      .replace(/export class BenchmarkDatabase[^]*?(?=export class BenchmarkNoop)/, '')
      .replace("idFromName('control')", "idFromName(url.searchParams.get('name'))");
  await cluster.deploy(tenant, bound, worker, { wrangler: {
    d1_databases: [{ binding: 'DB', database_name: 'sample' }],
    durable_objects: { bindings: [{ name: 'NOOP', class_name: 'BenchmarkNoop' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['BenchmarkNoop'] }],
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/' + bound + '/namespaces/BenchmarkNoop',
    { token: tenant.token });
  const shard = name => Number(createHash('sha256').update(Buffer.from(namespaceId, 'hex'))
    .update('name').update(name).digest().readBigUInt64BE() % BigInt(shards));
  const name = names.find(key => home(namespaceId + '/' + shard(key)) === node);
  assert.ok(name);
  await eventually('all three nodes have the catalog and Worker routes', async () => {
    for (const peer of cluster.nodes) {
      const state = await cluster.state(peer);
      assert.ok(Number(state.storage.appliedTenantsRevision) >= revision);
      assert.equal(state.deployment.validWorkerCount, 2);
      assert.deepEqual(state.membership.members.filter(m => m.state === 'active' && m.durableProcesses > 0)
        .map(m => m.nodeId).sort(), cluster.nodes);
    }
  });
  for (const id of [plain, bound]) {
    const placement = await request(cluster.urls[node], '/__coworkerd/placement?workers=' + tenant.name + '/' + id,
      { token: cluster.management });
    assert.equal(json(placement, 200, 'placement')[0].home, node);
  }
  const probe = async (operation, expected) => {
    const result = await request(cluster.urls[node], '/' + tenant.name + '/' + bound + '/' + operation);
    assert.deepEqual(json(result, 200, operation), expected);
  };
  await eventually('ready for D1', () => probe('create', 0));
  await probe('insert?id=1', 1);
  await probe('read', [{ value: 1 }]);
  await probe('object-noop?name=' + name, [{ value: 1 }]);
  function checkShards(state) {
    const held = state.durableShards.held.namespaces;
    assert.ok(held[database.namespaceId]?.shards.some(s => s.shard === 0));
    assert.ok(held[namespaceId]?.shards.some(s => s.shard === shard(name)));
  }
  return { node, plain, bound, tenant: tenant.name, name, checkShards, workerSha256: hash(worker) };
}

function pids(state) {
  const ids = { node: state.server.pid };
  for (const role of ['ordinary', 'durable']) {
    const entries = state.processes.entries.filter(p => p.processClass === role && p.state === 'ready');
    assert.equal(entries.length, 1);
    ids[role] = entries[0].pid;
  }
  return ids;
}

try {
  await cluster.start();
  const quotas = {}, ingressThreads = {};
  for (const peer of cluster.nodes) {
    quotas[peer] = await exec(peer, 'cat', '/sys/fs/cgroup/cpu.max');
    const [quota, period] = quotas[peer].split(/\s+/).map(Number);
    assert.equal(quota / period, 4);
    const pid = (await cluster.state(peer)).server.pid;
    const names = await exec(peer, '/bin/sh', '-c', 'cat /proc/"$1"/task/*/comm', 'sh', String(pid));
    ingressThreads[peer] = names.split('\n').filter(name => /^cow-ingress-\d+$/.test(name)).length;
    assert.equal(ingressThreads[peer], label === 'baseline' ? 0 : 4);
  }
  const { node, plain, bound, tenant, name, checkShards, workerSha256 } = await deploy();
  const container = await cluster.compose(['ps', '-q', node]);
  assert.match(container, /^[0-9a-f]{12,64}$/);
  const binaries = {};
  for (const file of ['coworkerd', 'coworkerd-apiserver', 'coworkerd-launcher', 'coworkerd-threaded']) {
    binaries[file] = hash(await readFile(join(product, 'bin', file)));
    assert.equal((await exec(node, 'sha256sum', '/opt/coworkerd/bin/' + file)).split(' ')[0], binaries[file]);
  }
  await record({ type: 'identity', ...settings, node, quotas, ingressThreads, binaries, kernel: pin.workerdCommit,
    archiveSha256: pin.archives[arch() === 'arm64' ? 'linux-arm64' : 'linux-x86_64'],
    platform: { arch: arch(), release: release(), cpus: cpus().length, memoryBytes: totalmem(),
      engine: await cluster.command('docker', ['info', '--format', '{{.ServerVersion}}']),
      compose: await cluster.command('docker', ['compose', 'version', '--short']) },
    workerSha256, clientImage, clientSha256: hash(await readFile(client)), driverSha256: hash(await readFile(new URL(import.meta.url))) });
  const loads = profileOperations.filter(op => op !== 'insert');
  // A separate plain HTTP window limits the client to one CPU. The other two
  // nodes keep running but receive no load. Record their background CPU use.
  const idlePeers = cluster.nodes.filter(peer => peer !== node);
  async function peerUsage() {
    return Object.fromEntries(await Promise.all(idlePeers.map(async peer => {
      const stats = await exec(peer, 'cat', '/sys/fs/cgroup/cpu.stat');
      return [peer, Number(stats.match(/^usage_usec (\d+)$/m)[1])];
    })));
  }
  if (round === 1) loads.push('worker-only-capped');
  for (const cell of round === 1 ? loads : loads.reverse()) {
    const limited = cell === 'worker-only-capped';
    const load = limited ? 'worker-only' : cell;
    const before = await cluster.state(node);
    checkShards(before);
    const args = { ...settings, operation: load === 'object-noop' ? load + '?name=' + name : load,
      targets: [load === 'worker-only' ? plain : bound], ids: [0], pids: pids(before), clockWindow: true };
    const quotaBefore = await exec(node, 'cat', '/sys/fs/cgroup/cpu.stat');
    const usageBefore = limited ? await peerUsage() : null;
    const start = performance.now();
    const result = JSON.parse(await cluster.command('docker', ['run', '--rm',
      ...(limited ? ['--cpus', '1'] : []), '--network', cluster.project + '_frontend',
      '--pid', 'container:' + container, '--mount', 'type=bind,src=' + client + ',dst=/client.mjs,readonly',
      clientImage, 'node', '/client.mjs', 'http://' + node + ':8930/' + tenant, JSON.stringify(args)]));
    const elapsed = performance.now() - start;
    const background = limited ? { clientCpus: 1, usageBefore, usageAfter: await peerUsage(), elapsed } : {};
    const quotaAfter = await exec(node, 'cat', '/sys/fs/cgroup/cpu.stat');
    const after = await cluster.state(node);
    const attempts = Object.fromEntries(cluster.nodes.map(peer => {
      const key = 'ingressAttempt|' + peer + '|';
      const count = state => state.placement.observability.total[key] ?? 0;
      return [peer, count(after) - count(before)];
    }));
    for (const phase of [result.warmup, result.measurement]) delete phase.errorExamples;
    await record({ type: 'window', load: cell, node, attempts, ...result, quotaBefore, quotaAfter, ...background });
    assert.equal(result.warmup.failures + result.measurement.failures, 0);
    assert.ok(result.n > 0);
    assert.deepEqual(pids(after), args.pids);
    checkShards(after);
    assert.equal(attempts[node], result.n + result.warmup.completed[0]);
    for (const peer of cluster.nodes) if (peer !== node) assert.equal(attempts[peer], 0);
    console.log(label, round, cell, result.n, result.perSecond, result.p99Ms);
  }
} finally {
  await cluster.close();
}
