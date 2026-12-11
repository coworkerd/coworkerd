// Local CPU reading for #435. Run the same fixture and kernel on both product
// versions, in a fixed before/after/after/before order; retain every window.
import assert from 'node:assert/strict';
import { appendFile, mkdtemp, readFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const [repo, kernel, binaries, output, productSha, kernelSha, label, workload = 'durable'] = process.argv.slice(2);
assert.match(productSha, /^[a-f0-9]{40}$/);
assert.match(kernelSha, /^[a-f0-9]{40}$/);
assert.ok(label?.length > 0);
assert.ok(['durable', 'service'].includes(workload));
const loops = 2;
const { Cluster, eventually } = await import(pathToFileURL(join(repo, 'tests/cluster/cluster.mjs')));
process.env.COWORKERD_CLUSTER_BIN_DIR = binaries;
const abort = new AbortController();
for (const name of ['SIGINT', 'SIGTERM']) process.once(name, () => abort.abort(new Error(name)));
const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'binding-cpu-')), kernel, abort.signal, {
  singleNode: true, productRoot: repo, nodeComposeResources: { cpus: 4 },
  configureNode: () => ({ ingressPlacement: true, quarantineProcesses: 0,
    processPool: { count: 1 }, durableObjects: { processes: workload === 'durable' ? 1 : 0 } }),
  nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: String(loops) }),
});
const record = row => appendFile(output, JSON.stringify({ label, productSha, kernelSha, loops, workload, ...row }) + '\n');
const hash = async path => createHash('sha256').update(await readFile(path)).digest('hex');
const clientImage = 'node:22-trixie@sha256:f92a4668ece057eff6b83ed531b5f6277892b5c8fa8c1df4ea4ef470bf92b91e';
try {
  await cluster.start();
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('binding-cpu');
  const target = workload === 'durable' ? 'one-object' : 'one-service';
  if (workload === 'durable') await cluster.deploy(tenant, 'one-object', `
    export class Probe {
      fetch() { return new Response('[{"value":1}]'); }
    }
    export default { fetch(request, env) {
      return env.OBJECT.getByName('warm').fetch('https://object.test/');
    } };
  `, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Probe'] }],
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'Probe' }] } } });
  else {
    await cluster.deploy(tenant, 'service-child', `export default {
      fetch() { return new Response('[{"value":1}]'); }
    };`);
    await cluster.deploy(tenant, 'one-service', `export default { fetch(request, env) {
      return env.CHILD.fetch('https://service.test/');
    } };`, { wrangler: { services: [{ binding: 'CHILD', service: 'service-child' }] } });
  }
  await eventually(target + ' request is warm', async () => {
    const response = await fetch(cluster.urls[node] + '/' + tenant.name + '/' + target, { signal: abort.signal });
    assert.equal(response.status, 200); assert.equal(await response.text(), '[{"value":1}]');
  });
  const before = await cluster.state(node);
  const children = (workload === 'durable' ? ['ordinary', 'durable'] : ['ordinary']).map(role => {
    const entries = before.processes.entries.filter(p => p.processClass === role && p.state === 'ready');
    assert.equal(entries.length, 1, role + ' process count');
    return { role, ...entries[0] };
  });
  const pids = { node: before.server.pid, ...Object.fromEntries(children.map(p => [p.role, p.pid])) };
  const container = await cluster.compose(['ps', '-q', node]);
  assert.match(container, /^[a-f0-9]{12,64}$/);
  const client = join(repo, 'tests/cluster/database-throughput-client.mjs');
  await record({ type: 'identity', pids, generations: children.map(p => ({ role: p.role, pid: p.pid, generation: p.generation })),
    productBinarySha256: await hash(join(binaries, 'coworkerd')),
    kernelBinarySha256: await hash(join(kernel, 'coworkerd-threaded')),
    fixtureSha256: await hash(new URL(import.meta.url)), clientSha256: await hash(client), clientImage,
    nodeCpuMax: await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max']) });
  for (const clients of [8, 32]) {
    const args = { operation: 'worker-only', clients, targets: [target], ids: [0],
      warmMs: 8000, measureMs: 10000, pids, clockWindow: true, threadDetails: true };
    const quotaBefore = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.stat']);
    const result = JSON.parse(await cluster.command('docker', ['run', '--rm', '--network', cluster.project + '_frontend',
      '--pid', 'container:' + container, '--mount', 'type=bind,src=' + client + ',dst=/client.mjs,readonly',
      clientImage, 'node', '/client.mjs', 'http://' + node + ':8930/' + tenant.name, JSON.stringify(args)], { timeout: 60000 }));
    const quotaAfter = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.stat']);
    const after = await cluster.state(node);
    // Write raw failed windows before validating. Do not replace a failed cell.
    await record({ type: 'window', clients, ...result, quotaBefore, quotaAfter,
      after: { pid: after.server.pid, processes: after.processes.entries.map(p => ({
        pid: p.pid, generation: p.generation, processClass: p.processClass, state: p.state })) } });
    assert.equal(result.warmup.failures, 0); assert.equal(result.measurement.failures, 0);
    assert.equal(after.server.pid, pids.node);
    for (const child of children) assert.ok(after.processes.entries.some(p =>
      p.pid === child.pid && p.generation === child.generation && p.state === 'ready'));
    const throttled = text => Number(/^nr_throttled (\d+)$/m.exec(text)?.[1]);
    assert.equal(throttled(quotaAfter), throttled(quotaBefore), 'no node cgroup throttling in a valid window');
    // cpu.node.main is CONTROL (TID == node PID); cpu.node is total node CPU.
    assert.equal(result.cpu.processes.node.main.tid, pids.node);
  }
} finally { await cluster.close(); }
