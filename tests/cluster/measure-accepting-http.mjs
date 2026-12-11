// Local ARM64 Docker diagnostic, not the hosted four-vCPU acceptance result.
import assert from 'node:assert/strict';
import { appendFile, mkdtemp, readFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { recordNodePerf } from './main-thread-profile/accepting-perf.mjs';
const [repo, kernel, binaries, output, loopArg, roundArg, workerArg = "8"] = process.argv.slice(2);
const loops = loopArg === 'unset' ? null : Number(loopArg), round = Number(roundArg), workers = Number(workerArg);
const clientsToRun = (process.env.COWORKERD_CPU_CLIENTS ?? '32').split(',').map(Number);
const warmMs = Number(process.env.COWORKERD_CPU_WARM_MS ?? 8000);
const measureMs = Number(process.env.COWORKERD_CPU_MEASURE_MS ?? 10000);
const perfImage = process.env.COWORKERD_CPU_PERF_IMAGE;
const interferenceMode = process.env.COWORKERD_CPU_INTERFERENCE_MODE ?? 'strict';
assert.ok(['strict', 'paired'].includes(interferenceMode));
const buildRecord = process.env.COWORKERD_CPU_BUILD_RECORD
  ? JSON.parse(await readFile(process.env.COWORKERD_CPU_BUILD_RECORD, 'utf8')) : null;
const binarySha256 = createHash('sha256').update(await readFile(join(binaries, 'coworkerd'))).digest('hex');
if (buildRecord) assert.equal(buildRecord.binaries.coworkerd, binarySha256, 'build record matches the measured node');
assert.ok(clientsToRun.length > 0 && clientsToRun.every(value => Number.isInteger(value) && value > 0));
assert.ok(Number.isInteger(warmMs) && warmMs > 0 && Number.isInteger(measureMs) && measureMs > 0);
assert.ok([1, 8].includes(workers));
const targets = Array.from({length: workers}, (_, i) => "plain" + i);
assert.ok([null, 0, 1, 2, 4].includes(loops) && Number.isInteger(round) && round > 0);
const { Cluster, eventually } = await import(pathToFileURL(join(repo, 'tests/cluster/cluster.mjs')));
process.env.COWORKERD_CLUSTER_BIN_DIR = binaries;
const abort = new AbortController();
for (const name of ['SIGINT', 'SIGTERM']) process.once(name, () => abort.abort(new Error(name)));
const directory = await mkdtemp(join(tmpdir(), 'accepting-http-cpu-'));
const cluster = new Cluster(directory, kernel, abort.signal, {
  singleNode: true, productRoot: repo, nodeComposeResources: { cpus: 4 },
  configureNode: () => ({ ingressPlacement: true, quarantineProcesses: 0,
    processPool: { count: workers === 1 ? 1 : 4 }, durableObjects: { processes: 0 } }),
  nodeEnvironment: () => loops === null ? {} : { COWORKERD_FORWARDING_LOOPS_FOR_TEST: String(loops) },
});
// Optional setup-only tunnel for a VM whose published ports are not reachable
// from its host. The measured client always uses the container network below.
const setupTunnels = [];
if (process.env.COWORKERD_CPU_SETUP_SSH) {
  const ssh = JSON.parse(process.env.COWORKERD_CPU_SETUP_SSH);
  const refreshUrl = cluster.refreshUrl.bind(cluster);
  cluster.refreshUrl = async service => {
    await refreshUrl(service);
    const remotePort = new URL(cluster.urls[service]).port;
    const children = new Set();
    const server = createServer(socket => {
      const child = spawn('ssh', ['-T', '-i', ssh.identityFile, '-p', String(ssh.port),
        '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=5', '-o', 'LogLevel=ERROR',
        '-o', 'StrictHostKeyChecking=accept-new',
        '-o', 'UserKnownHostsFile=' + join(directory, 'known_hosts'),
        '-W', '127.0.0.1:' + remotePort, ssh.user + '@127.0.0.1'], { stdio: ['pipe', 'pipe', 'pipe'] });
      children.add(child);
      child.stderr.resume();
      socket.pipe(child.stdin); child.stdout.pipe(socket);
      socket.on('error', () => child.kill());
      socket.on('close', () => child.kill());
      child.stdin.on('error', () => socket.destroy());
      child.on('error', () => socket.destroy());
      child.on('exit', () => { children.delete(child); socket.destroy(); });
    });
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    setupTunnels.push(() => { for (const child of children) child.kill(); server.close(); });
    cluster.urls[service] = 'http://127.0.0.1:' + server.address().port;
  };
}
const record = row => appendFile(output, JSON.stringify({ loops, round, workers, ...row }) + '\n');
// An idle development container may intentionally keep PID 1 alive. Optional
// shared-host validation uses actual cgroup CPU rather than its running flag.
async function outsideCpu() {
  if (process.env.COWORKERD_CPU_GUARD_IDLE !== '1') return null;
  const rows = await cluster.command('docker', ['ps', '--format', '{{.ID}} {{.Names}}']);
  const samples = {};
  for (const row of rows.split('\n').filter(Boolean)) {
    const [id, name] = row.split(/\s+/);
    if (name.startsWith(cluster.project)) continue;
    const stat = await cluster.command('docker', ['exec', id, 'cat', '/sys/fs/cgroup/cpu.stat']);
    const match = stat.match(/^usage_usec\s+(\d+)$/m);
    assert.ok(match, 'external container needs cgroup v2 CPU accounting');
    samples[id] = Number(match[1]);
  }
  return samples;
}
const clientImage = 'node:22-trixie@sha256:f92a4668ece057eff6b83ed531b5f6277892b5c8fa8c1df4ea4ef470bf92b91e';
try {
  await cluster.start();
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('accepting-cpu');
  for (const target of targets) {
    await cluster.deploy(tenant, target, `export default { fetch() { return new Response('[{"value":1}]'); } };`);
    await eventually(target + ' is warm', async () => {
      const response = await fetch(cluster.urls[node] + '/' + tenant.name + '/' + target, { signal: abort.signal });
      assert.equal(response.status, 200); assert.equal(await response.text(), '[{"value":1}]');
    });
  }
  const before = await cluster.state(node);
  const children = before.processes.entries.filter(p => p.processClass === 'ordinary' && p.state === 'ready');
  assert.equal(children.length, workers === 1 ? 1 : 4);
  const pids = { node: before.server.pid, ...Object.fromEntries(children.map((p, i) => ['worker' + i, p.pid])) };
  const container = await cluster.compose(['ps', '-q', node]);
  assert.match(container, /^[0-9a-f]{12,64}$/);
  const source = join(repo, 'tests/cluster/database-throughput-client.mjs');
  await record({ type: 'identity', pids, generations: children.map(p => ({pid: p.pid, generation: p.generation})),
    fixtureCommit: await cluster.command('git', ['-C', repo, 'rev-parse', 'HEAD']),
    fixtureStatus: await cluster.command('git', ['-C', repo, 'status', '--porcelain']),
    binarySha256, buildRecord,
    kernelSha256: createHash('sha256').update(await readFile(join(kernel, 'coworkerd-threaded'))).digest('hex'),
    clientSha256: createHash('sha256').update(await readFile(source)).digest('hex'),
    warmMs, measureMs, perfImage: perfImage ?? null, interferenceMode,
    setupTransport: process.env.COWORKERD_CPU_SETUP_SSH ? 'ssh-to-local-vm' : 'published-ports',
    platform: await cluster.compose(['exec', '-T', node, 'uname', '-smr']),
    nodeCpuMax: await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max']),
    threads: await cluster.compose(['exec', '-T', node, '/bin/sh', '-c',
      'for t in /proc/"$1"/task/*; do printf "%s " "${t##*/}"; cat "$t/comm"; done', 'sh', String(pids.node)]) });
  for (const clients of clientsToRun) {
    const deadline = Number(process.env.COWORKERD_CPU_DEADLINE_MS ?? Infinity);
    assert.ok(Date.now() + warmMs + measureMs + 15000 < deadline,
      'insufficient time left in the authorized measurement window');
    const args = { operation: 'worker-only', clients, targets, ids: targets.map(() => 0),
      warmMs, measureMs, pids, clockWindow: true, threadDetails: true };
    const quotaBefore = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.stat']);
    const drive = async () => {
      const outsideBefore = await outsideCpu();
      const observedAt = performance.now();
      const result = JSON.parse(await cluster.command('docker', ['run', '--rm', '--name', cluster.project + '-cpu-client',
      '--network', cluster.project + '_frontend',
      '--pid', 'container:' + container, '--mount', 'type=bind,src=' + source + ',dst=/client.mjs,readonly',
      clientImage, 'node', '/client.mjs', 'http://' + node + ':8930/' + tenant.name, JSON.stringify(args)],
      { timeout: warmMs + measureMs + 30000 }));
      const outsideAfter = await outsideCpu();
      if (outsideBefore !== null) {
        const elapsedMs = performance.now() - observedAt;
        const sameContainers = Object.keys(outsideBefore).sort().join(',') === Object.keys(outsideAfter).sort().join(',');
        const cpuMs = sameContainers ? Object.keys(outsideBefore)
          .reduce((sum, id) => sum + outsideAfter[id] - outsideBefore[id], 0) / 1000 : null;
        const accepted = sameContainers && cpuMs >= 0 && cpuMs / elapsedMs <= 0.005;
        const pairedOnly = interferenceMode === 'paired' && sameContainers && cpuMs >= 0 && !accepted;
        result.externalActivity = { containers: Object.keys(outsideBefore).length, sameContainers,
          cpuMs, elapsedMs, averageCores: cpuMs === null ? null : cpuMs / elapsedMs,
          accepted, pairedOnly };
        if (!accepted && !pairedOnly) {
          await record({ type: 'contaminated-window', ...result });
          throw new Error('external container activity invalidated the CPU window');
        }
      }
      return result;
    };
    const result = perfImage ? await recordNodePerf({ cluster, container, pid: pids.node, image: perfImage,
      directory: output + '.clients-' + clients + '.perf', seconds: Math.ceil((warmMs + measureMs) / 1000) + 10, drive }) : await drive();
    const quotaAfter = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.stat']);
    await record({ type: 'window', ...result, quotaBefore, quotaAfter });
    assert.equal(result.warmup.failures, 0); assert.equal(result.measurement.failures, 0);
    const after = await cluster.state(node);
    assert.equal(after.server.pid, pids.node);
    for (const child of children) assert.ok(after.processes.entries.some(p =>
      p.pid === child.pid && p.generation === child.generation && p.state === 'ready')); 
  }
} catch (error) {
  await cluster.diagnostics('cpu-profile', error);
  throw error;
} finally {
  for (const close of setupTunnels) close();
  await cluster.close();
}
