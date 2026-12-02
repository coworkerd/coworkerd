import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { open } from 'node:fs/promises';
import { appendFile, mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
const { Cluster, eventually, json, request } = await import(process.env.COWORKERD_CLUSTER_HELPER);

const [state, route = 'local'] = process.argv.slice(2);
assert.ok(['local', 'forwarded'].includes(route));
const inputs = JSON.parse(await readFile(join(state, 'inputs.json'), 'utf8'));
const source = join(state, 'client.mjs');
const record = row => appendFile(join(state, 'windows.jsonl'), JSON.stringify(row) + '\n');
const owner = 'node-1';
const other = 'node-2';
const tenantName = 'plain-http-bench';
const worker = 'probe-1';
const responseText = '[{"value":1}]';
const fixture = 'export default { fetch() { return new Response(\''+responseText+'\', { headers: { "content-type": "application/json" } }); } };';
const expected = { status: 200, text: responseText };
const config = {
  ingressPlacement: true, processPool: { count: 1 }, quarantineProcesses: 0, durableObjects: { processes: 0 },
  sandbox: { mode: 'off' }, initialPlacementHops: 1, placement: { homeProbability: 1 },
};
const mem = 4 * 1024 ** 3;
const trialOrder = ['candidate'];
const environment = { cpuset: '0-5', cpus: 6, mem_limit: mem, memswap_limit: mem };
const widths = [32];
await record({ type: 'protocol', trialOrder, clientImage: inputs.clientImage, clients: widths,
  route, ingress: route === 'local' ? owner : other, execution: owner, warmMs: 2000, measureMs: 20000, config, environment, inputs });

async function observe(cluster, node) {
  const state = await cluster.state(node);
  const ordinary = state.processes.entries.filter(entry => entry.processClass === 'ordinary');
  assert.equal(ordinary.length, 1);
  const { processId, generation, pid, dispatchedCount, state: phase, binarySha256 } = ordinary[0];
  assert.equal(phase, 'ready');
  assert.ok(state.server.pid > 0 && pid > 0);
  return { identity: { nodePid: state.server.pid, binarySha256, processId, generation, pid }, dispatchedCount };
}

async function endpoints(cluster) {
  return Object.fromEntries(await Promise.all(cluster.nodes.map(async node => [node, await observe(cluster, node)])));
}

async function waitForHomes(cluster) {
  const path = '/__coworkerd/placement?workers=' + tenantName + '/' + worker;
  return eventually('all ingress nodes rank the same complete Worker home', async () => {
    return Object.fromEntries(await Promise.all(cluster.nodes.map(async node => {
      const rows = json(await request(cluster.urls[node], path, { token: cluster.management }), 200, 'Worker home');
      assert.equal(rows.length, 1);
      assert.equal(rows[0].home, owner);
      assert.deepEqual([...rows[0].candidates].sort(), [...cluster.nodes].sort());
      return [node, rows[0]];
    })));
  }, { timeout: 30000, interval: 200 });
}

function dispatchDeltas(before, after) {
  return Object.fromEntries(Object.keys(before).map(node =>
    [node, after[node].dispatchedCount - before[node].dispatchedCount]));
}

function sameIdentities(before, after) {
  return Object.keys(before).every(node => {
    return Object.keys(before[node].identity).every(field =>
      before[node].identity[field] === after[node].identity[field]);
  });
}

async function proveRoute(cluster, side, round, site, path, before) {
  const response = await request(cluster.urls[site], path);
  const snapshots = [];
  // Submit the probe once. Wait only for its observed dispatch, and retain
  // contradictory endpoint counts even if a later observation would differ.
  const started = performance.now();
  try {
    assert.deepEqual(response, expected);
    await eventually('single probe dispatch appears on the execution owner', async () => {
      const after = await endpoints(cluster);
      const deltas = dispatchDeltas(before, after);
      const snapshot = { after, deltas, ageMs: performance.now() - started };
      snapshots.push(snapshot);
      if (!sameIdentities(before, after) ||
          Object.entries(deltas).some(([node, delta]) => node !== owner && delta !== 0) ||
          deltas[owner] < 0 || deltas[owner] > 1) return snapshot;
      assert.equal(deltas[owner], 1);
      return snapshot;
    }, { timeout: 2500, interval: 50 });
    const { after, deltas } = snapshots.at(-1);
    assert.ok(sameIdentities(before, after), 'the probe keeps every endpoint PID and generation');
    assert.deepEqual(deltas, Object.fromEntries(cluster.nodes.map(node => [node, node === owner ? 1 : 0])),
      'exactly one attempt on the intended owner and none on the other endpoints');
    return after;
  } finally {
    await record({ type: 'route-probe', side, round, site, response, before, snapshots });
  }
}

async function status(side, round, scope, exit, fields = {}) {
  const directory = join(state, 'status', String(round), route);
  await mkdir(directory, { recursive: true });
  const label = scope === 'route' ? 'route' : 'window-' + fields.clients;
  await record({ type: scope + '-status', side, round, route, exit, ...fields });
  await writeFile(join(directory, label + '.exit'), String(exit) + '\n', { flag: 'wx' });
}

async function measureWindow(cluster, container, side, round, tenant, clients) {
  let before, after, measured;
  const countSnapshots = [];
  let error;
  const windowHostMs = [Date.now()];
  try {
    before = await endpoints(cluster);
    const args = JSON.stringify({ operation: 'worker-only', clients, targets: [worker], ids: [0],
      warmMs: 2000, measureMs: 20000, clockWindow: true,
      pids: { node: before[owner].identity.nodePid, worker: before[owner].identity.pid } });
    const profileDir = join(state, 'cpu-' + round);
    await mkdir(profileDir, { recursive: false });
    await writeFile(join(profileDir, 'sched-sample.py'), await readFile(new URL('./sched-sample.py', import.meta.url)));
    await writeFile(join(profileDir, 'identities.json'), JSON.stringify(before, null, 2));
    const profileArgs = ['run', '--rm', '--name', 'cow-b-283-perf-' + round,
      '--cap-add=PERFMON', '--cap-add=SYS_PTRACE', '--security-opt=seccomp=unconfined',
      '--pid=container:' + container, '--cpus=1', '--cpuset-cpus=6-9', '--memory=1g',
      '--mount', 'type=bind,src=' + profileDir + ',dst=/profiles',
      '--mount', 'type=bind,src=' + process.env.COWORKERD_283_SYMBOLS + ',dst=/symbols,readonly',
      'cow-b/283-profiler', 'timeout', '-k', '2', '40', 'sh', '-ec',
      'python3 /profiles/sched-sample.py "$1,$2" /profiles/scheduling.jsonl 25 & perf stat -e context-switches,cpu-migrations,page-faults,task-clock -p "$1,$2" -o /profiles/stat.txt -- sleep 25 & perf record -e cpu-clock -F 99 --call-graph fp -p "$1,$2" -o /profiles/cpu.data -- sleep 25; perf buildid-list -i /profiles/cpu.data > /profiles/buildids.txt; perf report --stdio --symfs /symbols -i /profiles/cpu.data --sort comm,pid,dso,symbol > /profiles/report.txt; perf script --symfs /symbols -i /profiles/cpu.data > /profiles/stacks.txt',
      'profile', String(before[owner].identity.nodePid), String(before[owner].identity.pid)];
    await record({ type: 'profile-start', profileArgs, atHostMs: Date.now() });
    const profiling = cluster.command('docker', profileArgs, { timeout: 45000 })
      .then(output => ({ exit: 0, output }), error => ({ exit: 1, error: String(error) }));
    measured = JSON.parse(await cluster.command('docker', [ 'run', '--rm', '--pull=never',
      '--platform=linux/arm64', '--cpus=6', '--cpuset-cpus=0-5', '--memory=5g',
      '--network', cluster.project + '_frontend', '--pid', 'container:' + container,
      '--mount', 'type=bind,src=' + source + ',dst=/client.mjs,readonly', inputs.clientImage,
      'node', '/client.mjs', 'http://' + (route === 'local' ? owner : other) + ':8930/' + tenant.name, args ], { timeout: 55000 }));
    await record({ type: 'profile-end', atHostMs: Date.now(), result: await profiling });
    const expectedCount = measured.n + measured.warmup.completed.reduce((a, b) => a + b, 0);
    await eventually('all completed requests appear exactly once on the execution owner', async () => {
      after = await endpoints(cluster);
      const deltas = dispatchDeltas(before, after);
      countSnapshots.push({ after, deltas });
      if (!sameIdentities(before, after) || Object.entries(deltas).some(([node, n]) =>
          node !== owner && n !== 0 || node === owner && n > expectedCount)) return;
      assert.equal(deltas[owner], expectedCount);
    }, { timeout: 2500, interval: 25 });
    const deltas = dispatchDeltas(before, after);
    assert.ok(sameIdentities(before, after), 'all endpoint PIDs and generations stay the same');
    for (const node of cluster.nodes.filter(node => node !== owner)) {
      assert.equal(deltas[node], 0, 'the Worker must not execute on ' + node);
    }
    assert.equal(measured.clientCpuMax, '600000 100000');
    assert.equal(measured.warmup.failures, 0, 'all warm-up replies must validate');
    assert.equal(measured.measurement.failures, 0, 'all timed replies must validate');
    assert.equal(measured.measurement.newConnections, 0, 'no timed reconnects');
    assert.ok(measured.n > 0 && deltas[owner] === expectedCount);
  } catch (failure) {
    error = failure;
  }
  windowHostMs.push(Date.now());
  const deltas = before && after ? dispatchDeltas(before, after) : undefined;
  const exit = error === undefined ? 0 : 1;
  await status(side, round, 'window', exit, { clients, endpointCounts: { before, after, deltas },
    measured, countSnapshots, windowHostMs, ...(error && { error: error.stack }) });
  if (error) console.error(side, round, route, clients, error);
  else console.log(side, round, route, clients, measured.n, measured.p50Ms, measured.p99Ms);
  return exit;
}

async function trial(side, round) {
  const input = inputs[side];
  const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-plain-http-forwarded-')), input.kernel,
    AbortSignal.timeout(240000), { binariesDirectory: input.bin, productRoot: input.checkout,
      configureNode: () => config, nodeComposeResources: environment });
  try {
    let tenant, container;
    try {
      await cluster.start();
      const limits = {};
      for (const node of [owner, other]) {
        limits[node] = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max',
          '/sys/fs/cgroup/cpuset.cpus.effective', '/sys/fs/cgroup/memory.max']);
        assert.deepEqual(limits[node].split('\n'), ['600000 100000', '0-5', String(mem)]);
      }
      tenant = await cluster.tenant(tenantName);
      assert.equal(tenant.name, tenantName);
      await cluster.deploy(tenant, worker, fixture);
      const path = '/' + tenant.name + '/' + worker + '/worker-only';
      const homes = await waitForHomes(cluster);
      await record({ type: 'membership', side, round, homes });
      const cold = await endpoints(cluster);
      const warm = await proveRoute(cluster, side, round, owner, path, cold);
      assert.ok(sameIdentities(cold, warm), 'warming the Worker keeps all endpoints');
      for (const endpoint of Object.values(warm)) {
        assert.equal(endpoint.identity.binarySha256, input.binarySha256['coworkerd-threaded']);
      }
      const local = await proveRoute(cluster, side, round, owner, path, warm);
      const ready = await proveRoute(cluster, side, round, other, path, local);
      container = await cluster.compose(['ps', '-q', owner]);
      assert.match(container, /^[a-f0-9]{12,64}$/);
      await status(side, round, 'route', 0, { limits, endpoints: ready });
    } catch (error) {
      await status(side, round, 'route', 1, { error: error.stack });
      for (const clients of widths) {
        await status(side, round, 'window', 2, { clients, reason: 'route validation failed' });
      }
      console.error(side, round, route, error);
      await cluster.diagnostics('plain-http-forwarded-' + side + '-' + round, error);
      return 1;
    }
    let failures = 0;
    for (const clients of widths) failures += await measureWindow(cluster, container, side, round, tenant, clients);
    const log = await open(join(state, 'node-default.log'), 'w');
    try {
      await new Promise((resolve, reject) => {
        const proc = spawn('docker', cluster.composeArgs(['logs', '--no-color', owner]), { cwd: cluster.directory, env: cluster.env, stdio: ['ignore', log.fd, log.fd] });
        proc.on('error', reject); proc.on('close', code => code === 0 ? resolve() : reject(new Error('log capture exit ' + code)));
      });
    } finally { await log.close(); }
    await cluster.compose(['cp', owner + ':/var/lib/coworkerd/logs', join(state, 'child-logs')]);
    return failures;
  } finally {
    await cluster.close();
  }
}

let failures = 0;
for (const [index, side] of trialOrder.entries()) {
  try { failures += await trial(side, index + 1); }
  catch (error) {
    ++failures;
    await record({ type: 'trial-error', side, round: index + 1, route, error: error.stack });
    console.error(error);
  }
}
process.exitCode = failures ? 1 : 0;
