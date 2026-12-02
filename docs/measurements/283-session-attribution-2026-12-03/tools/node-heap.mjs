import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { appendFile, mkdtemp, readdir, readFile, writeFile } from 'node:fs/promises';
import { get } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
const { Cluster, eventually, request } = await import(process.env.COWORKERD_CLUSTER_HELPER);

const [kernel, mode, output, populationArg = '128', side, inputFile] = process.argv.slice(2);
const inputs = JSON.parse(await readFile(inputFile, 'utf8'));
const endpoint = inputs[side];
assert.ok(endpoint);
const population = Number(populationArg);
const warm = 32;
// The accepted before version maintains 32 speculative native sockets per generation.
// Main retires the ordinary owner and its shared session after idle settlement.
const settledNative = side === 'baseline' ? 32 : 0;
assert.ok(kernel && ['sse', 'slow'].includes(mode) && output && Number.isSafeInteger(population) &&
  population > warm && population <= 512,
  'Usage: node tests/cluster/waiting-http-profile.mjs <kernel> <sse|slow> <new-jsonl> [33–512 waits]');
const tenantName = 'http-wait-profile';
const origin = 'http-profile-origin:8080';
const profile = process.env.COWORKERD_283_HEAP_PROFILE;
assert.ok(profile, 'diagnostic heap directory required');
const heapSnapshots = [];
const controller = new AbortController();
for (const name of ['SIGINT', 'SIGTERM']) {
  process.once(name, () => controller.abort(new Error('Interrupted by ' + name)));
}
const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(180_000)]);
if (profile) {
  assert.ok(!(await readdir(profile)).some(name => name.endsWith('.heap')), 'Use a fresh heap profile directory');
}
await writeFile(output, '', { flag: 'wx' });
const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-http-wait-')), resolve(kernel), signal, {
  singleNode: true, binariesDirectory: endpoint.bin, productRoot: endpoint.checkout,
  nodeComposeResources: { cpuset: '0-5', cpus: 6, mem_limit: 4 * 1024 ** 3, memswap_limit: 4 * 1024 ** 3 },
  configureNode: () => ({
    ingressPlacement: true,
    processPool: { count: 1 },
    quarantineProcesses: 0,
    durableObjects: { processes: 0 },
    egress: {
      timeoutMs: 90_000, defaultPolicy: 'deny', clusterAddresses: ['apiserver:8940'],
      tenants: [{ tenant: tenantName, allowInternal: [origin] }],
    },
  }),
  ...(profile && {
    nodeEnvironment: () => ({ LD_PRELOAD: '/profiles/libtcmalloc.so.4:/profiles/lib283heap.so', LD_LIBRARY_PATH: '/profiles', HEAP_PROFILE_ALLOCATION_INTERVAL: '0', HEAP_PROFILE_INUSE_INTERVAL: '0' }),
    nodeVolumes: () => [{ type: 'bind', source: resolve(profile), target: '/profiles' }],
  }),
});
const [node] = cluster.nodes;
const sidecar = cluster.project + '-http-profile-origin';
let sidecarStarted = false;
let ending = false;
let firstEvents = 0;
let replies = 0;
const errors = [];
const clients = [];
const record = (stage, fields) => appendFile(output, JSON.stringify({ stage, side, at: new Date().toISOString(), ...fields }) + '\n');

async function originCommand(path) {
  return cluster.command('docker', ['exec', sidecar, 'node', '-e', `
    fetch('http://127.0.0.1:8080' + process.argv[1])
      .then(async response => console.log(await response.text()));
  `, path]);
}

async function openTo(base, size) {
  while (clients.length < size) {
    const count = Math.min(16, size - clients.length);
    for (let i = 0; i < count; i++) {
      const id = String(clients.length);
      const req = get(base + '/' + id, { agent: false, signal }, res => {
        if (res.statusCode !== 200) errors.push(`HTTP ${res.statusCode} for ${id}`);
        let body = '';
        let sawFirst = false;
        res.on('data', chunk => {
          body += chunk.toString();
          if (mode === 'sse' && !sawFirst && body.includes('\n\n')) {
            sawFirst = true;
            if (body === 'data: ready\n\n') firstEvents++;
            else errors.push('unexpected SSE first event ' + id);
          }
        });
        res.on('end', () => {
          if (mode === 'slow' && body === id) replies++;
          else if (!ending) errors.push('unexpected EOF or body ' + id);
        });
        res.on('error', error => { if (!ending) errors.push(error.message); });
      });
      req.on('error', error => { if (!ending) errors.push(error.message); });
      clients.push(req);
    }
    await delay(25, undefined, { signal });
  }
}

async function sample(stage, count) {
  const state = await eventually('all waiting HTTP calls are live locally', async () => {
    assert.deepEqual(errors, []);
    if (mode === 'sse' && count !== 0) assert.equal(firstEvents, count);
    if (mode === 'slow') assert.equal(Number(await originCommand('/count')), count);
    const observed = await cluster.state(node);
    assert.equal(observed.placement.inFlight.roots, count);
    assert.equal(observed.placement.proxyingIngress, 0);
    return observed;
  }, { timeout: 12_000 });
  const ordinary = state.processes.entries.filter(entry => entry.processClass === 'ordinary' && entry.state === 'ready');
  assert.equal(ordinary.length, 1);
  const [worker] = ordinary;
  assert.equal(worker.binarySha256, endpoint.binarySha256['coworkerd-threaded']);
  if (state.server.binarySha256) assert.equal(state.server.binarySha256, endpoint.binarySha256.coworkerd);
  const raw = [];
  for (let i = 0; i < 5; i++) {
    const reading = await cluster.compose(['exec', '-T', node, 'sh', '-ec', `
      for pid do
        printf '%s ' "$pid"
        awk '/^(Rss|Pss|Pss_Anon|Private_Dirty):/ {printf "%s%s ", $1, $2}' "/proc/$pid/smaps_rollup"
        awk '/^Threads:/ {printf "Threads:%s ", $2}' "/proc/$pid/status"
        printf 'Fds:%s\\n' "$(ls -U "/proc/$pid/fd" | wc -l)"
      done
    `, 'sample', String(state.server.pid), String(worker.pid)]);
    const rows = reading.split('\n').map(line => line.trim().split(/\s+/));
    assert.deepEqual(rows.map(([pid]) => Number(pid)), [state.server.pid, worker.pid]);
    raw.push(Object.fromEntries(rows.map(([, ...parts], i) => [
      i === 0 ? 'daemon' : 'ordinary',
      Object.fromEntries(parts.map(part => {
        const [name, value] = part.split(':');
        return [name, Number(value)];
      })),
    ])));
    await delay(150, undefined, { signal });
  }
  if (profile) {
    const snapshot = { stage, count, files: {} };
    for (const [role, pid, program] of [['daemon', state.server.pid, 'coworkerd']]) {
      await cluster.compose(['exec', '-T', node, 'sh', '-ec', 'kill -USR2 "$1"', 'dump-heap', String(pid)]);
      const suffix = String(heapSnapshots.length + 1).padStart(4, '0');
      const file = `${program}-${pid}.${suffix}.heap`;
      const contents = await eventually('heap snapshot fully written', async () => {
        const data = await readFile(join(profile, file));
        assert.ok(data.includes('MAPPED_LIBRARIES:'));
        return data;
      }, { timeout: 10000, interval: 100 });
      const header = /^heap profile:\s+\d+:\s*(\d+)\s/.exec(contents.toString('utf8', 0, 120));
      assert.ok(header);
      snapshot.files[role] = { file, pid, liveBytes: Number(header[1]), sha256: createHash('sha256').update(contents).digest('hex') };
    }
    heapSnapshots.push(snapshot);
    await record('heap-snapshot', snapshot);
  }

  if (mode === 'sse' && count !== 0) assert.equal(firstEvents, count);
  if (mode === 'slow') assert.equal(Number(await originCommand('/count')), count);
  assert.deepEqual(errors, []);
  const processKeys = {
    daemon: { pid: state.server.pid, sha256: state.server.binarySha256 },
    ordinary: { pid: worker.pid, generation: worker.generation, sha256: worker.binarySha256 },
  };
  await record(stage, { total: count, processes: processKeys, placement: state.placement.inFlight,
    httpForwarder: state.httpForwarder, invocationDescriptors: state.processes.invocationDescriptors,
    nativeExecutionMemory: state.processes.nativeExecutionMemory, lifecycle: worker.lifecycle, samples: raw });
  return { processes: processKeys, samples: raw };
}

let low, high;
try {
  await record('setup', { mode, warm, population, project: cluster.project, kernel, heap: Boolean(profile), endpoint, cpuSet: '0-5', cpuQuota: 6, memoryBytes: 4 * 1024 ** 3 });
  await cluster.start();
  if (mode === 'slow') {
    await cluster.command('docker', ['run', '--detach', '--rm', '--name', sidecar,
      '--network', cluster.project + '_backend', '--network-alias', 'http-profile-origin',
      '--platform=linux/arm64', '--cpus=1', inputs.clientImage, 'node', '-e', `
        const waiting = new Map();
        require('node:http').createServer((req, res) => {
          const [, action, id] = req.url.split('/');
          if (action === 'hold') {
            waiting.set(id, res);
            res.once('close', () => waiting.delete(id));
          } else if (action === 'release') {
            for (const [key, held] of waiting) held.end(key);
            res.end('released');
          } else res.end(String(waiting.size));
        }).listen(8080, '0.0.0.0');
      `]);
    sidecarStarted = true;
    await eventually('private upstream is ready', async () => assert.equal(await originCommand('/count'), '0'));
  }
  const tenant = await cluster.tenant(tenantName);
  await cluster.deploy(tenant, 'probe', `export default { fetch(request) {
    const path = new URL(request.url).pathname.split('/').at(-1);
    if (path === 'ready') return new Response(request.cf.nodeId);
    if ('${mode}' === 'slow') return fetch('http://${origin}/hold/' + path, { signal: request.signal });
    const encoder = new TextEncoder();
    return new Response(new ReadableStream({
      start(controller) { controller.enqueue(encoder.encode('data: ready\\n\\n')); },
      async pull(controller) {
        await scheduler.wait(90_000);
        controller.close();
      },
    }), { headers: { 'content-type': 'text/event-stream' } });
  } };`, { wrangler: { compatibility_flags: ['enable_request_signal'] } });
  const path = '/' + tenant.name + '/probe';
  const base = cluster.urls[node] + path;
  await eventually('the ordinary Worker is ready', async () => {
    assert.deepEqual(await request(cluster.urls[node], path + '/ready'), { status: 200, text: node });
  });
  await eventually('idle native sockets match this version before opening waits', async () => {
    const state = await cluster.state(node);
    assert.equal(state.placement.inFlight.roots, 0);
    assert.equal(state.processes.invocationDescriptors.native, settledNative);
  }, { timeout: 10000, interval: 50 });
  const idle = await sample('idle', 0);
  await record('idle-contract', { settledNative });
  await openTo(base, warm);
  low = await sample('warm', warm);
  assert.deepEqual(low.processes, idle.processes, 'warming keeps the original processes');
  await openTo(base, population);
  high = await sample('loaded', population);
  assert.deepEqual(high.processes, low.processes, 'measured processes kept the same generations');
  const probe = await request(cluster.urls[node], path + '/ready');
  assert.deepEqual(probe, { status: 200, text: node });
  if (mode === 'slow') {
    assert.equal(await originCommand('/release'), 'released');
    await eventually('every held request returned the expected response', async () => {
      assert.deepEqual(errors, []);
      assert.equal(replies, population);
    });
  }
  await record('complete', { ok: true, probe, firstEvents, replies });
  ending = true;
  for (const client of clients) client.destroy();
  await eventually('all client roots and native transports are returned', async () => {
    const state = await cluster.state(node);
    assert.equal(state.placement.inFlight.roots, 0);
    if (state.processes.invocationDescriptors?.native !== undefined) {
      assert.equal(state.processes.invocationDescriptors.native, settledNative);
    }
  }, { timeout: 10000, interval: 50 });
  const released = await sample('released', 0);
  assert.deepEqual(released.processes, low.processes, 'released samples retain the same processes');
} catch (error) {
  await record('error', { message: error.message, detail: error.cause?.message, firstEvents, replies, errors });
  throw error;
} finally {
  ending = true;
  for (const client of clients) client.destroy();
  if (sidecarStarted) await cluster.command('docker', ['stop', '--time', '2', sidecar], { cleanup: true });
  await cluster.close();
}

const added = population - warm;
const medianRss = (plateau, role) => plateau.samples.map(sample => sample[role].Rss).sort((a, b) => a - b)[2];
const rssKiBPerWait = Object.fromEntries(['daemon', 'ordinary'].map(role => [role,
  (medianRss(high, role) - medianRss(low, role)) / added,
]));
const lowHeap = heapSnapshots.find(s => s.count === 32);
const highHeap = heapSnapshots.find(s => s.count === 128);
const heap = { snapshots: heapSnapshots, requestedKiBPerWait: Object.fromEntries(['daemon'].map(role =>
  [role, (highHeap.files[role].liveBytes-lowHeap.files[role].liveBytes)/added/1024])) };

const slopes = Object.fromEntries(['daemon', 'ordinary'].map(role => [role,
  Object.fromEntries(['Rss', 'Pss', 'Pss_Anon', 'Private_Dirty', 'Threads', 'Fds'].map(field => {
    const median = plateau => plateau.samples.map(x => x[role][field]).sort((a, b) => a - b)[2];
    return [field, (median(high) - median(low)) / added];
  })),
]));
await record('summary', { added, rssKiBPerWait, slopes, heap });
