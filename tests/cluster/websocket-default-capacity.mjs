import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { appendFile, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { promisify } from 'node:util';
import { Cluster, eventually } from './cluster.mjs';

const [kernelArg, sizeArg, output, ...extra] = process.argv.slice(2);
assert.ok(kernelArg && ['2', '16'].includes(sizeArg) && output && extra.length === 0,
  'Usage: node tests/cluster/websocket-default-capacity.mjs <verified-kernel> <2|16> <new-jsonl>');

const bytes = Number(sizeArg) * 1024 ** 3;
const timeoutMs = 3000;
const descriptorLimit = Number(process.env.COWORKERD_FILL_NOFILE ?? 0);
assert.ok(Number.isSafeInteger(descriptorLimit) && descriptorLimit >= 0, 'COWORKERD_FILL_NOFILE must be an integer');
const expectedResource = descriptorLimit > 0 ? 'descriptors' : undefined;
const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
const controller = new AbortController();
for (const name of ['SIGINT', 'SIGTERM']) {
  process.once(name, () => controller.abort(new Error('Interrupted by ' + name)));
}
const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(360_000)]);
const command = promisify(execFile);
const engine = await command('docker', ['info', '--format', '{{.OSType}} {{.Architecture}} {{.MemTotal}} {{.KernelVersion}}']);
const [platform, architecture, dockerMemory, kernelVersion] = engine.stdout.trim().split(' ');
assert.equal(platform, 'linux');
assert.ok(Number(dockerMemory) >= bytes, 'Docker guest RAM must back the requested node cgroup');
await writeFile(output, '', { flag: 'wx' });
const record = (stage, data) => appendFile(output, JSON.stringify({ stage, at: new Date().toISOString(), ...data }) + '\n');

const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-default-ws-')), resolve(kernelArg), signal, {
  singleNode: true,
  // Use provisioned cgroup memory and omit the local-routing and pool settings
  // that the shared cluster fixture normally supplies.
  nodeComposeResources: { mem_limit: bytes, memswap_limit: bytes, cpus: 6,
    ...(descriptorLimit > 0 && { ulimits: { nofile: { soft: descriptorLimit, hard: descriptorLimit } } }) },
  configureNode: () => ({ ingressPlacement: undefined, processPool: undefined }),
});
const [node] = cluster.nodes;
const sockets = [];
const worker = `
  export default { fetch(request) {
    if (request.headers.get('upgrade') !== 'websocket') return new Response('available');
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('close', event => server.close(event.code, event.reason));
    return new Response(null, { status: 101, webSocket: client });
  } };
`;

function upgrade(url) {
  signal.throwIfAborted();
  return new Promise(resolveUpgrade => {
    const start = performance.now();
    const socket = new WebSocket(url, { handshakeTimeout: timeoutMs, perMessageDeflate: false });
    const finish = result => resolveUpgrade({ ...result, elapsedMs: performance.now() - start });
    socket.once('open', () => {
      sockets.push(socket);
      finish({ outcome: 'open' });
    });
    socket.on('error', error => finish({
      outcome: error.message === 'Opening handshake has timed out' ? 'timeout' : 'error',
      error: error.message,
    }));
    socket.once('unexpected-response', (_request, response) => {
      response.setEncoding('utf8');
      let body = '';
      response.on('data', chunk => { body += chunk; });
      response.once('end', () => {
        finish({ outcome: 'response', status: response.statusCode, body });
        socket.terminate();
      });
      response.once('error', error => {
        finish({ outcome: 'error', error: error.message });
        socket.terminate();
      });
    });
  });
}

async function plain(url) {
  const start = performance.now();
  try {
    const response = await fetch(url, { signal: AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]) });
    const body = await response.text();
    return { outcome: 'response', status: response.status, body, elapsedMs: performance.now() - start };
  } catch (error) {
    if (error.name !== 'TimeoutError') throw error;
    return { outcome: 'timeout', timeoutMs, elapsedMs: performance.now() - start };
  }
}

const available = result => result.status === 200 && result.body === 'available';
const sampleResources = `
  for metric in memory.max memory.current memory.swap.max memory.events pids.max pids.current pids.events; do
    printf '%s ' "$metric"
    tr '\\n' ';' < "/sys/fs/cgroup/$metric"
    printf '\\n'
  done
  awk '/^(MemTotal|MemAvailable):/ { print $1, $2 }' /proc/meminfo
  for pid do
    printf 'pid %s ' "$pid"
    awk '/^VmRSS:/ { printf "RssKiB=%s ", $2 } /^Threads:/ { printf "Threads=%s ", $2 }' "/proc/$pid/status"
    if test -r "/proc/$pid/smaps_rollup"; then
      awk '/^Pss:/ { printf "PssKiB=%s ", $2 }' "/proc/$pid/smaps_rollup"
    fi
    printf 'Fds=%s ' "$(ls -U "/proc/$pid/fd" | wc -l)"
    awk '/^Max open files / { softFds=$4; hardFds=$5 }
         /^Max processes / { softTasks=$3; hardTasks=$4 }
         END { printf "SoftFds=%s HardFds=%s SoftTasks=%s HardTasks=%s\\n",
           softFds, hardFds, softTasks, hardTasks }' "/proc/$pid/limits"
  done
`;

let ordinaryIdentity;
async function readState(expectedOpen) {
  const state = await eventually('open WebSockets and ordinary generation', async () => {
    const current = await cluster.state(node);
    assert.equal(current.webSockets.inUse, expectedOpen);
    assert.equal(current.webSockets.ingress.open, expectedOpen);
    assert.equal(current.webSockets.execution.open, expectedOpen);
    assert.equal(current.placement.inFlight.total, 0);
    const entries = current.processes.entries.filter(entry => entry.processClass === 'ordinary');
    assert.equal(entries.length, 1);
    const ordinary = entries[0];
    assert.ok(ordinary.pid > 0 && ordinary.state === 'ready');
    assert.equal(ordinary.inFlight, 0);
    assert.equal(ordinary.sandbox.ordinaryServer, 'threaded');
    const identity = { pid: ordinary.pid, generation: ordinary.generation, binarySha256: ordinary.binarySha256 };
    ordinaryIdentity ??= identity;
    assert.deepEqual(identity, ordinaryIdentity);
    return current;
  });
  const ordinary = state.processes.entries.find(entry => entry.pid === ordinaryIdentity.pid);
  const resources = (await cluster.compose(['exec', '-T', node, 'sh', '-ec', sampleResources,
    'read-resources', String(state.server.pid), String(ordinary.pid)])).split('\n');
  assert.ok(resources.includes('memory.max ' + bytes + ';'));
  assert.ok(resources.includes('memory.swap.max 0;'));
  const guestAvailable = Number(resources.find(line => line.startsWith('MemAvailable: ')).split(' ')[1]) * 1024;
  const nodeUsage = Number(resources.find(line => line.startsWith('memory.current ')).split(' ')[1].replace(';', ''));
  assert.ok(guestAvailable + nodeUsage >= bytes, 'Available guest RAM must back the node cgroup');
  return {
    ordinary: { ...ordinaryIdentity, resourceBudget: ordinary.lifecycle?.resourceBudget,
      memoryBudgetBytes: state.processes.configuration.threadedMemoryBytes, openContexts: ordinary.openContexts,
      inFlight: ordinary.inFlight, dispatchedCount: ordinary.dispatchedCount, limitEvents: ordinary.limitEvents },
    daemon: { pid: state.server.pid, binarySha256: state.server.binarySha256 },
    placement: { ingressPlacement: state.placement.ingressPlacement, inFlight: state.placement.inFlight },
    descriptors: state.processes.invocationDescriptors,
    memory: state.processes.nativeExecutionMemory,
    socketCounts: { limit: state.webSockets.limitPerNode, inUse: state.webSockets.inUse,
      ingress: state.webSockets.ingress.open, execution: state.webSockets.execution.open },
    resources,
  };
}

try {
  await record('setup', { requestedBytes: bytes, dockerMemoryBytes: Number(dockerMemory),
    architecture, kernelVersion, nodeVersion: process.version, timeoutMs, descriptorLimit });
  await cluster.start();
  const config = JSON.parse(await readFile(join(cluster.directory, node + '.json'), 'utf8'));
  for (const field of ['ingress', 'ingressPlacement', 'processPool', 'placement', 'quarantineProcesses',
    'durableObjects', 'memoryBudgetBytes']) {
    assert.ok(!Object.hasOwn(config, field), 'Expected the product default for ' + field);
  }
  const tenant = await cluster.tenant('websocket-defaults');
  await cluster.deploy(tenant, 'idle', worker);
  const url = new URL('/' + tenant.name + '/idle', cluster.urls[node]);
  const socketUrl = new URL(url);
  socketUrl.protocol = 'ws:';

  const warm = await plain(url);
  assert.ok(available(warm), JSON.stringify(warm));
  const initial = await readState(0);
  assert.equal(initial.placement.ingressPlacement, true);
  assert.equal(initial.socketCounts.limit, 0);
  await record('initial', { warm, initial });

  const capacity = result => {
    assert.equal(result.status, 503, JSON.stringify(result));
    const receipt = JSON.parse(result.body);
    assert.equal(receipt.dispatched, false);
    assert.equal(receipt.retryable, true);
    const failures = receipt.attempts?.map(attempt => attempt.failure) ?? [receipt];
    const resource = failures.map(failure => failure.reason)
      .find(reason => typeof reason === 'string' && /memory|descriptor/i.test(reason));
    assert.ok(resource, JSON.stringify(receipt));
    if (expectedResource) assert.match(resource, new RegExp(expectedResource));
    return { resource, receipt };
  };
  let below = warm;
  let refusals;
  let largestOpenBeforeRefusal = 0;
  while (!refusals) {
    signal.throwIfAborted();
    const attempts = await Promise.all(Array.from({ length: 16 }, () => upgrade(socketUrl)));
    const rejected = attempts.filter(attempt => attempt.outcome !== 'open');
    if (rejected.length > 0) {
      refusals = rejected.map(attempt => ({ attempt, ...capacity(attempt) }));
      break;
    }
    const nextProbe = await plain(url);
    if (!available(nextProbe)) {
      refusals = [{ attempt: nextProbe, ...capacity(nextProbe) }];
      break;
    }
    largestOpenBeforeRefusal = sockets.length;
    below = nextProbe;
    if (sockets.length % 256 === 0) await record('progress', { open: sockets.length, plain: below });
  }

  const ceiling = sockets.length;
  assert.ok(ceiling > 0 && sockets.every(socket => socket.readyState === WebSocket.OPEN));
  const full = await readState(ceiling);
  const atCeiling = await plain(url);
  if (!available(atCeiling)) capacity(atCeiling);
  await record('resource-boundary', { open: ceiling, largestOpenBeforeRefusal, below, atCeiling, full, refusals });

  const releaseCount = Math.min(16, ceiling);
  const released = sockets.splice(-releaseCount);
  await Promise.all(released.map(async socket => {
    const closed = once(socket, 'close', { signal: AbortSignal.any([signal, AbortSignal.timeout(10000)]) });
    socket.close(1000);
    assert.equal((await closed)[0], 1000);
  }));
  const recovered = await eventually('plain request after clients close', async () => {
    const result = await plain(url);
    assert.ok(available(result), JSON.stringify(result));
    return result;
  });
  const recovery = await readState(ceiling - releaseCount);
  assert.ok(recovery.descriptors.ingress < full.descriptors.ingress);
  assert.ok(recovery.memory.ingressBytes < full.memory.ingressBytes);
  await record('after-close', { open: sockets.length, plain: recovered, state: recovery });

  const replacement = await upgrade(socketUrl);
  assert.equal(replacement.outcome, 'open', JSON.stringify(replacement));
  assert.ok(sockets.every(connection => connection.readyState === WebSocket.OPEN));
  await record('complete', { ceiling, releaseCount, replacement, state: await readState(sockets.length) });

} catch (error) {
  await record('error', { error: error.stack, cause: error.cause?.stack, opened: sockets.length });
  throw error;
} finally {
  for (const socket of sockets) socket.terminate();
  await cluster.close();
}
