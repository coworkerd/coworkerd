import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { appendFile, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { Cluster, eventually } from './cluster.mjs';

const [kernelArg, sizeArg, output, mode, ...extra] = process.argv.slice(2);
const releaseSmoke = mode === '--release-smoke';
const releaseCounts = mode === '--release-counts';
const daemonMemoryOnly = mode === '--daemon-memory';
const bounded = releaseSmoke || releaseCounts;
assert.ok(kernelArg && ['2', '16'].includes(sizeArg) && output &&
  (mode === undefined || bounded || daemonMemoryOnly) && extra.length === 0,
  'Usage: node tests/cluster/websocket-default-capacity.mjs <verified-kernel> <2|16> <new-jsonl> [--release-smoke|--release-counts|--daemon-memory]');

const bytes = Number(sizeArg) * 1024 ** 3;
const timeoutMs = 3000;
const descriptorLimit = Number(process.env.COWORKERD_FILL_NOFILE ?? 0);
assert.ok(Number.isSafeInteger(descriptorLimit) && descriptorLimit >= 0, 'COWORKERD_FILL_NOFILE must be an integer');
assert.ok(!bounded || descriptorLimit === 0, 'The bounded release checks use default descriptor limits');
assert.ok(!daemonMemoryOnly || descriptorLimit === 0, 'The daemon memory check uses default descriptor limits');
const expectedResource = daemonMemoryOnly ? 'memory' : descriptorLimit > 0 ? 'descriptors' : undefined;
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
  nodeComposeResources: { mem_limit: bytes, memswap_limit: bytes, cpus: bounded ? 2 : 6,
    ...(descriptorLimit > 0 && { ulimits: { nofile: { soft: descriptorLimit, hard: descriptorLimit } } }) },
  configureNode: () => ({
    ingressPlacement: undefined, processPool: undefined,
    // Give the ordinary child its share without quarantine or durable slots
    // so the daemon reaches its own memory line first.
    ...(daemonMemoryOnly && { quarantineProcesses: 0, durableObjects: { processes: 0 } }),
  }),
});
const [node] = cluster.nodes;
const sockets = [];
const clientCloseCodes = {};
const tenantName = 'websocket-defaults';
const workerName = 'idle';
const workerId = tenantName + '/' + workerName;
const boundedCount = Number(process.env.COWORKERD_FILL_COUNT ?? 600);
assert.ok(Number.isSafeInteger(boundedCount) && boundedCount >= 2, 'COWORKERD_FILL_COUNT must be at least two');
const worker = `
  export default { fetch(request) {
    if (request.headers.get('upgrade') !== 'websocket') return new Response('available');
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', event => server.send(event.data));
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
      socket.once('close', code => {
        clientCloseCodes[code] = (clientCloseCodes[code] ?? 0) + 1;
      });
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

function clients() {
  return {
    tracked: sockets.length,
    open: sockets.filter(socket => socket.readyState === WebSocket.OPEN).length,
    closeCodes: { ...clientCloseCodes },
  };
}

async function closeNormally(connections) {
  const closeSignal = AbortSignal.any([signal, AbortSignal.timeout(10000)]);
  return await Promise.all(connections.map(async socket => {
    const closed = once(socket, 'close', { signal: closeSignal });
    socket.close(1000);
    return (await closed)[0];
  }));
}

async function echo(socket, payload) {
  assert.equal(socket.readyState, WebSocket.OPEN, 'echo socket is open');
  const message = once(socket, 'message', { signal: AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]) });
  socket.send(payload);
  const [data, isBinary] = await message;
  assert.equal(isBinary, false);
  assert.equal(data.toString(), payload);
  return payload;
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

function stateEvidence(current) {
  const { pid, startedAtUnixMs, binarySha256 } = current.server;
  return {
    at: new Date().toISOString(),
    nodeId: current.nodeId,
    daemon: { pid, startedAtUnixMs, binarySha256 },
    ordinary: current.processes.entries.filter(entry => entry.processClass === 'ordinary').map(entry => ({
      processId: entry.processId, generation: entry.generation, pid: entry.pid, binarySha256: entry.binarySha256,
      spawnedAtUnixMs: entry.spawnedAtUnixMs, state: entry.state, inFlight: entry.inFlight,
      ordinaryServer: entry.sandbox?.ordinaryServer, restartCount: entry.restartCount, exitCount: entry.exitCount,
      rotationCount: entry.rotationCount, openContexts: entry.openContexts, dispatchedCount: entry.dispatchedCount,
      resourceBudget: entry.lifecycle?.resourceBudget, limitEvents: entry.limitEvents,
      ...(releaseCounts && {
        residentWorkers: entry.lifecycle?.residentWorkers?.filter(row => row.workerId === workerId),
        incoming: entry.incoming, retiring: entry.retiring,
      }),
    })),
    readiness: current.readiness.ready,
    drain: { draining: current.drain.draining, phase: current.drain.phase },
    placement: { ingressPlacement: current.placement.ingressPlacement, inFlight: current.placement.inFlight },
    descriptors: current.processes.invocationDescriptors,
    memory: current.processes.nativeExecutionMemory,
    daemonMemory: current.memory,
    webSockets: current.webSockets,
    clients: clients(),
  };
}

let daemonIdentity, ordinaryIdentity;
async function readState(phase, expectedOpen, releasedFrom) {
  let first, last, polls = 0;
  const state = await eventually(phase + ': open WebSockets and ordinary generation', async () => {
    signal.throwIfAborted();
    ++polls;
    const current = await cluster.state(node);
    last = stateEvidence(current);
    first ??= last;
    assert.equal(last.nodeId, node);
    assert.ok(last.daemon.pid > 0 && last.daemon.startedAtUnixMs > 0);
    assert.deepEqual(last.daemon, daemonIdentity ?? last.daemon, 'daemon identity');
    assert.equal(last.ordinary.length, 1);
    const { processId, pid, generation, binarySha256, spawnedAtUnixMs, state, inFlight,
      ordinaryServer, restartCount, exitCount, rotationCount } = last.ordinary[0];
    const identity = { processId, pid, generation, binarySha256, spawnedAtUnixMs,
      restartCount, exitCount, rotationCount };
    assert.deepEqual(identity, ordinaryIdentity ?? identity, 'ordinary process identity');
    assert.ok(pid > 0 && generation > 0 && spawnedAtUnixMs > 0 && state === 'ready');
    assert.equal(ordinaryServer, 'threaded');
    assert.equal(last.readiness, true);
    assert.equal(last.drain.draining, false);
    assert.equal(last.clients.tracked, expectedOpen, 'tracked clients');
    assert.equal(last.clients.open, expectedOpen, 'open clients');
    assert.equal(last.webSockets.inUse, expectedOpen, 'webSockets.inUse');
    assert.equal(last.webSockets.ingress.open, expectedOpen, 'webSockets.ingress.open');
    assert.equal(last.webSockets.execution.open, expectedOpen, 'webSockets.execution.open');
    assert.equal(last.placement.inFlight.total, 0);
    assert.equal(inFlight, 0);
    if (releaseCounts) {
      // This row is published by the child on the lifecycle channel for this
      // generation. Only the fixture's upgraded invocations remain active.
      const { residentWorkers, incoming, retiring } = last.ordinary[0];
      assert.equal(incoming, null);
      assert.deepEqual(retiring, []);
      assert.ok(Array.isArray(residentWorkers), 'child lifecycle sample');
      assert.ok(residentWorkers.every(row => row.versionId === 'v1' && !row.loading &&
        Number.isSafeInteger(row.active) && row.active >= 0), 'child lifecycle reports ready Worker copies');
      assert.equal(residentWorkers.reduce((total, worker) => total + worker.active, 0),
        expectedOpen, 'child active contexts for WebSocket fixture');
    }
    if (releasedFrom) {
      assert.ok(last.descriptors.ingress < releasedFrom.descriptors.ingress, 'ingress descriptor credit returned');
      assert.ok(last.memory.ingressBytes < releasedFrom.memory.ingressBytes, 'ingress byte credit returned');
    }
    daemonIdentity ??= last.daemon;
    ordinaryIdentity ??= identity;
    return current;
  }).catch(async error => {
    await record('state-mismatch', { phase, expectedOpen, polls, first, last, clients: clients() });
    throw error;
  });
  const [ordinary] = last.ordinary;
  const resources = (await cluster.compose(['exec', '-T', node, 'sh', '-ec', sampleResources,
    'read-resources', String(daemonIdentity.pid), String(ordinary.pid)])).split('\n');
  assert.ok(resources.includes('memory.max ' + bytes + ';'));
  assert.ok(resources.includes('memory.swap.max 0;'));
  const guestAvailable = Number(resources.find(line => line.startsWith('MemAvailable: ')).split(' ')[1]) * 1024;
  const nodeUsage = Number(resources.find(line => line.startsWith('memory.current ')).split(' ')[1].replace(';', ''));
  assert.ok(guestAvailable + nodeUsage >= bytes, 'Available guest RAM must back the node cgroup');
  return {
    ordinary: { ...ordinary, memoryBudgetBytes: state.processes.configuration.threadedMemoryBytes },
    daemon: last.daemon,
    readiness: last.readiness,
    placement: last.placement,
    descriptors: last.descriptors,
    memory: last.memory,
    daemonMemory: last.daemonMemory,
    clients: last.clients,
    webSockets: last.webSockets,
    socketCounts: { limit: last.webSockets.limitPerNode, inUse: last.webSockets.inUse,
      ingress: last.webSockets.ingress.open, execution: last.webSockets.execution.open },
    resources,
  };
}

try {
  await record('setup', { requestedBytes: bytes, dockerMemoryBytes: Number(dockerMemory),
    architecture, kernelVersion, nodeVersion: process.version, timeoutMs, descriptorLimit,
    mode: mode?.slice(2) ?? 'capacity', project: cluster.project });
  await cluster.start();
  const config = JSON.parse(await readFile(join(cluster.directory, node + '.json'), 'utf8'));
  for (const field of ['ingress', 'ingressPlacement', 'processPool', 'placement', 'quarantineProcesses',
    'durableObjects', 'memoryBudgetBytes']) {
    if (daemonMemoryOnly && ['quarantineProcesses', 'durableObjects'].includes(field)) continue;
    assert.ok(!Object.hasOwn(config, field), 'Expected the product default for ' + field);
  }
  const tenant = await cluster.tenant(tenantName);
  await cluster.deploy(tenant, workerName, worker);
  const { activeVersion, versions, valid } = await cluster.api(tenant.path + '/workers/' + workerName);
  assert.equal(activeVersion, 'v1');
  assert.equal(valid, true);
  const { definitionHash, contentHash } = versions.find(version => version.versionId === activeVersion);
  assert.match(contentHash, /^[a-f0-9]{64}$/);
  await record('deployment', { activeVersion, definitionHash, contentHash });
  const url = new URL('/' + workerId, cluster.urls[node]);
  const socketUrl = new URL(url);
  socketUrl.protocol = 'ws:';

  const warm = await plain(url);
  assert.ok(available(warm), JSON.stringify(warm));
  const initial = await readState('initial', 0);
  assert.equal(initial.placement.ingressPlacement, true);
  assert.ok(initial.socketCounts.limit > 0, 'the default exposes the descriptor-backed ceiling');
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
  let full;
  if (releaseCounts) {
    for (let index = 0; index < boundedCount; ++index) {
      assert.ok(sockets.every(socket => socket.readyState === WebSocket.OPEN), 'a previous socket closed during setup');
      const attempt = await upgrade(socketUrl);
      if (attempt.outcome !== 'open') await record('upgrade-failed', { index: index + 1, attempt, clients: clients() });
      assert.equal(attempt.outcome, 'open', JSON.stringify(attempt));
    }
    const message = await echo(sockets[0], 'all-open');
    full = await readState('all-open', boundedCount);
    await record('all-open', { open: sockets.length, message, full });
  } else if (releaseSmoke) {
    for (let index = 0; index < 2; ++index) {
      const attempt = await upgrade(socketUrl);
      assert.equal(attempt.outcome, 'open', JSON.stringify(attempt));
    }
    const message = await echo(sockets[0], 'before-close');
    full = await readState('before-close', 2);
    assert.ok(full.descriptors.ingress > initial.descriptors.ingress, 'two connections acquired ingress descriptors');
    assert.ok(full.memory.ingressBytes > initial.memory.ingressBytes, 'two connections acquired ingress bytes');
    await record('before-close', { open: sockets.length, message, full });
  } else {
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
      if (sockets.length % 256 === 0) {
        const message = await echo(sockets[0], 'below-boundary-' + sockets.length);
        await record('progress', { open: sockets.length, plain: below, message });
      }
      // Leave the daemon at least one sampling interval between batches so
      // this case observes the upgrade line before ordinary headroom is used.
      if (daemonMemoryOnly) await delay(550, undefined, { signal });
    }

    const ceiling = sockets.length;
    assert.ok(ceiling > 0 && sockets.every(socket => socket.readyState === WebSocket.OPEN));
    full = await readState('resource-boundary', ceiling);
    const atCeiling = await plain(url);
    await record('resource-boundary', { open: ceiling, largestOpenBeforeRefusal, below, atCeiling, full, refusals });
    if (daemonMemoryOnly) {
      assert.ok(refusals.every(refusal => refusal.resource === 'node memory'), JSON.stringify(refusals));
      assert.equal(full.daemonMemory.daemonWebSocketRefusal, 'node memory');
      assert.equal(full.daemonMemory.daemonOrdinaryRefusal, null);
    }
    if (full.daemonMemory.daemonWebSocketRefusal === 'node memory' || expectedResource === 'descriptors') {
      assert.ok(available(atCeiling), 'plain HTTP serves beside the WebSocket refusal');
    } else if (!available(atCeiling)) {
      capacity(atCeiling);
    }
  }

  const ceiling = sockets.length;
  assert.ok(ceiling >= 2, 'the release check needs a connection to keep serving');
  let closeCodes = await closeNormally(sockets.splice(-(releaseSmoke ? 1 : Math.min(16, ceiling - 1))));
  if (!bounded && full.daemonMemory.daemonWebSocketRefusal === 'node memory') {
    let previousBytes = full.daemonMemory.daemonAdmissionBytes;
    for (;;) {
      const memory = await eventually('sample after socket release', async () => {
        const memory = (await cluster.state(node)).memory;
        assert.ok(memory.daemonAdmissionBytes < previousBytes);
        return memory;
      }, { timeout: 3000, interval: 100 });
      if (memory.daemonWebSocketRefusal === null) break;
      previousBytes = memory.daemonAdmissionBytes;
      assert.ok(sockets.length > 1, 'admission resumes while an existing socket still serves');
      const count = Math.min(Math.max(16, Math.ceil(ceiling / 16)), sockets.length - 1);
      closeCodes = closeCodes.concat(await closeNormally(sockets.splice(-count)));
    }
  }
  const releaseCount = closeCodes.length;
  await record('client-close', { closeCodes, clients: clients() });
  assert.deepEqual(closeCodes, Array(releaseCount).fill(1000));
  const recovered = await eventually('plain request after clients close', async () => {
    const result = await plain(url);
    assert.ok(available(result), JSON.stringify(result));
    return result;
  });
  await record('plain-recovered', { plain: recovered, clients: clients() });
  const recovery = await readState('after-close', ceiling - releaseCount, full);
  const survivorEcho = await echo(sockets[0], 'survived-close');
  await record('after-close', { open: sockets.length, plain: recovered, survivorEcho, state: recovery });

  if (releaseCounts) {
    const remaining = sockets.length;
    for (let closed = 0; closed < remaining; closed += 16) {
      const batch = await closeNormally(sockets.splice(0, 16));
      assert.deepEqual(batch, Array(Math.min(16, remaining - closed)).fill(1000));
    }
    const drained = await readState('all-closed', 0);
    await record('all-closed', { state: drained });
    assert.equal(drained.memory.ingressBytes, initial.memory.ingressBytes);
    assert.deepEqual(drained.clients.closeCodes, { 1000: boundedCount });
    assert.deepEqual(drained.webSockets.ingress.closeCodes, { 1000: boundedCount });
    assert.deepEqual(drained.webSockets.execution.closeCodes, { 1000: boundedCount });
  } else {
    const replacement = await upgrade(socketUrl);
    assert.equal(replacement.outcome, 'open', JSON.stringify(replacement));
    const replacementEcho = await echo(sockets.at(-1), 'new-connection');
    assert.ok(sockets.every(connection => connection.readyState === WebSocket.OPEN));
    await record('complete', { ceiling, releaseCount, replacement, replacementEcho,
      state: await readState('complete', sockets.length) });
  }

  if (releaseSmoke) {
    const finalCloseCodes = await closeNormally(sockets.splice(0));
    assert.deepEqual(finalCloseCodes, [1000, 1000]);
    const drained = await readState('smoke-drained', 0);
    assert.equal(drained.memory.ingressBytes, initial.memory.ingressBytes);
    await record('smoke-drained', { closeCodes: finalCloseCodes, state: drained });
  }

} catch (error) {
  await record('error', { error: error.stack, cause: error.cause?.stack, clients: clients() });
  throw error;
} finally {
  for (const socket of sockets) socket.terminate();
  await cluster.close();
}
