import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { rename, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

const connectionSignal = cluster => AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]);

async function publishSample(cluster, bytes) {
  const path = join(cluster.daemonSampleDirectory, 'sample');
  await writeFile(path + '.next', String(bytes));
  await rename(path + '.next', path);
}

async function sampleDaemon(cluster, node, bytes) {
  await publishSample(cluster, bytes);
  return eventually('the daemon sampled the fixture bytes', async () => {
    const { memory } = await cluster.state(node);
    assert.equal(memory.daemonAdmissionBytes, bytes);
    assert.ok(memory.daemonSampleAgeMs < memory.daemonSampleMaxAgeMs);
    return memory;
  }, { timeout: 3000, interval: 25 });
}

// Set the linger in both fixtures so even the first state read has a known deadline.
export const admissionCopyLingerMs = 1000;

// The trial uses an ordinary session on CONTROL. Its descriptor counts against
// the node budget but its owner is absent from the ingress records in checkPlaces.
export async function waitForTrialSession(cluster, node, { now = () => performance.now(), sleep = delay } = {}) {
  const timeout = admissionCopyLingerMs + 2000;
  const deadline = now() + timeout;
  let native = 'unavailable';
  try {
    for (;;) {
      const remaining = deadline - now();
      if (remaining <= 0) break;
      const { processes } = await cluster.state(node, { timeout: Math.ceil(remaining) });
      native = processes.invocationDescriptors.native;
      assert.equal(processes.configuration.ordinaryCopyLingerMs, admissionCopyLingerMs);
      const left = deadline - now();
      if (left <= 0) break;
      if (native === 0) return;
      await sleep(Math.min(50, left));
    }
    throw new Error(`deployment trial did not drain within ${timeout} ms`);
  } catch (error) {
    // The trial is absent from state.executions. Include the session IDs and any drain notices.
    const sessions = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node], { timeout: 2000 })
      .then(log => log.split('\n').filter(line => /\[native-shared(?:-drain)?-test\]/.test(line)))
      .catch(reason => [`session trace unavailable: ${reason.message}`]);
    throw new Error(`${error.message}; native descriptors: ${native}; session trace: ${JSON.stringify(sessions)}`,
      { cause: error });
  }
}

export async function webSocketResourceAdmission(cluster, resource) {
  const [node] = cluster.nodes;
  const loops = await cluster.forwardingLoopCount(node);
  const tenant = await cluster.tenant('socket-resource');
  const path = `/${tenant.name}/worker`;
  await cluster.deploy(tenant, 'worker', `export default { fetch(request) {
    if (request.headers.get('upgrade') !== 'websocket') return new Response('ready');
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', event => server.send(event.data));
    server.addEventListener('close', event => server.close(event.code, event.reason));
    return new Response(null, { status: 101, webSocket: client });
  } };`);
  const url = new URL(path, cluster.urls[node]);
  url.protocol = 'ws:';
  const sockets = new Set();
  let warmed;
  let opened = 0;

  function upgrade() {
    return new Promise((resolve, reject) => {
      const socket = new WebSocket(url, { handshakeTimeout: 5000, perMessageDeflate: false });
      sockets.add(socket);
      socket.on('error', reject);
      socket.once('close', () => sockets.delete(socket));
      socket.once('open', () => {
        ++opened;
        resolve({ socket });
      });
      socket.once('unexpected-response', async (_request, response) => {
        try {
          let body = '';
          for await (const chunk of response) body += chunk;
          resolve({ status: response.statusCode, ...JSON.parse(body) });
        } catch (error) {
          reject(error);
        } finally {
          socket.terminate();
        }
      });
    });
  }

  async function checkPlaces(count) {
    return eventually(`${count} ingress WebSockets and native invocation descriptors`, async () => {
      const state = await cluster.state(node);
      assert.equal(state.webSockets.inUse, count);
      assert.equal(state.webSockets.ingress.open, count);
      const descriptors = state.processes.invocationDescriptors;
      // HTTP and upgrades share a native session on the same receiving
      // loop. A different loop may retain its own idle session.
      const owners = new Set();
      let upgrades = 0;
      for (const row of state.executions) {
        if (row.target !== `${tenant.name}/worker@v1`) continue;
        for (const attempt of row.openAttempts ?? []) {
          if (attempt.outcome !== 'prepared') continue;
          const owner = attempt.nodeOwner;
          assert.ok(Number.isInteger(owner) && (loops ? owner >= 1 && owner <= loops : owner === 0));
          owners.add(owner);
          if (row.httpStatus === 101) ++upgrades;
        }
      }
      assert.equal(upgrades, opened, 'each successful upgrade has a native receipt');
      assert.ok(descriptors.native >= count && descriptors.native <= owners.size,
        `${descriptors.native} native sessions for ${count} live socket(s) and owners ${[...owners]}`);
      assert.ok(descriptors.ingress >= count);
      const ingressBytes = state.processes.nativeExecutionMemory.ingressBytes;
      const initialBytes = warmed.processes.nativeExecutionMemory.ingressBytes;
      if (count > 0) assert.ok(ingressBytes > initialBytes);
      else assert.equal(ingressBytes, initialBytes);
      const accepted = descriptors.ingress + descriptors.binding + descriptors.egressClient;
      const fromReserve = Math.min(accepted, descriptors.acceptedStreamReserve);
      assert.equal(descriptors.acceptedFromReserve, fromReserve);
      const peerSockets = (descriptors.peerInbound ?? 0) + (descriptors.peerOutbound ?? 0);
      const peerFromReserve = Math.min(peerSockets, descriptors.peerSessionReserve ?? 0);
      assert.equal(descriptors.peerFromReserve, peerFromReserve);
      assert.equal(descriptors.remaining,
        Math.max(0, descriptors.limit - descriptors.native - accepted + fromReserve - descriptors.egressUpstream - peerSockets + peerFromReserve));
      return state;
    }, { timeout: 5000 });
  }

  async function close(socket) {
    const closed = once(socket, 'close', { signal: AbortSignal.timeout(5000) });
    socket.close(1000, 'done');
    assert.equal((await closed)[0], 1000);
  }

  const plain = async () => assert.deepEqual(await request(cluster.urls[node], path), { status: 200, text: 'ready' });
  function checkMemoryRefusal(refusal, reason) {
    assert.equal(refusal.status, 503);
    assert.equal(refusal.code, 'OVERLOADED');
    assert.equal(refusal.reason, reason);
    assert.equal(refusal.dispatched, false);
    assert.equal(refusal.retryable, true);
  }
  const sample = bytes => sampleDaemon(cluster, node, bytes);

  try {
    await waitForTrialSession(cluster, node);
    await plain();
    warmed = await eventually('the warm HTTP request releases its ingress memory', async () => {
      const state = await cluster.state(node);
      assert.equal(state.webSockets.inUse, 0);
      assert.equal(state.processes.nativeExecutionMemory.ingressBytes, 0);
      assert.ok(state.processes.entries.every(process => process.inFlight === 0));
      return state;
    }, { timeout: 5000 });
    const { socket } = await upgrade();
    assert.ok(socket);
    const full = await checkPlaces(1);
    if (resource === 'memory') {
      assert.ok(full.webSockets.inUse < full.webSockets.limitPerNode);
      const memory = full.memory;
      const claim = memory.daemonBudgetBytes - memory.daemonWebSocketClaimHeadroomBytes;
      const ordinaryClaim = memory.daemonBudgetBytes - memory.daemonClaimHeadroomBytes;
      const MiB = 1024 ** 2;
      const margin = Math.min(Math.floor(memory.daemonBudgetBytes / 20), 256 * MiB);
      assert.equal(memory.daemonClaimHeadroomBytes, Math.min(Math.floor(memory.daemonBudgetBytes / 10), 512 * MiB));
      assert.equal(memory.daemonWebSocketClaimHeadroomBytes,
        Math.min(Math.floor(memory.daemonBudgetBytes / 5), 1024 * MiB));
      assert.equal(memory.daemonResumeBytes, ordinaryClaim - margin);
      assert.equal(memory.daemonWebSocketResumeBytes, claim - margin);
      assert.ok(ordinaryClaim > claim + 1);
      assert.equal(memory.daemonSampleIntervalMs, 500);
      assert.equal(memory.daemonSampleMaxAgeMs, 1500);
      for (const reading of [claim + 1, claim]) {
        const onlyUpgradeRefused = await sample(reading);
        assert.equal(onlyUpgradeRefused.daemonWebSocketRefusal, 'node memory');
        assert.equal(onlyUpgradeRefused.daemonOrdinaryRefusal, null);
        checkMemoryRefusal(await upgrade(), 'node memory');
        await plain();
        await checkPlaces(1);
      }
      const bothRefused = await sample(ordinaryClaim + 1);
      assert.equal(bothRefused.daemonWebSocketRefusal, 'node memory');
      assert.equal(bothRefused.daemonOrdinaryRefusal, 'node memory');
      const ordinaryRefusal = await request(cluster.urls[node], path);
      checkMemoryRefusal({ ...JSON.parse(ordinaryRefusal.text), status: ordinaryRefusal.status }, 'node memory');
      const ordinaryResumed = await sample(memory.daemonResumeBytes);
      assert.equal(ordinaryResumed.daemonWebSocketRefusal, 'node memory');
      assert.equal(ordinaryResumed.daemonOrdinaryRefusal, null);
      await plain();
      const beforeLoss = await sample(memory.daemonWebSocketResumeBytes);
      await publishSample(cluster, 0);
      const stale = await eventually('the last good daemon sample expires', async () => {
        const state = await cluster.state(node);
        assert.ok(state.memory.daemonSampleAgeMs > memory.daemonSampleMaxAgeMs);
        assert.equal(state.memory.daemonAdmissionBytes, beforeLoss.daemonAdmissionBytes);
        assert.equal(state.webSockets.inUse, 1);
        return state.memory;
      }, { timeout: 3000, interval: 25 });
      const refusedUpgrade = await upgrade();
      const refusedHttp = await request(cluster.urls[node], path);
      assert.equal(stale.daemonOrdinaryRefusal, 'node memory sample unavailable');
      assert.equal(stale.daemonWebSocketRefusal, 'node memory sample unavailable');
      checkMemoryRefusal(refusedUpgrade, 'node memory sample unavailable');
      checkMemoryRefusal({ ...JSON.parse(refusedHttp.text), status: refusedHttp.status }, 'node memory sample unavailable');
      await checkPlaces(1);
      const echo = once(socket, 'message', { signal: AbortSignal.timeout(5000) });
      socket.send('open during sample loss');
      assert.equal((await echo)[0].toString(), 'open during sample loss');
      const fresh = await sample(memory.daemonWebSocketResumeBytes - 1);
      assert.equal(fresh.daemonOrdinaryRefusal, null);
      assert.equal(fresh.daemonWebSocketRefusal, null);
      await plain();
      console.log('Daemon admission samples:', JSON.stringify({ bothRefused, ordinaryResumed, beforeLoss, stale, fresh,
        upgradeStatus: refusedUpgrade.status, httpStatus: refusedHttp.status,
        refusal: refusedUpgrade.reason, heldWebSockets: 1 }));
    } else {
      assert.equal(full.webSockets.limitPerNode, 1);
      const refusal = await upgrade();
      assert.equal(refusal.status, 503);
      assert.equal(refusal.code, 'WEBSOCKET_NODE_CAPACITY');
      assert.equal(refusal.reason, 'node descriptors');
      assert.equal(refusal.inFlight, 1);
      assert.equal(refusal.limit, 1);
      assert.equal(refusal.dispatched, false);
      assert.equal(refusal.retryable, true);
      await plain();
      await checkPlaces(1);
    }
    await close(socket);
    await checkPlaces(0);
    const resumed = await upgrade();
    assert.ok(resumed.socket);
    await checkPlaces(1);
    await close(resumed.socket);
    await checkPlaces(0);
  } finally {
    for (const socket of sockets) socket.terminate();
  }
}

async function closeNormally(cluster, socket) {
  const closed = once(socket, 'close', { signal: connectionSignal(cluster) });
  socket.close(1000, 'done');
  assert.equal((await closed)[0], 1000);
}

export async function forwardedWebSocketAdmission(cluster) {
  const [ingress, execution] = cluster.nodes;
  const tenant = await cluster.tenant('socket-owner');
  const rank = (name, node) => createHash('sha256').update(`${tenant.name}/${name}\0${node}`)
    .digest().readBigUInt64BE();
  let name;
  for (let index = 0; ; ++index) {
    name = 'owner-' + index;
    if (cluster.nodes.every(node => node === execution || rank(name, execution) > rank(name, node))) break;
  }
  await cluster.deploy(tenant, name, `export default { fetch(req) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response(req.cf.nodeId);
    const [client, socket] = Object.values(new WebSocketPair());
    socket.accept();
    socket.addEventListener('message', event => socket.send(event.data));
    socket.addEventListener('close', event => socket.close(event.code, event.reason));
    return new Response(null, { status: 101, webSocket: client, headers: { 'x-owner': req.cf.nodeId } });
  } };`);
  const path = `/${tenant.name}/${name}`;
  const plain = () => request(cluster.urls[ingress], path);
  await eventually('ordinary ingress uses the execution peer', async () =>
    assert.deepEqual(await plain(), { status: 200, text: execution }));
  const baseline = (await cluster.state(execution)).memory;
  const url = new URL(path, cluster.urls[ingress]);
  url.protocol = 'ws:';
  const sockets = [];
  async function open() {
    const socket = new WebSocket(url);
    sockets.push(socket);
    socket.on('error', () => {});
    let owner;
    socket.once('upgrade', res => { owner = res.headers['x-owner']; });
    await once(socket, 'open', { signal: connectionSignal(cluster) });
    return { socket, owner };
  }
  try {
    const held = await open();
    assert.equal(held.owner, execution);
    const pressure = await sampleDaemon(cluster, execution,
      baseline.daemonBudgetBytes - baseline.daemonWebSocketClaimHeadroomBytes + 1);
    assert.equal(pressure.daemonWebSocketRefusal, 'node memory');
    assert.equal(pressure.daemonOrdinaryRefusal, null);
    assert.deepEqual(await plain(), { status: 200, text: execution });
    const alternate = await open();
    assert.notEqual(alternate.owner, execution, 'the pressured execution peer refuses the new upgrade');
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', execution]);
    const refusals = logs.split('\n').filter(line => line.startsWith('[refusal] '))
      .map(line => JSON.parse(line.slice('[refusal] '.length)));
    assert.ok(refusals.some(row => row.source === 'peerIngress' && row.failure.code === 'OVERLOADED' &&
      row.failure.reason === 'node memory' && row.failure.dispatched === false && row.failure.avoidMs === 0));
    assert.deepEqual(await plain(), { status: 200, text: execution });
    const echo = once(held.socket, 'message', { signal: connectionSignal(cluster) });
    held.socket.send('held on the execution peer');
    assert.equal((await echo)[0].toString(), 'held on the execution peer');
    await closeNormally(cluster, alternate.socket);
    await sampleDaemon(cluster, execution, baseline.daemonWebSocketResumeBytes - 1);
    const resumed = await open();
    assert.equal(resumed.owner, execution);
    await closeNormally(cluster, resumed.socket);
    await closeNormally(cluster, held.socket);
  } finally {
    for (const socket of sockets) socket.terminate();
  }
}

export async function durableWebSocketAdmission(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('socket-home');
  await cluster.deploy(tenant, 'home', `
    import { DurableObject } from 'cloudflare:workers';
    export class Home extends DurableObject {
      fetch() {
        const [client, socket] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(socket);
        return new Response(null, { status: 101, webSocket: client });
      }
      webSocketMessage(socket, data) { socket.send(data); }
      webSocketClose(socket, code, reason, clean) { if (clean) socket.close(code, reason); }
    }
    export default { async fetch(req, env) {
      const home = env.HOME.getByName('same-home');
      if (!new URL(req.url).pathname.endsWith('/probe')) return home.fetch(req);
      // A plain ingress request isolates the home admission decision.
      const reply = await home.fetch('https://object/socket', { headers: { Upgrade: 'websocket' } });
      if (reply.status !== 101) return reply;
      reply.webSocket.accept();
      reply.webSocket.close(1000, 'probe');
      return new Response('ready');
    } };`, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Home'] }],
    durable_objects: { bindings: [{ name: 'HOME', class_name: 'Home' }] } } });
  const path = `/${tenant.name}/home`;
  const url = new URL(path, cluster.urls[node]);
  url.protocol = 'ws:';
  const socket = new WebSocket(url, { handshakeTimeout: 10000 });
  socket.on('error', () => {});
  try {
    await once(socket, 'open', { signal: connectionSignal(cluster) });
    const { memory } = await cluster.state(node);
    const pressure = await sampleDaemon(cluster, node,
      memory.daemonBudgetBytes - memory.daemonWebSocketClaimHeadroomBytes + 1);
    assert.equal(pressure.daemonWebSocketRefusal, 'node memory');
    assert.equal(pressure.daemonOrdinaryRefusal, null);
    const refusal = await request(cluster.urls[node], path + '/probe');
    assert.equal(refusal.status, 503);
    const failure = JSON.parse(refusal.text);
    assert.equal(failure.code, 'OVERLOADED');
    assert.equal(failure.reason, 'node memory');
    assert.equal(failure.dispatched, false);
    assert.equal(failure.avoidMs, 0);
    const echo = once(socket, 'message', { signal: connectionSignal(cluster) });
    socket.send('held at the home');
    assert.equal((await echo)[0].toString(), 'held at the home');
    await sampleDaemon(cluster, node, memory.daemonWebSocketResumeBytes - 1);
    assert.deepEqual(await request(cluster.urls[node], path + '/probe'), { status: 200, text: 'ready' });
    await closeNormally(cluster, socket);
  } finally {
    socket.terminate();
  }
}
