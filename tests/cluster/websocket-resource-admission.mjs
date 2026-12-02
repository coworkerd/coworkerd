import assert from 'node:assert/strict';
import { once } from 'node:events';
import { rename, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { eventually, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

export async function webSocketResourceAdmission(cluster, resource) {
  const [node] = cluster.nodes;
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

  function upgrade() {
    return new Promise((resolve, reject) => {
      const socket = new WebSocket(url, { handshakeTimeout: 5000, perMessageDeflate: false });
      sockets.add(socket);
      socket.on('error', reject);
      socket.once('close', () => sockets.delete(socket));
      socket.once('open', () => resolve({ socket }));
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
      assert.equal(descriptors.native, warmed.processes.invocationDescriptors.native, 'the warm native session is shared');
      assert.ok(descriptors.ingress >= count);
      const ingressBytes = state.processes.nativeExecutionMemory.ingressBytes;
      const initialBytes = warmed.processes.nativeExecutionMemory.ingressBytes;
      if (count > 0) assert.ok(ingressBytes > initialBytes);
      else assert.equal(ingressBytes, initialBytes);
      const accepted = descriptors.ingress + descriptors.binding + descriptors.egressClient;
      const fromReserve = Math.min(accepted, descriptors.acceptedStreamReserve);
      assert.equal(descriptors.acceptedFromReserve, fromReserve);
      assert.equal(descriptors.remaining,
        Math.max(0, descriptors.limit - descriptors.native - accepted + fromReserve - descriptors.egressUpstream));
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
  const samplePath = join(cluster.daemonSampleDirectory ?? cluster.directory, 'sample');
  async function publishSample(bytes) {
    await writeFile(samplePath + '.next', String(bytes));
    await rename(samplePath + '.next', samplePath);
  }
  async function sample(bytes) {
    await publishSample(bytes);
    return eventually('the daemon sampled the fixture bytes', async () => {
      const memory = (await cluster.state(node)).memory;
      assert.equal(memory.daemonAdmissionBytes, bytes);
      assert.ok(memory.daemonSampleAgeMs < memory.daemonSampleMaxAgeMs);
      return memory;
    }, { timeout: 3000, interval: 25 });
  }

  try {
    await plain();
    warmed = await cluster.state(node);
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
      await publishSample(0);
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
