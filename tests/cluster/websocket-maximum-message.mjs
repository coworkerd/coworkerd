import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createRequire } from 'node:module';
import { waitForDurableMembership } from './cases.mjs';
import { eventually } from './cluster.mjs';
import { parkedWorkerOptions, setParkedHomeHold } from './parked-websocket.mjs';

const messageBytes = 32 * 1024 * 1024;
const source = `
  import { DurableObject } from 'cloudflare:workers';
  export class Receiver extends DurableObject {
    release;
    fetch(request) {
      const path = new URL(request.url).pathname;
      if (path.endsWith('/release')) {
        if (!this.release) return new Response('not held', { status: 409 });
        this.release();
        this.release = undefined;
        return new Response(null, { status: 204 });
      }
      if (path.endsWith('/hold')) {
        this.ctx.waitUntil(new Promise(resolve => { this.release = resolve; }));
        return new Response(null, { status: 204 });
      }
      const [client, socket] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(socket);
      return new Response(null, { status: 101, webSocket: client });
    }
    async webSocketMessage(socket, message) {
      if (typeof message === 'string') {
        // Compare bounded chunks, without making a second whole-message copy.
        const chunk = '"'.repeat(65536);
        let valid = message.length === ${messageBytes};
        for (let offset = 0; valid && offset < message.length; offset += chunk.length) {
          valid = message.slice(offset, offset + chunk.length) === chunk;
        }
        socket.send(JSON.stringify({ kind: 'text', bytes: message.length, valid }));
      } else {
        const digest = await crypto.subtle.digest('SHA-256', message);
        socket.send(JSON.stringify({ kind: 'binary', bytes: message.byteLength,
          sha256: Array.from(new Uint8Array(digest), x => x.toString(16).padStart(2, '0')).join('') }));
      }
    }
    webSocketClose(socket, code, reason) { socket.close(code, reason); }
  }
  export default { fetch(request, env) {
    return env.RECEIVER.getByName(new URL(request.url).searchParams.get('name')).fetch(request);
  } };
`;

// Refusals accumulate over the node's lifetime. A previous case can fail
// on the same nodes. Reservations and parked sockets must still reach zero.
export async function frameReservationCheck(cluster) {
  const refused = new Map();
  for (const node of cluster.nodes) {
    const { homeFrames } = (await cluster.state(node)).webSockets;
    assert.ok(Number.isSafeInteger(homeFrames.refused) && homeFrames.refused >= 0);
    refused.set(node, homeFrames.refused);
  }
  return async () => {
    for (const node of cluster.nodes) {
      const { webSockets } = await cluster.state(node);
      assert.equal(webSockets.parked, 0);
      assert.deepEqual(webSockets.homeFrames,
        { limitBytes: 128 * 1024 * 1024, reservedBytes: 0, refused: refused.get(node) }, node);
    }
  };
}

// A fixed four-message functional check, one message outstanding at a time.
// It leaves the mailbox, frame, isolate and message limits at their defaults.
export async function webSocketMaximumMessage(cluster, route, {
  deliver = deliverMessages, waitForCleanup = eventually,
} = {}) {
  const checkFrames = await frameReservationCheck(cluster);
  const ingress = cluster.nodes[0];
  const execution = route === 'forwarded' ? cluster.nodes[1]
    : route === 'two-peers' ? cluster.nodes[2] : ingress;
  const home = route === 'local' ? ingress : cluster.nodes[1];
  const tenant = await cluster.tenant('maximum-' + route);
  if (cluster.nodes.length > 1) await waitForDurableMembership(cluster);
  const rank = (key, node) => createHash('sha256').update(`${key}\0${node}`).digest().readBigUInt64BE();
  const placedOn = (key, owner) => cluster.nodes.every(node => node === owner || rank(key, owner) > rank(key, node));
  const worker = Array.from({ length: 128 }, (_, n) => 'socket-' + n)
    .find(name => placedOn(`${tenant.name}/${name}`, execution));
  assert.ok(worker);
  await cluster.deploy(tenant, worker, source, parkedWorkerOptions);
  await deliver(cluster, { route, tenant, worker, ingress, home, execution, placedOn });
  await waitForCleanup('all frame reservations return after close', checkFrames);
}

async function deliverMessages(cluster, { route, tenant, worker, ingress, home, execution, placedOn }) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const { namespaceId, shards } = await cluster.api(`${tenant.path}/workers/${worker}/namespaces/Receiver`,
    { token: tenant.token });
  const object = Array.from({ length: 128 }, (_, n) => 'object-' + n).find(name => {
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
    return placedOn(`${namespaceId}/${id.readBigUInt64BE() % BigInt(shards)}`, home);
  });
  assert.ok(object);
  const url = new URL(`/${tenant.name}/${worker}/`, cluster.urls[ingress]);
  url.searchParams.set('name', object);
  await setParkedHomeHold(url, true, cluster.signal);
  const homeState = await cluster.state(home);
  const childBudget = homeState.processes.configuration.threadedMemoryBytes;
  console.log(`Maximum-message capacity: node=${home}, child=${childBudget}, frame=${homeState.webSockets.homeFrames.limitBytes}`);
  url.protocol = 'ws:';
  const socket = new WebSocket(url, { handshakeTimeout: 10000, perMessageDeflate: false });
  const next = event => new Promise((resolve, reject) => {
    // Keep the timeout referenced: a premature socket close must fail the
    // suite, even if it removed the process's last active network handle.
    const timer = setTimeout(() => finish(new Error(`waiting for WebSocket ${event}`)), 15000);
    const done = (...args) => finish(null, args);
    const failed = error => finish(error);
    const aborted = () => finish(cluster.signal.reason);
    const closed = (code, reason) => finish(new Error(`WebSocket closed before ${event}: ${code} ${reason}`));
    function finish(error, value) {
      clearTimeout(timer);
      socket.off(event, done);
      socket.off('error', failed);
      socket.off('close', closed);
      cluster.signal.removeEventListener('abort', aborted);
      if (error) reject(error);
      else resolve(value);
    }
    socket.once(event, done);
    socket.once('error', failed);
    if (event !== 'close') socket.once('close', closed);
    cluster.signal.addEventListener('abort', aborted, { once: true });
    if (cluster.signal.aborted) aborted();
  });
  socket.on('error', () => {});
  let received = 0;
  socket.on('message', () => ++received);
  const binary = Buffer.alloc(messageBytes, 0xa5);
  const sha256 = createHash('sha256').update(binary).digest('hex');
  async function exchange(payload, expected) {
    const reply = next('message');
    socket.send(payload);
    const [data] = await reply;
    assert.deepEqual(JSON.parse(data.toString()), expected);
  }
  async function bothKinds() {
    await exchange('"'.repeat(messageBytes), { kind: 'text', bytes: messageBytes, valid: true });
    await exchange(binary, { kind: 'binary', bytes: messageBytes, sha256 });
  }
  try {
    await next('open');
    for (const node of cluster.nodes) {
      const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
      const executions = logs.split('\n').filter(line => line.startsWith('[execution] '))
        .map(line => JSON.parse(line.slice('[execution] '.length)))
        .filter(row => row.target === `${tenant.name}/${worker}@v1`);
      assert.equal(executions.some(row => row.kind === 'ingress'), node === execution,
        `ordinary execution placement on ${node}`);
      assert.equal(executions.some(row => row.kind === 'durable'), node === home,
        `Durable Object placement on ${node}`);
    }
    assert.equal((await cluster.state(home)).webSockets.parked, 0, 'the active home is held');
    console.log(`Maximum-message ${route}: text and binary to active home`);
    await bothKinds();
    await setParkedHomeHold(url, false, cluster.signal);
    await eventually('the same socket is parked at its home', async () => {
      assert.equal((await cluster.state(home)).webSockets.parked, 1);
    });
    console.log(`Maximum-message ${route}: text and binary after parking`);
    await bothKinds();
    const closed = next('close');
    socket.close(1000, 'maximum messages delivered');
    const [code, reason] = await closed;
    assert.deepEqual([code, reason.toString()], [1000, 'maximum messages delivered']);
    assert.equal(received, 4);
  } finally {
    socket.terminate();
  }
}
