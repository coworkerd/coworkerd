// The object store is unreachable for longer than the membership lease. Every
// node loses its lease and registers a new epoch in the same process. A shard
// whose latest term is its owner's own unreleased term from the old epoch must
// then serve again through every node, without a restart, with the value
// written before the outage. With `pause: 'owner'` only the owner node is
// paused: it alone returns in place, after a successor took the shard over.
// On a single node the owner's term has no partners. With `webSocket` a
// client holds a hibernating WebSocket to the object across the pause.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { setTimeout as delay } from 'node:timers/promises';
import { durableAnswer, eventually, json, notReady, request, waitForDurableMembership } from './cluster.mjs';
import { ownership, transition } from './ownership-chain.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

export const shortLeaseMembership = { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 };
// Node defaults: docs/guide/install.md.
const defaultMembership = { ttlSeconds: 15, livenessGraceMs: 10000 };

export async function storePauseLeaseReturn(cluster, membership = defaultMembership,
  { pause = 'storage', webSocket = false } = {}) {
  // Twice the time after which a member is removed: every lease has run out.
  const pauseMs = 2 * (membership.ttlSeconds * 1000 + membership.livenessGraceMs);
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('store-pause-lease-return');
  await cluster.deploy(tenant, 'keeper', `
    import { DurableObject } from 'cloudflare:workers';
    export class Keeper extends DurableObject {
      async fetch(request) {
        if (request.headers.get('upgrade') === 'websocket') {
          const [client, socket] = Object.values(new WebSocketPair());
          this.ctx.acceptWebSocket(socket);
          return new Response(null, { status: 101, webSocket: client });
        }
        const url = new URL(request.url);
        if (url.pathname.endsWith('/put')) await this.ctx.storage.put('v', url.searchParams.get('v'));
        return Response.json({ v: await this.ctx.storage.get('v') ?? null });
      }
      async webSocketMessage(socket, data) {
        socket.send(JSON.stringify({ echo: data, v: await this.ctx.storage.get('v') ?? null }));
      }
    }
    export default {
      fetch(request, env) { return env.KEEPER.getByName('one').fetch(request); }
    };
  `, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Keeper'] }],
    durable_objects: { bindings: [{ name: 'KEEPER', class_name: 'Keeper' }] } } });
  const path = `/${tenant.name}/keeper`;
  const namespace = () => cluster.api(`${tenant.path}/workers/keeper/namespaces/Keeper`, { token: tenant.token });
  const readAll = async (label, expected, waitingFor = []) => {
    for (const node of cluster.nodes) {
      const via = `${label} via ${node}`;
      const reply = await request(cluster.urls[node], path, { timeout: 8000 });
      const body = durableAnswer(reply, via, waitingFor);
      if (body?.v !== expected) {
        // Query the current term only for diagnostics. Never repeat the failed read.
        const view = await namespace().catch(() => null);
        const terms = view?.owners?.map(owner => `${owner.nodeId} term ${owner.epoch}`).join(', ');
        throw new Error(`${via}, ${terms || 'term unavailable'}: HTTP 200 ${reply.text}, expected ${expected}`);
      }
    }
  };

  const before = `before-${Date.now()}`;
  await eventually('the object accepts a write', async () => {
    const reply = await request(cluster.urls[cluster.nodes[0]], `${path}/put?v=${before}`);
    assert.equal(durableAnswer(reply, 'write before', ['DO_SHARD_WAITING', 'DO_RECOVERING']).v, before);
  }, { timeout: 60000 });
  await readAll('read before the outage', before);
  const { owners } = await namespace();
  if (owners?.length !== 1) throw new Error(`expected one shard owner, got ${JSON.stringify(owners)}`);
  const echo = async (label, expected) => {
    const url = new URL(path, cluster.urls[cluster.nodes[0]]);
    url.protocol = 'ws:';
    const ws = new WebSocket(url, { handshakeTimeout: 10000, perMessageDeflate: false });
    ws.on('error', () => {});
    const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]);
    await once(ws, 'open', { signal });
    const reply = once(ws, 'message', { signal });
    ws.send(label);
    const body = JSON.parse((await reply)[0].toString());
    if (body.echo !== label || body.v !== expected) throw new Error(`${label}: ${JSON.stringify(body)}`);
    return ws;
  };
  let held;
  let closed;
  if (webSocket) {
    held = await echo('before the outage', before);
    closed = once(held, 'close').then(([code]) => code);
    // The object hibernates; the node keeps the client's connection parked.
    await eventually('the WebSocket hibernates', async () => {
      const { webSockets } = await cluster.state(owners[0].nodeId);
      if (!(webSockets.parked >= 1)) notReady(`parked ${webSockets.parked}`);
    }, { timeout: 60000, interval: 1000 });
  }

  const target = pause === 'owner' ? owners[0].nodeId : 'storage';
  const since = new Date().toISOString();
  await cluster.compose(['pause', target]);
  try {
    await delay(pauseMs);
  } finally {
    await cluster.compose(['unpause', target]);
  }
  // The case only means something if the paused nodes lost their leases in place.
  for (const node of pause === 'owner' ? [target] : cluster.nodes) {
    await eventually(`${node} registers a new epoch in the same process`, async () => {
      const logs = await cluster.compose(['logs', '--no-color', '--since', since, node]);
      if (!logs.includes('"event":"re-registered"')) notReady('no re-registration yet');
    }, { timeout: 90000, interval: 1000 });
  }

  await eventually(`every node serves the object again after term ${owners[0].epoch}`, () =>
    readAll('read after the outage', before, ['DO_OWNER_EXPIRED', 'DO_SHARD_WAITING', 'DO_RECOVERING']),
  { timeout: 60000, interval: 2000 });
  // No node still waits for writers of an earlier registration.
  for (const node of cluster.nodes) {
    const { durableLog } = await cluster.state(node);
    if (durableLog.writersEnding !== null) throw new Error(`${node} still ends writers: ${JSON.stringify(durableLog.writersEnding)}`);
  }
  if (webSocket) {
    const code = await Promise.race([closed, delay(1000).then(() => 'open')]);
    console.log(`  the WebSocket held across the outage: ${code}`);
    if (held.readyState === WebSocket.OPEN) held.close();
    (await echo('after the outage', before)).close();
  }
  // Stays served, and accepts and replicates a new write.
  for (let round = 0; round < 3; ++round) {
    await delay(2000);
    await readAll(`read round ${round}`, before);
  }
  const after = `after-${Date.now()}`;
  const write = await request(cluster.urls[cluster.nodes.at(-1)], `${path}/put?v=${after}`, { timeout: 8000 });
  assert.equal(json(write, 200, 'write after').v, after);
  await readAll('read the new write', after);
  const view = await namespace();
  console.log(`  owner before ${JSON.stringify(owners[0])}, after ${JSON.stringify(view.owners)}`);
  const { chain } = await ownership(cluster, view.namespaceId, owners[0].shard);
  const solo = cluster.nodes.length === 1;
  const { old, end } = transition(chain, owners[0], solo ? 'continued' : 'taken');
  assert.equal(old.partners.length === 0, solo);
  if (pause === 'storage') {
    assert.equal(end.nodeId, old.nodeId);
    assert.ok(BigInt(end.nodeEpoch) > BigInt(old.nodeEpoch));
  }
}
