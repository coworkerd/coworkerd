// A tenant's record is one file, so every change to the tenant makes a new
// revision of it: a quota, another Worker's deployment, a secret, a database.
// Work of a Worker that is already running must go on reaching the Worker's
// own Durable Objects through such a change: a WebSocket the Worker holds
// (one request that lasts) and an object that holds one and calls another
// object, through every ingress. Only a change to what these objects are made
// of ends that; the Worker's own next version stands for those here.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

const caller = version => `
  import { DurableObject } from 'cloudflare:workers';
  const call = async env => {
    try { return await env.OBJECTS.getByName('target').ping(); }
    catch (error) { return 'refused: ' + String(error?.message ?? error).slice(0, 200); }
  };
  const held = reply => {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', async () => server.send(await reply()));
    return new Response(null, { status: 101, webSocket: client });
  };
  export class Target extends DurableObject {
    ping() { return 'pong ${version}'; }
    fetch() { return held(() => call(this.env)); }
  }
  export default {
    async fetch(request, env) {
      if (request.headers.get('upgrade') !== 'websocket') return new Response(await call(env));
      return new URL(request.url).searchParams.has('object')
        ? env.OBJECTS.getByName('holder').fetch(request) : held(() => call(env));
    }
  };
`;
const neighbor = version => `export default { fetch() { return new Response('neighbor ${version}'); } };`;

export async function runningCalls(cluster) {
  const tenant = await cluster.tenant('running-calls');
  const wrangler = { migrations: [{ tag: 'v1', new_sqlite_classes: ['Target'] }],
    durable_objects: { bindings: [{ name: 'OBJECTS', class_name: 'Target' }] } };
  await cluster.deploy(tenant, 'neighbor', neighbor('v1'));
  await cluster.deploy(tenant, 'caller', caller('v1'), { wrangler });
  const path = `/${tenant.name}/caller`;
  const serves = version => eventually(`new requests reach ${version} through every ingress`, async () => {
    for (const node of cluster.nodes)
      assert.deepEqual(await request(cluster.urls[node], path), { status: 200, text: `pong ${version}` }, node);
  });
  await serves('v1');

  const open = async (node, holder) => {
    const url = new URL(path + (holder === 'object' ? '?object' : ''), cluster.urls[node]);
    url.protocol = 'ws:';
    const socket = new WebSocket(url);
    await once(socket, 'open', { signal: AbortSignal.timeout(10000) });
    return { name: `the socket held by the ${holder} through ${node}`, holder, socket };
  };
  const ask = async ({ socket }) => {
    const reply = once(socket, 'message', { signal: AbortSignal.timeout(10000) });
    socket.send('call');
    return String((await reply)[0]);
  };
  const running = [];
  try {
    for (const node of cluster.nodes) running.push(await open(node, 'Worker'), await open(node, 'object'));
    for (const work of running) assert.equal(await ask(work), 'pong v1', work.name);

    const changes = {
      'a quota of the tenant': async () =>
        (await cluster.api(tenant.path, { method: 'PATCH', body: { quotas: { logLinesPerSecond: 101 } } })).change,
      'a deployment of another Worker': () => cluster.deploy(tenant, 'neighbor', neighbor('v2'), { version: 'v2' }),
      'a secret of another Worker': async () => {
        const answer = await fetch(`${cluster.urls.apiserver}${tenant.path}/workers/neighbor/secrets/ONLY_THE_NEIGHBORS`, {
          method: 'PUT', headers: { authorization: `Bearer ${tenant.token}`, 'content-type': 'application/octet-stream' },
          body: 'a value for the test', signal: AbortSignal.timeout(10000),
        });
        assert.equal(answer.status, 200, await answer.clone().text());
        return (await answer.json()).change;
      },
      'a new database': async () =>
        (await cluster.api(`${tenant.path}/databases/unrelated`, { method: 'POST', token: tenant.token })).change,
    };
    for (const [name, change] of Object.entries(changes)) {
      // Every node has read the new revision before the running work calls again.
      await cluster.waitForChange(tenant.path, await change());
      for (let round = 0; round < 3; ++round) {
        for (const work of running) assert.equal(await ask(work), 'pong v1', `${work.name} after ${name}`);
        await delay(500);
      }
    }
    await serves('v1');

    // The Worker's own next version changes what its objects are made of. What was admitted
    // with the version before stays refused, and new requests run the new one.
    await cluster.waitForChange(tenant.path, await cluster.deploy(tenant, 'caller', caller('v2'), { wrangler, version: 'v2' }));
    await serves('v2');
    for (const work of running.filter(work => work.holder === 'Worker'))
      assert.match(await ask(work), /^refused: .*DO_NAMESPACE_UNAVAILABLE/, `${work.name} after the Worker's own next version`);
  } finally {
    for (const { socket } of running) socket.terminate();
  }
}
