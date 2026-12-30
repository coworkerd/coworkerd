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

// What a new event of an object may spend is the tenant's as it is now, through every ingress,
// also when the call that makes the event is older than the tenant's last change of its
// defaults: lowered, raised and restored. A limit the Worker sets itself stays as it is.
const spender = `
  import { DurableObject } from 'cloudflare:workers';
  export class Counter extends DurableObject {
    async fetch(request) {
      const mode = new URL(request.url).pathname;
      if (mode === '/leaf') return new Response('ok');
      let done = 0;
      while (done < 3) {
        if (mode === '/query') {
          try {
            if (await this.env.DB.prepare('SELECT 1 AS n').first('n') !== 1) throw new Error('unexpected SQL result');
          } catch (error) {
            if (!String(error.message).includes('D1_QUERY_BUDGET_EXHAUSTED')) throw error;
            return new Response(done + ' D1_QUERY_BUDGET_EXHAUSTED');
          }
        } else {
          const reply = await this.env.COUNTERS.getByName('leaf').fetch('https://object.test/leaf');
          if (!reply.ok) return new Response(done + ' ' + reply.status + ' ' + (await reply.json()).code);
          await reply.text();
        }
        ++done;
      }
      return new Response(done + ' ok');
    }
  }
  export default {
    async fetch(request, env) {
      const run = async mode => {
        const reply = await env.COUNTERS.getByName('root').fetch('https://object.test/' + mode);
        return reply.ok ? reply.text() : 'outer ' + reply.status + ' ' + (await reply.json()).code;
      };
      if (request.headers.get('upgrade') !== 'websocket')
        return new Response(await run(new URL(request.url).searchParams.get('mode')));
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('message', async event => {
        try { server.send(await run(event.data)); } catch (error) { server.send('threw: ' + String(error?.message ?? error)); }
      });
      return new Response(null, { status: 101, webSocket: client });
    }
  };
`;

export async function runningCallsBudget(cluster) {
  const spent = n => `${n} 429 SUBREQUEST_BUDGET_EXHAUSTED`, queried = n => `${n} D1_QUERY_BUDGET_EXHAUSTED`;
  const check = async (name, own, steps) => {
    const tenant = await cluster.tenant(name);
    const path = `/${tenant.name}/worker`;
    const limits = async (subrequests, d1Queries) => {
      const { change } = await cluster.api(tenant.path, { method: 'PATCH', body: { defaultLimits: { subrequests, d1Queries } } });
      await cluster.waitForChange(tenant.path, change);
    };
    await limits(5, 5);
    await cluster.waitForChange(tenant.path,
      (await cluster.api(`${tenant.path}/databases/orders`, { method: 'POST', token: tenant.token })).change);
    await cluster.deploy(tenant, 'worker', spender, { wrangler: {
      ...(own ? { limits: { subrequests: own } } : {}),
      migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }],
      durable_objects: { bindings: [{ name: 'COUNTERS', class_name: 'Counter' }] },
      d1_databases: [{ binding: 'DB', database_name: 'orders' }],
    } });
    await eventually(`${name}: new requests are served through every ingress`, async () => {
      for (const node of cluster.nodes)
        assert.equal((await request(cluster.urls[node], `${path}?mode=leaf`)).status, 200, node);
    });
    const sockets = new Map();
    // One event at a time, so that two never share the object's turn.
    const sample = async (stage, mode, expected) => {
      for (const [node, socket] of sockets) {
        const reply = once(socket, 'message', { signal: AbortSignal.timeout(15000) });
        socket.send(mode);
        assert.equal(String((await reply)[0]), expected, `${name}, ${stage}: ${mode} from the socket that was open, through ${node}`);
        assert.deepEqual(await request(cluster.urls[node], `${path}?mode=${mode}`, { timeout: 15000 }),
          { status: 200, text: expected }, `${name}, ${stage}: ${mode} from a new request, through ${node}`);
      }
    };
    try {
      for (const node of cluster.nodes) {
        const url = new URL(path, cluster.urls[node]);
        url.protocol = 'ws:';
        const socket = new WebSocket(url);
        sockets.set(node, socket);
        await once(socket, 'open', { signal: AbortSignal.timeout(12000) });
      }
      for (const [stage, change, expected] of steps) {
        if (change) await limits(...change);
        for (let round = 0; round < (change ? 2 : 1); ++round)
          for (const [mode, text] of Object.entries(expected)) await sample(stage, mode, text);
      }
    } finally {
      for (const socket of sockets.values()) socket.terminate();
    }
  };
  await check('event-budget', 0, [
    ['as deployed', null, { child: '3 ok', query: '3 ok' }],
    ['subrequests lowered', [1, 5], { child: spent(1) }],
    ['subrequests raised, D1 queries lowered', [5, 1], { child: '3 ok', query: queried(1) }],
    ['restored', [5, 5], { child: '3 ok', query: '3 ok' }],
  ]);
  // The Worker's own limit of two stays, whatever the tenant's default becomes. The D1 default has
  // no such override: its second query ends on the D1 allowance while one subrequest is left.
  await check('event-budget-own', 2, [
    ['as deployed', null, { child: spent(2) }],
    ['the default lowered', [1, 5], { child: spent(2) }],
    ['the default raised, D1 queries lowered', [9, 1], { child: spent(2), query: queried(1) }],
  ]);
}
