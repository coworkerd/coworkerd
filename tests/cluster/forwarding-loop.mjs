import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { eventually, json, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

export async function forwardingLoopWebSocket(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('forwarding-loop-socket');
  await cluster.deploy(tenant, 'socket', `export default { fetch(request) {
    if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response('ready');
    const pair = new WebSocketPair();
    pair[1].accept();
    pair[1].addEventListener('message', ({ data }) => {
      pair[1].send(data);
      pair[1].close(1000, 'done');
    });
    return new Response(null, { status: 101, webSocket: pair[0] });
  } };`);
  const path = '/' + tenant.name + '/socket';
  await eventually('the socket Worker is ready', async () => {
    assert.deepEqual(await request(cluster.urls[node], path), { status: 200, text: 'ready' });
  });

  const url = new URL(path, cluster.urls[node]);
  url.protocol = 'ws:';
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(12000)]);
  const socket = new WebSocket(url);
  try {
    const [[response]] = await Promise.all([once(socket, 'upgrade', { signal }), once(socket, 'open', { signal })]);
    assert.match(response.headers['x-coworkerd-forwarding-loop'], /^[01]$/);
    const message = once(socket, 'message', { signal });
    const close = once(socket, 'close', { signal });
    socket.send('on the accepted connection');
    const [[payload], [code, reason]] = await Promise.all([message, close]);
    assert.equal(payload.toString(), 'on the accepted connection');
    assert.equal(code, 1000);
    assert.equal(reason.toString(), 'done');
    await eventually('the socket returns to the node-wide admission budget', async () => {
      assert.equal((await cluster.state(node)).webSockets.inUse, 0);
    });
  } finally {
    socket.terminate();
  }
}

// Forwarded Worker A has no background work of its own and calls Service B,
// which registers a 2-second ctx.waitUntil() write. The write must still land
// after A finishes and releases its runtime lease capability, both with
// COWORKERD_FORWARDING_LOOPS_FOR_TEST=0 and =2.
export async function forwardedChildWaitUntil(cluster, loops) {
  const tenant = await cluster.tenant(`fwd-child-wait-${loops}`);
  await cluster.deploy(tenant, 'service-b', `
    import { DurableObject } from 'cloudflare:workers';
    export class DrainMarkers extends DurableObject {
      async fetch(request) {
        const key = new URL(request.url).pathname.slice(1);
        if (request.method === 'PUT') {
          await this.ctx.storage.put(key, Date.now());
          return new Response(null, { status: 204 });
        }
        return Response.json(Object.fromEntries(await this.ctx.storage.list()));
      }
    }
    export default {
      async fetch(request, env, ctx) {
        const path = new URL(request.url).pathname.split('/').at(-1);
        const ledger = env.DRAIN_MARKERS.getByName('forwarded-child');
        if (path === 'markers') return ledger.fetch('https://object.test/');
        if (path === 'start') {
          ctx.waitUntil((async () => {
            await scheduler.wait(2000);
            const put = await ledger.fetch('https://object.test/done', { method: 'PUT' });
            if (put.status !== 204) throw new Error('marker write failed: ' + put.status);
          })());
          return new Response('child-started');
        }
        return new Response('service-b-ready');
      },
    };
  `, {
    wrangler: {
      durable_objects: { bindings: [{ name: 'DRAIN_MARKERS', class_name: 'DrainMarkers' }] },
      migrations: [{ tag: 'v1', new_sqlite_classes: ['DrainMarkers'] }],
    },
  });
  await cluster.deploy(tenant, 'worker-a', `
    export default {
      async fetch(request, env) {
        const path = new URL(request.url).pathname.split('/').at(-1);
        if (path === 'where') return Response.json({ execNode: request.cf.nodeId });
        if (path === 'run') {
          const child = await env.SERVICE_B.fetch('https://service.test/start', { method: 'POST' });
          if (!child.ok) return new Response('child failed: ' + child.status, { status: 502 });
          return Response.json({ execNode: request.cf.nodeId, child: await child.text() });
        }
        return new Response('worker-a-ready');
      },
    };
  `, {
    wrangler: {
      services: [{ binding: 'SERVICE_B', service: 'service-b' }],
    },
  });

  const aPath = `/${tenant.name}/worker-a`;
  const bPath = `/${tenant.name}/service-b`;
  let home = null;
  await eventually('both workers are applied on all nodes', async () => {
    const status = await cluster.api('/v1/status');
    for (const node of cluster.nodes) {
      const state = await cluster.state(node);
      assert.equal(String(state.storage.appliedTenantsRevision), String(status.storage.tenantsRevision));
    }
    const probe = json(await request(cluster.urls[cluster.nodes[0]], `${aPath}/where`), 200, 'locate worker-a home');
    home = probe.execNode;
    assert.ok(cluster.nodes.includes(home), `unexpected home node: ${home}`);
  });

  const ingress = cluster.nodes.find(node => node !== home);
  assert.ok(ingress, 'cluster needs a non-home node to forward worker-a');

  const response = await fetch(`${cluster.urls[ingress]}${aPath}/run`, {
    headers: { connection: 'close' },
    signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15_000)]),
  });
  assert.equal(response.status, 200);
  if (loops > 0) {
    const loopHeader = response.headers.get('x-coworkerd-forwarding-loop');
    assert.match(loopHeader ?? '', new RegExp(`^[0-${loops - 1}]$`));
  }
  const body = await response.json();
  assert.equal(body.execNode, home, `worker-a must be forwarded from ${ingress} to ${home}`);
  assert.equal(body.child, 'child-started');
  if (loops > 0) {
    const [homeState, ingressState] = await Promise.all([cluster.state(home), cluster.state(ingress)]);
    assert.ok(homeState.processes.invocationDescriptors.peerInbound >= 1,
      `${home} must hold an inbound peer session: ${JSON.stringify(homeState.processes.invocationDescriptors)}`);
    assert.ok(homeState.peerInbound.activeSessions >= 1,
      `${home} must report an active inbound peer session: ${JSON.stringify(homeState.peerInbound)}`);
    assert.ok(homeState.peerInbound.nativeGrants >= 1,
      `${home} must deliver the forwarded request grant to a loop: ${JSON.stringify(homeState.peerInbound)}`);
    assert.equal(homeState.peerInbound.legacyFallbacks, 0,
      `${home} must not take CONTROL LEGACY for forwarded worker-a: ${JSON.stringify(homeState.peerInbound)}`);
    assert.ok(ingressState.processes.invocationDescriptors.peerOutbound >= 1,
      `${ingress} must hold an outbound loop peer session: ${JSON.stringify(ingressState.processes.invocationDescriptors)}`);
  }

  await eventually('service-b waitUntil write arrives after two seconds', async () => {
    const markers = json(await request(cluster.urls[ingress], `${bPath}/markers`), 200, 'read DrainMarkers');
    assert.equal(typeof markers.done, 'number', `expected done marker, got ${JSON.stringify(markers)}`);
  }, { timeout: 10_000, interval: 250 });
}
