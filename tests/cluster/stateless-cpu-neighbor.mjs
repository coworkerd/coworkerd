import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';

import { eventually, json, request } from './cluster.mjs';

export async function statelessCpuNeighbor(cluster) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const [node] = cluster.nodes;
  const ingress = cluster.urls[node];
  const tenant = await cluster.tenant('stateless-turn');
  const path = '/' + tenant.name + '/worker';
  await cluster.deploy(tenant, 'worker', `
    let lastTurn = 'open';
    export default { fetch(request) {
      if (new URL(request.url).searchParams.has('compute')) {
        return Promise.resolve().then(() => {
          lastTurn = 'compute';
          let value = 0.5;
          for (let i = 0; i < 6_000_000; ++i) value = Math.sin(value + i);
          return new Response(String(value));
        });
      }
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') {
        return new Response(lastTurn);
      }
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('message', () => server.send(lastTurn));
      server.addEventListener('close', event => server.close(event.code, event.reason));
      return new Response(null, { status: 101, webSocket: client });
    } };
  `);
  const neighborPath = '/' + tenant.name + '/neighbor';
  await cluster.deploy(tenant, 'neighbor', 'export default { fetch() { return new Response("neighbor"); } };');
  assert.deepEqual(await request(ingress, neighborPath), { status: 200, text: 'neighbor' });
  await cluster.api(`${tenant.path}/workers/worker`, {
    token: tenant.token, method: 'PATCH', body: { limits: { cpuMs: 30 } },
  });
  await eventually('the stateless budget is applied', async () => {
    const state = await cluster.state(node);
    const limits = state.tenants.tenants[tenant.name]?.workerLimits ?? [];
    assert.equal(limits.find(row => row.workerId === tenant.name + '/worker')?.applied?.cpuMs, 30);
  });

  const url = new URL(path, ingress);
  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  socket.on('error', () => {});
  const resting = [];
  const event = name => once(socket, name, { signal: AbortSignal.timeout(5000) });
  const read = async () => {
    const echoed = event('message');
    socket.send('read');
    return (await echoed)[0].toString();
  };
  try {
    await event('open');
    assert.equal(await read(), 'open');
    for (let i = 0; i < 5; ++i) {
      const idle = new WebSocket(url);
      idle.on('error', () => {});
      resting.push(idle);
      await once(idle, 'open', { signal: AbortSignal.timeout(5000) });
    }
    await eventually('six idle WebSockets share one owner', async () => {
      const state = await cluster.state(node);
      const ordinary = state.processes.entries.find(child => child.processClass === 'ordinary');
      const copies = ordinary.lifecycle.residentWorkers.filter(copy =>
        copy.workerId === tenant.name + '/worker' && copy.active > 0);
      assert.equal(copies.length, 1);
      assert.equal(copies[0].active, 6);
      const owners = ordinary.lifecycle.copyOwners.filter(owner => owner.instance === copies[0].instance);
      assert.equal(owners.length, 1);
      assert.equal(owners[0].inFlight, 6);
    }, { timeout: 4000, interval: 50 });
    const compute = request(ingress, path + '?compute');
    const neighborAt = performance.now();
    assert.deepEqual(await request(ingress, neighborPath), { status: 200, text: 'neighbor' });
    console.log('independent neighbor elapsed ms', performance.now() - neighborAt);
    const limited = await compute;
    assert.equal(json(limited, 503, 'bounded stateless compute').code, 'CPU_LIMIT_EXCEEDED');
    // The socket has its own IoContext and no shared promise. The module
    // variable proves the surviving invocation used the very same isolate.
    assert.equal(await read(), 'compute');
    const closed = event('close');
    socket.close(1000);
    assert.equal((await closed)[0], 1000);
  } finally {
    for (const idle of resting) idle.terminate();
    socket.terminate();
  }
}
