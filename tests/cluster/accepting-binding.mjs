import assert from 'node:assert/strict';
import { eventually } from './cluster.mjs';

// Observe actual native preparation receipts for the child, not just the
// ingress header. Two sequential calls also catch a child ending its parent
// lease. RPC keeps a returned capability across another completed Binding.
export async function acceptingBinding(cluster, rpc = false) {
  const node = cluster.nodes[0];
  const tenant = await cluster.tenant('accepting-binding');
  const child = `${tenant.name}/child`;
  const parent = `${tenant.name}/parent`;
  await cluster.deploy(tenant, 'child', `
    import { WorkerEntrypoint, RpcTarget } from 'cloudflare:workers';
    class Held extends RpcTarget {
      constructor(value) { super(); this.value = value; }
      read() { return this.value + ':retained'; }
    }
    export default class extends WorkerEntrypoint {
      async fetch(request) { return new Response(await request.text()); }
      echo(value) { return value; }
      hold(value) { return new Held(value); }
    }
  `);
  await cluster.deploy(tenant, 'parent', `export default { async fetch(request, env) {
    if (new URL(request.url).pathname.endsWith('/ready')) return new Response('ready');
    const value = await request.text();
    if (${rpc}) {
      const held = await env.CHILD.hold(value);
      try {
        const middle = await env.CHILD.echo('middle');
        await new Promise(resolve => setTimeout(resolve, 25));
        return new Response(await held.read() + '|' + middle);
      } finally { held[Symbol.dispose](); }
    }
    const first = await env.CHILD.fetch('https://binding.test/', { method: 'POST', body: value });
    const result = await first.text();
    await new Promise(resolve => setTimeout(resolve, 25));
    const second = await env.CHILD.fetch('https://binding.test/', { method: 'POST', body: 'second' });
    return new Response(result + '|' + await second.text());
  } };`, { wrangler: { services: [{ binding: 'CHILD', service: 'child' }] } });
  const url = cluster.urls[node] + '/' + parent;
  await eventually('Binding parent route is published', async () => {
    const response = await fetch(url + '/ready', { signal: cluster.signal });
    assert.equal(response.status, 200); assert.equal(await response.text(), 'ready');
  });
  const seen = new Set();
  for (let round = 0; round < 32 && (round < 4 || seen.size < 2); ++round) {
    const before = (await cluster.state(node)).executions.reduce((n, row) => Math.max(n, row.sequence), 0);
    const value = `binding-${round}-` + 'payload'.repeat(8192);
    const response = await fetch(url, { method: 'POST', body: value, headers: { connection: 'close' },
      signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
    assert.equal(response.status, 200, await response.clone().text());
    const loop = Number(response.headers.get('x-coworkerd-forwarding-loop'));
    assert.ok(loop === 0 || loop === 1);
    assert.equal(await response.text(), rpc ? value + ':retained|middle' : value + '|second');
    await eventually('both child invocations retain their delivering node owner', async () => {
      const state = await cluster.state(node);
      const rows = state.executions.filter(row => row.sequence > before && row.target === `${child}@v1`);
      assert.equal(rows.length, 2, JSON.stringify(rows));
      for (const row of rows) {
        assert.equal(row.openAttempts?.length, 1, JSON.stringify(row));
        assert.equal(row.openAttempts[0].outcome, 'prepared', JSON.stringify(row));
        assert.equal(row.openAttempts[0].nodeOwner, loop + 1, JSON.stringify(row));
        assert.equal(row.dispatched, true, JSON.stringify(row));
        if (rpc) {
          // The state API emits httpStatus/resultUncertain only for HTTP.
          assert.equal(row.httpStatus, undefined, JSON.stringify(row));
        } else {
          assert.equal(row.httpStatus, 200, JSON.stringify(row));
          assert.equal(row.resultUncertain, false);
        }
      }
      assert.equal(state.placement.inFlight.roots, 0);
      assert.equal(state.drain.inFlightNow.ingress, 0);
    });
    seen.add(loop);
  }
  assert.equal(seen.size, 2, `Binding owners exercised: ${[...seen]}`);
}

// Actual D1 Binding and object stub calls, distinguished from management SQL.
// Each native receipt must name the loop that delivered its parent event.
export async function acceptingDurableBinding(cluster) {
  const node = cluster.nodes[0];
  const tenant = await cluster.tenant('accepting-durable-binding');
  await cluster.api(`${tenant.path}/databases/binding-db`, { method: 'POST', token: tenant.token });
  await cluster.deploy(tenant, 'parent', `
    import { DurableObject } from 'cloudflare:workers';
    export class Counter extends DurableObject {
      async fetch() {
        const next = (await this.ctx.storage.get('count') ?? 0) + 1;
        await this.ctx.storage.put('count', next);
        return new Response(String(next));
      }
    }
    export default { async fetch(request, env) {
      const path = new URL(request.url).pathname;
      if (path.endsWith('/ready')) return new Response('ready');
      const stub = env.OBJECT.getByName(path);
      const first = await (await stub.fetch('https://object.test/')).text();
      const a = await env.DB.prepare('SELECT 41 AS value').first('value');
      await new Promise(resolve => setTimeout(resolve, 25));
      const second = await (await stub.fetch('https://object.test/')).text();
      const b = await env.DB.prepare('SELECT 42 AS value').first('value');
      return Response.json({ first, second, a, b });
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'Counter' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }],
    d1_databases: [{ binding: 'DB', database_name: 'binding-db' }],
  } });
  const url = `${cluster.urls[node]}/${tenant.name}/parent`;
  await eventually('Durable Binding parent is published', async () => {
    const response = await fetch(url + '/ready', { signal: cluster.signal });
    assert.equal(response.status, 200); assert.equal(await response.text(), 'ready');
  });
  const seen = new Set();
  for (let round = 0; round < 32 && (round < 4 || seen.size < 2); ++round) {
    const before = (await cluster.state(node)).executions.reduce((n, row) => Math.max(n, row.sequence), 0);
    const response = await fetch(url + '/object-' + round, { headers: { connection: 'close' },
      signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
    assert.equal(response.status, 200, await response.clone().text());
    const loop = Number(response.headers.get('x-coworkerd-forwarding-loop'));
    assert.ok(loop === 0 || loop === 1);
    assert.deepEqual(await response.json(), { first: '1', second: '2', a: 41, b: 42 });
    await eventually('stub and D1 native receipts use the delivering loop', async () => {
      const state = await cluster.state(node);
      const rows = state.executions.filter(row => row.sequence > before && row.kind === 'durable');
      assert.equal(rows.length, 4, JSON.stringify(rows));
      assert.equal(rows.filter(row => row.target.startsWith(`${tenant.name}/__databases@`)).length, 2);
      assert.equal(rows.filter(row => row.target === `${tenant.name}/parent@v1`).length, 2);
      for (const row of rows) {
        assert.equal(row.openAttempts?.length, 1, JSON.stringify(row));
        assert.equal(row.openAttempts[0].outcome, 'prepared', JSON.stringify(row));
        assert.equal(row.openAttempts[0].nodeOwner, loop + 1, JSON.stringify(row));
        assert.equal(row.dispatched, true, JSON.stringify(row));
        assert.equal(row.httpStatus, 200, JSON.stringify(row));
      }
      assert.equal(state.placement.inFlight.roots, 0);
      for (const entry of state.processes.entries) assert.equal(entry.admissionInFlight, 0);
    });
    seen.add(loop);
  }
  assert.equal(seen.size, 2, `Durable Binding owners exercised: ${[...seen]}`);
}

// An ordinary HTTP parent (on a receiving loop) initiates the upgrade itself.
// A public upgrade root uses CONTROL today and would not exercise this handoff.
export async function acceptingBindingUpgrade(cluster) {
  const node = cluster.nodes[0];
  const tenant = await cluster.tenant('accepting-binding-upgrade');
  await cluster.deploy(tenant, 'child', `export default { fetch(request) {
    if (new URL(request.url).pathname === '/plain') return new Response('plain-body', { status: 201 });
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', event => server.send('service:' + event.data));
    return new Response(null, { status: 101, webSocket: client });
  } };`);
  await cluster.deploy(tenant, 'parent', `
    import { DurableObject } from 'cloudflare:workers';
    export class Socket extends DurableObject {
      fetch(request) {
        const [client, server] = Object.values(new WebSocketPair());
        if (new URL(request.url).pathname === '/hibernate') this.ctx.acceptWebSocket(server);
        else {
          server.accept();
          server.addEventListener('message', event => server.send('object:' + event.data));
        }
        return new Response(null, { status: 101, webSocket: client });
      }
      webSocketMessage(socket, message) { socket.send('hibernate:' + message); }
      webSocketClose(socket, code, reason) { socket.close(code, reason); }
    }
    export default { async fetch(request, env) {
      const mode = new URL(request.url).pathname.split('/').at(-1);
      if (mode === 'ready') return new Response('ready');
      const target = mode === 'service' || mode === 'plain' ? env.CHILD : env.OBJECT.getByName(mode);
      const answer = await target.fetch('https://upgrade.test/' + mode, { headers: { Upgrade: 'websocket' } });
      if (mode === 'plain') return Response.json({ status: answer.status, text: await answer.text() });
      const socket = answer.webSocket;
      socket.accept();
      let timeout;
      try {
        const text = await new Promise((resolve, reject) => {
          timeout = setTimeout(() => reject(new Error('Binding echo timed out')), 5000);
          socket.addEventListener('message', event => resolve(event.data), { once: true });
          socket.addEventListener('error', () => reject(new Error('Binding socket failed')), { once: true });
          socket.send('one-message');
        });
        return Response.json({ status: answer.status, text });
      } finally { clearTimeout(timeout); socket.close(1000, 'done'); }
    } };
  `, { wrangler: {
    services: [{ binding: 'CHILD', service: 'child' }],
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'Socket' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Socket'] }],
  } });
  const url = `${cluster.urls[node]}/${tenant.name}/parent`;
  await eventually('upgrade parent is published', async () => {
    const reply = await fetch(url + '/ready', { signal: cluster.signal });
    assert.equal(reply.status, 200); assert.equal(await reply.text(), 'ready');
  });
  for (const mode of ['service', 'object', 'hibernate', 'plain']) {
    const seen = new Set();
    for (let round = 0; round < 32 && seen.size < 2; ++round) {
      const before = (await cluster.state(node)).executions.reduce((n, row) => Math.max(n, row.sequence), 0);
      const response = await fetch(url + '/' + mode, { headers: { connection: 'close' },
        signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
      assert.equal(response.status, 200, await response.clone().text());
      const loop = Number(response.headers.get('x-coworkerd-forwarding-loop'));
      assert.ok(loop === 0 || loop === 1);
      assert.deepEqual(await response.json(), { status: mode === 'plain' ? 201 : 101,
        text: mode === 'plain' ? 'plain-body' : mode + ':one-message' });
      await eventually('the upgrade reuses one prepared Binding execution', async () => {
        const state = await cluster.state(node);
        const parent = state.executions.find(row => row.sequence > before && row.kind === 'ingress');
        assert.ok(parent);
        const rows = state.executions.filter(row => row.sequence > before && row.parentInvocationId === parent.invocationId);
        assert.equal(rows.length, 1, JSON.stringify(rows));
        const [row] = rows;
        assert.equal(row.openAttempts?.length, 1, JSON.stringify(row));
        assert.equal(row.openAttempts[0].outcome, 'prepared', JSON.stringify(row));
        assert.equal(row.openAttempts[0].nodeOwner, loop + 1, JSON.stringify(row));
        assert.equal(row.dispatched, true, JSON.stringify(row));
        assert.equal(row.httpStatus, mode === 'plain' ? 201 : 101, JSON.stringify(row));
        for (const entry of state.processes.entries) assert.equal(entry.admissionInFlight, 0);
      });
      seen.add(loop);
    }
    assert.equal(seen.size, 2, `${mode} upgrade receiving owners: ${[...seen]}`);
  }
}
