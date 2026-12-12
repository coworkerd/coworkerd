import assert from 'node:assert/strict';
import { eventually } from './cluster.mjs';
import { setTimeout as delay } from 'node:timers/promises';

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
        if (new URL(request.url).pathname === '/plain-object') return new Response('plain-body', { status: 201 });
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
      if (mode === 'plain' || mode === 'plain-object') {
        const text = JSON.stringify({ status: answer.status, text: await answer.text() });
        if (mode === 'plain') return new Response(text);
        return new Response(new ReadableStream({ async start(controller) {
          controller.enqueue(new TextEncoder().encode(text));
          await scheduler.wait(5000);
          controller.close();
        } }));
      }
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
  for (const mode of ['service', 'object', 'hibernate', 'plain', 'plain-object']) {
    const ordinary = mode.startsWith('plain');
    const seen = new Set();
    for (let round = 0; round < 32 && seen.size < 2; ++round) {
      const before = (await cluster.state(node)).executions.reduce((n, row) => Math.max(n, row.sequence), 0);
      const response = await fetch(url + '/' + mode, { headers: { connection: 'close' },
        signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
      assert.equal(response.status, 200);
      const loop = Number(response.headers.get('x-coworkerd-forwarding-loop'));
      assert.ok(loop === 0 || loop === 1);
      let answer;
      if (mode === 'plain-object') {
        const reader = response.body.getReader();
        const first = await reader.read();
        assert.equal(first.done, false);
        assert.deepEqual(JSON.parse(new TextDecoder().decode(first.value)), { status: 201, text: 'plain-body' });
        let finished = false;
        const tail = reader.read().then(value => { finished = true; return value; });
        await eventually('ordinary DO upgrade releases admission while its parent still streams', async () => {
          const state = await cluster.state(node);
          const child = state.executions.find(row => row.sequence > before && row.kind === 'durable');
          assert.ok(child && child.dispatched && child.openAttempts?.[0]?.outcome === 'prepared', JSON.stringify(child));
          const durable = state.processes.entries.filter(entry => entry.processClass === 'durable');
          assert.equal(durable.length, 1);
          assert.equal(durable[0].admissionInFlight, 0, JSON.stringify(durable[0]));
          assert.equal(finished, false, 'the parent response must remain open during the admission check');
        }, { timeout: 3000, interval: 50 });
        assert.equal((await tail).done, true);
        answer = JSON.parse(new TextDecoder().decode(first.value));
      } else answer = await response.json();
      assert.deepEqual(answer, { status: ordinary ? 201 : 101,
        text: ordinary ? 'plain-body' : mode + ':one-message' });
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
        assert.equal(row.httpStatus, ordinary ? 201 : 101, JSON.stringify(row));
        for (const entry of state.processes.entries) assert.equal(entry.admissionInFlight, 0);
      });
      seen.add(loop);
    }
    assert.equal(seen.size, 2, `${mode} upgrade receiving owners: ${[...seen]}`);
  }
}


// Compare the shared lease with CONTROL while preserving the kernel's separate
// 30-second ceiling after each child's own response.
export async function acceptingBindingTreeLease(cluster, loops = 2) {
  const node = cluster.nodes[0];
  const tenant = await cluster.tenant('accepting-binding-tree-lease');
  await cluster.deploy(tenant, 'child', `
    import { DurableObject } from 'cloudflare:workers';
    export class Ledger extends DurableObject {
      async fetch(request) {
        if (request.method === 'PUT') {
          await this.ctx.storage.put(new URL(request.url).pathname.slice(1) || 'done', Date.now());
          return new Response(null, { status: 204 });
        }
        return Response.json(Array.from((await this.ctx.storage.list()).keys()));
      }
    }
    export default { async fetch(request, env, ctx) {
      const path = new URL(request.url).pathname;
      const ledger = env.LEDGER.getByName('tree');
      if (path === '/check') return ledger.fetch('https://ledger.test/');
      if (path.startsWith('/pending')) {
        const markers = env.LEDGER.getByName('pending');
        if (path === '/pending-markers') return markers.fetch('https://ledger.test/');
        const record = async name => {
          const answer = await markers.fetch('https://ledger.test/' + name, { method: 'PUT' });
          if (answer.status !== 204) throw new Error('pending marker was refused');
        };
        await record('registered');
        ctx.waitUntil((async () => {
          await scheduler.wait(32000); await record('within');
          await scheduler.wait(6000); await record('after-tree');
        })());
        await scheduler.wait(12000); await record('answered');
        return new Response('late-child-response');
      }
      ctx.waitUntil((async () => {
        await scheduler.wait(2000);
        const answer = await ledger.fetch('https://ledger.test/', { method: 'PUT' });
        if (answer.status !== 204) throw new Error('background marker was refused');
      })());
      return new Response('child-response');
    } };
  `, { wrangler: { durable_objects: { bindings: [{ name: 'LEDGER', class_name: 'Ledger' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }] } });
  await cluster.deploy(tenant, 'parent', `export default { async fetch(request, env, ctx) {
    const path = new URL(request.url).pathname;
    if (new URL(request.url).pathname.endsWith('/ready')) return new Response('ready');
    if (path.endsWith('/markers')) return env.CHILD.fetch('https://child.test/pending-markers');
    if (path.endsWith('/leave')) {
      const child = env.CHILD.fetch('https://child.test/pending').then(answer => answer.text());
      ctx.waitUntil(child.then(() => {}));
      return new Response(new ReadableStream({ async start(controller) {
        controller.enqueue(new TextEncoder().encode('started'));
        const text = await child;
        controller.enqueue(new TextEncoder().encode(text));
        controller.close();
      } }));
    }
    const answer = await env.CHILD.fetch('https://child.test/start');
    if (await answer.text() !== 'child-response') throw new Error('child did not answer');
    return new Response(new ReadableStream({ async start(controller) {
      const encoder = new TextEncoder();
      controller.enqueue(encoder.encode('started\\n'));
      await scheduler.wait(5000);
      const markers = await env.CHILD.fetch('https://child.test/check');
      controller.enqueue(encoder.encode(await markers.text()));
      controller.close();
    } }));
  } };`, { wrangler: { services: [{ binding: 'CHILD', service: 'child' }] } });
  const url = cluster.urls[node] + '/' + tenant.name + '/parent';
  await eventually('tree-lease parent is published', async () => {
    assert.equal(await (await fetch(url + '/ready', { signal: cluster.signal })).text(), 'ready');
  });
  const before = (await cluster.state(node)).executions.reduce((n, row) => Math.max(n, row.sequence), 0);
  const start = performance.now();
  const response = await fetch(url, { headers: { connection: 'close' },
    signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(45000)]) });
  assert.equal(response.status, 200);
  const owner = loops ? Number(response.headers.get('x-coworkerd-forwarding-loop')) + 1 : 0;
  if (loops) assert.ok(owner === 1 || owner === 2);
  else assert.equal(response.headers.get('x-coworkerd-forwarding-loop'), null);
  assert.equal(await response.text(), 'started\n["done"]');
  assert.ok(performance.now() - start >= 5000);
  const state = await cluster.state(node);
  const child = state.executions.filter(row => row.sequence > before && row.kind === 'binding' &&
    row.target === tenant.name + '/child@v1');
  assert.equal(child.length, 2, JSON.stringify(child));
  for (const row of child) {
    assert.equal(row.openAttempts?.length, 1, JSON.stringify(row));
    assert.equal(row.openAttempts[0].nodeOwner, owner, JSON.stringify(row));
    assert.equal(row.openAttempts[0].outcome, 'prepared', JSON.stringify(row));
  }
  const controller = new AbortController();
  const leaving = await fetch(url + '/leave', {
    signal: AbortSignal.any([controller.signal, cluster.signal]), headers: { connection: 'close' },
  });
  assert.equal(leaving.status, 200);
  const reader = leaving.body.getReader();
  assert.equal(new TextDecoder().decode((await reader.read()).value), 'started');
  const markers = async () => {
    const response = await fetch(url + '/markers', { signal: cluster.signal });
    assert.equal(response.status, 200); return response.json();
  };
  await eventually('the pending child registered its background work', async () => {
    assert.deepEqual(await markers(), ['registered']);
  }, { timeout: 5000, interval: 100 });
  const registered = performance.now();
  await delay(4000, undefined, { signal: cluster.signal });
  controller.abort();
  await reader.cancel().catch(() => {});
  await eventually('child background work finishes inside the tree drain', async () => {
    assert.deepEqual(await markers(), ['answered', 'registered', 'within']);
  }, { timeout: 31000, interval: 200 });
  const wait = registered + 42000 - performance.now();
  if (wait > 0) await delay(wait, undefined, { signal: cluster.signal });
  assert.deepEqual(await markers(), ['answered', 'registered', 'within'],
    'the shared tree end cancels work that would still fit the child response ceiling');
  console.log(JSON.stringify({ forwardingLoops: loops, insideOwnCeiling: 'completed',
    clientDeparture: 'within marker completed; after-tree marker absent' }));

}
