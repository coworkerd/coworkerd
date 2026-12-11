import assert from 'node:assert/strict';
import {once} from 'node:events';
import {setTimeout as delay} from 'node:timers/promises';
import {eventually, request} from './cluster.mjs';

export async function heldSocketClose(cluster) {
  const tenant = await cluster.tenant('held-socket-close');
  const node = cluster.nodes[0];
  await cluster.deploy(tenant, 'leaf', `export default {fetch(request) {
    const path = new URL(request.url).pathname;
    console.log('leaf-executed:' + path);
    return new Response('leaf');
  }};`);
  await cluster.deploy(tenant, 'service', `
    import {WorkerEntrypoint} from 'cloudflare:workers';
    export default class extends WorkerEntrypoint {
      fetch(request) {
        console.log('binding-stream-started');
        const env = this.env;
        return new Response(new ReadableStream({
          async start(controller) {
            controller.enqueue(new TextEncoder().encode('binding-started'));
            await scheduler.wait(60_000);
            console.log('binding-producer-timer-ended');
            controller.close();
          },
          async cancel() {
            console.log('binding-stream-canceled');
            try {
              const response = await env.LEAF.fetch('https://leaf.test/after-close');
              console.log('closed-tree-probe:' + JSON.stringify({status: response.status, body: await response.text()}));
            } catch (error) {console.log('closed-tree-probe:' + JSON.stringify({error: error.message}));}
          },
        }), {headers: {'x-child-invocation': request.cf.invocationId}});
      }
    }
  `, {wrangler: {services: [{binding: 'LEAF', service: 'leaf'}]}});
  await cluster.deploy(tenant, 'caller', `
    import {DurableObject} from 'cloudflare:workers';
    export class Target extends DurableObject {
      fetch(request) {
        console.log('durable-stream-started');
        return new Response(new ReadableStream({
          async start(controller) {
            controller.enqueue(new TextEncoder().encode('durable-started'));
            await scheduler.wait(60_000);
            console.log('durable-producer-timer-ended');
            controller.close();
          },
          cancel() {console.log('durable-stream-canceled');},
        }), {headers: {'x-child-invocation': request.cf.invocationId}});
      }
    }
    export default {fetch(request, env) {
      if (request.headers.get('upgrade') !== 'websocket') return new Response('ready');
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('message', async () => {
        console.log('close-fixture-message');
        const calls = await Promise.all([
          env.SERVICE.fetch('https://service.test/pending').then(response => {
            console.log('binding-response-headers:' + response.status);
            return response;
          }),
          env.OBJECT.getByName('pending').fetch('https://object.test/pending').then(response => {
            console.log('durable-response-headers:' + response.status);
            return response;
          }),
        ]);
        const readers = calls.map(response => response.body.getReader());
        const chunks = await Promise.all(readers.map(async (reader, index) => {
          const first = await reader.read();
          console.log('close-fixture-first-chunk:' + index + ':' + first.value?.byteLength);
          return new TextDecoder().decode(first.value);
        }));
        server.send(JSON.stringify({root: request.cf.invocationId,
          children: calls.map(response => response.headers.get('x-child-invocation')), chunks}));
        await Promise.all(readers.map(async reader => {
          try {while (!(await reader.read()).done) {}} catch {}
        }));
      });
      return new Response(null, {status: 101, webSocket: client});
    }};
  `, {wrangler: {
    services: [{binding: 'SERVICE', service: 'service'}],
    durable_objects: {bindings: [{name: 'OBJECT', class_name: 'Target'}]},
    migrations: [{tag: 'v1', new_sqlite_classes: ['Target']}],
  }});
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(25_000)]);
  const url = new URL(`/${tenant.name}/caller`, cluster.urls[node]);
  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  let ready;
  try {
    await once(socket, 'open', {signal});
    console.log('Held socket close phase: open');
    const message = once(socket, 'message', {signal});
    socket.send('pending');
    ready = JSON.parse((await message)[0].data);
    console.log('Held socket close phase: ready ' + JSON.stringify(ready));
    assert.deepEqual(ready.chunks, ['binding-started', 'durable-started']);
    assert.equal(new Set(ready.children).size, 2);
    assert.ok(ready.root && ready.children.every(Boolean));
    await eventually('both child calls remain admitted before the client closes', async () => {
      const state = await cluster.state(node);
      assert.ok(ready.children.every(id => state.leases.some(lease => lease.invocationId === id)));
      assert.equal(state.processes.entries.reduce((sum, entry) => sum + entry.admissionInFlight, 0), 2);
    }, {timeout: 5000});
  } catch (error) {
    try {
      const state = await cluster.state(node);
      console.log('Held socket close failure state ' + JSON.stringify({
        leases: state.leases, inFlight: state.placement.inFlight,
        processes: state.processes.entries.map(({processId, admissionInFlight}) => ({processId, admissionInFlight})),
      }));
    } catch (diagnostic) {console.log('Held socket close state unavailable: ' + diagnostic.message);}
    throw error;
  } finally {
    console.log('Held socket close phase: closing');
    const closed = once(socket, 'close', {signal: AbortSignal.timeout(10_000)});
    socket.close(1000, 'cancel pending calls');
    await closed;
    console.log('Held socket close phase: closed');
  }
  const closedAt = performance.now();
  let remaining;
  try {
  await eventually('closing cancels both calls and returns all leases and admission', async () => {
    const state = await cluster.state(node);
    remaining = {leases: state.leases, inFlight: state.placement.inFlight,
      processes: state.processes.entries.map(({processId, admissionInFlight}) => ({processId, admissionInFlight}))};
    assert.equal(state.leases.length, 0, 'all invocation leases returned');
    for (const entry of state.processes.entries) assert.equal(entry.admissionInFlight, 0, entry.processId + ' admission');
    assert.equal(state.placement.inFlight.roots, 0, 'root calls returned');
    assert.equal(state.placement.inFlight.nested, 0, 'nested calls returned');
  }, {timeout: 5000, interval: 50});
  } catch (error) {
    console.log('Held socket post-close state ' + JSON.stringify(remaining));
    let previous = JSON.stringify(remaining);
    const observationEnds = closedAt + 70_000;
    while (performance.now() < observationEnds) {
      await delay(1000, undefined, {signal: cluster.signal});
      const state = await cluster.state(node);
      const snapshot = {leases: state.leases, inFlight: state.placement.inFlight,
        processes: state.processes.entries.map(({processId, admissionInFlight}) => ({processId, admissionInFlight}))};
      const text = JSON.stringify(snapshot);
      if (text !== previous) {
        console.log('Held socket delayed cleanup observation ' + JSON.stringify({
          elapsedMs: performance.now() - closedAt, state: snapshot,
        }));
        previous = text;
      }
      if (!state.leases.length) break;
    }
    // Preserve the original five-second failure after observing its lifetime.
    throw error;
  }
  const countersReturnedMs = performance.now() - closedAt;
  const lines = async worker => (await cluster.api(`${tenant.path}/workers/${worker}/logs`, {token: tenant.token})).lines;
  const probe = await eventually('the canceled child attempts and is refused new work in the closed tree', async () => {
    const text = JSON.stringify(await lines('service'));
    assert.match(text, /binding-stream-canceled/);
    const logs = await lines('service');
    const entry = logs.find(line => line.message?.startsWith('closed-tree-probe:'));
    assert.ok(entry, JSON.stringify(logs));
    const value = JSON.parse(entry.message.slice('closed-tree-probe:'.length));
    assert.equal(value.status, 410);
    assert.equal(JSON.parse(value.body).code, 'LEASE_EXPIRED');
    return value;
  }, {timeout: 5000});
  await eventually('the Durable Object response body was canceled', async () => {
    assert.match(JSON.stringify(await lines('caller')), /durable-stream-canceled/);
  }, {timeout: 5000});
  const calibration = await request(cluster.urls[node], `/${tenant.name}/leaf/calibrate`);
  assert.equal(calibration.status, 200);
  await eventually('the target log is readable and contains no post-close execution', async () => {
    const text = JSON.stringify(await lines('leaf'));
    assert.match(text, /leaf-executed:\/calibrate/);
    assert.doesNotMatch(text, /leaf-executed:\/after-close/);
  }, {timeout: 5000});
  console.log(`Held socket close returned counters in ${countersReturnedMs.toFixed(1)} ms; ` +
    `closed-tree probe ${JSON.stringify(probe)}; calls ${JSON.stringify(ready)}`);
}
