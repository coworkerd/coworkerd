import assert from 'node:assert/strict';
import {once} from 'node:events';
import {eventually, json, request} from './cluster.mjs';

export async function heldSocketClose(cluster) {
  const tenant = await cluster.tenant('held-socket-close');
  const node = cluster.nodes[0];
  await cluster.deploy(tenant, 'service', `
    import {WorkerEntrypoint} from 'cloudflare:workers';
    let canceled = null;
    export default class extends WorkerEntrypoint {
      fetch(request) {
        if (new URL(request.url).pathname === '/canceled') return Response.json(canceled);
        console.log('binding-stream-started');
        const invocationId = request.cf.invocationId;
        const producer = new AbortController();
        return new Response(new ReadableStream({
          async start(controller) {
            controller.enqueue(new TextEncoder().encode('binding-started'));
            try {await scheduler.wait(60_000, {signal: producer.signal});}
            catch (error) {if (!producer.signal.aborted) throw error;}
            if (!producer.signal.aborted) controller.close();
          },
          cancel() {
            producer.abort();
            canceled = invocationId;
          },
        }), {headers: {'x-child-invocation': invocationId}});
      }
    }
  `);
  await cluster.deploy(tenant, 'caller', `
    import {DurableObject} from 'cloudflare:workers';
    export class Target extends DurableObject {
      canceled = null;
      fetch(request) {
        if (new URL(request.url).pathname === '/canceled') return Response.json(this.canceled);
        console.log('durable-stream-started');
        const invocationId = request.cf.invocationId;
        const producer = new AbortController();
        return new Response(new ReadableStream({
          async start(controller) {
            controller.enqueue(new TextEncoder().encode('durable-started'));
            try {await scheduler.wait(60_000, {signal: producer.signal});}
            catch (error) {if (!producer.signal.aborted) throw error;}
            if (!producer.signal.aborted) controller.close();
          },
          cancel: () => {
            producer.abort();
            this.canceled = invocationId;
          },
        }), {headers: {'x-child-invocation': invocationId}});
      }
    }
    export default {async fetch(request, env) {
      if (new URL(request.url).pathname.endsWith('/canceled')) {
        const [binding, durable] = await Promise.all([
          env.SERVICE.fetch('https://service.test/canceled').then(response => response.json()),
          env.OBJECT.getByName('pending').fetch('https://object.test/canceled').then(response => response.json()),
        ]);
        return Response.json({binding, durable});
      }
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
  let ready, closedAt;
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
    closedAt = performance.now();
    console.log('Held socket close phase: closed');
  }
  const remainingMs = () => Math.max(0, Math.ceil(closedAt + 5000 - performance.now()));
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
    }, {timeout: remainingMs(), interval: 50});
  } catch (error) {
    console.log('Held socket post-close state ' + JSON.stringify(remaining));
    throw error;
  }
  const countersReturnedMs = performance.now() - closedAt;

  // Probe the same callees only after the original admissions have drained.
  // Both callbacks must match their own child within the one socket-close budget.
  await eventually('both response bodies canceled within 5000 ms of socket close', async () => {
    const timeout = remainingMs();
    assert.ok(timeout > 0, 'no time left after returning counters');
    const response = await request(cluster.urls[node], `/${tenant.name}/caller/canceled`, {timeout});
    const canceled = json(response, 200, 'canceled child invocations');
    assert.deepEqual(canceled, {binding: ready.children[0], durable: ready.children[1]});
    assert.ok(performance.now() - closedAt <= 5000, 'cancellation observed too late');
  }, {timeout: remainingMs(), interval: 50});
  console.log(`Held socket close returned counters in ${countersReturnedMs.toFixed(1)} ms, ` +
    `observed both cancellations in ${(performance.now() - closedAt).toFixed(1)} ms; calls ${JSON.stringify(ready)}`);
}
