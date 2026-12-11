import assert from 'node:assert/strict';
import {once} from 'node:events';
import {eventually} from './cluster.mjs';

export async function heldSocketBindings(cluster) {
  const tenant = await cluster.tenant('held-socket-bindings');
  const node = cluster.nodes[0];
  await cluster.deploy(tenant, 'service', `export default {fetch() {return new Response('binding-ok');}};`);
  await cluster.deploy(tenant, 'caller', `
    import {DurableObject} from 'cloudflare:workers';
    export class Target extends DurableObject {
      fetch() {return new Response('durable-ok');}
    }
    export default {fetch(request, env) {
      if (request.headers.get('upgrade') !== 'websocket') return new Response('ready');
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      let messages = 0;
      server.addEventListener('message', async () => {
        messages++;
        const started = Date.now();
        const run = async mode => {
          const results = {};
          for (const kind of ['binding', 'durable']) {
            try {
              const response = kind === 'binding'
                ? await env.SERVICE.fetch('https://service.test/')
                : await env.OBJECT.getByName(mode).fetch('https://object.test/');
              results[kind] = {status: response.status, text: await response.text()};
            } catch (error) {results[kind] = {error: error.message};}
          }
          server.send(JSON.stringify({mode, messages, elapsedMs: Date.now() - started, results}));
        };
        setTimeout(() => run('timer'), 40_000);
        await scheduler.wait(40_000);
        await run('handler');
      });
      return new Response(null, {status: 101, webSocket: client});
    }};
  `, {wrangler: {
    services: [{binding: 'SERVICE', service: 'service'}],
    durable_objects: {bindings: [{name: 'OBJECT', class_name: 'Target'}]},
    migrations: [{tag: 'v1', new_sqlite_classes: ['Target']}],
  }});

  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(70_000)]);
  const url = new URL(`/${tenant.name}/caller`, cluster.urls[node]);
  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  const replies = [];
  const received = new Promise((resolve, reject) => {
    signal.addEventListener('abort', () => reject(signal.reason), {once: true});
    socket.addEventListener('error', reject, {once: true});
    socket.addEventListener('message', event => {
      try {
        replies.push(JSON.parse(event.data));
        if (replies.length === 2) resolve();
      } catch (error) {reject(error);}
    });
  });
  received.catch(() => {});
  try {
    await once(socket, 'open', {signal});
    socket.send('one message');
    await received;
    console.log(`Held socket binding replies ${JSON.stringify(replies)}`);
  } finally {
    const closed = once(socket, 'close', {signal: AbortSignal.timeout(10_000)});
    socket.close(1000, 'done');
    await closed;
  }
  await eventually('the closed socket returns its invocation leases and admissions', async () => {
    const state = await cluster.state(node);
    assert.equal(state.leases.length, 0);
    for (const entry of state.processes.entries) assert.equal(entry.admissionInFlight, 0);
  }, {timeout: 40_000});
  assert.deepEqual(replies.map(reply => reply.mode).sort(), ['handler', 'timer']);
  for (const reply of replies) {
    assert.equal(reply.messages, 1, 'no second message renewed the budget or deadline');
    assert.ok(reply.elapsedMs >= 35_000, JSON.stringify(reply));
    assert.deepEqual(reply.results, {
      binding: {status: 200, text: 'binding-ok'}, durable: {status: 200, text: 'durable-ok'},
    }, JSON.stringify(reply));
  }
}
