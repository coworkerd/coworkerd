import assert from 'node:assert/strict';
import {once} from 'node:events';
import {createRequire} from 'node:module';
import {eventually} from './cluster.mjs';

const {WebSocket} = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

export async function heldSocketDrain(cluster, lost) {
  const mode = lost ? 'lost' : 'normal';
  const tenant = await cluster.tenant('socket-drain-' + mode);
  const node = cluster.nodes[0];
  const platform = await cluster.tenant('socket-drain-policy-' + mode);
  await cluster.deploy(platform, 'policy', `export default {fetch(request, env) {
    const source = env.COWORKERD_OUTBOUND_SOURCE;
    if (source?.tenant !== '${tenant.name}' || source.worker !== '${tenant.name}/caller' ||
        new URL(request.url).pathname !== '/after-close') {
      return new Response('unexpected outbound source', {status: 500});
    }
    return new Response('outbound-drain-ok');
  }};`);
  await cluster.deploy(tenant, 'service', `export default {
    fetch() {return new Response('binding-drain-ok');}
  };`);
  await cluster.deploy(tenant, 'caller', `
    import {DurableObject} from 'cloudflare:workers';
    export class Target extends DurableObject {
      fetch() {return new Response('durable-drain-ok');}
    }
    export default {fetch(request, env, ctx) {
      if (request.headers.get('upgrade') !== 'websocket') return new Response('ready');
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('error', () => console.log('socket-drain-error-event'));
      server.addEventListener('message', () => server.send('ready'));
      server.addEventListener('close', event => {
        if (server.readyState < 2) server.close(1000, 'done');
        ctx.waitUntil((async () => {
          // The close reply must not be the lifetime of registered work.
          await scheduler.wait(100);
          const results = {};
          for (const kind of ['binding', 'durable', 'outbound']) {
            try {
              const reply = kind === 'binding'
                ? await env.SERVICE.fetch('https://service.test/drain')
                : kind === 'durable' ? await env.OBJECT.getByName('drain').fetch('https://object.test/drain')
                : await fetch('http://unresolved.invalid/after-close');
              results[kind] = {status: reply.status, body: await reply.text()};
            } catch (error) {results[kind] = {error: error.message};}
          }
          console.log('socket-drain-results:' + JSON.stringify({closeCode: event.code, results}));
        })());
      });
      return new Response(null, {status: 101, webSocket: client});
    }};
  `, {wrangler: {
    services: [{binding: 'SERVICE', service: 'service'}],
    durable_objects: {bindings: [{name: 'OBJECT', class_name: 'Target'}]},
    migrations: [{tag: 'v1', new_sqlite_classes: ['Target']}],
  }});
  await cluster.api(tenant.path, {method: 'PATCH', body: {outbound: {worker: `${platform.name}/policy`}}});
  const {storage: {tenantsRevision}} = await cluster.api('/v1/status');
  await eventually('the close fixture has its outbound attachment', async () => {
    assert.ok(BigInt((await cluster.state(node)).storage.appliedTenantsRevision) >= BigInt(tenantsRevision));
  });
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(15_000)]);
  const url = new URL(`/${tenant.name}/caller`, cluster.urls[node]);
  url.protocol = 'ws:';
  const socket = new WebSocket(url, {handshakeTimeout: 5000});
  socket.on('error', () => {});
  try {
    await once(socket, 'open', {signal});
    const ready = once(socket, 'message', {signal});
    socket.send('one message');
    assert.equal((await ready)[0].toString(), 'ready');
    const closed = once(socket, 'close', {signal});
    if (lost) socket.terminate();
    else socket.close(1000, 'registered cleanup');
    await closed;
  } finally {
    socket.terminate();
  }
  const result = await eventually('close-handler waitUntil work produced all three replies after ' + mode, async () => {
    const logs = await cluster.api(`${tenant.path}/workers/caller/logs`, {token: tenant.token});
    const entry = logs.lines.find(line => line.message?.startsWith('socket-drain-results:'));
    assert.ok(entry, JSON.stringify(logs.lines));
    return JSON.parse(entry.message.slice('socket-drain-results:'.length));
  }, {timeout: 8000, interval: 100});
  console.log('Held socket ' + mode + ' drain replies ' + JSON.stringify(result));
  await eventually('registered close work returned its leases and admissions', async () => {
    const state = await cluster.state(node);
    assert.equal(state.leases.length, 0);
    for (const entry of state.processes.entries) assert.equal(entry.admissionInFlight, 0);
    assert.equal(state.placement.inFlight.total, 0);
  }, {timeout: 5000, interval: 50});
  assert.equal(result.closeCode, lost ? 1006 : 1000);
  assert.deepEqual(result.results, {
    binding: {status: 200, body: 'binding-drain-ok'},
    durable: {status: 200, body: 'durable-drain-ok'},
    outbound: {status: 200, body: 'outbound-drain-ok'},
  });
}
