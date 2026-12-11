import assert from 'node:assert/strict';
import {once} from 'node:events';
import {createRequire} from 'node:module';
import {setTimeout as delay} from 'node:timers/promises';
import {eventually, json, request} from './cluster.mjs';

export const durableBackgroundOptions = {
  singleNode: true,
  budgetLifetime: {
    tenant: 'background-lifetime', leaseMs: 30_000, originTimeoutMs: 5000,
    originSource: `require('node:http').createServer((request, response) => {
      response.writeHead(200); let count = 0;
      const timer = setInterval(() => {
        response.write('x');
        if (++count === 200) { clearInterval(timer); response.end(); }
      }, 200);
      response.once('close', () => clearInterval(timer));
    }).listen(8080, '0.0.0.0');`,
  },
};

const source = `import {DurableObject} from 'cloudflare:workers';
export class Background extends DurableObject {
  instance = crypto.randomUUID();
  async fetch(request) {
    const op = new URL(request.url).pathname.split('/').at(-1);
    if (op === 'reset') this.ctx.abort('reset background lifetime fixture');
    if (op === 'result') return Response.json(Object.fromEntries(await this.ctx.storage.list()));
    if (op === 'socket') {
      const [client, socket] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(socket);
      return new Response(null, {status: 101, webSocket: client});
    }
    if (op === 'background') {
      const instance = this.instance;
      const record = async kind => {
        await this.ctx.storage.put(kind, instance);
        console.log('durable-background-written:' + kind + ':' + instance);
      };
      this.ctx.waitUntil((async () => { await scheduler.wait(40_000); await record('waitUntil'); })());
      setTimeout(() => record('timer'), 40_000);
    }
    return Response.json({instance: this.instance});
  }
  async webSocketMessage(socket, message) {
    if (message === 'ping') { socket.send('pong'); return; }
    console.log('durable-background-stream-started:' + this.instance);
    try {
      const started = Date.now();
      const text = await (await fetch('http://budget-origin:8080/stream')).text();
      socket.send(JSON.stringify({length: text.length, elapsed: Date.now() - started}));
      console.log('durable-background-stream-replied:' + this.instance);
    } catch (error) {
      console.log('durable-background-stream-error:' + error.message);
      socket.send(JSON.stringify({error: error.message}));
    }
  }
  webSocketClose(socket, code, reason) { if (code !== 1006) socket.close(code, reason); }
}
export default {fetch(request, env, ctx) {
  const url = new URL(request.url);
  if (url.pathname.endsWith('/ordinary')) {
    ctx.waitUntil((async () => {
      await scheduler.wait(40_000);
      console.log('durable-background-ordinary-past-limit');
    })());
    return new Response('ordinary scheduled');
  }
  return env.BACKGROUND.getByName(url.searchParams.get('object') ?? 'background').fetch(request);
}};`;

export async function durableBackgroundLifetime(cluster) {
  const tenant = await cluster.tenant('background-lifetime');
  await cluster.deploy(tenant, 'worker', source, {wrangler: {
    durable_objects: {bindings: [{name: 'BACKGROUND', class_name: 'Background'}]},
    migrations: [{tag: 'v1', new_sqlite_classes: ['Background']}],
  }});
  const node = cluster.nodes[0];
  const call = (op, object = op) => request(cluster.urls[node],
    `/${tenant.name}/worker/${op}?object=${object}`, {timeout: 10_000});
  const logs = () => cluster.compose(['exec', '-T', node, 'cat', '/var/lib/coworkerd/logs/workerd.log']);
  const lifecycle = async () => {
    const state = await cluster.state(node);
    const child = state.processes.entries.find(entry => entry.processClass === 'durable' && entry.state === 'ready');
    assert.ok(child);
    return child.lifecycle.durableAdmission;
  };
  const {WebSocket} = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const sockets = [];
  const next = (socket, event) => once(socket, event,
    {signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(65_000)])});
  const open = async object => {
    const url = new URL(`/${tenant.name}/worker/socket?object=${object}`, cluster.urls[node]);
    url.protocol = 'ws:';
    const socket = new WebSocket(url);
    sockets.push(socket);
    socket.on('error', () => {});
    await next(socket, 'open');
    return socket;
  };
  try {
    const socket = await open('quiet-socket');
    const background = json(await call('background', 'quiet-background'), 200);
    assert.deepEqual(await call('ordinary'), {status: 200, text: 'ordinary scheduled'});
    const reply = next(socket, 'message');
    reply.catch(() => {});
    const began = performance.now();
    socket.send('stream');
    await delay(2000, undefined, {signal: cluster.signal});
    const retained = await lifecycle();
    console.log('durable-background-retained:' + JSON.stringify(retained));
    // No object request or second message can take over either quiet event.
    const results = await Promise.allSettled([
      reply.then(([bytes]) => JSON.parse(bytes.toString())),
      eventually('quiet object writes after forty seconds', async () => {
        const text = await logs();
        for (const kind of ['waitUntil', 'timer'])
          assert.ok(text.includes(`durable-background-written:${kind}:${background.instance}`));
      }, {timeout: 63_000, interval: 500}),
    ]);
    console.log('durable-background-outcomes:' + JSON.stringify(results.map(result => result.status === 'fulfilled'
      ? {status: result.status, value: result.value} : {status: result.status, error: result.reason.message})));
    assert.ok(results.every(result => result.status === 'fulfilled'), 'quiet actor work finishes after 40 seconds');
    assert.equal(results[0].value.error, undefined, JSON.stringify(results[0].value));
    assert.equal(results[0].value.length, 200);
    assert.ok(results[0].value.elapsed >= 40_000 && performance.now() - began >= 40_000);
    assert.equal(retained.running, 0, 'answered events retain no mailbox place');
    assert.equal(retained.waiting, 0);
    assert.ok(retained.retainedAttemptBytes > 0, 'background attempt memory remains charged');
    assert.deepEqual(json(await call('result', 'quiet-background'), 200),
      {timer: background.instance, waitUntil: background.instance});
    assert.ok(!(await logs()).includes('durable-background-ordinary-past-limit'));

    const busy = await open('reset-socket');
    const resetting = json(await call('background', 'reset-background'), 200);
    busy.send('stream');
    await delay(2000, undefined, {signal: cluster.signal});
    const pong = next(busy, 'message');
    busy.send('ping');
    assert.equal((await pong)[0].toString(), 'pong', 'another message is accepted while the body is pending');
    assert.equal((await call('identity', 'reset-socket')).status, 200);
    const closed = next(busy, 'close');
    assert.equal((await call('reset', 'reset-socket')).status, 503);
    await closed;
    assert.equal((await call('reset', 'reset-background')).status, 503);
    assert.deepEqual(json(await call('result', 'reset-background'), 200), {});
    assert.notEqual(json(await call('identity', 'reset-background'), 200).instance, resetting.instance);
    const quietClosed = next(socket, 'close');
    socket.close(1000, 'done');
    assert.equal((await quietClosed)[0], 1000);
    await eventually('reset and completion return retained event resources and permit idle retirement', async () => {
      const state = await lifecycle();
      assert.equal(state.running, 0);
      assert.equal(state.waiting, 0);
      assert.equal(state.retainedAttemptBytes, 0);
      assert.equal(state.residentRoots, 0);
    }, {timeout: 25_000});
  } finally {
    for (const socket of sockets) socket.terminate();
  }
}
