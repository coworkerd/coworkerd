// Work of a tenant that is still running when the tenant is deleted ends
// within seconds, and its copies leave the process. Before, a request that
// streams or a WebSocket kept its copy and went on running until the client
// left. Another tenant's work in the same process is not touched.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

// One line every 200 ms for as long as the request lives; a socket that
// answers every message. Both by the Worker itself and by an object.
const worker = `
  import { DurableObject } from 'cloudflare:workers';
  const ticking = who => {
    let sent = 0, timer;
    return new Response(new ReadableStream({
      start(controller) {
        const text = new TextEncoder();
        timer = setInterval(() => controller.enqueue(text.encode(who + ' ' + ++sent + '\\n')), 200);
      },
      cancel() { clearInterval(timer); },
    }), { headers: { 'content-type': 'text/plain', 'cache-control': 'no-store' } });
  };
  const held = who => {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    let answered = 0;
    server.addEventListener('message', () => server.send(who + ' ' + ++answered));
    return new Response(null, { status: 101, webSocket: client });
  };
  const serve = (request, who) =>
    request.headers.get('upgrade') === 'websocket' ? held(who) : ticking(who);
  export class Holder extends DurableObject {
    fetch(request) { return serve(request, 'object'); }
  }
  export default {
    fetch(request, env) {
      const url = new URL(request.url);
      if (url.searchParams.has('here')) return new Response('here');
      if (url.searchParams.has('object')) return env.HOLDERS.getByName('one').fetch(request);
      return serve(request, 'worker');
    },
  };
`;
const wrangler = { migrations: [{ tag: 'v1', new_sqlite_classes: ['Holder'] }],
  durable_objects: { bindings: [{ name: 'HOLDERS', class_name: 'Holder' }] } };

export async function deletedTenantRunningWork(cluster) {
  const gone = await cluster.tenant('deleted-running');
  const stays = await cluster.tenant('deleted-neighbor');
  for (const tenant of [gone, stays]) await cluster.deploy(tenant, 'long', worker, { wrangler });
  const path = tenant => `/${tenant.name}/long`;
  await eventually('both tenants answer through every ingress', async () => {
    for (const node of cluster.nodes) for (const tenant of [gone, stays])
      assert.deepEqual(await request(cluster.urls[node], path(tenant) + '?here'), { status: 200, text: 'here' }, node);
  });

  // A stream counts the lines it got and notes when it ended; a socket
  // notes when it closed.
  const stream = async (node, tenant, holder) => {
    const stop = new AbortController();
    const url = new URL(path(tenant) + (holder === 'object' ? '?object' : ''), cluster.urls[node]);
    const response = await fetch(url, { signal: stop.signal });
    assert.equal(response.status, 200, `${url.pathname}${url.search} through ${node}`);
    const work = { name: `the stream of the ${holder} of ${tenant.name} through ${node}`, tenant, lines: 0, ended: 0, stop };
    const reader = response.body.getReader();
    work.done = (async () => {
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          work.lines += String.fromCharCode(...value).split('\n').length - 1;
        }
      } catch {}
      work.ended = Date.now();
    })();
    return work;
  };
  const socket = async (node, tenant, holder) => {
    const url = new URL(path(tenant) + (holder === 'object' ? '?object' : ''), cluster.urls[node]);
    url.protocol = 'ws:';
    const ws = new WebSocket(url);
    ws.on('error', () => {});
    await once(ws, 'open', { signal: AbortSignal.timeout(10000) });
    const work = { name: `the socket held by the ${holder} of ${tenant.name} through ${node}`, tenant, ws, ended: 0 };
    ws.on('close', () => { work.ended ||= Date.now(); });
    return work;
  };
  const answers = async ({ ws }) => {
    const reply = once(ws, 'message', { signal: AbortSignal.timeout(10000) });
    ws.send('ask');
    return String((await reply)[0]);
  };
  const copies = async tenant => {
    const rows = [];
    for (const node of cluster.nodes) {
      const { processes } = await cluster.state(node);
      for (const entry of processes.entries) {
        if (entry.processClass !== 'ordinary') continue;
        for (const row of entry.lifecycle?.residentWorkers ?? [])
          if (row.tenant === tenant.name) rows.push(`${node} pid ${entry.pid} copy ${row.instance}`);
      }
    }
    return rows.sort();
  };

  const streams = [], sockets = [];
  try {
    for (const node of cluster.nodes) for (const tenant of [gone, stays]) for (const holder of ['worker', 'object']) {
      streams.push(await stream(node, tenant, holder));
      sockets.push(await socket(node, tenant, holder));
    }
    await eventually('every stream sends lines and every socket answers', async () => {
      for (const work of streams) assert.ok(work.lines >= 3 && !work.ended, work.name);
    });
    for (const work of sockets) assert.match(await answers(work), /^(worker|object) 1$/, work.name);
    assert.ok((await copies(gone)).length >= 1, 'the tenant has copies before it is deleted');
    const neighborCopies = await copies(stays);
    assert.ok(neighborCopies.length >= 1, 'the neighbor has copies');

    const result = await cluster.api(gone.path, { method: 'DELETE', timeout: 60000 });
    assert.equal(result.deleted, true);
    const deletedAt = Date.now();

    const mine = work => work.tenant === gone;
    await eventually('the deleted tenant\'s streams end and its sockets close', async () => {
      for (const work of [...streams, ...sockets].filter(mine)) assert.ok(work.ended, `${work.name} still runs`);
    }, { timeout: 30000 });
    const slowest = Math.max(...[...streams, ...sockets].filter(mine).map(work => work.ended)) - deletedAt;
    assert.ok(slowest < 20000, `the last of them ended ${slowest} ms after the deletion`);
    await eventually('the deleted tenant has no copy left in any ordinary process', async () => {
      assert.deepEqual(await copies(gone), []);
    }, { timeout: 30000 });
    for (const node of cluster.nodes)
      assert.equal((await request(cluster.urls[node], path(gone) + '?here')).status, 404, node);

    // The neighbor went on in the same processes, in the same copies.
    const linesThen = streams.filter(work => !mine(work)).map(work => work.lines);
    await delay(1500);
    streams.filter(work => !mine(work)).forEach((work, index) =>
      assert.ok(!work.ended && work.lines >= linesThen[index] + 3, `${work.name} stopped`));
    for (const work of sockets.filter(work => !mine(work)))
      assert.match(await answers(work), /^(worker|object) 2$/, work.name);
    assert.deepEqual(await copies(stays), neighborCopies, 'the neighbor keeps its copies and its processes');
  } finally {
    for (const work of streams) work.stop.abort();
    for (const work of sockets) work.ws.terminate();
    await Promise.allSettled(streams.map(work => work.done));
  }
}
