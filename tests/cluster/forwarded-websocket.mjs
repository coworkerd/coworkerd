import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { on, once } from 'node:events';
import { createRequire } from 'node:module';
import { eventually, json, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
const next = (socket, event) => once(socket, event, { signal: AbortSignal.timeout(10000) });

export async function forwardedWebSocket(cluster) {
  const [ingress, execution] = cluster.nodes;
  const tenant = await cluster.tenant('socket-forwarded');
  const rank = (name, node) => createHash('sha256').update(`${tenant.name}/${name}\0${node}`).digest().readBigUInt64BE();
  let name;
  for (let index = 0; ; ++index) {
    name = 'socket-' + index;
    if (cluster.nodes.every(node => node === execution || rank(name, execution) > rank(name, node))) break;
  }
  const worker = `${tenant.name}/${name}`;
  const path = '/' + worker;
  await cluster.deploy(tenant, 'child', `export default { fetch() { return new Response('child'); } };`);
  await cluster.deploy(tenant, name, `export default { fetch(request, env) {
    if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response(request.cf.nodeId);
    if (new URL(request.url).pathname.endsWith('/decline')) return new Response('declined', { status: 403 });
    const [client, socket] = Object.values(new WebSocketPair());
    socket.accept();
    let sequence = 0;
    socket.addEventListener('message', async ({ data }) => {
      const number = ++sequence;
      if (data !== 'budget') {
        socket.send(number + ':' + data);
        return;
      }
      const first = await env.CHILD.fetch('https://binding.test/');
      const second = await env.CHILD.fetch('https://binding.test/');
      socket.send(JSON.stringify([number, await first.text(), (await second.json()).code]));
    });
    socket.addEventListener('close', event => socket.close(event.code, event.reason));
    return new Response(null, { status: 101, webSocket: client, headers: { 'sec-websocket-protocol': 'cow-echo' } });
  } };`, { wrangler: { services: [{ binding: 'CHILD', service: 'child' }], limits: { subrequests: 1 },
    compatibility_flags: ['web_socket_manual_reply_to_close'] } });

  const ready = () => request(cluster.urls[ingress], path);
  await eventually('the ingress can forward to the Worker’s home', async () => {
    const result = await request(cluster.urls[ingress], '/__coworkerd/placement?workers=' + worker,
      { token: cluster.management });
    const [placement] = json(result, 200, 'WebSocket placement');
    assert.deepEqual([...placement.candidates].sort(), cluster.nodes);
    assert.equal(placement.home, execution);
    assert.deepEqual(await ready(), { status: 200, text: execution });
  });

  const url = new URL(path, cluster.urls[ingress]);
  url.protocol = 'ws:';
  const checkRelays = (count, code) => eventually(`the forwarded relay counts reach ${count}`, async () => {
    const [front, back] = await Promise.all([cluster.state(ingress), cluster.state(execution)]);
    assert.equal(front.placement.proxyingIngress, count);
    assert.equal(front.webSockets.inUse, count);
    assert.equal(back.webSockets.inUse, 0);
    assert.equal(front.webSockets.open, count);
    assert.equal(back.webSockets.open, count);
    assert.equal(front.webSockets.ingress.open, count);
    assert.equal(front.webSockets.execution.open, 0);
    assert.equal(back.webSockets.ingress.open, 0);
    assert.equal(back.webSockets.execution.open, count);
    if (code) {
      assert.equal(front.webSockets.ingress.closeCodes[code], 1);
      assert.equal(back.webSockets.execution.closeCodes[code], 1);
    }
  });
  const sockets = [];
  const open = async () => {
    const ws = new WebSocket(url, 'cow-echo');
    sockets.push(ws);
    await next(ws, 'open');
    assert.equal(ws.protocol, 'cow-echo');
    return ws;
  };
  const checkClose = async (closed, code, reason) => {
    const [actualCode, actualReason] = await closed;
    assert.equal(actualCode, code);
    assert.equal(actualReason.toString(), reason);
  };

  try {
    const declining = new WebSocket(new URL(`${path}/decline`, url));
    sockets.push(declining);
    declining.on('error', () => {});
    const [, refused] = await next(declining, 'unexpected-response');
    assert.equal(refused.statusCode, 403);
    let body = '';
    for await (const chunk of refused) body += chunk.toString();
    assert.equal(body, 'declined');
    await checkRelays(0);

    const normal = await open();
    await checkRelays(1);
    const normalClose = next(normal, 'close');
    normal.close(1000, 'normal');
    await checkClose(normalClose, 1000, 'normal');
    await checkRelays(0, 1000);

    const rotating = await open();
    await checkRelays(1);
    const stream = on(rotating, 'message', { signal: AbortSignal.timeout(10000) });
    try {
      rotating.send('one');
      rotating.send('two');
      for (const expected of ['1:one', '2:two']) {
        const { value: [reply] } = await stream.next();
        assert.equal(reply.toString(), expected);
      }
    } finally {
      await stream.return();
    }
    for (const number of [3, 4]) {
      const reply = next(rotating, 'message');
      rotating.send('budget');
      assert.deepEqual(JSON.parse((await reply)[0]), [number, 'child', 'SUBREQUEST_BUDGET_EXHAUSTED']);
    }
    assert.deepEqual(await ready(), { status: 200, text: execution });
    const rotatingClose = next(rotating, 'close');
    assert.equal((await request(cluster.urls[execution], '/__coworkerd/rotate?process=p0', {
      method: 'POST', token: cluster.management,
    })).status, 200);
    await checkClose(rotatingClose, 1001, 'the process is being replaced');
    await checkRelays(0, 1001);

    await eventually('all three upgrades used the direct ingress-to-peer service', async () => {
      const output = await cluster.compose(['logs', '--no-color', '--no-log-prefix', ingress]);
      const rows = output.split('\n').filter(line => line.startsWith('[path-time] '))
        .map(line => JSON.parse(line.slice('[path-time] '.length)));
      const direct = rows.filter(row => row.target.startsWith(`${worker}@`) &&
        row.stages.some(({ stage }) => stage === 'peer-websocket-direct'));
      assert.equal(new Set(direct.map(row => row.treeId)).size, 3);
    });
  } finally {
    for (const socket of sockets) socket.terminate();
  }
}
