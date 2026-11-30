import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { eventually, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

export async function forwardingLoopWebSocket(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('forwarding-loop-socket');
  await cluster.deploy(tenant, 'socket', `export default { fetch(request) {
    if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response('ready');
    const pair = new WebSocketPair();
    pair[1].accept();
    pair[1].addEventListener('message', ({ data }) => {
      pair[1].send(data);
      pair[1].close(1000, 'done');
    });
    return new Response(null, { status: 101, webSocket: pair[0] });
  } };`);
  const path = '/' + tenant.name + '/socket';
  await eventually('the socket Worker is ready', async () => {
    assert.deepEqual(await request(cluster.urls[node], path), { status: 200, text: 'ready' });
  });

  const url = new URL(path, cluster.urls[node]);
  url.protocol = 'ws:';
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(12000)]);
  const socket = new WebSocket(url);
  try {
    const [[response]] = await Promise.all([once(socket, 'upgrade', { signal }), once(socket, 'open', { signal })]);
    assert.match(response.headers['x-coworkerd-forwarding-loop'], /^[01]$/);
    const message = once(socket, 'message', { signal });
    const close = once(socket, 'close', { signal });
    socket.send('on the accepted connection');
    const [[payload], [code, reason]] = await Promise.all([message, close]);
    assert.equal(payload.toString(), 'on the accepted connection');
    assert.equal(code, 1000);
    assert.equal(reason.toString(), 'done');
    await eventually('the socket returns to the node-wide admission budget', async () => {
      assert.equal((await cluster.state(node)).webSockets.inUse, 0);
    });
  } finally {
    socket.terminate();
  }
}
