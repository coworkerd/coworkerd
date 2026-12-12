import assert from 'node:assert/strict';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually } from './cluster.mjs';

export async function websocketControlStall(cluster, expectProgress) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('websocket-control-stall');
  await cluster.deploy(tenant, 'echo', `export default { fetch() {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', event => server.send(event.data));
    server.send('ready');
    return new Response(null, {status: 101, webSocket: client});
  } };`);

  const run = (...args) => cluster.compose(['exec', '-T', node, ...args]);
  const stateFile = '/tmp/control-gate/state';
  const releaseFile = '/tmp/control-gate/release';
  await run('mkdir', '-p', '/tmp/control-gate');
  await run('rm', '-f', stateFile, releaseFile);

  const url = new URL(`/${tenant.name}/echo`, cluster.urls[node]);
  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  socket.binaryType = 'arraybuffer';
  const received = [];
  socket.addEventListener('message', event => {
    received.push(typeof event.data === 'string' ? event.data : Array.from(new Uint8Array(event.data)));
  });
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(25_000)]);
  let pause;
  try {
    await once(socket, 'open', {signal});
    await eventually('the Worker sent a frame on the open connection', async () => {
      assert.deepEqual(received, ['ready']);
      assert.equal((await cluster.state(node)).webSockets.ingress.open, 1);
    }, {timeout: 5000});

    pause = fetch(`${cluster.urls[node]}/__coworkerd/test-control-pause`, {
      method: 'POST', headers: {authorization: `Bearer ${cluster.management}`}, signal,
    });
    void pause.catch(() => {});
    // Use a separate process to read the gate. A reply from CONTROL cannot
    // establish that CONTROL was stopped while the frame travelled.
    await eventually('CONTROL is inside its synchronous gate', async () => {
      assert.equal(await run('cat', stateFile), 'paused');
    }, {timeout: 5000, interval: 25});

    const binary = Uint8Array.of(0, 255, 17);
    const expected = ['ready', 'first text frame', Array.from(binary), 'last text frame'];
    socket.send(expected[1]);
    socket.send(binary);
    socket.send(expected[3]);
    if (expectProgress) {
      await eventually('all ordered echoes arrive while CONTROL is paused', () => {
        assert.deepEqual(received, expected);
      }, {timeout: 5000, interval: 25});
    } else {
      await delay(300, undefined, {signal});
      assert.deepEqual(received, ['ready'], 'the CONTROL transport unexpectedly forwarded frames while paused');
    }
    assert.equal(await run('cat', stateFile), 'paused');

    await run('touch', releaseFile);
    const resumed = await pause;
    assert.equal(resumed.status, 200);
    assert.equal(await resumed.text(), 'resumed\n');
    await eventually('the echoes retain their order across the gate', () => {
      assert.deepEqual(received, expected);
    }, {timeout: 5000, interval: 25});

    const closed = once(socket, 'close', {signal});
    socket.close(1000, 'checked');
    assert.equal((await closed)[0].code, 1000);
    await eventually('the connection returns its node-wide WebSocket place', async () => {
      const state = await cluster.state(node);
      assert.equal(state.webSockets.ingress.open, 0);
      assert.equal(state.webSockets.execution.open, 0);
      assert.equal(state.webSockets.inUse, 0);
    }, {timeout: 5000});
  } finally {
    await run('touch', releaseFile).catch(() => {});
    if (socket.readyState === WebSocket.OPEN) socket.close();
    if (pause) await pause.catch(() => {});
  }
}
