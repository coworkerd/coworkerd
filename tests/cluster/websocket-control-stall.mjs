import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { get } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, request } from './cluster.mjs';

export async function websocketControlStall(cluster, expectProgress, route = 'direct') {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('websocket-control-stall');
  const echo = `export default { fetch(request) {
    if (new URL(request.url).pathname.endsWith('/decline')) return new Response('upgrade declined', {status: 403});
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', event => server.send(event.data));
    server.send('ready');
    return new Response(null, {status: 101, webSocket: client});
  } };`;
  const withAssets = route === 'assets';
  if (route === 'service') {
    await cluster.deploy(tenant, 'child', echo);
    await cluster.deploy(tenant, 'echo', `export default {
      fetch(request, env) { return env.CHILD.fetch(request); }
    };`, {wrangler: {services: [{binding: 'CHILD', service: 'child'}]}});
  } else {
    await cluster.deploy(tenant, 'echo', echo, withAssets ? {
      wrangler: { assets: { directory: './assets' } },
      files: { [`assets/${tenant.name}/echo/public.txt`]: 'static response' },
    } : {});
  }

  const run = (...args) => cluster.compose(['exec', '-T', node, ...args]);
  const stateFile = '/tmp/control-gate/state';
  const releaseFile = '/tmp/control-gate/release';
  await run('mkdir', '-p', '/tmp/control-gate');
  await run('rm', '-f', stateFile, releaseFile);

  const url = new URL(`/${tenant.name}/echo`, cluster.urls[node]);
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(35_000)]);
  async function allPlacesReturned() {
    await eventually('the connection returns its node-wide WebSocket place', async () => {
      const state = await cluster.state(node);
      assert.equal(state.webSockets.ingress.open, 0);
      assert.equal(state.webSockets.execution.open, 0);
      assert.equal(state.webSockets.inUse, 0);
    }, {timeout: 5000});
  }
  if (expectProgress) {
    // A matching asset must answer the upgrade before the echo Worker can accept it.
    const path = withAssets ? 'public.txt' : 'decline';
    const declined = await new Promise((resolve, reject) => {
      const options = {signal, headers: {
        connection: 'Upgrade', upgrade: 'websocket', 'Sec-WebSocket-Version': '13',
        'Sec-WebSocket-Key': randomBytes(16).toString('base64'),
      }};
      const request = get(new URL(`${url.pathname}/${path}`, url), options, response => {
        let body = '';
        response.setEncoding('utf8');
        response.on('data', data => { body += data; });
        response.once('error', reject);
        response.once('end', () => resolve({status: response.statusCode, body}));
      });
      request.once('error', reject);
      request.once('upgrade', (_, unexpected) => { unexpected.destroy(); reject(new Error(`unexpected upgrade for ${path}`)); });
    });
    assert.deepEqual(declined, withAssets
      ? {status: 200, body: 'static response'}
      : {status: 403, body: 'upgrade declined'});
    await allPlacesReturned();
  }

  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  socket.binaryType = 'arraybuffer';
  const received = [];
  socket.addEventListener('message', event => {
    received.push(typeof event.data === 'string' ? event.data : Array.from(new Uint8Array(event.data)));
  });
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
      for (let frame = 4; frame <= 128; frame++) {
        const text = `frame ${frame}`;
        expected.push(text);
        socket.send(text);
      }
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
    await allPlacesReturned();
    if (expectProgress) {
      const drained = new WebSocket(url);
      try {
        await once(drained, 'open', {signal});
        const closed = once(drained, 'close', {signal});
        void closed.catch(() => {});
        const drain = await fetch(`${cluster.urls[node]}/__coworkerd/drain`, {
          method: 'POST', headers: {authorization: `Bearer ${cluster.management}`}, signal,
        });
        assert.equal(drain.status, 200);
        assert.deepEqual((await drain.json()).webSockets, {ingress: 1, execution: 1, toldToGoAway: 2});
        const [event] = await closed;
        assert.equal(event.code, 1001);
        assert.equal(event.reason, 'the node is draining');
        await allPlacesReturned();
      } finally {
        if (drained.readyState === WebSocket.OPEN) drained.close();
      }
    }
  } finally {
    await run('touch', releaseFile).catch(() => {});
    if (socket.readyState === WebSocket.OPEN) socket.close();
    if (pause) await pause.catch(() => {});
  }
}

export async function websocketPlacedPeerFallback(cluster, pauseAt, withService = false) {
  const [ingress, home] = cluster.nodes;
  const tenant = await cluster.tenant('websocket-placed-fallback');
  const rank = (worker, node) => createHash('sha256').update(`${tenant.name}/${worker}\0${node}`).digest().readBigUInt64BE();
  let worker;
  for (let i = 0; ; ++i) {
    worker = `echo-${i}`;
    if (cluster.nodes.every(node => node === home || rank(worker, home) > rank(worker, node))) break;
  }
  const wrangler = { compatibility_flags: ['web_socket_auto_reply_to_close'] };
  if (withService) {
    await cluster.deploy(tenant, 'label', `export default { fetch() { return new Response('bound:'); } };`);
    wrangler.services = [{binding: 'LABEL', service: 'label'}];
    wrangler.limits = { subrequests: 1 };
  }
  await cluster.deploy(tenant, worker, `export default { async fetch(request, env) {
    if (request.headers.get('upgrade') !== 'websocket') return new Response(request.cf.nodeId);
    const label = env.LABEL ? await (await env.LABEL.fetch('https://label.test/')).text() : '';
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', async ({data}) => {
      if (!env.LABEL || data === 'placed') {
        server.send(label + request.cf.nodeId + ':' + data);
        return;
      }
      const call = env.LABEL.fetch('https://label.test/');
      server.send('started:' + data);
      server.send((await (await call).text()) + data);
    });
    return new Response(null, {status: 101, webSocket: client});
  } };`, { wrangler });
  const path = `/${tenant.name}/${worker}`;
  await eventually('ordinary placement finds the peer home', async () => {
    assert.deepEqual(await request(cluster.urls[ingress], path), {status: 200, text: home});
  });

  const url = new URL(path, cluster.urls[ingress]);
  url.protocol = 'ws:';
  const pausedNode = pauseAt === 'home' ? home : ingress;
  const gate = (...args) => cluster.compose(['exec', '-T', pausedNode, ...args]);
  const stateFile = '/tmp/control-gate/state';
  const releaseFile = '/tmp/control-gate/release';
  if (pauseAt) {
    await gate('mkdir', '-p', '/tmp/control-gate');
    await gate('rm', '-f', stateFile, releaseFile);
  }
  const socket = new WebSocket(url);
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(25_000)]);
  const check = count => eventually(`forwarded WebSocket places reach ${count}`, async () => {
    const [front, back] = await Promise.all([cluster.state(ingress), cluster.state(home)]);
    assert.equal(front.placement.proxyingIngress, count);
    assert.equal(front.webSockets.inUse, count);
    assert.equal(front.webSockets.ingress.open, count);
    assert.equal(front.webSockets.execution.open, 0);
    assert.equal(back.webSockets.execution.open, count);
    assert.equal(back.webSockets.inUse, 0);
  });
  let pause;
  try {
    await once(socket, 'open', {signal});
    await check(1);
    if (pauseAt) {
      pause = fetch(`${cluster.urls[pausedNode]}/__coworkerd/test-control-pause`, {
        method: 'POST', headers: {authorization: `Bearer ${cluster.management}`}, signal,
      });
      void pause.catch(() => {});
      await eventually(`${pauseAt} CONTROL is paused outside the accepting loop`, async () => {
        assert.equal(await gate('cat', stateFile), 'paused');
      }, {timeout: 5000, interval: 25});
    }
    const echoSignal = pauseAt ? AbortSignal.any([signal, AbortSignal.timeout(5000)]) : signal;
    const message = once(socket, 'message', {signal: echoSignal});
    socket.send('placed');
    const [echo] = await message.catch(error => {
      if (!pauseAt || signal.aborted) throw error;
      throw new Error(`peer WebSocket still depends on paused ${pauseAt} CONTROL`, {cause: error});
    });
    assert.equal(echo.data, `${withService ? 'bound:' : ''}${home}:placed`);
    const results = [];
    if (withService) {
      // One progress report is held. Enqueue a call on each subsequent
      // frame before CONTROL can reply or advance the report cursor.
      socket.addEventListener('message', ({data}) => {
        if (!data.startsWith('started:')) results.push(data);
      });
      for (const frame of ['A', 'B']) {
        const started = once(socket, 'message', {signal: echoSignal});
        socket.send(frame);
        assert.equal((await started)[0].data, 'started:' + frame);
      }
      assert.deepEqual(results, []);
    }
    if (pause) {
      assert.equal(await gate('cat', stateFile), 'paused');
      await gate('touch', releaseFile);
      const resumed = await pause;
      assert.equal(resumed.status, 200);
      assert.equal(await resumed.text(), 'resumed\n');
    }
    if (withService) {
      await eventually('each peer call gets its message refill', () => {
        assert.deepEqual([...results].sort(), ['bound:A', 'bound:B']);
      });
    }
    const close = once(socket, 'close', {signal});
    socket.close(1000, 'done');
    assert.equal((await close)[0].code, 1000);
    await check(0);
  } finally {
    if (pause) await gate('touch', releaseFile).catch(() => {});
    if (socket.readyState === WebSocket.OPEN) socket.close();
    if (pause) await pause.catch(() => {});
  }
}

export async function websocketAcceptingCpuLimit(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('websocket-accepting-limit');
  await cluster.deploy(tenant, 'worker', `export default { fetch(request) {
    if (request.headers.get('upgrade') !== 'websocket') return new Response('ready');
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', () => {
      let value = 0;
      for (let i = 0; i < 4_000_000_000; ++i) value = Math.imul(value ^ i, 1664525);
      server.send(String(value));
    });
    return new Response(null, {status: 101, webSocket: client});
  } };`);
  await cluster.api(`${tenant.path}/workers/worker`, {
    token: tenant.token, method: 'PATCH', body: {limits: {cpuMs: 1000}},
  });
  const workerId = `${tenant.name}/worker`;
  const path = `/${workerId}`;
  await eventually('the socket Worker and its CPU limit are ready', async () => {
    assert.deepEqual(await request(cluster.urls[node], path), {status: 200, text: 'ready'});
    const state = await cluster.state(node);
    const limits = state.tenants.tenants[tenant.name]?.workerLimits ?? [];
    assert.equal(limits.find(row => row.workerId === workerId)?.applied?.cpuMs, 1000);
  });
  const url = new URL(path, cluster.urls[node]);
  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(15_000)]);
  try {
    await once(socket, 'open', {signal});
    const ended = once(socket, 'close', {signal});
    socket.send('cpu');
    const [close] = await ended;
    assert.equal(close.code, 1011);
    assert.equal(close.reason, 'CPU_LIMIT_EXCEEDED');
    await eventually('the limited socket releases the receiving place', async () => {
      const { webSockets } = await cluster.state(node);
      assert.equal(webSockets.inUse, 0);
      assert.equal(webSockets.execution.closeCodes['1011'], 1);
    });
  } finally {
    if (socket.readyState === WebSocket.OPEN) socket.close();
  }
}
