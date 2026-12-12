import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { on, once } from 'node:events';
import { createRequire } from 'node:module';
import { eventually, json, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

export async function forwardedWebSocket(cluster) {
  const [ingress, execution] = cluster.nodes;
  const next = (socket, event) => once(socket, event, {
    signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(30000)]),
  });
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
    const path = new URL(request.url).pathname;
    if (path.endsWith('/hold-drain')) {
      return new Response(new ReadableStream({
        start(controller) { controller.enqueue(new TextEncoder().encode('held')); },
        async pull() { await scheduler.wait(60_000); },
      }));
    }
    if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response(request.cf.nodeId);
    if (path.endsWith('/decline')) return new Response('declined', { status: 403 });
    const [client, socket] = Object.values(new WebSocketPair());
    socket.accept();
    let sequence = 0;
    socket.addEventListener('message', async ({ data }) => {
      if (data === 'close') {
        socket.close(1000, 'worker-first');
        return;
      }
      const number = ++sequence;
      if (data !== 'budget') {
        socket.send(number + ':' + data);
        return;
      }
      const first = await env.CHILD.fetch('https://binding.test/');
      const second = await env.CHILD.fetch('https://binding.test/');
      socket.send(JSON.stringify([number, await first.text(), (await second.json()).code]));
    });
    return new Response(null, { status: 101, webSocket: client, headers: { 'sec-websocket-protocol': 'cow-echo' } });
  } };`, { wrangler: { services: [{ binding: 'CHILD', service: 'child' }], limits: { subrequests: 1 },
    compatibility_flags: ['web_socket_auto_reply_to_close'] } });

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
  const checkRelays = (count, code, totalClosed = 1, otherProxy = 0) => eventually(`the forwarded relay counts reach ${count}`, async () => {
    const [front, back] = await Promise.all([cluster.state(ingress), cluster.state(execution)]);
    assert.equal(front.placement.proxyingIngress, count + otherProxy);
    assert.equal(front.webSockets.inUse, count);
    assert.equal(back.webSockets.inUse, 0);
    assert.equal(front.webSockets.open, count);
    assert.equal(back.webSockets.open, count);
    assert.equal(front.webSockets.ingress.open, count);
    assert.equal(front.webSockets.execution.open, 0);
    assert.equal(back.webSockets.ingress.open, 0);
    assert.equal(back.webSockets.execution.open, count);
    if (code) {
      assert.equal(front.webSockets.ingress.closeCodes[code], totalClosed);
      assert.equal(back.webSockets.execution.closeCodes[code], totalClosed);
    }
  });
  const rows = async (node, tag) => (await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]))
    .split('\n').filter(line => line.startsWith(`${tag} `)).map(line => JSON.parse(line.slice(tag.length + 1)));
  const seen = new Set();
  const executionOpen = async () => {
    const open = await eventually('the new forwarded execution relay is logged', async () => {
      const row = (await rows(execution, '[websocket]')).find(event => event.event === 'open' &&
        event.role === 'execution' && event.workerId === worker && event.forwarded && !seen.has(event.invocationId));
      assert.ok(row?.invocationId);
      return row;
    });
    seen.add(open.invocationId);
    return open;
  };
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

    for (const [index, direction] of ['worker-first', 'client-first'].entries()) {
      const normal = await open();
      const invocation = await executionOpen();
      await checkRelays(1);
      const normalClose = next(normal, 'close');
      if (direction === 'worker-first') normal.send('close');
      else normal.close(1000, direction);
      await checkClose(normalClose, 1000, direction);
      await checkRelays(0, 1000, index + 1);
      await eventually(`native request completed on ${direction} close`, async () => {
        const settled = (await rows(execution, '[phase-time]')).filter(row =>
          row.stage === 'websocket-workerd-complete' && row.invocationId === invocation.invocationId);
        assert.deepEqual(settled.map(({ treeId, processId, processGeneration }) => ({ treeId, processId, processGeneration })),
          [{ treeId: invocation.treeId, processId: invocation.processId, processGeneration: invocation.processGeneration }]);
      });
      console.log(`Native completion on ${direction} close for ${invocation.invocationId}`);
    }

    const rotating = await open();
    await checkRelays(1);
    const stream = on(rotating, 'message', { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(30000)]) });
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

    const lost = await open();
    await checkRelays(1);
    // Forwarding loops publish per-peer totals. With loops disabled the
    // control loop owns the session and publishes a boolean instead.
    const threaded = process.env.COWORKERD_CLUSTER_DEFAULT_FORWARDING_LOOPS !== '0';
    const peerState = async () => {
      const state = await cluster.state(ingress);
      return (threaded ? state.forwardingPeerConnections : state.peerConnections)[execution];
    };
    const peer = await peerState();
    if (threaded) assert.ok(peer.connected > 0);
    else assert.equal(peer.connected, true);
    const lostClose = next(lost, 'close');
    // Drop the transport while both nodes remain available for management reads.
    await cluster.compose(['stop', '-t', '1', 'recovery-relay']);
    try {
      await checkClose(lostClose, 1006, '');
      await checkRelays(0, 1006);
      console.log('Peer transport loss returned 1006 and released both relays');
      await eventually('ingress recorded the peer transport disconnect', async () => {
        const ended = await peerState();
        assert.equal(ended.connected, threaded ? 0 : false);
        assert.ok(ended.disconnects > peer.disconnects);
      });
    } finally {
      await cluster.compose(['start', 'recovery-relay'], { cleanup: true });
    }
    await eventually('normal forwarding recovers after peer loss', async () => {
      assert.deepEqual(await ready(), { status: 200, text: execution });
    });

    const draining = await open();
    await checkRelays(1);
    const hold = new AbortController();
    try {
      // A separate HTTP exchange holds the drain open while we inspect both live nodes.
      const held = await fetch(cluster.urls[ingress] + path + '/hold-drain', {
        signal: AbortSignal.any([cluster.signal, hold.signal, AbortSignal.timeout(30000)]),
      });
      assert.equal(held.status, 200);
      const { value, done } = await held.body.getReader().read();
      assert.equal(done, false);
      assert.equal(Buffer.from(value).toString(), 'held');
      const drainClose = next(draining, 'close');
      const drain = await request(cluster.urls[ingress], '/__coworkerd/drain', {
        method: 'POST', token: cluster.management,
      });
      assert.deepEqual(json(drain, 200, 'ingress drain').webSockets, { ingress: 1, execution: 0, toldToGoAway: 1 });
      await checkClose(drainClose, 1001, 'the node is draining');
      await checkRelays(0, 1001, 2, 1);
      console.log('Ingress drain returned 1001 and released both relays');
      await eventually('all six upgrades used the direct ingress-to-peer service', async () => {
        const direct = (await rows(ingress, '[path-time]')).filter(row => row.target.startsWith(`${worker}@`) &&
          row.stages.some(({ stage }) => stage === 'peer-websocket-direct'));
        assert.equal(new Set(direct.map(row => row.treeId)).size, 6);
      });
    } finally {
      hold.abort();
    }
  } finally {
    for (const socket of sockets) socket.terminate();
  }
}
