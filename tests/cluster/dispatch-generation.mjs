import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';

import { eventually, request } from './cluster.mjs';

export const dispatchGenerationWorker = 'dispatch-generation/socket';

export async function dispatchGeneration(cluster) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const [node] = cluster.nodes;
  const [tenantName, workerName] = dispatchGenerationWorker.split('/');
  const tenant = await cluster.tenant(tenantName);
  const path = '/' + dispatchGenerationWorker;
  const ingress = cluster.urls[node];
  await cluster.deploy(tenant, workerName, `
    export default { fetch(request) {
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response('ready');
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('message', event => server.send(event.data));
      server.addEventListener('close', event => server.close(event.code, event.reason));
      return new Response(null, { status: 101, webSocket: client });
    } };
  `);

  const records = state => state.executions.filter(row => row.target === dispatchGenerationWorker + '@v1');
  const abort = new AbortController();
  let oldSettled = false;
  const old = fetch(new URL(path, ingress), { signal: abort.signal }).then(
    response => { oldSettled = true; return response.body?.cancel(); },
    () => { oldSettled = true; },
  );
  let socket;
  const event = (ws, name) => once(ws, name, { signal: AbortSignal.timeout(10_000) });
  try {
    // The old dispatcher waits before the native send. Its published record
    // is the barrier between the two normal ingress requests.
    const first = await eventually('the first execution is pending', async () => {
      const found = records(await cluster.state(node));
      assert.equal(found.length, 1);
      assert.equal(found[0].dispatched, true);
      assert.equal(oldSettled, false);
      return found[0];
    });
    const url = new URL(path, ingress);
    url.protocol = 'ws:';
    socket = new WebSocket(url);
    socket.on('error', () => {});
    await event(socket, 'open');

    const before = await cluster.state(node);
    const executions = records(before);
    assert.equal(executions.length, 2);
    const [retired, replacement] = executions;
    assert.equal(retired.invocationId, first.invocationId);
    assert.equal(replacement.invocationId, first.invocationId, 'the fixture reused the actual invocation key');
    assert.notEqual(retired.sequence, replacement.sequence);
    assert.equal(retired.dispatched, false, 'the old decision updates its own execution record');
    assert.equal(replacement.dispatched, true, 'the old decision leaves the replacement execution record intact');
    assert.equal(before.leases.filter(lease => lease.invocationId === first.invocationId).length, 1);

    const echo = event(socket, 'message');
    socket.send('generation');
    assert.equal((await echo)[0].toString(), 'generation');
    const after = await cluster.state(node);
    assert.equal(after.renewedLeases, before.renewedLeases + 1,
      'the real WebSocket hook must carry the replacement slot generation');
    assert.ok(after.leases.find(lease => lease.invocationId === first.invocationId).expiresAtMonotonicMs >
      before.leases.find(lease => lease.invocationId === first.invocationId).expiresAtMonotonicMs);

    // The fixture checks that the replacement's successful 101 removed its
    // own pending decision before the next ordinary request is admitted.
    assert.deepEqual(await request(ingress, path), { status: 200, text: 'ready' });
    const closed = event(socket, 'close');
    socket.close(1000);
    await closed;
  } finally {
    socket?.terminate();
    abort.abort();
    await old.catch(() => {});
  }
}
