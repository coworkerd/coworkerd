import assert from 'node:assert/strict';
import { eventually } from './cluster.mjs';

// Real kernel exits, both before and after response headers. An accepted
// invocation is uncertain after process death; placement must never retry it.
export async function acceptingNativeExit(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('accepting-exit');
  const worker = `${tenant.name}/held`;
  await cluster.deploy(tenant, 'held', `export default { async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path.endsWith('/pending')) await new Promise(resolve => setTimeout(resolve, 30000));
    if (path.endsWith('/stream')) return new Response(new ReadableStream({ start(controller) {
      controller.enqueue(new TextEncoder().encode('first\\n'));
      setTimeout(() => controller.close(), 30000);
    } }));
    return new Response('ready');
  } };`);
  const url = cluster.urls[node] + '/' + worker;
  const signal = () => AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]);
  const send = path => fetch(url + path, { signal: signal(), headers: { connection: 'close' } });
  const ready = () => eventually('a healthy accepting-owner execution completes', async () => {
    const response = await send(''); assert.equal(response.status, 200); assert.equal(await response.text(), 'ready');
  });
  await ready();
  for (const mode of ['pending', 'stream']) {
    const prior = await cluster.state(node);
    const sequence = prior.executions.reduce((n, row) => Math.max(n, row.sequence), 0);
    const process = prior.processes.entries.find(row => row.processClass === 'ordinary' && row.state === 'ready');
    assert.ok(process?.pid > 1);
    const pending = send('/' + mode);
    void pending.catch(() => {});
    let response, reader;
    if (mode === 'stream') {
      response = await pending; assert.equal(response.status, 200);
      reader = response.body.getReader();
      const first = await reader.read();
      assert.equal(first.done, false); assert.equal(new TextDecoder().decode(first.value), 'first\n');
    }
    const accepted = await eventually('the exact invocation was admitted by the real kernel', async () => {
      const state = await cluster.state(node);
      const rows = state.executions.filter(row => row.sequence > sequence && row.target === `${worker}@v1`);
      assert.equal(rows.length, 1);
      const [row] = rows;
      assert.equal(row.dispatched, true);
      assert.equal(row.processGeneration, process.generation);
      assert.equal(row.openAttempts?.length, 1);
      assert.equal(row.openAttempts[0].outcome, 'prepared');
      assert.ok(row.openAttempts[0].nodeOwner > 0);
      return row;
    });
    await cluster.compose(['exec', '-T', node, '/bin/sh', '-c', 'kill -KILL "$1"', 'sh', String(process.pid)]);
    if (mode === 'pending') {
      response = await pending;
      assert.equal(response.status, 503);
      assert.equal((await response.json()).code, 'RESULT_UNCERTAIN');
    } else {
      // Headers were already sent: do not turn the interrupted body into a
      // successful EOF or append a second platform response to it.
      await assert.rejects(async () => {
        while (!(await reader.read()).done) {}
      }, error => error.name !== 'AbortError' && error.name !== 'TimeoutError');
      reader.releaseLock();
    }
    const receivingLoop = response.headers.get('x-coworkerd-forwarding-loop');
    assert.match(receivingLoop ?? '', /^\d+$/);
    assert.equal(accepted.openAttempts[0].nodeOwner, Number(receivingLoop) + 1);
    await eventually('the failed call returns admission and is not replayed', async () => {
      const state = await cluster.state(node);
      const rows = state.executions.filter(row => row.treeId === accepted.treeId);
      assert.equal(rows.length, 1, 'uncertain execution must not create another placement attempt');
      assert.equal(rows[0].invocationId, accepted.invocationId);
      assert.equal(rows[0].openAttempts.length, 1);
      assert.equal(rows[0].httpStatus, mode === 'pending' ? 503 : 200);
      assert.equal(state.placement.inFlight.roots, 0);
      assert.equal(state.drain.inFlightNow.ingress, 0);
      const next = state.processes.entries.find(row => row.processId === process.processId && row.state === 'ready');
      assert.ok(next?.generation > process.generation && next.pid !== process.pid);
    });
    await ready();
  }
}
