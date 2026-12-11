import assert from 'node:assert/strict';
import { request } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually } from './cluster.mjs';

// Freeze only CONTROL, after a real ordinary native execution has returned
// headers. The host still drives upload/response bytes over real HTTP sockets.
export async function acceptingControlStall(cluster, loops) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('control-stall');
  const worker = `${tenant.name}/echo`;
  await cluster.deploy(tenant, 'echo', `export default { fetch(request) {
    return new Response(new ReadableStream({ async start(controller) {
      controller.enqueue(new TextEncoder().encode('ready\\n'));
      controller.enqueue(new TextEncoder().encode(await request.text()));
      controller.close();
    } }));
  } };`);
  const command = (...args) => cluster.compose(['exec', '-T', node, ...args]);
  await command('mkdir', '-p', '/tmp/control-gate');
  await command('rm', '-f', '/tmp/control-gate/state', '/tmp/control-gate/release');
  let outgoing, incoming, pause;
  let finish, fail, ended = false, bytes = '';
  const completed = new Promise((resolve, reject) => { finish = resolve; fail = reject; });
  void completed.catch(() => {});
  try {
    const ready = new Promise((resolve, reject) => {
      outgoing = request(cluster.urls[node] + '/' + worker, {
        method: 'POST', agent: false,
        signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(25000)]),
      }, response => {
        incoming = response;
        try { assert.equal(response.statusCode, 200); } catch (error) { reject(error); fail(error); }
        response.setEncoding('utf8');
        response.on('data', chunk => {
          bytes += chunk;
          if (bytes.startsWith('ready\n')) resolve();
        });
        response.on('end', () => { ended = true; finish(); });
        response.on('error', error => { reject(error); fail(error); });
      });
      outgoing.on('error', error => { reject(error); fail(error); });
      outgoing.write('first-');
    });
    await ready;
    assert.equal(ended, false);
    const accepted = await eventually('real kernel accepted the still-uploading request', async () => {
      const state = await cluster.state(node);
      const rows = state.executions.filter(row => row.target === `${worker}@v1` && row.kind === 'ingress');
      assert.equal(rows.length, 1);
      assert.equal(rows[0].openAttempts?.length, 1);
      assert.equal(rows[0].openAttempts[0].outcome, 'prepared');
      return rows[0];
    });
    if (loops > 0) {
      const owner = incoming.headers['x-coworkerd-forwarding-loop'];
      assert.match(owner ?? '', /^\d+$/);
      assert.equal(accepted.openAttempts[0].nodeOwner, Number(owner) + 1);
    } else {
      assert.equal(accepted.openAttempts[0].nodeOwner, 0);
    }
    pause = fetch(cluster.urls[node] + '/__coworkerd/test-control-pause', {
      method: 'POST', headers: { authorization: `Bearer ${cluster.management}` },
      signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(25000)]),
    });
    void pause.catch(() => {});
    // Read the gate externally. A management endpoint cannot confirm a thread
    // is stopped because answering that endpoint would itself need CONTROL.
    await eventually('CONTROL is inside its synchronous gate', async () => {
      assert.equal(await command('cat', '/tmp/control-gate/state'), 'paused');
    }, { timeout: 5000, interval: 25 });
    outgoing.end('last');
    if (loops > 0) {
      let timer;
      try {
        await Promise.race([completed, new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error('HTTP still depends on paused CONTROL')), 5000);
        })]);
      } finally { clearTimeout(timer); }
      assert.equal(bytes, 'ready\nfirst-last');
    } else {
      // Counterexample: the same operation on the original CONTROL transport
      // remains pending until the gate opens. This checks the test's oracle.
      await delay(300);
      assert.equal(ended, false, 'CONTROL baseline unexpectedly completed while CONTROL was stopped');
      assert.equal(bytes, 'ready\n');
    }
    assert.equal(await command('cat', '/tmp/control-gate/state'), 'paused');
    await command('touch', '/tmp/control-gate/release');
    const response = await pause;
    assert.equal(response.status, 200); assert.equal(await response.text(), 'resumed\n');
    await completed;
    assert.equal(bytes, 'ready\nfirst-last');
    assert.equal(await command('cat', '/tmp/control-gate/state'), 'resumed');
    await eventually('CONTROL consumes the original completed request reports', async () => {
      const state = await cluster.state(node);
      assert.equal(state.drain.inFlightNow.ingress, 0);
      assert.equal(state.placement.inFlight.roots, 0);
      const rows = state.executions.filter(row => row.treeId === accepted.treeId);
      assert.equal(rows.length, 1); assert.equal(rows[0].httpStatus, 200);
    });
  } finally {
    await command('touch', '/tmp/control-gate/release').catch(() => {});
    outgoing?.destroy(); incoming?.destroy();
    if (pause) await pause.catch(() => {});
  }
}
