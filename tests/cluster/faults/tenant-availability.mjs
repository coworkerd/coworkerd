import assert from 'node:assert/strict';
import { get } from 'node:http';
import { text } from 'node:stream/consumers';
import { setTimeout as delay } from 'node:timers/promises';
import { json } from '../cluster.mjs';

// Connect to the published IPv4 port but use a single-label authority.
// Otherwise a cached miss for the numeric host can expire during the
// outage and make even the warm path require a fresh claim lookup.
function call(base, tenant, signal) {
  const url = new URL(`/${tenant}/caller`, base);
  return new Promise((resolve, reject) => {
    get(url, { headers: { host: 'localhost' }, signal }, response => {
      text(response).then(body => resolve({
        status: response.statusCode, text: body, retryAfter: response.headers['retry-after'],
      }), reject);
    }).on('error', reject);
  });
}

function checkPolicy(reply, tenant) {
  assert.deepEqual(json(reply, 200, tenant), {
    policy: 'guard-v1',
    source: { tenant, worker: `${tenant}/caller`, version: 'v1' },
  }, `wrong outbound policy or caller for ${tenant}`);
}

// Both callers use warm/guard. Only the warm path has served a request.
// The status reader must report actual residency, not deployment records.
export async function checkTenantOutage(cluster, barriers, now = () => performance.now()) {
  const [node] = cluster.nodes;
  const send = tenant => call(cluster.urls[node], tenant,
    AbortSignal.any([barriers.signal, AbortSignal.timeout(30_000)]));
  checkPolicy(await send('warm'), 'warm');
  const before = await cluster.state(node);
  const { pid, startedAtUnixMs } = before.server;
  assert.ok(pid > 0, 'invalid node PID');
  assert.ok(startedAtUnixMs > 0, 'invalid node start');
  assert.equal(before.deployment.watchConnected, true, 'initial watch disconnected');

  function checkState(state, cold) {
    assert.equal(state.server.pid, pid, 'node PID changed');
    assert.equal(state.server.startedAtUnixMs, startedAtUnixMs, 'node restarted');
    const { residentTenants } = state.deployment;
    assert.ok(Array.isArray(residentTenants), 'missing residentTenants array');
    assert.ok(residentTenants.includes('default'), 'default tenant lost');
    assert.ok(residentTenants.includes('warm'), 'warm tenant lost');
    assert.equal(residentTenants.includes('cold'), cold, 'unexpected cold residency');
  }
  checkState(before, false);

  // Only poll progress may lag. Never retry a failed invariant, even
  // while the node still reports the previous poll's result.
  async function waitForPoll(connected) {
    const deadline = now() + 30_000;
    for (;;) {
      const state = await cluster.state(node);
      checkState(state, false);
      assert.ok(now() < deadline, connected ? 'storage poll did not recover' : 'no failed storage poll');
      const { watchConnected, pollFailures, watchLastError } = state.deployment;
      assert.equal(typeof watchLastError, 'string', 'missing poll error');
      if (connected) {
        if (watchConnected === true && watchLastError === '') return;
      } else if (watchConnected === false && pollFailures > before.deployment.pollFailures &&
          watchLastError.length > 0) return;
      await delay(200, undefined, { signal: barriers.signal });
    }
  }

  async function checkPaused() {
    const state = await cluster.state(node);
    checkState(state, false);
    assert.equal(state.deployment.watchConnected, false, 'watch reconnected during pause');
  }

  const step = barriers.step('storage', 'pause', 'warm-ready', 1);
  const gate = barriers.hold(step);
  const reached = barriers.reach(step, { failures: before.deployment.pollFailures });
  await gate.reached;
  await gate.stop();
  gate.release();
  await reached;
  try {
    await waitForPoll(false);
    const [cold, warm] = await Promise.all([send('cold'), send('warm')]);
    const { code, dispatched, retryable } = json(cold, 503, 'cold request during outage');
    barriers.clientResult(barriers.step(node, 'request', 'cold', 1),
      { status: cold.status, code, dispatched, retryable });
    assert.equal(code, 'STORAGE_UNAVAILABLE');
    assert.equal(dispatched, false, 'cold request dispatched');
    assert.equal(retryable, true, 'non-retryable storage failure');
    assert.equal(cold.retryAfter, undefined, 'unexpected miss delay');
    checkPolicy(warm, 'warm');
    // The next warm request could undo a partial cold publication.
    await checkPaused();
    checkPolicy(await send('warm'), 'warm');
    await checkPaused();
  } finally {
    await gate.restore();
  }

  await waitForPoll(true);
  // Retrying the first cold request could hide a cached failure.
  checkPolicy(await send('cold'), 'cold');
  checkState(await cluster.state(node), true);
  checkPolicy(await send('warm'), 'warm');
  checkState(await cluster.state(node), true);
}
