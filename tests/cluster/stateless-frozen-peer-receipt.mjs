import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request } from './cluster.mjs';

const home = 'node-1';
const ingress = 'node-2';

export const frozenPeerReceiptOptions = {
  launcherSandbox: true,
  nodeComposeResources: { cpus: 2 },
  membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3000, listIntervalMs: 200 },
  configureNode: node => ({
    ingressPlacement: node === ingress,
    placement: { homeProbability: 1 },
    initialPlacementHops: 3,
    peerTimeoutMs: 2500,
    processPool: { count: 1 },
    quarantineProcesses: 0,
    sandbox: { syscalls: { mode: 'enforce', steady: { mode: 'enforce' } } },
  }),
};

// This holds a healthy warm-copy node before the request, so no receipt can be returned.
// It uses the normal binary and launcher; there is no child fault hook or failed allocation.
export async function statelessFrozenPeerReceipt(cluster) {
  const tenant = await cluster.tenant('frozen-peer-receipt');
  const workerId = await eventually('choose a remote home for the ordinary Worker', async () => {
    const names = Array.from({ length: 32 }, (_, index) => `frozen-peer-receipt/worker-${index}`);
    const rows = json(await request(cluster.urls[ingress], '/__coworkerd/placement?workers=' + names.join(','), {
      token: cluster.management,
    }), 200, 'dynamic homes');
    const chosen = rows.find(row => row.home === home);
    assert.ok(chosen, 'one candidate has the selected warm home');
    return chosen.workerId;
  });
  const path = '/' + workerId;
  await cluster.deploy(tenant, workerId.split('/')[1], `
    let calls = 0;
    export default { fetch(request) {
      return Response.json({ nodeId: request.cf.nodeId, calls: ++calls });
    } };
  `);
  const send = node => request(cluster.urls[node], path, { timeout: 6500 });
  const attempts = async () => (await cluster.compose(['logs', '--no-color', '--no-log-prefix', ingress]))
    .split('\n').filter(line => line.startsWith('[attempt] '))
    .map(line => JSON.parse(line.slice('[attempt] '.length)))
    .filter(row => row.target === workerId + '@v1');

  assert.deepEqual(json(await send(home), 200, 'warm copy at home'), { nodeId: home, calls: 1 });
  assert.deepEqual(json(await send(ingress), 200, 'warm peer route'), { nodeId: home, calls: 2 });
  const before = await attempts();
  let paused = false;
  let first;
  let failedBeforeTakeover = 0;
  const outcomes = [];
  try {
    await cluster.compose(['pause', home]);
    paused = true;
    const started = performance.now();
    const uncertain = json(await send(ingress), 503, 'no receipt from the paused warm home');
    assert.equal(uncertain.code, 'RESULT_UNCERTAIN');
    assert.ok(performance.now() - started < 4500, 'the open ended within the configured receipt bound');
    const rows = await eventually('only one attempt was made for the uncertain call', async () => {
      const next = (await attempts()).slice(before.length);
      assert.equal(next.length, 1);
      return next;
    });
    [first] = rows;
    assert.equal(first.nodeId, home);
    assert.equal(first.failure.code, 'RESULT_UNCERTAIN');
    assert.equal(first.retryable, false);

    let takenOver = false;
    for (let attempt = 0; attempt < 8; ++attempt) {
      const response = await send(ingress);
      if (response.status === 200) {
        const served = json(response, 200, 'same Worker while old home remains paused');
        assert.notEqual(served.nodeId, home);
        takenOver = true;
        break;
      }
      ++failedBeforeTakeover;
      outcomes.push(`${response.status}:${response.text.slice(0, 160)}`);
      await delay(300, undefined, { signal: cluster.signal });
    }
    console.log(`Frozen-before-receipt same-Worker takeover: ${failedBeforeTakeover} subsequent failed calls`);
    assert.ok(takenOver, `no other node served the same Worker: ${outcomes.join(', ')}`);
  } finally {
    if (paused) await cluster.compose(['unpause', home], { cleanup: true });
  }

  await eventually('the resumed node and ingress return to resting counters', async () => {
    const states = await Promise.all(cluster.nodes.map(node => cluster.state(node)));
    assert.ok(states.every(state => state.placement.proxyingIngress === 0));
    assert.ok(states.every(state => !state.leases.some(lease => lease.treeId === first.treeId)));
    assert.ok(states.every(state => state.droppedExecutions === 0),
      'the bounded execution history retained every record in this case');
    const dispatched = states.flatMap(state => state.executions)
      .filter(row => row.treeId === first.treeId && row.dispatched);
    console.log(`Frozen-before-receipt first-tree retained dispatches: ${dispatched.length}`);
    assert.ok(dispatched.length <= 1, 'the first call entered at most one handler');
  }, { timeout: 10000, interval: 100 });
  const resumed = json(await send(home), 200, 'resumed warm-home request');
  assert.equal(resumed.nodeId, home);
  console.log(`Frozen-before-receipt resumed warm-home call count: ${resumed.calls}`);
  assert.ok(resumed.calls === 3 || resumed.calls === 4,
    'the frozen call ran at most once on the warm home');
}
