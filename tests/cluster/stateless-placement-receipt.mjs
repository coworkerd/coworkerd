import assert from 'node:assert/strict';
import { rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { eventually, json, request } from './cluster.mjs';

const home = 'node-1';
const ingress = 'node-2';
const tenantName = 'stateless-receipt';

export const statelessPlacementOptions = {
  ordinaryJoinGateNode: home,
  configureNode: node => ({
    ingressPlacement: node === ingress,
    placement: { homeProbability: 1 },
    initialPlacementHops: 3,
    peerTimeoutMs: 4000,
    processPool: { count: 1, ordinaryCopyLingerMs: 500 },
    quarantineProcesses: 0,
    // The test file lives outside the production child sandbox.
    sandbox: { mode: 'off', syscalls: { mode: 'off' } },
  }),
};

export async function statelessPlacementReceipt(cluster, { transitionOnly = false } = {}) {
  const tenant = await cluster.tenant(tenantName);
  const workerId = await eventually('pick a dynamically placed Worker with a remote home', async () => {
    const names = Array.from({ length: 32 }, (_, index) => `${tenantName}/worker-${index}`);
    const rows = json(await request(cluster.urls[ingress], '/__coworkerd/placement?workers=' + names.join(','), {
      token: cluster.management,
    }), 200, 'dynamic homes');
    assert.deepEqual([...rows[0].candidates].sort(), cluster.nodes);
    const chosen = rows.find(row => row.home === home);
    assert.ok(chosen);
    return chosen.workerId;
  });
  assert.ok(workerId?.startsWith(tenantName + '/'));
  const path = '/' + workerId;
  await cluster.deploy(tenant, workerId.split('/')[1], `
    let calls = 0;
    export default { fetch(request) {
      return Response.json({ nodeId: request.cf.nodeId, calls: ++calls });
    } };
  `);
  const send = node => request(cluster.urls[node], path, { timeout: 12000 });
  const lifecycle = async () => (await cluster.state(home)).processes.entries
    .find(child => child.processClass === 'ordinary').lifecycle;
  const ownLogs = async () => (await cluster.compose(['logs', '--no-color', '--no-log-prefix', ingress]))
    .split('\n').filter(line => line.startsWith('[attempt] '))
    .map(line => JSON.parse(line.slice('[attempt] '.length)))
    .filter(row => row.target === workerId + '@v1');

  const gate = join(cluster.ordinaryJoinGate, 'hold');
  const handoffGate = gate + '.handoff';
  if (!transitionOnly) {
    // Before the first execution the native registration belongs to the
    // load probe. Its proven refusal must survive the HTTP adapter too.
    const cold = gate + '.descriptors';
    await writeFile(cold, '');
    try {
      const refused = json(await send(home), 503, 'cold probe resource receipt');
      assert.equal(refused.code, 'OVERLOADED');
      assert.equal(refused.reason, 'process admission budget is full');
      assert.equal(refused.dispatched, false);
      assert.equal(refused.retryable, true);
    } finally {
      await rm(cold, { force: true });
    }
    await cluster.compose(['exec', '-T', home, 'test', '!', '-e',
      '/tmp/cluster-test-ordinary-join/hold.descriptors']);
  }
  await writeFile(gate, '');
  let joined;
  try {
    const warm = json(await send(home), 200, 'warm the original owner');
    assert.equal(warm.nodeId, home);
    const fenced = await eventually('the exited home owner is still fenced before join', async () => {
      const state = await lifecycle();
      assert.equal(state.copyThreadsExitedAwaitingJoin, 1);
      assert.equal(state.copyThreads, 1);
      assert.equal(state.resourceBudget.descriptors, 6, 'only the owner descriptors remain charged');
      assert.equal(state.resourceBudget.copyThreadChargeBytes, 0);
      assert.equal(state.resourceBudget.copyThreadReservedBytes, 0);
      assert.ok(state.resourceBudget.memoryBytes > 0);
      return state;
    });
    const response = json(await send(ingress), 200, 'retry confirmed unavailability on a second node');
    assert.notEqual(response.nodeId, home);
    assert.equal(response.calls, 1, 'the replacement executed one handler');

    const attempts = await eventually('both peer placement receipts are logged', async () => {
      const rows = (await ownLogs()).sort((a, b) => a.attempt - b.attempt);
      assert.equal(rows.length, 2);
      return rows;
    });
    assert.equal(attempts.length, 2);
    assert.equal(attempts[0].nodeId, home);
    assert.equal(attempts[0].treeId, attempts[1].treeId);
    assert.equal(attempts[0].failure.code, 'PROCESS_UNAVAILABLE');
    assert.equal(attempts[0].failure.reason, 'copy-handoff-timeout');
    assert.equal(attempts[0].failure.dispatched, false);
    assert.equal(attempts[0].retryable, true);
    assert.equal(attempts[1].nodeId, response.nodeId);
    assert.equal(attempts[1].failure, null);
    const executed = (await Promise.all(cluster.nodes.map(node => cluster.state(node))))
      .flatMap(state => state.executions).filter(row => row.treeId === attempts[0].treeId);
    assert.equal(executed.filter(row => row.dispatched).length, 1);
    assert.equal(executed.filter(row => !row.dispatched).length, 1);
    assert.equal((await lifecycle()).copyThreadStarts, fenced.copyThreadStarts);

    await rm(gate);
    joined = await eventually('join returns the owner descriptors and leaves the evaluated copy', async () => {
      const state = await lifecycle();
      assert.equal(state.copyThreads, 0);
      assert.equal(state.copyThreadsExitedAwaitingJoin, 0);
      assert.equal(state.resourceBudget.descriptors, 0);
      assert.equal(state.resourceBudget.copyThreadReservedBytes, 0);
      assert.equal(state.resourceBudget.memoryBytes, fenced.resourceBudget.memoryBytes);
      assert.ok(state.residentWorkers.some(copy => copy.workerId === workerId));
      return state;
    });
    const resumed = json(await send(home), 200, 'resume the home isolate after join');
    assert.equal(resumed.calls, warm.calls + 1, 'the refused attempt never entered the original isolate');
    await writeFile(gate, '');
    await eventually('the reattached warm owner reached its linger fence', async () => {
      assert.equal((await lifecycle()).copyThreadsExitedAwaitingJoin, 1);
    });
    await writeFile(handoffGate, '');
    const waiting = send(home);
    waiting.catch(() => {});
    try {
      await eventually('the original socket is queued locally during join', async () => {
        const state = await lifecycle();
        assert.equal(state.copyThreadsExitedAwaitingJoin, 1);
        assert.equal(state.resourceBudget.descriptors, 7);
      }, { timeout: 8000 });
    } finally {
      await rm(gate, { force: true });
    }
    let handedOff;
    try {
      handedOff = json(await waiting, 200, 'local handoff resumes the same warm isolate');
    } finally {
      await rm(handoffGate, { force: true });
    }
    assert.equal(handedOff.calls, resumed.calls + 1);
    for (const resource of ['descriptors', 'memory']) {
      const decision = gate + '.' + resource;
      await writeFile(decision, '');
      try {
        const refused = json(await send(home), 503, 'injected ordinary resource decision');
        assert.equal(refused.code, 'OVERLOADED');
        assert.equal(refused.reason, 'ordinary admission resource unavailable: ' + resource);
        assert.equal(refused.dispatched, false);
        assert.equal(refused.retryable, true);
      } finally {
        await rm(decision, { force: true });
      }
      await cluster.compose(['exec', '-T', home, 'test', '!', '-e',
        '/tmp/cluster-test-ordinary-join/hold.' + resource]);
    }
    if (transitionOnly) return;
    const receiptGate = gate + '.receipt';
    await writeFile(receiptGate, '');
    try {
      const at = performance.now();
      const failure = json(await send(home), 503, 'native receipt timeout');
      assert.equal(failure.code, 'RESULT_UNCERTAIN');
      assert.ok(performance.now() - at < 4500, 'the node bounds the native receipt wait');
    } finally {
      await rm(receiptGate, { force: true });
    }
    const afterTimeout = json(await send(home), 200, 'the timed-out call did not replay');
    assert.equal(afterTimeout.calls, handedOff.calls + 1);
  } finally {
    await rm(gate, { force: true });
    await rm(handoffGate, { force: true });
  }

  const warmPeer = () => eventually('home receives a normal peer invocation again', async () => {
    const response = json(await send(ingress), 200, 'warm peer connection');
    assert.equal(response.nodeId, home);
  });
  await warmPeer();
  const memory = gate + '.memory';
  await writeFile(memory, '');
  try {
    const countBefore = (await ownLogs()).length;
    const response = json(await send(ingress), 200, 'reroute a proven native memory refusal');
    const attempts = await eventually('both synthetic memory receipt attempts are logged', async () => {
      const rows = (await ownLogs()).slice(countBefore);
      assert.equal(rows.length, 2);
      return rows;
    });
    assert.equal(attempts.length, 2);
    assert.equal(attempts[0].nodeId, home);
    assert.equal(attempts[0].failure.code, 'OVERLOADED');
    assert.equal(attempts[0].failure.reason, 'ordinary admission resource unavailable: memory');
    assert.equal(attempts[0].failure.dispatched, false);
    assert.equal(attempts[0].retryable, true);
    assert.equal(attempts[1].treeId, attempts[0].treeId);
    assert.equal(attempts[1].nodeId, response.nodeId);
    assert.notEqual(response.nodeId, home);
    const executions = (await Promise.all(cluster.nodes.map(node => cluster.state(node))))
      .flatMap(state => state.executions).filter(row => row.treeId === attempts[0].treeId);
    assert.equal(executions.filter(row => row.dispatched).length, 1);
  } finally {
    await rm(memory, { force: true });
  }

  // Warm the peer connection again after the proven refusal's avoidance expires.
  await warmPeer();
  const before = await ownLogs();
  const receiptGate = gate + '.peer-receipt';
  await writeFile(receiptGate, '');
  try {
    const refusal = json(await send(ingress), 503, 'unanswered peer open');
    assert.equal(refusal.code, 'RESULT_UNCERTAIN');
    const attempts = await eventually('the uncertain peer attempt is logged', async () => {
      const rows = (await ownLogs()).slice(before.length);
      assert.equal(rows.length, 1);
      return rows;
    });
    assert.equal(attempts.length, 1);
    assert.equal(attempts[0].nodeId, home);
    assert.equal(attempts[0].retryable, false);
    assert.equal(attempts[0].failure.code, 'RESULT_UNCERTAIN');
    for (const node of cluster.nodes.filter(node => node !== home)) {
      const state = await cluster.state(node);
      assert.ok(!state.executions.some(row => row.treeId === attempts[0].treeId), 'no replay');
    }
  } finally {
    await rm(receiptGate, { force: true });
  }
  assert.ok(joined.copyThreadStarts > 0);
}
