import assert from 'node:assert/strict';
import { eventually, request } from './cluster.mjs';

export const preparationAbandonmentWorker = 'preparation-abandonment/worker';

export async function preparationAbandonment(cluster, tracked = false) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('preparation-abandonment');
  await cluster.deploy(tenant, 'worker', `
    let calls = 0;
    export default { fetch() { return new Response(String(++calls)); } };
  `);
  const path = '/' + preparationAbandonmentWorker;
  const baseline = await cluster.state(node);
  const first = await request(cluster.urls[node], path);
  assert.equal(first.status, 503);
  const refusal = JSON.parse(first.text);
  assert.equal(refusal.code, 'PROCESS_UNAVAILABLE');
  assert.equal(refusal.dispatched, false);
  assert.equal(refusal.retryable, true);

  const records = state => state.executions.filter(row => row.target === preparationAbandonmentWorker + '@v1');
  const canceled = await eventually('abandoned preparation releases its control reservation', async () => {
    const state = await cluster.state(node);
    const rows = records(state);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].dispatched, false);
    assert.equal(rows[0].openAttempts, undefined, 'no native open was issued');
    assert.equal(state.leases.some(lease => lease.invocationId === rows[0].invocationId), false);
    assert.equal(state.placement.inFlight.total, 0);
    if (tracked) {
      const process = state.processes.entries.find(row => row.processId === rows[0].processId);
      const before = baseline.processes.entries.find(row => row.processId === rows[0].processId);
      assert.ok(process && before);
      assert.equal(process.generation, before.generation, 'rollback does not replace the generation');
      assert.equal(process.inFlight, 0, 'tracked call returned its process slot');
      assert.equal(process.dispatchedCount, before.dispatchedCount, 'no submitted call was added');
      assert.equal(process.openContexts, before.openContexts, 'abandoned tracked context was removed');
    }

    assert.equal(state.processes.nativeExecutionMemory.attemptBytes,
      baseline.processes.nativeExecutionMemory.attemptBytes, 'reserved return credit is consumed and released');
    return rows[0];
  });

  assert.deepEqual(await request(cluster.urls[node], path), {status: 200, text: '1'},
    'the abandoned preparation did not execute the handler, and the next request can execute');
  await eventually('successful successor leaves the canceled generation untouched', async () => {
    const state = await cluster.state(node);
    const rows = records(state);
    assert.equal(rows.length, 2);
    assert.equal(rows[0].invocationId, canceled.invocationId);
    assert.equal(rows[0].dispatched, false);
    assert.equal(rows[0].openAttempts, undefined);
    assert.notEqual(rows[1].invocationId, canceled.invocationId);
    assert.equal(rows[1].dispatched, true);
    assert.ok(rows[1].openAttempts.some(attempt => attempt.outcome === 'prepared'));
    assert.equal(state.placement.inFlight.total, 0);
    assert.equal(state.processes.nativeExecutionMemory.attemptBytes,
      baseline.processes.nativeExecutionMemory.attemptBytes,
      'successful execution also releases its terminal notification reservation');
  });
}
