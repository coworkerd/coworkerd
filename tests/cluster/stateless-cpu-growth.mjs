import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, request } from './cluster.mjs';

export async function statelessCpuGrowth(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('stateless-cpu-growth');
  const workerId = tenant.name + '/busy';
  // Keep enough CPU work in each call that client throughput does not have to
  // saturate an owner with thousands of short requests on a faster runner.
  const iterations = 10_000_000;
  let checksum = 7;
  for (let i = 0; i < iterations; ++i) checksum = Math.imul(checksum ^ i, 1664525) + 1013904223 | 0;
  await cluster.deploy(tenant, 'busy', `export default { async fetch(request) {
    let checksum = 7;
    for (let i = 0; i < ${iterations}; ++i) checksum = Math.imul(checksum ^ i, 1664525) + 1013904223 | 0;
    if (new URL(request.url).searchParams.get('hold') === 'true') await scheduler.wait(1000);
    return Response.json({id: new URL(request.url).searchParams.get('id'), checksum, node: request.cf.nodeId});
  } };`);
  const snapshot = async () => {
    const state = await cluster.state(node);
    const children = state.processes.entries.filter(child => child.processClass === 'ordinary');
    assert.equal(children.length, 1);
    const [child] = children;
    return {pid: child.pid, generation: child.generation, lifecycle: child.lifecycle};
  };
  const initial = await snapshot();
  let sequence = 0;
  const rounds = [];
  let retainedCopies;
  for (let round = 0; round < 2; ++round) {
    const samples = [];
    const statuses = {};
    let firstError;
    let complete = false;
    const monitor = (async () => {
      while (!complete) {
        samples.push(await snapshot());
        await delay(40);
      }
    })();
    monitor.catch(() => {});
    // One lane keeps a response live across lifecycle publication while the
    // other 31 continuously exercise CPU work and owner reselection.
    const end = performance.now() + 8000;
    try {
      await Promise.all(Array.from({length: 32}, async (_, lane) => {
        do {
          const id = String(++sequence);
          try {
            const reply = await request(cluster.urls[node], '/' + workerId + '?id=' + id + '&hold=' + (lane === 0));
            statuses[reply.status] = (statuses[reply.status] ?? 0) + 1;
            assert.equal(reply.status, 200, id + ' ' + reply.text);
            assert.deepEqual(JSON.parse(reply.text), {id, checksum, node});
          } catch (error) { firstError ??= error; }
        } while (performance.now() < end);
      }));
    } finally {
      complete = true;
      await monitor;
    }
    const peaks = {};
    let bothActive = false;
    const activeInstances = new Set();
    for (const sample of samples) {
      assert.equal(sample.pid, initial.pid);
      assert.equal(sample.generation, initial.generation);
      const copies = sample.lifecycle.residentWorkers.filter(copy => copy.workerId === workerId);
      bothActive ||= copies.filter(copy => copy.active > 0).length >= 2;
      for (const copy of copies.filter(copy => copy.active > 0)) activeInstances.add(copy.instance);
      for (const owner of sample.lifecycle.copyOwners) {
        peaks[owner.instance] = Math.max(peaks[owner.instance] ?? 0, owner.cpuPermille);
      }
    }
    const record = {event: 'stateless-cpu-growth', round, statuses, peaks, bothActive,
      samples: samples.map(sample => sample.lifecycle)};
    rounds.push(record);
    console.log(JSON.stringify({event: 'stateless-cpu-growth-summary', round, statuses, peaks, bothActive}));
    console.log(JSON.stringify(record));
    if (firstError) throw firstError;
    assert.ok(Object.values(peaks).filter(cpu => cpu >= 700).length >= 2,
      'both copies must cross the CPU growth gate under the real workload: ' + JSON.stringify(peaks));
    assert.ok(bothActive, 'two copies must serve overlapping calls');
    if (retainedCopies) assert.ok(retainedCopies.filter(id => activeInstances.has(id)).length >= 2,
      'both retained copies return to serve requests');
    const beforeIdle = await snapshot();
    assert.ok(beforeIdle.lifecycle.copyThreads > 0, 'an owner is still live before waiting for idle exit');
    retainedCopies = beforeIdle.lifecycle.residentWorkers.filter(copy => copy.workerId === workerId)
      .map(copy => copy.instance);
    await eventually('all ordinary copies leave while their isolates stay cached', async () => {
      const current = await snapshot();
      assert.equal(current.pid, initial.pid);
      assert.equal(current.generation, initial.generation);
      assert.equal(current.lifecycle.copyThreads, 0);
      assert.equal(current.lifecycle.resourceBudget.descriptors, 0);
      assert.equal(current.lifecycle.createdIsolates, beforeIdle.lifecycle.createdIsolates);
      assert.ok(current.lifecycle.residentWorkers.filter(copy => copy.workerId === workerId).length >= 2);
    }, {timeout: 10000, interval: 50});
  }
  assert.equal(rounds.length, 2);
}
