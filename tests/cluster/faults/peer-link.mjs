import assert from 'node:assert/strict';
import timers from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { peerPort } from './peer-relay.mjs';

const cleanupCommandMs = 30000;

export function peerLinkOptions() {
  return {
    composeOverlay: fileURLToPath(new URL('./peer-link.yml', import.meta.url)),
    configureNode: node => ({ advertisedAddress: 'peer-link:' + peerPort(node) }),
    nodeComposeResources: { cpus: 2 },
  };
}

async function probe(cluster, node, peer, discovering) {
  const { nodeId, membership: m } = await cluster.state(node);
  assert.equal(nodeId, node, 'wrong probe source');
  assert.equal(m.backend, 'objectStore');
  assert.equal(m.leaseStatus, 'active', node + ' lease');
  assert.equal(m.selfExpired, false);
  assert.ok(m.epoch && m.instance && Number.isSafeInteger(m.memberChanges));
  assert.equal(m.listConnected, true, node + ' bucket read');
  assert.equal(m.heartbeatConnected, true, node + ' bucket write');
  const other = m.members.find(member => member.nodeId === peer);
  if (other || !discovering) {
    assert.equal(other?.state, 'active', node + ' lost ' + peer);
    assert.equal(other.address, 'peer-link:' + peerPort(peer), 'peer is bypassing the fixture');
  }
  // Registration can still be propagating after the control plane sees all
  // nodes. Freeze the global change count only after this view is complete.
  const discovered = cluster.nodes.every(id => m.members.some(member => member.nodeId === id));
  return {
    node, peer, discovered, epoch: m.epoch, instance: m.instance,
    listMs: m.listIntervalMs, heartbeatMs: m.heartbeatIntervalMs,
    read: { lists: m.lists, failures: m.listFailures },
    write: { puts: m.heartbeatsWritten, failures: m.heartbeatFailures },
    refresh: other && { epoch: other.epoch, heartbeatUnixMs: other.heartbeatUnixMs, changes: m.memberChanges },
  };
}

function checkContinuity(current, previous) {
  assert.equal(current.epoch, previous.epoch, current.node + ' changed epoch');
  assert.equal(current.instance, previous.instance, current.node + ' restarted');
  // The fixture has a fixed membership after discovery. logMemberChanges
  // counts removal and re-addition even when both snapshots look identical.
  assert.equal(current.refresh.changes, previous.refresh.changes, current.node + ' membership changed');
  for (const field of ['read', 'write']) {
    assert.equal(current[field].failures, previous[field].failures, current.node + ' failed ' + field);
  }
}

function advanced(current, previous) {
  // LISTs are serial. The first completion may predate the cut at issue
  // time. The second counts before the heartbeat GET and table swap. Only
  // the third proves the second published (failures invalidate the sample).
  // At most two heartbeat PUTs can have been issued before the baseline.
  return current.read.lists - previous.read.lists >= 3 && current.write.puts - previous.write.puts >= 3 &&
    current.refresh.heartbeatUnixMs > previous.refresh.heartbeatUnixMs;
}

// One link per disposable project. Pass the case's F0B scope. For a flap,
// recover and isolate again. For sustained recovery, leave the path open and
// sample again after the case's stability boundary.
export async function peerLink(cluster, barriers, left, right) {
  assert.ok(left !== right && cluster.nodes.includes(left) && cluster.nodes.includes(right), 'invalid peer pair');
  let attempt = 0;
  let samples = 0;
  let closed = false;
  let last;
  let acknowledged;

  async function command(state, number, cleanup = false) {
    return JSON.parse(await cluster.compose([
      'exec', '-T', 'peer-link', 'node', '/peer-relay.mjs', left, right, state, String(number),
    ], { cleanup, timeout: cleanup ? cleanupCommandMs : undefined }));
  }

  function verifyRelay(result, state, number) {
    assert.equal(number, attempt, 'superseded peer transition');
    assert.equal(result.instance, acknowledged.instance, 'peer relay restarted');
    assert.equal(result.attempt, number, 'peer relay attempt changed');
    assert.equal(result.state, state, 'peer relay state changed');
    if (number) assert.deepEqual([result.left, result.right], [left, right]);
  }

  async function read(number, discovering = false) {
    barriers.signal.throwIfAborted();
    const pair = await Promise.all([probe(cluster, left, right, discovering), probe(cluster, right, left, discovering)]);
    assert.equal(number, attempt, 'superseded peer transition');
    assert.notEqual(pair[0].instance, pair[1].instance, 'shared membership instance');
    for (const [i, row] of pair.entries()) {
      if (!row.refresh) continue;
      assert.equal(row.refresh.epoch, pair[1 - i].epoch, row.node + ' sees a different epoch');
      if (last) checkContinuity(row, last[i]);
    }
    return pair;
  }

  function record(pair, phase, number) {
    for (const row of pair) {
      for (const [operation, detail] of [
        ['bucket-read', row.read], ['bucket-write', row.write], ['membership-refresh', row.refresh],
      ]) {
        const step = barriers.step(row.node, operation, row.peer + '/' + phase, number);
        barriers.observe(step, { localEpoch: row.epoch, ...detail });
      }
    }
  }

  async function sample(phase, number, observation) {
    assert.ok(!closed, 'peer fixture closed');
    assert.equal(acknowledged.attempt, number, 'peer transition not acknowledged');
    const started = performance.now();
    let before = await read(number, !last);
    // This is an evidence deadline, independent of the owner's connection
    // clock. Allow discovery, three LISTs and polling lag at both ends.
    const interval = Math.max(100, ...before.map(row => Math.max(row.listMs, row.heartbeatMs) / 2));
    const waitMs = Math.max(30000, ...before.map(row => 4 * (row.heartbeatMs + row.listMs) + 2 * interval));
    const inTime = () => assert.ok(performance.now() - started <= waitMs, 'peer evidence timed out');
    while (!last && before.some(row => !row.discovered)) {
      inTime();
      await timers.setTimeout(interval, undefined, { signal: barriers.signal });
      before = await read(number, true);
    }
    record(before, phase + '/begin', observation);
    for (;;) {
      const after = await read(number);
      for (const [i, row] of after.entries()) checkContinuity(row, before[i]);
      inTime();
      if (after.every((row, i) => advanced(row, before[i]))) {
        // An unchanged relay instance and monotonic command number rule out
        // a restart, a flap and a replacement command during this sample.
        verifyRelay(await command('status', number), acknowledged.state, number);
        inTime();
        record(after, phase + '/end', observation);
        last = after;
        return structuredClone(after);
      }
      await timers.setTimeout(interval, undefined, { signal: barriers.signal });
    }
  }

  async function change(state) {
    assert.ok(!closed, 'peer fixture closed');
    const number = ++attempt;
    record(await read(number), 'before-' + state, number);
    const result = await command(state, number);
    verifyRelay(result, state, number);
    acknowledged = result;
    const step = barriers.step(left, 'peer-link', right + '/' + state, number);
    await barriers.reach(step, result);
    assert.equal(number, attempt, 'superseded peer transition');
    return { ...result, evidence: await sample(state, number, number) };
  }

  // Fit two restore attempts and a status read inside the shared cleanup
  // deadline. Keep a delayed response on the original promise.
  async function cleanupCommand(state, number) {
    const timer = new AbortController();
    try {
      const deadline = timers.setTimeout(cleanupCommandMs, undefined, { signal: timer.signal })
        .then(() => { throw new Error('peer cleanup command timed out'); });
      return await Promise.race([command(state, number, true), deadline]);
    } finally {
      timer.abort();
    }
  }

  async function restore() {
    const number = ++attempt;
    const result = await cleanupCommand('connected', number);
    assert.deepEqual([result.left, result.right, result.state, result.attempt], [left, right, 'connected', number]);
    barriers.observe(barriers.step(left, 'peer-link', right + '/connected', number), result);
  }

  acknowledged = await command('status', 0);
  assert.ok(acknowledged.instance);
  verifyRelay(acknowledged, 'connected', 0);
  barriers.onCleanup(async () => {
    closed = true;
    // A lost restore reply is indistinguishable from a command that never
    // arrived. Retry once with a higher number to fence the late command.
    try {
      await restore();
    } catch {
      // A competing controller can be several changes ahead. Even if the
      // status read fails, still try to restore after a lost first command.
      const current = await cleanupCommand('status', attempt).catch(() => null);
      if (current) attempt = Math.max(attempt, current.attempt);
      await restore();
    }
  });
  const initial = await sample('initial', 0, 1);
  return { initial, isolate: () => change('isolated'), recover: () => change('connected'),
    sample: () => sample('sample', attempt, ++samples) };
}
