import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';

// One management response per node per pass. Never reuse a clear result from
// an earlier pass, or access the Worker to test readiness.
async function sample(cluster) {
  const { nodes } = cluster;
  const states = await Promise.all(nodes.map(async node => {
    const state = await cluster.state(node);
    const membership = state?.membership;
    const started = state?.server?.startedAtUnixMs;
    assert.ok(state?.nodeId === node && Number.isSafeInteger(started) && started > 0, node + ' invalid server identity');
    const held = state?.durableShards?.held?.count;
    const gaps = state?.durableLog?.data?.shortfalls;
    assert.ok(Array.isArray(membership?.members) && typeof membership.epoch === 'string' &&
      membership.epoch && typeof membership.instance === 'string' && membership.instance, node + ' invalid membership');
    assert.ok(Number.isSafeInteger(held) && held >= 0, node + ' invalid durableShards.held.count');
    assert.ok(Array.isArray(gaps), node + ' missing durableLog.data.shortfalls');
    const shortfalls = gaps.map(gap => {
      const { recordedPartners, defaultPartners } = gap ?? {};
      assert.ok(Number.isSafeInteger(recordedPartners) && recordedPartners >= 0 &&
        Number.isSafeInteger(defaultPartners) && recordedPartners < defaultPartners, node + ' invalid shortfall');
      return { recordedPartners, defaultPartners };
    });
    return { membership, started, held, shortfalls };
  }));
  const active = states.every(({ membership }) => {
    const live = membership.members.filter(m => m.state === 'active' && m.durableProcesses > 0);
    return membership.leaseStatus === 'active' && live.length === nodes.length && nodes.every((node, i) =>
      live.some(m => m.nodeId === node && m.epoch === states[i].membership.epoch));
  });
  const counts = Object.fromEntries(nodes.map((node, i) => {
    const { held, shortfalls } = states[i];
    return [node, { held, shortfalls }];
  }));
  return { active, counts, states };
}

// Use elapsed time on the observer, never the difference between the host
// clock and the VM clock. A changed process or lost membership resets proof.
function observeUptime(nodes, states, active, uptime, at) {
  if (!active) uptime.clear();
  return Object.fromEntries(nodes.map((node, i) => {
    const { started, membership: { instance, epoch } } = states[i];
    const previous = uptime.get(node);
    if (active && (!previous || previous.started !== started ||
        previous.instance !== instance || previous.epoch !== epoch)) {
      uptime.set(node, { started, instance, epoch, since: at });
    }
    return [node, active ? Math.floor(at - uptime.get(node).since) : 0];
  }));
}

export async function rollNode(cluster, step, replace, emit, options) {
  // An observation window can separate stops. Check again just before drain.
  const now = options.now ?? (() => performance.now());
  const { instance: previous, heldTotal } = await waitForPartners(cluster, {
    ...step, when: 'before-stop', targetHeld: options.targetHeld,
  }, emit, options);
  const stoppedAt = now();
  const instance = await replace(step.node, step.policy, previous, step.round);
  assert.ok(instance && instance !== previous, step.node + ' did not restart');
  await waitForPartners(cluster, { ...step, when: 'after-start', instance, targetHeld: heldTotal }, emit, options);
  emit('ready', { ...step, heldTotal, stopToReadyMs: Math.round(now() - stoppedAt) });
  return heldTotal;
}

export async function waitForPartners(cluster, step, emit, {
  now = () => performance.now(), sleep = delay, timeout = 180000, uptime = new Map(),
} = {}) {
  const index = cluster.nodes.indexOf(step.node);
  assert.ok(index >= 0);
  const start = now();
  let memberAt, stableAt, coveredAt;
  for (;;) {
    const { active, counts, states } = await sample(cluster);
    const instance = states[index].membership.instance;
    if (step.instance) assert.equal(instance, step.instance, step.node + ' changed instance during roll');
    const at = now();
    const upMs = observeUptime(cluster.nodes, states, active, uptime, at);
    const stable = active && (step.when !== 'before-stop' ||
      cluster.nodes.every(node => node === step.node || upMs[node] >= 60000));
    if (active) memberAt ??= at;
    if (stable) stableAt ??= at;
    else stableAt = undefined;
    const covered = stable && states.every(s => s.shortfalls.length === 0);
    if (covered) coveredAt ??= at;
    else coveredAt = undefined;
    const heldTotal = states.reduce((sum, state) => sum + state.held, 0);
    // Three occupied shards leave no room for rounding away a missing one.
    const clear = covered && (step.targetHeld === undefined || heldTotal === step.targetHeld);
    const result = {
      ...step, active, upMs, counts, heldTotal, held: counts[step.node].held,
      membershipMs: Math.round((memberAt ?? at) - start),
      uptimeWaitMs: memberAt === undefined ? null : Math.round((stableAt ?? at) - memberAt),
      shortfallWaitMs: stableAt === undefined ? null : Math.round((coveredAt ?? at) - stableAt),
      heldWaitMs: coveredAt === undefined ? null : Math.round(at - coveredAt),
      waitMs: Math.round(at - start),
    };
    if (at - start >= timeout) {
      emit('partners-timeout', result);
      throw new Error(step.node + ' timed out waiting for membership, uptime, empty shortfalls and restored held count');
    }
    emit(clear ? 'partners-ready' : 'partners-waiting', result);
    if (clear) return { instance, heldTotal };
    await sleep(500);
  }
}

// Only after the last upgrade. A node that saw an older owner has a ten
// minute hold from its last sighting. Do not charge it to the merge timer.
export async function waitForCompaction(cluster, emit, {
  now = () => performance.now(), sleep = delay, timeout = 900000,
} = {}) {
  const start = now();
  let last;
  for (;;) {
    const waiting = await Promise.all(cluster.nodes.map(async node => {
      const reason = (await cluster.state(node)).durableLog?.compactionWait;
      assert.equal(typeof reason, 'string', node + ' missing durableLog.compactionWait');
      return reason !== '';
    }));
    const blocked = cluster.nodes.filter((_, i) => waiting[i]);
    const elapsedMs = Math.round(now() - start);
    if (elapsedMs >= timeout) {
      emit('compaction-timeout', { blocked, elapsedMs });
      throw new Error('U1 compaction eligibility timed out');
    }
    if (!blocked.length) {
      emit('compaction-eligible', { elapsedMs });
      return;
    }
    if (String(blocked) !== last) emit('compaction-waiting', { blocked, elapsedMs });
    last = String(blocked);
    await sleep(5000);
  }
}
