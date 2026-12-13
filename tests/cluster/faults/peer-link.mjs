import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { peerPort } from './peer-relay.mjs';

export function peerLinkOptions() {
  return {
    composeOverlay: fileURLToPath(new URL('./peer-link.yml', import.meta.url)),
    configureNode: node => ({ advertisedAddress: 'peer-link:' + peerPort(node) }),
    nodeComposeResources: { cpus: 2 },
  };
}

// Each member uses its own store client. Count successful LISTs and heartbeat
// PUTs, not attempts or the control plane's view. A LIST can have completed
// before the node publishes its table, so also wait for a newer heartbeat of
// the other member in that table.
async function probe(cluster, node, peer) {
  const { nodeId, membership: m } = await cluster.state(node);
  assert.equal(nodeId, node, 'wrong probe source');
  assert.equal(m.backend, 'objectStore');
  assert.equal(m.leaseStatus, 'active', node + ' lease');
  assert.equal(m.selfExpired, false);
  assert.ok(m.epoch && m.instance);
  assert.equal(m.listConnected, true, node + ' bucket read');
  assert.equal(m.heartbeatConnected, true, node + ' bucket write');
  const other = m.members.find(member => member.nodeId === peer);
  assert.equal(other?.state, 'active', node + ' lost ' + peer);
  assert.equal(other.address, 'peer-link:' + peerPort(peer), 'peer is bypassing the fixture');
  return {
    node, peer, epoch: m.epoch, instance: m.instance,
    read: { lists: m.lists, failures: m.listFailures, connected: m.listConnected },
    write: { puts: m.heartbeatsWritten, failures: m.heartbeatFailures, connected: m.heartbeatConnected },
    refresh: { epoch: other.epoch, heartbeatUnixMs: other.heartbeatUnixMs },
  };
}

function checkContinuity(current, previous) {
  assert.equal(current.epoch, previous.epoch, current.node + ' changed epoch');
  assert.equal(current.instance, previous.instance, current.node + ' restarted');
  for (const field of ['read', 'write']) {
    assert.equal(current[field].failures, previous[field].failures, current.node + ' failed ' + field);
  }
}

function advanced(current, previous) {
  return current.read.lists > previous.read.lists && current.write.puts > previous.write.puts &&
    current.refresh.heartbeatUnixMs > previous.refresh.heartbeatUnixMs;
}

// One link per disposable project. Pass the case's F0B scope. For a flap,
// recover and isolate again. For sustained recovery, leave the path open and
// sample again after the case's stability boundary.
export async function peerLink(cluster, barriers, left, right) {
  assert.ok(left !== right && cluster.nodes.includes(left) && cluster.nodes.includes(right), 'invalid peer pair');
  let attempt = 0;
  let last;
  let closed = false;

  async function read(number) {
    barriers.signal.throwIfAborted();
    const pair = await Promise.all([probe(cluster, left, right), probe(cluster, right, left)]);
    assert.equal(number, attempt, 'superseded peer transition');
    assert.notEqual(pair[0].instance, pair[1].instance, 'shared membership instance');
    for (const [i, row] of pair.entries()) {
      assert.equal(row.refresh.epoch, pair[1 - i].epoch, row.node + ' sees a different epoch');
      if (last) checkContinuity(row, last[i]);
    }
    return pair;
  }

  function record(pair, phase, number) {
    for (const row of pair) {
      const position = row.peer + '/' + phase;
      for (const [operation, detail] of [
        ['bucket-read', row.read], ['bucket-write', row.write], ['membership-refresh', row.refresh],
      ]) {
        barriers.observe(barriers.step(row.node, operation, position, number), { epoch: row.epoch, ...detail });
      }
    }
  }

  async function sample(phase, number) {
    assert.ok(!closed, 'peer fixture closed');
    const before = await read(number);
    record(before, phase + '/begin', number || 1);
    const deadline = performance.now() + 30000;
    for (;;) {
      const after = await read(number);
      const progress = after.map((row, i) => {
        checkContinuity(row, before[i]);
        return advanced(row, before[i]);
      });
      if (progress.every(Boolean)) {
        record(after, phase + '/end', number || 1);
        last = after;
        return structuredClone(after);
      }
      assert.ok(performance.now() < deadline, 'no fresh bucket and membership evidence from ' +
        after.filter((_, i) => !progress[i]).map(row => row.node).join(', '));
      await delay(100, undefined, { signal: barriers.signal });
    }
  }

  async function change(state, cleanup = false) {
    assert.ok(!closed, 'peer fixture closed');
    closed = cleanup;
    const number = ++attempt;
    if (!cleanup) record(await read(number), 'before-' + state, number);
    const result = JSON.parse(await cluster.compose([
      'exec', '-T', 'peer-link', 'node', '/peer-relay.mjs', left, right, state, String(number),
    ], { cleanup }));
    assert.equal(number, attempt, 'superseded peer transition');
    assert.deepEqual([result.left, result.right, result.state, result.attempt], [left, right, state, number]);
    const step = barriers.step(left, 'peer-link', right + '/' + state, number);
    if (cleanup) return barriers.observe(step, result);
    await barriers.reach(step, result);
    assert.equal(number, attempt, 'superseded peer transition');
    return { ...result, evidence: await sample(state, number) };
  }

  barriers.onCleanup(() => change('connected', true));
  const initial = await sample('initial', attempt);
  return { initial, isolate: () => change('isolated'), recover: () => change('connected'),
    sample: () => sample('sample', attempt) };
}
