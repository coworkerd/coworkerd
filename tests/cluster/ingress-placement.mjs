import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request } from './cluster.mjs';
import { fixedNodeDescriptors } from './descriptor-budget.mjs';

async function checkIngressPlacement(cluster, enabled, { acceptingLoops = 0 } = {}) {
  for (const node of cluster.nodes) {
    const state = await cluster.state(node);
    assert.ok(!('loadBand' in state.placement), 'retired band is absent from placement state');
    assert.ok(!('effectiveBand' in state.memory) && !('thresholds' in state.memory),
      'retired whole-node band is absent from memory state');
    assert.equal(state.memory.daemonSampleIntervalMs, 500);
    assert.equal(state.memory.daemonSampleMaxAgeMs, 1500);
    assert.ok(state.memory.daemonBudgetBytes > 0, 'the daemon keeps its own memory budget');
    assert.equal(state.memory.daemonClaimHeadroomBytes,
      Math.min(Math.floor(state.memory.daemonBudgetBytes / 10), 512 * 1024 * 1024));
  }
  const tenant = await cluster.tenant('ingress-placement');
  const worker = 'where';
  const workerId = `${tenant.name}/${worker}`;
  await cluster.deploy(tenant, worker, `export default { fetch(request) {
    return Response.json({ nodeId: request.cf.nodeId });
  } };`);

  const home = enabled && await eventually('all ingresses agree on the Worker home', async () => {
    const homes = await Promise.all(cluster.nodes.map(async ingress => {
      const response = await request(cluster.urls[ingress], `/__coworkerd/placement?workers=${workerId}`,
        { token: cluster.management });
      const [placement] = json(response, 200, `placement at ${ingress}`);
      assert.deepEqual([...placement.candidates].sort(), cluster.nodes, `${ingress} sees every candidate`);
      return placement.home;
    }));
    assert.ok(cluster.nodes.includes(homes[0]));
    assert.ok(homes.every(node => node === homes[0]), `homes in ingress order: ${homes.join(', ')}`);
    return homes[0];
  });

  const executed = Object.fromEntries(await Promise.all(cluster.nodes.map(async ingress => {
    const response = await request(cluster.urls[ingress], `/${workerId}`);
    const { nodeId } = json(response, 200, `Worker request through ${ingress}`);
    return [ingress, nodeId];
  })));
  console.log(`Worker execution by ingress: ${JSON.stringify(executed)}`);
  const expected = Object.fromEntries(cluster.nodes.map(ingress => [ingress, home || ingress]));
  assert.deepEqual(executed, expected);
  if (enabled && acceptingLoops > 0) {
    const remoteCount = cluster.nodes.length - 1;
    const homeState = await cluster.state(home);
    assert.ok(homeState.processes.invocationDescriptors.peerInbound >= remoteCount,
      `${home} must hold inbound peer sessions from forwarding ingresses: ${JSON.stringify(homeState.processes.invocationDescriptors)}`);
    assert.ok(homeState.peerInbound.activeSessions >= remoteCount,
      `${home} must report active inbound peer sessions: ${JSON.stringify(homeState.peerInbound)}`);
    assert.equal(homeState.peerInbound.nativeGrants, remoteCount,
      `${home} must deliver every plain forwarded request as a loop native grant: ${JSON.stringify(homeState.peerInbound)}`);
    assert.equal(homeState.peerInbound.legacyFallbacks, 0,
      `${home} must not fall back to CONTROL LEGACY for plain forwarded requests: ${JSON.stringify(homeState.peerInbound)}`);
    assert.equal(homeState.receivedPeerInvocations, remoteCount,
      `${home} must not handle plain forwarded requests via CONTROL directly: receivedPeerInvocations=${homeState.receivedPeerInvocations}`);
    for (const ingress of cluster.nodes) {
      if (ingress === home) continue;
      const ingressState = await cluster.state(ingress);
      assert.ok(ingressState.processes.invocationDescriptors.peerOutbound >= 1,
        `${ingress} must hold an outbound loop peer session: ${JSON.stringify(ingressState.processes.invocationDescriptors)}`);
    }
  }
  if (!enabled) return;

  // Warm this same catalog version away from its home via a local Service
  // Binding. Both placements are eligible when the next ingress arrives.
  const callers = Array.from({ length: 32 }, (_, i) => `${tenant.name}/caller-${i}`);
  const placements = json(await request(cluster.urls[home], '/__coworkerd/placement?workers=' + callers.join(','),
    { token: cluster.management }), 200, 'caller homes');
  const caller = placements.find(row => row.home !== home);
  assert.ok(caller, 'a caller has a different home from the target');
  await cluster.deploy(tenant, caller.workerId.split('/')[1], `export default { fetch(request, env) {
    return env.WHERE.fetch('https://where.test/');
  } };`, { wrangler: { services: [{ binding: 'WHERE', service: worker }] } });
  const url = cluster.urls[caller.home];
  const warm = json(await request(url, '/' + caller.workerId), 200, 'local Binding primes the target');
  assert.equal(warm.nodeId, caller.home);
  const answer = json(await request(url, '/' + workerId), 200, 'ingress after local execution');
  const { p, decisions, hotVersions } = (await cluster.state(caller.home)).placement;
  assert.ok(p === 0 || p === 1, 'the fixture fixes the home choice');
  assert.equal(answer.nodeId, p === 0 ? caller.home : home);
  assert.ok(hotVersions.length >= 2, 'report both the caller and the locally invoked target');
  assert.ok(decisions[p === 0 ? 'localHot' : 'probabilityHome'] > 0, 'placement saw the selected hot version');
}

export const ingressPlacementDefault = cluster => checkIngressPlacement(cluster, false);
export const ingressPlacementEnabled = (cluster, options) => checkIngressPlacement(cluster, true, options);

async function placementWorker(cluster, { tenantName = 'ingress-saturation', source } = {}) {
  const tenant = await cluster.tenant(tenantName);
  const [home, ingress] = cluster.nodes;
  const names = Array.from({ length: 32 }, (_, i) => `where-${i}`);
  const placements = await eventually('the ingress sees all candidates', async () => {
    const path = `/__coworkerd/placement?workers=${names.map(name => `${tenant.name}/${name}`).join(',')}`;
    const rows = json(await request(cluster.urls[ingress], path, { token: cluster.management }), 200, 'placement');
    assert.deepEqual([...rows[0].candidates].sort(), cluster.nodes);
    return rows;
  });
  const index = placements.findIndex(row => row.home === home);
  assert.notEqual(index, -1, `one of the fixture names has home ${home}`);
  const name = names[index];
  const workerId = `${tenant.name}/${name}`;
  await cluster.deploy(tenant, name, source ?? `export default { async fetch(request) {
    if (new URL(request.url).searchParams.has('hold')) await new Promise(resolve => setTimeout(resolve, 8000));
    return Response.json({ nodeId: request.cf.nodeId });
  } };`);
  const call = (query = '') => request(cluster.urls[ingress], `/${workerId}${query}`, { timeout: 15000 });
  return { tenant, workerId, call, ranked: placements[index].candidates };
}

async function placementLogs(cluster, workerId, tag) {
  const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', ...cluster.nodes]);
  return logs.split('\n').filter(line => line.startsWith(`[${tag}] `))
    .map(line => JSON.parse(line.slice(tag.length + 3)))
    .filter(row => row.target?.startsWith(`${workerId}@`));
}

function assertSoftRefusal(attempt, nodeId, code) {
  assert.equal(attempt.nodeId, nodeId);
  assert.equal(attempt.saturationFallback, false);
  assert.ok(!('loadBand' in attempt.failure), 'retired band is absent from refusal JSON');
  assert.deepEqual({
    code: attempt.failure?.code, dispatched: attempt.failure?.dispatched, retryable: attempt.failure?.retryable,
  }, { code, dispatched: false, retryable: true });
}

const placementHoldTenant = 'ingress-hop-limit';
export const placementHoldWorker = placementHoldTenant + '/hold';
export const placementHoldBudget = {
  tenant: placementHoldTenant,
  leaseMs: 120_000,
  originTimeoutMs: 120_000,
  originSource: `
    const held = new Set();
    require('node:http').createServer((req, res) => {
      if (req.method === 'GET' && req.url === '/hold') {
        held.add(res);
        res.once('close', () => held.delete(res));
        res.write('held\\n');
      } else if (req.method === 'POST' && req.url === '/release') {
        const count = held.size;
        for (const stream of held) stream.end('released\\n');
        res.end(String(count));
      } else {
        res.writeHead(404).end();
      }
    }).listen(8080, '0.0.0.0');
  `,
};

const placementHopNativeSessions = 1;
const placementHopUpstreams = 2;
const placementHopSocketAllowance = placementHopNativeSessions + placementHopUpstreams;
// Preserve the three invocation credits after paying for fixed loop infrastructure.
export function placementHopDescriptorLimit(forwardingLoops) {
  return fixedNodeDescriptors(forwardingLoops, { count: 1 }) + placementHopSocketAllowance;
}

export async function ingressPlacementHopLimit(cluster) {
  const [home, ingress] = cluster.nodes;
  const { tenant, workerId, call, ranked } = await placementWorker(cluster, { tenantName: placementHoldTenant });
  const [third, fourth] = ranked.filter(node => node !== home && node !== ingress);
  const expected = [home, ingress, third];
  await cluster.deploy(tenant, 'hold', `export default { async fetch(request) {
    // One invocation owns both upstreams, so the setup uses exactly one
    // native session even when separate ingress connections choose other loops.
    const origins = await Promise.all(Array.from({ length: ${placementHopUpstreams} }, () =>
      fetch('http://budget-origin:8080/hold', { signal: request.signal })));
    const readers = origins.map(origin => origin.body.getReader());
    return new Response(new ReadableStream({
      async start(controller) {
        for (const reader of readers) {
          for (;;) {
            const { value, done } = await reader.read();
            if (done) break;
            controller.enqueue(value);
          }
        }
        controller.close();
      },
      cancel(reason) { return Promise.all(readers.map(reader => reader.cancel(reason))); },
    }), { headers: { 'x-execution-node': request.cf.nodeId } });
  } };`, { wrangler: { compatibility_flags: ['enable_request_signal'] } });
  const readBudget = async node => (await cluster.state(node)).processes.invocationDescriptors;
  // Deployment trials use CONTROL even with load checks disabled. Their idle
  // native session can overlap a new accepting-loop session, leaving only one
  // credit for the two upstreams. Establish the empty three-credit budget before
  // occupying it; never retry a failed held request or increase the allowance.
  const afterDeploy = Object.fromEntries(await Promise.all(cluster.nodes.map(async node =>
    [node, await readBudget(node)])));
  console.log(`Descriptor budgets after deployment: ${JSON.stringify(afterDeploy)}`);
  await eventually('deployment sessions return the complete three-credit budget', async () => {
    for (const node of cluster.nodes) {
      const budget = await readBudget(node);
      assert.equal(budget.limit, placementHopSocketAllowance, node);
      assert.equal(budget.native, 0, `${node}: deployment native sessions have retired`);
      assert.equal(budget.egressUpstream, 0, node);
      assert.equal(budget.remaining, placementHopSocketAllowance, node);
    }
  }, { timeout: 10_000, interval: 40 });
  const held = new AbortController();
  const signal = AbortSignal.any([cluster.signal, held.signal, AbortSignal.timeout(60_000)]);
  try {
    const streams = await Promise.all(expected.map(async node => {
      const { limit } = await readBudget(node);
      assert.equal(limit, placementHopSocketAllowance, `${node} has the configured shared descriptor allowance`);
      const response = await fetch(`${cluster.urls[node]}/${placementHoldWorker}`, { signal });
      assert.equal(response.status, 200,
        response.status === 200 ? undefined : `${node}: ${await response.text()}`);
      assert.equal(response.headers.get('x-execution-node'), node);
      const budget = await readBudget(node);
      assert.equal(budget.native, placementHopNativeSessions);
      assert.equal(budget.egressUpstream, placementHopUpstreams);
      assert.equal(budget.remaining, 0);
      return response;
    }));

    const result = json(await call(), 503, 'three capacity refusals exhaust default placement');
    assert.equal(result.code, 'PLACEMENT_EXHAUSTED');
    assert.equal(result.hopsExhausted, true);
    assert.equal(result.dispatched, false);
    assert.equal(result.retryable, true);
    assert.deepEqual(result.attempts.map(({ nodeId }) => nodeId), expected);
    for (const { failure } of result.attempts) {
      assert.equal(failure.code, 'OVERLOADED');
      assert.equal(failure.reason, 'node descriptors');
      assert.equal(failure.dispatched, false);
      assert.equal(failure.retryable, true);
    }
    const attempts = (await placementLogs(cluster, workerId, 'attempt')).sort((a, b) => a.attempt - b.attempt);
    assert.deepEqual(attempts.map(row => row.nodeId), expected);
    assert.ok(attempts.every(row => row.retryable && !row.saturationFallback));
    const { treeId } = attempts[0];
    for (const node of cluster.nodes) {
      const records = (await cluster.state(node)).executions.filter(row => row.treeId === treeId);
      assert.deepEqual(records.map(row => row.dispatched), node === fourth ? [] : [false], node);
    }

    const direct = await request(cluster.urls[fourth], `/${workerId}`);
    assert.equal(json(direct, 200, 'skipped candidate has capacity for the same Worker').nodeId, fourth);
    console.log(`Capacity refusals on ${expected.join(', ')} exhausted placement. ${fourth} served the direct control`);

    const released = await cluster.compose(['exec', '-T', 'budget-origin', 'node', '-e', `
      fetch('http://127.0.0.1:8080/release', { method: 'POST', signal: AbortSignal.timeout(5000) })
        .then(async response => console.log(await response.text()));
    `], { timeout: 10000 });
    assert.equal(released, String(streams.length * placementHopUpstreams),
      'both upstreams of every held invocation remained open until explicit release');
    await Promise.all(streams.map(async response => {
      assert.equal(await response.text(), 'held\nreleased\n'.repeat(placementHopUpstreams));
    }));
    await eventually('the shared native sessions and upstream descriptors return', async () => {
      const budgets = await Promise.all(expected.map(readBudget));
      for (const budget of budgets) {
        assert.equal(budget.native, 0);
        assert.equal(budget.egressUpstream, 0);
      }
    }, { timeout: 5000 });
    console.log(`Explicitly released ${released} streams and recovered all native descriptors`);
  } finally {
    held.abort();
  }
}

export async function ingressPlacementSaturation(cluster) {
  const [home, ingress, idle] = cluster.nodes;
  const { workerId, call } = await placementWorker(cluster);
  assert.equal(json(await call(), 200, 'call finds an idle candidate').nodeId, idle);
  const attempts = (await placementLogs(cluster, workerId, 'attempt')).sort((a, b) => a.attempt - b.attempt);
  assert.equal(attempts.length, 3);
  assertSoftRefusal(attempts[0], home, 'NODE_CPU_SATURATED');
  assertSoftRefusal(attempts[1], ingress, 'NODE_CPU_SATURATED');
  assert.equal(attempts[2].nodeId, idle);
  assert.equal(attempts[2].failure, null);
  const executions = await placementLogs(cluster, workerId, 'execution');
  assert.deepEqual(executions.map(row => [row.treeId, row.nodeId]), [[attempts[0].treeId, idle]]);
  console.log(`Full CPU on ${home} and ${ingress}, executed once on ${idle}`);

  // The ingress has a live peer connection from the successful call. Pause the receiver after
  // that connection was established so the next open goes unanswered.
  await cluster.compose(['pause', idle]);
  try {
    const uncertain = json(await call(), 503, 'an unanswered peer open ends placement');
    assert.equal(uncertain.code, 'RESULT_UNCERTAIN');
    const additional = (await placementLogs(cluster, workerId, 'attempt'))
      .filter(row => row.treeId !== attempts[0].treeId).sort((a, b) => a.attempt - b.attempt);
    assert.equal(additional.length, 3);
    assertSoftRefusal(additional[0], home, 'NODE_CPU_SATURATED');
    assertSoftRefusal(additional[1], ingress, 'NODE_CPU_SATURATED');
    assert.equal(additional[2].nodeId, idle);
    assert.equal(additional[2].failure?.code, 'RESULT_UNCERTAIN');
    assert.equal(additional[2].retryable, false);
  } finally {
    await cluster.compose(['unpause', idle]);
  }
}

export async function ingressPlacementAllBusy(cluster) {
  const [home, ingress] = cluster.nodes;
  const { workerId, call, ranked } = await placementWorker(cluster);
  const [peer, skipped] = ranked.filter(node => node !== home && node !== ingress);
  const candidates = [home, ingress, peer];
  const readRoots = () => Promise.all(candidates.map(async node =>
    (await cluster.state(node)).placement.inFlight.roots));
  for (const node of candidates) {
    assert.equal(json(await call(), 200, 'all-busy fallback with equal health priority').nodeId, node);
    await eventually('every root slot was released', async () => assert.deepEqual(await readRoots(), [0, 0, 0]));
  }

  const attempts = await placementLogs(cluster, workerId, 'attempt');
  assert.ok(attempts.every(row => row.nodeId !== skipped), 'fallback stays within the first-pass candidates');
  const firstPass = [[home, 'NODE_CPU_SATURATED'], [ingress, 'NODE_CPU_SATURATED'], [peer, 'NODE_CPU_SATURATED']];
  const fallbacks = attempts.filter(row => row.saturationFallback);
  assert.equal(fallbacks.length, candidates.length);
  for (const fallback of fallbacks) {
    const probes = attempts.filter(row => row.treeId === fallback.treeId && !row.saturationFallback)
      .sort((a, b) => a.attempt - b.attempt);
    assert.equal(probes.length, firstPass.length);
    firstPass.forEach(([node, code], i) => assertSoftRefusal(probes[i], node, code));
    assert.equal(fallback.failure, null);
  }
  const executions = await placementLogs(cluster, workerId, 'execution');
  assert.deepEqual(new Map(executions.map(row => [row.treeId, row.nodeId])),
    new Map(fallbacks.map(row => [row.treeId, row.nodeId])));
  assert.equal(executions.length, candidates.length, 'each root executes once');

  const held = [];
  try {
    for (let count = 1; count <= 6; ++count) {
      const response = call('?hold');
      // Keep a rejection observed while checking the slots through state.
      response.catch(() => {});
      held.push(response);
      await eventually(`fallback filled ${count} root slots evenly`, async () => {
        const roots = await readRoots();
        assert.equal(roots.reduce((sum, value) => sum + value, 0), count);
        assert.ok(Math.max(...roots) - Math.min(...roots) <= 1, `in-flight roots: ${roots}`);
      }, { timeout: 5000 });
    }
    json(await call(), 200, 'another call runs while the waiting calls retain their contexts');
  } finally {
    const served = await Promise.all(held.map(async response => json(await response, 200, 'held root').nodeId));
    if (held.length === 6) assert.deepEqual(served.sort(), [...candidates, ...candidates].sort());
  }
  console.log('All-busy placement balanced the waiting calls and allowed a short call to finish beside them');
}

export const placementStreamWorker = 'saturation-neighbor/idle-stream';

// Every candidate reports the same injected CPU pressure. The second pass must
// rotate equal-health candidates once each even while another tenant holds 24
// streams on the peer: a held stream is not a load reading or a sorting weight.
export async function ingressPlacementUnrelatedStreams(cluster) {
  const [home, ingress, peer] = cluster.nodes;
  const { call } = await placementWorker(cluster);
  const streamCount = 24;
  const tenant = await cluster.tenant('saturation-neighbor');
  await cluster.deploy(tenant, 'idle-stream', `export default { fetch(request) {
    return new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(request.cf.nodeId));
        setTimeout(() => controller.close(), 20000);
      },
    }));
  } };`);
  const controller = new AbortController();
  const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(25000)]);
  const readRoots = async () => (await cluster.state(peer)).placement.inFlight.roots;
  try {
    const readers = await Promise.all(Array.from({ length: streamCount }, async () => {
      const response = await fetch(`${cluster.urls[peer]}/${placementStreamWorker}`, { signal });
      assert.equal(response.status, 200);
      const reader = response.body.getReader();
      const { value } = await reader.read();
      assert.equal(Buffer.from(value).toString(), peer);
      return reader;
    }));
    assert.equal(await readRoots(), streamCount);

    for (const node of [home, ingress, peer]) {
      const response = json(await call(), 200, 'all-busy fallback with unrelated idle streams');
      assert.equal(response.nodeId, node, 'equal-health CPU fallback rotates through every node despite held peer streams');
      await eventually('the hot root released its slot and all idle streams remain', async () => {
        assert.equal(await readRoots(), streamCount);
        assert.equal((await cluster.state(home)).placement.inFlight.roots, 0);
        assert.equal((await cluster.state(ingress)).placement.inFlight.roots, 0);
      });
    }
    await Promise.all(readers.map(async reader => assert.equal((await reader.read()).done, true)));
    await eventually('the completed streams released their slots', async () => assert.equal(await readRoots(), 0),
      { timeout: 8000 });
  } finally {
    controller.abort();
  }
}
