import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { eventually, getDefaultHost, json, request } from './cluster.mjs';

const tenantName = 'summary-check';

export function configureNodeStateSummary() {
  return {
    egress: {
      defaultPolicy: 'deny',
      // The control plane no longer registers itself in the bucket: its address is configured.
      clusterAddresses: ['apiserver:8940'],
    },
    durableObjects: { processes: 0, peers: 0 },
  };
}

// An unreachable node retains its last summary. It cannot confirm a new
// deployment while the membership listing is unavailable.
export function assertReportedPosition(node, writer, sequence) {
  assert.equal(node.storage.appliedTenantsRevision, null);
  const {progress} = node.deployment;
  assert.equal(progress.coverage, 'loaded');
  const reported = progress.through[writer];
  assert.match(reported, /^[1-9][0-9]*$/, `${node.nodeId} missing position for ${writer}`);
  assert.ok(BigInt(reported) >= BigInt(sequence), `${node.nodeId} behind ${writer} at ${sequence}`);
}

export async function nodeStateSummary(cluster) {
  const proxyStats = async () => {
    const addr = await cluster.compose(['port', 'trial-only-proxy', '18000']);
    return json(await request(`http://${addr}`, '/stats'), 200, 'trial-only-proxy stats');
  };

  // 1. Control plane can reach nodes for trial loads only; /v1/status and /v1/nodes still return complete state
  //    from the object store with zero blocked (/__coworkerd/state) calls through the proxy.
  await eventually('all nodes report ready processes in /v1/status and /v1/nodes from the object store', async () => {
    const status = await cluster.api('/v1/status');
    assert.deepEqual(status.nodes.map(n => n.nodeId).sort(), cluster.nodes);
    for (const node of status.nodes) {
      assert.equal(node.reachable, true, JSON.stringify(node));
      assert.equal(typeof node.summaryAgeMs, 'number');
      assert.ok(node.summaryAgeMs >= 0);
      assert.ok(node.processes.some(p => p.state === 'ready'), `${node.nodeId} processes: ${JSON.stringify(node.processes)}`);
    }
    const detail = await cluster.api('/v1/nodes');
    for (const node of detail.nodes) {
      assert.equal(node.reachable, true, JSON.stringify(node));
      assert.equal(node.usage, null);
      assert.equal(node.tenants, null);
      assert.equal(typeof node.summaryAgeMs, 'number');
      assert.ok(Array.isArray(node.suspects));
      assert.ok(node.configuration && typeof node.configuration.count === 'number');
      assert.ok(node.sandbox && typeof node.sandbox.mode === 'string');
    }
  }, { timeout: 20000, interval: 300 });

  // 2. Deploy a Worker with trial load enabled: deployment confirms the exact writer position promptly via stored
  //    summaries, and tenant code still cannot reach the control plane (EGRESS_DENIED: cluster).
  const tenant = await cluster.tenant(tenantName);
  await cluster.grantPrivateNetwork(tenant);
  const workerDir = join(cluster.directory, 'summary-deploy');
  await mkdir(workerDir, { recursive: true });
  await Promise.all([
    writeFile(join(workerDir, 'index.js'), `export default { async fetch(request) {
      try {
        const response = await fetch('http://apiserver:8940/v1/status');
        return Response.json({ nodeId: request.cf.nodeId, status: response.status });
      } catch (error) {
        return Response.json({ nodeId: request.cf.nodeId, error: error.message });
      }
    } };`),
    writeFile(join(workerDir, 'wrangler.json'), JSON.stringify({
      name: 'probe', main: 'index.js', compatibility_date: '2026-10-01',
    })),
    writeFile(join(workerDir, 'cowctl.json'), JSON.stringify({
      tenant: tenant.name, controlPlane: cluster.urls.apiserver, ingress: cluster.urls[cluster.nodes[0]], worker: 'probe',
    })),
  ]);
  const deployOut = await cluster.runCowctl(['deploy', '--version', 'v1'], { cwd: workerDir, token: tenant.token });
  const confirmation = /^  confirmed by 3 nodes \(writer ([0-9a-f]{16}), sequence ([1-9][0-9]*)\)/m.exec(deployOut);
  assert.ok(confirmation, `deploy did not confirm all nodes:\n${deployOut}`);
  const [, writer, sequence] = confirmation;

  const statsAfterDeploy = await proxyStats();
  assert.ok(statsAfterDeploy.trialRequests >= 1, `expected trial load via proxy: ${JSON.stringify(statsAfterDeploy)}`);
  assert.equal(statsAfterDeploy.blockedRequests, 0,
    `apiserver must not call non-trial node endpoints: ${JSON.stringify(statsAfterDeploy)}`);

  // Tenant /v1/status includes summaryAgeMs and reduced version ({server}).
  const tenantStatus = await cluster.api('/v1/status', { token: tenant.token });
  for (const node of tenantStatus.nodes) {
    assert.equal(node.reachable, true);
    assert.equal(typeof node.summaryAgeMs, 'number');
    assert.deepEqual(Object.keys(node.version), ['server']);
    assert.equal(node.address, undefined);
  }

  const probeAll = async label => {
    for (const node of cluster.nodes) {
      const answer = json(await getDefaultHost(cluster.urls[node], `/${tenant.name}/probe`, AbortSignal.timeout(10000)), 200,
        `${node} ${label}`);
      assert.deepEqual(answer, { nodeId: node, error: 'EGRESS_DENIED: cluster' }, `${node} ${label}`);
    }
  };
  await probeAll('with store available');

  // Direct operator GET /__coworkerd/state still works on each node.
  const directState = await cluster.state(cluster.nodes[0]);
  assert.equal(directState.nodeId, cluster.nodes[0]);

  // 3. Store unavailable: the configured control-plane address stays in force, /v1/status & /v1/nodes advance summaryAgeMs,
  //    and once heartbeat age passes TTL + grace (4 s + 3.5 s = 7.5 s), reachable flips from true to false with
  //    problem naming since when the store could not be read while last known fields + age stay (and cowctl prints them).
  const adminCliDir = join(cluster.directory, 'summary-admin-cli');
  await mkdir(adminCliDir, { recursive: true });
  await writeFile(join(adminCliDir, 'cowctl.json'), JSON.stringify({ controlPlane: cluster.urls.apiserver }));

  const beforeOutageStatus = await cluster.api('/v1/status');
  for (const node of beforeOutageStatus.nodes) assertReportedPosition(node, writer, sequence);
  const beforeAgeByNode = Object.fromEntries(beforeOutageStatus.nodes.map(n => [n.nodeId, n.summaryAgeMs]));
  let storageStopped = false;
  try {
    await cluster.compose(['stop', 'storage']);
    storageStopped = true;

    // Immediately during outage (within TTL + grace): reachable stays true while summaryAgeMs advances.
    await eventually('outage status still reachable within TTL + grace with advancing summaryAgeMs', async () => {
      const current = await cluster.api('/v1/status');
      for (const node of current.nodes) {
        assert.ok(node.summaryAgeMs > beforeAgeByNode[node.nodeId],
          `${node.nodeId} summaryAgeMs did not advance: ${beforeAgeByNode[node.nodeId]} -> ${node.summaryAgeMs}`);
      }
    }, { timeout: 5000, interval: 300 });

    // Tenant code still cannot reach control plane while store is down.
    await probeAll('while store is unavailable');

    // Past TTL + grace (7.5 s): reachable flips to false on every node, problem names since when store could not be read,
    // and last known fields + advancing summaryAgeMs remain in /v1/status and /v1/nodes.
    await eventually('reachable flips to false during store outage while keeping last known fields and age', async () => {
      const status = await cluster.api('/v1/status');
      const nodesAnswer = await cluster.api('/v1/nodes');
      for (const list of [status.nodes, nodesAnswer.nodes]) {
        assert.deepEqual(list.map(n => n.nodeId).sort(), cluster.nodes);
        for (const node of list) {
          assert.equal(node.reachable, false, `${node.nodeId}: ${JSON.stringify(node)}`);
          assert.match(node.problem, /object store could not be read since \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z/);
          assert.ok(node.summaryAgeMs > beforeAgeByNode[node.nodeId] + 5000, `${node.nodeId} summaryAgeMs=${node.summaryAgeMs}`);
          assert.ok(node.lastHeartbeatAgeMs > 7500, `${node.nodeId} lastHeartbeatAgeMs=${node.lastHeartbeatAgeMs}`);
          assert.ok(node.version?.server, `${node.nodeId} missing last known version`);
          assertReportedPosition(node, writer, sequence);
          assert.ok(Array.isArray(node.processes) && node.processes.length > 0, `${node.nodeId} missing last known processes`);
        }
      }
    }, { timeout: 20000, interval: 400 });

    const statusCli = await cluster.runCowctl(['status'], { cwd: adminCliDir, token: cluster.admin });
    assert.match(statusCli, /unreachable at .*: object store could not be read since /);
    assert.match(statusCli, /last known \(summary .* old\): coworkerd /);
    const nodeListCli = await cluster.runCowctl(['node', 'list'], { cwd: adminCliDir, token: cluster.admin });
    assert.match(nodeListCli, /unreachable at .*: object store could not be read since /);
    assert.match(nodeListCli, /last known \(summary .* old\): coworkerd /);
    await cluster.startStorage();
    storageStopped = false;
  } finally {
    if (storageStopped) {
      await cluster.startStorage({ waitForReady: false }).catch(error => {
        console.error(`Failed to restart storage during cleanup: ${error.message}`);
      });
    }
  }

  // 4. After store recovers, reachable transitions back to true and proxy still saw zero blocked calls.
  await eventually('all nodes recover to reachable: true after store restarts', async () => {
    const status = await cluster.api('/v1/status');
    for (const node of status.nodes) {
      assert.equal(node.reachable, true, JSON.stringify(node));
      assert.equal(node.problem, undefined);
    }
  }, { timeout: 30000, interval: 500 });

  const finalStats = await proxyStats();
  assert.equal(finalStats.blockedRequests, 0,
    `apiserver must never call non-trial endpoints on nodes: ${JSON.stringify(finalStats)}`);
  await probeAll('after store recovers');
}
