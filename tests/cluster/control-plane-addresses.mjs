import assert from 'node:assert/strict';
import { eventually, getDefaultHost, json, request } from './cluster.mjs';

const tenantName = 'cp-addresses';

export function configureControlPlaneAddresses() {
  return {
    egress: {
      defaultPolicy: 'deny',
      clusterAddresses: ['apiserver:8940'],
    },
    durableObjects: { processes: 0, peers: 0 },
  };
}

export async function controlPlaneAddresses(cluster) {
  // Isolation must work with no advertised addresses in the bucket.
  for (const node of cluster.nodes) {
    assert.deepEqual((await cluster.state(node)).controlPlane.instances, []);
  }

  // POST /__coworkerd/control-plane was removed from the peer listener.
  const peerAddress = await cluster.compose(['port', cluster.nodes[0], '8934']);
  const postAnswer = await request(`http://${peerAddress}`, '/__coworkerd/control-plane', {
    method: 'POST',
    token: cluster.management,
    body: { instance: 'spoof:1', addresses: ['203.0.113.5'] },
  });
  assert.equal(postAnswer.status, 404, `expected 404 for removed endpoint, got ${postAnswer.status}: ${postAnswer.text}`);

  // Even with egress.privateNetwork granted, tenant code must be refused as cluster.
  const tenant = await cluster.tenant(tenantName);
  await cluster.grantPrivateNetwork(tenant);
  await cluster.deploy(tenant, 'probe', `export default { async fetch(request) {
    try {
      const response = await fetch('http://apiserver:8940/v1/status');
      return Response.json({ nodeId: request.cf.nodeId, status: response.status });
    } catch (error) {
      return Response.json({ nodeId: request.cf.nodeId, error: error.message });
    }
  } };`);

  const probeAll = async label => {
    for (const node of cluster.nodes) {
      const answer = json(await getDefaultHost(cluster.urls[node], `/${tenant.name}/probe`, AbortSignal.timeout(10000)), 200,
        `${node} ${label}`);
      assert.deepEqual(answer, { nodeId: node, error: 'EGRESS_DENIED: cluster' }, `${node} ${label}`);
    }
  };
  await probeAll('with store available');

  // Configured addresses survive a store outage and an egress refresh.
  const beforeOutage = Object.fromEntries(await Promise.all(cluster.nodes.map(async node => [node, await cluster.state(node)])));
  let storageStopped = false;
  try {
    await cluster.compose(['stop', 'storage']);
    storageStopped = true;

    await eventually('all nodes observe listing failures and complete an egress refresh while store is down', async () => {
      for (const node of cluster.nodes) {
        const current = await cluster.state(node);
        assert.ok(current.membership.listFailures >= beforeOutage[node].membership.listFailures + 2,
          `${node} listFailures=${current.membership.listFailures}`);
        assert.ok(current.egress.cluster.refreshes > beforeOutage[node].egress.cluster.refreshes,
          `${node} refreshes=${current.egress.cluster.refreshes}`);
        assert.deepEqual(current.controlPlane.instances, []);
      }
    }, { timeout: 20000, interval: 500 });

    await probeAll('while store is unavailable');
    await cluster.startStorage();
    storageStopped = false;
  } finally {
    if (storageStopped) {
      await cluster.startStorage({ waitForReady: false }).catch(error => {
        console.error(`Failed to restart storage during cleanup: ${error.message}`);
      });
    }
  }

  await eventually('all nodes resume listing the store', async () => {
    for (const node of cluster.nodes) {
      const current = await cluster.state(node);
      assert.equal(current.membership.listConnected, true, `${node} listConnected`);
      assert.deepEqual(current.controlPlane.instances, []);
    }
  }, { timeout: 30000, interval: 500 });

  await probeAll('after store recovers');
}
