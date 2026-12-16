import assert from 'node:assert/strict';
import { eventually, getDefaultHost, json, request } from './cluster.mjs';

const tenantName = 'cp-addresses';

export function configureControlPlaneAddresses() {
  return {
    egress: {
      defaultPolicy: 'deny',
      clusterAddresses: [],
    },
    durableObjects: { processes: 0, peers: 0 },
  };
}

export async function controlPlaneAddresses(cluster) {
  // Nodes read control-plane registrations before opening tenant ingress.
  const initialStates = await Promise.all(cluster.nodes.map(async node => [node, await cluster.state(node)]));
  const initialByNode = Object.fromEntries(initialStates);
  for (const node of cluster.nodes) {
    const cp = initialByNode[node].controlPlane;
    assert.equal(cp.instances.length, 1, `${node} initial controlPlane: ${JSON.stringify(cp)}`);
    const entry = cp.instances[0];
    assert.match(entry.id, /^[0-9a-f]{32}$/);
    assert.ok(entry.instance.length > 0);
    assert.ok(entry.addresses.length > 0);
    assert.equal(typeof entry.ageMs, 'number');
    assert.ok(entry.ageMs >= 0);
  }
  const registrationId = initialByNode[cluster.nodes[0]].controlPlane.instances[0].id;

  // POST /__coworkerd/control-plane was removed from the peer listener.
  const peerAddress = await cluster.compose(['port', cluster.nodes[0], '8934']);
  const postAnswer = await request(`http://${peerAddress}`, '/__coworkerd/control-plane', {
    method: 'POST',
    token: cluster.management,
    body: { instance: 'spoof:1', addresses: ['203.0.113.5'] },
  });
  assert.equal(postAnswer.status, 404, `expected 404 for removed endpoint, got ${postAnswer.status}: ${postAnswer.text}`);

  // Even with clusterAddresses empty and egress.privateNetwork granted, tenant code must be refused as cluster.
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

  // Stop the object store: nodes keep the last control-plane addresses across failed listings and egress refreshes.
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
        const entry = current.controlPlane.instances.find(item => item.id === registrationId);
        assert.ok(entry, `${node} dropped controlPlane registration during outage`);
        assert.ok(entry.ageMs > beforeOutage[node].controlPlane.instances[0].ageMs,
          `${node} controlPlane ageMs did not advance: before=${beforeOutage[node].controlPlane.instances[0].ageMs} after=${entry.ageMs}`);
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
      assert.ok(current.controlPlane.instances.some(item => item.id === registrationId),
        `${node} missing controlPlane registration after recovery`);
    }
  }, { timeout: 30000, interval: 500 });

  await probeAll('after store recovers');
}
