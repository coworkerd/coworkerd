import assert from 'node:assert/strict';
import { getDefaultHost, json } from './cluster.mjs';

// What a node listens on in docker/docker-compose.yml: the ingress, and the port for the other nodes.
const listeners = [8930, 8934];
// Nothing listens here, so a destination that is allowed shows as a failed connection.
const unused = 8931;

export function configureNodeAddresses() {
  return {
    egress: { clusterAddresses: ['apiserver:8940'], tcpPrivatePorts: ['1-65535'] },
    durableObjects: { processes: 0, peers: 0 },
  };
}

// A tenant with the private-network grant reaches no node's listener, at no address and by no name of any node, the one that
// it runs on included: neither by fetch() nor by connect().
export async function nodeAddresses(cluster) {
  const targets = [];
  let gateway;
  for (const node of cluster.nodes) {
    const container = await cluster.compose(['ps', '--quiet', node]);
    const networks = Object.values(JSON.parse(
      await cluster.command('docker', ['inspect', '--format', '{{json .NetworkSettings.Networks}}', container])));
    assert.equal(networks.length, 2, `${node} is on two networks`);
    for (const { IPAddress, Gateway } of networks) {
      assert.match(IPAddress, /^[0-9]+(\.[0-9]+){3}$/);
      targets.push(...listeners.map(port => `${IPAddress}:${port}`));
      gateway ||= Gateway;
    }
    targets.push(`${node}:8930`, `${node}-peer:8934`);
  }

  const tenant = await cluster.tenant('node-addresses');
  await cluster.grantPrivateNetwork(tenant);
  await cluster.deploy(tenant, 'probe', `import { connect } from 'cloudflare:sockets';
    export default { async fetch(request) {
      const targets = new URL(request.url).searchParams.get('targets').split(',');
      // connect() has the code in brackets after a text of its own.
      const said = async attempt => {
        try { return await attempt(); } catch (error) { return /EGRESS_[A-Z]+: [a-z-]+/.exec(error.message)?.[0] ?? error.message; }
      };
      return Response.json({ nodeId: request.cf.nodeId, answers: await Promise.all(targets.map(async target => ({
        target,
        fetch: await said(async () => 'status ' + (await fetch('http://' + target + '/')).status),
        connect: await said(async () => { await connect(target).opened; return 'opened'; }),
      }))) });
    } };`);

  const ask = async (node, asked) => {
    const answer = json(await getDefaultHost(cluster.urls[node], `/${tenant.name}/probe?targets=${asked}`,
      AbortSignal.timeout(20000)), 200, node);
    assert.equal(answer.nodeId, node);
    return answer.answers;
  };
  const both = (target, code) => ({ target, fetch: code, connect: code });
  for (const node of cluster.nodes)
    assert.deepEqual(await ask(node, targets), targets.map(target => both(target, 'EGRESS_DENIED: cluster')), `from ${node}`);

  // The grant is in effect, and both ways out work: a network's gateway is a private address and none of the cluster's.
  assert.ok(gateway, 'a network with a gateway');
  assert.deepEqual(await ask(cluster.nodes[0], [`${gateway}:${unused}`]), [both(`${gateway}:${unused}`, 'EGRESS_FAILED: connect')]);
}
