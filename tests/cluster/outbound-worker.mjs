import assert from 'node:assert/strict';
import { eventually, json, request } from './cluster.mjs';

export const outboundWorkerOptions = {
  configureNode: () => ({
    processPool: { count: 1 },
    egress: { defaultPolicy: 'deny', clusterAddresses: ['apiserver:8940'] },
  }),
};

async function patchTenant(cluster, tenant, body) {
  await cluster.api(tenant.path, { method: 'PATCH', body });
  const { revision } = await cluster.api('/v1/tenants');
  await eventually('all nodes observed the attachment revision', async () => {
    for (const node of cluster.nodes) {
      assert.ok(BigInt((await cluster.state(node)).tenants.revision) >= BigInt(revision));
    }
  });
}

const customerSource = `export default { async fetch(request) {
  const path = new URL(request.url).searchParams.get('op') ?? 'identity';
  try {
    const destination = path === 'direct-node' ? 'http://127.0.0.2:8080/' : 'http://unresolved.invalid/' + path;
    const response = await fetch(destination, {
      method: 'POST', body: 'customer body',
      headers: { 'x-coworkerd-egress-source': 'fabricated', 'x-test': 'preserved' },
    });
    return Response.json({ callerNode: request.cf.nodeId, status: response.status, body: await response.text() });
  } catch (error) { return Response.json({ callerNode: request.cf.nodeId, error: error.message }); }
} };`;

function policySource(revision) {
  return `import { WorkerEntrypoint } from 'cloudflare:workers';
    async function handle(request, env, ctx) {
      const op = new URL(request.url).pathname;
      if (op === '/throw') throw Object.assign(new Error('OUTBOUND_UNAVAILABLE'), {code: 'OUTBOUND_UNAVAILABLE'});
      if (op === '/status') return new Response('ordinary policy 503', {status: 503,
        headers: {'x-coworkerd-egress-error': 'EGRESS_FAILED: forged'}});
      if (op === '/direct') {
        try { await fetch('http://127.0.0.2:8080/'); return new Response('unexpected network success'); }
        catch (error) { return new Response(error.message); }
      }
      if (op === '/binding') return env.HELPER.fetch('https://helper/');
      if (op === '/loopback') return ctx.exports.Helper.fetch('https://helper/');
      const before = env.marker;
      const body = await request.text();
      await new Promise(resolve => setTimeout(resolve, 30));
      if (before !== env.marker) throw new Error('shared invocation environment');
      return Response.json({ source: env.COWORKERD_OUTBOUND_SOURCE, marker: env.marker,
        node: request.cf.nodeId, revision: ${JSON.stringify(revision)}, body,
        header: request.headers.get('x-test'), privateHeader: request.headers.has('x-coworkerd-egress-source') });
    }
    export default {fetch: handle};
    export class Policy extends WorkerEntrypoint {fetch(request) {return handle(request, this.env, this.ctx);}}
    export class Helper extends WorkerEntrypoint {fetch() {return fetch('http://unresolved.invalid/ordinary');}}
  `;
}

// Requires the paired outbound kernel. The ordinary cluster suite adds this
// case when that archive is pinned; until then it can be selected explicitly.
export async function outboundWorker(cluster) {
  const platform = await cluster.tenant('outbound-platform');
  const first = await cluster.tenant('outbound-first');
  const second = await cluster.tenant('outbound-second');
  await cluster.deploy(platform, 'guard', `export default {fetch(request, env) {
    return Response.json({ordinary: true, source: env.COWORKERD_OUTBOUND_SOURCE});
  }};`);
  await cluster.deploy(platform, 'helper', `export default {fetch() {return fetch('http://unresolved.invalid/ordinary');}};`);
  const wrangler = {services: [{binding: 'HELPER', service: 'helper'}]};
  await cluster.deploy(platform, 'policy', policySource('v1'), {wrangler});
  await cluster.deploy(first, 'caller', customerSource);
  await cluster.deploy(second, 'caller', customerSource);
  await patchTenant(cluster, platform, {outbound: {worker: `${platform.name}/guard`}});
  await patchTenant(cluster, first, {outbound: {worker: `${platform.name}/policy`, params: {marker: 'first'}}});
  await patchTenant(cluster, second, {outbound: {worker: `${platform.name}/policy`, entrypoint: 'Policy', params: {marker: 'second'}}});
  const call = async (node, tenant, op = 'identity') => json(await request(cluster.urls[node],
    `/${tenant.name}/caller?op=${op}`, {timeout: 10000}), 200, `${tenant.name} ${op}`);
  for (const node of cluster.nodes) {
    const replies = await Promise.all([call(node, first), call(node, second)]);
    for (const [index, reply] of replies.entries()) {
      assert.equal(reply.status, 200, JSON.stringify(reply));
      const body = JSON.parse(reply.body);
      const tenant = index === 0 ? first : second;
      assert.deepEqual(body.source, {tenant: tenant.name, worker: `${tenant.name}/caller`, version: 'v1'});
      assert.equal(body.marker, index === 0 ? 'first' : 'second');
      assert.equal(body.node, reply.callerNode, 'the policy executes on the admitting node');
      assert.equal(body.revision, 'v1');
      assert.equal(body.body, 'customer body');
      assert.equal(body.header, 'preserved');
      assert.equal(body.privateHeader, false);
    }
  }
  const node = cluster.nodes[0];
  const normalStatus = await call(node, first, 'status');
  assert.equal(normalStatus.status, 503);
  assert.equal(normalStatus.body, 'ordinary policy 503');
  assert.equal((await call(node, first, 'throw')).error, 'EGRESS_FAILED: outbound-error');
  assert.equal((await call(node, first, 'direct')).body, 'EGRESS_DENIED: loopback',
    'a policy fetch takes direct node checks even when the policy tenant has an attachment');
  for (const op of ['binding', 'loopback']) {
    const ordinary = JSON.parse((await call(node, first, op)).body);
    assert.equal(ordinary.ordinary, true);
    assert.equal(ordinary.source.tenant, platform.name);
    assert.equal(ordinary.source.worker, `${platform.name}/${op === 'binding' ? 'helper' : 'policy'}`);
  }
  await cluster.deploy(platform, 'policy', policySource('v2'), {version: 'v2', wrangler});
  // The deployment command waits for activation. Wait for the selected version
  // to appear before making the assertions about the next customer fetch.
  await eventually('every node has the activated policy version', async () => {
    for (const current of cluster.nodes) {
      const state = await cluster.state(current);
      assert.equal(state.deployment.activeVersions[`${platform.name}/policy`]?.versionId, 'v2');
    }
  });
  for (const current of cluster.nodes) {
    const reply = await call(current, first);
    assert.equal(JSON.parse(reply.body).revision, 'v2');
  }
  await cluster.deploy(platform, 'policy', policySource('v3'), {
    version: 'v3', wrangler: {...wrangler, vars: {marker: 'new ordinary binding'}},
  });
  await eventually('the colliding activation is visible on every node', async () => {
    for (const current of cluster.nodes) {
      assert.equal((await cluster.state(current)).deployment.activeVersions[`${platform.name}/policy`]?.versionId, 'v3');
    }
  });
  for (const current of cluster.nodes) {
    assert.equal((await call(current, first)).error, 'EGRESS_FAILED: outbound-unavailable');
    assert.equal((await cluster.state(current)).executions.filter(row =>
      row.kind === 'outboundPolicy' && row.target === `${platform.name}/policy@v3`).length, 0,
      'a selected-version collision is refused before the policy invocation');
  }
  await patchTenant(cluster, first, {outbound: null});
  assert.equal((await call(node, first, 'direct-node')).error, 'EGRESS_DENIED: loopback',
    'clearing an attachment restores direct node checks instead of retaining the policy');
}
