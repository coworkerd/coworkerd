import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { hash } from '../storage/s3-request.mjs';
import { eventually, json } from '../cluster.mjs';
import { checkTenantOutage } from './tenant-availability.mjs';

const caller = `export default { async fetch() {
  const reply = await fetch('https://policy.invalid/');
  return reply;
} };`;
const policy = `export default { fetch(request, env) {
  return Response.json({ policy: 'guard-v1', source: env.COWORKERD_OUTBOUND_SOURCE });
} };`;

// Follow the exact publication even when the version is already visible via
// the API. Confirmation does not imply that the tenant is resident.
async function confirm(cluster, tenant, { change, revision, workerId }) {
  assert.match(revision, /^[1-9][0-9]*$/);
  const { writer, sequence } = change;
  assert.match(writer, /^[0-9a-f]{16}$/);
  assert.match(sequence, /^[1-9][0-9]{0,19}$/);
  assert.ok(BigInt(sequence) < 2n ** 64n, 'writer sequence overflow');
  const path = tenant.path + '/deployment?' + new URLSearchParams({ writer, sequence });
  const deadline = performance.now() + 30_000;
  for (;;) {
    const timeout = Math.ceil(deadline - performance.now());
    assert.ok(timeout > 0, 'deployment confirmation timed out');
    const result = await cluster.api(path, { token: tenant.token, timeout });
    assert.ok(performance.now() < deadline, 'deployment confirmation timed out');
    if (result.complete === true) {
      assert.deepEqual(result, { confirmed: 1, unconfirmed: 0, complete: true });
      console.log('Confirmed change', { target: workerId ?? tenant.name, revision, writer, sequence });
      return;
    }
    assert.equal(result.complete, false);
    assert.equal(result.confirmed, 0);
    assert.ok([0, 1].includes(result.unconfirmed));
    await delay(200, undefined, { signal: cluster.signal });
  }
}

// Upload a single v2 Worker directly, without a prior Worker lookup.
async function deploy(cluster, tenant, worker, source) {
  const cwd = join(cluster.directory, tenant.name + '-' + worker);
  const version = worker + '/v1';
  const pkg = JSON.stringify({ modules: [
    { bytes: Buffer.byteLength(source), name: 'index.js', sha256: hash(source), type: 'esm' },
  ] });
  const workerId = tenant.name + '/' + worker;
  const manifest = {
    workers: [{ workerId: worker, activeVersion: 'v1', versions: [{
      versionId: 'v1', format: 'v2', mainModule: 'index.js', compatibilityDate: '2026-10-01', contentHash: hash(pkg),
      // Both callers need one outbound policy invocation even when the node default changes.
      ...(worker === 'caller' && { limits: { subrequests: 1 } }),
    }] }],
    routes: [{ host: '*', pathPrefix: '/' + workerId, workerId: worker }],
  };
  await mkdir(join(cwd, version), { recursive: true });
  await writeFile(join(cwd, 'manifest.json'), JSON.stringify(manifest));
  await writeFile(join(cwd, version, 'package.json'), pkg);
  await writeFile(join(cwd, version, 'index.js'), source);
  await cluster.command('tar', ['--format=ustar', '-cf', 'worker.tar',
    'manifest.json', version + '/package.json', version + '/index.js'], { cwd, env: { COPYFILE_DISABLE: '1' } });
  const path = tenant.path + '/workers/' + worker + '/versions/v1?activate=true';
  const response = await fetch(cluster.urls.apiserver + path, {
    method: 'PUT', headers: { authorization: 'Bearer ' + tenant.token, 'content-type': 'application/x-tar' },
    body: await readFile(join(cwd, 'worker.tar')), redirect: 'error',
    signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(30_000)]),
  });
  const receipt = json({ status: response.status, text: await response.text() }, 200, path);
  assert.equal(receipt.workerId, workerId);
  assert.equal(receipt.versionId, 'v1');
  assert.equal(receipt.activated, true);
  assert.equal(receipt.record.trial.enabled, true);
  assert.equal(receipt.record.revision, receipt.revision);
  await confirm(cluster, tenant, receipt);
}

export default {
  name: 'tenant-availability',
  options: {
    singleNode: true,
    nodeComposeResources: { cpus: 2 },
    configureNode: () => ({ egress: { defaultPolicy: 'deny', clusterAddresses: ['apiserver:8940'] } }),
  },
  async run(cluster, barriers) {
    const warm = await cluster.tenant('warm');
    const cold = await cluster.tenant('cold');
    await deploy(cluster, warm, 'guard', policy);
    for (const tenant of [warm, cold]) {
      const receipt = await cluster.api(tenant.path, {
        method: 'PATCH', body: { outbound: { worker: 'warm/guard' } },
      });
      await confirm(cluster, tenant, receipt);
      await deploy(cluster, tenant, 'caller', caller);
    }
    // Activation trials can load the published base and its policy provider.
    // Start clean before warming either request path.
    const [node] = cluster.nodes;
    const prior = (await cluster.state(node)).server.startedAtUnixMs;
    assert.ok(prior > 0);
    await cluster.compose(['restart', node], { timeout: 90_000 });
    await cluster.refreshUrl(node);
    const state = await eventually('fresh node after trial loads', async () => {
      const current = await cluster.state(node);
      assert.ok(current.server.startedAtUnixMs > 0 && current.server.startedAtUnixMs !== prior);
      assert.equal(current.deployment.watchConnected, true);
      return current;
    });
    const { residentTenants } = state.deployment;
    assert.ok(Array.isArray(residentTenants));
    assert.ok(residentTenants.includes('default'), 'missing default on fresh node');
    assert.ok(!residentTenants.includes('warm') && !residentTenants.includes('cold'),
      'an ordinary tenant was resident before the first request');
    await checkTenantOutage(cluster, barriers);
  },
};
