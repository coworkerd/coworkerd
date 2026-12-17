import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { get } from 'node:http';
import { join } from 'node:path';

const handoff = 'handoff.test';
const neighbor = 'neighbor.test';
const path = '/identity';
const fallback = '/alfa/app';

// Connect to the project ingress. Only the HTTP Host field changes.
function request(ingress, host, path, signal) {
  return new Promise((resolve, reject) => {
    get(ingress + path, { headers: { Host: host }, signal, agent: false }, response => {
      let text = '';
      response.setEncoding('utf8');
      response.on('data', chunk => { text += chunk; });
      response.on('error', reject);
      response.on('end', () => resolve({ status: response.statusCode, text }));
    }).on('error', reject);
  });
}

async function run(cluster, barriers) {
  assert.equal(cluster.nodes.length, 1);
  const [node] = cluster.nodes;
  const ingress = cluster.urls[node];
  const positions = new Set();
  const { signal } = barriers;

  async function confirm(tenant, operation, change) {
    await cluster.waitForChange(tenant.path, change);
    const key = change.writer + '/' + change.sequence;
    assert.ok(!positions.has(key), 'reused change position for ' + operation);
    positions.add(key);
    barriers.observe(barriers.step(node, operation, key, 1), { tenant: tenant.name });
  }

  const admin = async (...args) => JSON.parse(await cluster.runCowctl(['tenant', ...args, '--json'], {
    cwd: cluster.directory, token: cluster.admin, env: { COWCTL_CONTROL_PLANE: cluster.urls.apiserver },
  }));
  async function assign(tenant, ...names) {
    const flags = names.length ? names.flatMap(name => ['--hostname', name]) : ['--no-hostnames'];
    const result = await admin('update', tenant.name, ...flags);
    assert.deepEqual((result.tenant.hostnames ?? []).toSorted(), names.toSorted());
    await confirm(tenant, 'hostnames', result.change);
  }

  const worker = tenant => tenant.path + '/workers/app';
  const project = tenant => ({ cwd: join(cluster.directory, tenant.name), token: tenant.token });
  async function inspect(tenant, expected) {
    const state = JSON.parse(await cluster.runCowctl(['versions', '--json'], project(tenant)));
    assert.equal(state.workerId, tenant.name + '/app');
    assert.equal(state.valid, true);
    assert.equal(state.activeVersion, 'v1');
    assert.equal(state.versions.length, 1);
    const { versionId, uploadedRevision, definitionHash, contentHash } = state.versions[0];
    assert.equal(versionId, 'v1');
    assert.match(uploadedRevision, /^[1-9]\d*$/);
    for (const hash of [definitionHash, contentHash]) assert.match(hash, /^[a-f0-9]{64}$/);
    assert.deepEqual(state.routes.map(r => [r.host, r.pathPrefix, r.effective]).sort(),
      expected.map(([host, prefix]) => [host, prefix, true]).sort());
    return { versionId, uploadedRevision, definitionHash, contentHash };
  }

  async function deploy(tenant, host, text) {
    const { cwd, token } = project(tenant);
    await mkdir(cwd);
    await writeFile(join(cwd, 'index.js'),
      'export default { fetch() { return new Response(' + JSON.stringify(text) + '); } };\n');
    await writeFile(join(cwd, 'wrangler.json'), JSON.stringify({
      name: 'app', main: 'index.js', compatibility_date: '2026-10-01',
    }));
    await writeFile(join(cwd, 'cowctl.json'), JSON.stringify({
      tenant: tenant.name, worker: 'app', controlPlane: cluster.urls.apiserver, ingress,
    }));
    const missing = await cluster.api(worker(tenant), { token, status: 404 });
    assert.equal(missing.code, 'WORKER_NOT_FOUND');
    const result = await cluster.runCowctl(['deploy', '--version', 'v1', '--route', host + path],
      { cwd, token, timeout: 90000 });
    const receipt = result.match(/^  confirmed by 1 node \(writer ([a-f0-9]{16}), sequence (\d+)\)/m);
    assert.ok(receipt, 'missing deployment confirmation for ' + tenant.name);
    await confirm(tenant, 'deploy', { writer: receipt[1], sequence: receipt[2] });
    return inspect(tenant, [[host, path]]);
  }

  async function route(tenant, routes, original) {
    const result = await cluster.api(worker(tenant) + '/routes', {
      method: 'PUT', token: tenant.token, body: { routes: routes.map(([host, pathPrefix]) => ({ host, pathPrefix })) },
    });
    assert.equal(result.workerId, tenant.name + '/app');
    assert.equal(result.operation, 'routes');
    await confirm(tenant, 'routes', result.change);
    assert.deepEqual(await inspect(tenant, routes), original, 'routing changed the uploaded Worker');
  }

  async function check(phase, host, prefix, expected) {
    const step = barriers.step(node, phase, host + prefix, 1);
    const reply = await request(ingress, host, prefix, AbortSignal.any([signal, AbortSignal.timeout(10000)]));
    barriers.clientResult(step, { status: reply.status });
    assert.equal(reply.status, expected === null ? 404 : 200, phase + ' ' + host + prefix);
    if (expected !== null) assert.equal(reply.text, expected, phase + ' ' + host + prefix);
  }

  const a = await cluster.tenant('alfa');
  const b = await cluster.tenant('bravo');
  await assign(a, handoff);
  await assign(b, neighbor);
  const first = 'alfa/cli@v1';
  const second = 'bravo/cli@v1';
  const originalA = await deploy(a, handoff, first);
  const originalB = await deploy(b, neighbor, second);
  assert.notEqual(originalA.contentHash, originalB.contentHash);
  await check('initial', handoff, path, first);
  await check('initial', neighbor, path, second);

  // Remove the reference before releasing the name. Only an unclaimed
  // hostname may fall back to the wildcard route.
  const wildcard = [['*', fallback]];
  await route(a, wildcard, originalA);
  await check('removed', handoff, path, null);
  await check('removed', 'localhost', fallback, first);
  await check('removed', neighbor, path, second);
  await assign(a);
  await check('released', handoff, fallback, first);
  await check('released', neighbor, path, second);

  // The miss on the newly claimed name must disappear after the route edit.
  await assign(b, neighbor, handoff);
  await check('claimed', handoff, fallback, null);
  await check('claimed', handoff, path, null);
  await route(b, [[neighbor, path], [handoff, path]], originalB);
  await check('routed', handoff, path, second);
  await check('routed', neighbor, path, second);
  await check('routed', 'localhost', fallback, first);
  assert.deepEqual(await inspect(a, wildcard), originalA);
  assert.deepEqual((await admin('get', a.name)).tenant.hostnames ?? [], []);
  assert.deepEqual((await admin('get', b.name)).tenant.hostnames.toSorted(), [handoff, neighbor]);
  assert.equal(positions.size, 8);
}

export default {
  name: 'tenant-hostname-handoff',
  options: { singleNode: true, nodeComposeResources: { cpus: 2 } },
  run,
};
