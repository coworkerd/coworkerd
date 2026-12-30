import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { hash } from '../storage/s3-request.mjs';
import { eventually, json } from '../cluster.mjs';
import { checkTenantOutage } from './tenant-availability.mjs';
import { keys } from './first-smoke-relay.mjs';
import { withColdRestart } from './first-smoke.mjs';

const caller = tenant => `export default { async fetch() {
  const reply = await fetch('https://policy.invalid/${tenant}');
  return reply;
} };`;
const policy = `export default { fetch(request, env) {
  if (new URL(request.url).pathname !== '/' + env.COWORKERD_OUTBOUND_SOURCE.tenant)
    return new Response('caller bytes do not match source', { status: 409 });
  return Response.json({ policy: 'guard-v1', source: env.COWORKERD_OUTBOUND_SOURCE });
} };`;

// The relay returns keys and whole-object SHA-256 digests, never bodies.
// Keep separate windows so a trial read cannot satisfy a request assertion.
async function trace(cluster) {
  const result = JSON.parse(await cluster.compose([
    'exec', '-T', 'tenant-relay', 'node', '/first-smoke-relay.mjs', 'read',
  ]));
  assert.ok(!result.overflow, 'incomplete bucket trace');
  return result;
}

const digest = value => hash(JSON.stringify(value));

// The same v2 input produces three content-addressed objects (bucket format 4.1).
function content(workerId, pkg) {
  const directory = JSON.parse(pkg);
  const packageHash = digest({ format: 2, directory });
  const definition = digest({
    format: 2, workerId, versionId: 'v1', compatibilityDate: '2026-10-01', compatibilityFlags: [],
    mainModule: 'index.js', package: packageHash, bindings: [], variables: [], assets: false,
    assetsNotFoundHandling: '', assetsRunWorkerFirst: false, assetsRunWorkerFirstRules: [], secrets: [],
    durableObjects: [], declaredClasses: [], deletedClasses: [], renamedClasses: [], subrequestLimit: null,
  });
  return { definitions: definition, packages: packageHash, modules: directory.modules[0].sha256 };
}

const write = e => e.method === 'PUT' || e.method === 'POST';

// Maintenance may prune older revisions in any window, never the latest two.
// Every deletion needs a newer committed manifest for that same tenant.
function checkPruning(events, commits) {
  for (const e of events.filter(e => e.method === 'DELETE')) {
    // The relay's start number identifies the exact cleanup already
    // checked in publication(), even across trace snapshots.
    if (commits.some(({ cleanup }) => cleanup.start === e.start)) continue;
    assert.ok(e.client === 'api' && commits.some(({ tenant, revision, manifest }) =>
      manifest.end < e.start && BigInt(revision) > 2n &&
      e.key === keys.manifest(String(BigInt(revision) - 2n), tenant)), 'unexpected delete ' + e.key);
  }
}

export function publication(events, { tenant, revision, change, code }) {
  const writes = events.filter(write);
  function put(key, expected) {
    const matches = writes.filter(e => e.key === key && e.status === 200);
    assert.equal(matches.length, 1, 'expected one write to ' + key);
    const [e] = matches;
    assert.equal(e.client, 'api');
    assert.equal(e.method, 'PUT');
    assert.match(e.digest, /^[0-9a-f]{64}$/);
    if (expected) assert.equal(e.digest, expected, 'wrong bytes at ' + key);
    return e;
  }
  const prefix = 'tenants/' + tenant + '/';
  const manifest = put(keys.manifest(revision, tenant));
  const intent = put(keys.pending(manifest.key), hash('1'));
  assert.ok(intent.end < manifest.start, 'manifest preceded its intent');
  const position = put(keys.position(change.writer, change.sequence), digest({
    format: 2, revisions: { [tenant]: revision }, deletedNamespaces: [], claimedHostnames: [],
  }));
  assert.ok(manifest.conditional && position.conditional, 'unconditional publication');
  assert.ok(manifest.end < position.start, 'out of order publication');
  const removed = events.filter(e => e.method === 'DELETE' && e.key === intent.key);
  assert.equal(removed.length, 1, 'expected one intent cleanup');
  const [cleanup] = removed;
  assert.ok(cleanup.client === 'api' && [200, 204].includes(cleanup.status) && position.end < cleanup.start,
    'unconfirmed or premature intent cleanup');
  const objects = Object.entries(code ?? {}).map(([kind, sha]) => {
    const object = put(prefix + kind + '/' + sha, sha);
    assert.ok(object.end < manifest.start, 'content staged after manifest');
    return object;
  });
  assert.equal(writes.length, objects.length + 3, 'unexpected bucket mutation during ' + tenant + ' publication');
  return { manifest, objects, cleanup };
}

// Each caller must load its own bytes. Only the policy is deliberately shared.
export function checkLoads(events, warm, cold, afterRecovery, policy = []) {
  const reads = events.filter(e => e.client === 'node' && e.method === 'GET' && [200, 206].includes(e.status));
  const same = (e, object) => e.key === object.key && e.digest === object.digest;
  function requireReads(objects, window) {
    for (const object of objects) {
      assert.ok(reads.some(e => window(e) && same(e, object)), 'missing exact readback of ' + object.key);
    }
  }
  requireReads([...warm, ...policy], e => e.end <= afterRecovery);
  requireReads(cold, e => e.start > afterRecovery);
  for (const e of reads.filter(e => /(^|\/)(definitions|packages|modules)\//.test(e.key))) {
    const caller = e.start > afterRecovery ? cold : warm;
    assert.ok([...caller, ...policy].some(o => same(e, o)), 'unexpected code read ' + e.key);
  }
}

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
      return { tenant: tenant.name, revision, change };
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
  return { ...await confirm(cluster, tenant, receipt), code: content(workerId, pkg) };
}

export default {
  name: 'tenant-availability',
  options: withColdRestart({
    singleNode: true,
    nodeComposeResources: { cpus: 2 },
    composeOverlay: fileURLToPath(new URL('./tenant-availability.yml', import.meta.url)),
    configureNode: () => ({
      storage: { endpoint: 'http://tenant-relay:8335', credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
      egress: { defaultPolicy: 'deny', clusterAddresses: ['apiserver:8940'] },
    }),
  }),
  async run(cluster, barriers) {
    const warm = await cluster.tenant('warm');
    const cold = await cluster.tenant('cold');
    const { order: start } = await trace(cluster);
    const commits = [];
    let order = start;
    async function published(receipt) {
      const snapshot = await trace(cluster);
      const result = publication(snapshot.events.filter(e => e.start > order), receipt);
      commits.push({ ...receipt, manifest: result.manifest, cleanup: result.cleanup });
      order = snapshot.order;
      return result;
    }
    const guard = await published(await deploy(cluster, warm, 'guard', policy));
    const loads = {};
    for (const tenant of [warm, cold]) {
      const receipt = await cluster.api(tenant.path, {
        method: 'PATCH', body: { outbound: { worker: 'warm/guard' } },
      });
      await published(await confirm(cluster, tenant, receipt));
      const { manifest, objects } = await published(await deploy(cluster, tenant, 'caller', caller(tenant.name)));
      loads[tenant.name] = [manifest, ...objects];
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
    const ready = (await trace(cluster)).order;
    let recovered;
    await checkTenantOutage(cluster, barriers, undefined, async () => {
      recovered = (await trace(cluster)).order;
    });
    const { events } = await trace(cluster);
    checkPruning(events.filter(e => e.start > start), commits);
    assert.ok(!events.some(e => e.start > order && write(e)), 'write after last publication');
    checkLoads(events.filter(e => e.start > ready), loads.warm, loads.cold, recovered, guard.objects);
  },
};
