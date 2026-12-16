import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { request } from 'node:http';
import { join } from 'node:path';
import { text } from 'node:stream/consumers';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { eventually, json } from '../cluster.mjs';
import { hash } from '../storage/s3-request.mjs';

export const firstSmokeOptions = {
  singleNode: true,
  nodeComposeResources: { cpus: 2 },
  composeOverlay: fileURLToPath(new URL('./first-smoke.yml', import.meta.url)),
  configureNode: () => ({
    advertisedAddress: 'smoke-relay:8934',
    storage: { endpoint: 'http://smoke-relay:8335', credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
  }),
};

const tenant = '/v1/tenants/smoke';
const upload = tenant + '/workers/hello/versions/v1?activate=true';
const route = '/smoke/hello';
const expected = 'smoke/hello@v1';
const source = `export default { fetch() { return new Response("${expected}"); } };\n`;

// The three-file v2 archive from examples/upload-archive. Send it ourselves
// so the fixture checks the exact HTTP status and never retries or redirects.
async function archive(cluster) {
  const dir = cluster.directory;
  const pkg = JSON.stringify({ modules: [
    { bytes: Buffer.byteLength(source), name: 'index.js', sha256: hash(source), type: 'esm' },
  ] });
  const manifest = {
    workers: [{ workerId: 'hello', activeVersion: 'v1', versions: [{
      versionId: 'v1', format: 'v2', mainModule: 'index.js', compatibilityDate: '2026-10-01', contentHash: hash(pkg),
    }] }],
    routes: [{ host: '*', pathPrefix: route, workerId: 'hello' }],
  };
  await mkdir(join(dir, 'hello/v1'), { recursive: true });
  await writeFile(join(dir, 'manifest.json'), JSON.stringify(manifest));
  await writeFile(join(dir, 'hello/v1/package.json'), pkg);
  await writeFile(join(dir, 'hello/v1/index.js'), source);
  await cluster.command('tar', ['--format=ustar', '-cf', 'smoke.tar',
    'manifest.json', 'hello/v1/package.json', 'hello/v1/index.js'], { env: { COPYFILE_DISABLE: '1' } });
  return readFile(join(dir, 'smoke.tar'));
}

function once(url, signal, headers, body) {
  return new Promise((resolve, reject) => {
    request(url, {
      method: body ? 'PUT' : 'GET', headers, agent: false,
      signal: AbortSignal.any([signal, AbortSignal.timeout(30_000)]),
    }, response => {
      text(response).then(text => resolve({ status: response.statusCode, text }), reject);
    }).on('error', reject).end(body);
  });
}

function publication(reply) {
  const { tenant, worker, workerId, versionId, activated, files, revision, change, record } = reply;
  assert.deepEqual({ tenant, worker, workerId, versionId, activated, files }, {
    tenant: 'smoke', worker: 'hello', workerId: 'smoke/hello', versionId: 'v1', activated: true, files: 3,
  });
  assert.equal(revision, '2', 'the first activation must advance the new tenant once');
  assert.match(change.writer, /^[0-9a-f]{16}$/);
  assert.match(change.sequence, /^[1-9][0-9]{0,19}$/);
  assert.ok(BigInt(change.sequence) < 2n ** 64n, 'writer sequence overflow');
  assert.equal(record.trial.enabled, true);
  assert.equal(record.trial.versions.length, 1);
  const [trial] = record.trial.versions;
  assert.equal(trial.workerId, workerId);
  assert.equal(trial.versionId, versionId);
  assert.equal(trial.verdict.ok, true, 'trial refused the Worker');
  assert.match(trial.definitionHash, /^[0-9a-f]{64}$/);
  assert.equal(trial.verdict.definitionHash, trial.definitionHash);
  assert.equal(trial.verdict.requestedRevision, '1');
  assert.equal(trial.verdict.viewRevision, '1');
  return { revision, writer: change.writer, sequence: change.sequence, definition: trial.definitionHash };
}

// Only a valid pending observation may be polled. An empty membership,
// malformed response or request error must never count as confirmation.
async function waitForChange(cluster, token, { writer, sequence }, now, sleep) {
  const path = tenant + '/deployment?' + new URLSearchParams({ writer, sequence });
  const deadline = now() + 15_000;
  for (;;) {
    const remaining = Math.ceil(deadline - now());
    assert.ok(remaining > 0, 'deployment confirmation timed out');
    const result = await cluster.api(path, { token, timeout: remaining });
    assert.ok(now() < deadline, 'deployment confirmation timed out');
    if (result.complete === true) {
      assert.deepEqual(result, { confirmed: 1, unconfirmed: 0, complete: true });
      return result;
    }
    assert.equal(result.complete, false);
    assert.equal(result.confirmed, 0);
    assert.ok([0, 1].includes(result.unconfirmed), 'invalid pending count');
    await sleep(200, undefined, { signal: cluster.signal });
  }
}

async function snapshot(cluster) {
  return JSON.parse(await cluster.compose(['exec', '-T', 'smoke-relay', 'node', '/first-smoke-relay.mjs', 'read']));
}

function checkScope(events) {
  for (const { client, method, key } of events) {
    if (client === 'init' || client === 'trial') continue;
    const access = `${client} ${method} ${key}`;
    assert.ok(key && !/^(cluster\/(tenants|credentials)|definitions|modules|packages|bundles)(\/|$)/.test(key),
      'unscoped storage access ' + access);
    // The permanent default tenant can be refreshed by a background poll.
    if (/^(tenant-ids|tenants|credentials)(\/|$)/.test(key)) {
      assert.match(key, /^(tenant-ids\/(smoke|default)(\.deleted)?$|tenants\/(smoke|default)\/|credentials\/smoke\/)/,
        'unrelated tenant access ' + access);
      if (method === 'LIST') assert.ok(key.startsWith('tenants/'), 'unexpected listing ' + access);
      if (key.startsWith('credentials/')) assert.equal(client, 'api', 'node consulted credentials');
    }
  }
}

function requireEvent(events, client, method, key, statuses = [200]) {
  const event = events.find(e => e.client === client && e.method === method &&
    e.key === key && statuses.includes(e.status));
  assert.ok(event, `missing ${client} ${method} ${key} (${statuses})`);
  return event;
}

function checkPublication(events, start, keyId, { writer, sequence, revision, definition }) {
  checkScope(events);
  const marker = events.filter(e => e.method === 'PUT' && e.key === 'cluster/bucket');
  assert.equal(marker.length, 1, 'expected a single fresh marker');
  const setup = requireEvent(marker, 'init', 'PUT', 'cluster/bucket');
  const system = requireEvent(events, 'init', 'PUT', 'tenants/default/manifest/00000000000000000001');
  assert.ok(setup.end < system.start && system.end < start, 'default must follow setup');
  requireEvent(events, 'api', 'PUT', 'tenant-ids/smoke');
  requireEvent(events, 'api', 'PUT', 'tenants/smoke/manifest/00000000000000000001');
  const credential = 'credentials/smoke/' + keyId;
  requireEvent(events, 'api', 'PUT', credential);
  const deployment = events.filter(e => e.start > start);
  requireEvent(deployment, 'api', 'GET', credential);
  requireEvent(deployment, 'api', 'GET', credential + '.revoked', [404]);
  const trial = requireEvent(deployment, 'trial', 'POST', '/__coworkerd/trial-load');
  const manifest = 'tenants/smoke/manifest/' + revision.padStart(20, '0');
  const position = 'cluster/changes/' + writer + '/' + sequence.padStart(20, '0');
  const commit = requireEvent(deployment, 'api', 'PUT', manifest);
  const change = requireEvent(deployment, 'api', 'PUT', position);
  assert.ok(trial.end < commit.start && commit.end < change.start, 'expected trial, manifest, then writer position');
  const pkg = deployment.find(e => e.client === 'api' && e.method === 'PUT' && e.status === 200 &&
    /^tenants\/smoke\/packages\/[0-9a-f]{64}$/.test(e.key));
  assert.ok(pkg, 'missing tenant package');
  const code = ['tenants/smoke/definitions/' + definition, pkg.key, 'tenants/smoke/modules/' + hash(source)];
  for (const key of code) {
    const written = requireEvent(deployment, 'api', 'PUT', key);
    assert.ok(written.end < trial.start, 'trial started before staging ' + key);
  }
  return { manifest, position, code };
}

function residency({ deployment }, loaded) {
  const residents = deployment.residentTenants;
  assert.ok(Array.isArray(residents), 'missing full resident list');
  assert.ok(residents.includes('default'), 'default missing from fresh node');
  assert.equal(residents.includes('smoke'), loaded, 'unexpected smoke residency');
  return residents;
}

export async function firstSmoke(cluster, { now = () => performance.now(), sleep = delay } = {}) {
  assert.deepEqual(cluster.nodes, ['node-1']);
  const [node] = cluster.nodes;
  const body = await archive(cluster);
  const created = await cluster.api('/v1/tenants', { method: 'POST', body: { id: 'smoke' } });
  assert.equal(created.tenant.id, 'smoke');
  assert.equal(created.revision, '1');
  const { credential, keyId, scope } = await cluster.api(tenant + '/credentials', { method: 'POST', body: {} });
  assert.equal(scope, 'tenant:smoke');
  assert.match(keyId, /^[0-9a-f]{16}$/);
  assert.ok(typeof credential === 'string' && credential.length > 0, 'missing tenant credential');

  const start = await snapshot(cluster);
  const response = await once(cluster.urls.apiserver + upload, cluster.signal, {
    authorization: 'Bearer ' + credential, 'content-type': 'application/x-tar', 'content-length': body.length,
  }, body);
  const receipt = publication(json(response, 200, 'Worker upload'));
  const keys = checkPublication((await snapshot(cluster)).events, start.order, keyId, receipt);
  const applied = await waitForChange(cluster, credential, receipt, now, sleep);

  // A trial may have loaded the base. Keep the setup, bucket and node disk.
  const previous = (await cluster.state(node)).server.startedAtUnixMs;
  assert.ok(previous > 0);
  await cluster.compose(['restart', node], { timeout: 90_000 });
  await cluster.refreshUrl(node);
  const before = await eventually('new node process with a connected watch', async () => {
    const state = await cluster.state(node);
    assert.ok(state.server.startedAtUnixMs > 0 && state.server.startedAtUnixMs !== previous);
    assert.equal(state.deployment.watchConnected, true);
    return state;
  });
  const initial = residency(before, false);
  const coldStart = await snapshot(cluster);
  const cold = await once(cluster.urls[node] + route, cluster.signal, { host: 'localhost' });
  assert.equal(cold.status, 200, 'first cold request failed');
  assert.equal(cold.text, expected);
  const { events } = await snapshot(cluster);
  checkScope(events);
  const reads = events.filter(e => e.start > coldStart.order && e.client === 'node');
  requireEvent(reads, 'node', 'GET', 'tenant-ids/smoke');
  for (const key of [keys.manifest, ...keys.code]) requireEvent(reads, 'node', 'GET', key, [200, 206]);
  const after = await cluster.state(node);
  assert.equal(after.server.startedAtUnixMs, before.server.startedAtUnixMs, 'node restarted during cold request');
  const final = residency(after, true);
  return {
    request: { method: 'PUT', path: upload, bytes: body.length, sha256: hash(body), status: response.status },
    receipt, applied, keys, trial: 'POST /__coworkerd/trial-load 200',
    cold: { host: 'localhost', path: route, ...cold, before: initial, after: final, reads },
  };
}

export async function runFirstSmoke(cluster) {
  console.log('First smoke ' + JSON.stringify(await firstSmoke(cluster)));
}
