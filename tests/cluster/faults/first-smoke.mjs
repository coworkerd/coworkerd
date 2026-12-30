import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { eventually, json } from '../cluster.mjs';
import { keys, route, upload } from './first-smoke-relay.mjs';
import { hash } from '../storage/s3-request.mjs';

export const smokeRelayOptions = {
  singleNode: true,
  nodeComposeResources: { cpus: 2 },
  composeOverlay: fileURLToPath(new URL('./first-smoke.yml', import.meta.url)),
  configureNode: () => ({
    advertisedAddress: 'smoke-relay:8934',
    storage: { endpoint: 'http://smoke-relay:8335', credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
  }),
};

// Keep the node volume and identity, but make the first request after
// restart prove all its reads even if the trial fetched the same bytes.
export function withColdRestart(options) {
  const cacheDirectory = '/tmp/cold-cache';
  return {
    ...options,
    nodeComposeResources: { ...options.nodeComposeResources, tmpfs: [cacheDirectory + ':size=64m,mode=1777'] },
    configureNode(node) {
      const config = options.configureNode(node);
      return { ...config, storage: { ...config.storage, cacheDirectory } };
    },
  };
}

export const firstSmokeOptions = withColdRestart(smokeRelayOptions);

const tenant = '/v1/tenants/smoke';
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

function publication(reply) {
  const { tenant, worker, workerId, versionId, activated, files, revision, change, record } = reply;
  assert.deepEqual({ tenant, worker, workerId, versionId, activated, files }, {
    tenant: 'smoke', worker: 'hello', workerId: 'smoke/hello', versionId: 'v1', activated: true, files: 3,
  });
  assert.equal(revision, '2', 'the first activation must advance the new tenant once');
  assert.match(change.writer, /^[0-9a-f]{16}$/);
  assert.match(change.sequence, /^[1-9][0-9]{0,19}$/);
  assert.ok(BigInt(change.sequence) < 2n ** 64n, 'writer sequence overflow');
  assert.equal(record.revision, revision);
  assert.ok(record.trial?.enabled === true && Object.keys(record.trial).length === 1,
    'private trial report in tenant reply');
  return { revision, writer: change.writer, sequence: change.sequence };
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

async function relay(cluster, operation, token, body) {
  const vars = body ? ['-e', 'SMOKE_TAR', '-e', 'COWCTL_TOKEN'] : [];
  const result = JSON.parse(await cluster.compose([
    'exec', '-T', ...vars, 'smoke-relay', 'node', '/first-smoke-relay.mjs', operation,
  ], body && { token, env: { SMOKE_TAR: body.toString('base64') } }));
  assert.ok(!result.overflow, 'smoke relay trace overflow');
  return result;
}

function checkScope(events, keyId) {
  const credential = keys.credential(keyId);
  const marker = events.filter(e => e.method === 'PUT' && e.key === keys.marker);
  assert.equal(marker.length, 1, 'expected a single fresh marker');
  assert.equal(marker[0].sharedMarker, true, 'unexpected bucket format or cluster id');
  assert.ok(!events.some(e => e.method === 'PUT' && ['cluster/format/1', 'cluster/format/do-root-1'].includes(e.key)),
    'legacy marker write');
  for (const { client, method, key } of events) {
    if (client !== 'api' && client !== 'node') continue;
    const access = `${client} ${method} ${key}`;
    assert.ok(key && !/^(cluster\/(tenants|credentials)|definitions|modules|packages|bundles)(\/|$)/.test(key),
      'unscoped storage access ' + access);
    if (/^(tenant-ids|tenants|credentials)(\/|$)/.test(key)) {
      assert.match(key, /^(tenant-ids\/(smoke|default)(\.deleted)?$|tenants\/(smoke|default)\/|credentials\/smoke\/)/,
        'unrelated tenant access ' + access);
      if (method === 'LIST') assert.ok(key.startsWith('tenants/'), 'unexpected listing ' + access);
      if (key.startsWith('credentials/')) {
        assert.ok(client === 'api' && (key === credential || key === credential + '.revoked'),
          'unexpected credential access');
      }
      if (/^(tenant-ids|tenants)\/default[./]/.test(key) || key === 'tenant-ids/default') {
        assert.ok(['GET', 'HEAD', 'LIST'].includes(method), 'system tenant write ' + access);
      }
    }
    assert.doesNotMatch(key, /^tenants\/[^/]+\/current$|^nodes\/[^/]+\/usage(?:-proof)?\//,
      'obsolete storage access ' + access);
    const usage = /^nodes\/[^/]+\/usage-rows\/(.*)$/.exec(key);
    // Retention can list a node's directory. A named row must belong to this project.
    if (usage && (usage[1] || method !== 'LIST')) {
      assert.match(usage[1], /^(smoke|default)\//, 'unrelated tenant usage ' + access);
    }
  }
}

function requireEvent(events, client, method, key, statuses = [200]) {
  const event = events.find(e => e.client === client && e.method === method &&
    e.key === key && statuses.includes(e.status) && e.end > e.start);
  assert.ok(event, `missing ${client} ${method} ${key} (${statuses})`);
  return event;
}

function within(events, client, method, path) {
  assert.equal(events.filter(e => e.client === client).length, 1, 'expected one ' + client);
  const request = requireEvent(events, client, method, path);
  return { request, inside: events.filter(e => request.start < e.start && e.end < request.end) };
}

function absent(events, client, key) {
  const read = requireEvent(events, client, 'GET', key, [404]);
  assert.ok(read.missing, 'expected NoSuchKey for ' + key);
  return read;
}

// One fresh project has no concurrent edits or paginated history. Read the
// named revision, list strictly after it, then rule out permanent deletion.
function confirmed(events, client, revision, read, allowed = 0) {
  const page = requireEvent(events.filter(e => e.start > read.end), client, 'LIST', keys.manifests);
  assert.ok(page.after === keys.manifest(revision) && Number.isInteger(page.successors) && page.successors <= allowed,
    'unconfirmed successor listing');
  return absent(events.filter(e => e.start > page.end), client, keys.deleted);
}

function active(events, client, revision) {
  const registration = requireEvent(events, client, 'GET', keys.registration);
  const manifest = requireEvent(events, client, 'GET', keys.manifest(revision), [200, 206]);
  assert.ok(registration.registered && registration.end < manifest.start && manifest.active,
    'expected registered active tenant');
  return confirmed(events, client, revision, manifest);
}

function authenticated(events, credential, staging) {
  const checks = events.filter(e => e.key.startsWith('credentials/'));
  assert.ok(checks.every(e => e.method === 'GET'), 'unexpected credential access');
  const record = requireEvent(checks, 'api', 'GET', credential);
  const mark = absent(checks, 'api', credential + '.revoked');
  assert.ok(record.end < mark.start && mark.end < staging, 'credential checks must precede staging');
  active(events.filter(e => mark.end < e.start && e.end < staging), 'api', '1');
}

// A missing GET identifies the key. A bare HEAD 404 needs the exact-prefix
// listing used by ObjectStore::headObject to distinguish bucket failure.
function readBack(events, put) {
  const { client, key } = put;
  const read = events.find(e => e.client === client && e.key === key &&
    ((e.method === 'GET' && [200, 206, 404].includes(e.status)) || (e.method === 'HEAD' && e.status === 404)));
  assert.ok(read, 'missing ' + client + ' GET for read-back ' + key);
  if (read.method === 'HEAD') {
    const listing = requireEvent(events.filter(e => e.start > read.end), client, 'LIST', key);
    assert.equal(listing.successors, 0, 'unconfirmed read-back absence');
    return { proof: listing, absent: true };
  }
  if (read.status === 404) {
    assert.ok(read.missing, 'unconfirmed read-back absence');
    return { proof: read, absent: true };
  }
  assert.ok(put.digest && read.digest === put.digest, 'unconfirmed read-back ' + key);
  return { proof: read, absent: false };
}

// Check the start of every create, including failed and unfinished attempts.
// For revision two, each outcome needs its own successor and deletion checks.
// An absent read-back permits only a replay of the exact same bytes.
function created(events, client, key, after = 0, revision) {
  const attempts = events.filter(e => e.client === client && e.method === 'PUT' && e.key === key);
  assert.ok(attempts.length, 'missing ' + client + ' PUT ' + key);
  for (const [i, put] of attempts.entries()) {
    assert.ok(put.start > after && put.end > put.start, 'out-of-order create ' + key);
    assert.ok(put.conditional, 'unconditional create ' + key);
    assert.ok(put.digest && put.digest === attempts[0].digest, 'changed create bytes ' + key);
    const next = attempts[i + 1];
    const following = events.filter(e => e.start > put.end && (!next || e.end < next.start));
    const result = put.status === 200 ? { proof: put, absent: false } : readBack(following, put);
    const proof = revision ? confirmed(following, client, revision, result.proof, 1) : result.proof;
    if (!result.absent) {
      assert.ok(!next, 'repeated confirmed create ' + key);
      return { ...put, end: proof.end };
    }
    after = proof.end;
  }
  assert.fail('unresolved create ' + key);
}

function completeCode(event) {
  assert.equal(event.digest, event.key.slice(-64), 'incomplete or different code ' + event.key);
}

export function checkPublication(events, keyId, { writer, sequence, revision }) {
  checkScope(events, keyId);
  const { request, inside } = within(events, 'upload', 'PUT', upload);
  const setup = created(events, 'init', keys.marker);
  const feature = created(events, 'init', keys.feature, setup.end);
  assert.equal(feature.digest, hash('{"format":2,"name":"change-recovery","kind":"may-ignore"}'),
    'unexpected change recovery feature');
  const systemId = created(events, 'init', keys.system, feature.end);
  const system = created(events, 'init', keys.manifest('1', 'default'), systemId.end);
  const registered = created(events, 'api', keys.registration, system.end);
  const initial = created(events, 'api', keys.manifest('1'), registered.end);
  const credential = keys.credential(keyId);
  const issued = created(events, 'api', credential, initial.end);
  assert.ok(issued.end < request.start, 'upload preceded credential issuance');

  const trial = requireEvent(inside, 'trial', 'POST', '/__coworkerd/trial-load');
  assert.ok(trial.definition, 'missing matching trial verdict');
  const pkg = inside.find(e => e.client === 'api' && e.method === 'PUT' && e.status === 200 &&
    e.key.startsWith(keys.packages) && /^[0-9a-f]{64}$/.test(e.key.slice(keys.packages.length)));
  assert.ok(pkg, 'missing tenant package');
  const code = [keys.definitions + trial.definition, pkg.key, keys.modules + hash(source)];
  for (const key of code) {
    const written = requireEvent(inside, 'api', 'PUT', key);
    completeCode(written);
    assert.ok(written.end < trial.start, 'trial started before staging ' + key);
  }
  // A pre-authentication attempt can still be in flight at the reply.
  const staging = events.filter(e => request.start < e.start && e.start < request.end &&
    e.client === 'api' && e.method === 'PUT' &&
    [keys.definitions, keys.packages, keys.modules].some(prefix => e.key.startsWith(prefix)));
  authenticated(inside, credential, Math.min(...staging.map(e => e.start)));

  const manifest = keys.manifest(revision);
  const position = keys.position(writer, sequence);
  const commit = created(inside, 'api', manifest, trial.end, revision);
  const change = created(inside, 'api', position, commit.end);
  assert.equal(change.revision, revision, 'unrelated published revision');
  return { manifest, position, code, request };
}

export function checkCold(events, code, revision, keyId) {
  checkScope(events, keyId);
  const { request, inside } = within(events, 'ingress', 'GET', route);
  const reads = inside.filter(e => e.client === 'node');
  active(reads, 'node', revision);
  for (const key of code) completeCode(requireEvent(reads, 'node', 'GET', key, [200, 206]));
  return { request, reads };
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

  const response = await relay(cluster, 'upload', credential, body);
  const receipt = publication(json(response, 200, 'Worker upload'));
  const { request, ...published } = checkPublication((await relay(cluster, 'read')).events, keyId, receipt);
  const applied = await waitForChange(cluster, credential, receipt, now, sleep);

  // The restart drops the trial cache and keeps the bucket and node identity.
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
  const cold = await relay(cluster, 'ingress');
  assert.equal(cold.status, 200, 'first cold request failed');
  assert.equal(cold.text, expected);
  const trace = checkCold((await relay(cluster, 'read')).events, published.code, receipt.revision, keyId);
  const after = await cluster.state(node);
  assert.equal(after.server.startedAtUnixMs, before.server.startedAtUnixMs, 'node restarted during cold request');
  const final = residency(after, true);
  return {
    request: { method: 'PUT', path: upload, start: request.start, end: request.end,
      bytes: body.length, sha256: hash(body), status: response.status },
    receipt, applied, keys: published, trial: 'POST /__coworkerd/trial-load 200',
    cold: { host: 'localhost', path: route, ...cold, before: initial, after: final, ...trace },
  };
}

export async function runFirstSmoke(cluster) {
  console.log('First smoke ' + JSON.stringify(await firstSmoke(cluster)));
}
