import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import test from 'node:test';

const binary = process.argv[2];
const execute = promisify(execFile);

test('outbound tenant records persist, validate and expose only authorized configuration',
    { timeout: 30000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-tenant-outbound-'));
  const objects = new Map();
  const reads = [];
  const writes = [];
  let trials = 0;
  let child, closed, logs = '';
  const reply = (response, status, body = '') => response.writeHead(status, {
    'content-length': Buffer.byteLength(body),
  }).end(body);
  const store = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const key = url.pathname.replace(/^\/coworkerd\/?/, '');
    const parts = [];
    for await (const part of request) parts.push(part);
    const body = Buffer.concat(parts);
    if (url.pathname === '/__coworkerd/trial-load') {
      ++trials;
      const [header, proposed] = body.toString().split('\n').map(JSON.parse);
      const { versionId, definitionHash } = proposed.workers.policy.active;
      return reply(response, 200, JSON.stringify({ ok: true, nodeId: 'fixture', workerId: header.workerId,
        versionId, definitionHash, requestedRevision: String(header.revision), viewRevision: String(header.revision) }));
    }
    if (url.searchParams.has('list-type')) {
      const prefix = url.searchParams.get('prefix');
      const after = url.searchParams.get('start-after') ?? '';
      const entries = [...objects].filter(([key]) => key.startsWith(prefix) && key > after)
        .sort(([a], [b]) => Buffer.compare(Buffer.from(a), Buffer.from(b)))
        .map(([key, value]) =>
          `<Contents><Key>${key}</Key><Size>${value.length}</Size><LastModified>${new Date().toISOString()}</LastModified></Contents>`).join('');
      return reply(response, 200, `<ListBucketResult><IsTruncated>false</IsTruncated>${entries}</ListBucketResult>`);
    }
    if (request.method === 'PUT' || request.method === 'DELETE') writes.push(key);
    if (request.method === 'PUT') {
      if (request.headers['if-none-match'] === '*' && objects.has(key)) return reply(response, 412);
      objects.set(key, body);
      return reply(response, 200);
    }
    if (request.method === 'DELETE') { objects.delete(key); return reply(response, 204); }
    if (request.method === 'GET') reads.push(key);
    if (!objects.has(key)) return reply(response, 404, '<Error><Code>NoSuchKey</Code></Error>');
    const stored = objects.get(key);
    const tag = '"' + createHash('sha256').update(stored).digest('hex') + '"';
    response.setHeader('etag', tag);
    // Node's cached Date can otherwise precede Last-Modified by a second.
    const modified = new Date().toUTCString();
    response.setHeader('last-modified', modified);
    response.setHeader('date', modified);
    if (request.headers.range) {
      if (request.headers['if-match'] !== tag) return reply(response, 412);
      const [, start, end] = /^bytes=(\d+)-(\d+)$/.exec(request.headers.range);
      response.setHeader('content-range', `bytes ${start}-${end}/${stored.length}`);
      return reply(response, 206, stored.subarray(Number(start), Number(end) + 1));
    }
    return reply(response, 200, stored);
  });
  t.after(async () => {
    try {
      if (child && child.exitCode === null && child.signalCode === null) {
        child.kill('SIGTERM');
        const kill = setTimeout(() => child.kill('SIGKILL'), 1000);
        try { await closed; } finally { clearTimeout(kill); }
      }
    } finally {
      if (store.listening) await new Promise(done => { store.close(done); store.closeAllConnections(); });
      await rm(directory, { recursive: true, force: true });
    }
  });
  store.listen(0, '127.0.0.1');
  await once(store, 'listening', { signal: t.signal });
  const endpoint = `http://127.0.0.1:${store.address().port}`;
  const env = { ...process.env, AWS_ACCESS_KEY_ID: 'fixture', AWS_SECRET_ACCESS_KEY: 'fixture-only' };
  await execute(binary, ['tool', 'init', '--storage-endpoint', endpoint, '--storage-bucket', 'coworkerd'],
    { env, timeout: 5000, killSignal: 'SIGKILL' });
  const keyFile = join(directory, 'key.json');
  await writeFile(keyFile, JSON.stringify({ key: 'ab'.repeat(32) }), { mode: 0o600 });
  const config = join(directory, 'server.json');
  await writeFile(config, JSON.stringify({ storage: { endpoint, bucket: 'coworkerd', max503Retries: 0 },
    secrets: { keyFile }, control: { listenAddress: '127.0.0.1:0', adminCredential: 'fixture-admin-token',
      pollIntervalMs: 3600000 } }));
  const start = () => {
    logs = '';
    child = spawn(binary, ['--config', config], { env, stdio: ['ignore', 'pipe', 'pipe'] });
    closed = once(child, 'close');
    void closed.catch(() => {});
    child.stderr.on('data', data => { logs += data; });
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`control plane not ready: ${logs}`)), 5000);
      child.stdout.on('data', data => {
        logs += data;
        const match = logs.match(/\[control\] ready http=127\.0\.0\.1:(\d+)/);
        if (match) { clearTimeout(timer); resolve(Number(match[1])); }
      });
      child.once('error', error => { clearTimeout(timer); reject(error); });
      child.once('exit', () => { clearTimeout(timer); reject(new Error(`control plane exited: ${logs}`)); });
    });
  };
  let port = await start();
  const request = async (path, method = 'GET', body, credential = 'fixture-admin-token') => {
    const response = await fetch(`http://127.0.0.1:${port}/v1/${path}`, {
      method, body: body === undefined ? undefined : JSON.stringify(body),
      headers: { authorization: `Bearer ${credential}`, 'content-type': 'application/json' },
      signal: AbortSignal.any([t.signal, AbortSignal.timeout(3000)]),
    });
    return { status: response.status, body: await response.json() };
  };
  const ok = answer => { assert.equal(answer.status, 200, JSON.stringify(answer)); return answer.body; };
  ok(await request('tenants', 'POST', { id: 'platform' }));
  // Publish an active target through the operations tool; no runtime or external
  // destination is involved. The real API must consult this stored definition.
  const source = 'export default { fetch() { return new Response("policy"); } };';
  const contentHash = createHash('sha256').update(source).digest('hex');
  const workers = [];
  for (const workerId of ['policy', 'helper']) {
    const versions = [];
    for (const versionId of workerId === 'policy' ? ['v1', 'v2'] : ['v1']) {
      const root = join(directory, workerId, versionId);
      await mkdir(root, { recursive: true });
      await writeFile(join(root, 'index.js'), source);
      versions.push({versionId, mainModule: 'index.js', contentHash,
        bindings: workerId === 'policy' ? [{
          name: versionId === 'v1' ? 'TARGET_BINDING' : 'privateConfiguration', workerId: 'helper',
        }] : [],
      });
    }
    workers.push({workerId, activeVersion: 'v1', versions});
  }
  const manifest = join(directory, 'manifest.json');
  await writeFile(manifest, JSON.stringify({ compatibilityDate: '2026-10-01', workers,
    routes: [{ host: '*', pathPrefix: '/platform/policy-fixture', workerId: 'policy' }],
  }));
  await execute(binary, ['tool', 'apply', '--storage-endpoint', endpoint, '--storage-bucket', 'coworkerd',
    '--tenant', 'platform', '--manifest', manifest, '--no-trial'],
    { env: { ...env, COWORKERD_CONFIG: config }, timeout: 5000, killSignal: 'SIGKILL' });
  // The tool owns the system tenant. Its real revision must be readable
  // through the API without a second write to install a tenant record.
  await writeFile(manifest, JSON.stringify({ compatibilityDate: '2026-10-01', workers: [workers[1]],
    routes: [{ host: '*', pathPrefix: '/system-fixture', workerId: 'helper' }],
  }));
  await execute(binary, ['tool', 'apply', '--storage-endpoint', endpoint, '--storage-bucket', 'coworkerd',
    '--tenant', 'default', '--manifest', manifest, '--no-trial'],
    { env: { ...env, COWORKERD_CONFIG: config }, timeout: 5000, killSignal: 'SIGKILL' });
  objects.set(`members/fixture/${'1'.padStart(20, '0')}`, Buffer.from(JSON.stringify({
    nodeId: 'fixture', epoch: '1', instance: 'fixture-instance', state: 'active',
    address: `127.0.0.1:${store.address().port}`, startedAtUnixMs: Date.now(), writtenAtUnixMs: Date.now(),
    durableProcesses: 0, peerCapabilities: '0', interNodeGeneration: 0,
  })));
  const system = ok(await request('tenants')).tenants.find(t => t.name === 'default');
  assert.equal(system?.status, 'active');
  const before = ok(await request('tenants/default'));
  assert.equal(before.tenant.name, system.name);
  assert.equal(before.counts.workers, 1);
  assert.equal(ok(await request('tenants/default/workers/helper')).activeVersion, 'v1');
  const usage = ok(await request('tenants/default/usage?by=hour'));
  assert.equal(usage.tenant, system.name);
  assert.equal(usage.by, 'hour');
  writes.length = 0;
  for (const fields of [{ name: 'default' }, { id: 'default' }, { id: 'default', name: 'other' },
    { id: 'other', name: 'default' }, { id: 'east', name: 'west' }]) {
    const refused = await request('tenants', 'POST', fields);
    assert.equal(refused.status, 400);
    assert.equal(refused.body.code, 'INVALID_REQUEST');
  }
  for (const [path, method, body] of [
    ['', 'PATCH', { quotas: { workers: 10 } }], ['', 'DELETE'], ['/credentials', 'POST', {}],
    ['/workers/helper', 'DELETE'], ['/workers/helper/versions/v2', 'PUT', {}],
    ['/databases/blocked', 'POST'], ['/databases/blocked/time-travel/restore', 'POST', {}],
  ]) {
    const refused = await request('tenants/default' + path, method, body);
    assert.equal(refused.status, 403, method + ' ' + path);
    assert.equal(refused.body.code, 'FORBIDDEN');
  }
  assert.deepEqual(writes, []);
  const query = await request('tenants/default/databases/blocked/query', 'POST', { sql: 'SELECT 1' });
  assert.equal(query.status, 404, 'a database query does not edit the manifest');
  const progress = 'tenants/default/database-restores/';
  assert.deepEqual(ok(await request(progress + 'Restore-00000001')), { known: false });
  assert.equal((await request(progress + 'bad')).status, 400);
  assert.equal((await request(progress + 'Restore-00000001', 'POST', {})).status, 405);
  assert.deepEqual(ok(await request('tenants/default')).tenant, before.tenant);
  const alias = ok(await request('tenants', 'POST', { id: 'east', name: 'east' })).tenant;
  assert.equal(alias.name, 'east');
  assert.equal((await request('tenants/east', 'PATCH', { id: 'west' })).status, 400);
  const policy = { worker: 'platform/policy', entrypoint: 'Policy', params: { privateConfiguration: ['api.example'] } };
  const targetEntry = [...objects].find(([key, bytes]) =>
    key.startsWith('tenants/platform/definitions/') && JSON.parse(bytes).workerId === 'platform/policy' &&
    JSON.parse(bytes).versionId === 'v1');
  assert.ok(targetEntry, 'the tool stored the active policy definition');
  const [targetKey, targetBytes] = targetEntry;
  for (const broken of [undefined, Buffer.from('{}')]) {
    if (broken) objects.set(targetKey, broken); else objects.delete(targetKey);
    const refused = await request('tenants', 'POST', { name: 'missing-definition', outbound: policy });
    assert.equal(refused.status, 503, JSON.stringify(refused));
    assert.equal(refused.body.code, 'STORAGE_UNAVAILABLE');
    assert.equal((await request('tenants/missing-definition')).status, 404);
  }
  objects.set(targetKey, targetBytes);
  const created = ok(await request('tenants', 'POST', { name: 'customer', outbound: policy,
    egress: { privateNetwork: true } }));
  assert.ok(reads.filter(key => key === targetKey).length >= 3,
    'missing, corrupt and restored definitions were each read before accepting a record');
  assert.deepEqual(created.tenant.outbound, policy);
  assert.deepEqual(created.tenant.egress, { privateNetwork: true });
  const admin = ok(await request('tenants/customer')).tenant;
  assert.deepEqual(admin.outbound, policy);
  const listed = ok(await request('tenants')).tenants.find(t => t.name === 'customer');
  assert.deepEqual(listed.outbound, policy);
  const collision = { worker: 'platform/policy', params: { TARGET_BINDING: 'cannot replace a Binding' } };
  const conflict = await request('tenants/customer', 'PATCH', { outbound: collision });
  assert.equal(conflict.status, 409, JSON.stringify(conflict));
  assert.equal(conflict.body.code, 'CONFLICT');
  assert.match(JSON.stringify(conflict.body), /TARGET_BINDING/);
  assert.deepEqual(ok(await request('tenants/customer')).tenant, admin);
  const createConflict = await request('tenants', 'POST', { name: 'collision', outbound: collision });
  assert.equal(createConflict.status, 409, JSON.stringify(createConflict));
  assert.equal(createConflict.body.code, 'CONFLICT');
  assert.equal((await request('tenants/collision')).status, 404);
  const token = ok(await request('tenants/customer/credentials', 'POST', {})).credential;
  for (const path of ['tenants/default', 'tenants/default/usage?by=hour']) {
    const refused = await request(path, 'GET', undefined, token);
    assert.equal(refused.status, 403);
    assert.equal(refused.body.code, 'FORBIDDEN');
  }
  const own = ok(await request('tenants/customer', 'GET', undefined, token)).tenant;
  assert.deepEqual(own.outbound, { attached: true });
  assert.deepEqual(own.egress, { privateNetwork: true });
  assert.doesNotMatch(JSON.stringify(own), /platform\/policy|privateConfiguration|api\.example|entrypoint|params/);
  for (const patch of [{ outbound: null }, { outbound: policy }, { egress: { privateNetwork: false } }]) {
    const refused = await request('tenants/customer', 'PATCH', patch, token);
    assert.equal(refused.status, 403);
    assert.equal(refused.body.code, 'FORBIDDEN');
    assert.deepEqual(ok(await request('tenants/customer')).tenant, admin);
  }
  assert.equal((await request('tenants', 'POST', { name: 'forbidden', outbound: policy }, token)).status, 403);
  ok(await request('tenants/customer', 'PATCH', { quotas: { workers: 10 }, egress: {} }));
  let current = ok(await request('tenants/customer')).tenant;
  assert.deepEqual(current.outbound, policy);
  assert.equal(current.egress.privateNetwork, true);
  // A newly activated policy may collide with stored parameters. That closes
  // calls through the policy, but must not prevent unrelated tenant changes.
  ok(await request('tenants/platform/workers/policy/versions/v2:activate', 'POST'));
  assert.equal(trials, 1, 'the real activation endpoint ran its trial');
  const policyReads = () => reads.filter(key => key.startsWith('tenants/platform/definitions/')).length;
  const beforeQuota = policyReads();
  const changedQuota = ok(await request('tenants/customer', 'PATCH', {quotas: {workers: 20}})).tenant;
  assert.equal(changedQuota.quotas.workers, 20);
  assert.deepEqual(changedQuota.outbound, policy);
  assert.equal(policyReads(), beforeQuota, 'an unrelated PATCH does not read the policy definition');
  const activeConflict = await request('tenants/customer', 'PATCH', {outbound: policy});
  assert.equal(activeConflict.status, 409, JSON.stringify(activeConflict));
  assert.equal(activeConflict.body.code, 'CONFLICT');
  assert.match(JSON.stringify(activeConflict.body), /privateConfiguration/);
  const [activeKey, activeBytes] = [...objects].find(([key, bytes]) =>
    key.startsWith('tenants/platform/definitions/') && JSON.parse(bytes).workerId === 'platform/policy' &&
    JSON.parse(bytes).versionId === 'v2');
  objects.delete(activeKey);
  // A fresh API must still validate the stored active definition.
  child.kill('SIGTERM');
  const kill = setTimeout(() => child.kill('SIGKILL'), 1000);
  try { await closed; } finally { clearTimeout(kill); }
  const removal = await execute(binary, ['tool', 'remove', '--storage-endpoint', endpoint, '--storage-bucket', 'coworkerd',
    '--tenant', 'default', '--worker', 'helper'], { env, timeout: 5000, killSignal: 'SIGKILL' });
  port = await start();
  assert.equal(ok(await request('tenants/default/workers/helper')).activeVersion, null);
  const revision = JSON.parse(removal.stdout).revision.padStart(20, '0');
  const removed = JSON.parse(objects.get('tenants/default/manifest/' + revision));
  assert.ok(Number(removed.updatedAtUnixMs) >= before.tenant.updatedAtUnixMs);
  assert.deepEqual(ok(await request('tenants/default')).tenant,
    { ...before.tenant, updatedAtUnixMs: Number(removed.updatedAtUnixMs) });
  const beforeMissing = policyReads();
  const changedWithoutPolicy = ok(await request('tenants/customer', 'PATCH', {quotas: {workers: 21}})).tenant;
  assert.equal(changedWithoutPolicy.quotas.workers, 21);
  assert.deepEqual(changedWithoutPolicy.outbound, policy);
  assert.equal(policyReads(), beforeMissing, 'an unavailable policy does not block an unrelated PATCH');
  const unavailable = await request('tenants/customer', 'PATCH', {outbound: policy});
  assert.equal(unavailable.status, 503, JSON.stringify(unavailable));
  assert.equal(unavailable.body.code, 'STORAGE_UNAVAILABLE');
  objects.set(activeKey, activeBytes);
  ok(await request('tenants/customer', 'PATCH', { outbound: { worker: 'platform/next' } }));
  current = ok(await request('tenants/customer')).tenant;
  assert.deepEqual(current.outbound, { worker: 'platform/next', params: {} });
  for (const patch of [{ outbound: [] }, { outbound: { worker: 'missing-tenant' } },
    { outbound: { worker: 'platform/policy', params: null } }, { egress: null },
    { egress: { privateNetwork: 'true' } }, { egress: { unknown: true } }]) {
    const refused = await request('tenants/customer', 'PATCH', patch);
    assert.equal(refused.status, 400, JSON.stringify(refused));
    assert.equal(refused.body.code, 'INVALID_REQUEST');
    assert.deepEqual(ok(await request('tenants/customer')).tenant, current);
  }
  let params = 0;
  for (let i = 0; i < 64; ++i) params = { nested: params };
  ok(await request('tenants/customer', 'PATCH', { outbound: { worker: 'platform/policy', params } }));
  assert.deepEqual(ok(await request('tenants/customer')).tenant.outbound.params, params);
  assert.equal((await request('tenants/customer', 'PATCH', {
    outbound: { worker: 'platform/policy', params: { tooDeep: params } },
  })).status, 400);
  const cleared = ok(await request('tenants/customer', 'PATCH', { outbound: null, egress: { privateNetwork: false } }));
  assert.equal(cleared.tenant.outbound, null);
  assert.equal(cleared.tenant.egress.privateNetwork, false);
  const publicCleared = ok(await request('tenants/customer', 'GET', undefined, token)).tenant;
  assert.deepEqual(publicCleared.outbound, { attached: false });
  const keys = [...objects.keys()].filter(k => k.startsWith('tenants/customer/manifest/')).sort();
  const persisted = JSON.parse(objects.get(keys.at(-1)));
  assert.equal(persisted.outbound, null);
  assert.equal(persisted.privateNetwork, false);
});
