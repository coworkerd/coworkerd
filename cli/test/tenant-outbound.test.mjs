import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const cli = fileURLToPath(new URL('../bin/cowctl.mjs', import.meta.url));

async function fixture(t, reply) {
  const directory = await mkdtemp(join(tmpdir(), 'cowctl-tenant-outbound-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const requests = [];
  const state = { tenant: { name: 'customer', status: 'active', createdAtUnixMs: 0,
    outbound: { worker: 'platform/policy', params: { policy: ['example.test'] } },
    egress: { privateNetwork: false } } };
  const server = createServer(async (request, response) => {
    let body = '';
    for await (const part of request) body += part;
    requests.push({ method: request.method, path: request.url, body: body ? JSON.parse(body) : undefined });
    response.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(reply ? reply(request.url) : state));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(done => { server.close(done); server.closeAllConnections(); }));
  await writeFile(join(directory, 'cowctl.json'), JSON.stringify({
    controlPlane: `http://127.0.0.1:${server.address().port}`, tenant: 'customer',
  }));
  const invoke = args => new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cli, 'tenant', ...args], {
      cwd: directory, signal: t.signal, env: { ...process.env, COWCTL_TOKEN: 'fixture-only-token' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '', stderr = '';
    child.stdout.on('data', data => { stdout += data; });
    child.stderr.on('data', data => { stderr += data; });
    child.on('error', reject);
    child.on('close', code => resolve({ code, stdout, stderr }));
  });
  return { directory, state, requests, invoke };
}

test('tenant create sends the complete attachment and explicit grant', { timeout: 10000 }, async t => {
  const { directory, requests, invoke } = await fixture(t);
  const params = { params_object: { hosts: ['api.example'], owner: '客户' } };
  await writeFile(join(directory, 'params.json'), JSON.stringify(params));
  const result = await invoke(['create', 'customer', '--outbound-worker', 'platform/policy',
    '--outbound-entrypoint', 'Policy', '--outbound-params-file', 'params.json', '--private-network', '--json']);
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(requests, [{ method: 'POST', path: '/v1/tenants', body: {
    name: 'customer', outbound: { worker: 'platform/policy', entrypoint: 'Policy', params },
    egress: { privateNetwork: true },
  } }]);
});

test('tenant updates distinguish absence, replacement, removal and a false grant', { timeout: 10000 }, async t => {
  const { requests, invoke } = await fixture(t);
  for (const args of [
    ['update', 'customer', '--quota', 'workers=10'],
    ['update', 'customer', '--outbound-worker', 'platform/next'],
    ['update', 'customer', '--no-outbound', '--no-private-network'],
  ]) assert.equal((await invoke(args)).code, 0);
  assert.deepEqual(requests.map(r => r.body), [
    { quotas: { workers: 10 } }, { outbound: { worker: 'platform/next' } },
    { outbound: null, egress: { privateNetwork: false } },
  ]);
  assert(requests.every(r => r.method === 'PATCH' && r.path === '/v1/tenants/customer'));
});

test('incomplete or conflicting policy options fail before contacting the API', { timeout: 10000 }, async t => {
  const { directory, requests, invoke } = await fixture(t);
  await writeFile(join(directory, 'array.json'), '[]');
  await writeFile(join(directory, 'broken.json'), '{');
  for (const args of [
    ['--outbound-entrypoint', 'Policy'], ['--outbound-params-file', 'array.json'],
    ['--outbound-worker', 'platform/policy', '--no-outbound'],
    ['--private-network', '--no-private-network'],
    ['--outbound-worker', 'platform/policy', '--outbound-params-file', 'array.json'],
    ['--outbound-worker', 'platform/policy', '--outbound-params-file', 'broken.json'],
    ['--outbound-worker', 'platform/policy', '--outbound-params-file', 'missing.json'],
  ]) assert.notEqual((await invoke(['update', 'customer', ...args])).code, 0, args.join(' '));
  assert.deepEqual(requests, []);
});

test('tenant get prints administrator configuration or attachment presence as returned', { timeout: 10000 }, async t => {
  const { state, invoke } = await fixture(t);
  const admin = await invoke(['get', 'customer', '--json']);
  assert.equal(admin.code, 0, admin.stderr);
  assert.deepEqual(JSON.parse(admin.stdout).tenant.outbound, state.tenant.outbound);
  state.tenant.outbound = { attached: true };
  const tenant = await invoke(['get', 'customer']);
  assert.equal(tenant.code, 0, tenant.stderr);
  assert.match(tenant.stdout, /outbound: attached/);
  assert.match(tenant.stdout, /private network: not granted/);
  assert.doesNotMatch(tenant.stdout, /platform\/policy|example\.test/);
});

test('tenant creation uses the assigned id even with a duplicate note', async t => {
  const { state, requests, invoke } = await fixture(t);
  Object.assign(state.tenant, { id: 'assigned-1', note: 'customer' });
  const result = await invoke(['create', '--note', 'customer', '--quota', 'secretBytes=2097152']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /^assigned-1 .*\/assigned-1\/ only.*credential create --tenant assigned-1/s);
  assert.deepEqual(requests[0].body, { note: 'customer', quotas: { secretBytes: 2097152 } });
  const id = 'a-' + 'b'.repeat(61);
  state.tenant.id = id;
  const json = await invoke(['create', id, '--note', 'customer', '--json']);
  assert.equal(JSON.parse(json.stdout).tenant.id, id);
  assert.deepEqual(requests[1].body, { id, note: 'customer' });
  assert.equal((await invoke(['get', id])).code, 0);
  assert.equal(requests[2].path, '/v1/tenants/' + id);
});

test('invalid tenant ids and page sizes never reach the API', async t => {
  const { requests, invoke } = await fixture(t);
  for (const id of ['default', '', '-a', 'a-', 'A', 'a'.repeat(64)])
    assert.match((await invoke(['create', id])).stderr, /tenant id/);
  for (const limit of ['0', '1001', '1e1'])
    assert.match((await invoke(['list', '--limit', limit])).stderr, /--limit/);
  assert.equal(requests.length, 0);
});

test('tenant list follows opaque cursors through empty pages unless a page is requested', async t => {
  const page = { tenants: [], cursor: 'a +/&=' };
  const { requests, invoke } = await fixture(t, url => url.includes('cursor=')
    ? { tenants: [{ id: 'east', name: 'old', status: 'active' }], cursor: '' } : page);
  const result = await invoke(['list']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /^east +active/);
  assert.deepEqual(requests.map(r => r.path), ['/v1/tenants', '/v1/tenants?cursor=a+%2B%2F%26%3D']);
  assert.deepEqual(JSON.parse((await invoke(['list', '--json'])).stdout), page);
  assert.match((await invoke(['list', '--limit', '1'])).stdout, /next cursor: a /);
  assert.equal((await invoke(['list', '--limit', '1000', '--cursor', page.cursor])).code, 0);
  assert.deepEqual(requests.slice(2).map(r => r.path), [
    '/v1/tenants', '/v1/tenants?limit=1', '/v1/tenants?limit=1000&cursor=a+%2B%2F%26%3D',
  ]);
});

test('tenant list rejects a cursor cycle', { timeout: 10000 }, async t => {
  let count = 0;
  const { invoke } = await fixture(t, () => ({ tenants: [], cursor: ['a', 'b', 'a', ''][count++] }));
  assert.match((await invoke(['list'])).stderr, /invalid tenant list cursor/);
  assert.equal(count, 3);
});
