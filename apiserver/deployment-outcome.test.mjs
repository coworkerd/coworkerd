import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';

const run = promisify(execFile);
const binary = process.argv[2];

test('the HTTP deployment API distinguishes a confirmed write, an uncertain write, and a known refusal',
    { timeout: 60000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-deployment-api-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const objects = new Map();
  let fault;
  const reply = (response, status, bytes = '') => response.writeHead(status, {
    'content-length': Buffer.byteLength(bytes),
  }).end(bytes);
  const store = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const key = url.pathname.replace(/^\/coworkerd\/?/, '');
    const parts = [];
    for await (const part of request) parts.push(part);
    const body = Buffer.concat(parts);
    if (url.searchParams.has('list-type')) {
      const prefix = url.searchParams.get('prefix');
      const entries = [...objects].filter(([key]) => key.startsWith(prefix)).map(([key, bytes]) =>
        `<Contents><Key>${key}</Key><Size>${bytes.length}</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>`).join('');
      return reply(response, 200, `<ListBucketResult><IsTruncated>false</IsTruncated>${entries}</ListBucketResult>`);
    }
    const revision = fault && key === `tenants/${fault.tenant}/manifest/${'2'.padStart(20, '0')}`;
    const hint = fault && key === `tenants/${fault.tenant}/current`;
    const index = fault && key.startsWith('cluster/tenants/') && key !== 'cluster/tenants/current';
    const definition = fault && key.startsWith('definitions/');
    const applied = fault && objects.has(`tenants/${fault.tenant}/manifest/${'2'.padStart(20, '0')}`);
    if (request.method === 'PUT') {
      if (revision && ['before', 'transient'].includes(fault.kind)) {
        ++fault.hits; return reply(response, fault.kind === 'before' ? 403 : 503);
      }
      if (request.headers['if-none-match'] === '*' && objects.has(key)) return reply(response, 412);
      objects.set(key, body);
      if ((definition && fault.kind === 'definition') || (revision && ['confirmed', 'unreadable'].includes(fault.kind)) ||
          (hint && applied && fault.kind === 'hint') || (index && applied && fault.kind === 'index')) {
        ++fault.hits;
        request.socket.destroy();
        return;
      }
      return reply(response, 200);
    }
    if ((definition && objects.has(key) && fault.kind === 'definition') || (revision && applied && fault.kind === 'unreadable') ||
        (index && applied && fault.kind === 'index')) return reply(response, 503);
    if (request.method === 'HEAD' && fault?.kind === 'repair' && applied && key.startsWith('bundles/')) {
      ++fault.hits;
      return reply(response, 503);
    }
    if (request.method === 'HEAD') {
      response.writeHead(objects.has(key) ? 200 : 404, { 'content-length': objects.get(key)?.length ?? 0 });
      return response.end();
    }
    if (request.method === 'DELETE') { objects.delete(key); return reply(response, 204); }
    return objects.has(key) ? reply(response, 200, objects.get(key)) : reply(response, 404);
  });
  store.listen(0, '127.0.0.1');
  await once(store, 'listening');
  t.after(() => { store.closeAllConnections(); return new Promise(done => store.close(done)); });
  const endpoint = `http://127.0.0.1:${store.address().port}`;
  const env = { ...process.env, AWS_ACCESS_KEY_ID: 'fixture', AWS_SECRET_ACCESS_KEY: 'fixture-only' };
  await run(binary, ['tool', 'init', '--storage-endpoint', endpoint, '--storage-bucket', 'coworkerd'], { env });
  // Reserve a loopback port, then let the actual control-plane binary bind it.
  const reservation = createServer();
  reservation.listen(0, '127.0.0.1');
  await once(reservation, 'listening');
  const port = reservation.address().port;
  await new Promise(done => reservation.close(done));
  const keyFile = join(directory, 'key.json');
  await writeFile(keyFile, JSON.stringify({ key: 'ab'.repeat(32) }), { mode: 0o600 });
  const config = join(directory, 'server.json');
  await writeFile(config, JSON.stringify({
    storage: { endpoint, bucket: 'coworkerd', connectTimeoutMs: 100, readTimeoutMs: 100,
      createTimeoutMs: 100, max503Retries: 0 },
    secrets: { keyFile },
    control: { listenAddress: `127.0.0.1:${port}`, adminCredential: 'fixture-admin-token', pollIntervalMs: 3600000 },
  }));
  const child = spawn(binary, ['--config', config], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  let logs = '';
  const exited = once(child, 'exit');
  t.after(async () => { if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM'); await exited; });
  child.stderr.on('data', data => { logs += data; });
  await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error(`control plane did not start: ${logs}`)), 10000);
    child.stdout.on('data', data => {
      logs += data;
      if (logs.includes('[control] ready http=')) { clearTimeout(timeout); resolve(); }
    });
    child.once('exit', () => { clearTimeout(timeout); reject(new Error(logs)); });
  });
  const request = async (path, method = 'GET', body) => {
    const response = await fetch(`http://127.0.0.1:${port}/v1/${path}`, {
      method, body, headers: { authorization: 'Bearer fixture-admin-token' }, signal: t.signal,
    });
    return { status: response.status, body: await response.json() };
  };
  const source = 'export default { fetch() { return new Response("ready"); } };';
  const manifest = { compatibilityDate: '2026-10-01', workers: [{ workerId: 'app', activeVersion: 'v1',
    versions: [{ versionId: 'v1', mainModule: 'index.js', contentHash: createHash('sha256').update(source).digest('hex') }] }] };
  await mkdir(join(directory, 'app/v1'), { recursive: true });
  await writeFile(join(directory, 'app/v1/index.js'), source);
  await writeFile(join(directory, 'manifest.json'), JSON.stringify(manifest));
  await run('tar', ['-cf', join(directory, 'package.tar'), '-C', directory, 'manifest.json', 'app']);
  const archive = await readFile(join(directory, 'package.tar'));
  for (const kind of ['definition', 'before', 'transient', 'confirmed', 'unreadable', 'hint', 'index', 'repair']) {
    const tenant = `outcome-${kind}`;
    const created = await request('tenants', 'POST', JSON.stringify({ name: tenant }));
    assert.equal(created.status, 200, JSON.stringify(created));
    fault = { kind, tenant, hits: 0 };
    const path = `tenants/${tenant}/workers/app/versions/v1?activate=false`;
    const first = await request(path, 'PUT', archive);
    assert(fault.hits > 0, `${kind}: the actual manifest/index write must reach the fault`);
    assert.equal(first.status, kind === 'confirmed' ? 200 : 503, JSON.stringify(first));
    if (kind !== 'confirmed') assert.equal(first.body.code,
      ['before', 'definition'].includes(kind) ? 'STORAGE_UNAVAILABLE' : 'DEPLOYMENT_OUTCOME_UNKNOWN', JSON.stringify(first));
    assert.equal(objects.has(`tenants/${tenant}/manifest/${'2'.padStart(20, '0')}`), !['before', 'definition', 'transient'].includes(kind));
    fault = undefined;
    const retry = await request(path, 'PUT', archive);
    assert.equal(retry.status, 200, JSON.stringify(retry));
    const repeated = await request(path, 'PUT', archive);
    assert.equal(repeated.status, 200, JSON.stringify(repeated));
    assert(!objects.has(`tenants/${tenant}/manifest/${'3'.padStart(20, '0')}`), 'same version retry must not create another manifest');
    const saved = JSON.parse(objects.get(`tenants/${tenant}/manifest/${'2'.padStart(20, '0')}`));
    assert.deepEqual(Object.keys(saved.workers.app.versions), ['v1']);
  }
});
