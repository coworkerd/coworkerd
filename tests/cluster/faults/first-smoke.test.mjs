import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { buffer, text } from 'node:stream/consumers';
import test from 'node:test';
import { Cluster } from '../cluster.mjs';
import { hash } from '../storage/s3-request.mjs';
import { observer } from './first-smoke-relay.mjs';
import { firstSmoke, firstSmokeOptions } from './first-smoke.mjs';

async function listen(t, server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  return server.address().port;
}

test('the relay preserves the signed target and records attempted reads, including misses and listings', async t => {
  const received = [];
  const port = await listen(t, createServer(async (req, res) => {
    received.push([req.method, req.url, req.headers.host, await text(req)]);
    res.writeHead(req.method === 'HEAD' ? 404 : 200).end('private result');
  }));
  const { relay, snapshot } = observer();
  const proxy = await listen(t, relay('node', '127.0.0.1', port));
  function send(method, path, body = '') {
    return new Promise((resolve, reject) => {
      request({ host: '127.0.0.1', port: proxy, method, path, headers: { host: 'signed', 'x-test': 'private' } },
        res => text(res).then(resolve, reject)).on('error', reject).end(body);
    });
  }
  const listing = '/coworkerd/?list-type=2&prefix=tenants%2Fother%2F&continuation-token=private';
  await send('GET', listing);
  await send('HEAD', '/coworkerd/tenant-ids/other.deleted');
  assert.equal(await send('PUT', '/coworkerd/cluster/bucket', 'private body'), 'private result');
  assert.deepEqual(received, [
    ['GET', listing, 'signed', ''],
    ['HEAD', '/coworkerd/tenant-ids/other.deleted', 'signed', ''],
    ['PUT', '/coworkerd/cluster/bucket', 'signed', 'private body'],
  ]);
  assert.deepEqual(snapshot().events, [
    { client: 'node', method: 'LIST', key: 'tenants/other/', status: 200, start: 1, end: 2 },
    { client: 'node', method: 'HEAD', key: 'tenant-ids/other.deleted', status: 404, start: 3, end: 4 },
    { client: 'node', method: 'PUT', key: 'cluster/bucket', status: 200, start: 5, end: 6 },
  ]);
});

const writer = '0123456789abcdef';
const sequence = '9007199254740993';
const keyId = 'a'.repeat(16);
const definitionHash = 'd'.repeat(64);
const verdict = {
  nodeId: 'node-1', workerId: 'smoke/hello', versionId: 'v1', definitionHash,
  ok: true, requestedRevision: '1', viewRevision: '1',
};
const receipt = {
  tenant: 'smoke', worker: 'hello', workerId: 'smoke/hello', versionId: 'v1', activated: true, files: 3,
  revision: '2', change: { writer, sequence }, record: { revision: '2', trial: { enabled: true } },
};
const path = '/v1/tenants/smoke';
const query = path + '/deployment?writer=' + writer + '&sequence=' + sequence;
const put = path + '/workers/hello/versions/v1?activate=true';
const response = { confirmed: 1, unconfirmed: 0, complete: true };

test('only the successful trial for the requested base supplies a definition, without diagnostics', async t => {
  const port = await listen(t, createServer(async (req, res) => {
    const result = { ...verdict, message: 'private diagnostic', ...JSON.parse(await text(req)) };
    res.end(JSON.stringify(result));
  }));
  const { relay, snapshot } = observer();
  const proxy = await listen(t, relay('trial', '127.0.0.1', port));
  for (const edit of [{}, { ok: false }, { viewRevision: '2' }, { nodeId: 'other' }, { versionId: 'v2' }]) {
    const response = await fetch('http://127.0.0.1:' + proxy + '/__coworkerd/trial-load', {
      method: 'POST', body: JSON.stringify(edit),
    });
    assert.equal((await response.json()).message, 'private diagnostic');
  }
  assert.deepEqual(snapshot().events.map(e => e.definition), [definitionHash, undefined, undefined, undefined, undefined]);
  assert.doesNotMatch(JSON.stringify(snapshot()), /private diagnostic/);
});

// Exercise the real HTTP client and tar input. The scripted API and trace
// separate setup, upload, restart and cold reads without starting daemons.
async function exercise(t, fault) {
  const directory = await mkdtemp(join(tmpdir(), 'first-smoke-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const cluster = new Cluster(directory, '', new AbortController().signal, firstSmokeOptions);
  const events = [], calls = [], received = {};
  let order = 0, clock = 0, restarted = false, served = false, pending = true;
  function event(client, method, key, status = 200) {
    events.push({ client, method, key, status, start: ++order, end: ++order });
  }
  const manifest = 'tenants/smoke/manifest/00000000000000000002';
  const code = ['tenants/smoke/definitions/' + definitionHash, 'tenants/smoke/packages/' + 'b'.repeat(64)];
  event('init', 'PUT', 'cluster/bucket');
  if (fault === 'repeat-init') event('init', 'PUT', 'cluster/bucket');
  event('init', 'PUT', 'tenants/default/manifest/00000000000000000001');
  const port = await listen(t, createServer(async (req, res) => {
    const { method, url, headers } = req;
    if (url === '/__coworkerd/state') {
      const loaded = fault === 'warm' || (served && fault !== 'absent');
      res.end(JSON.stringify({
        server: { startedAtUnixMs: served && fault === 'replaced' ? 3 : restarted ? 2 : 1 },
        deployment: { watchConnected: true, residentTenants: loaded ? ['default', 'smoke'] : ['default'] },
      }));
      return;
    }
    calls.push([method, url, headers.authorization, headers.host]);
    const reply = value => res.end(JSON.stringify(value));
    if (url === '/v1/tenants') {
      event('api', 'PUT', 'tenant-ids/smoke');
      event('api', 'PUT', 'tenants/smoke/manifest/00000000000000000001');
      return reply({ tenant: { id: 'smoke' }, revision: '1' });
    }
    if (url === path + '/credentials') {
      event('api', 'PUT', 'credentials/smoke/' + keyId);
      return reply({ credential: 'fixture', keyId, scope: 'tenant:smoke' });
    }
    if (url === put) {
      const bytes = await buffer(req);
      received.archive = bytes;
      code.push('tenants/smoke/modules/' + hash(
        'export default { fetch() { return new Response("smoke/hello@v1"); } };\n'));
      if (bytes.length !== Number(headers['content-length']) || headers['content-type'] !== 'application/x-tar')
        return res.writeHead(400).end();
      event('api', 'GET', 'credentials/smoke/' + keyId);
      event('api', 'GET', 'credentials/smoke/' + keyId + '.revoked', 404);
      for (const key of code) event('api', 'PUT', key);
      if (fault === 'early') event('api', 'PUT', manifest);
      event('trial', 'POST', '/__coworkerd/trial-load', fault === 'trial' ? 503 : 200);
      if (fault !== 'refused') events.at(-1).definition = definitionHash;
      if (fault !== 'early') event('api', 'PUT', manifest);
      event('api', 'PUT', 'cluster/changes/' + writer + '/00009007199254740993');
      if (fault === 'partial') return res.writeHead(503).end('{}');
      if (fault === 'leaked') return reply({ ...receipt, record: {
        revision: '2', trial: { enabled: true, versions: [verdict] },
      } });
      if (fault === 'numeric') return reply({ ...receipt, change: { writer, sequence: 1 } });
      return reply(receipt);
    }
    if (url === query) {
      if (pending) {
        pending = false;
        return reply({ confirmed: 0, unconfirmed: 1, complete: false });
      }
      if (fault === 'late') clock += 15_000;
      if (fault === 'empty') return reply({ ...response, confirmed: 0 });
      return reply(response);
    }
    if (url !== '/smoke/hello') return res.writeHead(404).end();
    served = true;
    event('node', 'GET', 'tenant-ids/smoke');
    event('node', 'GET', manifest, 206);
    for (const key of code) event('node', 'GET', key, fault === 'missing-code' ? 404 : 200);
    if (fault === 'foreign') event('node', 'HEAD', 'tenants/smoke-2/current', 404);
    if (fault === 'scan') event('node', 'LIST', 'tenant-ids/');
    if (fault === 'failed') return res.writeHead(503).end();
    res.end(fault === 'wrong' ? 'smoke/hello@v2' : 'smoke/hello@v1');
  }));
  cluster.admin = 'admin';
  cluster.management = 'management';
  cluster.urls.apiserver = cluster.urls['node-1'] = 'http://127.0.0.1:' + port;
  cluster.compose = async args => {
    if (args[0] === 'restart') {
      assert.deepEqual(args, ['restart', 'node-1']);
      assert.equal(restarted, false);
      restarted = true;
      calls.push(args);
      return;
    }
    if (args[0] === 'port') return '127.0.0.1:' + port;
    assert.deepEqual(args, ['exec', '-T', 'smoke-relay', 'node', '/first-smoke-relay.mjs', 'read']);
    return JSON.stringify({ order, events });
  };
  const run = () => firstSmoke(cluster, { now: () => clock, sleep: async ms => { clock += ms; } });
  return { run, calls, port, cluster, received };
}

test('one authenticated upload confirms the exact writer position before a single cold fetch', async t => {
  const { run, calls, port, cluster, received } = await exercise(t);
  const evidence = await run();
  const host = '127.0.0.1:' + port;
  assert.deepEqual(calls, [
    ['POST', '/v1/tenants', 'Bearer admin', host],
    ['POST', path + '/credentials', 'Bearer admin', host],
    ['PUT', put, 'Bearer fixture', host],
    ['GET', query, 'Bearer fixture', host],
    ['GET', query, 'Bearer fixture', host],
    ['restart', 'node-1'],
    ['GET', '/smoke/hello', undefined, 'localhost'],
  ]);
  assert.equal(evidence.receipt.sequence, sequence);
  assert.doesNotMatch(JSON.stringify(evidence), /fixture|Bearer/);
  assert.equal(hash(received.archive), evidence.request.sha256);
  const archive = JSON.parse(await cluster.command('tar', ['-xOf', 'smoke.tar', 'manifest.json']));
  assert.deepEqual(archive.routes, [{ host: '*', pathPrefix: '/smoke/hello', workerId: 'hello' }]);
});

test('reject a repeated setup, failed trial, early commit or ambiguous response before polling', async t => {
  for (const [fault, error] of [
    ['repeat-init', /single fresh marker/], ['trial', /missing trial POST/], ['early', /expected trial/],
    ['partial', /HTTP 503/], ['numeric', /string/], ['refused', /missing matching trial verdict/],
    ['leaked', /private trial report/],
  ]) {
    const { run, calls } = await exercise(t, fault);
    await assert.rejects(run, error);
    assert.equal(calls.filter(([method]) => method === 'PUT').length, 1);
    assert.ok(!calls.some(([method]) => method === 'GET'));
  }
});

test('empty confirmation or a late complete reply cannot release the restart', async t => {
  for (const [fault, error] of [['empty', /confirmed/], ['late', /timed out/]]) {
    const { run, calls } = await exercise(t, fault);
    await assert.rejects(run, error);
    assert.ok(!calls.some(([method]) => method === 'restart'));
  }
});

test('a warm tenant, failed first request or missing residency cannot be repaired by another fetch', async t => {
  for (const [fault, error] of [
    ['warm', /unexpected smoke residency/], ['absent', /unexpected smoke residency/],
    ['failed', /cold request failed/], ['wrong', /smoke\/hello@v2/], ['replaced', /node restarted/],
  ]) {
    const { run, calls } = await exercise(t, fault);
    await assert.rejects(run, error);
    assert.equal(calls.filter(([, url]) => url === '/smoke/hello').length, fault === 'warm' ? 0 : 1);
  }
});

test('the cold trace must read the deployed code and stay scoped even when the response matches', async t => {
  for (const [fault, error] of [
    ['foreign', /unrelated tenant access/], ['scan', /unrelated tenant access/],
    ['missing-code', /missing node GET tenants\/smoke\/definitions/],
  ]) {
    const { run } = await exercise(t, fault);
    await assert.rejects(run, error);
  }
});
