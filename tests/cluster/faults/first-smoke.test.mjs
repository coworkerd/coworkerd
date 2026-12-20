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
import { keys, observer, send } from './first-smoke-relay.mjs';
import { checkCold, checkPublication, firstSmoke, firstSmokeOptions } from './first-smoke.mjs';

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
  const literal = '/coworkerd/tenants/other/%2E%2E/smoke/current';
  await send('GET', listing);
  await send('HEAD', '/coworkerd/tenant-ids/other.deleted');
  assert.equal(await send('PUT', '/coworkerd/cluster/bucket', 'private body'), 'private result');
  await send('GET', literal);
  assert.deepEqual(received, [
    ['GET', listing, 'signed', ''],
    ['HEAD', '/coworkerd/tenant-ids/other.deleted', 'signed', ''],
    ['PUT', '/coworkerd/cluster/bucket', 'signed', 'private body'],
    ['GET', literal, 'signed', ''],
  ]);
  assert.deepEqual(snapshot().events, [
    { client: 'node', method: 'LIST', key: 'tenants/other/', status: 200, start: 1, end: 2 },
    { client: 'node', method: 'HEAD', key: 'tenant-ids/other.deleted', status: 404, start: 3, end: 4 },
    { client: 'node', method: 'PUT', key: 'cluster/bucket', status: 200, start: 5, end: 6,
      conditional: false, sharedMarker: false, digest: hash('private body') },
    { client: 'node', method: 'GET', key: 'tenants/other/../smoke/current', status: 200, start: 7, end: 8,
      digest: hash('private result') },
  ]);
});

const writer = '0123456789abcdef';
const sequence = '9007199254740993';
const keyId = 'a'.repeat(16);
const source = 'export default { fetch() { return new Response("smoke/hello@v1"); } };\n';
const directory = JSON.stringify({ format: 2, directory: { modules: [
  { bytes: Buffer.byteLength(source), name: 'index.js', sha256: hash(source), type: 'esm' },
] } });
const definition = JSON.stringify({
  format: 2, workerId: 'smoke/hello', versionId: 'v1', compatibilityDate: '2026-10-01', compatibilityFlags: [],
  mainModule: 'index.js', package: hash(directory), bindings: [], variables: [], assets: false,
  assetsNotFoundHandling: '', assetsRunWorkerFirst: false, assetsRunWorkerFirstRules: [], secrets: [],
  durableObjects: [], declaredClasses: [], deletedClasses: [], renamedClasses: [], subrequestLimit: null,
});
const definitionHash = hash(definition);
const content = new Map([
  [keys.definitions + definitionHash, definition], [keys.packages + hash(directory), directory],
  [keys.modules + hash(source), source],
]);
const code = [...content.keys()];
const registration = tenantId => JSON.stringify({ format: 2, tenantId, createdAtUnixMs: 10 });
const presented = 'cwk_smoke_' + keyId + '_' + '0'.repeat(64);
const credential = JSON.stringify({
  format: 2, tenantId: 'smoke', keyId, scope: 'tenant:smoke', secretHash: hash('0'.repeat(64)),
  description: '', createdAtUnixMs: 10, expiresAtUnixMs: 0,
});

// Keep the scripted records in the shapes used by common/state/manifest-test.c++.
function manifest(revision, tenantId = 'smoke') {
  const limits = { cpuMs: 0, memoryMiB: 0, subrequests: 0, d1Queries: 0 };
  const hello = {
    active: { versionId: 'v1', definitionHash, limits },
    versions: { v1: { definitionHash, uploadedRevision: '2' } },
    routes: [{ host: '*', pathPrefix: '/smoke/hello' }], secrets: {}, namespaces: {},
  };
  return JSON.stringify({
    format: 2, tenantId, revision, writer, computation: hash(tenantId + revision).slice(0, 32),
    generation: revision, createdAtUnixMs: 10, updatedAtUnixMs: 15, status: 'active', note: null,
    quotas: {
      workers: '100', versionsPerWorker: '50', packageBytes: '167772160', assetFiles: '20000',
      assetBytes: '104857600', secrets: '1000', secretBytes: '1048576', hostnames: '100',
      logLinesPerSecond: '100', logBufferBytes: '1048576', maxWorkerCpuMs: '30000',
      maxWorkerMemoryMiB: '512', durableObjectNamespaces: '16', durableObjectBytes: '21474836480',
    },
    defaultLimits: limits, outbound: null, privateNetwork: false, deletion: null, hostnames: {},
    workers: revision === '2' ? { hello } : {}, databases: {},
  });
}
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
  const edits = [{}, { ok: false }, { requestedRevision: '2' }, { viewRevision: '2' },
    { nodeId: 'other' }, { versionId: 'v2' }];
  for (const edit of edits) {
    const response = await fetch('http://127.0.0.1:' + proxy + '/__coworkerd/trial-load', {
      method: 'POST', body: JSON.stringify(edit),
    });
    assert.equal((await response.json()).message, 'private diagnostic');
  }
  assert.deepEqual(snapshot().events.map(e => e.definition), edits.map((_, i) => i ? undefined : definitionHash));
  assert.doesNotMatch(JSON.stringify(snapshot()), /private diagnostic/);
});

test('the relay closes the outer interval at response headers even while the body is streaming', async t => {
  let finish;
  const port = await listen(t, createServer((req, res) => {
    finish = () => res.end('done');
    res.write('start');
  }));
  const { relay, snapshot } = observer();
  for (const client of ['upload', 'ingress']) {
    const proxy = await listen(t, relay(client, '127.0.0.1', port));
    const response = await fetch('http://127.0.0.1:' + proxy + (client === 'upload' ? put : '/smoke/hello'),
      { method: client === 'upload' ? 'PUT' : 'GET' });
    const { start, end } = snapshot().events.at(-1);
    finish();
    assert.equal(await response.text(), 'startdone');
    assert.ok(end > start);
  }
});

// Script the endpoints, keeping the real HTTP clients, archive, six relay
// listeners and event sequence. No binary or external store is needed.
async function exercise(t, fault) {
  const directory = await mkdtemp(join(tmpdir(), 'first-smoke-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const cluster = new Cluster(directory, '', new AbortController().signal, firstSmokeOptions);
  const calls = [], received = {};
  let clock = 0, restarted = false, served = false, pending = true;
  const { relay, snapshot } = observer(fault === 'overflow' ? 2 : undefined);
  const objects = new Map();
  const position = keys.position(writer, sequence);
  const lostWrites = new Set(fault === 'lost-writes' ? [keys.marker, keys.system, keys.manifest('1', 'default'),
    keys.registration, keys.manifest('1'), keys.credential(keyId), position] : []);
  let dropped = false;
  const store = await listen(t, createServer(async (req, res) => {
    const body = await buffer(req);
    const url = new URL(req.url, 'http://store');
    const key = url.pathname.slice('/coworkerd/'.length);
    if (req.method === 'PUT') {
      if (fault === 'retry' && key === keys.manifest('2') && !dropped) {
        dropped = true;
        return res.destroy();
      }
      if (req.headers['if-none-match'] === '*' && objects.has(key)) return res.writeHead(412).end();
      objects.set(key, body);
      if (lostWrites.has(key) || (fault === 'lost' && key === keys.manifest('2'))) return res.destroy();
      return res.end();
    }
    if (url.searchParams.has('prefix')) {
      return res.end('<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>');
    }
    if (fault === 'credential-retry' && key === keys.credential(keyId) && !dropped) {
      dropped = true;
      return res.destroy();
    }
    if (!objects.has(key)) {
      res.writeHead(404);
      const code = key.endsWith('.revoked') && fault === 'bucket' ? 'NoSuchBucket' : 'NoSuchKey';
      return res.end(key.endsWith('.revoked') && fault === 'empty-404' ? '' :
        '<?xml version="1.0"?><Error><Code>' + code + '</Code><Message>private</Message></Error>');
    }
    const bytes = objects.get(key);
    if (req.headers.range || key.startsWith(keys.manifests)) {
      const length = req.headers.range === 'bytes=0-0' ? 1 : bytes.length;
      res.setHeader('Content-Range', `bytes 0-${length - 1}/${bytes.length}`);
      return res.writeHead(206).end(bytes.subarray(0, length));
    }
    res.end(bytes);
  }));
  async function storage(client) {
    const proxy = await listen(t, relay(client, '127.0.0.1', store));
    return async (key, body, options = {}) => {
      const headers = content.has(key) ? {} : { 'if-none-match': '*' };
      const response = await fetch('http://127.0.0.1:' + proxy + '/coworkerd/' + key,
        body === undefined ? options : { method: 'PUT', headers, body });
      await response.text();
    };
  }
  async function create(store, key, body) {
    if (!lostWrites.has(key)) return store(key, body);
    await assert.rejects(store(key, body), /fetch failed/);
    await store(key);
  }
  const init = await storage('init'), api = await storage('api'), node = await storage('node');
  const trial = await listen(t, relay('trial', '127.0.0.1', await listen(t, createServer((req, res) => {
    res.writeHead(fault === 'trial' ? 503 : 200).end(JSON.stringify({ ...verdict, ok: fault !== 'refused' }));
  }))));
  async function confirm(read, revision) {
    await read('?list-type=2&prefix=' + encodeURIComponent(keys.manifests) +
      '&start-after=' + encodeURIComponent(keys.manifest(revision)));
    await read(keys.deleted);
  }
  async function active(read, revision) {
    await read(keys.registration);
    await read(keys.manifest(revision));
    await confirm(read, revision);
  }
  await create(init, keys.marker, JSON.stringify({ format: 2, clusterId: 'a'.repeat(32) }));
  await create(init, keys.system, registration('default'));
  await create(init, keys.manifest('1', 'default'), manifest('1', 'default'));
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
      await create(api, keys.registration, registration('smoke'));
      await create(api, keys.manifest('1'), manifest('1'));
      return reply({ tenant: { id: 'smoke' }, revision: '1' });
    }
    if (url === path + '/credentials') {
      await create(api, keys.credential(keyId), credential);
      return reply({ credential: presented, keyId, scope: 'tenant:smoke' });
    }
    if (url === put) {
      const bytes = await buffer(req);
      received.archive = bytes;
      if (bytes.length !== Number(headers['content-length']) || headers['content-type'] !== 'application/x-tar')
        return res.writeHead(400).end();
      if (fault === 'credential-retry') await assert.rejects(api(keys.credential(keyId)), /fetch failed/);
      await api(keys.credential(keyId));
      await api(keys.credential(keyId) + '.revoked');
      await active(api, '1');
      for (const [key, bytes] of content) await api(key, bytes);
      await (await fetch('http://127.0.0.1:' + trial + '/__coworkerd/trial-load', { method: 'POST' })).text();
      const second = keys.manifest('2');
      if (fault === 'lost' || fault === 'retry') {
        await assert.rejects(api(second, manifest('2')), /fetch failed/);
        if (fault === 'retry') {
          await api(second, undefined, { method: 'HEAD' });
          await api('?list-type=2&prefix=' + encodeURIComponent(second));
          await confirm(api, '2');
        } else await api(second);
      }
      if (fault !== 'lost') await api(second, manifest('2'));
      await confirm(api, '2');
      if (fault === 'restore') objects.delete(code[2]);
      for (const [key, bytes] of content) {
        await api(key);
        if (!objects.has(key)) await api(key, bytes);
      }
      const entry = { format: 2, revisions: { smoke: '2' }, deletedNamespaces: [], claimedHostnames: [] };
      if (fault === 'wrong-change') entry.revisions.smoke = '1';
      if (fault === 'no-deletions') delete entry.deletedNamespaces;
      if (fault === 'no-claims') delete entry.claimedHostnames;
      const rounded = body => body.replace('"format":2', '"format":2.00000000000000001');
      const change = JSON.stringify(entry);
      await create(api, position, fault === 'rounded-change' ? rounded(change) : change);
      if (fault === 'partial') return res.writeHead(503).end('{}');
      if (fault === 'leaked' || fault === 'diagnostics') return reply({ ...receipt, record: {
        revision: '2', trial: { enabled: true, ...(fault === 'leaked' ? { versions: [verdict] } :
          { server: 'node-1-peer:8934', message: 'private diagnostic' }) },
      } });
      if (fault === 'numeric') return reply({ ...receipt, change: { writer, sequence: 1 } });
      if (fault === 'zero' || fault === 'overflow-sequence') {
        return reply({ ...receipt, change: { writer, sequence: fault === 'zero' ? '0' : String(2n ** 64n) } });
      }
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
    await active(node, '2');
    for (const key of code) {
      if (fault === 'corrupt' && key === code[2]) objects.set(key, Buffer.from('different'));
      const range = fault === 'short-' + code.indexOf(key) ? 'bytes=0-0' : 'bytes=0-';
      await node(key, undefined, { headers: { range } });
    }
    if (fault === 'failed') return res.writeHead(503).end();
    res.end(fault === 'wrong' ? 'smoke/hello@v2' : 'smoke/hello@v1');
  }));
  const uploadPort = await listen(t, relay('upload', '127.0.0.1', port));
  const ingressPort = await listen(t, relay('ingress', '127.0.0.1', port));
  cluster.admin = 'admin';
  cluster.management = 'management';
  cluster.urls.apiserver = cluster.urls['node-1'] = 'http://127.0.0.1:' + port;
  cluster.compose = async (args, options) => {
    if (args[0] === 'restart') {
      assert.deepEqual(args, ['restart', 'node-1']);
      assert.equal(restarted, false);
      restarted = true;
      calls.push(args);
      return;
    }
    if (args[0] === 'port') return '127.0.0.1:' + port;
    const op = args.at(-1);
    const vars = op === 'upload' ? ['-e', 'SMOKE_TAR', '-e', 'COWCTL_TOKEN'] : [];
    assert.deepEqual(args, ['exec', '-T', ...vars, 'smoke-relay', 'node', '/first-smoke-relay.mjs', op]);
    if (op === 'read') return JSON.stringify(snapshot());
    return JSON.stringify(await send(op, op === 'upload' ? uploadPort : ingressPort,
      { ...options?.env, COWCTL_TOKEN: options?.token }));
  };
  const run = () => firstSmoke(cluster, { now: () => clock, sleep: async ms => { clock += ms; } });
  return { run, calls, port, cluster, received, snapshot, code };
}

test('one authenticated upload confirms the exact writer position before a single cold fetch', async t => {
  const { run, calls, port, cluster, received, snapshot } = await exercise(t);
  const evidence = await run();
  const host = '127.0.0.1:' + port;
  assert.deepEqual(calls, [
    ['POST', '/v1/tenants', 'Bearer admin', host],
    ['POST', path + '/credentials', 'Bearer admin', host],
    ['PUT', put, 'Bearer ' + presented, 'apiserver:8940'],
    ['GET', query, 'Bearer ' + presented, host],
    ['GET', query, 'Bearer ' + presented, host],
    ['restart', 'node-1'],
    ['GET', '/smoke/hello', undefined, 'localhost'],
  ]);
  assert.equal(evidence.receipt.sequence, sequence);
  assert.doesNotMatch(JSON.stringify(snapshot()), /private|cwk_smoke_|secretHash|Bearer|SMOKE_TAR/);
  assert.ok(evidence.request.end < evidence.cold.request.start);
  assert.ok(evidence.cold.reads.every(e => e.start > evidence.cold.request.start && e.end < evidence.cold.request.end));
  assert.doesNotMatch(JSON.stringify(evidence), /cwk_smoke_|secretHash|Bearer/);
  assert.equal(hash(received.archive), evidence.request.sha256);
  const archive = JSON.parse(await cluster.command('tar', ['-xOf', 'smoke.tar', 'manifest.json']));
  assert.deepEqual(archive.routes, [{ host: '*', pathPrefix: '/smoke/hello', workerId: 'hello' }]);
});

test('reject a failed trial, incomplete trace or ambiguous response before polling', async t => {
  for (const [fault, error] of [
    ['overflow', /trace overflow/], ['trial', /missing trial POST/],
    ['zero', /match/], ['overflow-sequence', /writer sequence overflow/],
    ['bucket', /NoSuchKey/], ['empty-404', /NoSuchKey/], ['diagnostics', /private trial report/],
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

// Replay the observed traffic with one changed fact or order at a time.
// Array order alone cannot tell whether two HTTP operations overlapped.
test('the cold trace requires all reads inside the first ingress request and its reply', async t => {
  const { run, snapshot, code } = await exercise(t);
  await run();
  const { events } = snapshot();
  const check = trace => checkCold(trace, code, '2', keyId);
  const ingress = events.find(e => e.client === 'ingress');
  const reads = events.filter(e => e.client === 'node');
  const before = events.map(e => e === ingress ? { ...e, start: e.end, end: e.end + 1 } : e);
  const after = events.map(e => e === ingress ? { ...e, start: e.start - 1, end: e.start } : e);
  assert.throws(() => check(before), /missing node GET tenant-ids/);
  assert.throws(() => check(after), /missing node GET tenant-ids/);
  for (const read of reads) {
    assert.throws(() => check(events.filter(e => e !== read)), /missing node (GET|LIST)/, read.key);
  }
  assert.throws(() => check(events.map(e => e === reads.at(-1) ? { ...e, end: ingress.end + 1 } : e)),
    /missing node GET tenants\/smoke\/modules/);
  const extra = (key, method = 'GET', client = 'node') => [
    ...events, { key, method, client, status: 404, start: ingress.end + 1, end: ingress.end + 2 },
  ];
  check(extra(keys.manifest('1', 'default')));
  for (const key of ['tenants/default/current', 'nodes/n/usage/2026-12-16T03', 'nodes/n/usage-proof/smoke/2026-12-16T03']) {
    assert.throws(() => check(extra(key)), /obsolete storage access/);
  }
  assert.throws(() => check(extra('tenants/smoke-2/current', 'HEAD')), /unrelated tenant access/);
  assert.throws(() => check(extra('tenant-ids/', 'LIST')), /unrelated tenant access/);
  assert.throws(() => check(extra(keys.manifest('2', 'default'), 'PUT', 'api')), /system tenant write/);
  assert.throws(() => check(extra('nodes/node-1/usage-rows/other/2026-12-16T03/0000000001')),
    /unrelated tenant usage/);
  assert.throws(() => check(extra(keys.marker, 'PUT', 'init')), /single fresh marker/);
  assert.throws(() => check(events.map(e => e.sharedMarker ? { ...e, sharedMarker: false } : e)), /bucket format/);
  for (const key of ['cluster/format/1', 'cluster/format/do-root-1']) {
    assert.throws(() => check(extra(key, 'PUT', 'init')), /legacy marker write/);
  }
});

test('registration, authentication, trial and publication must complete in order before the upload reply', async t => {
  const { run, snapshot, code } = await exercise(t);
  const { receipt } = await run();
  const { events } = snapshot();
  const check = trace => checkPublication(trace, keyId, receipt);
  const write = key => events.find(e => e.key === key && e.method === 'PUT');
  const upload = events.find(e => e.client === 'upload');
  const trial = events.find(e => e.client === 'trial');
  const manifest = write(keys.manifest('2'));
  const change = write(keys.position(writer, sequence));
  const edit = (event, fields) => events.map(e => e === event ? { ...e, ...fields } : e);
  const credentials = events.filter(e => e.method === 'GET' && e.key.startsWith('credentials/'));
  const moved = events.map(e => credentials.includes(e) ? { ...e, start: change.end + e.start,
    end: change.end + e.end } : e === upload ? { ...e, end: change.end + e.end } : e);
  assert.throws(() => check(moved), /credential checks must precede staging/);
  assert.throws(() => check([...events, { ...credentials[0], key: keys.credential('c'.repeat(16)) }]),
    /unexpected credential access/);
  const verification = events.filter(e => e.client === 'api' && e.start > credentials.at(-1).end &&
    e.end < write(code[0]).start);
  for (const read of verification) {
    assert.throws(() => check(events.filter(e => e !== read)), /missing api (GET|LIST)/, read.key);
  }
  assert.throws(() => check(edit(verification.find(e => e.active), { active: false })), /registered active/);
  const first = write(keys.manifest('1'));
  assert.throws(() => check(edit(write(keys.registration), { start: first.end + 1, end: first.end + 2 })),
    /out-of-order create/);
  assert.throws(() => check(edit(verification.find(e => e.registered), { registered: false })), /registered active/);
  for (const event of events.filter(e => e.conditional && !code.includes(e.key))) {
    assert.throws(() => check(edit(event, { conditional: false })), /conditional/, event.key);
  }
  assert.throws(() => check(edit(write(code[2]), { end: trial.start + 1 })), /trial started before staging/);
  assert.throws(() => check(edit(manifest, { start: trial.start })), /out-of-order create/);
  assert.throws(() => check(edit(change, { start: manifest.start })), /out-of-order create/);
  for (const event of [change]) {
    assert.throws(() => check(events.filter(e => e !== event)), /missing api PUT/);
    assert.throws(() => check(edit(event, { end: upload.end + 1 })), /missing api PUT/);
    assert.throws(() => check(edit(event, { revision: '1' })), /unrelated published revision/);
  }
});

test('a lost create reply needs matching bytes, a retained position and a final deletion check', async t => {
  const { run, snapshot } = await exercise(t, 'lost');
  const { receipt } = await run();
  const { events } = snapshot();
  const check = trace => checkPublication(trace, keyId, receipt);
  const read = events.find(e => e.client === 'api' && e.method === 'GET' && e.key === keys.manifest('2'));
  const page = events.find(e => e.client === 'api' && e.after === keys.manifest('2'));
  const mark = events.find(e => e.client === 'api' && e.key === keys.deleted && e.start > page.end);
  for (const event of [read, page, mark]) {
    assert.throws(() => check(events.filter(e => e !== event)), /missing api (GET|LIST)/);
  }
  assert.throws(() => check(events.map(e => e === read ? { ...e, digest: hash('different') } : e)),
    /unconfirmed read-back/);
  for (const fields of [{ successors: 2 }, { successors: undefined }, { after: keys.manifest('1') }]) {
    assert.throws(() => check(events.map(e => e === page ? { ...e, ...fields } : e)), /unconfirmed successor/);
  }
});

test('every staging and revision-one attempt starts after its prerequisites, even if the reply is lost', async t => {
  const { run, snapshot } = await exercise(t, 'credential-retry');
  const { receipt } = await run();
  const events = snapshot().events.map(e => ({ ...e, start: e.start * 3, end: e.end * 3 }));
  const check = trace => checkPublication(trace, keyId, receipt);
  const reads = events.filter(e => e.method === 'GET' && e.key === keys.credential(keyId));
  assert.deepEqual(reads.map(e => e.status), [0, 200]);
  const upload = events.find(e => e.client === 'upload');
  const write = key => events.find(e => e.key === key && e.method === 'PUT');
  function early(key, before, end) {
    const start = before.start - 2;
    const attempt = { ...write(key), start, end: end ?? start + 1, status: end ? 200 : 0 };
    return events.toSpliced(events.indexOf(before), 0, attempt);
  }
  assert.throws(() => check(early(code[2], reads[0], upload.end + 1)), /credential checks must precede staging/);
  assert.throws(() => check(early(keys.manifest('1'), write(keys.registration))), /out-of-order create/);
  assert.throws(() => check(early(keys.manifest('1', 'default'), write(keys.system))), /out-of-order create/);
});

test('an absent revision may retry identical bytes only after checking both attempts', async t => {
  const { run, snapshot } = await exercise(t, 'retry');
  const { receipt } = await run();
  const { events } = snapshot();
  const check = trace => checkPublication(trace, keyId, receipt);
  const attempts = events.filter(e => e.method === 'PUT' && e.key === keys.manifest('2'));
  assert.deepEqual(attempts.map(e => e.status), [0, 200]);
  const checks = events.filter(e => e.client === 'api' && e.start > attempts[0].end &&
    (e.after === keys.manifest('2') || e.key === keys.deleted));
  assert.equal(checks.length, 4);
  for (const event of checks) {
    assert.throws(() => check(events.filter(e => e !== event)), /missing api (GET|LIST)/);
  }
  const head = events.find(e => e.method === 'HEAD' && e.key === keys.manifest('2'));
  const direct = events.map(e => e === head ? { ...e, method: 'GET', missing: true } : e);
  check(direct);
  assert.throws(() => check(direct.map(e => e.key === head.key ? { ...e, missing: false } : e)),
    /unconfirmed read-back absence/);
  assert.throws(() => check(events.filter(e => e.key !== keys.manifest('2') || e.method !== 'LIST')),
    /missing api LIST/);
  assert.throws(() => check(events.map(e => e === attempts[1] ? { ...e, digest: hash('new') } : e)),
    /changed create bytes/);
  assert.throws(() => check(events.filter(e => e !== attempts[1])), /unresolved create/);
});

test('the relay requires a canonical format 2 marker and an exact format 2 change', async t => {
  const port = await listen(t, createServer(async (req, res) => {
    await text(req);
    res.end();
  }));
  const { relay, snapshot } = observer();
  const proxy = await listen(t, relay('api', '127.0.0.1', port));
  async function put(key, body) {
    const response = await fetch('http://127.0.0.1:' + proxy + '/coworkerd/' + key, { method: 'PUT', body });
    await response.text();
    return snapshot().events.at(-1);
  }
  for (const token of ['1', '2', '3', '2.0', '20e-1', '2.00000000000000001', '"2"']) {
    const marker = await put(keys.marker, `{"format":${token},"clusterId":"${'a'.repeat(32)}"}`);
    assert.equal(marker.sharedMarker, token === '2', token);
    const change = await put(keys.position(writer, sequence),
      `{"format":${token},"revisions":{"smoke":"2"},"deletedNamespaces":[],"claimedHostnames":[]}`);
    assert.equal(change.revision, ['2', '2.0', '20e-1'].includes(token) ? '2' : undefined, token);
  }
});

test('the relay checks the actual change body before accepting the returned revision', async t => {
  for (const fault of ['rounded-change', 'no-deletions', 'no-claims', 'wrong-change']) {
    const { run } = await exercise(t, fault);
    await assert.rejects(run, /unrelated published revision/, fault);
  }
});

test('a lost setup or change reply requires a matching read-back before success', async t => {
  const { run, snapshot } = await exercise(t, 'lost-writes');
  const { receipt } = await run();
  const { events } = snapshot();
  const check = trace => checkPublication(trace, keyId, receipt);
  const attempts = events.filter(e => e.method === 'PUT' && e.status === 0);
  assert.equal(attempts.length, 7);
  for (const put of attempts) {
    const read = events.find(e => e.client === put.client && e.key === put.key && e.method === 'GET');
    assert.equal(read.digest, put.digest);
    assert.throws(() => check(events.map(e => e === read ? { ...e, digest: hash('other') } : e)),
      /unconfirmed read-back/, put.key);
    assert.throws(() => check(events.filter(e => e.key !== put.key || e.method !== 'GET')), /missing .* GET/, put.key);
  }
});

test('every new code object needs a post-commit recheck and a missing module must be restored', async t => {
  const { run, snapshot } = await exercise(t, 'restore');
  const { receipt } = await run();
  const { events } = snapshot();
  const check = trace => checkPublication(trace, keyId, receipt);
  for (const key of code) {
    const read = events.find(e => e.client === 'api' && e.method === 'GET' && e.key === key);
    assert.throws(() => check(events.filter(e => e !== read)), /missing api GET/, key);
    if (read.status === 404) {
      assert.throws(() => check(events.filter(e => e.key !== key || e.start <= read.end)), /missing api PUT/);
    }
  }
});

test('cold code reads must cover the complete bytes stored under each hash', async t => {
  for (const fault of ['short-0', 'short-1', 'short-2', 'corrupt']) {
    const { run } = await exercise(t, fault);
    await assert.rejects(run, /incomplete or different code/, fault);
  }
});
