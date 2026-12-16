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
    { client: 'node', method: 'PUT', key: 'cluster/bucket', status: 200, start: 5, end: 6, conditional: false },
    { client: 'node', method: 'GET', key: 'tenants/other/../smoke/current', status: 200, start: 7, end: 8 },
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
  const store = await listen(t, createServer(async (req, res) => {
    await text(req);
    const url = new URL(req.url, 'http://store');
    const key = url.pathname.slice('/coworkerd/'.length);
    if (req.method === 'PUT') {
      if (fault === 'lost' && key === keys.manifest('2')) return res.destroy();
      return res.end();
    }
    if (url.searchParams.has('prefix')) {
      return res.end('<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>');
    }
    if (key.endsWith('.revoked') || key === keys.deleted) {
      res.writeHead(404);
      const code = key.endsWith('.revoked') && fault === 'bucket' ? 'NoSuchBucket' : 'NoSuchKey';
      return res.end(key.endsWith('.revoked') && fault === 'empty-404' ? '' :
        '<?xml version="1.0"?><Error><Code>' + code + '</Code><Message>private</Message></Error>');
    }
    if (key === keys.registration) return res.end('{"tenantId":"smoke"}');
    if (key.startsWith(keys.manifests)) return res.writeHead(206).end(manifest(key.slice(-1)));
    res.end('private');
  }));
  const manifest = revision => JSON.stringify({ tenantId: 'smoke', status: 'active', revision });
  async function storage(client) {
    const proxy = await listen(t, relay(client, '127.0.0.1', store));
    return async (key, body) => {
      const response = await fetch('http://127.0.0.1:' + proxy + '/coworkerd/' + key, body === undefined ? {} :
        { method: 'PUT', headers: { 'if-none-match': '*' }, body });
      await response.text();
    };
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
  const code = [keys.definitions + definitionHash, keys.packages + 'b'.repeat(64), keys.modules + hash(
    'export default { fetch() { return new Response("smoke/hello@v1"); } };\n')];
  await init(keys.marker, '{}');
  await init(keys.system, '{}');
  await init(keys.manifest('1', 'default'), '{}');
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
      await api(keys.registration, '{}');
      await api(keys.manifest('1'), manifest('1'));
      return reply({ tenant: { id: 'smoke' }, revision: '1' });
    }
    if (url === path + '/credentials') {
      await api(keys.credential(keyId), '{}');
      return reply({ credential: 'fixture', keyId, scope: 'tenant:smoke' });
    }
    if (url === put) {
      const bytes = await buffer(req);
      received.archive = bytes;
      if (bytes.length !== Number(headers['content-length']) || headers['content-type'] !== 'application/x-tar')
        return res.writeHead(400).end();
      await api(keys.credential(keyId));
      await api(keys.credential(keyId) + '.revoked');
      await active(api, '1');
      for (const key of code) await api(key, 'code');
      await (await fetch('http://127.0.0.1:' + trial + '/__coworkerd/trial-load', { method: 'POST' })).text();
      if (fault === 'lost') {
        await assert.rejects(api(keys.manifest('2'), manifest('2')), /fetch failed/);
        await api(keys.manifest('2'));
      } else await api(keys.manifest('2'), manifest('2'));
      await confirm(api, '2');
      await api(keys.current, '{"format":1,"revision":"2"}');
      await api(keys.position(writer, sequence), '{"format":1,"revisions":{"smoke":"2"}}');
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
    for (const key of code) await node(key);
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
    ['PUT', put, 'Bearer fixture', 'apiserver:8940'],
    ['GET', query, 'Bearer fixture', host],
    ['GET', query, 'Bearer fixture', host],
    ['restart', 'node-1'],
    ['GET', '/smoke/hello', undefined, 'localhost'],
  ]);
  assert.equal(evidence.receipt.sequence, sequence);
  assert.doesNotMatch(JSON.stringify(snapshot()), /private|fixture|Bearer|SMOKE_TAR/);
  assert.ok(evidence.request.end < evidence.cold.request.start);
  assert.ok(evidence.cold.reads.every(e => e.start > evidence.cold.request.start && e.end < evidence.cold.request.end));
  assert.doesNotMatch(JSON.stringify(evidence), /fixture|Bearer/);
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
  check(extra('tenants/default/current'));
  assert.throws(() => check(extra('tenants/smoke-2/current', 'HEAD')), /unrelated tenant access/);
  assert.throws(() => check(extra('tenant-ids/', 'LIST')), /unrelated tenant access/);
  assert.throws(() => check(extra(keys.manifest('2', 'default'), 'PUT', 'api')), /system tenant write/);
  for (const kind of ['usage-proof', 'usage-rows']) {
    assert.throws(() => check(extra('nodes/node-1/' + kind + '/other/2026-12-16T03')), /unrelated tenant usage/);
  }
  assert.throws(() => check(extra(keys.marker, 'PUT', 'init')), /single fresh marker/);
});

test('registration, authentication, trial and publication must complete in order before the upload reply', async t => {
  const { run, snapshot, code } = await exercise(t);
  const { receipt } = await run();
  const { events } = snapshot();
  const check = trace => checkPublication(trace, keyId, receipt);
  const write = key => events.find(e => e.key === key && e.method === 'PUT');
  const upload = events.find(e => e.client === 'upload');
  const trial = events.find(e => e.client === 'trial');
  const manifest = write(keys.manifest('2')), current = write(keys.current);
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
    /registration, revision one/);
  assert.throws(() => check(edit(verification.find(e => e.registered), { registered: false })), /registered active/);
  for (const event of events.filter(e => e.conditional && !code.includes(e.key) && e !== current)) {
    assert.throws(() => check(edit(event, { conditional: false })), /conditional/, event.key);
  }
  assert.throws(() => check(edit(write(code[2]), { end: trial.start + 1 })), /trial started before staging/);
  assert.throws(() => check(edit(manifest, { start: trial.start })), /expected trial/);
  assert.throws(() => check(edit(change, { start: manifest.start })), /expected verified commit/);
  for (const event of [current, change]) {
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
    /unconfirmed manifest read-back/);
  for (const fields of [{ successors: 2 }, { successors: undefined }, { after: keys.manifest('1') }]) {
    assert.throws(() => check(events.map(e => e === page ? { ...e, ...fields } : e)), /unconfirmed successor/);
  }
});
