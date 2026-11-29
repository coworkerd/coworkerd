import assert from 'node:assert/strict';
import { createHash, createHmac } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { Agent, request } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';

const bucket = 'coworkerd';
const agent = new Agent({ keepAlive: true, maxSockets: 16 });
const hash = bytes => createHash('sha256').update(bytes).digest('hex');
const hmac = (key, bytes) => createHmac('sha256', key).update(bytes).digest();
const credentials = file => readFile('/secrets/' + file, 'utf8').then(JSON.parse);
const encode = value => encodeURIComponent(value).replace(/[!'()*]/g, char =>
  '%' + char.charCodeAt(0).toString(16).toUpperCase());
const queryString = query => Object.entries(query).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
  .map(([key, value]) => `${encode(key)}=${encode(value)}`).join('&');

function signature({ method, path, query, headers, date, payloadHash, secretKey }) {
  const day = date.slice(0, 8);
  const scope = day + '/us-east-1/s3/aws4_request';
  const signed = Object.keys(headers).sort();
  const canonicalHeaders = signed.map(name => `${name}:${headers[name]}\n`).join('');
  const canonical = [method, path, queryString(query), canonicalHeaders, signed.join(';'), payloadHash].join('\n');
  const key = hmac(hmac(hmac(hmac('AWS4' + secretKey, day), 'us-east-1'), 's3'), 'aws4_request');
  return { signed: signed.join(';'), scope,
    digest: hmac(key, ['AWS4-HMAC-SHA256', date, scope, hash(canonical)].join('\n')).toString('hex') };
}

async function s3(host, method, key = '', { credential, query = {}, body = '', condition, presign = false,
  container = bucket } = {}) {
  const path = '/' + container + (key ? '/' + key.split('/').map(encode).join('/') : '');
  const address = host + ':8333';
  const headers = { host: address };
  const date = new Date().toISOString().replace(/[:-]|\.\d{3}/g, '');
  if (credential && presign) {
    query = { ...query, 'X-Amz-Algorithm': 'AWS4-HMAC-SHA256',
      'X-Amz-Credential': credential.accessKey + '/' + date.slice(0, 8) + '/us-east-1/s3/aws4_request',
      'X-Amz-Date': date, 'X-Amz-Expires': '60', 'X-Amz-SignedHeaders': 'host' };
    query['X-Amz-Signature'] = signature({ method, path, query, headers, date, payloadHash: 'UNSIGNED-PAYLOAD',
      secretKey: credential.secretKey }).digest;
  } else if (credential) {
    headers['x-amz-date'] = date;
    headers['x-amz-content-sha256'] = hash(body);
    if (condition) headers[condition.name] = condition.value;
    const signed = signature({ method, path, query, headers, date, payloadHash: headers['x-amz-content-sha256'],
      secretKey: credential.secretKey });
    headers.authorization = `AWS4-HMAC-SHA256 Credential=${credential.accessKey}/${signed.scope}, ` +
      `SignedHeaders=${signed.signed}, Signature=${signed.digest}`;
  }
  if (method === 'PUT') headers['content-length'] = Buffer.byteLength(body);
  const search = queryString(query);
  const start = performance.now();
  const timing = {};
  return new Promise((resolve, reject) => {
    const req = request({ host, port: 8333, method, path: path + (search && '?' + search), headers, agent,
      signal: AbortSignal.timeout(15000) }, response => {
      timing.headersMs = performance.now() - start;
      response.setEncoding('utf8');
      let text = '';
      response.on('data', chunk => { text += chunk; });
      response.on('error', () => reject(new Error(`${host} ${method}: response interrupted`)));
      response.on('end', () => {
        timing.totalMs = performance.now() - start;
        resolve({ status: response.statusCode, headers: response.headers, text, timing });
      });
    });
    req.on('socket', socket => {
      timing.socketMs = performance.now() - start;
      timing.reusedSocket = req.reusedSocket;
      if (socket.connecting) socket.once('connect', () => { timing.connectMs = performance.now() - start; });
    });
    req.on('error', () => reject(new Error(`${host} ${method}: request failed`)));
    req.end(body);
  });
}

function expect(response, statuses, label) {
  const code = response.text.match(/<Code>([A-Za-z0-9]+)<\/Code>/)?.[1];
  assert.ok(statuses.includes(response.status), `${label}: HTTP ${response.status}${code ? ' ' + code : ''}`);
  return response;
}

const list = (host, prefix, credential) => s3(host, 'GET', '', {
  credential, query: { 'list-type': '2', prefix },
});

async function verify(host, prefix, winners, credential) {
  const listing = expect(await list(host, prefix, credential), [200], `${host}: list after write`);
  assert.ok(Number.isFinite(Date.parse(listing.headers.date)), `${host}: listing Date`);
  const keys = [...listing.text.matchAll(/<Key>([^<]+)<\/Key>/g)].map(match => match[1]);
  assert.deepEqual(keys.sort(), winners.map(winner => winner.key).sort());
  const dates = [...listing.text.matchAll(/<LastModified>([^<]+)<\/LastModified>/g)];
  assert.equal(dates.length, keys.length, `${host}: LastModified count`);
  assert.ok(dates.every(([, date]) => Number.isFinite(Date.parse(date))), `${host}: LastModified values`);
  await Promise.all(winners.map(async winner => {
    const get = expect(await s3(host, 'GET', winner.key, { credential }), [200], `${host}: winner read`);
    assert.equal(get.text, winner.body, `${host}: acknowledged content`);
    assert.equal(get.headers.etag, winner.etag, `${host}: acknowledged ETag`);
  }));
}

async function checkIdentities(hosts, backend, deploy) {
  const prefix = 'check/storage-acceptance/';
  const bundle = 'bundles/' + hash('storage-acceptance');
  expect(await s3(hosts[0], 'PUT', bundle, { credential: deploy, body: 'storage-acceptance' }), [200], 'bundle seed');
  let checks = 0;
  for (const host of hosts) {
    const check = async (promise, statuses, label) => {
      ++checks;
      return expect(await promise, statuses, `${host}: ${label}`);
    };
    await check(s3(host, 'GET', bundle), [403], 'unsigned read');
    const presigned = await check(s3(host, 'GET', bundle, { credential: deploy, presign: true }), [200], 'presigned read');
    assert.equal(presigned.text, 'storage-acceptance');
    if (backend === 'rustfs') {
      await check(s3(host, 'PUT', '', { credential: deploy, container: 'coworkerd-acceptance-unrelated' }), [403],
        'deploy cannot create a different bucket');
      const buckets = await check(s3(host, 'GET', '', { credential: deploy, container: '' }), [200, 403],
        'deploy bucket-list access');
      if (buckets.status === 200) {
        const names = [...buckets.text.matchAll(/<Name>([^<]+)<\/Name>/g)].map(match => match[1]);
        assert.ok(names.every(name => name === bucket), `${host}: deploy can only enumerate its own bucket`);
      }
      await check(s3(host, 'GET', '', { credential: deploy, container: 'coworkerd-acceptance-control',
        query: { 'list-type': '2' } }), [403], 'deploy cannot list a different bucket');
    }
    for (const node of ['node-1', 'node-2', 'node-3']) {
      const credential = await credentials(`nodes/${node}/server.json`);
      const peer = node === 'node-1' ? 'node-2' : 'node-1';
      const shared = [`do/storage-acceptance/shards/0/probe-${node}`,
        `do/storage-acceptance/objects/probe-${node}`, `alarm-wake/by-owner/${peer}/probe-${node}`];
      await check(s3(host, 'GET', bundle, { credential }), [200], `${node} reads bundles`);
      await check(s3(host, 'GET', 'cluster/format/1', { credential }), [200], `${node} reads format`);
      for (const listPrefix of ['members/', 'cluster/tenants/', 'tenants/', 'do/', 'nodes/', 'alarm-wake/by-owner/']) {
        await check(list(host, listPrefix, credential), [200], `${node} lists ${listPrefix}`);
      }
      for (const own of [`members/${node}/probe/storage-acceptance`, `nodes/${node}/probe/storage-acceptance`, ...shared]) {
        await check(s3(host, 'PUT', own, { credential, body: 'acceptance' }), [200], `${node} writes its allowed key`);
        await check(s3(host, 'DELETE', own, { credential }), [204], `${node} deletes its allowed key`);
      }
      for (const disallowed of [`members/${peer}/probe/storage-acceptance`, `nodes/${peer}/probe/storage-acceptance`,
        `members/${node}0/probe/storage-acceptance`, `nodes/${node}0/probe/storage-acceptance`,
        'cluster/storage-acceptance', 'tenants/storage-acceptance', 'bundles/storage-acceptance']) {
        await check(s3(host, 'PUT', disallowed, { credential, body: 'denied' }), [403], `${node} denied write to ${disallowed}`);
      }
      await check(s3(host, 'GET', 'cluster/credentials/current', { credential }), [403], `${node} denied credential index`);
      await check(list(host, prefix, credential), [403], `${node} denied unrelated prefix`);
    }
  }
  expect(await s3(hosts[0], 'DELETE', bundle, { credential: deploy }), [204], 'bundle cleanup');
  return checks;
}

const groups = [
  { name: 'create-alone', width: 1 }, { name: 'create-independent', width: 16 },
  { name: 'create-contended', width: 16, collide: true },
  { name: 'match-alone', width: 1, match: true }, { name: 'match-independent', width: 2, match: true },
  { name: 'match-contended', width: 2, match: true, collide: true },
];

async function conditionalWrites(hosts, credential, measure) {
  const rounds = measure ? 8 : 2;
  const intervalMs = measure ? 6000 : 0;
  const results = [];
  for (const group of groups) {
    try {
      results.push(await conditionalGroup(hosts, credential, { ...group, rounds, intervalMs, measure }));
    } catch (error) {
      results.push({ name: group.name, width: group.width, rounds, intervalMs, failure: error.message });
    }
  }
  return results;
}

async function conditionalGroup(hosts, credential, { name, width, match, collide, rounds, intervalMs, measure }) {
  // Preparation is outside the write window, including the seed ETag for If-Match.
  const work = [];
  for (let round = 0; round <= rounds; round++) {
    const prefix = `check/storage-acceptance/${name}/${round}/`;
    const keys = Array.from({ length: width }, (_, writer) => prefix + (collide ? 0 : writer));
    const seeds = new Map();
    if (match) {
      for (const key of new Set(keys)) {
        const put = expect(await s3(hosts[0], 'PUT', key, { credential, body: 'seed' }), [200], name + ' seed');
        assert.ok(put.headers.etag, name + ' seed ETag');
        seeds.set(key, put.headers.etag);
      }
    }
    work.push({ prefix, keys, seeds });
  }
  async function runRound({ prefix, keys, seeds }, index, start, verifyHosts) {
    if (start !== undefined) {
      await delay(Math.max(0, start + index * intervalMs - performance.now()));
      assert.ok(performance.now() < start + (index + 1) * intervalMs, name + ' write missed its request window');
    }
    const outcomes = await Promise.all(keys.map(async (key, writer) => {
      const body = 'coworkerd acceptance writer ' + writer;
      const condition = match ? { name: 'if-match', value: seeds.get(key) } : { name: 'if-none-match', value: '*' };
      const host = measure ? hosts[0] : hosts[(index + writer) % hosts.length];
      const put = expect(await s3(host, 'PUT', key, { credential, body, condition }), [200, 409, 412], name);
      return { key, body, etag: put.headers.etag, status: put.status, ...put.timing };
    }));
    const winners = outcomes.filter(outcome => outcome.status === 200);
    assert.equal(winners.length, collide ? 1 : width,
      `${name} winner count (HTTP ${outcomes.map(outcome => outcome.status).join(', ')})`);
    assert.ok(winners.every(winner => winner.etag), name + ' winner ETag');
    await Promise.all(verifyHosts.map(host => verify(host, prefix, winners, credential)));
    const samples = outcomes.map(({ status, socketMs, reusedSocket, connectMs, headersMs, totalMs }) =>
      ({ status, socketMs, reusedSocket, connectMs, headersMs, totalMs }));
    return { samples, winners };
  }
  // Discard one warm-up round. The formal schedule admits the same writes at the same offsets on both backends.
  await runRound(work[0], 0, undefined, hosts);
  const started = measure ? performance.now() : undefined;
  const completed = [];
  for (let round = 0; round < rounds; round++) {
    completed.push(await runRound(work[round + 1], round, started, measure ? [hosts[0]] : hosts));
  }
  if (measure) {
    // Complete the window first, then verify the other RustFS gateways away from timed writes.
    await delay(Math.max(0, started + intervalMs * rounds - performance.now()));
    for (const [round, { winners }] of completed.entries()) {
      await Promise.all(hosts.map(host => verify(host, work[round + 1].prefix, winners, credential)));
    }
  }
  for (const { keys } of work) {
    for (const key of new Set(keys)) expect(await s3(hosts[0], 'DELETE', key, { credential }), [204], name + ' cleanup');
  }
  // Local runs retain only correctness counts. The dedicated runner retains per-request timings.
  const samples = completed.map(round => round.samples);
  return { name, width, rounds, intervalMs, statuses: Object.fromEntries([200, 409, 412].map(status =>
    [status, samples.flat().filter(sample => sample.status === status).length])), ...(measure && { samples }) };
}

try {
  const [backend, mode, ...hosts] = process.argv.slice(2);
  const deploy = await credentials('apiserver/deploy.json');
  let identityChecks = null;
  let identityFailure;
  try {
    identityChecks = await checkIdentities(hosts, backend, deploy);
  } catch (error) {
    identityFailure = error.message;
  }
  const groups = await conditionalWrites(hosts, deploy, mode === 'measure');
  console.log(JSON.stringify({ endpoints: hosts.length, identityChecks, identityFailure, groups }));
} catch (error) {
  // Only explicit test labels, HTTP status codes and assertion messages leave the container.
  console.error('S3 acceptance failed:', error.message);
  process.exitCode = 1;
} finally {
  agent.destroy();
}
