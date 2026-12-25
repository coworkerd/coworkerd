import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { Agent, request } from 'node:http';
import { hash, requestShape } from './s3-request.mjs';
import { scheduleWindows } from './windows.mjs';

const bucket = 'coworkerd';
const agent = new Agent({ keepAlive: true });
const timedAgent = new Agent({ keepAlive: true, maxSockets: Infinity, maxTotalSockets: Infinity });
const credentials = file => readFile('/secrets/' + file, 'utf8').then(JSON.parse);

async function s3(host, method, key = '', { body = '', timed = false, windowStart, ...options } = {}) {
  const shape = requestShape(host, method, key, { body, ...options });
  const connectionPool = timed ? timedAgent : agent;
  const start = performance.now();
  const timing = windowStart === undefined ? {} : { dispatchMs: start - windowStart };
  return new Promise((resolve, reject) => {
    const fail = description => {
      timing.totalMs = performance.now() - start;
      reject(Object.assign(new Error(`${host} ${method}: ${description}`), { timing }));
    };
    const req = request({ host, port: 8333, method, ...shape, agent: connectionPool,
      signal: AbortSignal.timeout(15000) }, response => {
      timing.headersMs = performance.now() - start;
      response.setEncoding('utf8');
      let text = '';
      response.on('data', chunk => { text += chunk; });
      response.on('error', () => fail('response interrupted'));
      response.on('end', () => {
        timing.totalMs = performance.now() - start;
        resolve({ status: response.statusCode, headers: response.headers, text, timing });
      });
    });
    if (timed) {
      timing.agentQueued = Object.values(connectionPool.requests).some(queue => queue.includes(req));
      req.on('finish', () => { timing.sentMs = performance.now() - start; });
    }
    req.on('socket', socket => {
      timing.socketMs = performance.now() - start;
      timing.reusedSocket = req.reusedSocket;
      if (socket.connecting) socket.once('connect', () => { timing.connectMs = performance.now() - start; });
    });
    req.on('error', error => fail(error.name === 'AbortError' ? 'request timed out' : 'request failed'));
    req.end(body);
  });
}

const s3Code = response => response.text.match(/<Code>([A-Za-z][A-Za-z0-9]{0,63})<\/Code>/)?.[1];

function expect(response, statuses, label) {
  const code = s3Code(response);
  assert.ok(statuses.includes(response.status), `${label}: HTTP ${response.status}${code ? ' ' + code : ''}`);
  return response;
}

function expectDenied(response, label) {
  expect(response, [403], label);
  assert.equal(s3Code(response), 'AccessDenied', label);
}

const list = (host, prefix, credential) => s3(host, 'GET', '', {
  credential, query: { 'list-type': '2', 'max-keys': '1000', prefix },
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

async function checkIdentities(hosts, backend, deploy, denials) {
  const prefix = 'check/storage-acceptance/';
  const moduleKey = 'tenants/default/modules/' + hash('storage-acceptance');
  const seeded = 'protected storage acceptance value';
  const deniedDeletes = new Set();
  const forbiddenWrites = (node, peer) => [
    `members/${peer}/probe/storage-acceptance-denial`, `nodes/${peer}/probe/storage-acceptance-denial`,
    `members/${node}0/probe/storage-acceptance-denial`, `nodes/${node}0/probe/storage-acceptance-denial`,
    'cluster/storage-acceptance-denial', 'tenants/storage-acceptance-denial', 'tenants/default/modules/' + hash(seeded),
  ];
  const nodes = ['node-1', 'node-2', 'node-3'];
  const peerOf = node => nodes.find(peer => peer !== node);
  for (const node of nodes) {
    for (const key of forbiddenWrites(node, peerOf(node))) deniedDeletes.add(key);
  }
  const seedEtags = new Map();
  expect(await s3(hosts[0], 'PUT', moduleKey, { credential: deploy, body: 'storage-acceptance' }), [200], 'module seed');
  for (const key of deniedDeletes) {
    const seed = expect(await s3(hosts[0], 'PUT', key, { credential: deploy, body: seeded }), [200], 'denial seed');
    assert.ok(seed.headers.etag, 'denial seed ETag');
    seedEtags.set(key, seed.headers.etag);
  }
  let checks = 0;
  for (const host of hosts) {
    const check = async (promise, statuses, label) => {
      ++checks;
      return expect(await promise, statuses, `${host}: ${label}`);
    };
    await check(s3(host, 'GET', moduleKey), [403], 'unsigned read');
    const presigned = await check(s3(host, 'GET', moduleKey, { credential: deploy }), [200], 'presigned read');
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
    for (const node of nodes) {
      const credential = await credentials(`nodes/${node}/server.json`);
      const peer = peerOf(node);
      const deny = async (method, key, options = {}) => {
        const target = key || (options.query?.prefix ? 'LIST ' + options.query.prefix : 'LIST without a prefix');
        const response = await s3(host, method, key, { ...options, credential });
        denials.push({ host, node, method, target, status: response.status, code: s3Code(response) });
        expectDenied(response, `${host}: ${node} denied ${method} ${target}`);
        ++checks;
      };
      const shared = [`do/storage-acceptance/shards/0/probe-${node}`,
        `do/storage-acceptance/objects/probe-${node}`, `alarm-wake/${peer}/probe-${node}`];
      await check(s3(host, 'GET', moduleKey, { credential }), [200], `${node} reads tenant modules`);
      await check(s3(host, 'GET', 'cluster/bucket', { credential }), [200], `${node} reads format`);
      for (const listPrefix of ['members/', 'cluster/features/', 'cluster/changes/', 'cluster/retired-nodes/', 'hostnames/', 'tenants/', 'do/',
        'nodes/', 'alarm-wake/']) {
        await check(list(host, listPrefix, credential), [200], `${node} lists ${listPrefix}`);
      }
      for (const own of [`members/${node}/probe/storage-acceptance`, `nodes/${node}/probe/storage-acceptance`, ...shared]) {
        await check(s3(host, 'PUT', own, { credential, body: 'acceptance' }), [200], `${node} writes its allowed key`);
        await check(s3(host, 'DELETE', own, { credential }), [204], `${node} deletes its allowed key`);
      }
      for (const disallowed of forbiddenWrites(node, peer)) {
        await deny('PUT', disallowed, { body: 'denied' });
        await deny('DELETE', disallowed);
        const remaining = await check(s3(host, 'GET', disallowed, { credential: deploy }), [200], 'protected object retained');
        assert.equal(remaining.text, seeded, 'protected bytes retained');
        assert.equal(remaining.headers.etag, seedEtags.get(disallowed), 'protected ETag retained');
      }
      await deny('GET', '', { query: { 'list-type': '2', 'max-keys': '1000' } });
      for (const suffix of ['', '.revoked']) await deny('GET', 'credentials/default/0000000000000000' + suffix);
      await deny('GET', '', { query: { 'list-type': '2', prefix: 'credentials/' } });
      await check(list(host, prefix, credential), [403], `${node} denied unrelated prefix`);
    }
  }
  for (const key of deniedDeletes) {
    expect(await s3(hosts[0], 'DELETE', key, { credential: deploy }), [204], 'denial seed cleanup');
  }
  expect(await s3(hosts[0], 'DELETE', moduleKey, { credential: deploy }), [204], 'module cleanup');
  return checks;
}

const groups = [
  { name: 'create-alone', width: 1 },
  { name: 'create-independent-2', width: 2 }, { name: 'create-contended-2', width: 2, collide: true },
  { name: 'create-independent-16', width: 16 }, { name: 'create-contended-16', width: 16, collide: true },
  { name: 'match-alone', width: 1, match: true }, { name: 'match-independent', width: 2, match: true },
  { name: 'match-contended', width: 2, match: true, collide: true },
];

async function conditionalWrites(hosts, credential, measure) {
  const rounds = measure ? 8 : 2;
  const intervalMs = measure ? 6000 : 0;
  const results = [];
  for (const group of groups) {
    const result = { name: group.name, width: group.width, rounds, intervalMs };
    try {
      await conditionalGroup(hosts, credential, group, result, measure);
    } catch (error) {
      result.failure = [result.failure, error.message].filter(Boolean).join(' | ');
    }
    results.push(result);
  }
  return results;
}

async function conditionalGroup(hosts, credential, { name, width, match, collide }, result, measure) {
  const { rounds, intervalMs } = result;
  // Prepare the same keys and If-Match seed ETags before starting either write schedule.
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

  const acknowledged = new Map();
  async function runRound(index, verifyHosts, windowStart) {
    const { prefix, keys, seeds } = work[index];
    const elapsed = () => windowStart === undefined ? undefined : performance.now() - windowStart;
    const outcomes = await Promise.all(keys.map(async (key, writer) => {
      const body = 'coworkerd acceptance writer ' + writer;
      const condition = match ? { name: 'if-match', value: seeds.get(key) } : { name: 'if-none-match', value: '*' };
      const host = measure ? hosts[0] : hosts[(Math.max(0, index - 1) + writer) % hosts.length];
      try {
        const put = await s3(host, 'PUT', key, { credential, body, condition, timed: measure, windowStart });
        const code = s3Code(put);
        return { key, body, etag: put.headers.etag, sample: { writer, status: put.status, code, ...put.timing } };
      } catch (error) {
        return { sample: { writer, transportFailure: error.message, ...error.timing } };
      }
    }));
    const putsSettledMs = elapsed();
    const samples = outcomes.map(outcome => outcome.sample);
    const winners = outcomes.filter(outcome => outcome.sample.status === 200);
    acknowledged.set(index, winners);
    const allowed = sample => sample.status === 200 ||
      (sample.status === 409 && ['ConditionalRequestConflict', 'OperationAborted'].includes(sample.code)) ||
      (sample.status === 412 && sample.code === 'PreconditionFailed');
    const failures = samples.filter(sample => !allowed(sample)).map(sample =>
      sample.transportFailure ?? `writer ${sample.writer}: HTTP ${sample.status}${sample.code ? ' ' + sample.code : ''}`);
    if (winners.length !== (collide ? 1 : width)) {
      failures.push(`expected ${collide ? 1 : width} winners, got ${winners.length}`);
    }
    if (winners.some(winner => !winner.etag)) failures.push('acknowledged PUT lacked an ETag');

    const primaryCheckStartedMs = elapsed();
    const immediateFailures = await verificationFailures(verifyHosts, prefix, winners, credential);
    const primaryCheckFinishedMs = elapsed();
    failures.push(...immediateFailures);
    return { samples, failures, putsSettledMs, primaryCheckStartedMs, primaryCheckFinishedMs };
  }

  // The warm-up checks the same contract, outside the measurement window.
  const warmup = await runRound(0, hosts);
  const failures = warmup.failures.map(failure => `warm-up: ${failure}`);
  let windows;
  if (measure) {
    const scheduled = await scheduleWindows(rounds, intervalMs, (index, start) => runRound(index + 1, [hosts[0]], start));
    ({ windows } = scheduled);
    Object.assign(result, scheduled, { warmup });
  } else {
    windows = [];
    for (let index = 1; index <= rounds; index++) windows.push({ round: index, ...await runRound(index, hosts) });
  }
  for (const window of windows) {
    failures.push(...(window.failures ?? []).map(failure => `round ${window.round}: ${failure}`));
  }

  const samples = windows.flatMap(window => window.samples);
  result.statuses = Object.fromEntries([200, 409, 412].map(status =>
    [status, samples.filter(sample => sample.status === status).length]));
  if (measure) {
    // Check every admitted round again at all gateways after the fixed request schedule.
    for (const window of windows) {
      if (!acknowledged.has(window.round)) continue;
      window.postWindowFailures = await verificationFailures(hosts, work[window.round].prefix,
        acknowledged.get(window.round), credential);
      failures.push(...window.postWindowFailures.map(failure => `round ${window.round} after window: ${failure}`));
    }
  }

  if (failures.length) result.failure = failures.join(' | ');
  for (const { keys } of work) {
    for (const key of new Set(keys)) expect(await s3(hosts[0], 'DELETE', key, { credential }), [204], name + ' cleanup');
  }
}

async function verificationFailures(hosts, prefix, winners, credential) {
  const checks = await Promise.allSettled(hosts.map(host => verify(host, prefix, winners, credential)));
  return checks.flatMap((check, index) => check.status === 'rejected' ? [`${hosts[index]}: ${check.reason.message}`] : []);
}

try {
  const [backend, mode, ...hosts] = process.argv.slice(2);
  const deploy = await credentials('apiserver/deploy.json');
  let identityChecks = null;
  const identityDenials = [];
  let identityFailure;
  try {
    identityChecks = await checkIdentities(hosts, backend, deploy, identityDenials);
  } catch (error) {
    identityFailure = error.message;
  }
  const groups = await conditionalWrites(hosts, deploy, mode === 'measure');
  console.log(JSON.stringify({ endpoints: hosts.length, identityChecks, identityDenials, identityFailure, groups }));
} catch (error) {
  // Only explicit test labels, HTTP status codes and assertion messages leave the container.
  console.error('S3 acceptance failed:', error.message);
  process.exitCode = 1;
} finally {
  agent.destroy();
  timedAgent.destroy();
}
