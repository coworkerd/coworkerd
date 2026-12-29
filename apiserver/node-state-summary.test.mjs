import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { createServer as createNetServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

const apiserverBin = process.argv[2];
const nodeBin = process.argv[3];
const threadedBin = process.argv[4];

function freePort() {
  return new Promise((resolve, reject) => {
    const server = createNetServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(error => error ? reject(error) : resolve(port));
    });
  });
}

function xmlEscape(text) {
  return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function etagOf(bytes) {
  return `"${createHash('md5').update(bytes).digest('hex')}"`;
}

function runCommand(file, args, options, timeoutMs = 8000) {
  return new Promise((resolve, reject) => {
    const child = spawn(file, args, { ...options, stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '';
    child.stdout.on('data', d => { out += d; });
    child.stderr.on('data', d => { out += d; });
    const timer = setTimeout(() => { child.kill('SIGKILL'); reject(new Error(`${file} timed out:\n${out}`)); }, timeoutMs);
    child.once('error', error => { clearTimeout(timer); reject(error); });
    child.once('close', (code, signal) => {
      clearTimeout(timer);
      if (code === 0) resolve(out);
      else reject(new Error(`${file} exited ${signal ?? code}:\n${out}`));
    });
  });
}

async function waitForOutput(child, pattern, getLog, timeoutMs = 15000) {
  return new Promise((resolve, reject) => {
    const check = () => {
      const match = getLog().match(pattern);
      if (match) { cleanup(); resolve(match); }
    };
    const onData = () => check();
    const onExit = (code, signal) => { cleanup(); reject(new Error(`exited ${signal ?? code} before ${pattern}:\n${getLog()}`)); };
    const onError = error => { cleanup(); reject(error); };
    const timer = setTimeout(() => { cleanup(); reject(new Error(`timed out waiting for ${pattern}:\n${getLog()}`)); }, timeoutMs);
    const cleanup = () => {
      clearTimeout(timer);
      child.stdout.off('data', onData);
      child.stderr.off('data', onData);
      child.off('exit', onExit);
      child.off('error', onError);
    };
    child.stdout.on('data', onData);
    child.stderr.on('data', onData);
    child.once('exit', onExit);
    child.once('error', onError);
    check();
  });
}

async function stopChild(child, exited, timeoutMs = 6000) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  child.kill('SIGTERM');
  const kill = setTimeout(() => child.kill('SIGKILL'), timeoutMs);
  try {
    return await exited;
  } finally {
    clearTimeout(kill);
  }
}

async function eventually(label, fn, timeoutMs = 10000, intervalMs = 100) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try {
      return await fn();
    } catch (error) {
      lastError = error;
      await new Promise(done => setTimeout(done, intervalMs));
    }
  }
  throw new Error(`${label} within ${timeoutMs} ms: ${lastError?.message ?? lastError}`);
}

test('control plane answers /v1/status and /v1/nodes from object store summaries without calling /__coworkerd/state',
    { timeout: 45000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-summary-'));
  const objects = new Map();
  const getCounts = new Map();
  const putCounts = new Map();
  let failListings = false, failMembers = false;
  let decoyStateHits = 0;
  let apiserver, apiserverExit, nodeProc, nodeExit;
  let apiserverLog = '', nodeLog = '';

  const putObject = (key, body, lastModifiedMs = Date.now()) => {
    const bytes = Buffer.isBuffer(body) ? body : Buffer.from(body);
    objects.set(key, { bytes, lastModifiedMs, etag: etagOf(bytes) });
  };

  const reply = (response, status, body = '', extraHeaders = {}) => {
    const bytes = Buffer.isBuffer(body) ? body : Buffer.from(body);
    response.writeHead(status, {
      date: new Date().toUTCString(),
      'content-length': bytes.length,
      ...extraHeaders,
    }).end(bytes);
  };

  const decoyNode = createServer((request, response) => {
    if (request.url === '/__coworkerd/state') ++decoyStateHits;
    reply(response, 500, '{"error":"must not call /__coworkerd/state"}');
  });

  const store = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const parts = [];
    for await (const part of request) parts.push(part);
    const body = Buffer.concat(parts);
    const key = url.pathname.replace(/^\/coworkerd\/?/, '');
    if (url.searchParams.has('list-type')) {
      const prefix = url.searchParams.get('prefix') ?? '';
      if (failListings || (failMembers && prefix === 'members/')) return reply(response, 503, '<Error><Code>ServiceUnavailable</Code></Error>');
      const after = url.searchParams.get('start-after') ?? '';
      const entries = [...objects.entries()]
        .filter(([k]) => k.startsWith(prefix) && k > after)
        .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
        .map(([k, entry]) =>
          `<Contents><Key>${xmlEscape(k)}</Key><Size>${entry.bytes.length}</Size>` +
          `<ETag>${xmlEscape(entry.etag)}</ETag>` +
          `<LastModified>${new Date(entry.lastModifiedMs).toISOString()}</LastModified></Contents>`)
        .join('');
      return reply(response, 200, `<ListBucketResult><IsTruncated>false</IsTruncated>${entries}</ListBucketResult>`, {
        'content-type': 'application/xml',
      });
    }
    if (request.method === 'PUT') {
      if (request.headers['if-none-match'] === '*' && objects.has(key)) return reply(response, 412);
      putObject(key, body, Date.now());
      putCounts.set(key, (putCounts.get(key) ?? 0) + 1);
      return reply(response, 200, '', { etag: objects.get(key).etag });
    }
    if (request.method === 'HEAD') {
      const entry = objects.get(key);
      if (!entry) return reply(response, 404);
      return reply(response, 200, '', {
        'content-length': entry.bytes.length,
        etag: entry.etag,
        'last-modified': new Date(entry.lastModifiedMs).toUTCString(),
      });
    }
    if (request.method === 'DELETE') {
      objects.delete(key);
      return reply(response, 204);
    }
    getCounts.set(key, (getCounts.get(key) ?? 0) + 1);
    const entry = objects.get(key);
    if (!entry) return reply(response, 404, '<Error><Code>NoSuchKey</Code></Error>');
    if (request.headers.range) {
      if (request.headers['if-match'] !== entry.etag) return reply(response, 412);
      const match = /^bytes=(\d+)-(\d+)$/.exec(request.headers.range);
      if (!match || Number(match[2]) >= entry.bytes.length) return reply(response, 416);
      return reply(response, 206, entry.bytes.subarray(Number(match[1]), Number(match[2]) + 1), {
        etag: entry.etag, 'content-range': 'bytes ' + match[1] + '-' + match[2] + '/' + entry.bytes.length,
      });
    }
    return reply(response, 200, entry.bytes, {
      etag: entry.etag,
      'last-modified': new Date(entry.lastModifiedMs).toUTCString(),
    });
  });

  t.after(async () => {
    await stopChild(nodeProc, nodeExit).catch(() => {});
    await stopChild(apiserver, apiserverExit).catch(() => {});
    await new Promise(done => { decoyNode.close(done); decoyNode.closeAllConnections(); });
    await new Promise(done => { store.close(done); store.closeAllConnections(); });
    await rm(directory, { recursive: true, force: true });
  });

  decoyNode.listen(0, '127.0.0.1');
  store.listen(0, '127.0.0.1');
  await Promise.all([once(decoyNode, 'listening'), once(store, 'listening')]);
  const decoyAddr = `127.0.0.1:${decoyNode.address().port}`;
  const endpoint = `http://127.0.0.1:${store.address().port}`;
  const env = { ...process.env, AWS_ACCESS_KEY_ID: 'fixture', AWS_SECRET_ACCESS_KEY: 'fixture-only' };

  await runCommand(apiserverBin,
    ['tool', 'init', '--storage-endpoint', endpoint, '--storage-bucket', 'coworkerd',
      '--setup-file', join(directory, 'proposal')], { env });

  const now = Date.now();
  const epoch1 = '0000000001';
  const summaryKey1 = `members/node-1/${epoch1}.summary`;
  const suspectsKey1 = `members/node-1/${epoch1}.suspects`;
  const hbKey1 = `members/node-1/${epoch1}`;
  const hbKey2 = `members/node-2/${epoch1}`;

  if (!nodeBin) {
    // Seed node-1 (with summary + suspects) and node-2 (without summary — un-upgraded member).
    putObject(hbKey1, JSON.stringify({
      nodeId: 'node-1', epoch: 1, address: decoyAddr, startedAtUnixMs: now - 10000,
      state: 'active', writtenAtUnixMs: now, instance: 'inst-1', durableProcesses: 0, peerCapabilities: '0',
    }), now);
    putObject(summaryKey1, JSON.stringify({
      nodeId: 'node-1', epoch: 1, instance: 'inst-1',
      version: { server: '0.6.4', source: 'test', workerdCommit: '0'.repeat(40), workerdUpstream: null, patchSeriesSha256: null },
      storage: { appliedTenantsRevision: '4' },
      server: { binarySha256: 'sha-node', pid: 4242, startedAtUnixMs: now - 10000 },
      drain: { draining: false, phase: 'none' },
      deployment: { revision: '4', generation: 1, workerCount: 1, validWorkerCount: 1, invalidWorkerCount: 0,
        routeCount: 1, effectiveRouteCount: 1, watchConnected: true },
      processes: [{ processId: 'p0', processClass: 'ordinary', generation: 1, pid: 4243, state: 'ready',
        residentBytes: 12345678, inFlight: 0, restartCount: 2, rotationCount: 7, spawnedAtUnixMs: now - 9000, binarySha256: 'sha-worker' }],
      configuration: { count: 1, quarantineProcesses: 1, cpuLimitMs: 30000, memoryLimitMiB: 256 },
      sandbox: { mode: 'off', active: false, reason: 'disabled' },
      rotation: { completed: 7 },
    }), now - 1500);
    putObject(suspectsKey1, JSON.stringify({
      acme: { workerId: 'acme/bad', sourceNodeId: 'node-1', processId: 'p0', generation: 1,
        invocationId: 'inv-1', count: 1, recognizedAtUnixMs: now - 1000, expiresAtUnixMs: now + 60000, durationMs: 61000 },
    }), now - 1000);
    putObject(hbKey2, JSON.stringify({
      nodeId: 'node-2', epoch: 1, address: decoyAddr, startedAtUnixMs: now - 10000,
      state: 'active', writtenAtUnixMs: now, instance: 'inst-2', durableProcesses: 0, peerCapabilities: '0',
    }), now);
  }

  const secretsKeyFile = join(directory, 'secrets-key.json');
  await writeFile(secretsKeyFile, JSON.stringify({ key: 'cd'.repeat(32) }), { mode: 0o600 });
  const adminToken = 'summary-test-admin-token-12345678';
  const apiPort = await freePort();
  const apiConfigPath = join(directory, 'apiserver.json');
  await writeFile(apiConfigPath, JSON.stringify({
    storage: {
      endpoint,
      bucket: 'coworkerd',
      max503Retries: 0,
    },
    secrets: { keyFile: secretsKeyFile },
    management: { token: 'summary-test-mgmt-token' },
    membership: { ttlSeconds: 2, heartbeatIntervalMs: 500, livenessGraceMs: 3000 },
    control: {
      listenAddress: `127.0.0.1:${apiPort}`,
      adminCredential: adminToken,
      pollIntervalMs: 500,
    },
  }));

  apiserver = spawn(apiserverBin, ['--config', apiConfigPath], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  apiserverExit = once(apiserver, 'close');
  void apiserverExit.catch(() => {});
  apiserver.stdout.on('data', d => { apiserverLog += d; });
  apiserver.stderr.on('data', d => { apiserverLog += d; });
  await waitForOutput(apiserver, /\[control\] ready /, () => apiserverLog, 15000);

  const api = async (path, { method = 'GET', token = adminToken, body } = {}) => {
    const response = await fetch(`http://127.0.0.1:${apiPort}${path}`, {
      method,
      headers: {
        authorization: `Bearer ${token}`,
        ...(body !== undefined ? { 'content-type': 'application/json' } : {}),
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(5000),
    });
    const text = await response.text();
    assert.equal(response.status, 200, `${method} ${path} -> ${response.status}: ${text}`);
    return JSON.parse(text);
  };

  if (!nodeBin) {
    // Create a tenant + credential to test tenant /v1/status view as well.
    await api('/v1/tenants', { method: 'POST', body: { id: 'alpha' } });
    const cred = await api('/v1/tenants/alpha/credentials', { method: 'POST', body: {} });
    const tenantToken = cred.credential;
    const writer = 'a'.repeat(16);
    const sequence = '9999999999';
    const path = '/v1/tenants/alpha/deployment?writer=' + writer + '&sequence=' + sequence;
    const read = () => api(path, { token: tenantToken });
    // The first membership listing can fail before the directory has a cached view.
    failMembers = true;
    assert.deepEqual(await read(), { confirmed: 0, unconfirmed: 0, complete: false });
    failMembers = false;
    putObject(hbKey1, objects.get(hbKey1).bytes, Date.now());
    putObject(hbKey2, objects.get(hbKey2).bytes, Date.now());

    const status = await api('/v1/status');
    assert.equal(status.storage.tenantsRevision, null);
    assert.equal(status.storage.credentialsRevision, null);
    assert.equal(decoyStateHits, 0, 'apiserver must never call GET /__coworkerd/state for /v1/status');
    const n1 = status.nodes.find(n => n.nodeId === 'node-1');
    const n2 = status.nodes.find(n => n.nodeId === 'node-2');
    assert.ok(n1 && n2, `expected node-1 and node-2 in ${JSON.stringify(status.nodes)}`);
    assert.equal(n1.reachable, true);
    assert.equal(typeof n1.summaryAgeMs, 'number');
    assert.ok(n1.summaryAgeMs >= 0);
    assert.equal(n1.storage.appliedTenantsRevision, '4');
    assert.equal(n1.processes.length, 1);
    assert.equal(n1.processes[0].residentBytes, 12345678);

    // Un-upgraded member without .summary reports reachable: false and names missing summary.
    assert.equal(n2.reachable, false);
    assert.equal(n2.summaryAgeMs, null);
    assert.match(n2.problem, /missing/i);
    assert.equal(n2.storage, undefined);

    // Tenant view includes summaryAgeMs and reduced version ({server}).
    const tenantStatus = await api('/v1/status', { token: tenantToken });
    const tn1 = tenantStatus.nodes.find(n => n.nodeId === 'node-1');
    assert.equal(tn1.reachable, true);
    assert.equal(typeof tn1.summaryAgeMs, 'number');
    assert.deepEqual(Object.keys(tn1.version), ['server']);
    assert.equal(tn1.storage.appliedTenantsRevision, '4');
    assert.equal(tn1.address, undefined);

    // /v1/nodes and /v1/nodes/node-1 include configuration, sandbox, rotation, suspects, usage: null, tenants: null.
    const nodesList = await api('/v1/nodes');
    assert.equal(decoyStateHits, 0, 'apiserver must never call GET /__coworkerd/state for /v1/nodes');
    const detail1 = nodesList.nodes.find(n => n.nodeId === 'node-1');
    assert.equal(detail1.reachable, true);
    assert.equal(detail1.usage, null);
    assert.equal(detail1.tenants, null);
    assert.equal(detail1.configuration.count, 1);
    assert.equal(detail1.sandbox.mode, 'off');
    assert.equal(detail1.suspects.length, 1);
    assert.equal(detail1.suspects[0].tenant, 'acme');
    assert.equal(detail1.suspects[0].synced, true);
    assert.equal(detail1.suspects[0].state, 'suspected');

    const single = await api('/v1/nodes/node-1');
    assert.equal(single.nodeId, 'node-1');
    for (const detail of [detail1, single]) {
      assert.equal(detail.processes[0].rotationCount, 7);
      assert.equal(detail.processes[0].restartCount, 2);
      assert.deepEqual(detail.rotation, { completed: 7 });
    }
    assert.equal(single.usage, null);
    assert.equal(single.tenants, null);

    // ETag caching: repeated /v1/status and /v1/nodes perform 0 extra GETs for .summary and .suspects.
    const sumGetsAfterFirst = getCounts.get(summaryKey1) ?? 0;
    const susGetsAfterFirst = getCounts.get(suspectsKey1) ?? 0;
    await api('/v1/status');
    await api('/v1/nodes');
    assert.equal(getCounts.get(summaryKey1), sumGetsAfterFirst, 'unchanged .summary must hit ETag cache');
    assert.equal(getCounts.get(suspectsKey1), susGetsAfterFirst, 'unchanged .suspects must hit ETag cache');

    // Store outage: refresh heartbeat timestamp first so we know exact start of TTL+grace (5 s).
    putObject(hbKey1, objects.get(hbKey1).bytes, Date.now());
    const freshBeforeOutage = await api('/v1/status');
    const ageBeforeOutage = freshBeforeOutage.nodes.find(n => n.nodeId === 'node-1').summaryAgeMs;
    failListings = true;

    // Right after outage starts (< 5 s): reachable stays true while summaryAgeMs advances.
    await new Promise(done => setTimeout(done, 400));
    const earlyOutage = await api('/v1/status');
    const earlyNode1 = earlyOutage.nodes.find(n => n.nodeId === 'node-1');
    assert.equal(earlyNode1.reachable, true, `expected reachable=true within TTL+grace: ${JSON.stringify(earlyNode1)}`);
    assert.ok(earlyNode1.summaryAgeMs > ageBeforeOutage, `expected summaryAgeMs to advance: ${earlyNode1.summaryAgeMs} vs ${ageBeforeOutage}`);

    // Past TTL + grace (5 s): reachable transitions to false with problem naming since when the store could not be read,
    // while last-known fields and advancing summaryAgeMs stay in both /v1/status and /v1/nodes.
    await eventually('reachable flips to false during store outage while keeping last known fields', async () => {
      const lateOutage = await api('/v1/nodes');
      const lateNode1 = lateOutage.nodes.find(n => n.nodeId === 'node-1');
      assert.equal(lateNode1.reachable, false, JSON.stringify(lateNode1));
      assert.match(lateNode1.problem, /object store could not be read since \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z/);
      assert.ok(lateNode1.summaryAgeMs > earlyNode1.summaryAgeMs);
      assert.ok(lateNode1.lastHeartbeatAgeMs > 5000);
      assert.equal(lateNode1.storage.appliedTenantsRevision, '4');
      assert.equal(lateNode1.processes.length, 1);
      assert.equal(lateNode1.usage, null);
      assert.equal(lateNode1.tenants, null);
    }, 8000, 250);

    // Store recovers -> reachable flips back to true.
    putObject(hbKey1, objects.get(hbKey1).bytes, Date.now());
    failListings = false;
    const recovered = await api('/v1/status');
    const recNode1 = recovered.nodes.find(n => n.nodeId === 'node-1');
    assert.equal(recNode1.reachable, true, JSON.stringify(recNode1));
    assert.equal(recNode1.problem, undefined);

    // A change can be processed without loading alpha. A newer position
    // for a different writer and a high legacy revision cannot confirm it.
    const pending = { confirmed: 0, unconfirmed: 1, complete: false };
    const confirmed = { confirmed: 1, unconfirmed: 0, complete: true };
    const legacy = JSON.parse(objects.get(summaryKey1).bytes);
    const renew = () => putObject(hbKey1, objects.get(hbKey1).bytes, Math.floor(Date.now() / 1000) * 1000);
    renew();
    objects.delete(hbKey2);
    legacy.storage.appliedTenantsRevision = '18446744073709551615';
    putObject(summaryKey1, JSON.stringify(legacy), Date.now() - 1000);
    assert.deepEqual(await read(), pending);
    const progress = { coverage: 'loaded', tenants: 2, through: {
      [writer]: 9999999998, ['b'.repeat(16)]: 9999999999,
    }, writersCut: false, pending: ['unrelated'], pendingCut: false };
    const publish = () => {
      renew();
      putObject(summaryKey1, JSON.stringify({ ...legacy, storage: { appliedTenantsRevision: null },
        deployment: { watchConnected: true, progress } }), Date.now() - 1000);
    };
    publish();
    assert.deepEqual(await read(), pending);
    progress.through[writer] = Number(sequence);
    publish();
    assert.deepEqual(await read(), confirmed);
    assert.deepEqual(await api(path), { ...confirmed, confirmedNodes: ['node-1'], unconfirmedNodes: [] });
    assert.deepEqual((await api('/v1/nodes/node-1')).deployment.progress, {
      ...progress, through: { [writer]: sequence, ['b'.repeat(16)]: '9999999999' },
    });
    assert.ok(!JSON.stringify(await api('/v1/status', { token: tenantToken })).includes('unrelated'));
    progress.pending.push('alpha');
    publish();
    assert.deepEqual(await read(), pending);
    progress.pending.length = 0;
    progress.pendingCut = true;
    publish();
    assert.deepEqual(await read(), pending);
    progress.pendingCut = false;
    publish();
    assert.deepEqual(await read(), confirmed);
    failMembers = true;
    assert.deepEqual(await read(), pending);
    failMembers = false;
    // A wider outage can prevent authentication itself. The admin can
    // still see the stale member, but cannot confirm the change.
    failListings = true;
    const unavailable = await fetch('http://127.0.0.1:' + apiPort + path, {
      headers: { authorization: 'Bearer ' + tenantToken }, signal: AbortSignal.timeout(5000),
    });
    assert.equal(unavailable.status, 503);
    assert.equal((await unavailable.json()).code, 'STORAGE_UNAVAILABLE');
    assert.deepEqual(await api(path), { ...pending, confirmedNodes: [], unconfirmedNodes: ['node-1'] });
    failListings = false;
    renew();
    putObject(hbKey2, JSON.stringify({ nodeId: 'node-2', epoch: 1, address: decoyAddr,
      state: 'active', instance: 'inst-2' }), Date.now() - 1000);
    const joined = { confirmed: 1, unconfirmed: 1, complete: false };
    assert.deepEqual(await read(), joined);
    assert.deepEqual(await api(path), { ...joined, confirmedNodes: ['node-1'], unconfirmedNodes: ['node-2'] });
    objects.delete(hbKey1);
    objects.delete(hbKey2);
    assert.deepEqual(await read(), { confirmed: 0, unconfirmed: 0, complete: false });
    for (const [url, method, status] of [[path.replace('/alpha/', '/other/'), 'GET', 403],
        [path + '&writer=' + writer, 'GET', 400], [path.split('?')[0], 'GET', 400], [path, 'POST', 405]]) {
      const reply = await fetch('http://127.0.0.1:' + apiPort + url, {
        method, headers: { authorization: 'Bearer ' + tenantToken }, signal: AbortSignal.timeout(5000),
      });
      assert.equal(reply.status, status);
      await reply.text();
    }
    assert.equal(decoyStateHits, 0);
    return;
  }

  // Full Linux daemon test with real coworkerd + coworkerd-threaded + coworkerd-apiserver.
  const stackDir = join(directory, 'node-stack');
  await mkdir(stackDir, { recursive: true });
  const nodeIngressPort = await freePort();
  const nodePeerPort = await freePort();
  const nodeConfigPath = join(directory, 'node.json');
  await writeFile(nodeConfigPath, JSON.stringify({
    nodeId: 'node-1',
    stackDirectory: stackDir,
    listenAddress: `127.0.0.1:${nodeIngressPort}`,
    peerListenAddress: `127.0.0.1:${nodePeerPort}`,
    advertisedAddress: `127.0.0.1:${nodePeerPort}`,
    secrets: { keyFile: secretsKeyFile },
    management: { token: 'summary-test-mgmt-token' },
    storage: { endpoint, bucket: 'coworkerd', max503Retries: 0 },
    membership: { ttlSeconds: 4, heartbeatIntervalMs: 500, livenessGraceMs: 3000, listIntervalMs: 500, createSettleMs: 0 },
    desiredState: { pollIntervalMs: 250 },
    egress: { clusterAddresses: [] },
    sandbox: { mode: 'off', syscalls: { mode: 'off' } },
    quarantineProcesses: 0,
    processPool: { count: 1, threadedExecutable: threadedBin },
    durableObjects: { processes: 0, peers: 0 },
    hostCheck: { intervalMs: 0 },
  }));

  nodeProc = spawn(nodeBin, ['--config', nodeConfigPath], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  nodeExit = once(nodeProc, 'close');
  void nodeExit.catch(() => {});
  nodeProc.stdout.on('data', d => { nodeLog += d; });
  nodeProc.stderr.on('data', d => { nodeLog += d; });
  await waitForOutput(nodeProc, /\[server\] ready /, () => nodeLog, 15000);

  // Initial .summary object must already exist as soon as the node prints ready.
  assert.ok(objects.has(summaryKey1), `expected initial summary ${summaryKey1}, have ${[...objects.keys()]}`);

  // Wait until p0 reaches ready and desired-state polling is connected before measuring idle silence.
  await eventually('p0 ready and watchConnected in /v1/nodes', async () => {
    const detail = await api('/v1/nodes/node-1');
    assert.equal(detail.reachable, true);
    assert.equal(detail.usage, null);
    assert.equal(detail.tenants, null);
    assert.equal(typeof detail.summaryAgeMs, 'number');
    assert.equal(detail.deployment.watchConnected, true);
    assert.equal(detail.processes.length, 1);
    assert.equal(detail.processes[0].state, 'ready');
    assert.ok(detail.processes[0].pid > 0);
    assert.equal(detail.processes[0].rotationCount, 0);
    assert.deepEqual(detail.rotation, {});
    assert.equal(detail.processes[0].binarySha256.length, 64);
  }, 10000, 150);

  // Idle check: over 3 seconds (6 heartbeat intervals), heartbeats keep writing while .summary stays quiet (0 PUTs).
  const hbPutsBeforeIdle = putCounts.get(hbKey1) ?? 0;
  const summaryPutsBeforeIdle = putCounts.get(summaryKey1) ?? 0;
  await new Promise(done => setTimeout(done, 3000));
  const hbPutsAfterIdle = putCounts.get(hbKey1) ?? 0;
  const summaryPutsAfterIdle = putCounts.get(summaryKey1) ?? 0;
  assert.ok(hbPutsAfterIdle >= hbPutsBeforeIdle + 4,
    `expected heartbeats to continue during idle: ${hbPutsBeforeIdle} -> ${hbPutsAfterIdle}`);
  assert.equal(summaryPutsAfterIdle, summaryPutsBeforeIdle,
    `idle node must not rewrite .summary on heartbeat cadence: ${summaryPutsBeforeIdle} -> ${summaryPutsAfterIdle}`);

  // A new notice must advance this writer's summary promptly, even for a cold tenant.
  const created = await api('/v1/tenants', { method: 'POST', body: { id: 'fast-rev' } });
  const { writer, sequence } = created.change;
  assert.match(writer, /^[0-9a-f]{16}$/);
  assert.match(sequence, /^[1-9][0-9]*$/);
  const deployStarted = Date.now();
  await eventually('writer progress reaches the tenant deployment query promptly', async () => {
    const status = await api('/v1/tenants/fast-rev/deployment?writer=' + writer + '&sequence=' + sequence);
    assert.deepEqual(status, { confirmed: 1, unconfirmed: 0, complete: true,
      confirmedNodes: ['node-1'], unconfirmedNodes: [] });
    const detail = await api('/v1/nodes/node-1');
    assert.equal(detail.reachable, true);
    assert.equal(detail.storage.appliedTenantsRevision, null);
    assert.ok(BigInt(detail.deployment.progress.through[writer]) >= BigInt(sequence));
  }, 4000, 100);
  const elapsedMs = Date.now() - deployStarted;
  assert.ok(elapsedMs < 4000, `change confirmation took too long: ${elapsedMs} ms`);
  assert.ok((putCounts.get(summaryKey1) ?? 0) > summaryPutsAfterIdle);

  // Clean stop removes members/node-1/<epoch>.summary.
  await stopChild(nodeProc, nodeExit);
  assert.equal(objects.has(summaryKey1), false, 'graceful stop must remove .summary object');
});
