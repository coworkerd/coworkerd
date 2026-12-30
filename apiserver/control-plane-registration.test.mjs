import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readdir, rm, utimes, writeFile } from 'node:fs/promises';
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

async function stopChild(child, exited, timeoutMs = 4000) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  child.kill('SIGTERM');
  const kill = setTimeout(() => child.kill('SIGKILL'), timeoutMs);
  try {
    return await exited;
  } finally {
    clearTimeout(kill);
  }
}

test('control plane registers, prunes stale registrations, and removes its registration on stop',
    { timeout: 45000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-cp-reg-'));
  // key -> { bytes: Buffer, lastModifiedMs: number, etag: string }
  const objects = new Map();
  let failListings = false;
  let announcePosts = 0;
  const heads = [], removals = [];
  let switchAfterHead = false;
  const staleKey = 'members/control-plane-stale25h';
  const renewedKey = 'members/control-plane-renewed';
  const replacedKey = 'members/control-plane-replaced';
  const sibling = 'members/control-plane-node/0000000001';
  const tool = 'members/tool-unrelated';
  let apiserver, apiserverExit, nodeProc, nodeExit, nodeIngressPort;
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

  const store = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const parts = [];
    for await (const part of request) parts.push(part);
    const body = Buffer.concat(parts);
    if (url.pathname === '/__coworkerd/control-plane') {
      ++announcePosts;
      return reply(response, 404, '{"code":"NOT_FOUND"}');
    }
    const key = url.pathname.replace(/^\/coworkerd\/?/, '');
    if (url.searchParams.has('list-type')) {
      if (failListings) return reply(response, 503, '<Error><Code>ServiceUnavailable</Code></Error>');
      const prefix = url.searchParams.get('prefix') ?? '';
      const after = url.searchParams.get('start-after') ?? '';
      const entries = [...objects.entries()]
        .filter(([k]) => k.startsWith(prefix) && k > after)
        .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
        .map(([k, entry]) =>
          `<Contents><Key>${xmlEscape(k)}</Key><Size>${entry.bytes.length}</Size>` +
          `<ETag>${xmlEscape(entry.etag)}</ETag>` +
          `<LastModified>${new Date(entry.lastModifiedMs).toISOString()}</LastModified></Contents>`)
        .join('');
      if (prefix === 'members/control-plane-') {
        // The page is already fixed. A renewal preserves the ETag, and
        // replacement can change the ETag without advancing the clock.
        putObject(renewedKey, objects.get(renewedKey).bytes);
        putObject(replacedKey, '{}', objects.get(replacedKey).lastModifiedMs);
      }
      return reply(response, 200, `<ListBucketResult><IsTruncated>false</IsTruncated>${entries}</ListBucketResult>`, {
        'content-type': 'application/xml',
      });
    }
    if (request.method === 'PUT') {
      if (request.headers['if-none-match'] === '*' && objects.has(key)) return reply(response, 412);
      putObject(key, body, Date.now());
      return reply(response, 200, '', { etag: objects.get(key).etag });
    }
    if (request.method === 'HEAD') {
      heads.push(key);
      if (key === staleKey && switchAfterHead) {
        switchAfterHead = false;
        const old = JSON.parse(objects.get('cluster/bucket').bytes);
        putObject('cluster/bucket', JSON.stringify({ ...old, clusterId: randomBytes(16).toString('hex') }));
      }
      const entry = objects.get(key);
      if (!entry) return reply(response, 404);
      return reply(response, 200, '', {
        'content-length': entry.bytes.length,
        etag: entry.etag,
        'last-modified': new Date(entry.lastModifiedMs).toUTCString(),
      });
    }
    if (request.method === 'DELETE') {
      removals.push(key);
      objects.delete(key);
      return reply(response, 204);
    }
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
    if (request.headers['if-none-match'] && request.headers['if-none-match'] === entry.etag) {
      return reply(response, 304, '', { etag: entry.etag });
    }
    return reply(response, 200, entry.bytes, {
      etag: entry.etag,
      'last-modified': new Date(entry.lastModifiedMs).toUTCString(),
    });
  });

  t.after(async () => {
    await stopChild(nodeProc, nodeExit).catch(() => {});
    await stopChild(apiserver, apiserverExit).catch(() => {});
    await new Promise(done => { store.close(done); store.closeAllConnections(); });
    await rm(directory, { recursive: true, force: true });
  });

  store.listen(0, '127.0.0.1');
  await once(store, 'listening');
  const endpoint = `http://127.0.0.1:${store.address().port}`;
  const env = { ...process.env, AWS_ACCESS_KEY_ID: 'fixture', AWS_SECRET_ACCESS_KEY: 'fixture-only' };

  await runCommand(apiserverBin,
    ['tool', 'init', '--storage-endpoint', endpoint, '--storage-bucket', 'coworkerd',
      '--setup-file', join(directory, 'proposal')], { env });

  // Seed a 25-hour-old leftover registration (must be pruned) and a 1-hour-old one (must stay).
  const now = Date.now();
  const recentKey = 'members/control-plane-recent1h';
  putObject(staleKey, JSON.stringify({ instance: 'old:1', addresses: ['198.51.100.1'] }), now - 25 * 3600 * 1000);
  putObject(recentKey, JSON.stringify({ instance: 'recent:2', addresses: ['198.51.100.2'] }), now - 3600 * 1000);
  for (const name of [renewedKey, replacedKey, sibling, tool])
    putObject(name, JSON.stringify({ instance: 'old:2', addresses: ['127.0.0.1'] }), now - 25 * 3600 * 1000);
  // Seed a fake member pointing at this HTTP server to confirm apiserver sends zero POST /__coworkerd/control-plane.
  putObject(`members/ghost/${'1'.padStart(10, '0')}`, JSON.stringify({
    nodeId: 'ghost', epoch: 1, instance: 'ghost-instance', state: 'active',
    address: `127.0.0.1:${store.address().port}`, startedAtUnixMs: now, writtenAtUnixMs: now,
  }), now);

  const keyFile = join(directory, 'secrets-key.json');
  await writeFile(keyFile, JSON.stringify({ key: 'cd'.repeat(32) }), { mode: 0o600 });
  // Two uploads that were cut short, and what is none of its business. Another control plane can still be at the
  // younger one.
  const uploads = join(directory, 'uploads');
  for (const [name, hours] of [['coworkerd-control-aaaaaa', 25], ['coworkerd-control-bbbbbb', 1], ['other', 25]]) {
    await mkdir(join(uploads, name, 'inside'), { recursive: true });
    await writeFile(join(uploads, name, 'inside', 'code.js'), 'export default {}');
    await utimes(join(uploads, name), new Date(now - hours * 3600 * 1000), new Date(now - hours * 3600 * 1000));
  }
  const apiConfig = join(directory, 'apiserver.json');
  await writeFile(apiConfig, JSON.stringify({
    storage: { endpoint, bucket: 'coworkerd', max503Retries: 0 },
    secrets: { keyFile },
    management: { token: 'fixture-mgmt-token' },
    control: { listenAddress: '127.0.0.1:0', adminCredential: 'fixture-admin-token', pollIntervalMs: 3600000,
      temporaryDirectory: uploads },
  }));

  apiserver = spawn(apiserverBin, ['--config', apiConfig], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  apiserverExit = once(apiserver, 'close');
  void apiserverExit.catch(() => {});
  apiserver.stdout.on('data', d => { apiserverLog += d; });
  apiserver.stderr.on('data', d => { apiserverLog += d; });

  await waitForOutput(apiserver, /\[control\] ready http=127\.0\.0\.1:(\d+)/, () => apiserverLog);
  assert.deepEqual((await readdir(uploads)).sort(), ['coworkerd-control-bbbbbb', 'other']);

  // Registration must already exist in the store when `ready` is printed.
  const ownKeys = [...objects.keys()].filter(k =>
    /^members\/control-plane-[0-9a-f]{32}$/.test(k));
  assert.equal(ownKeys.length, 1, `expected one control-plane registration, got ${JSON.stringify(ownKeys)}`);
  const ownKey = ownKeys[0];
  const ownBody = JSON.parse(objects.get(ownKey).bytes.toString('utf8'));
  assert.ok(typeof ownBody.instance === 'string' && ownBody.instance.length > 0);
  assert.deepEqual(ownBody.addresses, ['127.0.0.1']);
  assert.equal(ownBody.clusterId, JSON.parse(objects.get('cluster/bucket').bytes).clusterId);
  assert.equal(ownBody.memberId, ownKey.slice('members/control-plane-'.length));
  assert.equal(ownBody.role, 'control-plane');
  assert.deepEqual(ownBody.knownFeatures, ['change-recovery']);

  // Wait briefly for the startup prune pass to remove the >24h object while keeping the 1h-old one.
  const pruneDeadline = Date.now() + 5000;
  while (objects.has(staleKey) && Date.now() < pruneDeadline) {
    await new Promise(r => setTimeout(r, 50));
  }
  assert.equal(objects.has(staleKey), false, 'stale (>24h) control-plane registration must be pruned');
  assert.equal(objects.has(recentKey), true, 'recent (1h) control-plane registration must not be pruned');
  for (const kept of [ownKey, renewedKey, replacedKey, sibling, tool]) assert.ok(objects.has(kept), kept);
  assert.deepEqual(heads.filter(k => k.startsWith('members/')).sort(), [renewedKey, replacedKey, staleKey]);
  assert.equal(announcePosts, 0, 'control plane must not send POST /__coworkerd/control-plane');

  // On Linux with the threaded kernel binary, also start a real coworkerd node and verify it reads the registration
  // before serving, rejects POST /__coworkerd/control-plane with 404, and retains the addresses across listing outages.
  if (nodeBin && threadedBin) {
    const peerPort = await freePort();
    const ingressPort = await freePort();
    nodeIngressPort = ingressPort;
    const stackDir = join(directory, 'node-stack');
    await mkdir(stackDir, { recursive: true });
    const nodeConfig = join(directory, 'node.json');
    await writeFile(nodeConfig, JSON.stringify({
      nodeId: 'node-test',
      stackDirectory: stackDir,
      listenAddress: `127.0.0.1:${ingressPort}`,
      peerListenAddress: `127.0.0.1:${peerPort}`,
      advertisedAddress: `127.0.0.1:${peerPort}`,
      secrets: { keyFile },
      management: { token: 'fixture-mgmt-token' },
      storage: { endpoint, bucket: 'coworkerd', max503Retries: 0 },
      egress: { clusterAddresses: [] },
      sandbox: { mode: 'off', syscalls: { mode: 'off' } },
      quarantineProcesses: 0,
      processPool: {
        count: 1,
        threadedExecutable: threadedBin,
      },
      durableObjects: { processes: 0, peers: 0 },
      membership: {
        ttlSeconds: 10, heartbeatIntervalMs: 1000, livenessGraceMs: 3500,
        listIntervalMs: 300, createSettleMs: 50,
      },
    }));

    nodeProc = spawn(nodeBin, ['--config', nodeConfig], { env, stdio: ['ignore', 'pipe', 'pipe'] });
    nodeExit = once(nodeProc, 'close');
    void nodeExit.catch(() => {});
    nodeProc.stdout.on('data', d => { nodeLog += d; });
    nodeProc.stderr.on('data', d => { nodeLog += d; });

    // The node is ready once the lease (10 s) and the grace period (3.5 s) of
    // the lost member "ghost" are over.
    await waitForOutput(nodeProc, /\[server\] ready http=/, () => nodeLog, 30000);

    const auth = { authorization: 'Bearer fixture-mgmt-token' };
    const fetchState = async () => {
      const response = await fetch(`http://127.0.0.1:${ingressPort}/__coworkerd/state`, { headers: auth });
      assert.equal(response.status, 200);
      return response.json();
    };

    // Immediately after startup (read before serving), the node must already hold the control plane registration
    // AND keep the 1h-old registration during its startup 30 s drop grace.
    const initial = await fetchState();
    const regId = ownKey.slice('members/control-plane-'.length);
    const liveEntry = initial.controlPlane.instances.find(entry => entry.id === regId);
    assert.ok(liveEntry, `missing control plane registration in initial state: ${JSON.stringify(initial.controlPlane)}`);
    assert.deepEqual(liveEntry.addresses, ['127.0.0.1']);
    assert.equal(typeof liveEntry.ageMs, 'number');
    assert.ok(liveEntry.ageMs >= 0);
    const recentEntry = initial.controlPlane.instances.find(entry => entry.id === 'recent1h');
    assert.ok(recentEntry, `expected startup drop-grace to keep recent1h: ${JSON.stringify(initial.controlPlane)}`);
    assert.deepEqual(recentEntry.addresses, ['198.51.100.2']);

    // EgressService must include the store-registered control-plane IP in its cluster set (clusterAddresses is empty).
    const egressDeadline = Date.now() + 5000;
    let withEgress = initial;
    while (!withEgress.egress.cluster.addresses.includes('198.51.100.2') && Date.now() < egressDeadline) {
      await new Promise(r => setTimeout(r, 100));
      withEgress = await fetchState();
    }
    assert.ok(withEgress.egress.cluster.addresses.includes('198.51.100.2'),
      `egress cluster addresses missing store-registered control plane IP: ${JSON.stringify(withEgress.egress.cluster)}`);

    // POST /__coworkerd/control-plane must be removed (404).
    const postRes = await fetch(`http://127.0.0.1:${peerPort}/__coworkerd/control-plane`, {
      method: 'POST',
      headers: { ...auth, 'content-type': 'application/json' },
      body: JSON.stringify({ instance: 'spoof:1', addresses: ['203.0.113.5'] }),
    });
    assert.equal(postRes.status, 404, 'POST /__coworkerd/control-plane must return 404');

    // Simulate a listing outage: node must keep the last control-plane addresses with advancing age.
    failListings = true;
    const outageDeadline = Date.now() + 5000;
    let duringOutage;
    while (Date.now() < outageDeadline) {
      duringOutage = await fetchState();
      if (duringOutage.membership.listFailures >= 2) break;
      await new Promise(r => setTimeout(r, 150));
    }
    assert.ok(duringOutage.membership.listFailures >= 2, 'expected listing failures during store outage');
    const kept = duringOutage.controlPlane.instances.find(entry => entry.id === regId);
    assert.ok(kept, 'node dropped control plane registration during store outage');
    assert.deepEqual(kept.addresses, ['127.0.0.1']);
    assert.ok(kept.ageMs >= liveEntry.ageMs, 'ageMs must advance during store outage');
    assert.ok(duringOutage.egress.cluster.addresses.includes('198.51.100.2'),
      'egress cluster addresses lost control plane IP during store outage');

    failListings = false;
  }

  // Graceful stop must delete the control plane's registration object and exit cleanly.
  const [code, signal] = await stopChild(apiserver, apiserverExit);
  assert.equal(signal, null, `apiserver signal=${signal}\n${apiserverLog}`);
  assert.equal(code, 0, `apiserver code=${code}\n${apiserverLog}`);
  assert.match(apiserverLog, /^\[control\] \{"event":"stopped"\}/m);
  assert.equal(objects.has(ownKey), false, 'graceful stop must remove the control plane registration object');
  assert.equal(announcePosts, 0);

  if (!nodeBin) {
    // Change the cluster after the stale address has been listed and
    // inspected. Neither pruning nor shutdown may remove a key there.
    putObject(staleKey, '{}', now - 25 * 3600 * 1000);
    putObject(replacedKey, '{}');
    switchAfterHead = true;
    const before = removals.length;
    await assert.rejects(runCommand(apiserverBin, ['--config', apiConfig], { env }), error =>
      /\[control\] ready/.test(error.message) && /incompatible control bucket/.test(error.message));
    assert.equal(switchAfterHead, false);
    assert.equal(removals.length, before);
    assert.ok(objects.has(staleKey));
  }
  if (nodeProc && nodeIngressPort) {
    const auth = { authorization: 'Bearer fixture-mgmt-token' };
    const regId = ownKey.slice('members/control-plane-'.length);
    const dropDeadline = Date.now() + 5000;
    let dropped = false;
    while (Date.now() < dropDeadline) {
      const response = await fetch(`http://127.0.0.1:${nodeIngressPort}/__coworkerd/state`, { headers: auth });
      const state = await response.json();
      if (!state.controlPlane.instances.some(entry => entry.id === regId)) { dropped = true; break; }
      await new Promise(r => setTimeout(r, 100));
    }
    assert.equal(dropped, true, 'node must drop a control plane registration after clean removal');
  }
});
