import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { writeFile, mkdir, mkdtemp, readFile, rm, symlink } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';

const run = promisify(execFile);
const marker = 'cluster/bucket';

test('settle competing proposals before control admission and serve only the scoped tenant', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'tool-init-'));
  const path = join(dir, 'proposal');
  const competing = join(dir, 'competitor');
  let replaceAfterRead, unreadable, beforeRead;
  let probeFault;
  const probePrefix = 'members/checker/probe/';
  const objects = new Map();
  const writes = [], requests = [];
  let delayed, trials = 0, rejectTrial = false;
  const batchTrials = [];
  const statements = [];
  const selected = { through: '9007199254740993', checksum: '9223372036854775809', imageSha256: 'a'.repeat(64) };
  const selections = [], copies = [];
  const latestTenant = () => JSON.parse(objects.get([...objects.keys()]
    .filter(name => name.startsWith('tenants/a/manifest/')).sort().at(-1)));
  let failure;
  // Both listeners serve the same bucket. Control polls must not count as tool reads.
  const bucket = trace => createServer(async (req, res) => {
    try {
      const url = new URL(req.url, 'http://localhost');
      const key = url.pathname.replace(/^\/fresh\/?/, '');
      const listing = url.searchParams.has('list-type');
      const target = listing ? url.searchParams.get('prefix') : key;
      assert.doesNotMatch(target, /^cluster\/(?:tenants|credentials)/, 'used an aggregate index');
      trace.push(listing ? 'LIST ' + target : req.method + ' ' + target);
      if (req.method === 'DELETE') {
        objects.delete(key);
        return res.writeHead(204).end();
      }
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const reply = (status, bytes = '') => res.writeHead(status, {
        'content-length': Buffer.byteLength(bytes),
      }).end(bytes);
      if (key === unreadable) return reply(403, '<Error><Code>AccessDenied</Code></Error>');
      if (listing) {
        const prefix = url.searchParams.get('prefix');
        if (prefix === 'nodes/' && url.searchParams.get('delimiter') === '/')
          return reply(200, '<ListBucketResult><IsTruncated>false</IsTruncated>' +
            '<CommonPrefixes><Prefix>nodes/fixture/</Prefix></CommonPrefixes></ListBucketResult>');
        if (prefix === 'members/' && probeFault === 'before-create') objects.set(marker, json(other));
        const after = url.searchParams.get('start-after') ?? '';
        const all = [...objects].filter(([k]) => k.startsWith(prefix) && k > after).sort();
        const page = prefix === 'credentials/a/' || prefix === 'tenant-ids/';
        const token = url.searchParams.get('continuation-token');
        const offset = token ? Number(token.split(':')[0]) : 0;
        if (token) assert.equal(token, offset + ':+/&=');
        const next = page ? Math.min(all.length, offset + 1) : all.length;
        const more = next < all.length;
        const tail = more ? '<NextContinuationToken>' + next + ':+/&amp;=</NextContinuationToken>' : '';
        const entries = all.slice(offset, next)
          .map(([k, v]) => '<Contents><Key>' + k + '</Key><Size>' + v.length + '</Size><LastModified>' +
            new Date().toISOString() + '</LastModified></Contents>').join('');
        return reply(200, '<ListBucketResult><IsTruncated>' + more + '</IsTruncated>' + tail + entries + '</ListBucketResult>');
      }
      if (req.method === 'POST' && url.pathname.startsWith('/__coworkerd/databases/')) {
        const [, , , tenant, name, namespaceId, action, operationId] = url.pathname.split('/');
        if (action === 'restore-point' || action === 'restore') {
          assert.equal(req.headers['x-coworkerd-sql-remaining-ms'], undefined);
          assert.equal(tenant, 'a');
          const db = latestTenant().databases[name];
          assert.equal(db.id, namespaceId);
          if (action === 'restore-point') {
            assert.equal(name, 'books');
            const input = JSON.parse(Buffer.concat(chunks));
            selections.push(input);
            if (input.timestamp === '10') return reply(404, '{"code":"RESTORE_POINT_NOT_FOUND"}');
            return reply(200, JSON.stringify({ namespaceId, ...selected, writtenAtUnixMs: '200' }));
          }
          assert.equal(Buffer.concat(chunks).length, 0);
          assert.equal(db.status, 'restoring');
          assert.equal(db.restore.operationId, operationId);
          assert.equal(db.restore.resolved.checksum, selected.checksum);
          copies.push(namespaceId);
          return reply(200, JSON.stringify({ namespaceId, operationId, firstFileUnixMs: '450' }));
        }
        const remaining = Number(req.headers['x-coworkerd-sql-remaining-ms']);
        assert.ok(remaining > 0 && remaining <= 30000);
        const body = JSON.parse(Buffer.concat(chunks));
        statements.push({ url: req.url, body });
        if (body.sql === 'INSERT INTO books VALUES (1)') return req.socket.destroy();
        return reply(200, JSON.stringify({ success: true, results: [{ value: 17 }] }));
      }
      if (req.method === 'POST' && req.url === '/__coworkerd/trial-load') {
        trials++;
        const [header, edit] = Buffer.concat(chunks).toString().split('\n').map(JSON.parse);
        if (header.revision === 6) {
          assert.equal(req.headers['content-type'], 'application/x-ndjson');
          assert.ok(!objects.has('tenants/a/manifest/0000000007'));
          const { app, service } = edit.workers;
          assert.equal(app.active.versionId, 'v');
          assert.equal(service.active.versionId, 'v');
          batchTrials.push(header.workerId);
          const { definitionHash } = edit.workers[header.workerId.split('/')[1]].active;
          return reply(200, JSON.stringify({ nodeId: 'fixture', workerId: header.workerId,
            versionId: 'v', definitionHash, requestedRevision: '6', viewRevision: '6', ok: true }));
        }
        assert.equal(header.workerId, 'a/app');
        const active = edit.workers.app.active;
        assert.equal(active.versionId, 'v');
        assert.equal(edit.workers.app.routes[0].pathPrefix, '/a/');
        assert.ok(!objects.has('tenants/a/manifest/0000000003'));
        const revision = String(header.revision);
        assert.equal(revision, '2');
        return reply(200, JSON.stringify({ nodeId: 'fixture', workerId: header.workerId,
          versionId: 'v', definitionHash: active.definitionHash, requestedRevision: revision, viewRevision: revision,
          ok: !rejectTrial, ...(rejectTrial ? { category: 'STARTUP', message: 'bad module', processId: 'private' } : {}) }));
      }
      if (req.method === 'PUT') {
        const value = Buffer.concat(chunks);
        writes.push(key);
        if (key === marker) {
          assert.equal(req.headers['if-none-match'], '*');
          const file = delayed ? competing : path;
          assert.equal(await readFile(file, 'utf8'), value.toString() + '\n');
          assert.ok(!objects.has(marker));
          if (!delayed) {
            // Lose the first reply and keep the conditional create pending
            // even after both the tool and its retry have read absence.
            delayed = value;
            req.socket.destroy();
            return;
          }
          // The second initializer has also observed an empty prefix. Let
          // the first create land immediately before the competing PUT.
          assert.notEqual(JSON.parse(value).clusterId, JSON.parse(delayed).clusterId);
          objects.set(marker, delayed);
          return reply(412);
        }
        assert.ok(objects.has(marker), 'ordinary write before confirming the proposal');
        if (key.startsWith(probePrefix)) {
          assert.equal(req.headers['if-none-match'], '*');
          if (probeFault === 'conflict') objects.set(key, Buffer.from('other probe'));
          if (probeFault === 'before-delete') objects.set(marker, json(other));
        }
        if (req.headers['if-none-match'] === '*' && objects.has(key)) return reply(412);
        objects.set(key, value);
        if (key.startsWith(probePrefix) && probeFault === 'lost') return req.socket.destroy();
        return reply(200);
      }
      assert.ok(req.method === 'GET' || req.method === 'HEAD');
      if (req.method === 'GET') beforeRead?.(key);
      if (!objects.has(key)) return reply(404, '<Error><Code>NoSuchKey</Code></Error>');
      const stored = objects.get(key);
      if (key === marker && replaceAfterRead) {
        objects.set(marker, replaceAfterRead);
        replaceAfterRead = undefined;
      }
      const tag = '"' + createHash('sha256').update(stored).digest('hex') + '"';
      res.setHeader('etag', tag);
      const modified = new Date().toUTCString();
      res.setHeader('date', modified);
      res.setHeader('last-modified', modified);
      if (req.headers.range) {
        assert.equal(req.headers['if-match'], tag);
        const [, start, end] = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range);
        res.setHeader('content-range', 'bytes ' + start + '-' + end + '/' + stored.length);
        return reply(206, stored.subarray(Number(start), Number(end) + 1));
      }
      return reply(200, stored);
    } catch (e) {
      failure ??= e;
      req.socket.destroy();
    }
  });
  // The control plane can run maintenance while coldRequests probes
  // the node. Count each client's storage requests independently.
  const nodeRequests = [];
  const nodeServer = bucket(nodeRequests);
  const toolRequests = [];
  const server = bucket(requests);
  const toolServer = bucket(toolRequests);
  t.after(async () => {
    for (const listener of [server, toolServer, nodeServer]) {
      listener.close();
      listener.closeAllConnections();
    }
    await rm(dir, { recursive: true, force: true });
    if (failure) throw failure;
  });
  for (const listener of [server, toolServer, nodeServer]) {
    listener.listen(0, '127.0.0.1');
    await once(listener, 'listening');
  }
  const init = (...args) => run(process.argv[2], ['tool', 'init', '--storage-endpoint',
    'http://127.0.0.1:' + server.address().port, '--storage-bucket', 'fresh', ...args], {
    timeout: 5000, env: { AWS_ACCESS_KEY_ID: randomBytes(12).toString('hex'),
      AWS_SECRET_ACCESS_KEY: randomBytes(24).toString('hex') },
  });
  const resume = () => init('--setup-file', path).catch(e => { throw failure ?? e; });
  const reserved = e => /stays reserved.*Finish the same setup or discard the bucket and the setup file/.test(e.stderr);
  await assert.rejects(resume(), reserved);
  assert.ok(delayed);
  await assert.rejects(resume(), reserved);
  assert.deepEqual(writes, [marker]);
  const lose = () => init('--setup-file', competing);
  await assert.rejects(lose(), reserved);
  const proposal = JSON.parse(delayed);
  assert.equal(proposal.format, 2);
  assert.match(proposal.clusterId, /^[a-f0-9]{32}$/);
  assert.deepEqual(objects.get(marker), delayed);
  const other = JSON.parse(await readFile(competing, 'utf8'));
  assert.equal(other.format, proposal.format);
  assert.notEqual(other.clusterId, proposal.clusterId);
  await assert.rejects(lose(), reserved);
  assert.deepEqual(writes, [marker, marker]);
  assert.deepEqual([...objects.keys()], [marker]);
  const result = JSON.parse((await resume()).stdout);
  assert.equal(result.clusterId, proposal.clusterId);
  assert.equal(result.format, 'present');
  assert.ok(objects.has('tenant-ids/default'));
  assert.ok(!objects.has('tenants/default/current'));
  assert.equal(writes.filter(name => name.startsWith('tenants/default/manifest/')).length, 1);
  assert.ok(writes.some(name => name.startsWith('cluster/changes/')));
  assert.ok(writes.every(name => name === marker || name === 'tenant-ids/default' ||
    name === 'cluster/features/change-recovery' ||
    name.startsWith('tenants/default/') || name.startsWith('cluster/changes/')));
  const recovery = 'cluster/features/change-recovery';
  assert.deepEqual(JSON.parse(objects.get(recovery)), { format: 2, name: 'change-recovery', kind: 'may-ignore' });
  objects.delete(recovery);  // An existing cluster with pre-recovery writers.
  await resume();
  assert.equal(objects.has(recovery), false, 'implicit upgrade on ordinary restart');
  await init('--setup-file', path, '--enable-change-recovery');
  assert.ok(objects.has(recovery));
  const settled = writes.slice();
  await resume();
  await assert.rejects(init(), e => reserved(e) && JSON.parse(e.stderr.split('\n')[0]).clusterId !== proposal.clusterId);
  assert.deepEqual(writes, settled);
  const config = join(dir, 'server.json');
  const keyFile = join(dir, 'key.json');
  const admin = randomBytes(24).toString('hex');
  await writeFile(keyFile, JSON.stringify({ key: randomBytes(32).toString('hex') }), { mode: 0o600 });
  const storage = { endpoint: 'http://127.0.0.1:' + server.address().port, bucket: 'fresh', max503Retries: 0 };
  await writeFile(config, JSON.stringify({
    storage,
    usage: { retentionHours: 0 },
    secrets: { keyFile }, control: { listenAddress: '127.0.0.1:0', adminCredential: admin, pollIntervalMs: 1000 },
  }));
  const env = { AWS_ACCESS_KEY_ID: randomBytes(12).toString('hex'), AWS_SECRET_ACCESS_KEY: randomBytes(24).toString('hex') };
  const stack = join(dir, 'stack');
  const pin = join(stack, 'cluster-id');
  const nodeConfig = join(dir, 'node.json');
  await writeFile(nodeConfig, JSON.stringify({
    nodeId: 'checker', stackDirectory: stack, management: { token: admin }, durableObjects: { processes: 0 },
    storage: { endpoint: 'http://127.0.0.1:' + server.address().port, bucket: 'fresh', max503Retries: 0 },
    secrets: { keyFile }, sandbox: { mode: 'off' }, processPool: { threadedExecutable: process.execPath },
  }));
  const checkNode = async (desired, membership = desired) => {
    const before = requests.length;
    const result = await run(process.argv[3], ['check', '--config', nodeConfig], { env, timeout: 5000 })
      .catch(e => { if (e.code === 1) return e; throw e; });
    if (failure) throw failure;
    const lines = result.stdout.split('\n').filter(s => s.startsWith('[check] ')).map(s => JSON.parse(s.slice(8)));
    const section = name => lines.find(s => s.check === name);
    assert.equal(section('desiredState')?.ok, desired, result.stdout);
    assert.equal(section('membership')?.ok, membership, result.stdout);
    assert.equal(lines.at(-1).ok, membership, result.stdout);
    assert.equal(result.code ?? 0, membership ? 0 : 1);
    assert.ok(!('tenantsRevision' in section('desiredState')));
    const seen = requests.slice(before);
    assert.equal(seen[0], 'GET ' + marker);
    const changes = seen.filter(k => /^(PUT|DELETE) /.test(k));
    if (membership || ['conflict', 'before-delete', 'lost'].includes(probeFault)) {
      assert.match(changes[0], /^PUT members\/checker\/probe\/check-[0-9a-f]{16}-\d+$/);
      const key = changes[0].slice(4);
      if (membership) {
        assert.deepEqual(changes, ['PUT ' + key, 'DELETE ' + key]);
        assert.ok(!objects.has(key));
      } else {
        assert.deepEqual(changes, ['PUT ' + key]);
        assert.equal(objects.get(key).toString(), probeFault === 'conflict' ? 'other probe' : 'coworkerd check --config\n');
        objects.delete(key);
      }
    } else assert.deepEqual(changes, []);
    if (!desired) assert.ok(seen.every(k => k.includes('cluster/')));
    else {
      assert.equal(section('desiredState').clusterFormat, true);
      assert.ok(seen.includes('HEAD tenants/default/modules/' + '0'.repeat(64)));
      assert.ok(seen.includes('LIST members/'));
    }
  };
  const rejectStart = async () => {
    const before = requests.length;
    await assert.rejects(run(process.argv[2], ['--config', config], { env, timeout: 5000 }),
      e => e.code === 1 && /cannot join control bucket/.test(e.stderr) && !e.stdout.includes('ready http='));
    assert.ok(requests.slice(before).includes('GET ' + marker));
    assert.ok(!requests.slice(before).some(r => /^(PUT|DELETE) /.test(r)), 'published before admission');
  };
  // The operator opens membership only after both creates have settled.
  // A late reader must reject each mixed layout before advertising.
  const json = value => Buffer.from(JSON.stringify(value));
  for (const [key, value] of [
    ['cluster/format/1', Buffer.alloc(0)],
    ['cluster/format/do-root-1', Buffer.alloc(0)],
    ['cluster/features/future', json({ format: proposal.format, name: 'future', kind: 'must-understand' })],
    [marker, json({ ...proposal, format: 1 })],
    [marker, json({ ...proposal, format: 0x70000001 })], // Disposable integration buckets.
    [marker, json({ ...proposal, format: proposal.format + 1 })],
    [marker, undefined],
  ]) {
    if (value) objects.set(key, value);
    else objects.delete(key);
    await rejectStart();
    await checkNode(false);
    if (key === marker) objects.set(marker, delayed);
    else objects.delete(key);
  }
  replaceAfterRead = json(other);
  await rejectStart();
  assert.equal(replaceAfterRead, undefined);
  assert.deepEqual(JSON.parse(objects.get(marker)), other);
  objects.set(marker, delayed);
  replaceAfterRead = json(other);
  await checkNode(false);
  assert.deepEqual(JSON.parse(objects.get(marker)), other);
  objects.set(marker, delayed);
  // A self-check can inspect a binding, but only startup can create it.
  await checkNode(true);
  const absent = e => e.code === 'ENOENT';
  await assert.rejects(readFile(stack), absent);
  for (probeFault of ['before-create', 'before-delete', 'conflict', 'lost']) {
    await checkNode(true, false);
    objects.set(marker, delayed);
  }
  probeFault = undefined;
  await mkdir(stack);
  objects.set('cluster/features/future', json({ format: proposal.format, name: 'future', kind: 'may-ignore' }));
  await checkNode(true);
  await assert.rejects(readFile(pin), absent);
  objects.delete('cluster/features/future');
  for (const id of [other.clusterId, proposal.clusterId + '\n', '', proposal.clusterId]) {
    await writeFile(pin, id);
    await checkNode(id === proposal.clusterId);
    assert.equal(await readFile(pin, 'utf8'), id);
  }
  await rm(pin);
  await writeFile(join(dir, 'outside'), proposal.clusterId);
  await symlink(join(dir, 'outside'), pin);
  await checkNode(false);
  await rm(pin);
  const child = spawn(process.argv[2], ['--config', config], {
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  const stopped = once(child, 'close');
  const ready = new Promise((resolve, reject) => {
    child.stderr.on('data', b => { output += b; });
    child.stdout.on('data', b => {
      output += b;
      const match = output.match(/ready http=127\.0\.0\.1:(\d+)/);
      if (match) resolve('http://127.0.0.1:' + match[1] + '/v1/');
    });
    child.once('error', reject);
    child.once('exit', () => reject(new Error('control failed before ready ' + output.slice(-450))));
  });
  const kill = setTimeout(() => child.kill('SIGKILL'), 30000);
  try {
    const url = await ready;
    const line = output.split('\n').find(s => s.startsWith('[control] {"event":"configuration",'));
    assert.ok(line, 'missing control configuration');
    assert.equal(JSON.parse(line.slice('[control] '.length)).usage.retentionHours, 744);
    const request = async (method, path, token, body, status = 200) => {
      const result = await fetch(url + path, { method, headers: { authorization: 'Bearer ' + token },
          body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(5000) });
      const value = await result.json();
      assert.equal(result.status, status, method + ' ' + path + ' ' + (value.code || '') + ' ' + (value.reason || ''));
      return value;
    };
    // Exercise system tenant protection through the same handlers as other tenants.
    // The control plane may renew its own registration during these requests.
    const systemState = () => [...objects].filter(([k]) => /^(tenant-ids|tenants|credentials)\/default(\/|$)/.test(k));
    const beforeSystem = systemState();
    const system = await request('GET', 'tenants/default', admin);
    assert.equal(system.tenant.id, 'default');
    await request('POST', 'tenants', admin, { id: 'default' }, 400);
    for (const [method, suffix, body] of [
      ['PATCH', '', { quotas: { workers: 1 } }], ['DELETE', ''],
      ['POST', '/credentials', {}], ['POST', '/databases/blocked'], ['DELETE', '/databases/blocked'],
      ['DELETE', '/workers/app/namespaces/Counter'], ['DELETE', '/workers/app'],
    ]) {
      const refused = await request(method, 'tenants/default' + suffix, admin, body, 403);
      assert.equal(refused.code, 'FORBIDDEN');
    }
    assert.deepEqual(systemState(), beforeSystem);
    const own = await request('POST', 'tenants', admin, { id: 'a' });
    assert.equal(own.revision, '1');
    assert.ok(own.change.writer);
    await request('POST', 'tenants', admin, { id: 'idle' });
    const key = await request('POST', 'tenants/a/credentials', admin, {});
    assert.ok(key.credential);
    for (const suffix of ['', '.revoked']) {
      unreadable = 'credentials/a/' + key.keyId + suffix;
      const failed = await request('GET', 'tenants/a', key.credential, undefined, 503);
      assert.equal(failed.code, 'STORAGE_UNAVAILABLE');
    }
    unreadable = undefined;
    requests.length = 0;
    const summary = await request('GET', 'tenants/a', key.credential);
    assert.equal(summary.tenant.id, 'a');
    assert.ok(!requests.some(k => k.includes('tenants/idle') || k.includes('tenants/default') ||
      k.startsWith('LIST credentials/') || k === 'LIST tenant-ids/'));
    const beforeDenied = requests.length;
    await request('GET', 'tenants/idle', key.credential, undefined, 403);
    assert.ok(!requests.slice(beforeDenied).some(k => k.includes('tenants/idle') || k.includes('tenant-ids/idle')));
    await request('GET', 'tenants/a/credentials', key.credential, undefined, 403);
    await request('GET', 'tenants/a', 'invalid', undefined, 401);
    const listed = await request('GET', 'tenants/a/credentials?limit=1', admin);
    assert.equal(listed.credentials[0].keyId, key.keyId);
    await writeFile(join(dir, 'cowctl.json'), JSON.stringify({ tenant: 'a', controlPlane: new URL(url).origin }));
    const invoke = async (token, ...args) => (await run(process.execPath, [process.argv[4], ...args], {
      cwd: dir, timeout: 5000, env: { COWCTL_TOKEN: token, HOME: dir },
    })).stdout;
    const another = await request('POST', 'tenants/a/credentials', admin, { description: 'second' });
    const expected = [key.keyId, another.keyId].sort();
    const page = JSON.parse(await invoke(admin, 'credential', 'list', '--json', '--limit', '1'));
    assert.equal(page.cursor, '1:+/&=');
    assert.equal(page.tenant, 'a');
    assert.deepEqual(page.credentials.map(k => k.keyId), expected.slice(0, 1));
    const next = JSON.parse(await invoke(admin, 'credential', 'list', '--json', '--cursor', page.cursor));
    assert.equal(next.cursor, '');
    assert.deepEqual(next.credentials.map(k => k.keyId), expected.slice(1));
    const all = await invoke(admin, 'credential', 'list');
    assert.deepEqual(all.trim().split('\n').map(line => line.slice(0, 16)), expected);
    assert.ok(!all.includes(key.credential) && !all.includes(another.credential));
    const one = JSON.parse(await invoke(admin, 'tenant', 'list', '--limit', '1', '--json'));
    assert.equal(one.cursor, '1:+/&=');
    assert.deepEqual(one.tenants.map(t => t.id), ['a']);
    const tenants = await invoke(admin, 'tenant', 'list');
    assert.match(tenants, /^idle\s+active/m);
    const ownLookup = JSON.parse(await invoke(key.credential, 'tenant', 'get', 'a', '--json'));
    assert.equal(ownLookup.tenant.id, 'a');
    await assert.rejects(invoke(key.credential, 'credential', 'list'), e => e.code === 1 && /FORBIDDEN/.test(e.stderr));
    const now = Date.now();
    const nodeId = 'fixture', tenantId = 'a';
    const at = back => new Date(now - back * 3600000).toISOString().slice(0, 13);
    const share = 'nodes/fixture/usage-rows/a/' + at(2) + '/';
    const cutoff = 'nodes/fixture/usage-retention/' + at(1);
    function row(back, revision, requests) {
      const hour = at(back);
      const name = 'nodes/fixture/usage-rows/a/' + hour + '/' + String(revision).padStart(10, '0');
      objects.set(name, Buffer.from(JSON.stringify({ format: 2, nodeId, tenantId, hour,
        revision, requests: String(requests), cpuMs: 0, isolateMs: 0, logLines: '0', egressBytes: '0' })));
      return name;
    }
    const usage = 'tenants/a/usage';
    row(1, 1, 4);
    for (const state of ['success', 'missing', 'detail', 'expired']) {
      for (const name of objects.keys()) if (name.startsWith(share)) objects.delete(name);
      let revision = 6, highest = row(2, revision, revision);
      beforeRead = name => {
        if (!name.startsWith(share)) return;
        assert.equal(name, highest);
        if (state === 'success' && revision === 8) return;
        ++revision;
        highest = row(2, revision, revision);
        objects.delete(name);
        if (state === 'expired' && revision === 9) objects.set(cutoff, json({ format: proposal.format }));
      };
      requests.length = 0;
      const reply = await request('GET', state === 'detail' ? 'tenants/a' : usage,
        key.credential, undefined, state === 'missing' ? 503 : 200);
      beforeRead = undefined;
      assert.equal(requests.filter(k => k === 'LIST ' + share).length, 2);
      assert.equal(requests.filter(k => k.startsWith('GET ' + share)).length, 3);
      if (state === 'success') {
        assert.deepEqual(reply.rows.map(r => r.requests), [8, 4]);
        assert.equal(reply.total.requests, 12);
      } else if (state === 'missing') {
        assert.equal(reply.code, 'STORAGE_UNAVAILABLE');
        assert.ok(!('rows' in reply || 'total' in reply));
      } else if (state === 'detail') {
        assert.equal(reply.usageLast24h, null);
      } else {
        assert.deepEqual(reply.rows.map(r => r.requests), [4]);
        assert.equal(reply.total.requests, 4);
      }
    }
    objects.delete(cutoff);
    for (const name of objects.keys()) if (name.startsWith('nodes/fixture/usage-rows/')) objects.delete(name);
    const patched = await request('PATCH', 'tenants/a', admin, { hostnames: ['one.test'] });
    assert.equal(patched.revision, '2');
    const epoch = '0000000001';
    objects.set('members/fixture/' + epoch, Buffer.from(JSON.stringify({
      nodeId: 'fixture', address: '127.0.0.1:' + server.address().port, epoch: 1, state: 'active', instance: 'one',
      startedAtUnixMs: Date.now(), writtenAtUnixMs: Date.now(), durableProcesses: 0,
      peerCapabilities: '0', interNodeGeneration: 0,
    })));
    const source = 'export default {}';
    const manifest = { compatibilityDate: '2025-01-01', workers: [{ workerId: 'app', activeVersion: 'v',
      versions: [{ versionId: 'v', mainModule: 'entry', contentHash: createHash('sha256').update(source).digest('hex') }] }],
      routes: [{ workerId: 'app', pathPrefix: '/a', host: '*' }] };
    await mkdir(join(dir, 'app', 'v'), { recursive: true });
    await writeFile(join(dir, 'app', 'v', 'entry'), source);
    const pack = async input => {
      await writeFile(join(dir, 'manifest.json'), JSON.stringify(input));
      await run('tar', ['--format=ustar', '-cf', 'pkg.tar', 'manifest.json', 'app/v/entry'],
        { cwd: dir, env: { ...process.env, COPYFILE_DISABLE: '1' }, signal: t.signal });
      return readFile(join(dir, 'pkg.tar'));
    };
    const extra = await pack({ ...manifest, workers: [...manifest.workers, { workerId: 'other', limits: { cpuMs: 100 } }] });
    const tar = await pack(manifest);
    const put = async (tenant, query, input, status) => {
      const res = await fetch(url + 'tenants/' + tenant + '/workers/app/versions/v' + query,
        { method: 'PUT', headers: { authorization: 'Bearer ' + key.credential }, body: input,
          signal: AbortSignal.timeout(5000) });
      const value = await res.json();
      assert.equal(res.status, status, value.code + ' ' + value.reason);
      return value;
    };
    const startWrites = writes.length;
    await put('idle', '?activate=true', tar, 403);
    await put('a', '?activate=other', tar, 400);
    await put('a', '?activate=true', tar.subarray(0, 200), 400);
    await put('a', '', tar, 400);
    assert.deepEqual(await put('a', '?activate=true', extra, 400),
      { code: 'INVALID_REQUEST', reason: "the package's limits may only name Worker a/app" });
    assert.match((await put('a', '', extra, 400)).reason, /upload without activation takes no limits/);
    assert.equal(trials, 0);
    assert.equal(writes.length, startWrites);
    rejectTrial = true;
    const refused = await put('a', '?activate=true', tar, 422);
    assert.deepEqual(refused, { code: 'LOAD_FAILED', reason: 'node rejected the proposed Worker',
      category: 'STARTUP', message: 'bad module' });
    assert.equal(trials, 1);
    assert.equal((await request('GET', 'tenants/a', key.credential)).counts.workers, 0);
    rejectTrial = false;
    const uploaded = await put('a', '?activate=true', tar, 200);
    assert.equal(trials, 2);
    assert.equal(uploaded.revision, '3');
    assert.equal(uploaded.activated, true);
    assert.equal(uploaded.files, 2);
    const checkPosition = ({ change }) => {
      const notice = objects.get('cluster/changes/' + change.writer + '/' + change.sequence.padStart(10, '0'));
      assert.deepEqual(JSON.parse(notice).revisions, { a: '3' });
    };
    checkPosition(uploaded);
    assert.equal((await request('GET', 'tenants/a', key.credential)).counts.workers, 1);
    const activate = 'tenants/a/workers/app/versions/v:activate';
    await request('POST', activate.replace('/a/', '/idle/'), key.credential, {}, 403);
    const repaired = await request('POST', activate, key.credential, {});
    assert.equal(repaired.unchanged, true);
    assert.equal(repaired.revision, '3');
    assert.notDeepEqual(repaired.change, uploaded.change);
    checkPosition(repaired);
    assert.equal(trials, 2);
    assert.ok(!objects.has('tenants/a/manifest/0000000004'));
    const toolEndpoint = 'http://127.0.0.1:' + toolServer.address().port;
    const tool = async (...args) => {
      const command = run(process.argv[2], ['tool', ...args, '--storage-endpoint', toolEndpoint,
        '--storage-bucket', storage.bucket, '--secrets-key-file', keyFile], { env, timeout: 5000 });
      if (args[0] === 'secret' && args[1] === 'put') command.child.stdin.end('sample-value\n');
      return JSON.parse((await command).stdout);
    };
    const focused = await tool('show', '--tenant', 'a');
    assert.deepEqual(focused.tenants.map(t => [t.tenant, t.revision]), [['a', '3']]);
    assert.equal(focused.tenants[0].workers[0].activeVersion, 'v');
    assert.deepEqual((await tool('secret', 'list', 'app', '--tenant', 'a')).secrets, []);
    assert.ok(toolRequests.some(k => k.startsWith('GET tenants/a/manifest/')));
    assert.ok(!toolRequests.some(k => k === 'LIST tenant-ids/' || / tenants\/(idle|default)\//.test(k)));
    await assert.rejects(tool('show', '--tenant', 'BAD'), e => e.code === 1 && !e.stdout);
    toolRequests.length = 0;
    const inventory = await tool('show');
    assert.deepEqual(inventory.tenants.map(t => t.tenant), ['a', 'default', 'idle']);
    assert.deepEqual(inventory.tenants[0], focused.tenants[0]);
    assert.ok(toolRequests.filter(k => k === 'LIST tenant-ids/').length >= 3);
    const secret = await tool('secret', 'put', 'app', 'TOKEN', '--tenant', 'a', '--max-retries', '0');
    assert.equal(secret.created, true);
    assert.equal(secret.declaredByActiveVersion, false);
    assert.equal(secret.revision, '4');
    const notice = 'cluster/changes/' + secret.change.writer + '/' + secret.change.sequence.padStart(10, '0');
    assert.deepEqual(JSON.parse(objects.get(notice)).revisions, { a: '4' });
    assert.ok(!objects.get('tenants/a/manifest/0000000004').includes('sample-value'));
    const metadata = await request('GET', 'tenants/a/workers/app/secrets', key.credential);
    assert.deepEqual(metadata, await tool('secret', 'list', 'app', '--tenant', 'a'));
    assert.equal(metadata.secrets[0].bytes, 12);
    assert.equal((await tool('secret', 'delete', 'app', 'TOKEN', '--tenant', 'a')).revision, '5');
    assert.deepEqual((await request('GET', 'tenants/a/workers/app/secrets', key.credential)).secrets, []);
    await assert.rejects(tool('remove', '--tenant', 'a', '--worker', 'app', '--worker', 'missing'),
      e => e.code === 1 && !e.stdout);
    assert.ok(!objects.has('tenants/a/manifest/0000000006'));
    const removed = await tool('remove', '--tenant', 'a', '--worker', 'app', '--max-retries', '0');
    assert.deepEqual(removed.removed, ['a/app']);
    assert.equal(removed.revision, '6');
    assert.ok(removed.change.writer && removed.change.sequence);
    const before = JSON.parse(objects.get('tenants/a/manifest/0000000005')).workers.app;
    const after = JSON.parse(objects.get('tenants/a/manifest/0000000006')).workers.app;
    assert.deepEqual(after, { ...before, active: null, routes: [] });
    // Both targets share one file and one trial view. A refused ordinary
    // path must not reach the trial or create the next tenant revision.
    const batchFile = join(dir, 'batch.json');
    const service = { ...manifest.workers[0], workerId: 'service' };
    await mkdir(join(dir, 'service', 'v'), { recursive: true });
    await writeFile(join(dir, 'service', 'v', 'entry'), source);
    await writeFile(batchFile, JSON.stringify({ ...manifest, workers: [...manifest.workers, service] }));
    const batch = (command, file) => run(process.argv[2], ['tool', command, '--tenant', 'a',
      '--manifest', batchFile, '--storage-endpoint', storage.endpoint, '--storage-bucket', storage.bucket,
      '--trial-server', storage.endpoint], { env: { ...env, COWORKERD_CONFIG: file }, timeout: 5000 });
    const disabled = join(dir, 'disabled.json');
    await writeFile(disabled, JSON.stringify({ storage, secrets: { keyFile }, control: { pathRouting: false } }));
    await assert.rejects(batch('upsert', disabled), /path routing disabled/);
    await assert.rejects(batch('upsert', ''), /path routing disabled/);
    assert.deepEqual(batchTrials, []);
    const deployed = JSON.parse((await batch('upsert', config)).stdout);
    assert.deepEqual(batchTrials, ['a/app', 'a/service']);
    assert.equal(deployed.revision, '7');
    assert.ok(deployed.change.writer && deployed.change.sequence);
    assert.deepEqual(deployed.workers, batchTrials);
    await assert.rejects(batch('upsert', disabled), /path routing disabled/);
    await writeFile(batchFile, JSON.stringify(manifest));
    const applied = JSON.parse((await batch('apply', config)).stdout);
    assert.equal(applied.revision, '8');
    assert.deepEqual(applied.removed, ['a/service']);
    assert.deepEqual(applied.trial.versions, []);
    const final = JSON.parse(objects.get('tenants/a/manifest/0000000008'));
    assert.equal(final.workers.app.active.versionId, 'v');
    assert.equal(final.workers.service.active, null);
    assert.ok(final.workers.service.versions.v);
    const bookPath = 'tenants/a/databases/books';
    const { database } = await request('POST', bookPath, key.credential);
    const read = { sql: 'SELECT ? AS value', params: [17] };
    await request('POST', bookPath + '/query?resultsFormat=BAD', key.credential, read, 400);
    await request('POST', bookPath.replace('/a/', '/idle/') + '/query', key.credential, read, 403);
    assert.deepEqual(await request('POST', bookPath + '/query', key.credential, read),
      { success: true, results: [{ value: 17 }] });
    const target = '/__coworkerd/databases/a/books/' + database.namespaceId + '/query?resultsFormat=';
    assert.deepEqual(statements, [{ url: target + 'ARRAY_OF_OBJECTS', body: read }]);
    const insert = { sql: 'INSERT INTO books VALUES (1)' };
    const uncertain = await request('POST', bookPath + '/query?resultsFormat=ROWS_AND_COLUMNS', key.credential, insert, 503);
    assert.equal(uncertain.code, 'RESULT_UNCERTAIN');
    assert.deepEqual(statements.slice(1), [{ url: target + 'ROWS_AND_COLUMNS', body: insert }]);
    const info = bookPath + '/time-travel/info';
    const restore = bookPath + '/time-travel/restore';
    const bookmark = `cwk2_${database.namespaceId}.${selected.through}.${selected.checksum}.${selected.imageSha256}`;
    await request('GET', info + '?timestamp=1&timestamp=2', key.credential, undefined, 400);
    await request('GET', info + '?bookmark=invalid', key.credential, undefined, 400);
    await request('GET', info + '?timestamp=10', key.credential, undefined, 404);
    assert.deepEqual(await request('GET', info, key.credential), {
      database: 'books', point: { revision: selected.through, writtenAtUnixMs: '200', bookmark },
    });
    const operationId = 'restore-books-001';
    const copy = { name: 'copy', operationId, bookmark };
    await request('POST', restore, key.credential, { ...copy, timestamp: '250' }, 400);
    const completed = await request('POST', restore, key.credential, copy);
    assert.equal(completed.phase, 'completed');
    assert.equal(completed.operationId, operationId);
    assert.equal(completed.database, 'copy');
    assert.notEqual(completed.namespaceId, database.namespaceId);
    assert.deepEqual(completed.point, { revision: selected.through, bookmark });
    const active = latestTenant().databases.copy;
    assert.equal(active.id, completed.namespaceId);
    assert.equal(active.restoredAtUnixMs, 450);
    assert.equal(active.restore, null);
    assert.equal(active.restoreReceipt.sourceNamespaceId, database.namespaceId);
    assert.deepEqual(active.restoreReceipt.resolved, active.restoreReceipt.requested);
    const replay = await request('POST', restore, key.credential, copy);
    assert.equal(replay.namespaceId, completed.namespaceId);
    assert.equal(replay.revision, completed.revision);
    await request('POST', restore, key.credential, { ...copy, name: 'other' }, 409);
    assert.deepEqual(selections, [{ timestamp: '10' }, { timestamp: '9223372036854775807' }, selected]);
    assert.deepEqual(copies, [completed.namespaceId]);
    await request('DELETE', 'tenants/a/credentials/' + key.keyId, admin);
    await request('GET', 'tenants/a', key.credential, undefined, 401);
    const member = [...objects.keys()].find(k => k.startsWith('members/control-plane-'));
    const record = JSON.parse(objects.get(member));
    assert.equal(record.clusterId, proposal.clusterId);
    assert.equal(record.role, 'control-plane');
    assert.equal(record.memberId, member.slice('members/control-plane-'.length));
    assert.deepEqual(record.knownFeatures, ['change-recovery']);
    assert.ok(!Object.hasOwn(record, 'format'));
    const nodeStorage = { ...storage, endpoint: 'http://127.0.0.1:' + nodeServer.address().port };
    await coldRequests({ url, dir, env, admin, storage: nodeStorage, keyFile, requests: nodeRequests, proposal });
  } finally {
    child.kill('SIGTERM');
    const [code] = await stopped;
    clearTimeout(kill);
    assert.equal(code, 0);
  }
  // Only what the commands that wrote left behind for the nodes.
  assert.deepEqual([...objects.keys()].filter(k => k.startsWith('members/control-plane-')), ['members/control-plane-tool']);
  assert.ok(requests.some(k => k.startsWith('DELETE members/control-plane-')));
  assert.deepEqual(writes.filter(k => k === marker), [marker, marker]);
  const afterShutdown = writes.slice();
  objects.set(marker, Buffer.from(JSON.stringify({ ...proposal, clusterId: randomBytes(16).toString('hex') })));
  await assert.rejects(resume(), reserved);
  assert.deepEqual(writes, afterShutdown);
});

// Use a real node and the control plane's published objects. File membership
// needs no storage writer. An assets-only upload requires neither a trial
// responder nor a running JavaScript process.
async function coldRequests({ url, dir, env, admin, storage, keyFile, requests, proposal }) {
  const tenants = ['routes', 'generation'];
  const digest = bytes => createHash('sha256').update(bytes).digest('hex');
  for (const tenant of tenants) {
    const base = url + 'tenants/' + tenant;
    const create = async (path, body) => {
      const response = await fetch(path, { method: 'POST', body: JSON.stringify(body),
        headers: { authorization: 'Bearer ' + admin }, signal: AbortSignal.timeout(5000) });
      assert.equal(response.status, 200);
      return response.json();
    };
    await create(url + 'tenants', { id: tenant, defaultLimits: { cpuMs: 700 } });
    const { credential } = await create(base + '/credentials', {});
    const bytes = Buffer.from('file of ' + tenant);
    const prefix = '/' + tenant + '/app';
    const path = prefix + '/file.txt';
    const contents = JSON.stringify({ assets: [{ bytes: bytes.length, contentType: 'text/plain',
      path, sha256: digest(bytes) }], modules: [] });
    const version = { versionId: 'v1', format: 'v2', compatibilityDate: '2026-10-01',
      mainModule: '', contentHash: digest(contents), assets: { notFoundHandling: 'none' } };
    const manifest = { workers: [{ workerId: 'app', activeVersion: 'v1', versions: [version] }],
      routes: [{ host: '*', workerId: 'app', pathPrefix: prefix }] };
    const root = join(dir, tenant);
    const target = join(root, 'app', 'v1');
    await mkdir(join(target, '__coworkerd_assets', prefix), { recursive: true });
    await writeFile(join(target, '__coworkerd_assets', path), bytes);
    await writeFile(join(target, 'package.json'), contents);
    await writeFile(join(root, 'manifest.json'), JSON.stringify(manifest));
    const archive = join(root, 'package.tar');
    await run('tar', ['--format=ustar', '-cf', archive, '-C', root, 'manifest.json', 'app'],
      { env: { ...process.env, COPYFILE_DISABLE: '1' }, timeout: 5000 });
    const upload = await fetch(base + '/workers/app/versions/v1?activate=true', { method: 'PUT',
      body: await readFile(archive), headers: { authorization: 'Bearer ' + credential },
      signal: AbortSignal.timeout(5000) });
    assert.equal(upload.status, 200);
    const result = await upload.json();
    assert.equal(result.workerId, tenant + '/app');
    assert.equal(result.activated, true);
    assert.equal(result.revision, '2');
    assert.ok(result.change.writer);
    if (tenant === 'routes') {
      const patched = await fetch(base + '/workers/app', { method: 'PATCH',
        headers: { authorization: 'Bearer ' + credential }, body: JSON.stringify({ limits: { cpuMs: 1000 } }),
        signal: AbortSignal.timeout(5000) });
      assert.equal(patched.status, 200);
    }
  }

  // Keep the node's Unix socket addresses short even with a long TMPDIR.
  const stack = await mkdtemp('/tmp/catalog-');
  try {
    const peer = createServer();
    peer.listen(0, '127.0.0.1');
    await once(peer, 'listening');
    const peerListenAddress = '127.0.0.1:' + peer.address().port;
    const config = join(stack, 'node.json');
    await writeFile(config, JSON.stringify({
      nodeId: 'cold', peerListenAddress, management: { token: admin }, secrets: { keyFile }, storage,
      membership: { backend: 'file' }, desiredState: { backend: 'objectStore', pollIntervalMs: 60000 },
      processPool: { count: 1 }, durableObjects: { processes: 0 }, quarantineProcesses: 0,
      sandbox: { mode: 'off', syscalls: { mode: 'off' } }, hostCheck: { intervalMs: 0 },
    }));
    const reservation = createServer();
    reservation.listen(0, '127.0.0.1');
    await once(reservation, 'listening');
    const address = '127.0.0.1:' + reservation.address().port;
    await new Promise(resolve => reservation.close(resolve));
    await new Promise(resolve => peer.close(resolve));
    // A format-1 directory carries only its old cluster id. Startup
    // must explain the mismatch without replacing that binding.
    const args = root => [join(root, 'workers/manifest.json'), '/usr/bin/false',
      address, 'unused', 'unused', config];
    const foreign = join(stack, 'old');
    await mkdir(foreign);
    const previous = randomBytes(16).toString('hex');
    await writeFile(join(foreign, 'cluster-id'), previous);
    await assert.rejects(run(process.argv[3], args(foreign), { env, timeout: 5000 }), error => {
      assert.match(error.stderr, /node data directory belongs to another cluster/);
      assert.doesNotMatch(error.stdout, /\[server\] ready/);
      return error.code !== 0 && !error.killed;
    });
    assert.equal(await readFile(join(foreign, 'cluster-id'), 'utf8'), previous);
    requests.length = 0;
    const node = spawn(process.argv[3], args(stack), { env, stdio: ['ignore', 'pipe', 'pipe'] });
    const stopped = once(node, 'close');
    const kill = setTimeout(() => node.kill('SIGKILL'), 15000);
    let output = '';
    try {
      await new Promise((resolve, reject) => {
        node.stdout.on('data', chunk => {
          output += chunk;
          if (output.includes('[server] ready')) resolve();
        });
        node.stderr.on('data', chunk => { output += chunk; });
        stopped.then(() => reject(new Error('node exited before ready ' + output.slice(-450))), reject);
      });
      const loaded = ['default'];
      const state = async () => {
        const result = await fetch('http://' + address + '/__coworkerd/state', {
          headers: { authorization: 'Bearer ' + admin }, signal: AbortSignal.timeout(3000),
        });
        assert.equal(result.status, 200);
        const { deployment, drain, tenants: { tenants: summaries } } = await result.json();
        assert.equal(drain.deployment.revisionAtStart, null);
        assert.equal(drain.deployment.revisionNow, null);
        assert.equal(drain.deployment.generationNow, deployment.generation);
        for (const id of tenants) {
          if (!loaded.includes(id)) {
            assert.equal(summaries[id], undefined, 'a cold tenant appeared in Worker status');
            continue;
          }
          const { workers, validWorkers, workerLimits } = summaries[id];
          assert.equal(workers, 1);
          assert.equal(validWorkers, 1);
          assert.equal(workerLimits.length, 1);
          const [row] = workerLimits;
          assert.equal(row.workerId, id + '/app');
          assert.equal(row.source, id === 'routes' ? 'worker' : 'tenant');
          assert.equal(row.applied.cpuMs, id === 'routes' ? 1000 : 700);
          assert.equal(row.named.cpuMs, row.applied.cpuMs);
        }
        assert.equal(deployment.coverage, 'loaded');
        assert.deepEqual(deployment.residentTenants.sort(), [...loaded].sort());
      };
      assert.equal(await readFile(join(stack, 'cluster-id'), 'utf8'), proposal.clusterId);
      await state();
      assert.ok(!requests.some(k => / tenants\/(?!default\/)/.test(k)), 'eager ordinary tenant load');
      const unbound = await fetch('http://' + peerListenAddress + '/__coworkerd/databases/a/books/query', {
        method: 'POST', body: JSON.stringify({ sql: 'SELECT 1' }),
        headers: { authorization: 'Bearer ' + admin }, signal: AbortSignal.timeout(3000),
      });
      assert.equal(unbound.status, 400, 'the peer must reject a name-only SQL request');
      assert.equal((await unbound.json()).code, 'INVALID_REQUEST');
      for (const tenant of tenants) {
        requests.length = 0;
        const result = await fetch('http://' + address + '/' + tenant + '/app/file.txt',
          { signal: AbortSignal.timeout(3000) });
        assert.equal(result.status, 200);
        assert.equal(await result.text(), 'file of ' + tenant);
        assert.ok(requests.some(r => r.startsWith('GET tenants/' + tenant + '/manifest/')));
        assert.ok(requests.every(r => !r.includes(' tenants/') || r.includes(' tenants/' + tenant + '/')));
        loaded.push(tenant);
        await state();
      }
    } finally {
      node.kill('SIGTERM');
      try { assert.deepEqual(await stopped, [0, null]); }
      finally { clearTimeout(kill); }
    }
    const exit = output.split('\n').find(line => line.startsWith('[server-drain] ') && line.includes('"event":"exit"'));
    assert.ok(exit, 'missing final drain record');
    const { deployment } = JSON.parse(exit.slice('[server-drain] '.length)).record;
    assert.equal(deployment.revisionAtStart, null);
    assert.equal(deployment.revisionNow, null);
    assert.ok(deployment.generationAtStart > 0 && deployment.generationNow >= deployment.generationAtStart);
  } finally {
    await rm(stack, { recursive: true, force: true });
  }
}
