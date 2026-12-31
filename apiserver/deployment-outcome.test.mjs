import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

const binary = process.argv[2];

test('the HTTP deployment API distinguishes a confirmed write, an uncertain write, and a known refusal',
    { timeout: 50000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-deployment-api-'));
  const objects = new Map();
  let fault;
  const modified = new Map();
  let splitAfter;
  const namespace = 'b'.repeat(64);
  const prefix = 'do/' + namespace + '/';
  let multipart = false;
  const purged = [];
  let logs = '';
  let child;
  let exited;
  const step = async (name, action, timeoutMs = 5000) => {
    const controller = new AbortController();
    let timeout;
    try {
      return await Promise.race([
        Promise.resolve().then(() => action(controller.signal)),
        new Promise((_, reject) => {
          timeout = setTimeout(() => {
            reject(new Error(`exceeded ${timeoutMs} ms`));
            controller.abort();
          }, timeoutMs);
        }),
      ]);
    } catch (error) {
      throw new Error(`deployment fixture step: ${name}; fault: ${fault?.kind ?? 'none'}; ${error.message}\n` +
        `control plane log:\n${logs || '(no output)'}`, { cause: error });
    } finally {
      clearTimeout(timeout);
    }
  };
  const run = (file, args, options, signal) => new Promise((resolve, reject) => {
    const command = spawn(file, args, { ...options, stdio: ['ignore', 'pipe', 'pipe'] });
    command.stdout.on('data', data => { logs += data; });
    command.stderr.on('data', data => { logs += data; });
    // execFile's AbortSignal sends SIGTERM even with killSignal: SIGKILL on
    // Node 22. Keep the process handle so a stuck fixture cannot outlive us.
    const abort = () => command.kill('SIGKILL');
    signal.addEventListener('abort', abort, { once: true });
    command.once('error', reject);
    command.once('close', (code, killedBy) => {
      signal.removeEventListener('abort', abort);
      if (code === 0) resolve();
      else reject(new Error(`${file} exited with ${killedBy ?? code}`));
    });
    if (signal.aborted) abort();
  });
  const aggregate = [];
  const checkReceipt = (response, tenant, expected) => {
    const { writer, sequence } = response.body.change;
    assert.equal(writer, '0000000000000000');
    assert.match(sequence, /^[1-9][0-9]*$/);
    const entry = objects.get(`cluster/changes/${writer}/${sequence.padStart(10, '0')}`);
    assert.ok(entry, 'no change at the returned position');
    assert.deepEqual(JSON.parse(entry).revisions, { [tenant]: String(expected) });
    assert.equal(response.body.revision, String(expected));
    assert.ok(!objects.has(`tenants/${tenant}/current`));
    return writer + '/' + sequence;
  };
  let trials = 0, rejectTrial = false, duringTrial;
  const reply = (response, status, bytes = '') => response.writeHead(status, {
    'content-length': Buffer.byteLength(bytes),
  }).end(bytes);
  const store = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const key = url.pathname.replace(/^\/coworkerd\/?/, '');
    const parts = [];
    for await (const part of request) parts.push(part);
    const body = Buffer.concat(parts);
    if (url.pathname === '/__coworkerd/trial-load') {
      ++trials;
      const [header, proposal] = body.toString().split('\n').map(JSON.parse);
      const { workerId } = header;
      const { versionId, definitionHash } = proposal.workers.app.active;
      const revision = String(header.revision);
      assert.equal(workerId, proposal.tenantId + '/app');
      assert.equal(proposal.revision, String(header.revision + 1));
      const concurrent = duringTrial;
      duringTrial = undefined;
      if (concurrent) await concurrent();
      return reply(response, 200, JSON.stringify({ ok: !rejectTrial, nodeId: 'fixture', workerId, versionId,
        ...(rejectTrial ? { category: 'STARTUP', message: 'cannot start module', processId: 'private-fixture' } : {}),
        definitionHash, requestedRevision: revision, viewRevision: revision }));
    }
    // Keep the object time and the store clock on the same second.
    // Node caches the automatic Date header across requests.
    const now = new Date(Math.floor(Date.now() / 1000) * 1000);
    response.setHeader('date', now.toUTCString());
    const target = url.searchParams.get('prefix') ?? key;
    if (/^(cluster\/(tenants|credentials)|definitions\/|bundles\/)/.test(target)) aggregate.push(target);
    if (url.searchParams.has('uploads')) {
      const upload = multipart && target === prefix
        ? `<Upload><Key>${prefix}pending</Key><UploadId>pending</UploadId><Initiated>${now.toISOString()}</Initiated></Upload>`
        : '';
      return reply(response, 200, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>${upload}</ListMultipartUploadsResult>`);
    }
    if (url.searchParams.has('list-type')) {
      const prefix = url.searchParams.get('prefix');
      const after = url.searchParams.get('start-after') ?? '';
      const cursor = url.searchParams.get('continuation-token');
      const page = [...objects].filter(([key]) => key.startsWith(prefix) && key > (cursor ?? after)).sort();
      const split = page.findIndex(([key]) => key === splitAfter);
      const more = split >= 0 && split + 1 < page.length;
      if (more) page.length = split + 1;
      const entries = page.map(([key, bytes]) =>
        `<Contents><Key>${key}</Key><Size>${bytes.length}</Size><LastModified>${(modified.get(key) ?? now).toISOString()}</LastModified></Contents>`).join('');
      const next = more ? `<NextContinuationToken>${splitAfter}</NextContinuationToken>` : '';
      return reply(response, 200, `<ListBucketResult><IsTruncated>${more}</IsTruncated>${entries}${next}</ListBucketResult>`);
    }
    const revision = fault && key === `tenants/${fault.tenant}/manifest/${String(fault.revision ?? 2).padStart(10, '0')}`;
    const notice = fault && key.startsWith('cluster/changes/');
    const definition = fault && key.startsWith(`tenants/${fault.tenant}/definitions/`);
    const applied = fault && objects.has(`tenants/${fault.tenant}/manifest/${String(fault.revision ?? 2).padStart(10, '0')}`);
    if (request.method === 'PUT') {
      if (revision && ['before', 'transient'].includes(fault.kind)) {
        ++fault.hits; return reply(response, fault.kind === 'before' ? 403 : 503);
      }
      if (notice && applied && fault.kind === 'notice-rejected') {
        ++fault.hits;
        return reply(response, 403);
      }
      if (notice && applied && fault.kind === 'notice-contention' && !fault.hits) {
        assert.ok(!objects.has(key), 'contender requires a free slot');
        fault.claimed = key;
        const other = JSON.parse(body);
        other.revisions[fault.tenant] = '1';
        objects.set(key, Buffer.from(JSON.stringify(other)));
        ++fault.hits;
        return reply(response, 412);
      }
      if (request.headers['if-none-match'] === '*' && objects.has(key)) return reply(response, 412);
      objects.set(key, body);
      if ((definition && fault.kind === 'definition') || (revision && ['confirmed', 'unreadable'].includes(fault.kind)) ||
          (notice && applied && fault.kind === 'notice')) {
        ++fault.hits;
        request.socket.destroy();
        return;
      }
      return reply(response, 200);
    }
    if ((definition && objects.has(key) && fault.kind === 'definition') || (revision && applied && fault.kind === 'unreadable') ||
        (notice && applied && fault.kind === 'notice')) return reply(response, 503);
    if (request.method === 'DELETE') {
      if (url.searchParams.has('uploadId')) {
        assert.equal(key, prefix + 'pending');
        assert.equal(url.searchParams.get('uploadId'), 'pending');
        assert.ok(objects.has('namespaces/' + namespace + '.deleted'));
        multipart = false;
        purged.push('abort');
        return reply(response, 204);
      }
      if (key === prefix + 'data') purged.push('data');
      if (key.startsWith('credentials/routes/') && !purged.includes('credentials')) purged.push('credentials');
      if (fault?.kind === 'purge' && key.startsWith(`tenants/${fault.tenant}/`)) {
        ++fault.hits;
        return reply(response, 403);
      }
      objects.delete(key);
      return reply(response, 204);
    }
    if (!objects.has(key)) return reply(response, 404, '<Error><Code>NoSuchKey</Code></Error>');
    const value = objects.get(key);
    const tag = '"' + createHash('sha256').update(value).digest('hex') + '"';
    response.setHeader('etag', tag);
    response.setHeader('last-modified', now.toUTCString());
    if (request.headers.range) {
      if (request.headers['if-match'] !== tag) return reply(response, 412);
      const [, start, end] = /^bytes=(\d+)-(\d+)$/.exec(request.headers.range);
      response.setHeader('content-range', `bytes ${start}-${end}/${value.length}`);
      return reply(response, 206, value.subarray(Number(start), Number(end) + 1));
    }
    return reply(response, 200, value);
  });
  // Stop the client before its store, and bound cleanup independently of the
  // test signal so a failed wait can report before CTest's outer deadline.
  t.after(async () => {
    try {
      if (child && child.exitCode === null && child.signalCode === null) {
        child.kill('SIGTERM');
        const kill = setTimeout(() => child.kill('SIGKILL'), 1000);
        try { await step('stop control plane', () => exited, 3000); }
        finally { clearTimeout(kill); }
      }
    } finally {
      try {
        await step('close object store', () => new Promise(done => {
          store.close(done);
          store.closeAllConnections();
        }), 2000);
      } finally { await rm(directory, { recursive: true, force: true }); }
    }
  });
  await step('listen object store', signal => {
    store.listen(0, '127.0.0.1');
    return once(store, 'listening', { signal });
  });
  const endpoint = `http://127.0.0.1:${store.address().port}`;
  const admin = randomBytes(24).toString('hex');
  const env = { AWS_ACCESS_KEY_ID: randomBytes(12).toString('hex'), AWS_SECRET_ACCESS_KEY: randomBytes(24).toString('hex') };
  await step('tool init', signal => run(binary,
    ['tool', 'init', '--storage-endpoint', endpoint, '--storage-bucket', 'coworkerd'],
    { env }, signal), 8000);
  const keyFile = join(directory, 'key.json');
  await writeFile(keyFile, JSON.stringify({ key: randomBytes(32).toString('hex') }), { mode: 0o600 });
  const config = join(directory, 'server.json');
  await writeFile(config, JSON.stringify({
    storage: { endpoint, bucket: 'coworkerd', max503Retries: 0 },
    secrets: { keyFile },
    control: { listenAddress: '127.0.0.1:0', adminCredential: admin, pollIntervalMs: 3600000 },
  }));
  child = spawn(binary, ['--config', config], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  // `close` follows exit and draining both output pipes, so the stopped event
  // is available when the successful shutdown is checked below.
  exited = once(child, 'close');
  // A failed spawn is also reported by the readiness wait.
  void exited.catch(() => {});
  child.stderr.on('data', data => { logs += data; });
  const port = await step('control plane ready', signal => new Promise((resolve, reject) => {
    const cleanup = () => {
      child.stdout.off('data', ready);
      child.off('exit', stopped);
      child.off('error', failed);
      signal.removeEventListener('abort', aborted);
    };
    const ready = data => {
      logs += data;
      const match = logs.match(/\[control\] ready http=127\.0\.0\.1:(\d+)/);
      if (match) { cleanup(); child.stdout.on('data', data => { logs += data; }); resolve(Number(match[1])); }
    };
    const stopped = () => { cleanup(); reject(new Error('control plane exited before ready')); };
    const failed = error => { cleanup(); reject(error); };
    const aborted = () => { cleanup(); reject(new Error('ready wait aborted')); };
    child.stdout.on('data', ready);
    child.once('exit', stopped);
    child.once('error', failed);
    signal.addEventListener('abort', aborted, { once: true });
  }), 8000);
  const request = (path, method = 'GET', body, token = admin) => step(`${method} /v1/${path}`, async signal => {
    const response = await fetch(`http://127.0.0.1:${port}/v1/${path}`, {
      method, body, headers: { authorization: 'Bearer ' + token },
      signal: AbortSignal.any([t.signal, signal]),
    });
    return { status: response.status, body: await response.json() };
  });
  const archiveFor = async (version, message = 'ready', limits) => {
    const source = `export default { fetch() { return new Response(${JSON.stringify(message)}); } };`;
    const manifest = { compatibilityDate: '2026-10-01', workers: [{ workerId: 'app', activeVersion: version, limits,
      versions: [{ versionId: version, mainModule: 'index.js', contentHash: createHash('sha256').update(source).digest('hex') }] }] };
    const root = join(directory, version);
    await mkdir(join(root, 'app', version), { recursive: true });
    await writeFile(join(root, 'app', version, 'index.js'), source);
    await writeFile(join(root, 'manifest.json'), JSON.stringify(manifest));
    // BSD tar otherwise includes AppleDouble files for macOS extended attributes.
    await step(`archive ${version}`, signal => run('tar',
      ['--format=ustar', '-cf', join(root, 'package.tar'), '-C', root, 'manifest.json', 'app'],
      { env: { ...process.env, COPYFILE_DISABLE: '1' } }, signal));
    return readFile(join(root, 'package.tar'));
  };
  const archive = await archiveFor('v1');
  for (const kind of ['definition', 'before', 'transient', 'confirmed', 'unreadable', 'notice', 'notice-rejected', 'notice-contention']) {
    const tenant = `outcome-${kind}`;
    const created = await request('tenants', 'POST', JSON.stringify({ id: tenant }));
    assert.equal(created.status, 200, JSON.stringify(created));
    fault = { kind, tenant, hits: 0 };
    const path = `tenants/${tenant}/workers/app/versions/v1?activate=false`;
    const first = await request(path, 'PUT', archive);
    assert(fault.hits > 0, `${kind}: the deployment must reach the fault`);
    const confirmed = kind === 'confirmed' || kind === 'notice-contention';
    assert.equal(first.status, confirmed ? 200 : 503, JSON.stringify(first));
    if (!confirmed) assert.equal(first.body.code,
      ['before', 'definition'].includes(kind) ? 'STORAGE_UNAVAILABLE' : 'DEPLOYMENT_OUTCOME_UNKNOWN', JSON.stringify(first));
    assert.equal(objects.has(`tenants/${tenant}/manifest/${'2'.padStart(10, '0')}`), !['before', 'definition', 'transient'].includes(kind));
    const unknown = first.body.code === 'DEPLOYMENT_OUTCOME_UNKNOWN';
    assert.equal(first.body.tenantId, unknown ? tenant : undefined, kind);
    assert.equal(first.body.attemptedRevision, unknown ? '2' : undefined, kind);
    if (confirmed) checkReceipt(first, tenant, 2);
    else assert.equal(first.body.change, undefined, 'a failed write supplied a wait position');
    if (kind === 'notice-contention') {
      assert.equal(fault.hits, 1);
      assert.equal(JSON.parse(objects.get(fault.claimed)).revisions[tenant], '1');
      assert.equal(Number(first.body.change.sequence), Number(fault.claimed.split('/').at(-1)) + 1);
    }
    if (kind === 'notice-rejected') {
      assert.equal(fault.hits, 1);
      assert.ok(![...objects.entries()].some(([name, bytes]) =>
        name.startsWith('cluster/changes/') && JSON.parse(bytes).revisions[tenant] === '2'));
    }
    const module = [...objects.keys()].find(key => key.startsWith(`tenants/${tenant}/modules/`));
    const savedBytes = module && objects.get(module);
    // The same package again brings back a file that the bucket has lost.
    if (kind === 'notice') {
      assert.ok(savedBytes);
      objects.delete(module);
    }
    fault = undefined;
    const retry = await request(path, 'PUT', archive);
    assert.equal(retry.status, 200, JSON.stringify(retry));
    const position = checkReceipt(retry, tenant, 2);
    if (kind === 'notice') assert.deepEqual(objects.get(module), savedBytes);
    const repeated = await request(path, 'PUT', archive);
    assert.equal(repeated.status, 200, JSON.stringify(repeated));
    assert.notEqual(checkReceipt(repeated, tenant, 2), position);
    assert(!objects.has(`tenants/${tenant}/manifest/${'3'.padStart(10, '0')}`), 'same version retry must not create another manifest');
    const saved = JSON.parse(objects.get(`tenants/${tenant}/manifest/${'2'.padStart(10, '0')}`));
    assert.deepEqual(Object.keys(saved.workers.app.versions), ['v1']);
  }
  // The real activation endpoint runs its trial, then loses the change notice after
  // committing a rollback from v2 to v1. The node verdict alone is stubbed.
  objects.set(`members/fixture/${'1'.padStart(10, '0')}`, Buffer.from(JSON.stringify({
    nodeId: 'fixture', epoch: 1, instance: 'fixture-instance', state: 'active',
    durableProcesses: 0, peerCapabilities: '0', interNodeGeneration: 0,
    address: `127.0.0.1:${store.address().port}`, startedAtUnixMs: Date.now(), writtenAtUnixMs: Date.now(),
  })));
  const tenant = 'outcome-rollback';
  assert.equal((await request('tenants', 'POST', JSON.stringify({ id: tenant }))).status, 200);
  const workerPath = `tenants/${tenant}/workers/app`;
  assert.equal((await request(`${workerPath}/versions/v1?activate=false`, 'PUT', archive)).status, 200);
  assert.equal((await request(`${workerPath}/versions/v2?activate=false`, 'PUT', await archiveFor('v2'))).status, 200);
  for (const body of ['[]', '{"routes":[]}', '{"limits":false}', '{"limits":{},"limits":{}}']) {
    const bad = await request(`${workerPath}/versions/v2:activate`, 'POST', body);
    assert.equal(bad.status, 400, JSON.stringify(bad));
    assert.equal(bad.body.code, 'INVALID_REQUEST');
  }
  const absent = await request(`${workerPath}/versions/v3:activate`, 'POST');
  assert.equal(absent.status, 404, JSON.stringify(absent));
  assert.equal(absent.body.code, 'VERSION_NOT_FOUND');
  const over = await request(`${workerPath}/versions/v2:activate`, 'POST', '{"limits":{"cpuMs":4294967295}}');
  assert.equal(over.status, 422, JSON.stringify(over));
  assert.equal(over.body.code, 'QUOTA_EXCEEDED');
  assert.equal(trials, 0);
  const activated = await request(`${workerPath}/versions/v2:activate`, 'POST');
  assert.equal(activated.status, 200, JSON.stringify(activated));
  assert.equal(activated.body.unchanged, false);
  checkReceipt(activated, tenant, 4);
  fault = { kind: 'notice', tenant, revision: 5, hits: 0 };
  const rollback = await request(`${workerPath}/versions/v1:activate`, 'POST');
  assert.equal(rollback.status, 503, JSON.stringify(rollback));
  assert.equal(rollback.body.code, 'DEPLOYMENT_OUTCOME_UNKNOWN', JSON.stringify(rollback));
  assert.ok(fault.hits > 0);
  assert.equal(rollback.body.tenantId, tenant);
  assert.equal(rollback.body.attemptedRevision, '5');
  assert.equal(trials, 2, 'both activations reached the trial before the manifest write');
  assert.ok(objects.has(`tenants/${tenant}/manifest/${'5'.padStart(10, '0')}`));
  fault = undefined;
  const retry = await request(`${workerPath}/versions/v1:activate`, 'POST');
  assert.equal(retry.status, 200, JSON.stringify(retry));
  assert.ok(!objects.has(`tenants/${tenant}/manifest/${'6'.padStart(10, '0')}`));
  assert.equal(retry.body.unchanged, true);
  checkReceipt(retry, tenant, 5);

  // Changing limits on the active version must bypass the unchanged shortcut.
  // Retrying the identical limits after a committed but unpublished write must
  // finish the notice without running another trial or adding another revision.
  const limits = { cpuMs: 100, memoryMiB: 128 };
  fault = { kind: 'notice', tenant, revision: 6, hits: 0 };
  const changedLimits = await request(`${workerPath}/versions/v1:activate`, 'POST', JSON.stringify({ limits }));
  assert.equal(changedLimits.status, 503, JSON.stringify(changedLimits));
  assert.equal(changedLimits.body.code, 'DEPLOYMENT_OUTCOME_UNKNOWN', JSON.stringify(changedLimits));
  assert.ok(fault.hits > 0);
  assert.equal(changedLimits.body.tenantId, tenant);
  assert.equal(changedLimits.body.attemptedRevision, '6');
  assert.equal(trials, 3, 'changing limits on the active version must run a trial');
  const changedManifest = JSON.parse(objects.get(`tenants/${tenant}/manifest/${'6'.padStart(10, '0')}`));
  assert.deepEqual(changedManifest.workers.app.active.limits, { ...limits, subrequests: 0, d1Queries: 0 });
  fault = undefined;
  const limitsRetry = await request(`${workerPath}/versions/v1:activate`, 'POST', JSON.stringify({ limits }));
  assert.equal(limitsRetry.status, 200, JSON.stringify(limitsRetry));
  assert.equal(trials, 3, 'retrying identical active limits completes publication without another trial');
  assert.ok(!objects.has(`tenants/${tenant}/manifest/${'7'.padStart(10, '0')}`));
  assert.equal(limitsRetry.body.unchanged, true);
  const repaired = checkReceipt(limitsRetry, tenant, 6);
  const repeated = await request(`${workerPath}/versions/v1:activate`, 'POST', '{}');
  assert.equal(repeated.status, 200);
  assert.equal(repeated.body.unchanged, true);
  assert.notEqual(checkReceipt(repeated, tenant, 6), repaired);
  assert.equal(trials, 3);
  const reset = await request(`${workerPath}/versions/v1:activate`, 'POST', '{"limits":{}}');
  assert.equal(reset.status, 200, JSON.stringify(reset));
  assert.equal(reset.body.unchanged, false);
  checkReceipt(reset, tenant, 7);
  assert.equal(trials, 4);
  const resetManifest = JSON.parse(objects.get(`tenants/${tenant}/manifest/${'7'.padStart(10, '0')}`));
  assert.deepEqual(resetManifest.workers.app.active.limits, { cpuMs: 0, memoryMiB: 0, subrequests: 0, d1Queries: 0 });
  const v2Key = `tenants/${tenant}/definitions/${resetManifest.workers.app.versions.v2.definitionHash}`;
  const saved = objects.get(v2Key);
  assert.ok(saved);
  for (const replacement of [undefined, Buffer.concat([saved, Buffer.from(' ')])]) {
    if (replacement) objects.set(v2Key, replacement);
    else objects.delete(v2Key);
    const broken = await request(`${workerPath}/versions/v2:activate`, 'POST');
    assert.equal(broken.status, 503, JSON.stringify(broken));
    assert.equal(broken.body.code, 'STORAGE_UNAVAILABLE');
  }
  objects.set(v2Key, saved);
  assert.equal(trials, 4);
  assert.ok(!objects.has(`tenants/${tenant}/manifest/${'8'.padStart(10, '0')}`));

  // An explicit refusal carries only the tenant-facing diagnostic.
  rejectTrial = true;
  const refused = await request(`${workerPath}/versions/v2:activate`, 'POST');
  rejectTrial = false;
  assert.equal(refused.status, 422, JSON.stringify(refused));
  assert.equal(refused.body.code, 'LOAD_FAILED');
  assert.equal(refused.body.category, 'STARTUP');
  assert.equal(refused.body.message, 'cannot start module');
  assert.doesNotMatch(JSON.stringify(refused.body), /private-fixture|fixture-instance/);
  assert.ok(!objects.has(`tenants/${tenant}/manifest/${'8'.padStart(10, '0')}`));

  // Change the inherited budget on another real request while the node
  // still has the trial for revision 7. Its reply cannot publish at 9.
  duringTrial = async () => {
    const patch = await request('tenants/' + tenant, 'PATCH', '{"defaultLimits":{"cpuMs":17}}');
    assert.equal(patch.status, 200, JSON.stringify(patch));
    checkReceipt(patch, tenant, 8);
  };
  const conflict = await request(`${workerPath}/versions/v2:activate`, 'POST');
  assert.equal(conflict.status, 409, JSON.stringify(conflict));
  assert.equal(conflict.body.code, 'CONFLICT');
  assert.equal(trials, 6);
  assert.ok(!objects.has(`tenants/${tenant}/manifest/${'9'.padStart(10, '0')}`));
  const winner = JSON.parse(objects.get(`tenants/${tenant}/manifest/${'8'.padStart(10, '0')}`));
  assert.equal(winner.workers.app.active.versionId, 'v1');
  assert.equal(winner.defaultLimits.cpuMs, 17);
  const retried = await request(`${workerPath}/versions/v2:activate`, 'POST');
  assert.equal(retried.status, 200, JSON.stringify(retried));
  checkReceipt(retried, tenant, 9);
  assert.equal(trials, 7);

  // The same id must survive creation, credential lookup, the uploaded
  // manifest, trial identity and publication. Use the same Worker label.
  for (const id of ['routes', 'generation']) {
    const created = await request('tenants', 'POST', JSON.stringify({ id }));
    assert.equal(created.status, 200, JSON.stringify(created));
    const issued = await request(`tenants/${id}/credentials`, 'POST', '{}');
    assert.equal(issued.status, 200);
    assert.ok(issued.body.credential);
    const uploaded = await request(`tenants/${id}/workers/app/versions/v1?activate=true`, 'PUT', archive, issued.body.credential);
    assert.equal(uploaded.status, 200, JSON.stringify(uploaded));
    assert.equal(uploaded.body.workerId, id + '/app');
    assert.equal(uploaded.body.activated, true);
    checkReceipt(uploaded, id, 2);
  }
  assert.equal(trials, 9);
  for (const invalid of [
    await request('tenants', 'POST', '{"id":"a-"}'),
    await request('tenants/a-/workers/app/versions/v1?activate=true', 'PUT', archive),
  ]) {
    assert.equal(invalid.status, 400, JSON.stringify(invalid));
    assert.equal(invalid.body.code, 'INVALID_REQUEST');
  }
  assert.equal(trials, 9);
  assert.ok(!objects.has('tenant-ids/a-'));
  // The CLI can choose another label only for a genuinely different
  // definition. This applies both to stage-only and activating uploads.
  const different = await archiveFor('v2', 'different');
  for (const activate of [false, true]) {
    const clash = await request(`${workerPath}/versions/v2?activate=${activate}`, 'PUT', different);
    assert.equal(clash.status, 409, JSON.stringify(clash));
    assert.equal(clash.body.code, 'VERSION_EXISTS');
  }
  assert.equal(trials, 9);
  assert.ok(!objects.has(`tenants/${tenant}/manifest/${'10'.padStart(10, '0')}`));

  // A winning default can invalidate an inherited budget during PUT just
  // as during :activate. Neither a retry nor a new label may hide the race.
  const upload = `${workerPath}/versions/v3?activate=true`;
  const next = await archiveFor('v3');
  const changeDefaults = (limits, revision) => async () => {
    const patched = await request('tenants/' + tenant, 'PATCH', JSON.stringify({ defaultLimits: limits }));
    assert.equal(patched.status, 200, JSON.stringify(patched));
    checkReceipt(patched, tenant, revision);
  };
  duringTrial = changeDefaults({ cpuMs: 17, memoryMiB: 128 }, 10);
  const stale = await request(upload, 'PUT', next);
  assert.equal(stale.status, 409, JSON.stringify(stale));
  assert.equal(stale.body.code, 'CONFLICT');
  assert.equal(trials, 10);
  assert.ok(!objects.has(`tenants/${tenant}/manifest/${'11'.padStart(10, '0')}`));
  const base = JSON.parse(objects.get(`tenants/${tenant}/manifest/${'10'.padStart(10, '0')}`));
  assert.equal(base.workers.app.active.versionId, 'v2');
  assert.ok(!base.workers.app.versions.v3);
  const fresh = await request(upload, 'PUT', next);
  assert.equal(fresh.status, 200, JSON.stringify(fresh));
  checkReceipt(fresh, tenant, 11);
  assert.equal(trials, 11);

  // A default hidden by an explicit Worker limit leaves the tried budget
  // intact. The new revision still needs its own trial.
  duringTrial = changeDefaults({ cpuMs: 21, memoryMiB: 128 }, 12);
  const explicit = await request(`${workerPath}/versions/v4?activate=true`, 'PUT',
    await archiveFor('v4', 'explicit', { cpuMs: 30 }));
  assert.equal(explicit.status, 200, JSON.stringify(explicit));
  checkReceipt(explicit, tenant, 13);
  assert.equal(trials, 13);

  // Both namespace endpoints return a change for the release revision.
  // The marking revision and the namespace notice are earlier positions.
  {
    const owner = 'generation';
    const root = 'tenants/' + owner;
    const issued = await request(root + '/credentials', 'POST', '{}');
    assert.equal(issued.status, 200);
    const objectKey = n => root + '/manifest/' + String(n).padStart(10, '0');
    const base = JSON.parse(objects.get(objectKey(2)));
    const register = (kind, id) => {
      objects.set('namespaces/' + id, Buffer.from(JSON.stringify({ format: 2, namespaceId: id,
        tenantId: owner, kind, shards: 1024, createdAtUnixMs: 1 })));
      objects.set('do/' + id + '/data', Buffer.from(kind));
      return { id, createdRevision: '2', status: 'active', shards: 1024 };
    };
    const cls = register('class', 'c'.repeat(64));
    const db = register('database', 'd'.repeat(64));
    base.workers.app.namespaces.Counter = cls;
    base.databases.records = { ...db, restore: null, restoreReceipt: null, restoredAtUnixMs: null };
    objects.set(objectKey(2), Buffer.from(JSON.stringify(base)));
    await t.test('namespace inspection reports the acquisition time of the displayed term', async () => {
      const route = root + '/workers/app/namespaces/Counter';
      const inspect = async expected => {
        const answer = await request(route, 'GET', undefined, issued.body.credential);
        assert.equal(answer.status, 200, JSON.stringify(answer));
        assert.deepEqual(answer.body.owners, [expected]);
      };
      const shard = 7;
      const shardKey = `do/${cls.id}/shards/${shard}/`;
      const put = (key, value) => objects.set(shardKey + key, Buffer.from(JSON.stringify(value)));
      const term = (term, nodeId, nodeEpoch) => ({
        format: 2, namespaceId: cls.id, shard, term, nodeId, nodeEpoch,
        instance: 'fixture', nonce: 'a'.repeat(32), partners: [], confirmations: 0,
      });
      const initial = { shard, nodeId: 'first', epoch: '1', released: false, epochUpdatedAtUnixMs: 1730000000000 };
      const successor = { shard, nodeId: 'second', epoch: '2', released: false, epochUpdatedAtUnixMs: 1730000010000 };
      put('terms/00000001', term(1, 'first', '3'));
      modified.set(shardKey + 'terms/00000001', new Date(initial.epochUpdatedAtUnixMs));
      put('owner', { ...successor, nodeEpoch: '4' }); // Ignore an obsolete hint.
      put('terms/ffffffff.extra', {});
      splitAfter = shardKey + 'terms/00000001';
      await inspect(initial);
      put('terms/00000001.end', { format: 2, namespaceId: cls.id, shard,
        term: 1, kind: 'released', nodeId: 'first', nodeEpoch: '3' });
      await inspect({ ...initial, released: true });
      put('terms/00000002', term(2, 'second', '4'));
      modified.set(shardKey + 'terms/00000002', new Date(successor.epochUpdatedAtUnixMs));
      await inspect(successor);
      objects.delete(shardKey + 'terms/00000001.end');
      const damaged = await request(route, 'GET', undefined, issued.body.credential);
      assert.deepEqual(damaged.body.owners, []);
      assert.match(damaged.body.problem, /incomplete shard ownership chain/);
      splitAfter = undefined;
    });
    for (const [route, entry, field, name, revision] of [
      ['/workers/app/namespaces/Counter', cls, 'namespace', 'Counter', 4],
      ['/databases/records', db, 'database', 'records', 6],
    ]) {
      assert.equal((await request('tenants/default' + route, 'DELETE')).status, 403);
      assert.equal((await request('tenants/routes' + route, 'DELETE', undefined, issued.body.credential)).status, 403);
      const answer = await request(root + route, 'DELETE', undefined, issued.body.credential);
      assert.equal(answer.status, 200, JSON.stringify(answer));
      checkReceipt(answer, owner, revision);
      assert.equal(answer.body.tenant, owner);
      assert.equal(answer.body.worker, entry === cls ? 'app' : undefined);
      assert.deepEqual(answer.body[field], { name, namespaceId: entry.id, status: 'deleting',
        createdRevision: entry.createdRevision, shards: entry.shards });
      const mapping = n => {
        const head = JSON.parse(objects.get(objectKey(n)));
        return entry === cls ? head.workers.app.namespaces.Counter : head.databases.records;
      };
      assert.equal(mapping(revision - 1).status, 'deleting');
      assert.equal(mapping(revision), undefined);
      assert.ok(objects.has('namespaces/' + entry.id + '.deleted'));
      assert.ok(!objects.has('do/' + entry.id + '/data'));
      if (entry === cls) assert.ok(objects.has('do/' + db.id + '/data'));
      assert.equal((await request(root + route, 'DELETE')).status, 404);
    }
  }

  // Interrupt the directory sweep after the permanent mark. The same
  // endpoint must resume it even when the manifest can no longer be read.
  const path = 'tenants/routes';
  const key = await request(path + '/credentials', 'POST', '{}');
  assert.equal(key.status, 200);
  assert.ok(key.body.credential);
  assert.equal((await request(path, 'DELETE', undefined, key.body.credential)).status, 403);
  assert.equal((await request('tenants/default', 'DELETE')).status, 403);
  assert.equal((await request('tenants/absent', 'DELETE')).status, 404);
  assert.ok(!objects.has('tenant-ids/routes.deleted'));
  assert.ok(!objects.has('tenant-ids/default.deleted'));
  assert.ok(!objects.has('tenant-ids/absent.deleted'));
  const neighbor = objects.get('tenants/generation/manifest/0000000002');
  const remaining = prefix => [...objects.keys()].filter(k => k.startsWith(prefix));
  assert.ok(remaining('credentials/routes/').length);
  // Seed a mapped database with both a stored object and an unfinished
  // upload. The control process owns no shards but must publish the mark.
  const current = path + '/manifest/' + '2'.padStart(10, '0');
  const manifest = JSON.parse(objects.get(current));
  manifest.databases.db = { id: namespace, createdRevision: '2', status: 'active', shards: 1024,
    restore: null, restoreReceipt: null, restoredAtUnixMs: null };
  objects.set(current, Buffer.from(JSON.stringify(manifest)));
  objects.set('namespaces/' + namespace, Buffer.from(JSON.stringify({ format: 2, namespaceId: namespace,
    tenantId: 'routes', kind: 'database', shards: 1024, createdAtUnixMs: 1 })));
  objects.set(prefix + 'data', Buffer.from('data'));
  multipart = true;
  fault = { kind: 'purge', tenant: 'routes', hits: 0 };
  const interrupted = await request(path, 'DELETE');
  assert.equal(interrupted.status, 503, JSON.stringify(interrupted));
  assert.equal(fault.hits, 1, JSON.stringify(interrupted));
  assert.deepEqual(purged, ['abort', 'data', 'credentials']);
  assert.ok(!objects.has(prefix + 'data') && !multipart);
  fault = undefined;
  const mark = objects.get('tenant-ids/routes.deleted');
  assert.ok(mark);
  assert.deepEqual(remaining('credentials/routes/'), []);
  assert.equal((await request(path, 'GET', undefined, key.body.credential)).status, 401);
  assert.ok(remaining(path + '/').length);
  for (const late of [false, true]) {
    if (late) {
      objects.set(path + '/late', Buffer.from('late'));
      objects.set('credentials/routes/late', Buffer.from('late'));
    }
    const deleted = await request(path, 'DELETE');
    assert.equal(deleted.status, 200, JSON.stringify(deleted));
    assert.deepEqual(deleted.body, { tenant: 'routes', deleted: true });
    assert.ok(objects.has('tenant-ids/routes'));
    assert.deepEqual(objects.get('tenant-ids/routes.deleted'), mark);
    assert.deepEqual(remaining(path + '/'), []);
    assert.deepEqual(remaining('credentials/routes/'), []);
    assert.deepEqual(objects.get('tenants/generation/manifest/0000000002'), neighbor);
  }
  assert.equal((await request('tenants', 'POST', '{"id":"routes"}')).status, 409);
  // A creator can stop immediately after reserving the id.
  objects.set('tenant-ids/partial', Buffer.from(JSON.stringify({ format: 2, tenantId: 'partial', createdAtUnixMs: 1 })));
  const partial = await request('tenants/partial', 'DELETE');
  assert.equal(partial.status, 200, JSON.stringify(partial));
  assert.ok(objects.has('tenant-ids/partial.deleted'));
  assert.deepEqual(remaining('tenants/partial/'), []);
  assert.deepEqual(aggregate, []);
  // A passing request path must also shut down cleanly. SIGKILL is only the
  // after-hook's recovery for a failed test, never evidence of a healthy stop.
  await step('control plane graceful stop', async () => {
    child.kill('SIGTERM');
    const [code, signal] = await exited;
    assert.equal(signal, null, 'control plane must exit normally after SIGTERM');
    assert.equal(code, 0, 'control plane must exit successfully after SIGTERM');
    assert.match(logs, /^\[control\] \{"event":"stopped"\}/m);
  }, 3000);
});
