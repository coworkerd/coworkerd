import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { checkNativeProbe, classifyNativeProbe, readNativeProbeOutput, summarizeDirectProbe }
  from '../tests/cluster/storage/native-probe.mjs';
import { contractFailures, judgeFormatChecks, readFormatChecks } from '../tests/cluster/storage/format-probe.mjs';

const run = promisify(execFile);
const [binary, scenario, apiserver] = process.argv.slice(2);
const objects = new Map();
let onProbeWrite;
const probeBytes = 'coworkerd-storage-signature-probe\n';
const probeKey = 'tenants/default/modules/' + createHash('sha256').update(probeBytes).digest('hex');
const contentRequests = [];
const relayRecords = [];
const dropped = new Map();
const busyPuts = new Map();
let firstConflictRead = true;
let markWinner;
const winnerReady = new Promise(resolve => { markWinner = resolve; });
const replayWinner = ['retried-winner', 'init-retried'].includes(scenario);
const replayConflict = scenario === 'retried-conflict';
const committed503 = ['committed-503', 'committed-503-read-back'].includes(scenario);
let confirmationReads = 0;
const exhausted = ['http', 'init'].includes(scenario);
const credentials = { accessKey: 'decaf0', secretKey: 'decaf1' };
const readerCredentials = { accessKey: 'decaf2', secretKey: 'decaf3' };
let httpFailures = 0;
const privateText = 'test-only text from a store error body';
const s3Error = (code) => `<Error><Code>${code}</Code><Message>${privateText}</Message></Error>`;
const reply = (response, status, body = '') => response.writeHead(status, {
  'Content-Length': Buffer.byteLength(body),
}).end(body);

// literal-cleanup: the literal-name check's directory, kept by name as sent (no URL parser that resolves %2E segments),
// with its objects and unfinished uploads. The first DELETE of x answers 503; a later one is served.
const literalObjects = new Map();
const literalUploads = new Map();
let literalUploadCount = 0;
let literalDeletes = 0;
const xml = text => text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
const byteOrder = (a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b));
async function literalRequest(request, response) {
  const [path, search = ''] = request.url.split('?');
  const query = new URLSearchParams(search);
  const key = path.slice('/coworkerd/'.length).split('/').map(decodeURIComponent).join('/');
  const prefix = query.get('prefix') ?? '';
  if (!key.includes('/literal/') && !prefix.includes('/literal/')) return false;
  let body = '';
  for await (const part of request) body += part;
  if (!key && query.has('uploads')) {
    const uploads = [...literalUploads].filter(([, upload]) => upload.key.startsWith(prefix))
      .sort(([idA, a], [idB, b]) => byteOrder(a.key, b.key) || byteOrder(idA, idB))
      .map(([id, upload]) => `<Upload><Key>${xml(upload.key)}</Key><UploadId>${id}</UploadId>` +
        `<Initiated>${upload.initiated}</Initiated></Upload>`).join('');
    reply(response, 200, `<ListMultipartUploadsResult><Bucket>coworkerd</Bucket><Prefix>${xml(prefix)}</Prefix>` +
      `<IsTruncated>false</IsTruncated>${uploads}</ListMultipartUploadsResult>`);
  } else if (!key) {
    const contents = [...literalObjects.keys()].filter(name => name.startsWith(prefix)).sort(byteOrder)
      .map(name => `<Contents><Key>${xml(name)}</Key><LastModified>${new Date().toISOString()}</LastModified>` +
        `<Size>${Buffer.byteLength(literalObjects.get(name))}</Size></Contents>`).join('');
    reply(response, 200, `<ListBucketResult><IsTruncated>false</IsTruncated>${contents}</ListBucketResult>`);
  } else if (request.method === 'POST' && query.has('uploads')) {
    const id = `u${++literalUploadCount}`;
    literalUploads.set(id, { key, initiated: new Date().toISOString() });
    reply(response, 200, `<InitiateMultipartUploadResult><Bucket>coworkerd</Bucket><Key>${xml(key)}</Key>` +
      `<UploadId>${id}</UploadId></InitiateMultipartUploadResult>`);
  } else if (request.method === 'DELETE' && query.has('uploadId')) {
    const id = query.get('uploadId');
    if (literalUploads.get(id)?.key !== key) return reply(response, 404, s3Error('NoSuchUpload')), true;
    literalUploads.delete(id);
    reply(response, 204);
  } else if (request.method === 'DELETE') {
    if (key.endsWith('/literal/x') && ++literalDeletes === 1) return reply(response, 503, s3Error('ServiceUnavailable')), true;
    literalObjects.delete(key);
    reply(response, 204);
  } else if (request.method === 'PUT') {
    literalObjects.set(key, body);
    reply(response, 200);
  } else if (literalObjects.has(key)) {
    reply(response, 200, literalObjects.get(key));
  } else {
    reply(response, 404, s3Error('NoSuchKey'));
  }
  return true;
}

const store = createServer(async (request, response) => {
  const { pathname, searchParams } = new URL(request.url, 'http://localhost');
  const key = pathname.slice('/coworkerd'.length).replace(/^\//, '');
  if (key === probeKey) {
    contentRequests.push(request.method);
    if (request.method === 'PUT' && request.headers.authorization) onProbeWrite?.();
  }
  if (!request.headers.authorization && !searchParams.has('X-Amz-Signature')) {
    request.resume();
    return reply(response, 403, s3Error('AccessDenied'));
  }
  const reader = request.headers.authorization?.startsWith(`AWS4-HMAC-SHA256 Credential=${readerCredentials.accessKey}/`) ||
    searchParams.get('X-Amz-Credential')?.startsWith(`${readerCredentials.accessKey}/`);
  if (reader && (key.startsWith('credentials/') || (request.method === 'PUT' &&
      ['members/node-1x/', 'nodes/node-1x/', 'cluster/'].some(prefix => key.startsWith(prefix))))) {
    request.resume();
    return reply(response, 403, s3Error('AccessDenied'));
  }
  if (scenario === 'literal-cleanup' && await literalRequest(request, response)) return;
  const firstRound = key.includes('/concurrent-') && key.endsWith('-0');
  if (request.method === 'PUT') {
    let body = '';
    for await (const part of request) body += part;
    if (!key) return reply(response, 200);
    const round = key.match(/\/concurrent-[a-f0-9]+-(\d+)$/)?.[1];
    const relayRecord = round === undefined ? null : { probe: '1-fixture', method: 'PUT', round: +round, writer: +body };
    if (relayRecord) relayRecords.push(relayRecord);
    if (firstRound && (replayWinner || committed503) && body !== '0') await winnerReady;
    if (firstRound && body === '0' &&
        (exhausted || replayWinner || replayConflict || committed503 || scenario === '503-read-back')) {
      const previous = busyPuts.get(key) ?? 0;
      busyPuts.set(key, previous + 1);
      if (exhausted || previous === 0) {
        ++httpFailures;
        if (committed503) { objects.set(key, body); markWinner(); }
        const code = previous >= 3 ? 'SlowDown' : 'ServiceUnavailable';
        Object.assign(relayRecord, { status: 503, code });
        return reply(response, 503, s3Error(code));
      }
      if (replayConflict) await winnerReady;
    }
    if (firstRound && exhausted && body === '1') {
      ++httpFailures;
      return reply(response, 507, privateText);
    }
    if (firstRound && scenario === 'partial-http' && body === '0') {
      response.writeHead(503, { 'Content-Length': 100 });
      response.write('<Error>');
      return request.socket.end();
    }
    if (firstRound && ((body === '0' && ['disconnect', 'read-back', 'recovered'].includes(scenario)) ||
        (body === '1' && scenario === 'disconnect'))) {
      dropped.set(body, (dropped.get(body) ?? 0) + 1);
      if (scenario === 'recovered' && !objects.has(key)) objects.set(key, body);
      if (body === '1') return request.socket.resetAndDestroy();
      return request.socket.end();
    }
    const nonAtomicRound = scenario === 'non-atomic' && key.includes('/concurrent-');
    if (request.headers['if-none-match'] === '*' && objects.has(key) && !nonAtomicRound) {
      return reply(response, firstRound ? 409 : 412, s3Error('PreconditionFailed'));
    }
    objects.set(key, body);
    if (firstRound) markWinner();
    return reply(response, 200);
  }
  if (request.method === 'DELETE') {
    objects.delete(key);
    return reply(response, 204);
  }
  if (searchParams.has('list-type')) {
    const prefix = searchParams.get('prefix') ?? '';
    const after = searchParams.get('start-after') ?? '';
    const contents = [...objects.keys()].filter(key => key.startsWith(prefix) && byteOrder(key, after) > 0)
      .sort(byteOrder).map(key => `<Contents><Key>${xml(key)}</Key><LastModified>${new Date().toISOString()}</LastModified>` +
        `<Size>${Buffer.byteLength(objects.get(key))}</Size></Contents>`).join('');
    return reply(response, 200, `<ListBucketResult><IsTruncated>false</IsTruncated>${contents}</ListBucketResult>`);
  }
  // Fault case forces a missing read-back to exercise exhaustion even when a different writer succeeds.
  if (firstRound && (exhausted || ['disconnect', 'partial-http'].includes(scenario))) return reply(response, 404);
  if (firstRound && replayConflict && firstConflictRead) {
    firstConflictRead = false;
    return reply(response, 404);
  }
  if (firstRound && ['read-back', '503-read-back'].includes(scenario)) return reply(response, 502, s3Error('BadGateway'));
  if (firstRound && committed503) {
    ++confirmationReads;
    if (scenario === 'committed-503-read-back' && confirmationReads === 1)
      return reply(response, 503, s3Error('SlowDown'));
  }
  if (!objects.has(key)) return reply(response, 404, s3Error('NoSuchKey'));
  const bytes = Buffer.from(objects.get(key));
  const tag = '"' + createHash('sha256').update(bytes).digest('hex') + '"';
  response.setHeader('etag', tag);
  response.setHeader('last-modified', new Date().toUTCString());
  if (request.headers.range) {
    assert.equal(request.headers['if-match'], tag);
    const [, start, end] = /^bytes=(\d+)-(\d+)$/.exec(request.headers.range);
    response.setHeader('content-range', `bytes ${start}-${end}/${bytes.length}`);
    return reply(response, 206, bytes.subarray(Number(start), Number(end) + 1));
  }
  return reply(response, 200, bytes);
});

const env = {
  ...process.env,
  AWS_ACCESS_KEY_ID: credentials.accessKey,
  AWS_SECRET_ACCESS_KEY: credentials.secretKey,
  COWORKERD_READ_ACCESS_KEY: readerCredentials.accessKey,
  COWORKERD_READ_SECRET_KEY: readerCredentials.secretKey,
  COWORKERD_READ_NODE_ID: 'node-1',
  COWORKERD_CLOCK_SKEW_TOLERANCE_MS: '2000',
};

store.listen(0, '127.0.0.1');
await once(store, 'listening');
const endpoint = `http://127.0.0.1:${store.address().port}`;
try {
  if (scenario === 'bucket') {
    const marker = 'cluster/bucket';
    const format = 2;
    const current = JSON.stringify({ format, clusterId: 'a'.repeat(32) });
    const probe = () => run(binary, ['check', 'storage', endpoint, 'coworkerd'], { env });
    for (const entries of [
      [['cluster/unrelated', 'existing']],
      [['do/old', 'existing']],
      [[marker, current], ['cluster/format/1', '']],
      [[marker, current], ['cluster/format/do-root-1', '']],
      [[marker, JSON.stringify({ format: 1, clusterId: 'a'.repeat(32) })]],
      [[marker, JSON.stringify({ format: format + 1, clusterId: 'a'.repeat(32) })]],
      [[marker, current], ['cluster/features/future', JSON.stringify({ format, name: 'future', kind: 'must-understand' })]],
    ]) {
      objects.clear();
      for (const [name, body] of entries) objects.set(name, body);
      await assert.rejects(probe(), e => e.code === 1 && /storage check bucket/.test(e.stderr));
      assert.deepEqual([...objects], entries);
      assert.deepEqual(contentRequests, []);
    }
    objects.clear();
    objects.set(marker, current);
    const { stdout } = await probe();
    assert.equal(JSON.parse(stdout.trimEnd().split('\n').at(-1)).contract.clusterFormat.present, true);
    onProbeWrite = () => objects.set(marker, JSON.stringify({ format, clusterId: 'b'.repeat(32) }));
    await assert.rejects(probe(), e => e.code === 1 && /incompatible storage check bucket/.test(e.stderr));
  } else if (['init', 'init-retried'].includes(scenario)) {
    const directory = await mkdtemp(join(tmpdir(), 'coworkerd-storage-check-'));
    try {
      for (const path of ['bin', 'init', 'storage', 'apiserver', 'nodes/node-1']) {
        await mkdir(join(directory, path), { recursive: true });
      }
      for (const path of ['storage/s3.json', 'apiserver/deploy.json']) {
        await writeFile(join(directory, path), JSON.stringify(credentials));
      }
      await writeFile(join(directory, 'nodes/node-1/server.json'), JSON.stringify(readerCredentials));
      await symlink(resolve(binary), join(directory, 'bin/coworkerd'));
      await symlink(resolve(apiserver), join(directory, 'bin/coworkerd-apiserver'));
      // Let the real entrypoint retry once, then advance its clock past the startup deadline.
      const bashEnv = join(directory, 'accelerate-deadline.sh');
      await writeFile(bashEnv, 'sleep() { SECONDS=$((SECONDS + 121)); }\n');
      const entrypoint = fileURLToPath(new URL('../docker/entrypoint.sh', import.meta.url));
      if (scenario === 'init-retried') {
        // Check the generated hotload file. SeaweedFS 4.48 does not
        // match a Read:bucket/path action without the trailing star.
        await run('bash', [entrypoint, 'secrets'], {
          env: { ...env, COWORKERD_SECRETS_DIR: directory, COWORKERD_STORAGE_BUCKET: 'coworkerd',
            COWORKERD_NODE_IDS: 'node-1' },
        });
        const input = await readFile(join(directory, 'storage/hotload/node-1.weed'), 'utf8');
        const actions = new Set(input.match(/ -actions=([^ ]+)/)?.[1].split(','));
        for (const key of ['cluster/bucket', 'cluster/format/1', 'cluster/format/do-root-1'])
          assert.ok(actions.has('Read:coworkerd/' + key + '*'), 'missing marker read for ' + key);
        for (const action of ['Read', 'List'])
          assert.ok(actions.has(action + ':coworkerd/cluster/retired-nodes/*'), 'missing ' + action + ' for the retired ids');
        assert.ok(!actions.has('Read:coworkerd/cluster/*') && !actions.has('Read:coworkerd/credentials/*'));
      }
      const init = run('bash', [entrypoint, 'init'], {
        env: {
          ...env,
          PATH: `${join(directory, 'bin')}:${env.PATH}`,
          BASH_ENV: bashEnv,
          COWORKERD_SECRETS_DIR: directory,
          COWORKERD_STORAGE_ENDPOINT: endpoint,
          COWORKERD_STORAGE_BUCKET: 'coworkerd',
        },
      });
      if (exhausted) {
        await assert.rejects(init, error => {
          assert.equal(error.code, 2);
          assert.match(error.stderr, /the object store did not pass its self-check/);
          const contractLine = error.stderr.split('\n').find(line => line.startsWith('{"contract":'));
          const { contract } = JSON.parse(contractLine);
          assert.equal(contract.ok, false);
          assert.deepEqual(contract.failedStages, ['concurrency']);
          assert.equal(contract.concurrency.retryAttempts, 3);
          assert.deepEqual(contract.concurrency.retriedStatuses, { error: 1 });
          assert.doesNotMatch(error.stdout, /\[init\]/);
          assert.doesNotMatch(error.stderr, new RegExp(privateText));
          console.log(JSON.stringify({ scenario, exit: error.code, concurrency: contract.concurrency }));
          return true;
        });
        assert.equal(httpFailures, 10);
        assert.deepEqual([...busyPuts.values()], [4, 4]);
        assert.equal(objects.has('cluster/bucket'), false);
      } else {
        const { stdout } = await init;
        const probe = readNativeProbeOutput(stdout);
        checkNativeProbe({ ...probe, mode: 'direct', endpointMatches: true, diagnosis: summarizeDirectProbe(probe.concurrency) });
        assert.equal(probe.init.attempts, 1);
        assert.match(stdout, /"format":"created"/);
        assert.equal(objects.has('cluster/bucket'), true);
        assert.equal(objects.has('cluster/format/1'), false);
        assert.equal(objects.has('cluster/format/do-root-1'), false);
        assert.equal(JSON.parse(objects.get('cluster/bucket')).format, 2);
        assert.equal(httpFailures, 1);
        assert.deepEqual([...busyPuts.values()], [2]);
        const line = stdout.split('\n').find(line => line.startsWith('[init] {"contract":'));
        const { contract } = JSON.parse(line.slice('[init] '.length));
        assert.equal(contract.concurrency.retryAttempts, 1);
        assert.deepEqual(contract.concurrency.retriedStatuses, { 200: 1 });
        console.log(JSON.stringify({ scenario, exit: 0, concurrency: contract.concurrency }));
      }
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  } else if (scenario === 'literal-cleanup') {
    // A DELETE of an accepted name that the store does not serve is a cleanup failure, even when the listing's removal
    // then takes the object away and the directory ends empty.
    const result = await run(binary, ['check', 'storage', endpoint, 'coworkerd'],
      { env: { ...env, COWORKERD_CHECK_DATA_FORMAT: 'literalKeys' } }).catch(error => error);
    assert.equal(result.code, 1);
    const read = readFormatChecks(result.stdout);
    const facts = read.checks.literalKeys;
    assert.deepEqual(facts.cleanup, { failures: 1, error: 'x: 503 ServiceUnavailable', empty: true });
    assert.ok(facts.targets.length === 7 && facts.targets.every(entry => entry.ok), 'every target held');
    assert.deepEqual(judgeFormatChecks(read, ['literalKeys']).results.literalKeys,
      { ok: false, reasons: ['cleanup: 1 requests failed: x: 503 ServiceUnavailable'] });
    assert.deepEqual(contractFailures(read, result.code, ['literalKeys']), []);
    assert.equal(literalDeletes > 1, true);
    assert.deepEqual([literalObjects.size, literalUploads.size], [0, 0]);
    console.log(JSON.stringify({ scenario, exit: result.code, cleanup: facts.cleanup }));
  } else {
    const expectedErrors = {
      http: [
        { round: 0, writer: 0, phase: 'create', status: 503, code: 'SlowDown', retries: 3 },
        { round: 0, writer: 1, phase: 'create', status: 507 },
      ],
      disconnect: [
        { round: 0, writer: 0, phase: 'create', category: 'disconnected', retries: 1 },
        { round: 0, writer: 1, phase: 'create', category: 'reset', retries: 1 },
      ],
      'partial-http': [{ round: 0, writer: 0, phase: 'create', status: 503, category: 'disconnected', retries: 1 }],
      'read-back': [{ round: 0, writer: 0, phase: 'read-back', status: 502, code: 'BadGateway' }],
      '503-read-back': [{ round: 0, writer: 0, phase: 'read-back', status: 502, code: 'BadGateway' }],
    }[scenario] ?? [];
    let result;
    try {
      result = await run(binary, ['check', 'storage', endpoint, 'coworkerd'], { env });
    } catch (error) {
      assert.equal(error.code, 1);
      result = error;
    }
    assert.equal(result.code ?? 0, expectedErrors.length ? 1 : 0);
    const { contract } = JSON.parse(result.stdout.trimEnd().split('\n').at(-1));
    const { concurrency } = contract;
    assert.equal(contract.ok, expectedErrors.length === 0);
    assert.equal(contract.policy.ok, true);
    assert.equal(contract.clusterFormat.key, 'cluster/bucket');
    assert.deepEqual(contract.policy.items.filter(x => x.key?.startsWith('credentials/')).map(x => [x.key, x.status]), [
      ['credentials/default/0000000000000000', 403],
      ['credentials/default/0000000000000000.revoked', 403],
    ]);
    assert.deepEqual(contract.failedStages, expectedErrors.length ? ['concurrency'] : []);
    assert.equal(contract.conditionalPutAtomic, scenario !== 'non-atomic');
    assert.deepEqual(concurrency.errors, expectedErrors);
    assert.equal(concurrency.statuses.error ?? 0, expectedErrors.length);
    assert.equal(concurrency.statuses['200'], scenario === 'non-atomic' ? 160 : 20);
    if (scenario === 'clean') assert.deepEqual(concurrency.statuses, { 200: 20, 409: 7, 412: 133 });
    if (exhausted) {
      assert.equal(httpFailures, 5);
      assert.deepEqual([...busyPuts.values()], [4]);
    } else if (replayWinner || replayConflict || committed503 || scenario === '503-read-back') {
      assert.equal(httpFailures, 1);
      assert.deepEqual([...busyPuts.values()], [replayWinner || replayConflict ? 2 : 1]);
    }
    if (scenario === 'disconnect') assert.deepEqual(dropped, new Map([['0', 2], ['1', 2]]));
    if (scenario === 'recovered') assert.equal(dropped.get('0'), 1);
    const retriedStatuses = {
      http: { error: 1 },
      disconnect: { error: 2 },
      'partial-http': { error: 1 },
      'retried-winner': { 200: 1 },
      'retried-conflict': { 412: 1 },
    }[scenario] ?? {};
    const retriedCreates = Object.values(retriedStatuses).reduce((total, count) => total + count, 0);
    assert.equal(concurrency.retriedCreates, retriedCreates);
    assert.equal(concurrency.retryAttempts, exhausted ? 3 : retriedCreates);
    assert.deepEqual(concurrency.retriedStatuses, retriedStatuses);
    assert.equal(concurrency.confirmedAfter503, committed503 ? 1 : 0);
    if (committed503) assert.equal(confirmationReads, scenario === 'committed-503-read-back' ? 2 : 1);
    const native = readNativeProbeOutput('[init] ' + JSON.stringify({ contract }));
    const validate = () => checkNativeProbe({
      ...native, mode: 'direct', endpointMatches: true, diagnosis: summarizeDirectProbe(native.concurrency),
    });
    assert.equal(native.concurrency.confirmedAfter503, concurrency.confirmedAfter503);
    const relay = classifyNativeProbe(native.concurrency, relayRecords);
    const validateRelay = () => checkNativeProbe({ ...native, mode: 'relay', endpointMatches: true, diagnosis: relay });
    assert.deepEqual(relay.namedErrors, expectedErrors);
    if (httpFailures) assert.equal(relay.observedHttpErrors[0].status, 503);
    if (expectedErrors.length) {
      assert.throws(validate, /unattributed errors/);
      assert.throws(validateRelay, /terminal create failures/);
    } else if (scenario !== 'non-atomic') {
      assert.doesNotThrow(validate);
      assert.doesNotThrow(validateRelay);
    }
    console.log(JSON.stringify({ scenario, exit: result.code ?? 0, concurrency }));
    assert.equal(Object.values(concurrency.statuses).reduce((total, count) => total + count), 160);
    assert.doesNotMatch(result.stdout + result.stderr, new RegExp(privateText));
    assert.ok([...objects.keys()].every(key => !key.startsWith('check/')), 'all round keys were cleaned up');
  }
  assert.equal(objects.get(probeKey), probeBytes);
  assert.deepEqual(contentRequests.slice(0, 6), ['PUT', 'GET', 'HEAD', 'PUT', 'GET', 'HEAD']);
} finally {
  store.close();
  store.closeAllConnections();
  await once(store, 'close');
}
