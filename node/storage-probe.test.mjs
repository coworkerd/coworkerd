import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const [binary, scenario] = process.argv.slice(2);
const objects = new Map();
const dropped = new Map();
let httpFailures = 0;
const privateText = 'test-only text from a store error body';
const s3Error = (code) => `<Error><Code>${code}</Code><Message>${privateText}</Message></Error>`;
const reply = (response, status, body = '') => response.writeHead(status, {
  'Content-Length': Buffer.byteLength(body),
}).end(body);

const store = createServer(async (request, response) => {
  const { pathname, searchParams } = new URL(request.url, 'http://localhost');
  const key = pathname.slice('/coworkerd'.length).replace(/^\//, '');
  if (!request.headers.authorization && !searchParams.has('X-Amz-Signature')) {
    request.resume();
    return reply(response, 403, s3Error('AccessDenied'));
  }
  const firstRound = key.includes('/concurrent-') && key.endsWith('-0');
  if (request.method === 'PUT') {
    let body = '';
    for await (const part of request) body += part;
    if (!key) return reply(response, 200);
    if (firstRound && (scenario === 'http' || scenario === 'init')) {
      if (body === '0') {
        ++httpFailures;
        return reply(response, 503, s3Error('ServiceUnavailable'));
      }
      if (body === '1') {
        ++httpFailures;
        return reply(response, 507, privateText);
      }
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
    return reply(response, 200);
  }
  if (request.method === 'DELETE') {
    objects.delete(key);
    return reply(response, 204);
  }
  if (searchParams.has('list-type')) {
    const prefix = searchParams.get('prefix');
    const contents = [...objects.keys()].filter(key => key.startsWith(prefix)).map(key =>
      `<Contents><Key>${key}</Key><LastModified>${new Date().toISOString()}</LastModified></Contents>`).join('');
    return reply(response, 200, `<ListBucketResult><IsTruncated>false</IsTruncated>${contents}</ListBucketResult>`);
  }
  if (firstRound && ['disconnect', 'partial-http'].includes(scenario)) return reply(response, 404);
  if (firstRound && scenario === 'read-back') return reply(response, 502, s3Error('BadGateway'));
  return objects.has(key) ? reply(response, 200, objects.get(key)) : reply(response, 404);
});

const credentials = { accessKey: 'decaf0', secretKey: 'decaf1' };
const env = {
  ...process.env,
  AWS_ACCESS_KEY_ID: credentials.accessKey,
  AWS_SECRET_ACCESS_KEY: credentials.secretKey,
  COWORKERD_READ_ACCESS_KEY: credentials.accessKey,
  COWORKERD_READ_SECRET_KEY: credentials.secretKey,
  COWORKERD_READ_NODE_ID: '',
  COWORKERD_CLOCK_SKEW_TOLERANCE_MS: '2000',
};

store.listen(0, '127.0.0.1');
await once(store, 'listening');
const endpoint = `http://127.0.0.1:${store.address().port}`;
try {
  if (scenario === 'init') {
    const directory = await mkdtemp(join(tmpdir(), 'coworkerd-storage-check-'));
    try {
      for (const path of ['bin', 'init', 'storage', 'apiserver', 'nodes/node-1']) {
        await mkdir(join(directory, path), { recursive: true });
      }
      for (const path of ['storage/s3.json', 'apiserver/deploy.json', 'nodes/node-1/server.json']) {
        await writeFile(join(directory, path), JSON.stringify(credentials));
      }
      await symlink(resolve(binary), join(directory, 'bin/coworkerd'));
      // Let the real entrypoint retry once, then advance its clock past the startup deadline.
      const bashEnv = join(directory, 'accelerate-deadline.sh');
      await writeFile(bashEnv, 'sleep() { SECONDS=$((SECONDS + 121)); }\n');
      const entrypoint = fileURLToPath(new URL('../docker/entrypoint.sh', import.meta.url));
      await assert.rejects(run('bash', [entrypoint, 'init'], {
        env: {
          ...env,
          PATH: `${join(directory, 'bin')}:${env.PATH}`,
          BASH_ENV: bashEnv,
          COWORKERD_SECRETS_DIR: directory,
          COWORKERD_STORAGE_ENDPOINT: endpoint,
          COWORKERD_STORAGE_BUCKET: 'coworkerd',
        },
      }), error => {
        assert.equal(error.code, 2);
        assert.match(error.stderr, /the object store did not pass its self-check/);
        const contractLine = error.stderr.split('\n').find(line => line.startsWith('{"contract":'));
        const { contract } = JSON.parse(contractLine);
        assert.equal(contract.ok, false);
        assert.deepEqual(contract.failedStages, ['concurrency']);
        assert.doesNotMatch(error.stdout, /\[init\]/);
        return true;
      });
      assert.equal(httpFailures, 4);
      assert.equal(objects.has('cluster/format/1'), false);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  } else {
    const expectedErrors = {
      http: [
        { round: 0, writer: 0, phase: 'create', status: 503, code: 'ServiceUnavailable' },
        { round: 0, writer: 1, phase: 'create', status: 507 },
      ],
      disconnect: [
        { round: 0, writer: 0, phase: 'create', category: 'disconnected' },
        { round: 0, writer: 1, phase: 'create', category: 'reset' },
      ],
      'partial-http': [{ round: 0, writer: 0, phase: 'create', status: 503, category: 'disconnected' }],
      'read-back': [{ round: 0, writer: 0, phase: 'read-back', status: 502, code: 'BadGateway' }],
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
    assert.deepEqual(contract.failedStages, expectedErrors.length ? ['concurrency'] : []);
    assert.equal(contract.conditionalPutAtomic, scenario !== 'non-atomic');
    assert.deepEqual(concurrency.errors, expectedErrors);
    assert.equal(concurrency.statuses.error ?? 0, expectedErrors.length);
    assert.equal(concurrency.statuses['200'], scenario === 'non-atomic' ? 160 : 20);
    if (scenario === 'clean') assert.deepEqual(concurrency.statuses, { 200: 20, 409: 7, 412: 133 });
    if (scenario === 'http') assert.equal(httpFailures, 2);
    if (scenario === 'disconnect') assert.deepEqual(dropped, new Map([['0', 2], ['1', 2]]));
    if (scenario === 'recovered') assert.equal(dropped.get('0'), 1);
    assert.equal(Object.values(concurrency.statuses).reduce((total, count) => total + count), 160);
    assert.doesNotMatch(result.stdout + result.stderr, new RegExp(privateText));
    assert.ok([...objects.keys()].every(key => !key.startsWith('check/')), 'all round keys were cleaned up');
  }
} finally {
  store.close();
  store.closeAllConnections();
  await once(store, 'close');
}
