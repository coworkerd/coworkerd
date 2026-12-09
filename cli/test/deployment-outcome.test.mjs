import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const cli = fileURLToPath(new URL('../bin/cowctl.mjs', import.meta.url));

test('an unknown deployment or activation names the same-version retry and uses exit status 3 and is not retried', { timeout: 30000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-deploy-outcome-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let code = 'DEPLOYMENT_OUTCOME_UNKNOWN';
  const writes = [];
  const server = createServer((request, response) => {
    request.resume();
    request.once('end', () => {
      response.setHeader('content-type', 'application/json');
      if (request.method === 'GET') {
        response.end(JSON.stringify({ activeVersion: 'v0', versions: [], routes: [] }));
      } else {
        writes.push({ method: request.method, url: request.url });
        response.writeHead(503);
        response.end(JSON.stringify({ code, reason: 'object store answer timed out' }));
      }
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    return new Promise(done => server.close(done));
  });
  await Promise.all([
    writeFile(join(directory, 'cowctl.json'), JSON.stringify({
      tenant: 'outcomes', controlPlane: `http://127.0.0.1:${server.address().port}`,
    })),
    writeFile(join(directory, 'wrangler.json'), JSON.stringify({
      name: 'app', main: 'index.js', compatibility_date: '2026-10-01',
    })),
    writeFile(join(directory, 'index.js'), 'export default { fetch: () => new Response("ready") };'),
  ]);
  const invoke = args => run(process.execPath, [cli, ...args], {
    cwd: directory, signal: t.signal,
    env: { ...process.env, COWCTL_TOKEN: 'fixture-only-token', WRANGLER_SEND_METRICS: 'false' },
  });
  await assert.rejects(invoke(['deploy', '--no-wait']), error => {
    assert.match(error.stderr, /deploy outcome unknown: version v1 may have been applied/);
    assert.equal(error.code, 3);
    assert.match(error.stderr, /safe to repeat.*cowctl deploy --version v1 --tenant outcomes --worker app/);
    assert.match(error.stderr, /absent entry does not prove/);
    assert.doesNotMatch(error.stdout, /^deployed /m);
    return true;
  });
  await assert.rejects(invoke(['rollback', 'v1', '--no-wait']), error => {
    assert.match(error.stderr, /rollback outcome unknown: version v1 may be active/);
    assert.equal(error.code, 3);
    assert.match(error.stderr, /safe to repeat cowctl rollback v1 --tenant outcomes --worker app/);
    return true;
  });
  assert.deepEqual(writes, [
    { method: 'PUT', url: '/v1/tenants/outcomes/workers/app/versions/v1?activate=true' },
    { method: 'POST', url: '/v1/tenants/outcomes/workers/app/versions/v1:activate' },
  ]);
  code = 'STORAGE_UNAVAILABLE';
  await assert.rejects(invoke(['deploy', '--no-wait', '--version', 'v1']), error => {
    assert.equal(error.code, 1);
    assert.match(error.stderr, /deploy failed: STORAGE_UNAVAILABLE/);
    assert.doesNotMatch(error.stderr, /outcome unknown/);
    return true;
  });
  assert.equal(writes.length, 3, 'none of the failures automatically retries or chooses a new version');
});

// Consume the entire request and apply it before cutting the reply: the client
// must not infer rejection from its socket error or allocate a fresh version.
for (const loss of ['socket', 'body', 'gateway-502', 'gateway-504']) {
  test(`a lost ${loss} reply preserves the deploy/rollback version on an explicit retry`, { timeout: 45000 }, async t => {
    const directory = await mkdtemp(join(tmpdir(), 'coworkerd-lost-reply-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const versions = new Set();
    const writes = [];
    let loseReply = true;
    const server = createServer((request, response) => {
      request.resume();
      request.once('end', () => {
        if (request.method === 'GET') {
          response.end(JSON.stringify({ activeVersion: 'v1', versions: [...versions].map(versionId => ({ versionId })), routes: [] }));
          return;
        }
        const version = /\/versions\/([^?:]+)/.exec(request.url)[1];
        versions.add(version);
        writes.push({ method: request.method, version });
        if (!loseReply) {
          response.end(JSON.stringify({ unchanged: true, record: {} }));
        } else if (loss === 'socket') {
          response.destroy();
        } else if (loss === 'body') {
          response.writeHead(200, { 'content-type': 'application/json', 'content-length': '1000' });
          response.write('{"record":', () => response.destroy());
        } else {
          response.writeHead(Number(loss.slice(-3)));
          response.end('upstream reply lost');
        }
      });
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => {
      server.closeAllConnections();
      return new Promise(done => server.close(done));
    });
    await Promise.all([
      writeFile(join(directory, 'cowctl.json'), JSON.stringify({ tenant: 'outcomes', worker: 'app',
        controlPlane: `http://127.0.0.1:${server.address().port}` })),
      writeFile(join(directory, 'wrangler.json'), JSON.stringify({ name: 'app', main: 'index.js', compatibility_date: '2026-10-01' })),
      writeFile(join(directory, 'index.js'), 'export default { fetch: () => new Response("ready") };'),
    ]);
    const invoke = args => run(process.execPath, [cli, ...args], { cwd: directory, signal: t.signal,
      env: { ...process.env, COWCTL_TOKEN: 'fixture-only-token', WRANGLER_SEND_METRICS: 'false' } });
    for (const command of ['deploy', 'rollback']) {
      loseReply = true;
      let retry;
      await assert.rejects(invoke([command, ...(command === 'rollback' ? ['v1'] : []), '--no-wait']), error => {
        assert.equal(error.code, 3);
        assert.match(error.stderr, new RegExp(`${command} outcome unknown: version v1 may`));
        const cause = loss === 'socket' ? 'UND_ERR_SOCKET' : loss === 'body' ? 'reply interrupted' : `gateway HTTP ${loss.slice(-3)}`;
        assert.match(error.stderr, new RegExp(`\\nCause: ${cause}\\n`));
        assert.doesNotMatch(error.stderr, /cannot reach the control plane|is the cluster running/);
        assert.doesNotMatch(error.stdout, /^deployed |is already the active version/m);
        retry = /cowctl ((?:deploy --version|rollback) v1 --tenant outcomes --worker app)\./.exec(error.stderr)?.[1];
        assert.ok(retry, 'the diagnostic supplies the same-version retry');
        return true;
      });
      assert.equal(writes.length, command === 'deploy' ? 1 : 3, 'no automatic write retry');
      loseReply = false;
      const result = await invoke(retry.split(' '));
      assert.match(result.stdout, command === 'deploy' ? /deployed outcomes\/app v1/ : /v1 is already the active version/);
      assert.deepEqual([...versions], ['v1'], 'following the printed retry does not create v2');
    }
    assert.deepEqual(writes, [
      { method: 'PUT', version: 'v1' }, { method: 'PUT', version: 'v1' },
      { method: 'POST', version: 'v1' }, { method: 'POST', version: 'v1' },
    ]);
  });
}

test('a connection refused before the activation write keeps the unreachable diagnostic and exit status 1', { timeout: 10000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-no-control-plane-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  let writes = 0;
  // Complete the initial state read, then stop listening before the POST. This
  // exercises the write's classification, not just the earlier GET's error.
  const server = createServer((request, response) => {
    if (request.method !== 'GET') writes++;
    response.setHeader('connection', 'close');
    server.close(); // Stop accepting before sending the GET reply; keep this connection alive to finish it.
    response.end(JSON.stringify({ versions: [], routes: [] }));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.closeAllConnections(); server.close(); });
  await writeFile(join(directory, 'cowctl.json'), JSON.stringify({ tenant: 'outcomes', worker: 'app',
    controlPlane: `http://127.0.0.1:${server.address().port}` }));
  await assert.rejects(run(process.execPath, [cli, 'rollback', 'v1', '--no-wait'], {
    cwd: directory, signal: t.signal, env: { ...process.env, COWCTL_TOKEN: 'fixture-only-token' },
  }), error => {
    assert.equal(error.code, 1);
    assert.match(error.stderr, /cannot reach the control plane.*ECONNREFUSED/);
    assert.match(error.stderr, /is the cluster running/);
    assert.doesNotMatch(error.stderr, /outcome unknown|safe to repeat/);
    return true;
  });
  assert.equal(writes, 0);
});
