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
