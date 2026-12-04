import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { Cluster } from './cluster.mjs';

const cli = fileURLToPath(new URL('../../cli/bin/cowctl.mjs', import.meta.url));
const run = promisify(execFile);

test('a terminated cluster deployment retains the phase that was waiting', { timeout: 30000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-deploy-diagnostics-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const controller = new AbortController();
  let holdVersionReply = false;
  const requests = [];
  const server = createServer((request, response) => {
    requests.push(request.method);
    if (request.method === 'PUT' && holdVersionReply) {
      request.resume();
      request.once('end', () => controller.abort());
      return;
    }
    response.setHeader('content-type', 'application/json');
    response.end(request.method === 'GET' ? '{"versions":[]}' : '{"record":{"revision":1}}');
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    return new Promise(done => server.close(done));
  });

  const project = join(directory, 'project');
  await mkdir(project);
  await Promise.all([
    writeFile(join(project, 'cowctl.json'), JSON.stringify({
      tenant: 'test-tenant', controlPlane: `http://127.0.0.1:${server.address().port}`,
    })),
    writeFile(join(project, 'wrangler.json'), JSON.stringify({
      name: 'test-worker', main: 'index.js', compatibility_date: '2026-10-01',
    })),
    writeFile(join(project, 'index.js'), 'export default { fetch: () => new Response("ready") };'),
  ]);

  const args = ['deploy', '--no-wait', '--version', 'v1'];
  const token = 'test-token-for-local-fixture';
  const normal = await run(process.execPath, [cli, ...args], {
    cwd: project, signal: t.signal, env: {
      ...process.env, WRANGLER_SEND_METRICS: 'false', COWCTL_TOKEN: token, COWCTL_DEPLOY_PROGRESS: '0',
    },
  });
  assert.match(normal.stdout, /^deployed test-tenant\/test-worker v1 \(active\)/);
  assert.doesNotMatch(normal.stderr, /cowctl deploy phase:/);

  holdVersionReply = true;
  const cluster = new Cluster(directory, null, AbortSignal.any([controller.signal, t.signal]));
  await assert.rejects(cluster.runCowctl(args, { cwd: project, token }), error => {
    assert.match(error.message, /\((?:SIGTERM|ABORT_ERR)\)/);
    assert.deepEqual(Array.from(error.message.matchAll(/cowctl deploy phase: ([-a-z]+)/g), match => match[1]),
      ['read-worker-state', 'prepare-project', 'assemble-archive', 'submit-version']);
    assert.doesNotMatch(error.message, /test-token-for-local-fixture/);
    return true;
  });
  assert.deepEqual(requests, ['GET', 'PUT', 'GET', 'PUT']);
});
