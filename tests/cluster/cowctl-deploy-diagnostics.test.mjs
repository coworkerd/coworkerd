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
const RUNNER_TIMEOUT_MS = 30_000;
const INTERNAL_TIMEOUT_MS = 25_000;

function formatState(state, output = '') {
  const sanitized = state.token ? output.replaceAll(state.token, '[redacted]') : output;
  const phases = Array.from(sanitized.matchAll(/cowctl deploy phase: [^\r\n]+/g), match => match[0]);
  const requests = state.requestLog.length
    ? state.requestLog.map(entry => `${entry.method} ${entry.url} (+${entry.atMs}ms, ${entry.body})`).join(', ')
    : 'none';
  const lines = [
    `step: ${state.step} (elapsed ${Math.round(performance.now() - state.startedAt)} ms)`,
    `requests: ${requests}`,
    `serverAbort: ${state.serverAbortAtMs === null ? 'not triggered' : `+${state.serverAbortAtMs}ms`}`,
    `lastPhase: ${phases.at(-1) ?? 'none'}`,
  ];
  const trimmed = sanitized.trim();
  if (trimmed) lines.push(`output:\n${trimmed}`);
  return lines.join('\n');
}

function attachRequestDrain(request, entry, onBodyEnd) {
  let settled = false;
  const finish = () => {
    if (settled) return;
    settled = true;
    if (entry.body === 'open') entry.body = 'ended';
    onBodyEnd();
  };
  request.once('aborted', () => { if (entry.body === 'open') entry.body = 'aborted'; });
  request.once('close', () => { if (entry.body === 'open') entry.body = 'closed'; });
  if (request.readableEnded) {
    finish();
  } else {
    request.once('end', finish);
    request.resume();
  }
}

async function expectTerminatedDeploy(cluster, args, { cwd, token, state, deadline, limitMs }) {
  let caught;
  try {
    await cluster.runCowctl(args, { cwd, token });
  } catch (error) {
    caught = error;
  }
  assert.ok(caught, `expected terminated deploy to reject\n${formatState(state)}`);
  state.lastOutput = caught.message;
  if (deadline.signal.aborted && state.serverAbortAtMs === null) {
    throw new Error(`terminated deploy reached its ${limitMs} ms limit before the held PUT triggered abort\n${formatState(state, caught.message)}`);
  }
  const context = `\n${formatState(state, caught.message)}`;
  assert.match(caught.message, /\((?:SIGTERM|ABORT_ERR)\)/, `unexpected termination status${context}`);
  assert.deepEqual(
    Array.from(caught.message.matchAll(/cowctl deploy phase: ([-a-z]+)/g), match => match[1]),
    ['read-worker-state', 'prepare-project', 'assemble-archive', 'submit-version'],
    `missing deploy phase markers${context}`,
  );
  assert.doesNotMatch(caught.message, new RegExp(token), `token leaked into error message${context}`);
}

test('a terminated cluster deployment retains the phase that was waiting', { timeout: RUNNER_TIMEOUT_MS }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-deploy-diagnostics-'));
  t.after(() => rm(directory, { recursive: true, force: true }));

  const token = 'test-token-for-local-fixture';
  const state = { startedAt: performance.now(), step: 'setup', requestLog: [], serverAbortAtMs: null, lastOutput: '', token };
  const controller = new AbortController();
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(new Error(`internal limit (${INTERNAL_TIMEOUT_MS} ms) reached`)), INTERNAL_TIMEOUT_MS);
  timer.unref();
  t.after(() => {
    clearTimeout(timer);
    if (state.step !== 'done') {
      console.error(`cowctl-deploy-diagnostics did not complete:\n${formatState(state, state.lastOutput)}`);
    }
  });

  let holdVersionReply = false;
  const requests = [];
  const server = createServer((request, response) => {
    const entry = { method: request.method, url: request.url, atMs: Math.round(performance.now() - state.startedAt), body: 'open' };
    state.requestLog.push(entry);
    requests.push(request.method);
    attachRequestDrain(request, entry, () => {
      if (request.method === 'PUT' && holdVersionReply) {
        if (state.serverAbortAtMs === null) state.serverAbortAtMs = Math.round(performance.now() - state.startedAt);
        controller.abort();
        return;
      }
      response.setHeader('content-type', 'application/json');
      response.end(request.method === 'GET' ? '{"versions":[]}' : '{"record":{"revision":1}}');
    });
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
  state.step = 'normal deploy';
  let normal;
  try {
    normal = await run(process.execPath, [cli, ...args], {
      cwd: project, signal: AbortSignal.any([deadline.signal, t.signal]), env: {
        ...process.env, WRANGLER_SEND_METRICS: 'false', COWCTL_TOKEN: token, COWCTL_DEPLOY_PROGRESS: '0',
      },
    });
  } catch (error) {
    const output = `${error.stderr ?? ''}${error.stdout ?? ''}`;
    state.lastOutput = output;
    const reason = deadline.signal.aborted
      ? `normal deploy reached its ${INTERNAL_TIMEOUT_MS} ms limit`
      : `normal deploy failed (${error.signal ?? error.code})`;
    throw new Error(`${reason}\n${formatState(state, output)}`, { cause: error });
  }
  assert.match(normal.stdout, /^deployed test-tenant\/test-worker v1 \(active\)/);
  assert.doesNotMatch(normal.stderr, /cowctl deploy phase:/);

  holdVersionReply = true;
  state.step = 'terminated deploy';
  const cluster = new Cluster(directory, null, AbortSignal.any([controller.signal, deadline.signal, t.signal]));
  await expectTerminatedDeploy(cluster, args, { cwd: project, token, state, deadline, limitMs: INTERNAL_TIMEOUT_MS });
  assert.deepEqual(requests, ['GET', 'PUT', 'GET', 'PUT'], `unexpected request sequence\n${formatState(state, state.lastOutput)}`);
  state.step = 'done';
});

test('a stalled deployment hitting the internal limit reports requests seen and the last deploy phase', { timeout: 10_000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-deploy-diagnostics-stall-'));
  t.after(() => rm(directory, { recursive: true, force: true }));

  const token = 'test-token-for-local-fixture';
  const state = { startedAt: performance.now(), step: 'terminated deploy', requestLog: [], serverAbortAtMs: null, lastOutput: '', token };
  const controller = new AbortController();
  const deadline = new AbortController();
  const server = createServer(request => {
    const entry = { method: request.method, url: request.url, atMs: Math.round(performance.now() - state.startedAt), body: 'open' };
    state.requestLog.push(entry);
    // Hold the GET reply and trigger the internal limit to simulate a deployment stalling before PUT.
    attachRequestDrain(request, entry, () => deadline.abort(new Error('simulated internal limit')));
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

  const cluster = new Cluster(directory, null, AbortSignal.any([controller.signal, deadline.signal, t.signal]));
  await assert.rejects(
    expectTerminatedDeploy(cluster, ['deploy', '--no-wait', '--version', 'v1'], {
      cwd: project, token, state, deadline, limitMs: INTERNAL_TIMEOUT_MS,
    }),
    error => {
      assert.match(error.message, /reached its 25000 ms limit before the held PUT triggered abort/);
      assert.match(error.message, /requests: GET \/v1\/tenants\/test-tenant\/workers\/test-worker \(\+\d+ms, ended\)/);
      assert.match(error.message, /lastPhase: cowctl deploy phase: read-worker-state/);
      assert.doesNotMatch(error.message, new RegExp(token));
      return true;
    },
  );
});
