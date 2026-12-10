import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';

const cli = fileURLToPath(new URL('../bin/cowctl.mjs', import.meta.url));
const workerPath = '/v1/tenants/cleanup/workers/app';

async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-version-deletion-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const state = { activeVersion: 'v2', versions: ['v1', 'v2', 'v3'], routes: [{ host: '*', pathPrefix: '/cleanup/app' }],
    failVersion: null, loseReply: false, refuseRemoval: false, failStoppedRead: false, activateOnDelete: false };
  const requests = [];
  const objects = { deletedObjects: 2, keptObjects: 5, deferredObjects: 7, failedObjects: 0 };
  const server = createServer((request, response) => {
    request.resume();
    requests.push(`${request.method} ${request.url}`);
    const reply = (status, body) => {
      response.writeHead(status, { 'content-type': 'application/json' });
      response.end(JSON.stringify(body));
    };
    if (request.method === 'GET' && request.url === workerPath) {
      if (state.failStoppedRead && !state.activeVersion) {
        reply(503, { code: 'STORAGE_UNAVAILABLE', reason: 'state read failed' });
      } else {
        reply(200, { activeVersion: state.activeVersion, routes: state.routes, valid: !!state.activeVersion,
          versions: state.versions.map(versionId => ({ versionId, uploadedRevision: '1' })) });
      }
    } else if (request.method === 'DELETE' && request.url === workerPath) {
      if (state.refuseRemoval || (!state.activeVersion && !state.routes.length)) {
        reply(422, { code: 'DEPLOYMENT_REFUSED', reason: 'Worker removal refused' });
      } else {
        state.activeVersion = null;
        state.routes = [];
        reply(200, { operation: 'remove' });
      }
    } else if (request.method === 'DELETE' && request.url.startsWith(workerPath + '/versions/')) {
      const version = request.url.slice((workerPath + '/versions/').length);
      if (state.activateOnDelete) state.activeVersion = version;
      if (state.activeVersion === version) {
        reply(422, { code: 'DEPLOYMENT_REFUSED', reason: 'the version is active: activate another version first' });
      } else if (state.failVersion === version) {
        if (state.loseReply) {
          state.versions = state.versions.filter(id => id !== version);
          response.destroy();
        } else {
          reply(503, { code: 'STORAGE_UNAVAILABLE', reason: 'object removal refused; the version stays' });
        }
      } else if (!state.versions.includes(version)) {
        reply(422, { code: 'DEPLOYMENT_REFUSED', reason: 'version was never uploaded' });
      } else {
        state.versions = state.versions.filter(id => id !== version);
        reply(200, { versionId: version, objects });
      }
    } else reply(404, { code: 'NOT_FOUND' });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    return new Promise(done => server.close(done));
  });
  const terminal = join(directory, 'terminal.mjs');
  await Promise.all([
    writeFile(join(directory, 'cowctl.json'), JSON.stringify({ tenant: 'cleanup', worker: 'app',
      controlPlane: `http://127.0.0.1:${server.address().port}` })),
    // Exercise the CLI's interactive branch over a controlled input pipe.
    writeFile(terminal, 'Object.defineProperty(process.stdin, "isTTY", { value: true });'),
  ]);
  const invoke = (args, input) => new Promise((resolve, reject) => {
    const child = spawn(process.execPath,
      [...(input === undefined ? [] : ['--import', pathToFileURL(terminal).href]), cli, ...args],
      { cwd: directory, signal: t.signal, env: { ...process.env, COWCTL_TOKEN: 'fixture-only-token' } });
    let stdout = '', stderr = '', answered = false;
    child.stdout.on('data', data => { stdout += data; });
    child.stderr.on('data', data => {
      stderr += data;
      if (input !== undefined && !answered && stderr.includes('to confirm: ')) {
        answered = true;
        child.stdin.end(input + '\n');
      }
    });
    child.on('error', reject);
    child.on('close', code => resolve({ code, stdout, stderr }));
    if (input === undefined) child.stdin.end();
  });
  return { state, requests, invoke };
}

test('delete an inactive version and print the control plane cleanup counts', { timeout: 10000 }, async t => {
  const { state, requests, invoke } = await fixture(t);
  const result = await invoke(['versions', 'delete', 'v1', '--yes']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /deleted version v1; objects: 2 deleted, 5 kept, 7 deferred/);
  assert.deepEqual(requests, [`GET ${workerPath}`, `DELETE ${workerPath}/versions/v1`]);
  assert.deepEqual(state.versions, ['v2', 'v3']);
  assert.equal(state.activeVersion, 'v2');
});

test('an active version is refused before deletion, and a concurrent activation is refused by the API', { timeout: 10000 }, async t => {
  const { state, requests, invoke } = await fixture(t);
  const active = await invoke(['versions', 'delete', 'v2', '--yes']);
  assert.equal(active.code, 1);
  assert.match(active.stderr, /v2 is active.*cowctl rollback <version>/);
  assert.deepEqual(requests, [`GET ${workerPath}`]);
  state.activateOnDelete = true;
  const raced = await invoke(['versions', 'delete', 'v1', '--yes']);
  assert.equal(raced.code, 1);
  assert.match(raced.stderr, /DEPLOYMENT_REFUSED.*version is active/);
  assert.match(raced.stderr, /cowctl rollback <version>/);
  assert.deepEqual(state.versions, ['v1', 'v2', 'v3']);
});

for (const [args, confirmation] of [[['versions', 'delete', 'v1'], 'v1'], [['remove', '--versions'], 'app']]) {
  test(`${args.join(' ')} requires confirmation and accepts only the named target`, { timeout: 10000 }, async t => {
    const { requests, invoke } = await fixture(t);
    const noninteractive = await invoke(args);
    assert.equal(noninteractive.code, 1);
    assert.match(noninteractive.stderr, /pass --yes to confirm/);
    const declined = await invoke(args, 'no');
    assert.equal(declined.code, 1);
    assert.match(declined.stderr, /not deleted|not removed/);
    assert.ok(requests.every(request => request.startsWith('GET ')));
    const accepted = await invoke(args, confirmation);
    assert.equal(accepted.code, 0, accepted.stderr);
    assert.ok(requests.some(request => request.startsWith('DELETE ')));
  });
}

test('remove without --versions retains its existing one-request behavior', { timeout: 10000 }, async t => {
  const { state, requests, invoke } = await fixture(t);
  const result = await invoke(['remove', '--yes']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /its versions stay/);
  assert.deepEqual(requests, [`DELETE ${workerPath}`]);
  assert.deepEqual(state.versions, ['v1', 'v2', 'v3']);
});

test('remove --versions stops serving before deleting versions, and can be repeated after completion', { timeout: 10000 }, async t => {
  const { state, requests, invoke } = await fixture(t);
  const result = await invoke(['remove', '--versions', '--yes']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /removed; deleted 3 versions/);
  assert.deepEqual(requests, [`GET ${workerPath}`, `DELETE ${workerPath}`, `GET ${workerPath}`,
    ...['v1', 'v2', 'v3'].map(id => `DELETE ${workerPath}/versions/${id}`)]);
  assert.deepEqual(state.versions, []);
  requests.length = 0;
  const repeated = await invoke(['remove', '--versions', '--yes']);
  assert.equal(repeated.code, 0, repeated.stderr);
  assert.match(repeated.stdout, /deleted 0 versions/);
  assert.deepEqual(requests, [`GET ${workerPath}`]);
});

for (const loseReply of [false, true]) {
  test(`partial cleanup resumes from current state after ${loseReply ? 'a lost reply' : 'a storage refusal'}`, { timeout: 10000 }, async t => {
    const { state, requests, invoke } = await fixture(t);
    state.failVersion = 'v2';
    state.loseReply = loseReply;
    const failed = await invoke(['remove', '--versions', '--yes']);
    assert.equal(failed.code, 1);
    assert.match(failed.stdout, /deleted version v1/);
    assert.match(failed.stderr, /Not confirmed deleted: v2, v3/);
    assert.match(failed.stderr, /cowctl remove --versions --yes --tenant cleanup --worker app again to continue/);
    assert.equal(requests.at(-1), `DELETE ${workerPath}/versions/v2`);
    assert.deepEqual(state.versions, loseReply ? ['v3'] : ['v2', 'v3']);
    state.failVersion = null;
    requests.length = 0;
    const resumed = await invoke(['remove', '--versions', '--yes']);
    assert.equal(resumed.code, 0, resumed.stderr);
    assert.deepEqual(requests, [`GET ${workerPath}`,
      ...(loseReply ? ['v3'] : ['v2', 'v3']).map(id => `DELETE ${workerPath}/versions/${id}`)]);
    assert.deepEqual(state.versions, []);
  });
}

for (const failure of ['refuseRemoval', 'failStoppedRead']) {
  test(`${failure} stops before version cleanup`, { timeout: 10000 }, async t => {
    const { state, requests, invoke } = await fixture(t);
    state[failure] = true;
    const result = await invoke(['remove', '--versions', '--yes']);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /Version cleanup has not started/);
    assert.ok(!requests.some(request => request.includes('/versions/')));
    assert.deepEqual(state.versions, ['v1', 'v2', 'v3']);
  });
}

test('invalid version identifiers are rejected without a request, and help names both commands', { timeout: 10000 }, async t => {
  const { requests, invoke } = await fixture(t);
  for (const version of ['.', '..', 'bad/name', '']) {
    const result = await invoke(['versions', 'delete', version, '--yes']);
    assert.equal(result.code, 2);
    assert.match(result.stderr, /not a version name/);
  }
  assert.deepEqual(requests, []);
  const help = await invoke(['--help']);
  assert.equal(help.code, 0);
  assert.match(help.stdout, /versions delete <version> \[--yes\]/);
  assert.match(help.stdout, /remove \[--versions\] \[--yes\]/);
});
