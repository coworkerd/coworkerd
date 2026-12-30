import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const cliDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const cowctl = join(cliDir, 'bin', 'cowctl.mjs');

async function runCowctl(args, { cwd, token }) {
  const { stdout, stderr } = await exec(process.execPath, [cowctl, ...args], {
    cwd,
    env: { ...process.env, COWCTL_TOKEN: token },
    timeout: 10000,
  });
  return { stdout, stderr };
}

test('cowctl status and node list print summary ages and last known fields when reachable is false', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'cowctl-status-nodes-'));
  const progress = {
    coverage: 'loaded', tenants: 2, through: { '0123456789abcdef': '9007199254740993' },
    writersCut: false, pending: [], pendingCut: false,
  };
  const statusResponse = {
    apiserver: { version: { server: '0.7.0', source: 'test' }, instance: 'apiserver:1', startedAtUnixMs: 1700000000000 },
    caller: { admin: true },
    storage: { tenantsRevision: null, credentialsRevision: null, client: {} },
    nodes: [
      {
        nodeId: 'node-1', state: 'active', reachable: true, address: '10.0.0.1:8934', epoch: '1',
        lastHeartbeatAgeMs: 1200, summaryAgeMs: 4300,
        version: { server: '0.7.0' },
        storage: { appliedTenantsRevision: null },
        drain: { draining: false, phase: 'none' },
        deployment: { progress: { ...progress, workers: 0, digest: 'a'.repeat(64) } },
        processes: [{ processId: 'p0', processClass: 'ordinary', generation: 1, pid: 101, state: 'ready', restartCount: 3, rotationCount: 0 }],
      },
      {
        nodeId: 'node-2', state: 'active', reachable: false, address: '10.0.0.2:8934', epoch: '1',
        lastHeartbeatAgeMs: 28000, summaryAgeMs: 35000,
        problem: 'object store could not be read since 2026-12-11T04:15:00Z (HTTP 503)',
        version: { server: '0.7.0' },
        storage: { appliedTenantsRevision: null },
        drain: { draining: false, phase: 'none' },
        deployment: { progress: { ...progress, tenants: 1 } },
        processes: [{ processId: 'p0', processClass: 'ordinary', generation: 2, pid: 202, state: 'ready', restartCount: 2, rotationCount: 7 }],
      },
      {
        nodeId: 'node-3', state: 'active', reachable: false, address: '10.0.0.3:8934', epoch: '1',
        lastHeartbeatAgeMs: 1000, summaryAgeMs: null,
        problem: 'node summary is missing (members/node-3/0000000001.summary)',
      },
    ],
  };

  const nodesResponse = {
    nodes: [
      {
        ...statusResponse.nodes[0],
        configuration: { count: 2, quarantineProcesses: 1, cpuLimitMs: 30000, memoryLimitMiB: 256 },
        sandbox: { mode: 'off', active: false, reason: 'disabled' },
        rotation: {},
        suspects: null,
        usage: null,
        tenants: null,
      },
      {
        ...statusResponse.nodes[1],
        configuration: { count: 2, quarantineProcesses: 1, cpuLimitMs: 30000, memoryLimitMiB: 256 },
        sandbox: { mode: 'required', active: true, reason: 'ok' },
        rotation: {},
        suspects: [{ tenant: 'acme', workerId: 'acme/bad', expiresAtUnixMs: 1700000060000 }],
        usage: null,
        tenants: null,
      },
      statusResponse.nodes[2],
    ],
  };

  const server = createServer((req, res) => {
    const body = req.url === '/v1/status'
      ? JSON.stringify(statusResponse)
      : req.url === '/v1/nodes'
        ? JSON.stringify(nodesResponse)
        : JSON.stringify({ code: 'NOT_FOUND', reason: 'not found' });
    res.writeHead(req.url === '/v1/status' || req.url === '/v1/nodes' ? 200 : 404,
      { 'content-type': 'application/json' }).end(body);
  });

  t.after(async () => {
    await new Promise(done => { server.close(done); server.closeAllConnections(); });
    await rm(dir, { recursive: true, force: true });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  await writeFile(join(dir, 'cowctl.json'), JSON.stringify({
    controlPlane: `http://127.0.0.1:${server.address().port}`,
  }));

  const statusOut = (await runCowctl(['status'], { cwd: dir, token: 'admin-token' })).stdout;
  assert.doesNotMatch(statusOut, /revision/);
  assert.match(statusOut, /node-1\s+active\s+coworkerd 0\.7\.0\s+2 tenants tracked, 0 Worker entries \(summary 4\.3 s old\)/);
  assert.match(statusOut, /node-2\s+active\s+unreachable at 10\.0\.0\.2:8934: object store could not be read since 2026-12-11T04:15:00Z/);
  assert.match(statusOut, /last known \(summary 35 s old\): coworkerd 0\.7\.0\s+1 tenant tracked$/m);
  assert.match(statusOut, /p0 ready \(pid 202, generation 2\)/);
  assert.match(statusOut, /node-3\s+active\s+unreachable at 10\.0\.0\.3:8934: node summary is missing/);

  const raw = await runCowctl(['status', '--json'], { cwd: dir, token: 'admin-token' });
  assert.deepEqual(JSON.parse(raw.stdout), statusResponse);
  const nodeOut = (await runCowctl(['node', 'list'], { cwd: dir, token: 'admin-token' })).stdout;
  assert.match(nodeOut, /node-1\s+active\s+coworkerd 0\.7\.0.*\(summary 4\.3 s old\)/);
  assert.match(nodeOut, /suspects: unavailable/);
  assert.match(nodeOut, /generation 1 restarts 3/);
  assert.match(nodeOut, /generation 2 restarts 2/);
  assert.doesNotMatch(nodeOut, /rotations/);
  assert.match(nodeOut, /node-2\s+active\s+unreachable at 10\.0\.0\.2:8934: object store could not be read since 2026-12-11T04:15:00Z/);
  assert.match(nodeOut, /last known \(summary 35 s old\): coworkerd 0\.7\.0\s+2 processes \+ 1 quarantine/);
  assert.match(nodeOut, /suspect: tenant acme \(acme\/bad\)/);
  assert.match(nodeOut, /node-3\s+active\s+unreachable at 10\.0\.0\.3:8934: node summary is missing/);
});

test('restore follows the same destination and retains the confirmed source time', async t => {
  const cwd = await mkdtemp(join(tmpdir(), 'cowctl-restore-'));
  t.after(() => rm(cwd, { recursive: true, force: true }));
  const operationId = 'Restore-00000001';
  const point = { bookmark: 'source-bookmark', revision: '12' };
  const preview = { ...point, writtenAtUnixMs: '1730000000000' };
  const started = { known: true, operationId, namespaceId: 'a'.repeat(64), database: 'copy', phase: 'started', point };
  const completed = { ...started, phase: 'completed', revision: '30', change: { writer: 'd'.repeat(16), sequence: '8' } };
  let progress = completed;
  let posts = 0;
  const server = createServer((req, res) => {
    res.setHeader('content-type', 'application/json');
    if (req.url.endsWith('/info?bookmark=source-bookmark')) return res.end(JSON.stringify({ point: preview }));
    if (req.method === 'POST' && req.url.endsWith('/time-travel/restore')) {
      ++posts;
      return res.end(JSON.stringify(started));
    }
    assert.equal(req.url, '/v1/tenants/customer/database-restores/' + operationId);
    res.end(JSON.stringify(progress));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const controlPlane = `http://127.0.0.1:${server.address().port}`;
  await writeFile(join(cwd, 'cowctl.json'), JSON.stringify({ controlPlane, tenant: 'customer' }));
  const restore = () => exec(process.execPath, [cowctl, 'd1', 'time-travel', 'restore', 'books',
    '--to', 'copy', '--yes', '--json', '--operation-id', operationId, '--bookmark', point.bookmark],
  { cwd, env: { ...process.env, HOME: cwd, COWCTL_TOKEN: 'fixture' }, timeout: 10000 });
  const answer = JSON.parse((await restore()).stdout);
  assert.deepEqual(answer.point, preview);
  assert.deepEqual(answer.change, completed.change);
  progress = { ...completed, namespaceId: 'b'.repeat(64) };
  await assert.rejects(restore(), /restore no longer matches/);
  progress = { known: false };
  await assert.rejects(restore(), /restore no longer matches/);
  assert.equal(posts, 3, 'a released reservation must not trigger another POST');
});

test('a deployment wait observes one tenant and one exact writer position', async t => {
  const cwd = await mkdtemp(join(tmpdir(), 'cowctl-wait-'));
  const change = { writer: '0123456789abcdef', sequence: '9007199254740993' };
  const tenant = '/v1/tenants/shop';
  const base = tenant + '/workers/app';
  const query = tenant + '/deployment?writer=' + change.writer + '&sequence=' + change.sequence;
  const calls = [];
  const answers = [];
  let position = change, unchanged = false;
  const server = createServer((req, res) => {
    calls.push([req.method, req.url]);
    req.resume();
    const reply = body => res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(body));
    if (req.url === base) return reply({ activeVersion: 'v2', routes: ['/'] });
    if (req.url === query) {
      const next = answers.shift();
      if (next === 'hold') {
        res.writeHead(200, { 'content-type': 'application/json' });
        return res.write('{"complete":');
      }
      if (next === 'unavailable') return res.writeHead(503).end();
      return reply(next ?? { confirmed: 3, unconfirmed: 0, complete: true });
    }
    if (req.url.endsWith('/query')) return reply({ ok: true });
    return reply({ change: position, unchanged, revision: 17, tenantIndexRevision: '9999999999999999999',
      database: { namespaceId: 'e'.repeat(64), status: 'active' }, created: true, bytes: 4 });
  });
  t.after(async () => {
    await new Promise(done => { server.close(done); server.closeAllConnections(); });
    await rm(cwd, { recursive: true, force: true });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  await writeFile(join(cwd, 'cowctl.json'), JSON.stringify({
    controlPlane: 'http://127.0.0.1:' + server.address().port, tenant: 'shop', worker: 'app',
  }));
  await writeFile(join(cwd, 'value'), 'test');
  const invoke = args => runCowctl(args, { cwd, token: 'test' });
  const rollback = ['rollback', 'v1'];
  const write = [['GET', base], ['POST', base + '/versions/v1:activate']];
  answers.push('unavailable', { confirmed: 0, unconfirmed: 0, complete: true },
    { confirmed: 3, unconfirmed: 0, complete: false },
    { confirmed: 2, unconfirmed: 1, complete: true },
    { confirmed: 2, unconfirmed: 1, complete: false });
  const result = await invoke(rollback);
  assert.match(result.stdout, /confirmed by 3 nodes \(writer 0123456789abcdef, sequence 9007199254740993\)/);
  assert.deepEqual(calls.splice(0), [...write, ...Array(6).fill(['GET', query])]);

  await invoke([...rollback, '--no-wait']);
  assert.deepEqual(calls.splice(0), write);
  for (const bad of [undefined, { ...change, writer: '0123456789ABCDEf' },
    ...[0, 7, '0', '01', '1&writer=x', '18446744073709551616'].map(sequence => ({ ...change, sequence }))]) {
    position = bad;
    const output = await invoke(rollback);
    assert.match(output.stdout, /deployment unconfirmed/);
    assert.deepEqual(calls.splice(0), write);
  }
  // Repairing a notice leaves the active pointer unchanged. Its new
  // writer position still needs confirmation.
  unchanged = true;
  position = change;
  const repair = await invoke(rollback);
  assert.match(repair.stdout, /already the active version/);
  assert.match(repair.stdout, /confirmed by 3 nodes/);
  assert.deepEqual(calls.splice(0), [...write, ['GET', query]]);
  await invoke([...rollback, '--no-wait']);
  assert.deepEqual(calls.splice(0), write);
  position = null;
  const noop = await invoke(rollback);
  assert.doesNotMatch(noop.stdout, /confirmed/);
  assert.deepEqual(calls.splice(0), write);
  position = change;
  unchanged = false;
  await invoke(['secret', 'put', 'VALUE', '--from-file', 'value']);
  assert.deepEqual(calls.splice(0), [['PUT', base + '/secrets/VALUE'], ['GET', query]]);

  for (const op of ['create', 'delete']) {
    const path = tenant + '/databases/demo';
    const output = await invoke(['d1', op, 'demo', '--json', ...(op === 'delete' ? ['--yes'] : [])]);
    assert.deepEqual(JSON.parse(output.stdout).change, change);
    assert.equal(output.stderr, '');
    assert.deepEqual(calls.splice(0), op === 'create' ?
      [['POST', path], ['GET', query], ['POST', path + '/query']] : [['DELETE', path], ['GET', query]]);
  }

  // Hold the body beyond the wait. One deadline covers every poll and
  // the last completed observation survives the interrupted read.
  answers.push({ confirmed: 1, unconfirmed: 2, complete: false,
    confirmedNodes: ['ready'], unconfirmedNodes: ['cold', 'slow'] }, 'hold');
  const start = performance.now();
  const timeout = await exec(process.execPath, [cowctl, ...rollback], {
    cwd, env: { ...process.env, COWCTL_TOKEN: 'test' }, timeout: 22000,
  });
  assert.ok(performance.now() - start >= 14900);
  assert.match(timeout.stdout, /unconfirmed after 15 s .*change is made.*2 nodes unconfirmed .*cold.*slow/);
  assert.deepEqual(calls, [...write, ['GET', query], ['GET', query]]);
});

test('deploy waits for the upload receipt only when activating with a wait', { timeout: 60000 }, async t => {
  const cwd = await mkdtemp(join(tmpdir(), 'cowctl-upload-'));
  const change = { writer: '0123456789abcdef', sequence: '9007199254740993' };
  const tenant = '/v1/tenants/shop';
  const worker = tenant + '/workers/app';
  const calls = [];
  const server = createServer((req, res) => {
    calls.push([req.method, req.url]);
    req.resume();
    req.once('end', () => {
      const send = body => res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(body));
      if (req.url === worker) return send({ versions: [] });
      if (req.method === 'PUT') {
        const activated = req.url.endsWith('?activate=true');
        return send({ tenant: 'shop', worker: 'app', workerId: 'shop/app', versionId: 'v1', activated,
          files: 2, revision: '7', change, record: { revision: '7', trial: { enabled: activated } } });
      }
      return send({ confirmed: 1, unconfirmed: 0, complete: true });
    });
  });
  t.after(async () => {
    await new Promise(done => { server.close(done); server.closeAllConnections(); });
    await rm(cwd, { recursive: true, force: true });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  await writeFile(join(cwd, 'cowctl.json'), JSON.stringify({
    controlPlane: 'http://127.0.0.1:' + server.address().port, tenant: 'shop',
  }));
  await writeFile(join(cwd, 'wrangler.json'), JSON.stringify({
    name: 'app', main: 'index.js', compatibility_date: '2026-10-01',
  }));
  await writeFile(join(cwd, 'index.js'), 'export default { fetch: () => new Response("ready") };');
  const deploy = (...flags) => exec(process.execPath, [cowctl, 'deploy', '--version', 'v1', ...flags], {
    cwd, signal: t.signal, env: { ...process.env, COWCTL_TOKEN: 'test', WRANGLER_SEND_METRICS: 'false' },
  });
  const upload = worker + '/versions/v1';
  const activate = [['GET', worker], ['PUT', upload + '?activate=true']];
  const result = await deploy();
  assert.match(result.stdout, /confirmed by 1 node \(writer 0123456789abcdef, sequence 9007199254740993\)/);
  assert.deepEqual(calls.splice(0), [...activate,
    ['GET', tenant + '/deployment?writer=' + change.writer + '&sequence=' + change.sequence]]);
  for (const flag of ['--no-wait', '--no-activate']) {
    const { stdout } = await deploy(flag);
    assert.doesNotMatch(stdout, /confirmed/);
    if (flag === '--no-wait') assert.match(stdout, /^  published \(writer 0123456789abcdef, sequence 9007199254740993\)$/m);
    else assert.doesNotMatch(stdout, /published/);
    assert.deepEqual(calls.splice(0), flag === '--no-wait' ? activate : [['GET', worker], ['PUT', upload]]);
  }
});
