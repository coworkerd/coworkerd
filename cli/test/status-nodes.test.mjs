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
  const statusResponse = {
    apiserver: { version: { server: '0.6.4', source: 'test' }, instance: 'apiserver:1', startedAtUnixMs: 1700000000000 },
    caller: { admin: true },
    storage: { tenantsRevision: '12', credentialsRevision: '3', client: {} },
    nodes: [
      {
        nodeId: 'node-1', state: 'active', reachable: true, address: '10.0.0.1:8934', epoch: '1',
        lastHeartbeatAgeMs: 1200, summaryAgeMs: 4300,
        version: { server: '0.6.4' },
        storage: { appliedTenantsRevision: '12' },
        drain: { draining: false, phase: 'none' },
        deployment: { revision: '12', workerCount: 3, validWorkerCount: 3 },
        processes: [{ processId: 'p0', processClass: 'ordinary', generation: 1, pid: 101, state: 'ready', rotationCount: 0 }],
      },
      {
        nodeId: 'node-2', state: 'active', reachable: false, address: '10.0.0.2:8934', epoch: '1',
        lastHeartbeatAgeMs: 28000, summaryAgeMs: 35000,
        problem: 'object store could not be read since 2026-12-11T04:15:00Z (HTTP 503)',
        version: { server: '0.6.4' },
        storage: { appliedTenantsRevision: '11' },
        drain: { draining: false, phase: 'none' },
        deployment: { revision: '11', workerCount: 2, validWorkerCount: 2 },
        processes: [{ processId: 'p0', processClass: 'ordinary', generation: 2, pid: 202, state: 'ready', rotationCount: 1 }],
      },
      {
        nodeId: 'node-3', state: 'active', reachable: false, address: '10.0.0.3:8934', epoch: '1',
        lastHeartbeatAgeMs: 1000, summaryAgeMs: null,
        problem: 'node summary is missing (members/node-3/00000000000000000001.summary)',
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
  assert.match(statusOut, /node-1\s+active\s+coworkerd 0\.6\.4\s+3\/3 Workers valid at revision 12 \(summary 4\.3 s old\)/);
  assert.match(statusOut, /node-2\s+active\s+unreachable at 10\.0\.0\.2:8934: object store could not be read since 2026-12-11T04:15:00Z/);
  assert.match(statusOut, /last known \(summary 35 s old\): coworkerd 0\.6\.4\s+2\/2 Workers valid at revision 11/);
  assert.match(statusOut, /p0 ready \(pid 202, generation 2\)/);
  assert.match(statusOut, /node-3\s+active\s+unreachable at 10\.0\.0\.3:8934: node summary is missing/);

  const nodeOut = (await runCowctl(['node', 'list'], { cwd: dir, token: 'admin-token' })).stdout;
  assert.match(nodeOut, /node-1\s+active\s+coworkerd 0\.6\.4.*\(summary 4\.3 s old\)/);
  assert.match(nodeOut, /suspects: unavailable/);
  assert.match(nodeOut, /node-2\s+active\s+unreachable at 10\.0\.0\.2:8934: object store could not be read since 2026-12-11T04:15:00Z/);
  assert.match(nodeOut, /last known \(summary 35 s old\): coworkerd 0\.6\.4\s+2 processes \+ 1 quarantine/);
  assert.match(nodeOut, /suspect: tenant acme \(acme\/bad\)/);
  assert.match(nodeOut, /node-3\s+active\s+unreachable at 10\.0\.0\.3:8934: node summary is missing/);
});
