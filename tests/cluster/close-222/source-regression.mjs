import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Cluster, eventually } from '../cluster.mjs';
import { localWebSocketClose } from '../local-websocket-close.mjs';

const [kernel, arm] = process.argv.slice(2);
assert.ok(['stock-delay', 'candidate-delay', 'never'].includes(arm));
const directory = await mkdtemp(join(tmpdir(), 'coworkerd-close-source-'));
const cluster = new Cluster(directory, resolve(kernel), AbortSignal.timeout(180_000), {
  singleNode: true,
  configureNode: () => ({
    ingressPlacement: true, processPool: { count: 1 }, durableObjects: { processes: 0, peers: 0 },
  }),
  nodeEnvironment: () => ({ COWORKERD_TIMING: '1' }),
});
const [node] = cluster.nodes;
const proxy = 'close-222-source-' + randomUUID();
const proxyFile = fileURLToPath(new URL('./source-proxy.cjs', import.meta.url));
const proxyLogs = () => cluster.command('docker', ['logs', proxy], { cleanup: true });
const proxyRows = async () => (await proxyLogs()).split('\n').filter(line => line.startsWith('{')).map(JSON.parse);
let proxied = false;

async function delayRegression() {
  if (arm === 'candidate-delay') {
    await localWebSocketClose(cluster);
    const handoffs = (await proxyRows()).filter(row => row.event === 'handoff' && row.workerId === 'socket-close/socket');
    assert.equal(handoffs.length, 2);
    assert.equal(new Set(handoffs.map(row => row.invocationId)).size, 2);
    for (const row of handoffs) assert.ok(row.atUnixMs - row.receivedAtUnixMs >= 290, JSON.stringify(row));
    return;
  }
  await assert.rejects(localWebSocketClose(cluster), /the tenant log includes the worker-first close-signal .* within 30000 ms/);
  const row = (await proxyRows()).find(row => row.event === 'client-gone-before-handoff');
  assert.equal(row?.workerId, 'socket-close/socket');
  assert.ok(row.invocationId);
  assert.equal((await cluster.state(node)).tenantLogPosts.posts, 0);
}

async function unresponsiveLog() {
  const tenant = await cluster.tenant('log-drain-222');
  const workerId = tenant.name + '/worker';
  const path = cluster.urls[node] + '/' + workerId;
  await cluster.deploy(tenant, 'worker', `export default { fetch(request, env, ctx) {
    const mode = new URL(request.url).pathname.split('/').at(-1);
    if (mode === 'ready') return new Response('ready');
    const id = request.cf.invocationId;
    console.log('held-log:' + mode + ':' + id);
    if (mode === 'cancel') {
      ctx.waitUntil((async () => {
        await scheduler.wait(2000);
        for (;;) {}
      })());
    }
    return new Response('done', { headers: { 'x-log-invocation': id } });
  } };`);
  await cluster.api(`${tenant.path}/workers/worker`, {
    token: tenant.token, method: 'PATCH', body: { limits: { cpuMs: 100 } },
  });
  await eventually('the log drain Worker is ready', async () => {
    const status = await cluster.api('/v1/status');
    const state = await cluster.state(node);
    assert.equal(String(state.storage.appliedTenantsRevision), String(status.storage.tenantsRevision));
    const response = await fetch(path + '/ready', { signal: AbortSignal.timeout(5000) });
    assert.equal(response.status, 200);
    assert.equal(await response.text(), 'ready');
  });

  const processState = async () => {
    const { processes } = await cluster.state(node);
    const process = processes.entries.find(row => row.processId === 'p0');
    assert.ok(process?.pid > 1);
    return process;
  };
  for (const mode of ['bounded', 'cancel']) {
    const before = await processState();
    const response = await fetch(path + '/' + mode, { signal: AbortSignal.timeout(5000) });
    assert.equal(response.status, 200);
    assert.equal(await response.text(), 'done');
    const invocationId = response.headers.get('x-log-invocation');
    assert.ok(invocationId);
    const observed = type => eventually(`${mode} POST recorded ${type}`, async () => {
      const row = (await proxyRows()).find(entry => entry.event === type &&
        entry.invocationId === invocationId && entry.workerId === workerId);
      assert.ok(row);
      return row;
    }, { timeout: type === 'held' ? 5000 : mode === 'bounded' ? 36000 : 8000, interval: 150 });
    const held = await observed('held');
    if (mode === 'bounded') {
      await eventually('the ordinary context remains active while delivery is pending', async () => {
        const process = await processState();
        const resident = process.lifecycle?.residentWorkers.find(row => row.workerId === workerId);
        assert.ok(resident?.active > 0);
      }, { timeout: 4000, interval: 100 });
    }
    const closed = await observed('client-close');
    const elapsedMs = closed.atUnixMs - held.atUnixMs;
    if (mode === 'bounded') {
      assert.ok(elapsedMs >= 25_000 && elapsedMs <= 35_000, `response drain closed at ${elapsedMs} ms`);
    } else {
      assert.ok(elapsedMs >= 1000 && elapsedMs < 8000, `CPU cancellation closed at ${elapsedMs} ms`);
    }
    await eventually(`${mode} returned the context on the same process generation`, async () => {
      const process = await processState();
      assert.equal(process.generation, before.generation);
      assert.equal(process.pid, before.pid);
      assert.equal(process.lifecycle?.residentWorkers.find(row => row.workerId === workerId)?.active ?? 0, 0);
      assert.equal(process.cpuTerminatedRequests, before.cpuTerminatedRequests + Number(mode === 'cancel'));
    }, { timeout: 5000, interval: 100 });
    assert.equal((await cluster.state(node)).tenantLogPosts.posts, 0);
    console.log(JSON.stringify({ mode, invocationId, processGeneration: before.generation, elapsedMs, result: 'pass' }));
  }
  const response = await fetch(path + '/ready', { signal: AbortSignal.timeout(5000) });
  assert.equal(response.status, 200);
  assert.equal(await response.text(), 'ready');
}

try {
  await cluster.start();
  await cluster.command('docker', ['run', '-d', '--name', proxy, '--network', 'none', '--user', '10001:10001',
    '--mount', `type=volume,source=${cluster.project}_${node}-data,target=/var/lib/coworkerd`,
    '--mount', `type=bind,source=${proxyFile},target=/opt/source-proxy.cjs,readonly`,
    'node:22-trixie', 'node', '/opt/source-proxy.cjs', '/var/lib/coworkerd/run/source.sock',
    arm === 'never' ? 'never' : 'delay']);
  proxied = true;
  await eventually('the fixture source proxy is listening', async () => {
    assert.match(await proxyLogs(), /ready/);
  }, { timeout: 5000 });
  if (arm === 'never') await unresponsiveLog();
  else await delayRegression();
  console.log('PASS ' + arm);
} catch (failure) {
  console.error(failure.stack);
  await cluster.diagnostics('websocket-local-close-source-' + arm, failure);
  process.exitCode = 1;
} finally {
  try {
    if (proxied) {
      try {
        console.log('Source delay proxy:', await proxyLogs());
      } finally {
        await cluster.command('docker', ['rm', '-f', proxy], { cleanup: true });
      }
    }
  } finally {
    await cluster.close();
  }
}
