import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { eventually } from './cluster.mjs';

const workerSource = `export default { fetch(request, env, ctx) {
  const mode = new URL(request.url).pathname.split('/').at(-1);
  if (mode === 'ready') return new Response('ready');
  const id = request.cf.invocationId;
  ctx.waitUntil((async () => {
    await scheduler.wait(75);
    console.log('delivery:' + mode + ':' + id);
    // The CPU limit ends this invocation while its line is still queued.
    if (mode === 'cancel') for (;;) {}
  })());
  return new Response('done', { headers: { 'x-log-invocation': id } });
} };`;

export async function tenantLogDelivery(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('tenant-log-delivery');
  const workerId = tenant.name + '/worker';
  const path = cluster.urls[node] + '/' + workerId;
  const fetchMode = mode => fetch(path + '/' + mode, { signal: AbortSignal.timeout(5000) });
  const logs = () => cluster.api(`${tenant.path}/workers/worker/logs`, { token: tenant.token });
  const ready = async () => {
    const response = await fetchMode('ready');
    assert.equal(response.status, 200);
    assert.equal(await response.text(), 'ready');
  };

  await cluster.deploy(tenant, 'worker', workerSource);
  await cluster.api(`${tenant.path}/workers/worker`, {
    token: tenant.token, method: 'PATCH', body: { limits: { cpuMs: 100 } },
  });
  await eventually('the log delivery Worker has applied its CPU limit', async () => {
    const status = await cluster.api('/v1/status');
    const state = await cluster.state(node);
    assert.equal(String(state.storage.appliedTenantsRevision), String(status.storage.tenantsRevision));
    await ready();
  });

  // Intercept only this Worker's log POSTs inside the disposable test cluster.
  const proxy = cluster.project + '-log-source';
  const proxyFile = fileURLToPath(new URL('./tenant-log-source-proxy.cjs', import.meta.url));
  const proxyLogs = () => cluster.command('docker', ['logs', proxy], { cleanup: true });
  const proxyRows = async () => (await proxyLogs()).split('\n').filter(line => line.startsWith('{')).map(JSON.parse);
  const processState = async () => {
    const { processes } = await cluster.state(node);
    const process = processes.entries.find(row => row.processId === 'p0');
    assert.ok(process?.pid > 1);
    return process;
  };
  const residentWorker = process => process.lifecycle?.residentWorkers?.find(row => row.workerId === workerId);

  await cluster.command('docker', ['run', '-d', '--name', proxy, '--network', 'none', '--user', '10001:10001',
    '--mount', `type=volume,source=${cluster.project}_${node}-data,target=/var/lib/coworkerd`,
    '--mount', `type=bind,source=${proxyFile},target=/opt/tenant-log-source-proxy.cjs,readonly`,
    'node:22-trixie', 'node', '/opt/tenant-log-source-proxy.cjs', '/var/lib/coworkerd/run/source.sock', workerId]);
  try {
    await eventually('the tenant log source proxy is ready', async () => {
      assert.match(await proxyLogs(), /^ready$/m);
    }, { timeout: 5000 });
    for (const mode of ['delayed', 'stalled', 'cancel']) {
      const before = await processState();
      const response = await fetchMode(mode);
      assert.equal(response.status, 200);
      assert.equal(await response.text(), 'done');
      const invocationId = response.headers.get('x-log-invocation');
      assert.ok(invocationId);
      const marker = `delivery:${mode}:${invocationId}`;
      const observe = (event, timeout) => eventually(`${mode} log POST ${event} for ${invocationId}`, async () => {
        const row = (await proxyRows()).find(row => row.event === event && row.invocationId === invocationId);
        assert.ok(row);
        return row;
      }, { timeout, interval: 150 });
      const held = await observe('held', 5000);
      if (mode === 'delayed') {
        const forwarded = await observe('forwarded', 5000);
        const elapsedMs = forwarded.atMs - held.atMs;
        assert.ok(elapsedMs >= 290, `log POST forwarded after ${elapsedMs} ms`);
        await eventually('the delayed log becomes visible to the tenant', async () => {
          const reply = await logs();
          const rows = reply.lines.filter(row => row.message === marker);
          assert.equal(rows.length, 1);
          assert.equal(rows[0].nodeId, node);
          assert.equal(rows[0].processId, before.processId);
          assert.equal(rows[0].workerId, workerId);
          assert.equal(rows[0].versionId, 'v1');
        });
        console.log(`Delayed tenant log ${invocationId} arrived after ${elapsedMs.toFixed(0)} ms at the proxy`);
        continue;
      }

      if (mode === 'cancel') {
        // The node answers this post only after the CPU limit has ended the invocation.
        await eventually('the CPU limit ends the invocation while its log POST is held', async () => {
          const process = await processState();
          assert.equal(process.generation, before.generation);
          assert.equal(process.pid, before.pid);
          assert.equal(process.cpuTerminatedRequests, before.cpuTerminatedRequests + 1);
          assert.equal(residentWorker(process)?.active ?? 0, 0);
        }, { timeout: 3000, interval: 100 });
        await cluster.command('docker', ['kill', '--signal', 'SIGUSR2', proxy]);
        await observe('forwarded', 3000);
        await eventually('the line written before the CPU limit becomes visible to the tenant', async () => {
          const reply = await logs();
          const rows = reply.lines.filter(row => row.message === marker);
          assert.equal(rows.length, 1);
          assert.equal(rows[0].processId, before.processId);
          assert.equal(rows[0].workerId, workerId);
        });
        console.log(`Tenant log ${invocationId} arrived after the CPU limit ended its invocation`);
        continue;
      }

      // A stalled log endpoint holds neither the invocation's context nor its process: the
      // runtime returns the context at once and drops the line when its post times out.
      await eventually('the context returns while the log POST is still held', async () => {
        assert.equal(residentWorker(await processState())?.active ?? 0, 0);
        const rows = await proxyRows();
        assert.ok(!rows.some(row => row.event === 'closed' && row.invocationId === invocationId));
      }, { timeout: 3000, interval: 100 });
      const closed = await observe('closed', 8000);
      const elapsedMs = closed.atMs - held.atMs;
      assert.ok(elapsedMs >= 3000 && elapsedMs < 8000, `stalled log POST closed at ${elapsedMs} ms`);
      await eventually('the stalled post leaves the same process generation', async () => {
        const process = await processState();
        assert.equal(process.generation, before.generation);
        assert.equal(process.pid, before.pid);
        assert.equal(residentWorker(process)?.active ?? 0, 0);
        assert.equal(process.cpuTerminatedRequests, before.cpuTerminatedRequests);
      }, { timeout: 5000, interval: 100 });
      assert.ok(!(await logs()).lines.some(row => row.message === marker));
      console.log(`Stalled tenant log ${invocationId} closed after ${elapsedMs.toFixed(0)} ms`);
    }
    await ready();
  } finally {
    try {
      console.log(await proxyLogs());
    } finally {
      await cluster.command('docker', ['rm', '-f', proxy], { cleanup: true });
    }
  }
}
