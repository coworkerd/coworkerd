import assert from 'node:assert/strict';
import { eventually } from './cluster.mjs';

// A real Object starts an HTTP response, then exceeds an execution limit.
// Match the native receipt, execution record and one-shot [do] outcome by ID.
export async function startedLimitOutcome(cluster, loops) {
  const [node] = cluster.nodes;
  const cpuMax = (await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max'])).trim();
  const [quota, period] = cpuMax.split(/\s+/).map(Number);
  assert.ok(quota > 0 && period > 0 && quota === 2 * period, `two-CPU limit is active: ${cpuMax}`);
  console.log(JSON.stringify({ event: 'qualification-cpu-limit', quota, period }));
  const tenant = await cluster.tenant('started-limit-outcome');
  await cluster.deploy(tenant, 'stream', `
    import { DurableObject } from 'cloudflare:workers';
    export class Stream extends DurableObject {
      fetch(request) {
        const mode = new URL(request.url).pathname.split('/').pop();
        let first = true;
        return new Response(new ReadableStream({ async pull(controller) {
          if (first) {
            first = false;
            controller.enqueue(new TextEncoder().encode('started'));
            return;
          }
          await scheduler.wait(250);
          if (mode === 'memory') {
            const kept = [];
            while (true) kept.push(new Array(4096).fill(7));
          } else {
            let last;
            while (true) last = new Array(4096).fill(7);
          }
        } }), { status: 201 });
      }
    }
    export default { fetch(request, env) {
      const path = new URL(request.url).pathname;
      if (path.endsWith('/ready')) return new Response('ready');
      return env.OBJECT.getByName(path).fetch(request);
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'Stream' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Stream'] }],
  } });
  await cluster.api(`${tenant.path}/workers/stream`, {
    token: tenant.token, method: 'PATCH', body: { limits: { cpuMs: 1000 } },
  });
  const url = `${cluster.urls[node]}/${tenant.name}/stream`;
  await eventually('started-response fixture and CPU limit are ready', async () => {
    const reply = await fetch(url + '/ready', { signal: cluster.signal });
    assert.equal(await reply.text(), 'ready');
    const state = await cluster.state(node);
    const limits = state.tenants.tenants[tenant.name]?.workerLimits ?? [];
    assert.equal(limits.find(row => row.workerId === tenant.name + '/stream')?.applied?.cpuMs, 1000);
  });
  for (const [mode, code] of [['memory', 'MEMORY_LIMIT_EXCEEDED'], ['cpu', 'CPU_LIMIT_EXCEEDED']]) {
    const before = (await cluster.state(node)).executions.reduce((value, row) => Math.max(value, row.sequence), 0);
    const response = await fetch(url + '/' + mode, { headers: { connection: 'close' },
      signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
    assert.equal(response.status, 201, `${mode}: the native response must start before the limit`);
    const owner = loops ? Number(response.headers.get('x-coworkerd-forwarding-loop')) + 1 : 0;
    assert.ok(loops ? owner >= 1 && owner <= loops : owner === 0);
    const reader = response.body.getReader();
    assert.equal(new TextDecoder().decode((await reader.read()).value), 'started');
    await assert.rejects(async () => { while (!(await reader.read()).done) {} },
      `${mode}: the incomplete response must fail, not acquire a replacement status`);
    await eventually(`${mode}: started status and process limit code reach the execution outcome`, async () => {
      const state = await cluster.state(node);
      const rows = state.executions.filter(row => row.sequence > before && row.kind === 'durable' &&
        row.target === `${tenant.name}/stream@v1`);
      assert.equal(rows.length, 1, JSON.stringify(rows));
      const [row] = rows;
      assert.equal(row.openAttempts?.[0]?.nodeOwner, owner, JSON.stringify(row));
      assert.equal(row.openAttempts[0].outcome, 'prepared');
      assert.equal(row.httpStatus, 201);
      const logs = await cluster.compose(['logs', '--no-color', node]);
      const outcomes = logs.split('\n').flatMap(line => {
        const match = line.match(/\[do\] (\{.*\})/);
        return match ? [JSON.parse(match[1])] : [];
      }).filter(value => value.invocationId === row.invocationId);
      assert.equal(outcomes.length, 1, JSON.stringify(outcomes));
      assert.equal(outcomes[0].status, 201);
      assert.equal(outcomes[0].code, code);
      console.log(JSON.stringify({ event: 'started-limit-outcome', forwardingLoops: loops,
        invocationId: row.invocationId, owner, status: outcomes[0].status, code: outcomes[0].code }));
    });
  }
}
