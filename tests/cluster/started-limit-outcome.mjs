import assert from 'node:assert/strict';
import { eventually } from './cluster.mjs';

// Compare an Object reached through a Worker with a Worker that has no bindings.
// Only the execution that exceeded the limit should report it.
export async function startedLimitOutcome(cluster) {
  const [node] = cluster.nodes;
  const cpuMax = (await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max'])).trim();
  const [quota, period] = cpuMax.split(/\s+/).map(Number);
  assert.ok(quota > 0 && period > 0 && quota === 2 * period, `two-CPU limit is active: ${cpuMax}`);
  console.log(JSON.stringify({ event: 'qualification-cpu-limit', quota, period }));
  const tenant = await cluster.tenant('started-limit-outcome');
  const stream = `
    function stream(request) {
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
  `;
  await cluster.deploy(tenant, 'stream', `
    import { DurableObject } from 'cloudflare:workers';
    ${stream}
    export class Stream extends DurableObject {
      fetch(request) { return stream(request); }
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
  await checkLimits(cluster, node, tenant, 'stream', 'durable');
  await cluster.deploy(tenant, 'plain', `
    ${stream}
    export default { fetch(request) {
      if (new URL(request.url).pathname.endsWith('/ready')) return new Response('ready');
      return stream(request);
    } };
  `);
  await checkLimits(cluster, node, tenant, 'plain', 'ingress');
}

async function checkLimits(cluster, node, tenant, name, kind) {
  const workerId = `${tenant.name}/${name}`;
  await cluster.api(`${tenant.path}/workers/${name}`, {
    token: tenant.token, method: 'PATCH', body: { limits: { cpuMs: 1000 } },
  });
  const url = `${cluster.urls[node]}/${workerId}`;
  await eventually('started-response fixture and CPU limit are ready', async () => {
    const reply = await fetch(url + '/ready', { signal: cluster.signal });
    assert.equal(await reply.text(), 'ready');
    const state = await cluster.state(node);
    const limits = state.tenants.tenants[tenant.name]?.workerLimits ?? [];
    assert.equal(limits.find(row => row.workerId === workerId)?.applied?.cpuMs, 1000);
  });
  for (const [mode, code] of [['memory', 'MEMORY_LIMIT_EXCEEDED'], ['cpu', 'CPU_LIMIT_EXCEEDED']]) {
    const before = (await cluster.state(node)).executions.reduce((value, row) => Math.max(value, row.sequence), 0);
    const response = await fetch(url + '/' + mode, { headers: { connection: 'close' },
      signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
    assert.equal(response.status, 201, `${mode}: the native response must start before the limit`);
    const loop = response.headers.get('x-coworkerd-forwarding-loop');
    assert.match(loop ?? '', /^[01]$/);
    const owner = Number(loop) + 1;
    const reader = response.body.getReader();
    assert.equal(new TextDecoder().decode((await reader.read()).value), 'started');
    await assert.rejects(async () => { while (!(await reader.read()).done) {} },
      `${mode}: the incomplete response must fail, not acquire a replacement status`);
    await eventually(`${mode}: started status and process limit code reach the execution outcome`, async () => {
      const state = await cluster.state(node);
      const rows = state.executions.filter(row => row.sequence > before && row.target === `${workerId}@v1`);
      assert.deepEqual(rows.map(row => row.kind), kind === 'durable' ? ['ingress', 'durable'] : ['ingress']);
      const row = rows.at(-1);
      assert.equal(row.openAttempts?.[0]?.nodeOwner, owner, JSON.stringify(row));
      assert.equal(row.openAttempts[0].outcome, 'prepared');
      assert.equal(row.httpStatus, 201);
      const logs = await cluster.compose(['logs', '--no-color', node]);
      assert.doesNotMatch(logs, /unhandled exception in HTTP server.*(CPU|MEMORY)_LIMIT_EXCEEDED/);
      const outcomes = logs.split('\n').flatMap(line => {
        const match = line.match(/\[(do|worker-limit)\] (\{.*\})/);
        return match ? [{ tag: match[1], ...JSON.parse(match[2]) }] : [];
      }).filter(value => rows.some(r => r.invocationId === value.invocationId));
      assert.equal(outcomes.length, 1, JSON.stringify(outcomes));
      const [outcome] = outcomes;
      assert.equal(outcome.tag, kind === 'durable' ? 'do' : 'worker-limit');
      assert.equal(outcome.invocationId, row.invocationId);
      assert.equal(outcome.workerId, workerId);
      assert.equal(outcome.versionId, 'v1');
      assert.equal(outcome.status, 201);
      assert.equal(outcome.code, code);
      console.log(JSON.stringify({ event: 'started-limit-outcome', forwardingLoops: 2,
        kind, workerId, invocationId: row.invocationId, owner, status: outcome.status, code: outcome.code }));
    });
  }
}
