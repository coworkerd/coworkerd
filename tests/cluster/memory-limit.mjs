import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';

import { eventually, json, request } from './cluster.mjs';

// The calls under test run in one ordinary or durable process of a single node, next to another tenant's
// Worker. Each must end with its limit's code while the process keeps serving the other tenant: the node never
// replaces the process to end a call.

const CPU_MS = 1000;

// A loop that keeps an array per iteration and calls no JavaScript function: it reaches the memory limit
// inside one turn.
const retaining = `
  const kept = [];
  while (true) kept.push(new Array(4096).fill(7));
`;

const bystanderSource = 'export default { fetch() { return new Response("bystander"); } };';

async function processOf(cluster, node, processClass) {
  const { processes } = await cluster.state(node);
  const matching = processes.entries.filter(entry => entry.processClass === processClass);
  assert.equal(matching.length, 1, `${node} must have exactly one ${processClass} process`);
  return matching[0];
}

// Deploys the other tenant's Worker and waits until both tenants' Workers answer.
async function prepare(cluster, tenant, path) {
  const [node] = cluster.nodes;
  const other = await cluster.tenant(`${tenant.name}-other`);
  await cluster.deploy(other, 'bystander', bystanderSource);
  const bystanderPath = `/${other.name}/bystander`;
  await eventually('both tenants answer', async () => {
    const state = await cluster.state(node);
    const status = await cluster.api('/v1/status');
    assert.equal(String(state.storage.appliedTenantsRevision), String(status.storage.tenantsRevision));
    assert.equal((await request(cluster.urls[node], path)).status, 200);
    assert.deepEqual(await request(cluster.urls[node], bystanderPath), { status: 200, text: 'bystander' });
  });
  return bystanderPath;
}

// Runs `path` while the other tenant's Worker is called every 100 ms. Returns the call's response and how
// long it took; every call of the other tenant must answer within two seconds.
async function callBeside(cluster, path, bystanderPath, processClass) {
  const [node] = cluster.nodes;
  const ingress = cluster.urls[node];
  const before = await processOf(cluster, node, processClass);
  let done = false;
  const probes = [];
  const probing = (async () => {
    while (!done) {
      const started = performance.now();
      const reply = await request(ingress, bystanderPath, { timeout: 2000 }).catch(error => ({ error }));
      probes.push({ reply, ms: performance.now() - started });
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  })();
  const started = performance.now();
  let response;
  try {
    response = await request(ingress, path, { timeout: 60000 });
  } finally {
    done = true;
    await probing;
  }
  const elapsedMs = performance.now() - started;
  const failed = probes.filter(({ reply }) => reply.error || reply.status !== 200 || reply.text !== 'bystander');
  assert.ok(probes.length > 0, 'the other tenant was called during the call');
  assert.deepEqual(failed.map(({ reply }) => reply.error?.message ?? `${reply.status} ${reply.text}`), [],
    'the other tenant answered throughout');
  const after = await processOf(cluster, node, processClass);
  assert.equal(after.pid, before.pid, `the ${processClass} process stayed`);
  assert.equal(after.generation, before.generation);
  assert.deepEqual(await request(ingress, bystanderPath), { status: 200, text: 'bystander' });
  return { response, elapsedMs, process: before };
}

// A Worker's retaining loop ends as MEMORY_LIMIT_EXCEEDED at the default memory limit.
export async function memoryLimitWorker(cluster) {
  const tenant = await cluster.tenant('memory-worker');
  await cluster.deploy(tenant, 'retain', `export default { fetch(request) {
    if (new URL(request.url).pathname.endsWith('/loop')) {${retaining}}
    return new Response('ready');
  } };`);
  const path = `/${tenant.name}/retain`;
  const bystander = await prepare(cluster, tenant, path);
  const { response } = await callBeside(cluster, `${path}/loop`, bystander, 'ordinary');
  assert.equal(json(response, 503, 'retaining loop in a Worker').code, 'MEMORY_LIMIT_EXCEEDED');
  assert.deepEqual(await request(cluster.urls[cluster.nodes[0]], path), { status: 200, text: 'ready' });
}

// The same loop in a Durable Object ends with the memory limit's reason; the object is constructed again for
// the next request.
export async function memoryLimitObject(cluster) {
  const tenant = await cluster.tenant('memory-object');
  await cluster.deploy(tenant, 'retain', `import { DurableObject } from 'cloudflare:workers';
    export class Retainer extends DurableObject {
      fetch(request) {
        if (new URL(request.url).pathname.endsWith('/loop')) {${retaining}}
        return new Response('ready');
      }
    }
    export default { fetch(request, env) { return env.RETAINERS.getByName('one').fetch(request); } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'RETAINERS', class_name: 'Retainer' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Retainer'] }],
  } });
  const path = `/${tenant.name}/retain`;
  const bystander = await prepare(cluster, tenant, path);
  const { response, process: original } = await callBeside(cluster, `${path}/loop`, bystander, 'durable');
  const body = json(response, 503, 'retaining loop in a Durable Object');
  // The caller's fetch() reports the object's failure; the limit's code is in the code or in the reason.
  assert.match(`${body.code} ${body.reason}`, /MEMORY_LIMIT_EXCEEDED/);
  // An open can reach the invalid copy before its next maintenance turn starts the reset.
  // Only an explicit undispatched refusal permits another attempt at the replacement copy.
  const [node] = cluster.nodes;
  const recoveryStarted = performance.now();
  const recoveryBy = recoveryStarted + 2000;
  let refusals = 0;
  for (;;) {
    const remaining = Math.ceil(recoveryBy - performance.now());
    assert.ok(remaining > 0, 'the object must answer within two seconds after the memory limit ends the call');
    const ready = await request(cluster.urls[node], path, { timeout: remaining });
    if (ready.status === 200) {
      assert.deepEqual(ready, { status: 200, text: 'ready' });
      break;
    }
    const refusal = json(ready, 503, 'open while the invalid copy is resetting');
    assert.equal(refusal.code, 'DO_UNAVAILABLE');
    assert.equal(refusal.dispatched, false);
    assert.equal(refusal.retryable, true);
    ++refusals;
    await delay(25);
  }
  console.log(`Durable memory recovery: ${refusals} refused opens, ${(performance.now() - recoveryStarted).toFixed(1)} ms`);
  const recovered = await processOf(cluster, node, 'durable');
  assert.equal(recovered.pid, original.pid, 'the memory reset kept the durable process');
  assert.equal(recovered.generation, original.generation);
}

// A resizable ArrayBuffer grown in place past the memory limit: its pages are charged as they are committed.
export async function memoryLimitResizable(cluster) {
  const tenant = await cluster.tenant('memory-resizable');
  await cluster.deploy(tenant, 'grow', `export default { fetch(request) {
    if (new URL(request.url).pathname.endsWith('/loop')) {
      const kept = new ArrayBuffer(0, { maxByteLength: 512 * 1024 * 1024 });
      for (let i = 1; i <= 512; i++) kept.resize(i * 1024 * 1024);
      return new Response(String(kept.byteLength));
    }
    return new Response('ready');
  } };`);
  const path = `/${tenant.name}/grow`;
  const bystander = await prepare(cluster, tenant, path);
  const { response } = await callBeside(cluster, `${path}/loop`, bystander, 'ordinary');
  assert.equal(json(response, 503, 'resizable growth in a Worker').code, 'MEMORY_LIMIT_EXCEEDED');
}

// Optimized loops end at a low CPU limit: a loop that allocates without keeping, a nest of loops with small
// constant iteration counts, and a loop with a small constant iteration count around a long builtin call.
// Each would run for tens of seconds or more without the limit.
export async function cpuLimitOptimizedLoops(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('cpu-loops');
  await cluster.deploy(tenant, 'loops', `
    let last;
    function allocating() {
      while (true) last = new Array(4096).fill(7);
    }
    function smallNest(lim) {
      let sum = 0;
      for (let i = 0; i < 4999; i++) {
        if (i > lim) break;
        for (let j = 0; j < 4999; j++) {
          if (j > lim) break;
          for (let k = 0; k < 4999; k++) {
            if (k > lim) break;
            sum = (sum + k) | 0;
          }
        }
      }
      return sum;
    }
    const scanned = new Array(1 << 22).fill(0);
    function smallCalls(lim) {
      let found = 0;
      for (let i = 0; i < 4999; i++) {
        if (i > lim) break;
        found += scanned.indexOf(1);
      }
      return found;
    }
    export default { fetch(request) {
      const form = new URL(request.url).pathname.split('/').pop();
      if (form === 'allocating') allocating();
      if (form === 'nest') {
        for (let round = 0; round < 1000; round++) smallNest(20);
        return new Response(String(smallNest(4998)));
      }
      if (form === 'calls') {
        for (let round = 0; round < 100; round++) smallCalls(2);
        return new Response(String(smallCalls(4998)));
      }
      return new Response('ready');
    } };
  `);
  await cluster.api(`${tenant.path}/workers/loops`, {
    token: tenant.token, method: 'PATCH', body: { limits: { cpuMs: CPU_MS } },
  });
  const path = `/${tenant.name}/loops`;
  const bystander = await prepare(cluster, tenant, path);
  await eventually('the CPU limit is applied', async () => {
    const state = await cluster.state(node);
    const limits = state.tenants.tenants[tenant.name]?.workerLimits ?? [];
    assert.equal(limits.find(row => row.workerId === tenant.name + '/loops')?.applied?.cpuMs, CPU_MS);
  });
  for (const form of ['allocating', 'nest', 'calls']) {
    const { response, elapsedMs } = await callBeside(cluster, `${path}/${form}`, bystander, 'ordinary');
    assert.equal(json(response, 503, `${form} loop`).code, 'CPU_LIMIT_EXCEEDED');
    // The limit counts CPU time; the call's wall time stays near it on an idle node.
    assert.ok(elapsedMs < CPU_MS + 9000, `${form} loop ended after ${Math.round(elapsedMs)} ms`);
  }
}
