import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { Cluster, waitForDurableMembership, request, json } from '../cluster.mjs';
import { place } from '../faults/takeover-live.mjs';
import { checkContents, count, expected, passes } from './check.mjs';

const [kernel, history, output] = process.argv.slice(2);
assert.ok(kernel && history && output, 'run.mjs <kernel> <history.bin> <new evidence.json>');
const dir = await mkdtemp(join(tmpdir(), 'u4-rpc-'));
const overlay = join(dir, 'u4.json');
const bind = (source, target) => ({ type: 'bind', source, target, read_only: true, bind: { create_host_path: false } });
const needs = { depends_on: { 'u4-relay': { condition: 'service_started' } } };
await writeFile(overlay, JSON.stringify({ services: {
  'u4-relay': {
    image: 'node:22-trixie', user: '10001:10001', networks: ['backend'],
    depends_on: { init: { condition: 'service_completed_successfully' } },
    command: ['node', '/cluster/u4-rpc/relay.mjs'],
    volumes: [bind(resolve(import.meta.dirname, '..'), '/cluster'), bind(resolve(history), '/history.bin'),
      { type: 'volume', source: 'secrets', target: '/store', read_only: true, volume: { subpath: 'nodes/node-1' } }],
  },
  'node-1': needs, 'node-2': needs, 'node-3': needs,
} }));
const cluster = new Cluster(dir, resolve(kernel), AbortSignal.timeout(600000), {
  composeOverlay: overlay,
  configureNode: () => ({ storage: { endpoint: 'http://u4-relay:8335',
    credentialsFile: '/var/lib/coworkerd-secrets/server.json' }, durableObjects: { processes: 1 } }),
});
const store = (...args) => cluster.compose(['exec', '-T', 'u4-relay', 'node', '/cluster/u4-rpc/store.mjs', ...args],
  { timeout: 120000, maxBuffer: 8 << 20 });
const evidence = { delayMs: 18, maxAttempts: 4, deadlineMs: 180000, attempts: [], token: randomUUID() };
async function durable(node) {
  const { processes, membership } = await cluster.state(node);
  assert.equal(membership.leaseStatus, 'active');
  const slots = processes.entries.filter(p => p.processClass === 'durable');
  assert.equal(slots.length, 1);
  const [{ pid, generation, state }] = slots;
  assert.equal(state, 'ready');
  return { pid, generation };
}

async function run() {
  await cluster.start();
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('rpcprobe');
  const worker = await readFile(join(import.meta.dirname, 'worker.mjs'), 'utf8');
  const change = await cluster.deploy(tenant, 'probe', worker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Root'] }],
    durable_objects: { bindings: [{ name: 'ROOT', class_name: 'Root' }] },
  } });
  await cluster.waitForChange(tenant.path, change);
  const space = await cluster.api(tenant.path + '/workers/probe/namespaces/Root', { token: tenant.token });
  const name = 'cold-rpc';
  const { object, order: [owner, caller, verifier] } = place(space, name, cluster.nodes);
  evidence.roles = { owner, caller, verifier };
  console.log('Roles', evidence.roles);
  const path = '/' + tenant.name + '/probe';
  const { token, maxAttempts, deadlineMs, attempts } = evidence;
  const call = (node, data, timeout) => request(cluster.urls[node], path,
    { method: 'POST', timeout, body: { name, token, ...data } });
  console.log(await store('seed', space.namespaceId, object, String(evidence.delayMs)));
  evidence.before = await durable(owner);
  const started = Date.now();
  for (let attempt = 1; attempt <= maxAttempts; ++attempt) {
    const at = Date.now();
    const remaining = started + deadlineMs - at;
    assert.ok(remaining > 0, 'retry deadline exceeded');
    const response = await call(caller, { attempt }, remaining);
    const end = Date.now();
    const reply = json(response, 200, 'Worker RPC envelope');
    const entry = { attempt, at, end, ms: end - at, totalMs: end - started, http: response.status, reply };
    attempts.push(entry);
    console.log('RPC', JSON.stringify(entry));
    if (reply.ok) {
      assert.deepEqual(reply.result, expected(count), 'caller received the wrong value');
      assert.ok(attempt > 1, 'did not exercise refusal and retry');
      assert.ok(entry.totalMs <= deadlineMs, 'result after deadline');
      break;
    }
    assert.ok(reply.error && Object.hasOwn(reply.error, 'code') && Object.hasOwn(reply.error, 'retryable'));
    assert.ok(attempt < maxAttempts, 'no successful RPC within the attempt limit');
    await delay(200);
  }
  const audit = json(await call(verifier, { inspect: true }, 30000), 200, 'independent read');
  assert.equal(audit.ok, true, JSON.stringify(audit.error));
  evidence.stored = audit.result;
  checkContents(audit.result, token, attempts);
  evidence.after = await durable(owner);
  assert.deepEqual(evidence.after, evidence.before, 'durable process changed');
  console.log('Stored', JSON.stringify({ operations: audit.result.operations.length,
    rootAttempts: audit.result.calls.map(c => c.attempt), verifiedRows: audit.result.rows.length,
    finalRow: audit.result.rows.at(-1), stableProcess: true }));
}

try {
  try {
    await run();
  } catch (error) {
    console.error('U4 FAIL', error.message.slice(0, 500));
    throw error;
  } finally {
    if (cluster.started) {
      try {
        evidence.reads = JSON.parse(await store('trace'));
        evidence.passes = passes(evidence.reads);
        console.log('Trace', JSON.stringify(evidence.passes));
      } finally {
        await writeFile(output, JSON.stringify(evidence, null, 2), { mode: 0o600, flag: 'wx' });
      }
    }
  }
  assert.ok(evidence.passes.GET.full >= 1 && evidence.passes.HEAD.full >= 1, 'incomplete cold history');
  assert.ok(evidence.passes.GET.durationsMs.some(ms => ms > 3000), 'no slow pass over the facet');
} finally {
  await cluster.close();
}
console.log('PASS U4');
