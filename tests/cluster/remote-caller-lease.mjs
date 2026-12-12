import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request } from './cluster.mjs';

// One caller node and a different execution node. The standard cluster also
// supplies its third member for the Durable Object log's replication.
export async function remoteCallerLease(cluster, kind, loops) {
  const [caller, target] = cluster.nodes;
  const tenant = await cluster.tenant(`remote-drain-${kind}-${loops}`);
  for (const node of [caller, target]) {
    const cpuMax = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max']);
    const [quota, period] = cpuMax.trim().split(/\s+/).map(Number);
    assert.equal(quota / period, 2, `${node} must run under the two-CPU limit: ${cpuMax}`);
  }
  const candidates = Array.from({ length: 64 }, (_, i) => `${tenant.name}/target-${i}`);
  const homes = json(await request(cluster.urls[caller],
    '/__coworkerd/placement?workers=' + candidates.join(','), { token: cluster.management }), 200, 'target homes');
  const service = homes.find(row => row.home === target)?.workerId.split('/')[1];
  assert.ok(service, `a Service Binding target has home ${target}`);
  await cluster.deploy(tenant, service, `export default { fetch(request) {
    return Response.json({ sequence: Number(new URL(request.url).searchParams.get('sequence')),
      nodeId: request.cf.nodeId });
  } };`);
  await cluster.deploy(tenant, 'caller', `
    import { DurableObject } from 'cloudflare:workers';
    export class Records extends DurableObject {
      async fetch(request) {
        const url = new URL(request.url);
        if (url.pathname === '/call') {
          const sequence = Number(url.searchParams.get('sequence'));
          await this.ctx.storage.put('call-' + sequence, Date.now());
          return Response.json({ sequence });
        }
        if (request.method === 'PUT') {
          await this.ctx.storage.put(url.pathname.slice(1), await request.json());
          return new Response(null, { status: 204 });
        }
        return Response.json(Object.fromEntries(await this.ctx.storage.list()));
      }
    }
    export default { async fetch(request, env, ctx) {
      const url = new URL(request.url);
      if (url.pathname.endsWith('/ready')) return new Response(request.cf.nodeId);
      const ledger = env.RECORDS.getByName(url.searchParams.get('ledger'));
      if (url.pathname.endsWith('/markers')) return ledger.fetch('https://records.test/');
      const object = env.RECORDS.getByName(url.searchParams.get('object'));
      if (url.pathname.endsWith('/object')) return object.fetch('https://records.test/');
      const record = async (key, value) => {
        const response = await ledger.fetch('https://records.test/' + key,
          { method: 'PUT', body: JSON.stringify(value) });
        if (response.status !== 204) throw new Error('local marker ' + key + ': ' + response.status);
      };
      let left;
      const departure = new Promise(resolve => { left = resolve; });
      request.signal.addEventListener('abort', () => left(), { once: true });
      ctx.waitUntil((async () => {
        await departure;
        // Begin well inside the drain, away from the sender's transition turn.
        await scheduler.wait(100);
        const started = Date.now();
        await record('departure', started);
        const call = async sequence => {
          const binding = ${JSON.stringify(kind)} === 'object' ? object : env.TARGET;
          const response = await binding.fetch('https://target.test/call?sequence=' + sequence);
          const body = await response.text();
          if (response.status !== 200) throw new Error('call ' + sequence + ': ' + response.status + ' ' + body);
          const answer = JSON.parse(body);
          if (answer.sequence !== sequence) throw new Error('wrong response sequence: ' + body);
          await record('reply-' + sequence, { ...answer, elapsed: Date.now() - started });
        };
        try {
          for (let sequence = 0; sequence < 32; ++sequence) await call(sequence);
          await record('first-batch', true);
          await scheduler.wait(Math.max(0, started + 22000 - Date.now()));
          await call(32);
          await record('near-deadline', true);
          await scheduler.wait(Math.max(0, started + 34000 - Date.now()));
          await call(33);
          await record('after-deadline', true);
        } catch (error) {
          await record('failure', String(error));
        }
      })());
      return new Response(new ReadableStream({
        start(controller) { controller.enqueue(new TextEncoder().encode('started')); },
        cancel() { left(); },
      }), { headers: { 'x-parent-node': request.cf.nodeId } });
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Records' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Records'] }],
    services: [{ binding: 'TARGET', service }],
  } });
  const base = cluster.urls[caller], path = `/${tenant.name}/caller`;
  await eventually('caller is ready on its ingress node', async () => {
    assert.equal((await request(base, path + '/ready')).text, caller);
  });
  const namespace = () => cluster.api(`${tenant.path}/workers/caller/namespaces/Records`, { token: tenant.token });
  const { namespaceId, shards } = await namespace();
  const names = Array.from({ length: 128 }, (_, i) => {
    const name = 'record-' + i;
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
    const shard = Number(id.readBigUInt64BE() % BigInt(shards));
    const scores = cluster.nodes.map(node => ({ node, score: createHash('sha256')
      .update(`${namespaceId}/${shard}\0${node}`).digest().readBigUInt64BE() }));
    scores.sort((a, b) => a.score > b.score ? -1 : a.score < b.score ? 1 : a.node.localeCompare(b.node));
    return { name, shard, owner: scores[0].node };
  });
  const ledger = names.find(row => row.owner === caller);
  const object = names.find(row => row.owner === target);
  assert.ok(ledger && object, 'the marker and target objects belong to different nodes');
  const query = '?' + new URLSearchParams({ ledger: ledger.name, object: object.name });
  const markers = () => request(base, path + '/markers' + query).then(r => json(r, 200, 'local markers'));
  assert.deepEqual(await markers(), {});
  assert.deepEqual(json(await request(base, path + '/object' + query), 200, 'remote object'), {});
  const checkOwners = async () => {
    const { owners } = await namespace();
    for (const row of [ledger, object]) {
      const actual = owners.find(owner => owner.shard === row.shard && !owner.released);
      assert.equal(actual?.nodeId, row.owner, JSON.stringify(owners));
    }
  };
  await checkOwners();
  const controller = new AbortController();
  const response = await fetch(base + path + '/start' + query, {
    headers: { connection: 'close' }, signal: AbortSignal.any([controller.signal, cluster.signal]),
  });
  assert.equal(response.status, 200);
  assert.equal(response.headers.get('x-parent-node'), caller);
  if (loops) assert.match(response.headers.get('x-coworkerd-forwarding-loop'), /^[01]$/);
  else assert.equal(response.headers.get('x-coworkerd-forwarding-loop'), null);
  const reader = response.body.getReader();
  assert.equal(new TextDecoder().decode((await reader.read()).value), 'started');
  const disconnectedAt = performance.now();
  controller.abort();
  await reader.cancel().catch(() => {});
  const waitFor = async (key, timeout) => {
    const rows = await eventually(key, async () => {
      const result = await markers();
      assert.ok(result[key] || result.failure, JSON.stringify(result));
      return result;
    }, { timeout, interval: 100 });
    assert.equal(rows.failure, undefined, JSON.stringify(rows));
    return rows;
  };
  await waitFor('first-batch', 10000);
  const rows = await waitFor('near-deadline', 24000);
  for (let sequence = 0; sequence <= 32; ++sequence) {
    assert.equal(rows['reply-' + sequence]?.sequence, sequence, JSON.stringify(rows));
    assert.ok(rows['reply-' + sequence].elapsed < 30000);
    if (kind === 'service') assert.equal(rows['reply-' + sequence].nodeId, target);
  }
  await delay(Math.max(0, disconnectedAt + 36000 - performance.now()), undefined, { signal: cluster.signal });
  const final = await markers();
  assert.equal(final.failure, undefined, JSON.stringify(final));
  assert.equal(final['reply-33'], undefined, 'a late child cannot buy a new tree drain');
  assert.equal(final['after-deadline'], undefined);
  if (kind === 'object') {
    const calls = json(await request(base, path + '/object' + query), 200, 'remote object calls');
    assert.equal(Object.keys(calls).length, 33, JSON.stringify(calls));
  }
  await checkOwners();
  console.log(JSON.stringify({ kind, loops, caller, target, calls: 33,
    firstBatch: 32, lateInsideDrain: rows['reply-32'].elapsed, beyondDeadline: 'absent' }));
}
