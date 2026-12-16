import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { withBarriers } from './barriers.mjs';
import { fixtureProcesses } from './register.mjs';
import { eventually, json, request } from '../cluster.mjs';

const source = `
  import { DurableObject } from 'cloudflare:workers';
  export class Book extends DurableObject {
    async fetch(request) {
      const storage = this.ctx.storage;
      if (request.method === 'POST') {
        const { value, due } = await request.json();
        await storage.put('value', value);
        if (due) await storage.setAlarm(due);
      }
      return Response.json({
        id: this.ctx.id.toString(), value: await storage.get('value'),
        due: await storage.getAlarm(), fired: (await storage.get('fired')) ?? null,
      });
    }
    async alarm() {
      await this.ctx.storage.put('fired', await this.ctx.storage.get('value'));
    }
  }
  export default {
    fetch(request, env) {
      if (new URL(request.url).searchParams.has('binding')) {
        return Response.json({ present: env.BOOK !== undefined, hasGetByName: typeof env.BOOK?.getByName === 'function' });
      }
      if (new URL(request.url).searchParams.has('root')) {
        if (env.BOOK === undefined) return Response.json({ code: 'NO_BOOK_BINDING' }, { status: 410 });
        return env.BOOK.getByName('only').fetch(request);
      }
      return fetch('https://policy.invalid/');
    }
  };`;

// Choose the first ingress without a warm-up request. Validate the
// prediction against the returned object id and observed bucket owner.
export function firstOwner(namespaceId, shards, nodes) {
  assert.match(namespaceId, /^[0-9a-f]{64}$/);
  assert.ok(Number.isSafeInteger(shards) && shards > 0);
  const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('nameonly').digest('hex');
  const shard = Number(BigInt('0x' + id.slice(0, 16)) % BigInt(shards));
  const score = node => createHash('sha256').update(namespaceId + '/' + shard + '\0' + node).digest().readBigUInt64BE();
  const node = nodes.toSorted().reduce((a, b) => score(a) >= score(b) ? a : b);
  return { node, id, shard };
}

export async function deployBook(cluster, tenant, barriers, { forwarded = false } = {}) {
  await cluster.deploy(tenant, 'caller', source, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Book'] }],
    durable_objects: { bindings: [{ name: 'BOOK', class_name: 'Book' }] },
  } });
  const path = tenant.path + '/workers/caller/namespaces/Book';
  const { namespaceId, shards, status } = await cluster.api(path);
  assert.equal(status, 'active');
  const { node, id, shard } = firstOwner(namespaceId, shards, cluster.nodes);
  const ingress = forwarded ? cluster.nodes.find(n => n !== node) : node;
  assert.ok(ingress, 'a non-owner ingress requires multiple nodes');
  const value = randomUUID();
  const send = async (operation, options) => {
    const reply = await request(cluster.urls[ingress], '/' + tenant.name + '/caller?root',
      { ...options, timeout: 20000 });
    const step = barriers.step(ingress, operation, namespaceId, 1);
    barriers.clientResult(step, { status: reply.status });
    return reply;
  };
  const dispatches = async () => {
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', ingress]);
    return logs.split('\n').filter(line => line.includes('[do] ')).map(line => JSON.parse(line.split('[do] ')[1]));
  };
  const afterDeletion = async scope => {
    const before = forwarded && scope === 'class' ? await dispatches() : null;
    const reply = await send('after-deletion');
    const { code, dispatched, retryable } = json(reply, reply.status, 'request after ' + scope + ' deletion');
    const outcome = { status: reply.status, code, dispatched, retryable };
    console.log('Deleted ' + scope + ' response', outcome);
    if (!before) return outcome;
    const after = await dispatches();
    assert.deepEqual(after.slice(0, before.length), before, 'incomplete ingress trace');
    const records = after.slice(before.length);
    console.log('Ingress dispatch after class deletion', {
      before: before.length, additional: records.length,
      details: records.map(r => ({ sameNode: r.nodeId === ingress, sameClass: r.className === 'Book',
        sameNamespace: r.namespaceId === namespaceId.slice(0, 12), sameObject: r.objectId === id.slice(0, 12),
        sameWorker: r.workerId === tenant.name + '/caller', status: r.status, code: r.code, route: r.route,
        caller: r.caller, peer: Boolean(r.node), invoked: Boolean(r.invocationId), process: Boolean(r.processId),
        generation: r.processGeneration, shardEpoch: r.shardEpoch, attempt: r.attempt })),
    });
    return outcome;
  };
  return {
    path, namespaceId, value, node, ingress, id, shard,
    async inspectBinding() {
      // After preserving the original read and storage evidence, ask the
      // Worker only about its environment. Never call the object again.
      const observations = [];
      const inspect = async (peer, phase) => {
        const reply = await request(cluster.urls[peer], '/' + tenant.name + '/caller?binding', { timeout: 20000 });
        const { present, hasGetByName, code } = json(reply, reply.status, 'inspect class binding');
        barriers.clientResult(barriers.step(peer, phase, namespaceId, 1), { status: reply.status });
        const sample = { peer, phase, status: reply.status, present, hasGetByName };
        observations.push(sample);
        console.log('Worker environment after deletion', { ...sample, code });
      };
      for (const peer of [ingress, ...cluster.nodes.filter(n => n !== ingress)]) await inspect(peer, 'binding');
      const cold = await restartCold(cluster, barriers, [tenant.name], ingress);
      console.log('New caller with cold tenant', { ingress, epoch: cold.membership.epoch });
      await inspect(ingress, 'fresh-binding');
      return observations;
    },
    async write(due = null) {
      const reply = await send('write', { method: 'POST', body: { value, due } });
      const row = json(reply, 200, 'confirmed root write');
      assert.deepEqual(row, { id, value, due, fired: null });
      return row;
    },
    async read(expected, operation = 'read') {
      const reply = await send(operation);
      assert.deepEqual(json(reply, 200, 'first routed read'), expected);
    },
    async remove(afterMark) {
      const result = await cluster.api(path, { method: 'DELETE' });
      assert.equal(result.namespace.namespaceId, namespaceId);
      assert.equal(result.namespace.status, 'deleting');
      await afterMark?.();
      const applied = tenant.path + '/deployment?' + new URLSearchParams({
        writer: result.change.writer, sequence: result.change.sequence,
      });
      await eventually('class deletion applied on every node', async () => {
        const confirmation = await cluster.api(applied);
        assert.equal(confirmation.complete, true);
        assert.equal(confirmation.confirmed, cluster.nodes.length);
        assert.equal(confirmation.unconfirmed, 0);
      });
      assert.equal((await cluster.api(path, { status: 404 })).code, 'NOT_FOUND');
      return afterDeletion('class');
    },
    async removeTenant(afterMark) {
      const result = await cluster.api(tenant.path, { method: 'DELETE' });
      assert.equal(result.tenant, tenant.name);
      assert.equal(result.deleted, true);
      await afterMark();
      // A tenant removal has no writer receipt. Wait for the installed
      // views to disappear without warming any of them by probing a route.
      await eventually('tenant withdrawn on every node', async () => {
        for (const name of cluster.nodes) {
          const state = await cluster.state(name);
          assert.equal(state.deployment.watchConnected, true);
          requireCold(state, [tenant.name]);
        }
      });
      assert.equal((await cluster.api(tenant.path, { status: 404 })).code, 'TENANT_NOT_FOUND');
      return afterDeletion('tenant');
    },
  };
}

// A failed fetch can still mean the object ran. Only a missing binding or
// an explicit admission refusal establishes that this route was closed.
export function requireDeleted({ status, code }) {
  assert.ok((status === 410 && code === 'NO_BOOK_BINDING') ||
    (status === 409 && code === 'DO_NAMESPACE_UNAVAILABLE') ||
    (status === 503 && code === 'WORKER_INVALID'), 'unexpected response for the deleted binding');
}

// A deployment trial can warm the catalog. Start again on the same bucket
// and directory. Poll only for process readiness, then inspect residency once.
export function requireCold(state, tenants) {
  const residents = state.deployment.residentTenants;
  assert.ok(Array.isArray(residents) && residents.includes('default'), 'missing resident catalog');
  for (const tenant of tenants) assert.ok(!residents.includes(tenant), 'already resident ' + tenant);
}

export async function restartCold(cluster, barriers, tenants, node = cluster.nodes[0], whileStopped) {
  const before = await cluster.state(node);
  if (whileStopped) {
    await cluster.compose(['stop', '-t', '45', node], { timeout: 90000 });
    await whileStopped();
    await cluster.compose(['start', node], { timeout: 90000 });
  } else {
    await cluster.compose(['restart', '-t', '45', node], { timeout: 90000 });
  }
  await cluster.refreshUrl(node);
  const state = await eventually('fresh node and connected watch', async () => {
    const current = await cluster.state(node);
    assert.ok(current.server.startedAtUnixMs > before.server.startedAtUnixMs);
    assert.equal(current.deployment.watchConnected, true);
    return current;
  });
  assert.ok(BigInt(state.membership.epoch) > BigInt(before.membership.epoch));
  requireCold(state, tenants);
  barriers.observe(barriers.step(node, 'cold-catalog', state.membership.epoch, 1), {
    startedAtUnixMs: state.server.startedAtUnixMs, residents: state.deployment.residentTenants,
  });
  return state;
}

// These probes own fresh projects. Only the probes inspecting object keys
// use the separately built native reader. Preserve client outcomes on a
// later assertion failure, without logging requests or Worker content.
export async function runProbe(name, options, run) {
  const { runSuite } = await import('../run.mjs');
  const directory = process.argv[2];
  assert.ok(directory, 'expected a kernel directory');
  const parser = join(process.env.COWORKERD_CLUSTER_BIN_DIR ?? 'build', 'coworkerd-data-ox-keys');
  const probe = cluster => withBarriers(name, async barriers => {
    try {
      await run(cluster, barriers, parser);
    } catch (error) {
      console.error('Client outcomes', barriers.clientResults.map(({ step, detail }) =>
        ({ node: step.node, operation: step.operation, ...detail })));
      throw error;
    }
  }, { signal: cluster.signal, processes: fixtureProcesses(cluster) });
  process.exitCode = await runSuite([[name, probe]], directory, new AbortController().signal, options);
}
