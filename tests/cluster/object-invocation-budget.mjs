import assert from 'node:assert/strict';
import { getDefaultHost, json, waitForDurableMembership } from './cluster.mjs';

// A foreground route and CONTROL admission must spend the same budget.
// Checking the count of successes alone misses an expired first call followed
// by a successful second call. Record effect IDs inside each actual object.
export async function objectInvocationBudget(cluster) {
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('invocation-budget');
  await cluster.waitForChange(tenant.path, tenant.creation);
  await cluster.deploy(tenant, 'probe', `
    import { DurableObject } from 'cloudflare:workers';
    export class Counter extends DurableObject {
      instance = crypto.randomUUID();
      effects = [];
      prepare() {
        this.ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS probe (id INTEGER PRIMARY KEY)');
        this.ctx.storage.sql.exec('INSERT OR IGNORE INTO probe VALUES (1)');
        return this.instance;
      }
      take(id) { this.effects.push(id); return 'ok'; }
      fetch(request) {
        const id = new URL(request.url).searchParams.get('id');
        if (id === null) return Response.json({ instance: this.instance, effects: this.effects });
        return new Response(this.take(id));
      }
    }
    export default { async fetch(request, env) {
      const [op, a, b, id] = new URL(request.url).pathname.split('/').slice(3);
      const first = env.LEDGER.getByName(a);
      if (op === 'prepare') return Response.json({ caller: request.cf.nodeId, instance: await first.prepare() });
      if (op === 'state') return first.fetch('https://object.test/');
      const second = env.LEDGER.getByName(b);
      async function take(object, suffix) {
        const response = await object.fetch('https://object.test/?id=' + id + suffix);
        return response.ok ? response.text() : [response.status, (await response.json()).code];
      }
      if (op === 'parallel') return Response.json(await Promise.all([take(first, 'a'), take(second, 'b')]));
      const one = op === 'method' ? await first.take(id + 'a') : await take(first, 'a');
      return Response.json([one, await take(second, 'b')]);
    } };
  `, { wrangler: {
    limits: { subrequests: 1 },
    durable_objects: { bindings: [{ name: 'LEDGER', class_name: 'Counter' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }],
  } });
  const [ingress] = cluster.nodes;
  const invoke = async path => json(await getDefaultHost(cluster.urls[ingress],
      '/' + tenant.name + '/probe/' + path, cluster.signal), 200, path);
  const snapshot = name => invoke('state/' + name);
  const claims = async () => Promise.all(cluster.nodes.map(async node => {
    const { activationClaims } = (await cluster.state(node)).durableLog;
    assert.ok(Number.isSafeInteger(activationClaims), node + ' reports root claims');
    return activationClaims;
  }));
  // Locate objects by actual warm admissions, independent of placement hashing.
  // Ingress placement is disabled so "local" means the Worker node.
  let local, remote;
  const initial = new Map();
  for (let i = 0; i < 48 && !(local && remote); ++i) {
    const name = 'obj' + i;
    const { caller, instance } = await invoke('prepare/' + name);
    assert.equal(caller, ingress);
    assert.ok(instance);
    const before = await claims();
    for (let attempt = 0; attempt < 4; ++attempt) {
      assert.deepEqual(await snapshot(name), { instance, effects: [] });
      const delta = (await claims()).map((x, n) => x - before[n]);
      if (delta.every(count => count === 0)) continue;
      assert.equal(delta.reduce((a, b) => a + b), 1, 'one claim for the first warm read of ' + name);
      if (delta[0] === 1) local = name;
      else remote = name;
      initial.set(name, instance);
      break;
    }
    assert.ok(initial.has(name), 'no warm claim for ' + name);
  }
  assert.ok(local && remote, 'expected both a local and a remote warm activation, found ' + [local, remote]);
  const expected = new Map([[local, []], [remote, []]]);
  const denied = [429, 'SUBREQUEST_BUDGET_EXHAUSTED'];
  const cases = [
    ['fetch', local, remote], ['fetch', remote, local],
    ['method', local, remote], ['method', remote, local], ['method', remote, remote],
    ['parallel', local, remote], ['parallel', remote, local], ['parallel', remote, remote],
  ];
  const before = await claims();
  for (const [index, [op, a, b]] of cases.entries()) {
    await Promise.all(Array.from({ length: 8 }, async (_, i) => {
      const id = index + '-' + i;
      const results = await invoke([op, a, b, id].join('/'));
      const firstWon = results[0] === 'ok';
      if (op !== 'parallel') assert.ok(firstWon, JSON.stringify(results));
      assert.deepEqual(results, firstWon ? ['ok', denied] : [denied, 'ok']);
      expected.get(firstWon ? a : b).push(id + (firstWon ? 'a' : 'b'));
    }));
  }
  const delta = (await claims()).map((x, n) => x - before[n]);
  assert.equal(delta[0], expected.get(local).length, 'only successful local calls took claims');
  assert.equal(delta.slice(1).reduce((a, b) => a + b), expected.get(remote).length,
      'only successful remote calls took claims');
  for (const [name, ids] of expected) {
    const { instance, effects } = await snapshot(name);
    assert.equal(instance, initial.get(name));
    assert.deepEqual(effects.sort(), ids.sort(), name);
  }
}
