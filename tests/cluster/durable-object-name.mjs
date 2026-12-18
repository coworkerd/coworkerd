import assert from 'node:assert/strict';
import { json, request, waitForDurableMembership } from './cluster.mjs';

export async function durableObjectName(cluster) {
  const [caller, owner] = cluster.nodes;
  await waitForDurableMembership(cluster, [owner]);
  const tenant = await cluster.tenant('object-name');
  await cluster.waitForChange(tenant.path, tenant.creation);
  await cluster.deploy(tenant, 'probe', `
    import { DurableObject } from 'cloudflare:workers';
    export class Probe extends DurableObject {
      constructor(ctx, env) {
        super(ctx, env);
        this.initial = ctx.id.name;
        this.calls = 0;
      }
      inspectName() {
        return { call: ++this.calls, initial: this.initial, current: this.ctx.id.name };
      }
      fetch() {
        return Response.json(this.inspectName());
      }
    }
    export default {
      async fetch(request, env) {
        const ns = env.PROBE;
        const byString = name => ns.get(ns.idFromString(ns.idFromName(name).toString()));
        const response = await ns.getByName('room').fetch(request);
        if (!response.ok) return response;
        const firstNamed = await response.json();
        const thenString = await byString('room').inspectName();
        const firstString = await byString('other').inspectName();
        const thenNamed = await ns.getByName('other').inspectName();
        const boundary = ns.idFromName('é'.repeat(512));
        return Response.json({
          caller: request.cf.nodeId,
          firstNamed, thenString, firstString, thenNamed,
          empty: await ns.getByName('').inspectName(),
          rpc: await ns.get(boundary).inspectName(),
          unique: await ns.get(ns.newUniqueId()).inspectName(),
          oversized: await ns.getByName('é'.repeat(512) + 'a').inspectName(),
        });
      }
    };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'PROBE', class_name: 'Probe' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Probe'] }],
  } });

  const before = (await cluster.state(owner)).peerInbound.nativeGrants;
  const result = json(await request(cluster.urls[caller], '/object-name/probe/'), 200, 'read object names');
  assert.equal(result.caller, caller);
  assert.equal((await cluster.state(owner)).peerInbound.nativeGrants - before, 8);

  // The in-memory call count distinguishes a warm visit from a fresh constructor.
  // JSON omits undefined names, but must preserve the empty string.
  assert.deepEqual(result.firstNamed, { call: 1, initial: 'room', current: 'room' });
  assert.deepEqual(result.thenString, { call: 2, initial: 'room', current: 'room' });
  assert.deepEqual(result.firstString, { call: 1 });
  assert.deepEqual(result.thenNamed, { call: 2 });
  assert.deepEqual(result.empty, { call: 1, initial: '', current: '' });
  assert.deepEqual(result.unique, { call: 1 });
  assert.deepEqual(result.oversized, { call: 1 });
  const boundary = 'é'.repeat(512);
  assert.deepEqual(result.rpc, { call: 1, initial: boundary, current: boundary });
}
