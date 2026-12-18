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
      }
      inspectName() {
        return { initial: this.initial, current: this.ctx.id.name };
      }
      fetch() {
        return Response.json(this.inspectName());
      }
    }
    export default {
      async fetch(request, env) {
        const ns = env.PROBE;
        const named = ns.idFromName('é'.repeat(512));
        const response = await ns.getByName('room').fetch(request);
        if (!response.ok) return response;
        // Each control opens a different object, including the ID reconstructed from a name.
        const fromString = ns.idFromString(ns.idFromName('other').toString());
        return Response.json({
          caller: request.cf.nodeId,
          fetch: await response.json(),
          rpc: await ns.get(named).inspectName(),
          string: await ns.get(fromString).inspectName(),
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
  assert.equal((await cluster.state(owner)).peerInbound.nativeGrants - before, 5);
  // JSON omits undefined properties. A null or empty name would still have a key.
  assert.deepEqual(result.string, {});
  assert.deepEqual(result.unique, {});
  assert.deepEqual(result.oversized, {});
  assert.deepEqual(result.fetch, { initial: 'room', current: 'room' });
  const boundary = 'é'.repeat(512);
  assert.deepEqual(result.rpc, { initial: boundary, current: boundary });
}
