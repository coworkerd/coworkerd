import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { assertStatus, json, request } from './cluster.mjs';

export async function idleReopen(cluster) {
  const tenant = await cluster.tenant('idle-reopen');
  // A late creation notice can replace the catalog view during the first trial.
  await cluster.waitForChange(tenant.path, tenant.creation);
  await cluster.deploy(tenant, 'child', `
    import { DurableObject } from 'cloudflare:workers';
    export class Ledger extends DurableObject {
      async fetch(request) {
        if (request.method === 'PUT') {
          await this.ctx.storage.put('key', 'saved');
          return new Response(null, { status: 204 });
        }
        return Response.json(Object.fromEntries(await this.ctx.storage.list()));
      }
    }
    export default { fetch(request, env) {
      return env.LEDGER.getByName('ledger0').fetch(request);
    } };
  `, { wrangler: { durable_objects: { bindings: [{ name: 'LEDGER', class_name: 'Ledger' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }] } });
  await cluster.deploy(tenant, 'parent', `
    export default { fetch(request, env) {
      return env.CHILD.fetch('https://child.test/', { method: request.method });
    } };
  `, { wrangler: { services: [{ binding: 'CHILD', service: 'child' }] } });
  const call = method => request(cluster.urls[cluster.nodes[0]], '/idle-reopen/parent/', { method });
  assertStatus(await call('PUT'), 204, 'write ledger');
  await delay(45);
  const started = performance.now();
  assert.deepEqual(json(await call('GET'), 200, 'first read'), { key: 'saved' });
  // Aim the next dispatch at the ten-second idle close, measured from the first read's start.
  await delay(Math.max(0, started + 10_060 - performance.now()));
  assert.deepEqual(json(await call('GET'), 200, 'read during idle close'), { key: 'saved' });
}
