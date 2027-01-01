import assert from 'node:assert/strict';
import { rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { eventually, json, request, waitForDurableMembership } from './cluster.mjs';

async function sample(cluster, node, bytes, pressureLevel) {
  const file = join(cluster.daemonSampleDirectory, 'sample');
  await writeFile(file + '.next', String(bytes));
  await rename(file + '.next', file);
  await eventually('node sampled the synthetic observation', async () => {
    const state = (await cluster.state(node)).memory;
    assert.equal(state.serviceBytes, bytes);
    assert.equal(state.pressureLevel, pressureLevel);
  }, { timeout: 3000, interval: 25 });
}

export async function statelessDaemonAdmission(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('daemon-admission');
  const path = `/${tenant.name}/worker`;
  await cluster.deploy(tenant, 'worker', 'export default { fetch() { return new Response("ready"); } };');
  const incoming = () => request(cluster.urls[node], path);
  assert.deepEqual(await incoming(), { status: 200, text: 'ready' });
  const memory = async () => (await cluster.state(node)).memory;
  const initial = await memory();
  const line = initial.stopOrdinaryBytes;
  async function refused() {
    const result = json(await incoming(), 503, 'daemon admission');
    const local = result.attempts?.[0]?.failure ?? result;
    assert.equal(local.code, 'OVERLOADED');
    assert.equal(local.reason, 'node memory');
    assert.equal(result.dispatched, false);
    assert.equal(result.retryable, true);
  }
  await sample(cluster, node, line, 2);
  await refused();
  await sample(cluster, node, initial.stopObjectsBytes, 3);
  await refused();
  await sample(cluster, node, initial.stopExpansionBytes - 1, 0);
  assert.deepEqual(await incoming(), { status: 200, text: 'ready' });
}

export async function remoteObjectAdmission(cluster) {
  const [caller, owner] = cluster.nodes;
  await waitForDurableMembership(cluster, [owner]);
  const tenant = await cluster.tenant('object-admission');
  const path = '/' + tenant.name + '/caller';
  await cluster.deploy(tenant, 'caller', `
    import { DurableObject } from 'cloudflare:workers';
    export class Echo extends DurableObject {
      fetch() { return new Response('peer'); }
    }
    let held = 0;
    export default {
      async fetch(req, env) {
        if (req.method !== 'POST') return new Response(String(held));
        ++held;
        try {
          await req.text();
          const subcall = await env.ECHO.getByName('remote').fetch('https://echo.test');
          return Response.json({ status: subcall.status, body: await subcall.text() });
        } finally { --held; }
      }
    };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'ECHO', class_name: 'Echo' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Echo'] }],
  } });
  const base = cluster.urls[caller];
  const memory = (await cluster.state(caller)).memory;
  const normal = memory.stopExpansionBytes - 1;
  const grants = async () => (await cluster.state(owner)).peerInbound.nativeGrants;
  // Enter the parent at normal pressure, then change only the caller's
  // sample before allowing it to issue its first object subcall.
  for (const [level, bytes] of [[2, memory.stopOrdinaryBytes], [3, memory.stopObjectsBytes], [0, normal]]) {
    await sample(cluster, caller, normal, 0);
    const before = await grants();
    let finish;
    const pending = fetch(base + path, {
      method: 'POST', duplex: 'half', signal: AbortSignal.timeout(15000),
      body: new ReadableStream({ start(controller) {
        controller.enqueue(new Uint8Array([1]));
        finish = () => controller.close();
      } }),
    });
    pending.catch(() => {});
    try {
      await eventually('ordinary handler entered', async () => {
        assert.deepEqual(await request(base, path), { status: 200, text: '1' });
      });
      await sample(cluster, caller, bytes, level);
    } finally {
      finish();
    }
    const response = await pending;
    assert.equal(response.status, 200);
    const result = await response.json();
    if (level === 3) {
      assert.equal(result.status, 503);
      const refusal = JSON.parse(result.body);
      assert.equal(refusal.code, 'OVERLOADED');
      assert.equal(refusal.dispatched, false);
      assert.equal(refusal.retryable, true);
      assert.equal(await grants(), before);
    } else {
      assert.deepEqual(result, { status: 200, body: 'peer' });
      assert.equal(await grants(), before + 1);
    }
  }
}
