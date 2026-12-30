import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request, waitForDurableMembership } from './cluster.mjs';
import { ownership, transition } from './ownership-chain.mjs';

async function ledger(cluster) {
  const tenant = await cluster.tenant('continuity');
  const change = await cluster.deploy(tenant, 'worker', `
    import { DurableObject } from 'cloudflare:workers';
    export class Ledger extends DurableObject {
      async fetch(request) {
        if (request.method === 'POST') {
          const n = await this.ctx.storage.get('count') ?? 0;
          await this.ctx.storage.put('count', n + 1);
          return Response.json(n + 1);
        }
        return Response.json(await this.ctx.storage.get('count'));
      }
    }
    export default { async fetch(request, env, ctx) {
      const path = new URL(request.url).pathname;
      if (path.endsWith('/hold')) {
        ctx.waitUntil(scheduler.wait(25000));
        return Response.json(request.cf.nodeId);
      }
      const ledger = env.LEDGER.getByName('one');
      if (path.endsWith('/probe')) {
        // Admit the invocation before drain, then look up the remote owner during drain.
        const encoder = new TextEncoder();
        return new Response(new ReadableStream({ async start(controller) {
          controller.enqueue(encoder.encode(request.cf.nodeId + '\\n'));
          await scheduler.wait(1000);
          const answer = await ledger.fetch('https://ledger.test/');
          controller.enqueue(encoder.encode(JSON.stringify([answer.status, await answer.text()])));
          controller.close();
        } }));
      }
      return ledger.fetch(request);
    } };
  `, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
    durable_objects: { bindings: [{ name: 'LEDGER', class_name: 'Ledger' }] },
  } });
  await cluster.waitForChange(tenant.path, change);
  const path = '/continuity/worker';
  const call = async (node, method = 'GET', suffix = '') =>
    json(await request(cluster.urls[node], path + suffix, { method, timeout: 15000 }), 200, method + ' ' + node + suffix);
  assert.equal(await call(cluster.nodes[0], 'POST'), 1);
  const { namespaceId, owners } = await cluster.api(tenant.path + '/workers/worker/namespaces/Ledger', { token: tenant.token });
  assert.equal(owners.length, 1);
  const [owner] = owners;
  const listing = () => ownership(cluster, namespaceId, owner.shard);
  const term = (await listing()).chain.at(-1);
  assert.equal(term.nodeId, owner.nodeId);
  assert.equal(term.confirmations, 1);
  assert.deepEqual(term.partners.toSorted(), cluster.nodes.filter(node => node !== owner.nodeId));
  const [partner, ingress] = term.partners;
  return { path, owner, listing, call, partner, ingress };
}

async function drain(cluster, partner) {
  const response = await request(cluster.urls[partner], '/__coworkerd/drain', {
    method: 'POST', token: cluster.management,
  });
  assert.equal(response.status, 200, response.text);
}

export async function drainTraffic(cluster, intervalMs = 500) {
  const { path, owner, listing, call, partner, ingress } = await ledger(cluster);
  let sent = 0, reads = 0;
  const writes = new Set();
  let failure;
  // Schedule independently of previous completions. Overlapping increments may
  // finish out of order. Check the exact set and the final durable count.
  const pending = new Set();
  const pair = () => {
    if (failure) return;
    ++sent;
    const floor = writes.size + 1;
    for (const method of ['GET', 'POST']) {
      const job = call(ingress, method).then(value => {
        assert.ok(Number.isSafeInteger(value) && value >= floor && value <= sent + 1);
        if (method === 'GET') ++reads;
        else {
          assert.ok(value > 1 && !writes.has(value), 'duplicate increment ' + value);
          writes.add(value);
        }
      }).catch(error => { failure ??= error; }).finally(() => pending.delete(job));
      pending.add(job);
    }
  };
  pair();
  const timer = setInterval(pair, intervalMs);
  try {
    for (let cycle = 1; cycle <= 5; ++cycle) {
      const probe = await fetch(cluster.urls[partner] + path + '/probe', { signal: AbortSignal.timeout(15000) });
      assert.equal(probe.status, 200);
      const reader = probe.body.pipeThrough(new TextDecoderStream()).getReader();
      let body = '';
      while (!body.includes('\n')) {
        const { done, value } = await reader.read();
        assert.ok(!done);
        body += value;
      }
      assert.equal(body.split('\n')[0], partner);
      await drain(cluster, partner);
      // Register a waiter while the probe keeps the node draining.
      const [record] = await Promise.all([
        request(cluster.urls[partner], '/__coworkerd/drain?wait=1', {
          token: cluster.management, timeout: 45000,
        }),
        (async () => {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            body += value;
          }
        })(),
      ]);
      const departed = json(record, 200, 'drain waiter');
      assert.equal(departed.revokeStatus, 'removed');
      assert.ok(departed.steps.some(entry => entry.step === 'revoked'));
      assert.equal(departed.exitCode, 0);
      const [status, text] = JSON.parse(body.split('\n')[1]);
      assert.equal(status, 200, text);
      assert.ok(Number.isSafeInteger(JSON.parse(text)));
      const running = async () => (await cluster.compose(['ps', '--status', 'running', '--services'])).split('\n').includes(partner);
      await eventually('partner exits', async () => assert.ok(!await running()));
      // A complete new pair must finish with the partner offline.
      // Include earlier, slower increments in the same check.
      const before = sent;
      await delay(intervalMs + 5);
      await Promise.all(pending);
      if (failure) throw failure;
      assert.ok(reads > before && writes.size > before);
      await cluster.compose(['start', partner]);
      await eventually('partner starts', async () => assert.ok(await running()));
      await cluster.refreshUrl(partner);
      await waitForDurableMembership(cluster);
      // The next cycle calls the partner itself. A node is a member before its processes can run a Worker.
      await eventually('partner accepts requests', async () =>
        assert.equal((await request(cluster.urls[partner], '/__coworkerd/ready')).status, 200));
      if (failure) throw failure;
      console.log('partner returned', partner, cycle, 'through', ingress, 'pairs sent', sent);
    }
  } finally {
    clearInterval(timer);
    await Promise.all(pending);
    console.log('first attempts', { sent, reads, writes: writes.size });
  }
  if (failure) throw failure;
  assert.equal(reads, sent);
  assert.equal(writes.size, sent);
  assert.equal(await call(ingress), sent + 1);
  const { chain } = await listing();
  assert.equal(chain.length, 1, JSON.stringify(chain));
  assert.equal(chain[0].nodeId, owner.nodeId);
}

export async function drainFinish(cluster) {
  const { owner, listing, call, partner, ingress } = await ledger(cluster);
  assert.equal(await call(partner, 'GET', '/hold'), partner);
  await drain(cluster, partner);
  await eventually('partner announced drain', async () => {
    const { membership } = await cluster.state(ingress);
    assert.ok(membership.members.some(m => m.nodeId === partner && m.state === 'draining'));
  });
  await cluster.compose(['kill', '-s', 'SIGKILL', owner.nodeId]);
  // P=2 Q=1 requires BOTH answers. Poll the takeover, never restart a node.
  const count = await eventually('takeover while partner drains', () => call(ingress),
    { timeout: 20000, interval: 500 });
  assert.equal(count, 1);
  const { end, next } = transition((await listing()).chain, owner, 'taken');
  assert.equal(end.nodeId, ingress);
  assert.equal(next.nodeId, ingress);
  assert.equal(await call(ingress, 'POST'), 2);
  const state = await request(cluster.urls[partner], '/__coworkerd/drain', { token: cluster.management });
  assert.equal(json(state, 200, 'partner still draining').phase, 'draining');
  console.log('takeover completed on', ingress, 'while', partner, 'was draining');
}
