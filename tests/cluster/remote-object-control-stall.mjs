import assert from 'node:assert/strict';
import { request as openRequest } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, request } from './cluster.mjs';
import { waitForDurableMembership } from './cases.mjs';

export async function remoteObjectControlStall(cluster) {
  const [caller, owner] = cluster.nodes;
  const nodes = [caller, owner];
  const command = (node, ...args) => cluster.compose(['exec', '-T', node, ...args]);
  await waitForDurableMembership(cluster, [owner]);
  for (const node of nodes) {
    const [quota, period] = (await command(node, 'cat', '/sys/fs/cgroup/cpu.max')).trim().split(/\s+/).map(Number);
    assert.equal(quota / period, 2, `${node} CPU quota`);
    await command(node, 'mkdir', '-p', '/tmp/control-gate');
    await command(node, 'rm', '-f', '/tmp/control-gate/state', '/tmp/control-gate/release');
  }

  const tenant = await cluster.tenant('remote-object-stall');
  const worker = `${tenant.name}/caller`;
  await cluster.deploy(tenant, 'service', `
    import { RpcTarget, WorkerEntrypoint } from 'cloudflare:workers';
    class Held extends RpcTarget { read() { return 'retained'; } }
    export default class extends WorkerEntrypoint {
      async fetch(request) { return new Response(await request.text()); }
      hold() { return new Held(); }
      ping() { return 'peer-rpc'; }
    }
  `);
  await cluster.deploy(tenant, 'caller', `
    import { DurableObject } from 'cloudflare:workers';
    export class Echo extends DurableObject {
      fetch(request) {
        if (request.method === 'GET') return new Response('ready');
        const encoder = new TextEncoder();
        return new Response(new ReadableStream({ async start(output) {
          output.enqueue(encoder.encode('object-ready\\n'));
          output.enqueue(encoder.encode(await request.text()));
          output.close();
        } }));
      }
    }
    export default {
      async fetch(request, env) {
        if (new URL(request.url).pathname.endsWith('/bindings')) {
          const http = await env.SERVICE.fetch('https://service.test/', { method: 'POST', body: 'peer-http' });
          if (!http.ok) throw new Error('remote Service Binding returned ' + http.status);
          const handle = await env.SERVICE.hold();
          try {
            const rpc = await env.SERVICE.ping();
            return new Response(await http.text() + ':' + rpc + ':' + await handle.read());
          } finally { handle[Symbol.dispose](); }
        }
        return env.ECHO.getByName('owner').fetch(request);
      }
    };
  `, { wrangler: {
    services: [{ binding: 'SERVICE', service: 'service' }],
    durable_objects: { bindings: [{ name: 'ECHO', class_name: 'Echo' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Echo'] }],
  } });
  const path = '/' + worker;
  await eventually('a remote object answers through the caller', async () => {
    assert.deepEqual(await request(cluster.urls[caller], path), { status: 200, text: 'ready' });
  });
  const beforeBindings = await cluster.state(owner);
  const binding = await request(cluster.urls[caller], path + '/bindings');
  assert.deepEqual(binding, { status: 200, text: 'peer-http:peer-rpc:retained' });
  const before = await cluster.state(owner);
  assert.equal(before.peerInbound.nativeGrants, beforeBindings.peerInbound.nativeGrants + 3);
  assert.equal(before.peerInbound.legacyFallbacks, beforeBindings.peerInbound.legacyFallbacks);
  const serviceRuns = before.executions.filter(row => row.target === `${tenant.name}/service@v1` && row.kind === 'peer');
  assert.equal(serviceRuns.length, 3);
  assert.ok(serviceRuns.every(row => [1, 2].includes(row.openAttempts[0].nodeOwner)));
  const lastSequence = Math.max(0, ...before.executions.map(row => row.sequence));

  let outgoing, incoming, bytes = '';
  const pauses = [];
  const headers = Promise.withResolvers();
  const end = Promise.withResolvers();
  void end.promise.catch(() => {});
  try {
    outgoing = openRequest(cluster.urls[caller] + path, {
      method: 'POST', agent: false,
      signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(22000)]),
    }, response => {
      incoming = response;
      if (response.statusCode !== 200) {
        const failure = new Error('object returned HTTP ' + response.statusCode);
        headers.reject(failure);
        end.reject(failure);
        return;
      }
      response.setEncoding('utf8');
      response.on('data', chunk => {
        bytes += chunk;
        if (bytes.startsWith('object-ready\n')) headers.resolve();
      });
      response.on('end', () => {
        headers.reject(new Error('response ended without the object marker'));
        end.resolve();
      });
      response.on('error', error => { headers.reject(error); end.reject(error); });
    });
    outgoing.on('error', error => { headers.reject(error); end.reject(error); });
    outgoing.write('first-');
    await headers.promise;
    assert.match(incoming.headers['x-coworkerd-forwarding-loop'], /^[01]$/);
    await eventually('the peer owner used its native grant', async () => {
      const state = await cluster.state(owner);
      assert.equal(state.peerInbound.nativeGrants, before.peerInbound.nativeGrants + 1);
      assert.equal(state.peerInbound.legacyFallbacks, before.peerInbound.legacyFallbacks);
      const executions = state.executions.filter(row => row.sequence > lastSequence && row.kind === 'durable');
      assert.equal(executions.length, 1);
      assert.ok([1, 2].includes(executions[0].openAttempts[0].nodeOwner), JSON.stringify(executions[0]));
    });

    for (const node of nodes) {
      const pause = fetch(cluster.urls[node] + '/__coworkerd/test-control-pause', {
        method: 'POST', headers: { authorization: `Bearer ${cluster.management}` },
        signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(22000)]),
      });
      void pause.catch(() => {});
      pauses.push(pause);
    }
    const stateOfGate = node => command(node, 'cat', '/tmp/control-gate/state');
    await eventually('both CONTROL loops are paused', async () => {
      assert.deepEqual(await Promise.all(nodes.map(stateOfGate)), ['paused', 'paused']);
    }, { timeout: 5000, interval: 40 });
    outgoing.end('last');
    const completed = new AbortController();
    try {
      await Promise.race([
        end.promise,
        delay(5000, undefined, { signal: completed.signal }).then(() => {
          throw new Error('remote object response did not finish with both CONTROL loops paused');
        }),
      ]);
    } finally {
      completed.abort();
    }
    assert.equal(bytes, 'object-ready\nfirst-last');
    assert.deepEqual(await Promise.all(nodes.map(stateOfGate)), ['paused', 'paused']);
    await Promise.all(nodes.map(node => command(node, 'touch', '/tmp/control-gate/release')));
    for (const response of await Promise.all(pauses)) {
      assert.equal(response.status, 200);
      assert.equal(await response.text(), 'resumed\n');
    }
    await eventually('the owner settled the original execution once', async () => {
      const state = await cluster.state(owner);
      const executions = state.executions.filter(row => row.sequence > lastSequence && row.kind === 'durable');
      assert.equal(executions.length, 1);
      assert.equal(executions[0].httpStatus, 200);
    });
  } finally {
    await Promise.allSettled(nodes.map(node => command(node, 'touch', '/tmp/control-gate/release')));
    outgoing?.destroy();
    incoming?.destroy();
    await Promise.allSettled(pauses);
  }
}
