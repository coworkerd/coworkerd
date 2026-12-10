import assert from 'node:assert/strict';
import { once } from 'node:events';
import { rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request } from './cluster.mjs';

export const outboundWorkerOptions = {
  configureNode: () => ({
    processPool: { count: 1 },
    egress: { defaultPolicy: 'deny', timeoutMs: 1000, clusterAddresses: ['apiserver:8940'] },
  }),
};

async function patchTenant(cluster, tenant, body) {
  await cluster.api(tenant.path, { method: 'PATCH', body });
  const { storage: { tenantsRevision: revision } } = await cluster.api('/v1/status');
  await eventually('all nodes observed the attachment revision', async () => {
    for (const node of cluster.nodes) {
      assert.ok(BigInt((await cluster.state(node)).storage.appliedTenantsRevision) >= BigInt(revision));
    }
  });
}

async function workerLogs(cluster) {
  return (await Promise.all(cluster.nodes.map(node => cluster.compose([
    'exec', '-T', node, 'cat', '/var/lib/coworkerd/logs/workerd.log',
  ])))).join('\n');
}

const customerSource = `export default { async fetch(request) {
  const path = new URL(request.url).searchParams.get('op') ?? 'identity';
  try {
    const destination = path === 'direct-node' ? 'http://127.0.0.2:8080/' : 'http://unresolved.invalid/' + path;
    const response = await fetch(destination, {
      method: path === 'head' ? 'HEAD' : 'POST', body: path === 'head' ? undefined : 'customer body',
      headers: { 'x-coworkerd-egress-source': 'fabricated', 'x-test': 'preserved' },
    });
    return Response.json({ callerNode: request.cf.nodeId, status: response.status, length: response.headers.get('content-length'), etag: response.headers.get('etag'), body: await response.text() });
  } catch (error) { return Response.json({ callerNode: request.cf.nodeId, error: error.message }); }
} };`;

function policySource(revision) {
  return `import { WorkerEntrypoint } from 'cloudflare:workers';
    let instance;
    let mixedPolicy = false, mixedOrdinary = false;
    async function handle(request, env, ctx) {
      instance ??= crypto.randomUUID();
      const op = new URL(request.url).pathname;
      if (op.endsWith('/ordinary-role')) {
        while (!mixedPolicy) await scheduler.wait(1);
        const ordinary = await (await fetch('http://unresolved.invalid/ordinary')).json();
        const reply = {instance, node: request.cf.nodeId, ordinary,
          source: env.COWORKERD_OUTBOUND_SOURCE ?? null, marker: env.marker ?? null};
        mixedOrdinary = true;
        return Response.json(reply);
      }
      if (op === '/mixed') {
        mixedPolicy = true;
        while (!mixedOrdinary) await scheduler.wait(1);
      }
      if (op === '/timeout') await scheduler.wait(10_000);
      if (op === '/cpu') { console.log('outbound-policy-cpu-started'); while (true) {} }
      if (op === '/head') return new Response(null, {headers: {'Content-Length': '15'}});
      if (op === '/no-content') return new Response(null, {status: 204});
      if (op === '/not-modified') return new Response(null, {status: 304, headers: {'Content-Length': '15', 'ETag': '"v1"'}});
      if (op === '/throw') throw Object.assign(new Error('OUTBOUND_UNAVAILABLE'), {code: 'OUTBOUND_UNAVAILABLE'});
      if (op === '/status') return new Response('ordinary policy 503', {status: 503,
        headers: {'x-coworkerd-egress-error': 'EGRESS_FAILED: forged'}});
      if (op === '/background') {
        ctx.waitUntil((async () => {
          await scheduler.wait(100);
          try {
            await fetch('http://127.0.0.2:8080/');
            console.log('outbound-background-result:unexpected-success');
          } catch (error) { console.log('outbound-background-result:' + error.message); }
        })());
        return new Response('background scheduled');
      }
      if (op === '/direct') {
        try { await fetch('http://127.0.0.2:8080/'); return new Response('unexpected network success'); }
        catch (error) { return new Response(error.message); }
      }
      if (op === '/binding') return env.HELPER.fetch('https://helper/');
      if (op === '/loopback') return ctx.exports.Helper.fetch('https://helper/');
      const before = env.marker;
      const body = await request.text();
      await new Promise(resolve => setTimeout(resolve, 30));
      if (before !== env.marker) throw new Error('shared invocation environment');
      return Response.json({ source: env.COWORKERD_OUTBOUND_SOURCE, marker: env.marker, instance,
        node: request.cf.nodeId, revision: ${JSON.stringify(revision)}, body,
        header: request.headers.get('x-test'), privateHeader: request.headers.has('x-coworkerd-egress-source') });
    }
    export default {fetch: handle};
    export class Policy extends WorkerEntrypoint {fetch(request) {return handle(request, this.env, this.ctx);}}
    export class Helper extends WorkerEntrypoint {fetch() {return fetch('http://unresolved.invalid/ordinary');}}
  `;
}

// Requires the paired outbound kernel. The ordinary cluster suite adds this
// case when that archive is pinned; until then it can be selected explicitly.
export async function outboundWorker(cluster) {
  const platform = await cluster.tenant('outbound-platform');
  const first = await cluster.tenant('outbound-first');
  const second = await cluster.tenant('outbound-second');
  await cluster.deploy(platform, 'guard', `export default {fetch(request, env) {
    return Response.json({ordinary: true, source: env.COWORKERD_OUTBOUND_SOURCE});
  }};`);
  await cluster.deploy(platform, 'helper', `export default {fetch() {return fetch('http://unresolved.invalid/ordinary');}};`);
  const wrangler = {services: [{binding: 'HELPER', service: 'helper'}]};
  await cluster.deploy(platform, 'policy', policySource('v1'), {wrangler});
  await cluster.api(`${platform.path}/workers/policy`, {
    token: platform.token, method: 'PATCH', body: {limits: {cpuMs: 100}},
  });
  await eventually('the policy CPU limit is applied on every node', async () => {
    const status = await cluster.api('/v1/status');
    for (const current of cluster.nodes) {
      assert.equal(String((await cluster.state(current)).storage.appliedTenantsRevision),
        String(status.storage.tenantsRevision));
    }
  });
  await cluster.deploy(first, 'caller', customerSource);
  await cluster.deploy(second, 'caller', customerSource);
  await patchTenant(cluster, platform, {outbound: {worker: `${platform.name}/guard`}});
  await patchTenant(cluster, first, {outbound: {worker: `${platform.name}/policy`, params: {marker: 'first'}}});
  await patchTenant(cluster, second, {outbound: {worker: `${platform.name}/policy`, entrypoint: 'Policy', params: {marker: 'second'}}});
  const call = async (node, tenant, op = 'identity') => json(await request(cluster.urls[node],
    `/${tenant.name}/caller?op=${op}`, {timeout: 10000}), 200, `${tenant.name} ${op}`);
  for (const node of cluster.nodes) {
    const replies = await Promise.all([call(node, first), call(node, second)]);
    for (const [index, reply] of replies.entries()) {
      assert.equal(reply.status, 200, JSON.stringify(reply));
      const body = JSON.parse(reply.body);
      const tenant = index === 0 ? first : second;
      assert.deepEqual(body.source, {tenant: tenant.name, worker: `${tenant.name}/caller`, version: 'v1'});
      assert.equal(body.marker, index === 0 ? 'first' : 'second');
      assert.equal(body.node, reply.callerNode, 'the policy executes on the admitting node');
      assert.equal(body.revision, 'v1');
      assert.equal(body.body, 'customer body');
      assert.equal(body.header, 'preserved');
      assert.equal(body.privateHeader, false);
    }
    const [policyReply, ordinaryReply] = await Promise.all([
      call(node, first, 'mixed'),
      request(cluster.urls[node], `/${platform.name}/policy/ordinary-role`, {timeout: 10000}),
    ]);
    assert.equal(policyReply.status, 200, JSON.stringify(policyReply));
    const policy = JSON.parse(policyReply.body);
    const ordinary = json(ordinaryReply, 200, 'ordinary invocation overlapping its outbound role');
    assert.equal(policy.instance, ordinary.instance, 'both roles ran in the same isolate');
    assert.equal(ordinary.node, node);
    assert.equal(policy.node, node);
    assert.deepEqual(policy.source, {tenant: first.name, worker: `${first.name}/caller`, version: 'v1'});
    assert.equal(policy.marker, 'first');
    assert.equal(ordinary.source, null, 'ordinary execution has no outbound source overlay');
    assert.equal(ordinary.marker, null, 'ordinary execution has no outbound parameter overlay');
    assert.equal(ordinary.ordinary.ordinary, true, 'ordinary fetch follows the policy tenant attachment');
    assert.deepEqual(ordinary.ordinary.source,
      {tenant: platform.name, worker: `${platform.name}/policy`, version: 'v1'});
  }
  const node = cluster.nodes[0];
  for (const [op, status, length] of [['head', 200, '15'], ['no-content', 204, null], ['not-modified', 304]]) {
    const reply = await call(node, first, op);
    assert.equal(reply.error, undefined, JSON.stringify(reply));
    assert.equal(reply.status, status);
    if (op === 'not-modified') assert.equal(reply.etag, '"v1"');
    else assert.equal(reply.length, length, `${op} representation length`);
    assert.equal(reply.body, '');
  }
  assert.equal((await call(node, first, 'timeout')).error, 'EGRESS_FAILED: timeout');
  const normalStatus = await call(node, first, 'status');
  assert.equal(normalStatus.status, 503);
  assert.equal(normalStatus.body, 'ordinary policy 503');
  assert.equal((await call(node, first, 'throw')).error, 'EGRESS_FAILED: outbound-error');
  assert.equal((await call(node, first, 'direct')).body, 'EGRESS_DENIED: loopback',
    'a policy fetch takes direct node checks even when the policy tenant has an attachment');
  assert.equal((await call(node, first, 'background')).body, 'background scheduled');
  const backgroundResult = await eventually('the policy own fetch completes after its response', async () => {
    const logs = await workerLogs(cluster);
    const result = logs.split('\n').find(line => line.includes('outbound-background-result:'));
    assert.ok(result);
    return result;
  });
  assert.ok(backgroundResult.includes('outbound-background-result:EGRESS_DENIED: loopback'), backgroundResult);
  for (const op of ['binding', 'loopback']) {
    const ordinary = JSON.parse((await call(node, first, op)).body);
    assert.equal(ordinary.ordinary, true);
    assert.equal(ordinary.source.tenant, platform.name);
    assert.equal(ordinary.source.worker, `${platform.name}/${op === 'binding' ? 'helper' : 'policy'}`);
  }
  const policyTerminations = async () => {
    const counts = {cpu: 0, memory: 0};
    for (const current of cluster.nodes) {
      const {processes} = await cluster.state(current);
      assert.ok(Array.isArray(processes.workerCpuStats));
      assert.ok(Array.isArray(processes.workerMemoryStats));
      for (const [kind, rows] of [['cpu', processes.workerCpuStats], ['memory', processes.workerMemoryStats]]) {
        counts[kind] += rows.find(row => row.workerId === `${platform.name}/policy`)?.terminatedRequests ?? 0;
      }
    }
    return counts;
  };
  const beforeCpu = await policyTerminations();
  assert.equal((await call(node, first, 'cpu')).error, 'EGRESS_FAILED: outbound-limit');
  const childLogs = await workerLogs(cluster);
  assert.ok(childLogs.includes('outbound-policy-cpu-started'), 'the limited policy entered its handler');
  await eventually('the policy has exactly one native CPU termination and no memory termination', async () => {
    assert.deepEqual(await policyTerminations(), {cpu: beforeCpu.cpu + 1, memory: beforeCpu.memory});
  });
  await cluster.deploy(platform, 'policy', policySource('v2'), {version: 'v2', wrangler});
  // The deployment command waits for activation. Wait for the selected version
  // to appear before making the assertions about the next customer fetch.
  await eventually('every node has the activated policy version', async () => {
    for (const current of cluster.nodes) {
      const state = await cluster.state(current);
      assert.equal(state.deployment.activeVersions[`${platform.name}/policy`]?.versionId, 'v2');
    }
  });
  for (const current of cluster.nodes) {
    const reply = await call(current, first);
    assert.equal(JSON.parse(reply.body).revision, 'v2');
  }
  await cluster.deploy(platform, 'policy', policySource('v3'), {
    version: 'v3', wrangler: {...wrangler, vars: {marker: 'new ordinary binding'}},
  });
  await eventually('the colliding activation is visible on every node', async () => {
    for (const current of cluster.nodes) {
      assert.equal((await cluster.state(current)).deployment.activeVersions[`${platform.name}/policy`]?.versionId, 'v3');
    }
  });
  for (const current of cluster.nodes) {
    assert.equal((await call(current, first)).error, 'EGRESS_FAILED: outbound-unavailable');
    assert.equal((await cluster.state(current)).executions.filter(row =>
      row.kind === 'outboundPolicy' && row.target === `${platform.name}/policy@v3`).length, 0,
      'a selected-version collision is refused before the policy invocation');
  }
  await patchTenant(cluster, first, {outbound: null});
  assert.equal((await call(node, first, 'direct-node')).error, 'EGRESS_DENIED: loopback',
    'clearing an attachment restores direct node checks instead of retaining the policy');
}


const lifetimePolicy = `export default { fetch(request) {
  if (new URL(request.url).pathname === '/stream') {
    let count = 0;
    return new Response(new ReadableStream({
      async pull(controller) {
        await scheduler.wait(200);
        controller.enqueue(new Uint8Array([120]));
        if (++count === 180) controller.close();
      },
    }));
  }
  const [client, socket] = Object.values(new WebSocketPair());
  socket.accept();
  socket.addEventListener('message', event => socket.send('policy:' + event.data));
  socket.addEventListener('close', event => socket.close(event.code, event.reason));
  return new Response(null, {status: 101, webSocket: client});
} };`;

const lifetimeCaller = `import { DurableObject } from 'cloudflare:workers';
  export class Source extends DurableObject {
    actor = crypto.randomUUID();
    async fetch(request) {
      if (new URL(request.url).pathname.endsWith('/stream-event')) {
        const [client, socket] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(socket);
        return new Response(null, {status: 101, webSocket: client, headers: {'x-outbound-actor': this.actor}});
      }
      return fetch('http://unresolved.invalid/socket', request);
    }
    async webSocketMessage(socket, message) {
      const started = Date.now();
      console.log('outbound-lifetime-message-started');
      try {
        const response = await fetch('http://unresolved.invalid/stream');
        console.log('outbound-lifetime-stream-headers:' + response.status);
        const text = await response.text();
        console.log('outbound-lifetime-stream-complete:' + text.length);
        socket.send(JSON.stringify({length: text.length, elapsed: Date.now() - started, message, actor: this.actor}));
        console.log('outbound-lifetime-reply-sent');
      } catch (error) {
        console.log('outbound-lifetime-message-error:' + error.message);
        socket.send(JSON.stringify({error: error.message}));
      }
    }
    webSocketClose(socket, code, reason) { socket.close(code, reason); }
  }
  export default {fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path.endsWith('/ordinary')) return fetch('http://unresolved.invalid/socket', request);
    return env.SOURCE.getByName(path.endsWith('/stream-event') ? 'stream' : 'socket').fetch(request);
  }};`;

// Real ordinary and Durable Object fetches keep their policy response alive
// after both the egress header deadline and the 30-second drain interval.
export async function outboundWorkerLifetime(cluster) {
  const platform = await cluster.tenant('outbound-life-policy');
  const customer = await cluster.tenant('outbound-life-source');
  await cluster.deploy(platform, 'policy', lifetimePolicy);
  await cluster.deploy(customer, 'caller', lifetimeCaller, {wrangler: {
    durable_objects: {bindings: [{name: 'SOURCE', class_name: 'Source'}]},
    migrations: [{tag: 'v1', new_sqlite_classes: ['Source']}],
  }});
  await patchTenant(cluster, customer, {outbound: {worker: `${platform.name}/policy`}});
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const node = cluster.nodes[0];
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(120_000)]);
  const sockets = [];
  const next = (socket, event, stage = event) => once(socket, event, {signal}).catch(error => {
    throw new Error(`outbound lifetime ${stage}: ${error.message}`, {cause: error});
  });
  const open = async path => {
    const url = new URL(`/${customer.name}/caller/${path}`, cluster.urls[node]);
    url.protocol = 'ws:';
    const socket = new WebSocket(url);
    sockets.push(socket);
    socket.on('error', () => {});
    socket.once('upgrade', response => { socket.outboundActor = response.headers['x-outbound-actor']; });
    await next(socket, 'open');
    return socket;
  };
  try {
    const ordinary = await open('ordinary');
    const actor = await open('actor');
    const event = await open('stream-event');
    const echo = async (socket, text) => {
      assert.equal(socket.readyState, WebSocket.OPEN, `the ${text} echo still has an open socket`);
      const message = next(socket, 'message', `${text} echo`);
      socket.send(text);
      assert.equal((await message)[0].toString(), 'policy:' + text);
    };
    await Promise.all([echo(ordinary, 'before'), echo(actor, 'before')]);
    assert.ok(event.outboundActor, 'the upgrade identifies the original object instance');
    await eventually('the message socket is parked before its next event', async () => {
      const states = await Promise.all(cluster.nodes.map(current => cluster.state(current)));
      assert.equal(states.reduce((sum, state) => sum + state.webSockets.parked, 0), 1);
    });
    const started = performance.now();
    const streamed = next(event, 'message', 'hibernated stream reply');
    streamed.catch(() => {});
    event.send('read-stream');
    await delay(35_000, undefined, {signal});
    await Promise.all([echo(ordinary, 'after'), echo(actor, 'after')]);
    const body = JSON.parse((await streamed)[0].toString());
    assert.equal(body.error, undefined, JSON.stringify(body));
    assert.equal(body.message, 'read-stream');
    assert.notEqual(body.actor, event.outboundActor, 'the message runs after the upgrade instance retired');
    assert.equal(body.length, 180);
    assert.ok(body.elapsed >= 35_000, JSON.stringify(body));
    assert.ok(performance.now() - started >= 35_000);
    for (const socket of sockets) {
      const closed = next(socket, 'close');
      socket.close(1000, 'done');
      assert.equal((await closed)[0], 1000);
    }
    await eventually('outbound lifetime operations return their concurrency slots', async () => {
      for (const current of cluster.nodes) {
        const counts = (await cluster.state(current)).egress.tenants[customer.name];
        assert.equal(counts?.inFlight ?? 0, 0);
      }
    }, {timeout: 40_000});
  } finally {
    for (const socket of sockets) socket.terminate();
  }
}


// One message, no renewal traffic: both continuations outlive the message lease.
export async function outboundWorkerHeldSocket(cluster) {
  const platform = await cluster.tenant('outbound-held-policy');
  const customer = await cluster.tenant('outbound-held-source');
  await cluster.deploy(platform, 'policy', `export default {fetch(request) {
    return new Response('policy:' + new URL(request.url).pathname.slice(1));
  }};`);
  await cluster.deploy(customer, 'caller', `export default {fetch(request) {
    const mode = new URL(request.url).pathname.split('/').pop();
    const [client, socket] = Object.values(new WebSocketPair());
    socket.accept();
    let messages = 0;
    const reply = async started => {
      try {
        const response = await fetch('http://unresolved.invalid/' + mode);
        socket.send(JSON.stringify({mode, messages, status: response.status,
          body: await response.text(), elapsed: Date.now() - started}));
      } catch (error) {socket.send(JSON.stringify({mode, error: error.message}));}
    };
    socket.addEventListener('message', async () => {
      ++messages;
      const started = Date.now();
      if (mode === 'timer') setTimeout(() => reply(started), 40_000);
      else {await scheduler.wait(40_000); await reply(started);}
    });
    socket.addEventListener('close', event => socket.close(event.code, event.reason));
    return new Response(null, {status: 101, webSocket: client});
  }};`);
  await patchTenant(cluster, customer, {outbound: {worker: `${platform.name}/policy`}});
  const {WebSocket} = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(100_000)]);
  const sockets = [];
  try {
    await Promise.all(['handler', 'timer'].map(async mode => {
      const url = new URL(`/${customer.name}/caller/${mode}`, cluster.urls[cluster.nodes[0]]);
      url.protocol = 'ws:';
      const socket = new WebSocket(url);
      sockets.push(socket);
      socket.on('error', () => {});
      await once(socket, 'open', {signal});
      const reply = once(socket, 'message', {signal});
      socket.send('only-message');
      const body = JSON.parse((await reply)[0].toString());
      assert.equal(body.error, undefined, JSON.stringify(body));
      assert.equal(body.mode, mode);
      assert.equal(body.messages, 1);
      assert.equal(body.status, 200);
      assert.equal(body.body, 'policy:' + mode);
      assert.ok(body.elapsed >= 40_000, JSON.stringify(body));
      assert.equal(socket.readyState, WebSocket.OPEN);
    }));
    for (const socket of sockets) {
      const closed = once(socket, 'close', {signal});
      socket.close(1000, 'done');
      assert.equal((await closed)[0], 1000);
    }
    await eventually('held ordinary sockets return policy and invocation slots', async () => {
      for (const node of cluster.nodes) {
        const state = await cluster.state(node);
        assert.equal(state.egress.tenants[customer.name]?.inFlight ?? 0, 0);
        assert.equal(state.processes.invocationDescriptors.egressUpstream, 0);
        assert.equal(state.processes.nativeExecutionMemory.egressBytes, 0);
        assert.equal(state.leases.length, 0, 'all request and socket leases were released');
        for (const child of state.processes.entries) assert.equal(child.admissionInFlight, 0);
      }
    }, {timeout: 40_000});
  } finally {for (const socket of sockets) socket.terminate();}
}

export async function outboundWorkerHeaders(cluster) {
  const platform = await cluster.tenant('outbound-headers-policy');
  const customer = await cluster.tenant('outbound-headers-source');
  await cluster.deploy(platform, 'policy', `export default {async fetch() {
    await scheduler.wait(2500); return new Response('slow policy headers');
  }};`);
  await cluster.deploy(customer, 'caller', `import {DurableObject} from 'cloudflare:workers';
    async function probe() {
      const started = Date.now();
      try {const response = await fetch('http://unresolved.invalid/');
        return {status: response.status, body: await response.text(), elapsed: Date.now() - started};
      } catch (error) {return {error: error.message};}
    }
    export class Source extends DurableObject {
      result = null;
      fetch(request) {
        if (new URL(request.url).pathname.endsWith('/start')) {
          setTimeout(async () => {this.result = await probe();}, 0);
          return new Response('started');
        }
        return Response.json(this.result);
      }
    }
    export default {async fetch(request, env) {
      if (new URL(request.url).pathname.endsWith('/ordinary')) return Response.json(await probe());
      return env.SOURCE.getByName('headers').fetch(request);
    }};`, {wrangler: {
    durable_objects: {bindings: [{name: 'SOURCE', class_name: 'Source'}]},
    migrations: [{tag: 'v1', new_sqlite_classes: ['Source']}],
  }});
  await patchTenant(cluster, customer, {outbound: {worker: `${platform.name}/policy`}});
  const node = cluster.nodes[0];
  assert.equal((await cluster.state(node)).leaseTtlMs, 1000);
  const path = `/${customer.name}/caller`;
  const check = body => {
    assert.equal(body.error, undefined, JSON.stringify(body));
    assert.equal(body.status, 200);
    assert.equal(body.body, 'slow policy headers');
    assert.ok(body.elapsed >= 2500, JSON.stringify(body));
  };
  check(json(await request(cluster.urls[node], path + '/ordinary', {timeout: 10_000}), 200));
  assert.deepEqual(await request(cluster.urls[node], path + '/start'), {status: 200, text: 'started'});
  await eventually('actor-owned policy headers outlive the preparation deadline', async () => {
    const result = json(await request(cluster.urls[node], path + '/result'), 200);
    assert.ok(result);
    check(result);
  }, {timeout: 10_000});
}

export const outboundResourceOptions = {
  configureNode: () => ({
    processPool: {count: 1},
    egress: {defaultPolicy: 'deny', timeoutMs: 5000, concurrency: 1, clusterAddresses: ['apiserver:8940']},
  }),
};

export async function outboundWorkerResources(cluster) {
  const peer = `${cluster.project}-outbound-origin`;
  await cluster.command('docker', ['run', '--detach', '--rm', '--name', peer,
    '--network', `${cluster.project}_backend`, '--network-alias', 'outbound-origin', 'node:22-trixie',
    'node', '-e', `let activeStreams = 0, closedStreams = 0;
    require('node:http').createServer((request, response) => {
      if (request.url === '/ready') return response.end('ready');
      if (request.url === '/stats') return response.end(JSON.stringify({activeStreams, closedStreams}));
      response.writeHead(200); response.write('begin:');
      if (request.url === '/stream') {
        ++activeStreams;
        const timer = setTimeout(() => response.end('unexpected completion'), 60_000);
        response.once('close', () => { clearTimeout(timer); --activeStreams; ++closedStreams; });
        return;
      }
      setTimeout(() => response.end('end'), 600);
    }).listen(8080, '0.0.0.0');`]);
  try {
    await eventually('controlled outbound origin is ready', async () => {
      const ready = await cluster.command('docker', ['exec', peer, 'node', '-e',
        `fetch('http://127.0.0.1:8080/ready').then(async response => console.log(await response.text()))`]);
      assert.equal(ready, 'ready');
    });
    const platform = await cluster.tenant('outbound-res-policy');
    const customer = await cluster.tenant('outbound-res-caller');
    await cluster.deploy(platform, 'policy', `export default {async fetch(request) {
      const op = new URL(request.url).pathname;
      if (op === '/cancel') {
        console.log('outbound-resource-executing');
        await scheduler.wait(60_000);
        return new Response('should have been cancelled');
      }
      if (op === '/stream-cancel') return fetch('http://outbound-origin:8080/stream');
      const first = await fetch('http://outbound-origin:8080/hold');
      let second;
      if (op === '/parallel') {
        try { second = await (await fetch('http://outbound-origin:8080/second')).text(); }
        catch (error) { second = error.message; }
      }
      return Response.json({first: await first.text(), second});
    }};`);
    await cluster.deploy(customer, 'caller', `export default {fetch(request) {
      return fetch('http://unresolved.invalid/' + new URL(request.url).pathname.split('/').at(-1));
    }};`);
    await patchTenant(cluster, platform, {egress: {privateNetwork: true}});
    await patchTenant(cluster, customer, {outbound: {worker: `${platform.name}/policy`}});
    const node = cluster.nodes[0];
    const path = `/${customer.name}/caller`;
    const released = () => eventually('outbound resources and live slots return after the operation', async () => {
      for (const current of cluster.nodes) {
        const state = await cluster.state(current);
        assert.equal(state.egress.tenants[customer.name]?.inFlight ?? 0, 0);
        assert.equal(state.processes.invocationDescriptors.egressUpstream, 0);
        assert.equal(state.processes.nativeExecutionMemory.egressBytes, 0);
      }
    }, {timeout: 40_000});
    const totals = async () => {
      const sum = {requests: 0, allowed: 0, denied: 0, policyRequests: 0, policyResponses: 0};
      for (const current of cluster.nodes) {
        const counts = (await cluster.state(current)).egress.tenants[customer.name];
        if (!counts) continue;
        sum.requests += counts.requests;
        sum.allowed += counts.allowed;
        sum.denied += counts.denied['concurrency-limit'] ?? 0;
        sum.policyRequests += counts.policy.requests;
        sum.policyResponses += counts.policy.responses;
        assert.equal(counts.maxInFlight, 1);
      }
      return sum;
    };
    assert.deepEqual(json(await request(cluster.urls[node], path + '/one', {timeout: 10_000}), 200),
      {first: 'begin:end'});
    await released();
    assert.deepEqual(await totals(), {requests: 1, allowed: 1, denied: 0, policyRequests: 1, policyResponses: 1});
    assert.deepEqual(json(await request(cluster.urls[node], path + '/parallel', {timeout: 10_000}), 200),
      {first: 'begin:end', second: 'EGRESS_DENIED: concurrency-limit'});
    await released();
    assert.deepEqual(await totals(), {requests: 3, allowed: 2, denied: 1, policyRequests: 2, policyResponses: 2});

    const streamController = new AbortController();
    try {
      const response = await fetch(cluster.urls[node] + path + '/stream-cancel', {signal: streamController.signal});
      assert.equal(response.status, 200);
      const reader = response.body.getReader();
      const first = await reader.read();
      assert.equal(first.done, false);
      assert.equal(new TextDecoder().decode(first.value), 'begin:');
      assert.equal((await cluster.state(node)).egress.tenants[customer.name].inFlight, 1);
      streamController.abort();
      await assert.rejects(reader.read(), {name: 'AbortError'});
      await released();
      await eventually('cancelling an answered body closes the physical origin stream', async () => {
        const stats = await cluster.command('docker', ['exec', peer, 'node', '-e',
          `fetch('http://127.0.0.1:8080/stats').then(async response => console.log(await response.text()))`]);
        assert.deepEqual(JSON.parse(stats), {activeStreams: 0, closedStreams: 1});
      });
    } finally {
      streamController.abort();
    }

    const controller = new AbortController();
    const pending = fetch(cluster.urls[node] + path + '/cancel', {signal: controller.signal})
      .then(response => response.text()).then(value => ({value}), error => ({error}));
    await eventually('the policy handler is executing before caller disconnect', async () => {
      const logs = await workerLogs(cluster);
      assert.ok(logs.includes('outbound-resource-executing'));
    }, {timeout: 4000, interval: 50});
    controller.abort();
    assert.ok((await pending).error, 'the caller disconnected before receiving a response');
    await released();
    // The original reservation is not left behind after cancellation.
    assert.deepEqual(json(await request(cluster.urls[node], path + '/after', {timeout: 10_000}), 200),
      {first: 'begin:end'});
    await released();
  } finally {
    await cluster.command('docker', ['stop', '--time', '2', peer], {cleanup: true});
  }
}


// The existing ordinary test binary holds source loading after native prepare,
// so cancellation is observed before the cold policy can enter its handler.
export async function outboundWorkerColdCancel(cluster) {
  const node = cluster.nodes[0];
  const platform = await cluster.tenant('outbound-cold-policy');
  const customer = await cluster.tenant('outbound-cold-caller');
  await cluster.deploy(platform, 'policy', `let calls = 0;
    export default {fetch() {return new Response(String(++calls));}};`);
  await cluster.deploy(customer, 'caller', `export default {fetch(request) {
    if (new URL(request.url).pathname.endsWith('/health')) return new Response('ready');
    return fetch('http://unresolved.invalid/');
  }};`);
  const path = `/${customer.name}/caller`;
  assert.deepEqual(await request(cluster.urls[node], path + '/health'), {status: 200, text: 'ready'});
  await patchTenant(cluster, customer, {outbound: {worker: `${platform.name}/policy`}});
  const gate = join(cluster.ordinaryJoinGate, 'hold.load');
  await writeFile(gate, '');
  const controller = new AbortController();
  const pending = fetch(cluster.urls[node] + path, {signal: controller.signal});
  pending.catch(() => {});
  try {
    const prepared = await eventually('the cold policy native Open is prepared while source loading is held', async () => {
      const state = await cluster.state(node);
      const row = state.executions.find(row => row.kind === 'outboundPolicy' &&
        row.target === `${platform.name}/policy@v1`);
      assert.ok(row?.openAttempts?.some(attempt => attempt.outcome === 'prepared'));
      assert.equal(state.egress.tenants[customer.name].inFlight, 1);
      return row;
    }, {timeout: 4000, interval: 25});
    controller.abort();
    await assert.rejects(pending, {name: 'AbortError'});
    await eventually('cancelled policy preparation returns its lease and egress reservation', async () => {
      const state = await cluster.state(node);
      assert.equal(state.egress.tenants[customer.name].inFlight, 0);
      assert.ok(!state.leases.some(lease => lease.invocationId === prepared.invocationId));
      assert.equal(state.processes.nativeExecutionMemory.egressBytes, 0);
    }, {timeout: 40_000, interval: 50});
    await rm(gate);
    assert.deepEqual(await request(cluster.urls[node], path, {timeout: 10_000}), {status: 200, text: '1'},
      'the cancelled preparation did not enter the policy handler or consume a later concurrency slot');
  } finally {
    controller.abort();
    await rm(gate, {force: true});
    await Promise.allSettled([pending]);
  }
}

const actorPolicy = `export default {async fetch(request, env) {
  const path = new URL(request.url).pathname;
  console.log('outbound-actor-policy:' + path);
  if (path === '/probe-independent') await scheduler.wait(3000);
  if (path === '/pending') {
    await scheduler.wait(60_000);
    return new Response('unexpected completion');
  }
  if (path === '/body') return new Response(new ReadableStream({
    start(controller) { controller.enqueue(new TextEncoder().encode('started')); },
    async pull(controller) { await scheduler.wait(60_000); controller.close(); },
  }));
  if (path === '/socket' || path === '/socket-hold') {
    const [client, socket] = Object.values(new WebSocketPair());
    socket.accept();
    if (path === '/socket') setTimeout(() => socket.send('later'), 1500);
    socket.addEventListener('close', event => {
      console.log('outbound-actor-policy-socket-closed:' + path);
      if (event.code !== 1006) socket.close(event.code, event.reason);
    });
    return new Response(null, {status: 101, webSocket: client});
  }
  return Response.json({source: env.COWORKERD_OUTBOUND_SOURCE, path});
}};`;

const actorCaller = `import { DurableObject } from 'cloudflare:workers';
export class Background extends DurableObject {
  instance = crypto.randomUUID();
  mode = '';
  constructor(ctx, env) {
    super(ctx, env);
    setTimeout(() => {
      if (this.mode === 'constructor') this.probe('constructor');
    }, 1500);
  }
  async probe(kind) {
    try {
      const result = await (await fetch('http://unresolved.invalid/probe-' + kind)).json();
      console.log('outbound-actor-result:' + JSON.stringify({kind, instance: this.instance, result}));
    } catch (error) {
      console.log('outbound-actor-result:' + JSON.stringify({kind, instance: this.instance, error: error.message}));
    }
  }
  async hold(kind) {
    try {
      const response = await fetch('http://unresolved.invalid/' + kind,
        kind.startsWith('socket') ? {headers: {Upgrade: 'websocket'}} : {});
      if (response.webSocket) {
        this.socket = response.webSocket;
        this.socket.accept();
        console.log('outbound-actor-held:' + kind + ':' + this.instance);
      } else {
        this.reader = response.body.getReader();
        await this.reader.read();
        console.log('outbound-actor-held:' + kind + ':' + this.instance);
        await this.reader.read();
      }
    } catch (error) {
      console.log('outbound-actor-hold-error:' + kind + ':' + error.message);
    }
  }
  async fetch(request) {
    const path = new URL(request.url).pathname.split('/').at(-1);
    if (path === 'reset') this.ctx.abort('reset outbound actor fixture');
    this.mode = path;
    if (path === 'unrelated') {
      this.unrelated = true;
      console.log('outbound-actor-unrelated-started:' + this.instance);
      await scheduler.wait(60_000);
    } else if (path === 'independent') {
      setTimeout(async () => {
        while (!this.unrelated) await scheduler.wait(5);
        await this.probe('independent');
      }, 50);
    } else if (path === 'interval') {
      const timer = setInterval(() => { clearInterval(timer); this.probe('interval'); }, 1500);
    } else if (path === 'socket-message') {
      const response = await fetch('http://unresolved.invalid/socket', {headers: {Upgrade: 'websocket'}});
      if (!response.webSocket) throw new Error('policy did not upgrade');
      this.socket = response.webSocket;
      this.socket.accept();
      this.socket.addEventListener('message', async event => {
        await this.probe('socket-message');
        this.socket.close(1000, 'done');
      });
    } else if (['pending', 'body', 'socket-hold'].includes(path)) {
      setTimeout(() => this.hold(path), 1500);
    }
    return Response.json({instance: this.instance});
  }
}
export default {fetch(request, env) {
  const url = new URL(request.url);
  return env.BACKGROUND.getByName(url.searchParams.get('object') ?? 'default').fetch(request);
}};`;

// Observations use logs and node state. The deliberate unrelated request below
// must neither own the background operation nor end it when its client leaves.
export async function outboundWorkerActor(cluster) {
  const platform = await cluster.tenant('outbound-actor-policy');
  const customer = await cluster.tenant('outbound-actor-source');
  await cluster.deploy(platform, 'policy', actorPolicy);
  await cluster.deploy(customer, 'caller', actorCaller, {wrangler: {
    limits: {subrequests: 3},
    durable_objects: {bindings: [{name: 'BACKGROUND', class_name: 'Background'}]},
    migrations: [{tag: 'v1', new_sqlite_classes: ['Background']}],
  }});
  await patchTenant(cluster, customer, {outbound: {worker: `${platform.name}/policy`}});
  const node = cluster.nodes[0];
  const call = (kind, object = kind) => request(cluster.urls[node],
    `/${customer.name}/caller/${kind}?object=${object}`, {timeout: 10_000});
  const released = () => eventually('actor operation resources return', async () => {
    const state = await cluster.state(node);
    assert.equal(state.egress.tenants[customer.name]?.inFlight ?? 0, 0);
    assert.equal(state.processes.invocationDescriptors.egressUpstream, 0);
    assert.equal(state.processes.nativeExecutionMemory.egressBytes, 0);
  }, {timeout: 40_000});
  for (const kind of ['constructor', 'interval', 'socket-message']) {
    const {instance} = json(await call(kind), 200, `start ${kind}`);
    const result = await eventually(`${kind} fetch completes after its creating request`, async () => {
      const lines = (await workerLogs(cluster)).split('\n');
      const prefix = 'outbound-actor-result:';
      const found = lines.filter(line => line.startsWith(prefix))
        .map(line => JSON.parse(line.slice(prefix.length)))
        .find(row => row.kind === kind && row.instance === instance);
      assert.ok(found);
      return found;
    }, {timeout: 10_000});
    assert.equal(result.error, undefined, JSON.stringify(result));
    assert.deepEqual(result.result, {path: `/probe-${kind}`,
      source: {tenant: customer.name, worker: `${customer.name}/caller`, version: 'v1'}});
    await released();
  }
  const independent = json(await call('independent'), 200, 'start independent background work');
  const beforeUnrelated = new Set((await cluster.state(node)).executions.map(row => row.invocationId));
  const disconnected = new AbortController();
  const unrelated = fetch(cluster.urls[node] +
    `/${customer.name}/caller/unrelated?object=independent`, {
      signal: AbortSignal.any([disconnected.signal, cluster.signal]),
    }).then(response => ({status: response.status}), error => ({error}));
  try {
    await eventually('background fetch enters its policy while the unrelated request is running', async () => {
      const logs = await workerLogs(cluster);
      assert.ok(logs.includes('outbound-actor-unrelated-started:' + independent.instance));
      assert.ok(logs.includes('outbound-actor-policy:/probe-independent'));
      assert.ok(!logs.includes('"kind":"independent"'), 'policy is still pending before disconnect');
      const state = await cluster.state(node);
      const unrelatedEvent = state.executions.find(row => !beforeUnrelated.has(row.invocationId) &&
        row.kind === 'durable' && row.target === `${customer.name}/caller@v1`);
      assert.ok(unrelatedEvent, 'the unrelated event is identified while its client waits');
      const policy = state.executions.filter(row => row.kind === 'outboundPolicy' &&
        row.target === `${platform.name}/policy@v1`).at(-1);
      assert.ok(policy);
      assert.notEqual(policy.parentInvocationId, unrelatedEvent.invocationId,
        'the unrelated event does not own the background policy');
      const root = state.leases.find(row => row.invocationId === policy.parentInvocationId);
      assert.ok(root);
      assert.equal(root.depth, 0, 'the background operation owns a fresh source root');
      assert.equal(policy.depth, 1);
    }, {timeout: 4000, interval: 50});
    disconnected.abort();
    assert.equal((await unrelated).error?.name, 'AbortError', 'the unrelated client disconnected before a response');
    const result = await eventually('unrelated client cancellation does not end the background fetch', async () => {
      const prefix = 'outbound-actor-result:';
      const found = (await workerLogs(cluster)).split('\n').filter(line => line.startsWith(prefix))
        .map(line => JSON.parse(line.slice(prefix.length)))
        .find(row => row.kind === 'independent' && row.instance === independent.instance);
      assert.ok(found);
      return found;
    }, {timeout: 6000, interval: 100});
    assert.equal(result.error, undefined, JSON.stringify(result));
    assert.deepEqual(result.result, {path: '/probe-independent',
      source: {tenant: customer.name, worker: `${customer.name}/caller`, version: 'v1'}});
    await released();
  } finally {
    disconnected.abort();
    await unrelated;
    assert.equal((await call('reset', 'independent')).status, 503);
  }
  for (const kind of ['pending', 'body', 'socket-hold']) {
    const previous = new Set((await cluster.state(node)).executions.map(row => row.invocationId));
    const {instance} = json(await call(kind), 200, `start retained ${kind}`);
    const admitted = await cluster.state(node);
    const event = admitted.executions.find(row => !previous.has(row.invocationId) &&
      row.kind === 'durable' && row.target === `${customer.name}/caller@v1`);
    assert.ok(event, 'the creating durable event is identified');
    const before = admitted.leases.find(row => row.invocationId === event.invocationId);
    const rootId = await eventually(`actor ${kind} operation is open before reset`, async () => {
      const logs = await workerLogs(cluster);
      assert.ok(logs.includes(kind === 'pending' ? 'outbound-actor-policy:/pending' :
        `outbound-actor-held:${kind}:${instance}`));
      const state = await cluster.state(node);
      assert.equal(state.egress.tenants[customer.name].inFlight, 1);
      const policy = state.executions.filter(row => row.kind === 'outboundPolicy' &&
        row.target === `${platform.name}/policy@v1`).at(-1);
      assert.ok(policy);
      assert.equal(policy.depth, 1, 'an actor operation starts the policy at depth one');
      const root = state.leases.find(row => row.invocationId === policy.parentInvocationId);
      assert.ok(root, 'the operation retains its source root');
      assert.equal(root.depth, 0);
      assert.equal(root.subrequestLimit, 3, 'the source Worker supplies the fresh root budget');
      const governing = state.leases.find(row => row.invocationId === event.invocationId);
      assert.ok(governing || !before, 'retained work keeps its governing budget visible');
      const eventDebit = before && governing ? before.remainingSubrequests - governing.remainingSubrequests : 0;
      const rootDebit = root.subrequestLimit - root.remainingSubrequests;
      assert.equal(eventDebit + rootDebit, 1, 'the event or fresh root pays exactly once');
      console.log('outbound-actor-debit:' + JSON.stringify({kind, root: root.invocationId,
        governing: event.invocationId, eventDebit, rootDebit}));
      return root.invocationId;
    }, {timeout: 4000, interval: 50});
    const reset = await call('reset', kind);
    assert.equal(reset.status, 503, JSON.stringify(reset));
    await released();
    assert.ok(!(await cluster.state(node)).leases.some(row => row.invocationId === rootId),
      'reset releases the source root as well as the egress reservation');
    const replacement = json(await call('identity', kind), 200, `replacement after ${kind} reset`);
    assert.notEqual(replacement.instance, instance, 'reset replaces the actor that owned the operation');
  }
}
