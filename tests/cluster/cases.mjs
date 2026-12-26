import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { on, once } from 'node:events';
import { mkdir, readFile, rename, stat, unlink, writeFile } from 'node:fs/promises';
import { get } from 'node:http';
import { createRequire } from 'node:module';
import { createConnection } from 'node:net';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { assertStatus, durableAnswer, eventually, json, notReady, request, waitForDurableMembership } from './cluster.mjs';
import { drainFinish, drainTraffic } from './drain-continuity.mjs';
import { changePartners, continuation, oldDirectory, retainedFacets, rollingRelease, soleReturn } from './ownership-cases.mjs';
import { ownership, refusedWrite, transition } from './ownership-chain.mjs';
import { forwardingFixedDescriptors } from './descriptor-budget.mjs';
import { directTrial } from './direct-trial.mjs';
import { trialLoadLimits, versionUploadLimits, versionActivationConcurrency } from './version-upload-limits.mjs';
import { nodeModuleVerdicts } from './node-module-verdicts.mjs';
import { nodeModuleGuide } from './node-module-guide.mjs';
import { uploadArchive } from './upload-archive.mjs';
import { pinnedIngress } from './pinned-ingress.mjs';
import { shortLeaseMembership, storePauseLeaseReturn } from './lease-return.mjs';

export { waitForDurableMembership };

function respondWith(value) {
  return `export default { fetch() { return new Response(${JSON.stringify(value)}); } };`;
}

async function assertStreamingStatus(response, status, description) {
  if (response.status === status) return;
  const text = await response.text().catch(error => `Could not read response body: ${error.message}`);
  assertStatus({ status: response.status, text }, status, description);
}

async function versionProvenance(cluster) {
  const status = await cluster.api('/v1/status');
  const legacy = { workerdUpstream: null, patchSeries: null, patchSeriesSha256: null };
  const controlVersion = status.apiserver.version;
  assert.match(controlVersion.workerdCommit, /^(unknown|[0-9a-f]{40})$/);
  for (const [key, value] of Object.entries(legacy)) assert.equal(controlVersion[key], value);

  for (const node of status.nodes) {
    assert.equal(node.reachable, true, node.nodeId);
    const { version } = await cluster.state(node.nodeId);
    assert.equal(version.workerdCommit, controlVersion.workerdCommit);
    for (const [key, value] of Object.entries(legacy)) assert.equal(version[key], value);
    const { version: detail } = await cluster.api(`/v1/nodes/${node.nodeId}`);
    for (const summary of [node.version, detail]) {
      assert.equal(summary.workerdCommit, version.workerdCommit);
      assert.equal(summary.workerdUpstream, null);
      assert.equal(summary.patchSeriesSha256, null);
    }
  }

  const { path, token } = await cluster.tenant('version-test');
  const tenantStatus = await cluster.api('/v1/status', { token });
  for (const node of tenantStatus.nodes) assert.deepEqual(Object.keys(node.version), ['server']);
  // Exercise the API's revocation marker and check that the same status request loses access.
  const { credentials } = await cluster.api(`${path}/credentials`);
  assert.equal(credentials.length, 1);
  await cluster.api(`${path}/credentials/${credentials[0].keyId}`, { method: 'DELETE', token });
  assert.equal((await request(cluster.urls.apiserver, '/v1/status', { token })).status, 401);
}

async function deployment(cluster) {
  const tenant = await cluster.tenant('deploy-test');
  const path = `/${tenant.name}/hello`;
  for (const version of ['v1', 'v2']) {
    const expected = `hello from ${version}`;
    await cluster.deploy(tenant, 'hello', respondWith(expected), { version });
    await eventually(`${version} serves on all three ingresses`, async () => {
      const observed = await Promise.all(cluster.nodes.map(node => request(cluster.urls[node], path)));
      assert.deepEqual(Object.fromEntries(cluster.nodes.map((node, i) => [node, observed[i]])),
        Object.fromEntries(cluster.nodes.map(node => [node, { status: 200, text: expected }])));
    });
  }

  // A static import must load without an email binding or a bundler alias.
  await cluster.deploy(tenant, 'email', `
    import { EmailMessage } from 'cloudflare:email';
    export default {
      async fetch() {
        const { from, to, raw } = new EmailMessage('from@example.com', 'to@example.com', 'hello');
        return Response.json({ from, to, raw: await new Response(raw).text() });
      }
    };
  `, { wrangler: { no_bundle: true } });
  for (const node of cluster.nodes) {
    const message = await eventually(`email serves on ${node}`, async () =>
      json(await request(cluster.urls[node], `/${tenant.name}/email`), 200, node));
    assert.deepEqual(message, {
      from: 'from@example.com', to: 'to@example.com', raw: 'hello',
    });
  }
}

// The module registry a Worker loads on follows its compatibility date and flags, as in upstream workerd: the
// new registry from 2026-11-17 or with new_module_registry on an earlier date, the legacy registry before
// that date or with legacy_module_registry on a later one. Only the new registry gives a module
// import.meta.url, under file:///bundle/.
async function moduleRegistrySelection(cluster) {
  const tenant = await cluster.tenant('registry-test');
  const source = 'export default { fetch() { return new Response(String(import.meta.url)); } };';
  const legacy = /^undefined$/, current = /^file:\/\/\/bundle\/[^/]+\.js$/;
  const selections = [
    ['before', { compatibility_date: '2026-11-16' }, legacy],
    ['from', { compatibility_date: '2026-11-17' }, current],
    ['asked', { compatibility_date: '2026-11-01', compatibility_flags: ['new_module_registry'] }, current],
    ['kept', { compatibility_date: '2026-11-17', compatibility_flags: ['legacy_module_registry'] }, legacy],
  ];
  for (const [name, wrangler, expected] of selections) {
    await cluster.deploy(tenant, name, source, { wrangler });
    await eventually(`${name} serves on all three ingresses`, async () => {
      const observed = await Promise.all(
        cluster.nodes.map(node => request(cluster.urls[node], `/${tenant.name}/${name}`)));
      for (const answer of observed) {
        assert.equal(answer.status, 200, JSON.stringify(answer));
        assert.match(answer.text, expected);
      }
    });
  }
}

// A deployed Worker with nodejs_compat reads its own modules as read-only files under /bundle
// on both module registries, cannot modify /bundle, and keeps /tmp writable.
async function bundleFs(cluster) {
  const tenant = await cluster.tenant('bundle-fs-test');
  const noteText = 'deployed-bundle-note\nsecond-line';
  const binaryBytes = Buffer.from([0x00, 0x11, 0x7f, 0x80, 0xfe, 0xff]);
  const source = `import fs from 'node:fs';
export default {
  fetch() {
    const catchCode = (fn) => { try { fn(); return 'ok'; } catch (e) { return e.code || e.message; } };
    fs.writeFileSync('/tmp/bundle-fs-scratch.txt', 'tmp-ok');
    const tmp = fs.readFileSync('/tmp/bundle-fs-scratch.txt', 'utf8');
    fs.unlinkSync('/tmp/bundle-fs-scratch.txt');
    return Response.json({
      esmHasMarker: fs.readFileSync('/bundle/index.js', 'utf8').includes('bundle-fs-scratch'),
      note: fs.readFileSync('/bundle/sub/note.txt', 'utf8'),
      bin: Array.from(fs.readFileSync('/bundle/sub/raw.bin')),
      writeErr: catchCode(() => fs.writeFileSync('/bundle/new.txt', 'x')),
      unlinkErr: catchCode(() => fs.unlinkSync('/bundle/sub/note.txt')),
      tmp,
      tmpGone: !fs.existsSync('/tmp/bundle-fs-scratch.txt'),
    });
  },
};
`;
  const files = {
    'sub/note.txt': noteText,
    'sub/raw.bin': binaryBytes,
  };
  const selections = [
    ['legacy', { compatibility_date: '2026-11-16', compatibility_flags: ['nodejs_compat'], no_bundle: true, find_additional_modules: true }],
    ['current', { compatibility_date: '2026-11-17', compatibility_flags: ['nodejs_compat'], no_bundle: true, find_additional_modules: true }],
  ];
  for (const [name, wrangler] of selections) {
    await cluster.deploy(tenant, name, source, { wrangler, files });
    await eventually(`${name} reads /bundle on all three ingresses`, async () => {
      const observed = await Promise.all(
        cluster.nodes.map(node => request(cluster.urls[node], `/${tenant.name}/${name}`)));
      for (const answer of observed) {
        assert.equal(answer.status, 200, JSON.stringify(answer));
        const body = JSON.parse(answer.text);
        assert.equal(body.esmHasMarker, true, answer.text);
        assert.equal(body.note, noteText, answer.text);
        assert.deepEqual(body.bin, Array.from(binaryBytes), answer.text);
        assert.notEqual(body.writeErr, 'ok', answer.text);
        assert.notEqual(body.unlinkErr, 'ok', answer.text);
        assert.equal(body.tmp, 'tmp-ok', answer.text);
        assert.equal(body.tmpGone, true, answer.text);
      }
    });
  }
}

async function webSocketAdmission(cluster, { handshakesOnly = false } = {}) {
  const [node, otherNode] = cluster.nodes;
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const source = `export default { async fetch(request) {
    if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response('ready');
    const path = new URL(request.url).pathname;
    if (path.endsWith('/pending')) {
      await new Promise(resolve => setTimeout(resolve, 6000));
      return new Response(null, { status: 403 });
    }
    if (path.endsWith('/decline')) {
      const body = new ReadableStream({ start(controller) {
        controller.enqueue(new TextEncoder().encode('declined'));
        setTimeout(() => controller.close(), 15000);
      } });
      return new Response(body, { status: 403 });
    }
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('close', event => server.close(event.code, event.reason));
    return new Response(null, { status: 101, webSocket: client });
  } };`;
  const first = await cluster.tenant('socket-first');
  const second = await cluster.tenant('socket-second');
  for (const tenant of [first, second]) {
    await cluster.deploy(tenant, 'socket', source);
    await eventually('Worker ready on both ingresses', async () => {
      for (const ingress of [node, otherNode]) {
        assert.deepEqual(await workerCall(cluster, ingress, tenant, 'socket'), { status: 200, text: 'ready' });
      }
    });
  }
  const sockets = [];
  const url = (ingress, tenant, suffix = '') => new URL(`/${tenant.name}/socket${suffix}`, cluster.urls[ingress]);
  const waitFor = (socket, event) => once(socket, event, { signal: AbortSignal.timeout(5000) });
  function connect(ingress, tenant, suffix) {
    const target = url(ingress, tenant, suffix);
    target.protocol = 'ws:';
    const socket = new WebSocket(target);
    socket.on('error', () => {});
    sockets.push(socket);
    return socket;
  }
  async function open(ingress, tenant) {
    const socket = connect(ingress, tenant);
    const failed = new AbortController();
    socket.once('unexpected-response', (_request, response) => {
      void (async () => {
        let body = '';
        try {
          for await (const chunk of response) body += chunk;
          failed.abort(new Error(`WebSocket handshake got HTTP ${response.statusCode} for ${tenant.name}: ${body}`));
        } catch (error) {
          failed.abort(error);
        }
      })();
    });
    try {
      await once(socket, 'open', { signal: AbortSignal.any([failed.signal, AbortSignal.timeout(5000)]) });
    } catch (error) {
      throw failed.signal.reason ?? error;
    }
    return socket;
  }
  const decline = tenant => new Promise((resolve, reject) => {
    const request = get(url(node, tenant, '/decline'), {
      headers: { Connection: 'Upgrade', Upgrade: 'websocket', 'Sec-WebSocket-Version': '13',
        'Sec-WebSocket-Key': randomBytes(16).toString('base64') },
    });
    const timeout = setTimeout(() => request.destroy(new Error('upgrade response headers timed out')), 5000);
    request.once('response', response => {
      clearTimeout(timeout);
      resolve(response);
    }).once('error', error => {
      clearTimeout(timeout);
      reject(error);
    }).once('upgrade', (_response, socket) => {
      clearTimeout(timeout);
      socket.destroy();
      reject(new Error('the Worker should refuse the upgrade'));
    });
  });
  const state = async () => (await cluster.state(node)).webSockets;
  const inUse = (count, timeout = 5000) => eventually(`node has ${count} WebSocket reservations`, async () => {
    assert.equal((await state()).inUse, count);
  }, { timeout });
  let streamingDecline;
  let readinessOwnerBytes = 0;
  try {
    if (handshakesOnly) {
      // Readiness HTTP calls can use different receiving owners from upgrades.
      // Start the exact live-upgrade accounting after their idle sessions return.
      await eventually('readiness calls return their native session charges', async () => {
        const current = await cluster.state(node);
        const entries = new Map();
        for (const row of current.executions.filter(row =>
          [first.name, second.name].some(tenant => row.target.startsWith(`${tenant}/socket@`)))) {
          for (const open of row.openAttempts) {
            if (open.nodeOwner === 0) continue;
            const process = current.processes.entries.find(entry =>
              entry.processId === row.processId && entry.generation === row.processGeneration);
            assert.ok(process, 'readiness calls retain the same live process generation');
            const key = `${row.processId}:${row.processGeneration}:${open.nodeOwner}`;
            const address = `unix:${join(current.configuration.stackDirectory, 'run', process.socket)}`;
            // NativeExecutionOwner::ENTRY_BYTES plus the exact parsed destination address.
            entries.set(key, 4096 + Buffer.byteLength(address));
          }
        }
        const cacheBytes = [...entries.values()].reduce((sum, bytes) => sum + bytes, 0);
        const memory = current.processes.nativeExecutionMemory;
        const details = JSON.stringify({ descriptors: current.processes.invocationDescriptors,
          memory, cacheBytes, entries: [...entries] });
        assert.equal(current.webSockets.inUse, 0, details);
        assert.equal(current.processes.invocationDescriptors.native, 0, details);
        assert.equal(memory.sessionBytes, cacheBytes, details);
        assert.equal(memory.attemptBytes, 0, details);
        readinessOwnerBytes = cacheBytes;
      }, { timeout: 5000, interval: 25 });
    }
    const limitedState = await cluster.state(node);
    assert.equal(limitedState.webSockets.limitPerNode, 2);
    const otherState = await cluster.state(otherNode);
    const descriptorLimits = async (member, state) => {
      const output = await cluster.compose(['exec', '-T', member, 'cat', `/proc/${state.server.pid}/limits`]);
      const limits = output.match(/^Max open files\s+(\d+)\s+(\d+)\s/m);
      assert.ok(limits, 'the node reports its descriptor limits');
      return limits.slice(1).map(Number);
    };
    const [soft, hard] = await descriptorLimits(otherNode, otherState);
    const { count, quarantineProcesses } = otherState.processes.configuration;
    const fixedDescriptors = async (member, state) => {
      const { count, quarantineProcesses, durableProcesses } = state.processes.configuration;
      const loops = await cluster.forwardingLoopCount(member);
      const forwarding = forwardingFixedDescriptors(loops);
      // A durable generation owns both ends of its cross-owner parent wake pipe.
      return 512 + 128 * (count + quarantineProcesses + 1 + durableProcesses) + 2 * durableProcesses + forwarding;
    };
    const fixed = await fixedDescriptors(otherNode, otherState);
    assert.equal(otherState.webSockets.limitPerNode, Math.floor((hard - fixed - count - quarantineProcesses) / 2));
    const defaultSoft = Math.max(1024, fixed + count + quarantineProcesses + 2 * otherState.webSockets.limitPerNode);
    assert.equal(soft, defaultSoft, 'the default raises the soft limit for the descriptor-backed ceiling');
    assert.equal(hard, 524288);
    assert.equal(otherState.processes.invocationDescriptors.limit, soft - fixed);
    if (handshakesOnly) {
      const limitedFixed = await fixedDescriptors(node, limitedState);
      const { count, quarantineProcesses } = limitedState.processes.configuration;
      const limitedSoft = Math.max(1024, limitedFixed + count + quarantineProcesses + 2 * limitedState.webSockets.limitPerNode);
      assert.deepEqual(await descriptorLimits(node, limitedState), [limitedSoft, hard]);
      assert.equal(limitedState.processes.invocationDescriptors.limit, limitedSoft - limitedFixed);
    }
    const descriptorState = (places, native) => eventually(`${places} open WebSockets and accounted descriptors`, async () => {
      const state = await cluster.state(node);
      const descriptors = state.processes.invocationDescriptors;
      assert.equal(state.webSockets.inUse, places);
      if (native !== undefined) assert.equal(descriptors.native, native);
      assert.equal(descriptors.acceptedStreamReserve, 32);
      assert.equal(descriptors.peerSessionReserve, 64);
      assert.ok(descriptors.ingress >= places + 1, 'ingress includes both upgrades and this state request');
      const accepted = descriptors.ingress + descriptors.binding + descriptors.egressClient;
      const fromReserve = Math.min(accepted, descriptors.acceptedStreamReserve);
      assert.equal(descriptors.acceptedFromReserve, fromReserve);
      const peerSockets = (descriptors.peerInbound ?? 0) + (descriptors.peerOutbound ?? 0);
      const peerFromReserve = Math.min(peerSockets, descriptors.peerSessionReserve);
      assert.equal(descriptors.peerFromReserve, peerFromReserve);
      assert.equal(descriptors.remaining, Math.max(0,
        descriptors.limit - descriptors.native - accepted + fromReserve - descriptors.egressUpstream - peerSockets + peerFromReserve));
      return descriptors;
    });
    if (handshakesOnly) console.log('Before upgrades', await descriptorState(0));
    const a = await open(node, first);
    if (handshakesOnly) {
      const firstUpgrade = await descriptorState(1);
      assert.equal(firstUpgrade.native, 1);
      console.log('First upgrade', firstUpgrade);
      streamingDecline = await decline(first);
      streamingDecline.on('error', () => {});
      assert.equal(streamingDecline.statusCode, 403);
      const withDecline = await descriptorState(1);
      assert.equal(withDecline.native, firstUpgrade.native, 'the same Worker reuses its live execution session');
      assert.ok(withDecline.ingress >= 3, 'the declined upgrade still owns its streaming HTTP descriptor');
      console.log('Declined upgrade still streaming', withDecline);
    }
    const b = await open(node, second);
    const full = await state();
    assert.equal(full.inUse, 2);
    assert.equal(full.open, 2, 'one relay per same-node connection');
    assert.equal(full.ingress.open, 2);
    assert.equal(full.execution.open, 2);
    assert.deepEqual(full.places, { [first.name]: 1, [second.name]: 1 });
    if (handshakesOnly) {
      assert.equal(streamingDecline.complete, false, 'the declined HTTP response is still streaming');
      console.log('Both upgrades beside the declined response', await descriptorState(2, 2));
      streamingDecline.destroy();
      for (const [client, remaining] of [[a, 1], [b, 0]]) {
        const closed = waitFor(client, 'close');
        client.close(1000, 'done');
        assert.equal((await closed)[0], 1000);
        console.log('After close', await descriptorState(remaining));
      }
      console.log('Idle execution sessions released', await eventually('both idle execution sessions return their charges', async () => {
        const current = await cluster.state(node);
        assert.equal(current.webSockets.inUse, 0);
        assert.equal(current.processes.invocationDescriptors.native, 0);
        const memory = current.processes.nativeExecutionMemory;
        assert.equal(memory.sessionBytes, readinessOwnerBytes,
          'only the exact live-generation receiving-owner cache charge remains');
        assert.equal(memory.attemptBytes, 0);
        return { descriptors: current.processes.invocationDescriptors.native,
          sessionBytes: memory.sessionBytes, attemptBytes: memory.attemptBytes };
      }, { timeout: 5000, interval: 25 }));
      return;
    }
    const denied = await decline(first);
    assert.equal(denied.statusCode, 503);
    let body = '';
    for await (const chunk of denied) body += chunk;
    const { code, reason, limit, inFlight, dispatched, retryable } = JSON.parse(body);
    assert.deepEqual({ code, reason, limit, inFlight, dispatched, retryable },
      { code: 'WEBSOCKET_NODE_CAPACITY', reason: "the node's ingress WebSocket capacity is full",
        limit: 2, inFlight: 2, dispatched: false, retryable: true });
    assert.deepEqual(await workerCall(cluster, node, second, 'socket'), { status: 200, text: 'ready' });
    await open(otherNode, second);

    const closed = waitFor(a, 'close');
    a.close(1000, 'done');
    assert.equal((await closed)[0], 1000);
    await inUse(1);

    const target = url(node, first, '/pending');
    const pending = createConnection({ host: target.hostname, port: Number(target.port), allowHalfOpen: true });
    pending.on('error', () => {});
    try {
      await waitFor(pending, 'connect');
      pending.write([
        `GET ${target.pathname} HTTP/1.1`, `Host: ${target.host}`,
        'Connection: Upgrade', 'Upgrade: websocket', 'Sec-WebSocket-Version: 13',
        `Sec-WebSocket-Key: ${randomBytes(16).toString('base64')}`, '', '',
      ].join('\r\n'));
      await inUse(2);
      // A FIN from a pending upgrade cannot yield a bidirectional relay.
      const disconnectedAt = performance.now();
      pending.end();
      await inUse(1, 1000);
      const releasedIn = performance.now() - disconnectedAt;
      assert.ok(releasedIn < 1000, `pending WebSocket place took ${releasedIn.toFixed(1)} ms to return`);
      console.log(`Pending WebSocket place returned in ${releasedIn.toFixed(1)} ms`);
    } finally {
      pending.destroy();
    }

    const declined = await decline(first);
    declined.on('error', () => {});
    try {
      assert.equal(declined.statusCode, 403);
      await inUse(1);
      assert.equal(declined.complete, false, 'the upgrade place is free while the HTTP body is still streaming');
      assert.equal(declined.destroyed, false);
      await open(node, first);
      await inUse(2);
    } finally {
      declined.destroy();
    }

    b.terminate();
    await inUse(1);
    await open(node, second);
    await inUse(2);
  } finally {
    streamingDecline?.destroy();
    for (const socket of sockets) socket.terminate();
  }
}

export async function webSocketLocalPlacement(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('socket-local');
  await cluster.deploy(tenant, 'child', respondWith('child'));
  await cluster.deploy(tenant, 'socket', `export default { fetch(request, env) {
    if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response('ready');
    const [client, socket] = Object.values(new WebSocketPair());
    socket.accept();
    let sequence = 0;
    socket.addEventListener('message', async ({ data }) => {
      const number = ++sequence;
      if (data !== 'budget') {
        socket.send(number + ':' + data);
        return;
      }
      const first = await env.CHILD.fetch('https://binding.test/');
      const second = await env.CHILD.fetch('https://binding.test/');
      socket.send(JSON.stringify([number, await first.text(), (await second.json()).code]));
    });
    if (!new URL(request.url).pathname.endsWith('/manual-close')) {
      socket.addEventListener('close', event => socket.close(event.code, event.reason));
    }
    return new Response(null, { status: 101, webSocket: client,
      headers: { 'sec-websocket-protocol': 'cow-echo' } });
  } };`, { wrangler: { services: [{ binding: 'CHILD', service: 'child' }], limits: { subrequests: 1 },
    compatibility_flags: ['web_socket_manual_reply_to_close'] } });
  const ready = () => workerCall(cluster, node, tenant, 'socket');
  await eventually('local Worker is ready', async () => {
    assert.deepEqual(await ready(), { status: 200, text: 'ready' });
  });
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const url = new URL(`/${tenant.name}/socket`, cluster.urls[node]);
  url.protocol = 'ws:';
  const next = (socket, event) => once(socket, event, { signal: AbortSignal.timeout(10000) });
  const socket = new WebSocket(url, 'cow-echo');
  try {
    await next(socket, 'open');
    assert.equal(socket.protocol, 'cow-echo');
    await eventually('one relay counts in both roles after local placement', async () => {
      const { webSockets, placement } = await cluster.state(node);
      assert.equal(placement.proxyingIngress, 0);
      assert.equal(webSockets.open, 1);
      assert.equal(webSockets.inUse, 1);
      assert.equal(webSockets.ingress.open, 1);
      assert.equal(webSockets.execution.open, 1);
    });
    const burst = on(socket, 'message', { signal: AbortSignal.timeout(10000) });
    try {
      socket.send('one');
      socket.send('two');
      for (const expected of ['1:one', '2:two']) {
        const { value: [bytes] } = await burst.next();
        assert.equal(bytes.toString(), expected);
      }
    } finally {
      await burst.return();
    }
    for (const number of [3, 4]) {
      const reply = next(socket, 'message');
      socket.send('budget');
      assert.deepEqual(JSON.parse((await reply)[0]), [number, 'child', 'SUBREQUEST_BUDGET_EXHAUSTED']);
    }
    const manualUrl = new URL(url);
    manualUrl.pathname += '/manual-close';
    const manual = new WebSocket(manualUrl, 'cow-echo');
    try {
      await next(manual, 'open');
      const closed = next(manual, 'close');
      manual.close(1000, 'manual');
      const [code, reason] = await closed;
      assert.equal(code, 1000);
      assert.equal(reason.toString(), 'manual');
      await eventually('the close grace returns the place when the Worker does not reply', async () => {
        const { webSockets } = await cluster.state(node);
        assert.equal(webSockets.inUse, 1);
        assert.equal(webSockets.open, 1);
        assert.equal(webSockets.ingress.closeCodes['1000'], 1);
        assert.equal(webSockets.execution.closeCodes['1000'], 1);
      }, { timeout: 6000 });
    } finally {
      manual.terminate();
    }
    assert.deepEqual(await ready(), { status: 200, text: 'ready' });
    const closed = next(socket, 'close');
    await rotationRequest(cluster, node, 'p0');
    const [code, reason] = await closed;
    assert.equal(code, 1001);
    assert.equal(reason.toString(), 'the process is being replaced');
    await eventually('rotation returns the place and both role counts', async () => {
      const { webSockets } = await cluster.state(node);
      assert.equal(webSockets.open, 0);
      assert.equal(webSockets.inUse, 0);
      for (const role of [webSockets.ingress, webSockets.execution]) {
        assert.equal(role.open, 0);
        assert.equal(role.closeCodes['1001'], 1);
        assert.deepEqual(role.messages, { toWorker: 4, toClient: 4 });
      }
      assert.deepEqual(await ready(), { status: 200, text: 'ready' });
    });
  } finally {
    socket.terminate();
  }
}

async function sqlAtomicity(cluster) {
  const { path, token } = await cluster.tenant('sql-test');
  const database = `${path}/databases/ledger`;
  const { database: created, revision, change } = await cluster.api(database, { method: 'POST', token });
  assert.equal(revision, created.createdRevision);
  const retried = await cluster.api(database, { method: 'POST', token });
  assert.equal(retried.tenant, 'sql-test');
  assert.equal(retried.revision, revision);
  assert.deepEqual(retried.database, created);
  assert.notDeepEqual(retried.change, change);
  await cluster.waitForChange(path, change);
  await cluster.waitForChange(path, retried.change);
  const query = (body) => cluster.api(`${database}/query`, { method: 'POST', token, body, timeout: 35000 });
  // The database's namespace can take time to become visible on the nodes.
  await eventually('database serves SELECT', async () => {
    const probe = await query({ sql: 'SELECT 1 AS ready' });
    assert.deepEqual(probe.results, [{ ready: 1 }]);
  });

  const insert = (id, value) => ({ sql: 'INSERT INTO ledger VALUES (?, ?)', params: [id, value] });
  const read = async () => (await query({ sql: 'SELECT * FROM ledger ORDER BY id' })).results;
  assert.equal((await query({ sql: 'CREATE TABLE ledger(id INTEGER PRIMARY KEY, value TEXT)' })).success, true);
  const committed = await query([insert(1, 'one'), insert(2, 'two')]);
  assert.deepEqual(committed.map(result => result.success), [true, true]);
  const rows = [{ id: 1, value: 'one' }, { id: 2, value: 'two' }];
  assert.deepEqual(await read(), rows, 'both committed statements are visible');

  const refused = await query([insert(3, 'partial'), insert(1, 'duplicate'), insert(4, 'after error')]);
  assert.equal(refused[0]?.success, false, 'the duplicate primary key must reject the transaction');
  assert.match(refused[0].error, /UNIQUE constraint failed/);
  assert.deepEqual(await read(), rows, 'the failed transaction left the committed rows intact');
  return created;
}

// The namespace's random id decides the owner, so `limit` has to leave chance no say: with 36 databases on three nodes,
// one run in 450 found fewer than five for one of them. Allow room in the tenant's namespace quota for
// all attempts plus any Worker classes deployed before or after them.
export async function createDatabaseHomes(cluster, tenant, counts, { limit = 64, candidates = cluster.nodes } = {}) {
  const databases = new Map([...counts.keys()].map(node => [node, []]));
  let change;
  for (let i = 0; i < limit && [...counts].some(([node, count]) => databases.get(node).length < count); i++) {
    const path = `${tenant.path}/databases/db-${i}`;
    const created = await cluster.api(path, { method: 'POST', token: tenant.token });
    const { database } = created;
    change = created.change;
    const [owner] = shardOwnerOrder(candidates, database.namespaceId, databaseShard(database));
    const selected = databases.get(owner);
    if (selected && selected.length < counts.get(owner)) {
      selected.push({ ...database, path, owner });
    }
  }
  for (const [node, count] of counts) {
    const found = databases.get(node).length;
    if (found < count) {
      const result = found === 0 ? 'no database' : `${found} of ${count} requested databases`;
      assert.fail(`After ${limit} attempts, ${result} landed on ${node}`);
    }
  }
  // The last serial creation includes all the earlier names in this tenant.
  await cluster.waitForChange(tenant.path, change);
  return { databases, change };
}

export async function threadedDatabaseRelease(cluster) {
  const tenant = await cluster.tenant('sql-release');
  const path = `${tenant.path}/databases/ledger`;
  await waitForDurableMembership(cluster);
  const { database, change } = await cluster.api(path, { method: 'POST', token: tenant.token });
  await cluster.waitForChange(tenant.path, change);
  const result = await cluster.api(`${path}/query`, {
    method: 'POST', token: tenant.token, body: { sql: 'SELECT 1 AS ready' },
  });
  assert.deepEqual(result.results, [{ ready: 1 }]);
  const owner = await databaseShardOwner(cluster, database);
  await cluster.compose(['exec', '-T', owner, 'test', '!', '-e', '/opt/coworkerd/bin/workerd']);
  const state = await cluster.state(owner);
  assert.equal(state.processes.rotation.binary.path, '/opt/coworkerd/bin/coworkerd-threaded');
  const binary = createHash('sha256').update(await readFile(join(cluster.kernel, 'coworkerd-threaded'))).digest('hex');
  const process = await eventually('the owner runs the pinned threaded executable with default settings', async () => {
    const generation = await durableGeneration(cluster, owner);
    assert.equal(generation.lifecycle.durableServer, 'threaded');
    assert.equal(generation.binarySha256, binary);
    return generation;
  });
  await eventually('the release executable dispatched SQL on the threaded owner', async () => {
    const rows = await databaseDispatches(cluster, database, owner);
    assert.ok(rows.some(row => row.workerId === `${tenant.name}/__databases` &&
      row.className === '__coworkerdSqlDatabase' && row.processId === process.processId &&
      row.processGeneration === process.generation));
  });
}

export function shardOwnerOrder(nodes, namespaceId, shard) {
  const scores = nodes.map(node => [node, createHash('sha256')
    .update(`${namespaceId}/${shard}\0${node}`).digest().readBigUInt64BE()]);
  scores.sort((a, b) => a[1] > b[1] ? -1 : a[1] < b[1] ? 1 : a[0].localeCompare(b[0]));
  return scores.map(([node]) => node);
}

// The database has one named root in its registered namespace.
function databaseShard({ namespaceId, shards }) {
  const root = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('namedatabase').digest();
  return Number(root.readBigUInt64BE() % BigInt(shards));
}

async function databaseShardOwner(cluster, db) {
  const expected = databaseShard(db);
  // The first request can fall back when the preferred node lacks this database's catalog.
  const holders = await Promise.all(cluster.nodes.map(async node => {
    const { durableShards } = await cluster.state(node);
    const namespace = durableShards.held.namespaces[db.namespaceId];
    return namespace?.shards.some(({ shard }) => shard === expected) ? node : null;
  }));
  const owners = holders.filter(Boolean);
  assert.equal(owners.length, 1, `${db.name} has exactly one shard owner`);
  return owners[0];
}

async function databaseDispatches(cluster, db, owner) {
  const logs = await cluster.compose(['logs', '--no-color', owner]);
  return logs.split('\n').filter(line => line.includes('[do] ')).map(line => JSON.parse(line.split('[do] ')[1]))
    .filter(row => row.nodeId === owner && row.namespaceId === db.namespaceId.slice(0, 12) && row.status === 200);
}

async function waitForWalPeers(cluster, owner) {
  const peers = cluster.nodes.filter(node => node !== owner);
  // Each append gets its own sink. The signed LOG sessions survive
  // between sends. Only the flushed replies below prove a write.
  await eventually('the owner has both WAL peer connections', async () => {
    const { durableLog } = await cluster.state(owner);
    assert.equal(durableLog.peers.want, peers.length);
    for (const peer of peers) assert.equal(durableLog.peerSessions[peer]?.connected, true, peer);
  });
  return peers;
}

async function threadedSqlCliParity(cluster) {
  await waitForDurableMembership(cluster);
  const ledger = await sqlAtomicity(cluster);
  const tenant = await cluster.tenant('sql-cli');
  const cwd = join(cluster.directory, 'd1-cli');
  await mkdir(cwd);
  await writeFile(join(cwd, 'cowctl.json'), JSON.stringify({ tenant: tenant.name, controlPlane: cluster.urls.apiserver }));
  const cli = async (...args) => JSON.parse(await cluster.runCowctl(
    ['d1', ...args, '--json'], { cwd, token: tenant.token, env: { HOME: cwd } }));

  const { database: source, change: sourceChange } = await cli('create', 'books', '--no-wait');
  await cluster.waitForChange(tenant.path, sourceChange);
  const migration = await cli('migrations', 'create', source.name, 'create books');
  await writeFile(join(migration.directory, migration.created), `CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL);
CREATE UNIQUE INDEX book_title ON books(title);
INSERT INTO books VALUES (1, 'One');
`);
  assert.deepEqual((await cli('migrations', 'list', source.name)).pending, [migration.created]);
  assert.deepEqual((await cli('migrations', 'apply', source.name, '--yes')).applied, [migration.created]);
  assert.deepEqual((await cli('migrations', 'list', source.name)).pending, []);

  const importFile = async (name, file) => {
    const result = await cli('execute', name, '--file', file, '--yes');
    assert.equal(result.success, true);
    assert.equal(result.committedOffset, (await stat(join(cwd, file))).size);
  };
  await writeFile(join(cwd, 'seed.sql'), "INSERT INTO books VALUES (2, 'Two; 二')\n");
  // The migration and the single seed INSERT are separate commits. Sample
  // the owner's clock after migration so an older published point cannot
  // satisfy the wait while the seed is still in the replicated log.
  const sourceOwner = await databaseShardOwner(cluster, source);
  const afterMigration = (await databaseDispatches(cluster, source, sourceOwner)).at(-1).observedAtUnixMs;
  await importFile(source.name, 'seed.sql');
  const rowsSql = 'SELECT id, title FROM books ORDER BY id';
  const rows = [{ id: 1, title: 'One' }, { id: 2, title: 'Two; 二' }];
  const execute = async (name, sql) => {
    const result = await cli('execute', name, '--sql', sql);
    assert.equal(result.success, true, result.error);
    return result.results;
  };
  const schemaSql = "SELECT type, name, sql FROM sqlite_schema WHERE name IN ('books', 'book_title', 'd1_migrations') ORDER BY name";
  const schema = await execute(source.name, schemaSql);
  assert.equal(schema.length, 3);
  assert.deepEqual(await execute(source.name, rowsSql), rows);

  const publishedPoint = after => eventually(`${sourceOwner} publishes the next database revision`, async () => {
    const { point } = await cli('time-travel', 'info', source.name);
    assert.ok(BigInt(point.revision) > after && BigInt(point.writtenAtUnixMs) > BigInt(afterMigration));
    return point;
  });
  const point = await publishedPoint(0n);
  assert.ok(point.bookmark);

  const exported = await cli('export', source.name, '--output', 'backup.sql');
  assert.equal(exported.success, true);
  assert.equal(exported.mode, 'atomic');
  const { database: backup, change: backupChange } = await cli('create', 'books-backup', '--no-wait');
  await cluster.waitForChange(tenant.path, backupChange);
  await importFile(backup.name, 'backup.sql');

  await execute(source.name, "INSERT INTO books VALUES (3, 'After bookmark')");
  await publishedPoint(BigInt(point.revision));
  const restored = await cli('time-travel', 'restore', source.name, '--bookmark', point.bookmark,
    '--to', 'books-restored', '--yes', '--timeout-ms', '45000');
  assert.equal(restored.phase, 'completed');
  assert.equal(restored.database, 'books-restored');
  assert.equal(restored.point.bookmark, point.bookmark);
  assert.notEqual(restored.namespaceId, source.namespaceId);
  await cluster.waitForChange(tenant.path, restored.change);
  const { database: historical } = await cluster.api(`${tenant.path}/databases/${restored.database}`,
    { token: tenant.token });
  assert.equal(historical.namespaceId, restored.namespaceId);
  for (const db of [backup, historical]) {
    await eventually(`${db.name} serves the restored schema`, async () => {
      assert.deepEqual(await execute(db.name, schemaSql), schema);
    });
    assert.deepEqual(await execute(db.name, 'SELECT name FROM d1_migrations ORDER BY id'), [{ name: migration.created }]);
    assert.deepEqual(await execute(db.name, rowsSql), rows, `${db.name} contains the confirmed snapshot rows`);
  }

  await cluster.deploy(tenant, 'read-write', `export default { async fetch(request, env) {
    const db = env[new URL(request.url).searchParams.get('db')];
    if (request.method === 'POST') {
      await db.prepare('INSERT INTO books VALUES (?, ?)').bind(4, 'D1 write').run();
    }
    return Response.json((await db.prepare(${JSON.stringify(rowsSql)}).all()).results);
  } };`, { wrangler: { d1_databases: [backup, historical].map(({ name }, index) => ({
    binding: `DB${index}`, database_name: name,
  })) } });
  const withWrite = [...rows, { id: 4, title: 'D1 write' }];
  for (const [index, db] of [backup, historical].entries()) {
    const owner = await databaseShardOwner(cluster, db);
    const ingress = cluster.nodes.find(node => node !== owner);
    const call = async method => json(await workerCall(cluster, ingress, tenant, `read-write?db=DB${index}`, { method }),
      200, `${db.name} D1 ${method}`);
    await eventually(`${db.name} is readable through its D1 binding`, async () => assert.deepEqual(await call('GET'), rows));
    assert.deepEqual(await call('POST'), withWrite);
    assert.deepEqual(await execute(db.name, rowsSql), withWrite);
  }
  assert.deepEqual(await execute(source.name, rowsSql), [...rows, { id: 3, title: 'After bookmark' }]);

  for (const db of [ledger, source, backup, historical]) {
    const owner = await databaseShardOwner(cluster, db);
    const process = await durableGeneration(cluster, owner);
    assert.equal(process.lifecycle.durableServer, 'threaded');
    const callers = db === backup || db === historical ? ['node', 'worker'] : ['node'];
    await eventually(`${db.name} dispatched SqlDatabase in ${owner}'s threaded generation`, async () => {
      const calls = await databaseDispatches(cluster, db, owner);
      for (const caller of callers) {
        assert.ok(calls.some(call => call.caller === caller && call.className === '__coworkerdSqlDatabase' &&
          call.processId === process.processId && call.processGeneration === process.generation), `${db.name} ${caller}`);
      }
    });
    console.log(`${db.name}: ${callers.join(' and ')} dispatch through ${owner}/${process.processId} generation ${process.generation}`);
  }
  console.log(`Restored published revision ${point.revision} and the atomic SQL export`);
}

async function threadedDatabaseAlarm(cluster) {
  const tenant = await cluster.tenant('sql-alarm', { durableObjectNamespaces: 64 });
  const databases = new Map();
  let change;
  for (let i = 0; i < 64 && databases.size < 2; i++) {
    const path = `${tenant.path}/databases/db-${i}`;
    const created = await cluster.api(path, { method: 'POST', token: tenant.token });
    change = created.change;
    const [owner] = shardOwnerOrder(cluster.nodes, created.database.namespaceId, databaseShard(created.database));
    if (!databases.has(owner)) databases.set(owner, { ...created.database, path, owner });
  }
  assert.equal(databases.size, 2, 'two nodes own different databases');
  await cluster.waitForChange(tenant.path, change);
  await waitForDurableMembership(cluster);

  await Promise.all([...databases.values()].map(async db => {
    const query = body => cluster.api(`${db.path}/query`, { method: 'POST', token: tenant.token, body });
    const alarm = async () => {
      const result = await query({ alarmForTest: true });
      assert.equal(result.success, true, result.error);
      return result.results[0].alarm;
    };
    const stats = async () => (await cluster.state(db.owner)).durableLog.alarms;
    const process = await durableGeneration(cluster, db.owner);
    assert.equal(process.lifecycle.durableServer, 'threaded');
    const before = await stats();
    assert.equal(before.scheduled, 0);
    const seed = await query([
      { sql: 'CREATE TABLE records (value TEXT PRIMARY KEY)' },
      { sql: 'INSERT INTO records VALUES (?)', params: [db.name] },
    ]);
    assert.deepEqual(seed.map(result => result.success), [true, true]);
    const at = await alarm();
    assert.ok(Number.isSafeInteger(at) && at > Date.now(), `${db.owner} database holds a pending alarm`);
    await eventually(`${db.owner} owner observes the scheduled alarm`, async () => {
      const pending = (await stats()).next.find(entry => entry.namespaceId === db.namespaceId.slice(0, 12));
      assert.equal(pending?.atUnixMs, at);
    });
    const cleared = await eventually(`${db.owner} owner settles the database alarm`, async () => {
      const current = await stats();
      assert.equal(current.cleared, before.cleared + 1);
      assert.equal(current.scheduled, 0);
      assert.equal(current.inFlight, 0);
      return current;
    });
    const attempts = cleared.dispatchAttempts - before.dispatchAttempts;
    assert.ok(attempts >= 1, `${db.owner} dispatched the due alarm`);
    assert.equal(cleared.retries, before.retries, `${db.owner} did not retry the alarm handler`);
    assert.equal(cleared.fired, before.fired, 'an absent handler does not run');
    assert.equal(await alarm(), null, `${db.owner} cleared the alarm in storage`);

    const rotation = await rotationRequest(cluster, db.owner, process.processId);
    await waitForDurableRotation(cluster, db.owner, process, rotation, 'drained');
    const read = await query({ sql: 'SELECT value FROM records' });
    assert.deepEqual(read.results, [{ value: db.name }], `${db.owner} reopens with the saved row`);
    assert.equal(await alarm(), null, `${db.owner} reopens with the alarm still cleared`);
    // Let the scheduler pass the first alarm retry window with the database reopened.
    await delay(2500);
    const reopened = await stats();
    assert.equal(reopened.scheduled, 0);
    assert.equal(reopened.dispatchAttempts, cleared.dispatchAttempts, `${db.owner} did not dispatch the alarm again`);
    console.log(`Database alarm on ${db.owner}: ${attempts} dispatch attempt(s), cleared and reopened with saved row`);
  }));
}

async function threadedDatabasePlacement(cluster) {
  const [threaded, secondOwner, ingressOnly] = cluster.nodes;
  const tenant = await cluster.tenant('sql-placement', { durableObjectNamespaces: 128 });
  const candidates = [threaded, secondOwner];
  await waitForDurableMembership(cluster, candidates);
  const counts = new Map([[threaded, 2], [secondOwner, 1]]);
  const { databases, change } = await createDatabaseHomes(cluster, tenant, counts, { candidates });
  const selected = [...databases.values()].flat();
  const peerUrls = new Map(await Promise.all([threaded, secondOwner].map(async node => {
    const address = await cluster.compose(['port', node, '8934']);
    assert.match(address, /^127\.0\.0\.1:\d+$/);
    return [node, `http://${address}`];
  })));
  const sqlAt = async (ingress, db, body, waitingFor = []) => durableAnswer(await request(peerUrls.get(ingress),
    `/__coworkerd/databases/${tenant.name}/${db.name}/${db.namespaceId}/query`,
    { method: 'POST', token: cluster.management, body, timeout: 15000 }), `${ingress} SQL to ${db.name}`, waitingFor);
  const publicSql = (db, body) => cluster.api(`${db.path}/query`, {
    method: 'POST', token: tenant.token, body, timeout: 35000,
  });
  const read = async (db, waitingFor = []) => {
    const reply = await request(cluster.urls.apiserver, `${db.path}/query`, {
      method: 'POST', token: tenant.token, body: { sql: 'SELECT value FROM records' }, timeout: 35000,
    });
    const row = durableAnswer(reply, db.name, waitingFor);
    assert.deepEqual(row.results, [{ value: db.name }], `${db.name}: HTTP 200 ${reply.text}`);
  };
  const assertMapping = (call, generation) => {
    assert.equal(call.workerId, `${tenant.name}/__databases`);
    assert.equal(call.className, '__coworkerdSqlDatabase');
    assert.equal(call.processId, generation.processId);
    assert.equal(call.processGeneration, generation.generation);
  };
  const process = await durableGeneration(cluster, threaded);
  assert.equal(process.lifecycle.durableServer, 'threaded');
  assert.equal((await durableGeneration(cluster, secondOwner)).lifecycle.durableServer, 'threaded');
  assert.equal(process.lifecycle.durableAdmission.residentRoots, 0);
  assert.equal(process.lifecycle.durableAdmission.homes, 0);
  for (const db of selected) {
    const ingress = db.owner === threaded ? secondOwner : threaded;
    await eventually(`${ingress} can query ${db.name} on ${db.owner}`, async () => {
      const result = await sqlAt(ingress, db, { sql: 'SELECT 1 AS ready' }, ['DO_SHARD_WAITING', 'DO_RECOVERING']);
      assert.deepEqual(result.results, [{ ready: 1 }]);
    });
    assert.equal((await sqlAt(ingress, db, { sql: 'CREATE TABLE records (value TEXT PRIMARY KEY)' })).success, true);
    const ingest = await publicSql(db, { ingest: `INSERT INTO records VALUES ('${db.name}');` });
    assert.equal(ingest.success, true, ingest.error);
  }

  await cluster.deploy(tenant, 'read', `export default { async fetch(request, env) {
    const result = await env[new URL(request.url).searchParams.get('db')]
      .prepare('SELECT value FROM records ORDER BY value').all();
    return Response.json(result.results);
  } };`, { wrangler: { d1_databases: selected.map((db, index) => ({
    binding: `DB${index}`, database_name: db.name,
  })) } });
  for (const [index, db] of selected.entries()) {
    const ingress = db.owner === threaded ? secondOwner : threaded;
    await eventually(`${ingress} can bind ${db.name} on ${db.owner}`, async () => {
      const response = await workerCall(cluster, ingress, tenant, `read?db=DB${index}`);
      assert.deepEqual(durableAnswer(response, `${ingress} D1 to ${db.name}`, ['DO_RECOVERING']), [{ value: db.name }]);
    });
    const rejected = await sqlAt(ingress, db, [
      { sql: "INSERT INTO records VALUES ('partial')" }, { sql: 'INSERT INTO records VALUES (?)', params: [db.name] },
    ]);
    assert.match(rejected[0]?.error, /UNIQUE constraint failed/);
    await read(db);
  }

  const ingressState = await cluster.state(ingressOnly);
  assert.equal(ingressState.processes.configuration.durableProcesses, 0);
  assert.ok(ingressState.processes.entries.every(entry => entry.processClass !== 'durable'));
  const viaIngress = await workerCall(cluster, ingressOnly, tenant, 'read?db=DB0');
  assert.deepEqual(json(viaIngress, 200, 'a node with zero durable slots forwards D1'), [{ value: selected[0].name }]);

  const assertWarmCopies = async () => {
    const warm = await durableGeneration(cluster, threaded);
    assert.equal(warm.pid, process.pid);
    assert.equal(warm.generation, process.generation);
    assert.equal(warm.lifecycle.durableAdmission.residentRoots, 2);
    assert.equal(warm.lifecycle.durableAdmission.homes, 2);
  };
  await eventually('both threaded database roots occupy distinct warm homes in the original process', assertWarmCopies);
  const epochs = new Map();
  for (const db of selected) {
    const from = db.owner === threaded ? secondOwner : threaded;
    const ownerProcess = db.owner === threaded ? process : await durableGeneration(cluster, secondOwner);
    await eventually(`both requests reached the local SqlDatabase on ${db.owner}`, async () => {
      const calls = (await databaseDispatches(cluster, db, db.owner)).filter(row => row.route === 'received' && row.node === from);
      for (const caller of ['node', 'worker']) {
        const call = calls.find(row => row.caller === caller);
        if (!call) notReady(`no ${caller} dispatch from ${from} on ${db.owner} yet`);
        assertMapping(call, ownerProcess);
        assert.ok(BigInt(call.shardEpoch) > 0n);
        epochs.set(db.name, BigInt(call.shardEpoch));
      }
    });
  }
  const advance = join(cluster.durableLifecycleGate, 'idle-offset-next');
  await writeFile(advance, '180000');
  await rename(advance, join(cluster.durableLifecycleGate, 'idle-offset-ms'));
  await eventually('idle databases release both threaded roots and their copies', async () => {
    const idle = await durableGeneration(cluster, threaded);
    assert.equal(idle.pid, process.pid);
    assert.equal(idle.generation, process.generation);
    if (idle.lifecycle.durableAdmission.residentRoots > 0 || idle.lifecycle.durableAdmission.homes > 0) {
      notReady('idle roots or copies still resident');
    }
    assert.equal(idle.lifecycle.durableAdmission.residentRoots, 0);
    assert.equal(idle.lifecycle.durableAdmission.homes, 0);
  });
  for (const db of databases.get(threaded)) await read(db);
  await eventually('reopened databases retain two exclusive homes in the same generation', assertWarmCopies);
  console.log(`Database placement in ${threaded}/${process.processId} generation ${process.generation}: 2 roots, 2 homes before and after idle release`);

  const takeOver = async (original, successor) => {
    await cluster.compose(['kill', '-s', 'SIGKILL', original]);
    for (const db of databases.get(original)) {
      await eventually(`${successor} takes over ${db.name} and reads its acknowledged row`, async () => {
        await read(db, ['DO_SHARD_WAITING', 'DO_OWNER_EXPIRED', 'DO_RECOVERING', 'PEER_UNAVAILABLE']);
        const calls = await databaseDispatches(cluster, db, successor);
        const call = calls.find(row => row.caller === 'node' && (row.route === 'local' || row.route === 'received') &&
          BigInt(row.shardEpoch) > epochs.get(db.name));
        if (!call) notReady(`waiting for ${successor} to report ${db.name} after epoch ${epochs.get(db.name)}`);
        assertMapping(call, await durableGeneration(cluster, successor));
        console.log(`Database ${db.name} takeover: ${original} -> ${successor}, epoch ${epochs.get(db.name)} -> ${call.shardEpoch}`);
      }, { timeout: 100000, interval: 500 });
    }
  };
  await takeOver(secondOwner, threaded);
  await cluster.compose(['start', secondOwner]);
  await cluster.refreshUrl(secondOwner);
  await eventually('the secondOwner node rejoins before the threaded owner is killed', async () => {
    await durableGeneration(cluster, secondOwner);
    await Promise.all(cluster.nodes.filter(node => node !== secondOwner).map(async node => {
      const { membership } = await cluster.state(node);
      if (!membership.members.some(member => member.nodeId === secondOwner && member.durableProcesses > 0)) {
        notReady(`${node} has not listed ${secondOwner} yet`);
      }
    }));
  }, { timeout: 45000 });
  await cluster.waitForChange(tenant.path, change);
  await takeOver(threaded, secondOwner);
}

// One leaf, page 1 and 252 overflow pages. Each overflow page holds 4092
// bytes of a blob on the fixture's 4096-byte SQLite pages.
const sqlWalFrames = 254;
const sqlWalFrameBytes = 4096 + 24;
// Owner record header and SHA-256 digest (durable-data-format.md).
const sqlWalRecordBytes = sqlWalFrames * sqlWalFrameBytes + 205 + 32;
const sqlWalPeerBufferBytes = sqlWalRecordBytes + 4096; // Peer RPC headroom.

async function threadedSqlTransactionLimit(cluster) {
  const [owner, ingress] = cluster.nodes;
  const tenant = await cluster.tenant('sql-record-limit', { durableObjectNamespaces: 64 });
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 1]]));
  const [db] = databases.get(owner);
  const query = (body, status = 200) => cluster.api(`${db.path}/query`,
    { method: 'POST', token: tenant.token, body, status });
  const log = async () => (await cluster.state(owner)).durableLog;
  await eventually('the owner sees both durable peers', async () => {
    const { membership } = await cluster.state(owner);
    for (const node of cluster.nodes.slice(1)) {
      assert.ok(membership.members.some(member => member.nodeId === node && member.durableProcesses > 0), node);
    }
  });
  assert.equal(Number((await log()).settings.recordLimitBytes), sqlWalRecordBytes);
  const insert = 'INSERT INTO ledger VALUES (?, zeroblob(?))';
  const fill = (id, pages) => ({ sql: insert, params: [id, pages * 4092] });
  const read = { sql: 'SELECT id, length(value) AS bytes FROM ledger ORDER BY id' };
  // Deploy the probe first to keep its setup outside the open database's idle window.
  const oversizedInsert = `INSERT INTO ledger VALUES (6, zeroblob(${253 * 4092}))`;
  await cluster.deploy(tenant, 'probe', `export default { async fetch(request, { DB }) {
    try {
      if (new URL(request.url).searchParams.has('exec')) {
        await DB.exec("INSERT INTO ledger VALUES (5, x'05')\\n" +
          ${JSON.stringify(oversizedInsert + '\n')} +
          "INSERT INTO ledger VALUES (7, x'07')");
      } else {
        await DB.batch([DB.prepare("INSERT INTO ledger VALUES (4, x'04')"),
          DB.prepare(${JSON.stringify(insert)}).bind(6, ${253 * 4092})]);
      }
      return Response.json({ success: true });
    } catch (error) {
      return Response.json({ message: error.message, cause: error.cause?.message });
    }
  } };`, { wrangler: { d1_databases: [{ binding: 'DB', database_name: db.name }] } });
  await query([
    { sql: 'CREATE TABLE ledger (id INTEGER PRIMARY KEY, value BLOB)' },
    { sql: 'INSERT INTO ledger VALUES (1, x\'01\')' },
  ]);
  const peers = await waitForWalPeers(cluster, owner);
  const before = await log();
  assert.equal(before.threadedHomeIo.openSamples, 1);
  // A fragmented record uses a fresh sink. Observe the actual flushed
  // replies for this transaction before allowing either to reach the owner.
  const gate = join(cluster.peerAckGate, 'hold');
  await writeFile(gate, '');
  let settled = false;
  const boundary = query(fill(2, 252)).catch(error => ({ error })).finally(() => { settled = true; });
  try {
    await eventually('both partners flushed the boundary record', async () => {
      const states = await Promise.all(peers.map(node => cluster.state(node)));
      assert.ok(states.every(s => s.durableLog.peers.heldAcksForTest > 0));
    }, { timeout: 3000, interval: 25 });
    assert.equal(settled, false, 'the boundary transaction needs a partner reply');
  } finally {
    await unlink(gate);
  }
  const answer = await boundary;
  if (answer.error) throw answer.error;
  assert.equal(answer.success, true);
  const atLimit = await log();
  assert.equal(atLimit.log.records - before.log.records, 1);
  assert.equal(atLimit.log.frames - before.log.frames, sqlWalFrames);
  assert.equal(Number(atLimit.log.bytes) - Number(before.log.bytes), sqlWalRecordBytes);

  const reason = 'the transaction exceeds one recoverable WAL record';
  const code = 'SQL_TRANSACTION_TOO_LARGE';
  const failure = `${code}: ${reason}`;
  const refused = await query(fill(3, 253), 422);
  assert.deepEqual(refused, { success: false, error: failure, reason, code });
  const after = await log();
  assert.equal(after.log.records, atLimit.log.records, 'the refused transaction never entered the node log');
  assert.equal(after.recovery.recordLimitRefusals, before.recovery.recordLimitRefusals,
    'the node did not have to refuse a locally committed record');
  const committed = [{ id: 1, bytes: 1 }, { id: 2, bytes: 252 * 4092 }];
  assert.deepEqual((await query(read)).results, committed);

  const binding = async (suffix = '') => json(await request(cluster.urls[ingress],
    `/${tenant.name}/probe${suffix}`), 200, 'D1 transaction limit');
  assert.deepEqual(await binding(), { message: `D1_ERROR: ${failure}`, cause: failure });
  assert.deepEqual((await query(read)).results, committed, 'the earlier D1 batch statement was rolled back');
  const execFailure = `Error in line 2: ${oversizedInsert}: ${failure}`;
  assert.deepEqual(await binding('?exec'), { message: `D1_EXEC_ERROR: ${execFailure}`, cause: execFailure });
  assert.deepEqual((await query(read)).results, [...committed, { id: 5, bytes: 1 }],
    'exec keeps its confirmed prefix and skips the rest');
  assert.equal((await query({ sql: 'INSERT INTO ledger VALUES (3, x\'03\')' })).success, true);
  assert.deepEqual((await query(read)).results,
    [...committed, { id: 3, bytes: 1 }, { id: 5, bytes: 1 }]);
  const final = await log();
  assert.equal(final.threadedHomeIo.openSamples, before.threadedHomeIo.openSamples, 'the same database stayed open');
  assert.equal(final.objects.repairs, before.objects.repairs, 'the connection needed no repair');
}

const sqlDatabaseSpillBytes = 4 * 1024 * 1024;
const sqlProcessSpillBytes = 5 * 1024 * 1024;

async function threadedSqlSpillLimit(cluster) {
  const [owner, ingress] = cluster.nodes;
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('sql-spill-limit', { durableObjectNamespaces: 64 });
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 2]]));
  const [db, other] = databases.get(owner);
  const query = (database, body, status = 200) => cluster.api(`${database.path}/query`,
    { method: 'POST', token: tenant.token, body, status, timeout: 10000 });
  const log = async () => (await cluster.state(owner)).durableLog;
  const generation = await durableGeneration(cluster, owner);
  const admission = async () => {
    const process = await durableGeneration(cluster, owner);
    assert.equal(process.pid, generation.pid);
    assert.equal(process.generation, generation.generation);
    const stats = process.lifecycle.durableAdmission;
    assert.equal(stats.sqlSpillMaximum, sqlProcessSpillBytes);
    return stats;
  };
  const noSpill = label => eventually(label, async () => {
    assert.equal((await admission()).sqlSpillBytes, 0);
  });
  const walBytes = async () => {
    const sizes = await cluster.compose(['exec', '-T', owner, 'find',
      `/var/lib/coworkerd/do/coworkerd-do-root-v1-${db.namespaceId}`,
      '-maxdepth', '1', '-name', '*.sqlite-wal', '-printf', '%s\n']);
    return sizes.trim().split('\n').reduce((total, size) => total + Number(size), 0);
  };

  const limitCode = 'SQL_SPILL_LIMIT_EXCEEDED';
  const reason = 'uncommitted WAL and temporary files exceeded a SQLite spill budget';
  const failure = `${limitCode}: ${reason}`;
  const insert = 'INSERT INTO ledger VALUES (?, zeroblob(?))';
  const read = { sql: 'SELECT id, length(value) AS bytes FROM ledger ORDER BY id' };
  const oversized = `INSERT INTO ledger VALUES (6, zeroblob(${sqlDatabaseSpillBytes + 262144}))`;
  await cluster.deploy(tenant, 'probe', `export default { async fetch(request, { DB }) {
    try {
      const params = new URL(request.url).searchParams;
      if (params.has('read')) {
        return Response.json((await DB.prepare(${JSON.stringify(read.sql)}).all()).results);
      }
      if (params.has('exec')) {
        await DB.exec("INSERT INTO ledger VALUES (5, x'05')\\n" +
          ${JSON.stringify(oversized + '\n')} + "INSERT INTO ledger VALUES (7, x'07')");
      } else {
        await DB.batch([DB.prepare("INSERT INTO ledger VALUES (4, x'04')"), DB.prepare(${JSON.stringify(oversized)})]);
      }
      return Response.json({ success: true });
    } catch (error) {
      return Response.json({ message: error.message, cause: error.cause?.message });
    }
  } };`,
  { wrangler: { d1_databases: [{ binding: 'DB', database_name: db.name }] } });
  const binding = (suffix = '') => request(cluster.urls[ingress], `/${tenant.name}/probe${suffix}`)
    .then(response => json(response, 200, 'D1 spill limit'));
  assert.equal((await query(db, { sql: 'CREATE TABLE ledger (id INTEGER PRIMARY KEY, value BLOB)' })).success, true);
  for (const id of [1, 2]) {
    assert.equal((await query(db, { sql: insert, params: [id, 2 * 1024 * 1024] })).success, true);
  }
  const committed = [1, 2].map(id => ({ id, bytes: 2 * 1024 * 1024 }));
  await noSpill('commits return the WAL charge');
  const before = await log();
  assert.equal(before.threadedHomeIo.openSamples, 1);
  const beforeWal = await walBytes();
  assert.ok(beforeWal > sqlDatabaseSpillBytes, 'the committed WAL alone exceeds the spill budget');
  for (const [sql, expected] of [
    ['SELECT * FROM missing_table', /no such table: missing_table/i],
    ["INSERT OR ROLLBACK INTO ledger VALUES (1, x'01')", /UNIQUE constraint failed/i],
  ]) {
    const sqlError = await query(db, [{ sql: insert, params: [3, 3 * 1024 * 1024] }, { sql }]);
    assert.equal(sqlError[0].success, false);
    assert.match(sqlError[0].error, expected);
    assert.equal((await log()).log.records, before.log.records, 'a SQL rollback added no replication record');
    assert.equal(await walBytes(), beforeWal, 'the rollback returned the abandoned WAL extent');
    await noSpill('the rollback returns the WAL charge');
  }
  const refused = await query(db, [
    { sql: "INSERT INTO ledger VALUES (3, x'03')" }, { sql: oversized },
  ], 507);
  assert.deepEqual(refused, { success: false, error: failure, reason, code: limitCode });
  assert.equal((await log()).log.records, before.log.records, 'the refused batch added no replication record');
  assert.equal(await walBytes(), beforeWal, 'rollback returned the abandoned WAL extent');
  assert.deepEqual((await query(db, read)).results, committed);

  assert.deepEqual(await binding(), { message: `D1_ERROR: ${failure}`, cause: failure });
  assert.deepEqual(await binding('?read'), committed, 'D1 reused the database after the refused batch');
  const execFailure = `Error in line 2: ${oversized}: ${failure}`;
  assert.deepEqual(await binding('?exec'), { message: `D1_EXEC_ERROR: ${execFailure}`, cause: execFailure });
  const withPrefix = [...committed, { id: 5, bytes: 1 }];
  assert.deepEqual((await query(db, read)).results, withPrefix, 'D1 exec kept the confirmed prefix');
  await noSpill('refused WAL work returns its charge');
  assert.equal((await query(other, { sql: 'SELECT 1 AS ready' })).success, true);
  const beforeSort = await log();
  assert.equal(beforeSort.threadedHomeIo.openSamples, before.threadedHomeIo.openSamples + 1);

  const fromSorted = `FROM (SELECT x FROM seq ORDER BY
      printf('%06d', 901-x) || hex(zeroblob(1400)) LIMIT 900) AS ordered LIMIT 1`;
  const seq = 'WITH RECURSIVE seq(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM seq WHERE x<900)';
  // The correlated computation keeps the completed sort open at its first row.
  const slow = `${seq} SELECT ordered.x,
      (WITH RECURSIVE r(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM r WHERE n<20000000)
       SELECT sum(n) + ordered.x FROM r) AS total ${fromSorted}`;
  const quick = { sql: `${seq} SELECT ordered.x ${fromSorted}` };
  const pending = query(db, { sql: slow });
  void pending.catch(() => {});
  const held = await eventually('a live sorter holds part of the process budget', async () => {
    const stats = await admission();
    assert.ok(stats.sqlSpillBytes > sqlProcessSpillBytes / 2, `sort held ${stats.sqlSpillBytes} bytes`);
    assert.ok(stats.sqlSpillBytes <= sqlDatabaseSpillBytes, `sort held ${stats.sqlSpillBytes} bytes`);
    const fds = await cluster.compose(['exec', '-T', owner, 'ls', '-l', `/proc/${generation.pid}/fd`]);
    const files = fds.split('\n').map(line => line.split(' -> ')[1] ?? '')
      .filter(path => /\/(?:\.kj-tmp\.[^/ ]+|#\d+) \(deleted\)$/.test(path));
    assert.ok(files.length > 0, fds);
    assert.ok(files.every(path => path.startsWith('/var/lib/coworkerd/do/')), files.join('\n'));
    return stats.sqlSpillBytes;
  }, { timeout: 8000, interval: 50 });
  assert.deepEqual(await query(other, quick, 507),
    { success: false, error: failure, reason, code: limitCode });
  console.log(`SQLite sorter held ${held} of ${sqlProcessSpillBytes} process spill bytes on durable storage`);
  assert.deepEqual((await pending).results, [{ x: 900, total: 200000010000900 }]);
  await noSpill('completed and refused sorters close their temporary files');
  assert.deepEqual((await query(other, quick)).results, [{ x: 900 }]);
  await noSpill('successful sort returns its temporary-file charge');
  assert.deepEqual((await query(db, read)).results, withPrefix);
  const final = await log();
  assert.equal(final.threadedHomeIo.openSamples, beforeSort.threadedHomeIo.openSamples);
  assert.equal(final.objects.repairs, before.objects.repairs);
}

async function threadedDatabaseAdmission(cluster) {
  await waitForDurableMembership(cluster);
  const [owner] = cluster.nodes;
  const tenant = await cluster.tenant('sql-admission', { durableObjectNamespaces: 64 });
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 5]]));
  const [first, blocked, oldestIdle, newcomer, overflow] = databases.get(owner);
  const sql = (db, body) => request(cluster.urls.apiserver, `${db.path}/query`,
    { method: 'POST', token: tenant.token, body, timeout: 25000 });
  const read = async db => json(await sql(db, { sql: 'SELECT id FROM ledger ORDER BY id' }), 200, db.name).results;
  const insert = (db, id) => sql(db, { sql: 'INSERT INTO ledger VALUES (?)', params: [id] });
  const original = await durableGeneration(cluster, owner);
  const sample = async expected => {
    const latest = await durableGeneration(cluster, owner);
    assert.equal(latest.pid, original.pid);
    assert.equal(latest.generation, original.generation);
    const admission = latest.lifecycle.durableAdmission;
    for (const [field, value] of Object.entries(expected)) assert.equal(admission[field], value, field);
    return admission;
  };
  const observe = (label, expected) => eventually(label, () => sample(expected), { interval: 25 });

  const clock = join(cluster.durableLifecycleGate, 'idle-offset-ms');
  await writeFile(clock, '180000');
  for (const db of [first, blocked, oldestIdle]) {
    await eventually(`${db.name} can reach its owner`, async () => {
      assert.equal(json(await sql(db, { sql: 'CREATE TABLE IF NOT EXISTS ledger(id INTEGER PRIMARY KEY)' }),
        200, db.name).success, true);
    });
    assert.equal(json(await insert(db, 1), 200, db.name).success, true);
  }
  assert.deepEqual(await read(first), [{ id: 1 }], 'refresh the database on the first home');
  await observe('three exclusive homes have settled', {
    workerThreads: 3, homes: 3, residentRoots: 3, running: 0, waiting: 0, idleRetirements: 0,
  });
  const peers = await waitForWalPeers(cluster, owner);
  // Keep the warmed roots younger than the normal retirement threshold for the pressure test.
  const realClock = join(cluster.durableLifecycleGate, 'idle-offset-next');
  await writeFile(realClock, '0');
  await rename(realClock, clock);

  const gate = join(cluster.peerAckGate, 'hold');
  const writes = [];
  let queuedRead;
  const trackWrite = db => writes.push(insert(db, 2).catch(error => ({ error })));
  const probe = { sql: 'SELECT 17 AS value' };
  await writeFile(gate, '');
  try {
    trackWrite(blocked);
    await observe('one database is waiting for WAL confirmation', { running: 1, pendingCommits: 1 });
    await eventually('both WAL peers are holding acknowledgements', async () => {
      const states = await Promise.all(peers.map(node => cluster.state(node)));
      assert.ok(states.every(state => state.durableLog.peers.heldAcksForTest > 0));
    }, { timeout: 3000, interval: 25 });
    queuedRead = read(blocked).catch(error => ({ error }));
    await observe('the protected database also has a queued SQL request', { pendingCommits: 1, waiting: 1 });
    assert.deepEqual(json(await sql(newcomer, probe), 200, newcomer.name).results, [{ value: 17 }]);
    await observe('pressure retired exactly one database', {
      admissionRetirements: 1, idleRetirements: 0, residentRoots: 3, pendingCommits: 1, waiting: 1,
    });

    assert.deepEqual(await read(first), [{ id: 1 }]);
    await sample({ admissionRetirements: 1, idleRetirements: 0 });
    assert.deepEqual(await read(oldestIdle), [{ id: 1 }], 'reopen the reclaimed database with its confirmed row');
    await observe('reopening needed a second retirement', {
      admissionRetirements: 2, idleRetirements: 0, residentRoots: 3, overloaded: 0,
    });

    trackWrite(first);
    trackWrite(oldestIdle);
    await observe('all three homes are busy with confirmations outstanding', {
      running: 3, pendingCommits: 3, waiting: 1,
    });
    const refused = await sql(overflow, probe);
    const overload = json(refused, 503, 'all three homes refuse the new database');
    assert.equal(overload.code, 'OVERLOADED');
    assert.equal(overload.dispatched, false);
    assert.equal(overload.retryable, true);
    await sample({ admissionRetirements: 2, running: 3, pendingCommits: 3 });
  } finally {
    await unlink(gate);
    await Promise.all([...writes, queuedRead]);
  }
  for (const result of await Promise.all(writes)) {
    if (result.error) throw result.error;
    assert.equal(json(result, 200, 'held write').success, true);
  }
  const queued = await queuedRead;
  if (queued.error) throw queued.error;
  assert.deepEqual(queued, [{ id: 1 }, { id: 2 }]);
  assert.deepEqual(json(await sql(overflow, probe), 200, 'retry after drain').results, [{ value: 17 }]);

  // Make only one database eligible for the deadline probe. With three idle
  // roots, a retry may legitimately retire another root while the first copy's
  // reservation is still held; that is a different admission scenario.
  for (const db of [first, blocked, oldestIdle]) {
    assert.deepEqual(await read(db), [{ id: 1 }, { id: 2 }]);
  }
  await observe('the deadline probe starts with three settled database homes',
    { residentRoots: 3, running: 0, waiting: 0, pendingCommits: 0 });
  const protectedWrites = [];
  const holdReservation = join(cluster.durableLifecycleGate, 'hold-database-reservation');
  await writeFile(gate, '');
  try {
    for (const db of [first, blocked]) {
      protectedWrites.push(insert(db, 3).catch(error => ({ error })));
    }
    const beforeDeadline = await observe('two WAL confirmations protect the other deadline-probe homes',
      { residentRoots: 3, running: 2, waiting: 0, pendingCommits: 2 });
    await writeFile(holdReservation, '');
    try {
      assert.deepEqual(json(await sql(newcomer, probe), 200, 'retry after a retirement deadline').results,
        [{ value: 17 }]);
      await observe('the stranded reservation produces one refusal without pinning its home', {
        admissionRetirements: beforeDeadline.admissionRetirements + 1,
        overloaded: beforeDeadline.overloaded + 1, residentRoots: 3, idleRetirements: 0,
        running: 2, pendingCommits: 2,
      });
    } finally {
      await unlink(holdReservation);
    }
  } finally {
    await unlink(gate);
    await Promise.all(protectedWrites);
  }
  for (const result of await Promise.all(protectedWrites)) {
    if (result.error) throw result.error;
    assert.equal(json(result, 200, 'protected deadline-probe write').success, true);
  }
  console.log('Three busy homes refused a fourth database. Idle admission preserved the queued read and confirmed rows.');
}

async function durableDatabaseOwnerDrain(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('durable-db-owner-drain');
  const path = `${tenant.path}/databases/ledger`;
  await waitForDurableMembership(cluster);
  const { change } = await cluster.api(path, { method: 'POST', token: tenant.token });
  await cluster.waitForChange(tenant.path, change);
  const query = body => cluster.api(`${path}/query`, { method: 'POST', body, token: tenant.token });
  const traces = () => cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
  const executions = async () => (await cluster.state(node)).executions.filter(row =>
    row.target.startsWith(`${tenant.name}/__databases@`));
  const prepared = async (expected, excluded = new Set()) => eventually(
    `the database has ${expected} prepared opens`, async () => {
      const rows = (await executions()).filter(row => !excluded.has(row.invocationId));
      assert.equal(rows.length, expected);
      assert.ok(rows.every(row => row.openAttempts?.length === 1 &&
        row.openAttempts[0].outcome === 'prepared' && row.dispatched), JSON.stringify(rows));
      return rows;
    }, { interval: 25 });
  const baseline = await durableGeneration(cluster, node);
  const seed = await query([{ sql: 'CREATE TABLE ledger (id INTEGER PRIMARY KEY)' },
    { sql: 'INSERT INTO ledger VALUES (19)' }]);
  assert.deepEqual(seed.map(statement => statement.success), [true, true]);
  const [original] = await prepared(1);
  const previous = original.openAttempts[0];
  const notice = `[native-shared-drain-test] notified durable generation=${baseline.generation} session=${previous.session}`;
  assert.equal((await traces()).includes(notice), false);
  const gate = join(cluster.durableLifecycleGate, 'idle-offset-next');
  await writeFile(gate, '180000');
  await rename(gate, join(cluster.durableLifecycleGate, 'idle-offset-ms'));
  await eventually('the durable owner notifies its peer before returning its connection', async () => {
    assert.ok((await traces()).includes(notice));
    const child = await durableGeneration(cluster, node);
    assert.equal(child.pid, baseline.pid);
    assert.equal(child.generation, baseline.generation);
    const admission = child.lifecycle.durableAdmission;
    assert.equal(admission.workerThreads, 0);
    assert.equal(admission.nativeSocketReservedDescriptors, 0);
    assert.equal(admission.residentRoots, 0);
  }, { interval: 50 });

  assert.deepEqual((await query({ sql: 'SELECT id FROM ledger' })).results, [{ id: 19 }]);
  const [replacement] = await prepared(1, new Set([original.invocationId]));
  const next = replacement.openAttempts[0];
  assert.equal(replacement.processGeneration, original.processGeneration);
  assert.notEqual(next.owner, previous.owner);
  assert.notEqual(next.session, previous.session);
  assert.equal(next.sequence, 1);
  assert.ok((await traces()).includes(notice));
  console.log(JSON.stringify({ event: 'durable-database-owner-drain', generation: baseline.generation,
    oldOwner: previous.owner, oldSession: previous.session, newOwner: next.owner, newSession: next.session }));
}

// The disk sampler runs once a minute. Keep this cluster separate: a real
// FULL response is possible after the first sample and there is no reclaim.
const previewLimit = 8192;
async function durableCachePreview(cluster) {
  await waitForDurableMembership(cluster);
  assert.equal(cluster.nodes.length, 3);
  const tenant = await cluster.tenant('cache-preview');
  await cluster.deploy(tenant, 'cache', `
    import { DurableObject } from 'cloudflare:workers';
    export class Cache extends DurableObject {
      async fetch(request) {
        const name = new URL(request.url).searchParams.get('name');
        if (request.method === 'POST') await this.ctx.storage.put('value', name.repeat(32768));
        const value = await this.ctx.storage.get('value');
        return Response.json({ id: this.ctx.id.toString(), intact: value === name.repeat(32768) });
      }
    }
    export default { fetch(request, env) {
      return env.CACHE.getByName(new URL(request.url).searchParams.get('name')).fetch(request);
    }};
  `, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Cache'] }],
    durable_objects: { bindings: [{ name: 'CACHE', class_name: 'Cache' }] } } });
  const call = async (name, method) => json(await request(cluster.urls[cluster.nodes[0]],
    `/${tenant.name}/cache/?name=${name}`, { method, timeout: 15000 }), 200, name);
  const written = new Map();
  for (const name of ['a', 'b', 'c', 'd']) {
    await Promise.all(cluster.nodes.map(async node => {
      const { disk } = (await cluster.state(node)).durableLog;
      assert.ok(Number(disk.usedBytes) < previewLimit,
        `${node} already FULL before writing ${name} (${disk.usedBytes} >= ${previewLimit}). ` +
        'Seed all four images before the first 60 s disk sample.');
    }));
    const { id, intact } = await call(name, 'POST');
    assert.equal(intact, true);
    written.set(id, name);
  }
  assert.equal(written.size, 4);

  const reports = await eventually('all four idle images reported under pressure', async () => {
    const rows = [];
    for (const node of cluster.nodes) {
      const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
      for (const line of logs.split('\n')) {
        const prefix = '[do-log] ';
        if (line.startsWith(prefix + '{"event":"database-would-evict"')) rows.push(JSON.parse(line.slice(prefix.length)));
      }
    }
    assert.ok(rows.length >= written.size, JSON.stringify(rows));
    return rows;
  }, { timeout: 145000, interval: 3000 });

  assert.equal(reports.length, written.size, JSON.stringify(reports));
  const seen = new Set();
  for (const row of reports) {
    const id = row.database.match(/\/objects\/([a-f0-9]{64})\/00000000\/$/)[1];
    assert.ok(written.has(id));
    assert.ok(!seen.has(id), `duplicate cache preview for ${id}`);
    seen.add(id);
    assert.equal(row.reason, 'pressure');
    assert.equal(Number(row.diskBytes), previewLimit);
    assert.ok(Number(row.usedBytes) >= previewLimit && Number(row.estimatedBytes) > previewLimit);
    assert.ok(Number(row.through) > 0 && Number(row.term) > 0 && row.idleMs >= 0);
    const { disk } = (await cluster.state(row.nodeId)).durableLog;
    assert.ok(Number(disk.usedBytes) >= previewLimit);
    assert.match(row.path, /^do\/[\w-]+\/[\w-]+\.sqlite$/);
    await cluster.compose(['exec', '-T', row.nodeId, 'test', '-f', '/var/lib/coworkerd/' + row.path]);
  }
  assert.deepEqual(seen, new Set(written.keys()));
  console.log(JSON.stringify({ event: 'cache-preview-retained', reports }));
  for (const [id, name] of written) assert.deepEqual(await call(name, 'GET'), { id, intact: true });
}

async function durableIdleSharedReopen(cluster) {
  const [node] = cluster.nodes;
  const cpuMax = (await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max'])).trim();
  const [quota, period] = cpuMax.split(/\s+/).map(Number);
  assert.ok(quota > 0 && period > 0 && quota === 2 * period, `two-CPU limit is active: ${cpuMax}`);
  console.log(JSON.stringify({ event: 'qualification-cpu-limit', quota, period }));
  const tenant = await cluster.tenant('durable-idle-reopen');
  const path = `/${tenant.name}/counter`;
  await cluster.deploy(tenant, 'counter', `
    import { DurableObject } from 'cloudflare:workers';
    export class Counter extends DurableObject {
      instance = crypto.randomUUID();
      async fetch() {
        const deliveries = (await this.ctx.storage.get('deliveries') ?? 0) + 1;
        await this.ctx.storage.put('deliveries', deliveries);
        return Response.json({ deliveries, instance: this.instance });
      }
    }
    export default { fetch(request, env) { return env.COUNTER.getByName('stable').fetch(request); } };
  `, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }],
    durable_objects: { bindings: [{ name: 'COUNTER', class_name: 'Counter' }] } } });
  const call = async client => {
    const response = await client.request(path);
    return { value: json(response, 200, 'durable idle reopen'), owner: response.owner };
  };
  const executionRows = async () => (await cluster.state(node)).executions.filter(row =>
    row.target.startsWith(`${tenant.name}/counter@`) && row.kind === 'durable');
  const prepared = async count => eventually(`${count} durable opens prepared exactly once`, async () => {
    const rows = await executionRows();
    assert.equal(rows.length, count);
    for (const row of rows) {
      assert.equal(row.dispatched, true, JSON.stringify(row));
      assert.equal(row.openAttempts.length, 1, JSON.stringify(row));
      assert.equal(row.openAttempts[0].outcome, 'prepared', JSON.stringify(row));
    }
    return rows;
  }, { interval: 25 });
  const registrations = async () => {
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
    return Array.from(logs.matchAll(/^\[native-shared-transport-test\] durable (connect|register)$/gm),
      match => match[1]);
  };

  const loops = await cluster.forwardingLoopCount(node);
  const diagnosticLoops = cluster.nodeEnvironment?.(node)?.COWORKERD_FORWARDING_HEADER_FOR_TEST === '1'
    ? loops : undefined;
  const ownerCount = loops || 1;
  const sessions = new Map();
  const clients = new Map();
  const openedClients = [];
  try {
    const observed = new Set();
    let deliveries = 0;
    let firstInstance;
    const observeCall = async (client, reopened = false) => {
      const { value, owner } = await call(client);
      assert.equal(value.deliveries, ++deliveries);
      if (firstInstance === undefined) firstInstance = value.instance;
      else if (reopened) assert.notEqual(value.instance, firstInstance);
      else assert.equal(value.instance, firstInstance);
      const rows = await prepared(deliveries);
      const fresh = rows.filter(row => !observed.has(row.invocationId));
      assert.equal(fresh.length, 1);
      const row = fresh[0];
      observed.add(row.invocationId);
      const open = row.openAttempts[0];
      if (owner !== undefined) assert.equal(open.nodeOwner, owner, 'native receipt matches the diagnostic owner');
      assert.ok(Number.isInteger(open.nodeOwner) &&
        (loops ? open.nodeOwner >= 1 && open.nodeOwner <= loops : open.nodeOwner === 0));
      const previous = sessions.get(open.nodeOwner);
      if (previous) {
        assert.equal(row.processGeneration, previous.processGeneration);
        assert.deepEqual([open.owner, open.ownerIncarnation, open.session, open.sequence],
          [previous.owner, previous.ownerIncarnation, previous.session, previous.sequence + 1]);
        if (reopened) assert.equal(clients.get(open.nodeOwner), client, 'the same socket retained its receiving owner');
      } else {
        assert.equal(reopened, false, 'every receiving owner must be warm before retirement');
        assert.equal(open.sequence, 1);
        clients.set(open.nodeOwner, client);
      }
      sessions.set(open.nodeOwner, {...open, processGeneration: row.processGeneration});
      assert.deepEqual(await registrations(), Array.from({ length: sessions.size },
        () => ['connect', 'register']).flat(), 'each sequentially observed session connects before registering');
      return {nodeOwner: open.nodeOwner, instance: value.instance};
    };
    // SO_REUSEPORT assigns TCP connections, not requests, to receiving loops.
    // Keep one connection for every configured owner across retirement. A
    // bounded sampling failure must not silently qualify a single-owner run.
    for (let index = 0; index < 64 && sessions.size < ownerCount; ++index) {
      const client = pinnedIngress(cluster.urls[node], diagnosticLoops);
      openedClients.push(client);
      await observeCall(client);
    }
    assert.equal(sessions.size, ownerCount, `receiving owners sampled: ${[...sessions.keys()]}`);
    const observedOwners = sessions.size;
    assert.equal(new Set([...sessions.values()].map(open => open.owner)).size, 1, 'all sessions share one home');
    assert.equal(new Set([...sessions.values()].map(open => open.session)).size, observedOwners);
    const before = await eventually('the first durable tree is published as resident', async () => {
      const child = await durableGeneration(cluster, node);
      assert.equal(child.lifecycle.durableAdmission.residentRoots, 1);
      return child;
    }, { interval: 25 });
    const priorRegistrations = await registrations();
    assert.deepEqual(priorRegistrations, Array.from({ length: observedOwners }, () => ['connect', 'register']).flat());
    const control = name => join(cluster.durableLifecycleGate, name);
    await writeFile(control('idle-offset-next'), '180000');
    await rename(control('idle-offset-next'), control('idle-offset-ms'));
    let retired;
    await eventually('idle retirement drops the tree and preserves the cached home', async () => {
      const child = await durableGeneration(cluster, node);
      const admission = child.lifecycle.durableAdmission;
      assert.equal(child.pid, before.pid);
      assert.equal(child.generation, before.generation);
      assert.equal(admission.residentRoots, 0);
      assert.equal(admission.idleRetirements, before.lifecycle.durableAdmission.idleRetirements + 1);
      assert.equal(admission.workerThreads, 1);
      assert.equal(admission.nativeSocketReservedDescriptors, observedOwners);
      retired = child;
    }, { interval: 50 });

    const reused = new Set();
    let reopenedInstance;
    for (const client of clients.values()) {
      const next = await observeCall(client, true);
      if (reopenedInstance === undefined) reopenedInstance = next.instance;
      else assert.equal(next.instance, reopenedInstance, 'all owners share the same reopened root');
      reused.add(next.nodeOwner);
    }
    assert.deepEqual(reused, new Set(clients.keys()), 'each pinned receiving session is reused after idle retirement');
    assert.deepEqual(await registrations(), priorRegistrations);
    console.log(JSON.stringify({ event: 'durable-idle-shared-reopen', sessions: [...sessions], deliveries,
      priorIdleRetirements: before.lifecycle.durableAdmission.idleRetirements,
      idleRetirements: retired.lifecycle.durableAdmission.idleRetirements,
      durableConnections: observedOwners, configuredOwners: ownerCount }));
  } finally {
    for (const client of openedClients) client.close();
  }
}

async function durableHomeReuse(cluster, placeWaiter = false) {
  const [owner] = cluster.nodes;
  const loops = await cluster.forwardingLoopCount(owner);
  const cpuMax = (await cluster.compose(['exec', '-T', owner, 'cat', '/sys/fs/cgroup/cpu.max'])).trim();
  const [quota, period] = cpuMax.split(/\s+/).map(Number);
  assert.ok(quota > 0 && period > 0 && quota === 2 * period, `two-CPU limit is active: ${cpuMax}`);
  console.log(JSON.stringify({ event: 'durable-home-reuse-cpu-limit', quota, period }));
  const tenants = [];
  for (const name of ['home-first', 'home-second', 'home-third']) {
    const tenant = await cluster.tenant(name);
    tenants.push(tenant);
    tenant.change = await cluster.deploy(tenant, 'worker', `
      import { DurableObject } from 'cloudflare:workers';
      let copy;
      export class Counter extends DurableObject {
        instance = crypto.randomUUID();
        async fetch(request) {
          copy ??= crypto.randomUUID();
          const op = new URL(request.url).pathname;
          if (op === '/hold') {
            await new Promise(resolve => { this.release = resolve; });
            this.release = undefined;
          }
          if (op === '/release') this.release?.();
          if (op === '/write') await this.ctx.storage.put('value', await request.text());
          return Response.json({ copy, instance: this.instance, value: (await this.ctx.storage.get('value')) ?? null });
        }
      }
      export default { fetch(request, env) {
        const { pathname, searchParams } = new URL(request.url);
        return env.OBJECT.getByName(pathname.split('/').at(-1)).fetch(
          'http://object/' + (searchParams.get('op') ?? 'read'),
          searchParams.has('value') ? { method: 'POST', body: searchParams.get('value') } : {});
      } };
    `, { wrangler: {
      durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'Counter' }] },
      migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }],
    } });
  }
  const [first, second, third] = tenants;
  const call = (tenant, root, params = {}) => request(cluster.urls[owner],
    `/${tenant.name}/worker/${root}?${new URLSearchParams(params)}`, { timeout: 12000 });
  const read = async (tenant, root) => json(await call(tenant, root), 200, `${tenant.name}/${root}`);
  const snapshot = () => durableGeneration(cluster, owner);
  const threadRefusals = async () => {
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', owner]);
    return [...logs.matchAll(/^\[durable-admission\] (\{[^\n]+\})$/gm)]
      .filter(match => JSON.parse(match[1]).resource === 'child registration threads').length;
  };
  const initial = await eventually('the empty child reserves no homes', async () => {
    const child = await snapshot();
    assert.equal(child.lifecycle.durableAdmission.workerThreads, 0);
    assert.equal(child.lifecycle.durableAdmission.homeReservedDescriptors, 0);
    assert.equal(child.lifecycle.durableAdmission.homeReservedBytes, 0);
    return child;
  });
  for (const tenant of tenants) await cluster.waitForChange(tenant.path, tenant.change);
  const roots = new Map();
  for (const tenant of [first, second]) {
    const copies = [];
    for (const root of ['a', 'b']) {
      const value = tenant.name + '-' + root;
      const saved = json(await call(tenant, root, { op: 'write', value }), 200, 'confirmed write');
      assert.equal(saved.value, value);
      roots.set(value, saved);
      copies.push(saved.copy);
    }
    assert.equal(copies[0], copies[1], 'both roots share one home');
  }
  assert.notEqual(roots.get('home-first-a').copy, roots.get('home-second-a').copy);

  const holdFirst = call(first, 'a', { op: 'hold' });
  const holdSecond = call(second, 'a', { op: 'hold' });
  void holdFirst.catch(() => {});
  void holdSecond.catch(() => {});
  const onlyProtectedSession = async () => {
    const observed = await cluster.state(owner);
    const child = observed.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(child.pid, initial.pid);
    assert.equal(child.generation, initial.generation);
    const { durableAdmission: state } = child.lifecycle;
    assert.equal(state.running, 1);
    assert.equal(state.waiting, 0);
    assert.equal(state.homeSessions, 0);
    assert.equal(state.homeSettlingClaims, 0);
    return {state, executions: observed.executions};
  };
  try {
    await eventually('both homes have a running event and an idle sibling', async () => {
      const { lifecycle: { durableAdmission: state } } = await snapshot();
      assert.equal(state.running, 2);
      assert.equal(state.residentRoots, 4);
    }, { interval: 25 });
    const refusal = json(await call(third, 'a'), 503, 'all homes are in use');
    assertDurableCapacityRefusal(refusal);
    const before = (await snapshot()).lifecycle.durableAdmission;
    assert.equal(before.homeRetirements, 0);
    const refusals = await threadRefusals();
    const settling = join(cluster.durableLifecycleGate, 'hold-response-session');
    await writeFile(settling, '1');
    let replacement;
    let replacementStarted;
    try {
      json(await call(first, 'a', { op: 'release' }), 200, 'release the first home');
      json(await holdFirst, 200, 'first running event completed');
      await eventually('the answered home is eligible to settle', async () => {
        const { lifecycle: { durableAdmission: state } } = await snapshot();
        assert.equal(state.homeResponseSettlingReadyForTest, true);
      }, { timeout: 3000, interval: 25 });
      const withdrawReplacement = new AbortController();
      replacementStarted = performance.now();
      replacement = fetch(`${cluster.urls[owner]}/${third.name}/worker/a`, {
        signal: AbortSignal.any([withdrawReplacement.signal, cluster.signal]),
      }).then(async response => json({ status: response.status, text: await response.text() }, 200, 'replacement'));
      void replacement.catch(() => {});
      const claimed = await eventually('the replacement observes the held answered session', async () => {
        const { lifecycle: { durableAdmission: state } } = await snapshot();
        assert.equal(state.homeRetirements, before.homeRetirements);
        assert.ok(state.homeResponseSettlingRetries > before.homeResponseSettlingRetries);
        assert.equal(state.homeSettlingClaims, 1);
        return state;
      }, { timeout: 5000, interval: 25 });
      // A registration behind an existing retirement waits without claiming
      // another home. Awaiting its deadline here would keep the selected home
      // blocked past its own settling deadline and lose the replacement too.
      const cancel = new AbortController();
      let competingFinished = false;
      const competing = fetch(`${cluster.urls[owner]}/${third.name}/worker/b`, {
        signal: AbortSignal.any([cancel.signal, cluster.signal]),
      }).then(async response => json({ status: response.status, text: await response.text() }, 200, 'waiting replacement'))
        .finally(() => { competingFinished = true; });
      void competing.catch(() => {});
      const unchanged = state => {
        for (const name of ['homeSettlingClaims', 'homeRetirements', 'workerThreads',
          'homeReservedDescriptors', 'homeReservedBytes', 'trees', 'residentRoots', 'running', 'waiting']) {
          assert.equal(state[name], claimed[name], name);
        }
      };
      try {
        await eventually('the competing registration waits with one charged socket and no home claim', async () => {
          const { lifecycle: { durableAdmission: state } } = await snapshot();
          unchanged(state);
          assert.equal(competingFinished, false);
          assert.equal(state.reservedDescriptors, claimed.reservedDescriptors + 1);
          assert.ok(state.reservedBytes > claimed.reservedBytes);
        }, { timeout: 1000, interval: 10 });
      } catch (error) {
        cancel.abort();
        throw error;
      }
      if (placeWaiter) {
        withdrawReplacement.abort();
        await assert.rejects(replacement, { name: 'AbortError' });
        replacement = competing;
        await eventually('the unassigned waiter takes the withdrawn exclusive claim', async () => {
          const { lifecycle: { durableAdmission: state } } = await snapshot();
          unchanged(state);
          assert.equal(state.reservedDescriptors, claimed.reservedDescriptors);
          assert.equal(state.reservedBytes, claimed.reservedBytes);
          assert.equal(competingFinished, false);
        }, { timeout: 1000, interval: 10 });
      } else {
        cancel.abort();
        await assert.rejects(competing, { name: 'AbortError' });
        await eventually('withdrawing the unassigned registration returns its credits before retirement', async () => {
          const { lifecycle: { durableAdmission: state } } = await snapshot();
          unchanged(state);
          assert.equal(state.reservedDescriptors, claimed.reservedDescriptors);
          assert.equal(state.reservedBytes, claimed.reservedBytes);
        }, { timeout: 1000, interval: 10 });
      }
    } finally {
      await unlink(settling);
      if (replacementStarted !== undefined) console.log(JSON.stringify({
        event: 'durable-home-reuse-gate-time', placeWaiter,
        forwardingLoops: loops,
        replacementToUnlinkMs: performance.now() - replacementStarted,
      }));
    }
    const newcomer = await replacement;
    assert.equal(await threadRefusals(), refusals, 'neither waiting registration reached its refusal deadline');
    assert.notEqual(newcomer.copy, roots.get('home-first-a').copy);
    const retained = await read(second, 'b');
    assert.deepEqual(retained, roots.get('home-second-b'), 'the other home was preserved');
    await eventually('one retirement returned both roots on the same child', async () => {
      const {state, executions} = await onlyProtectedSession();
      assert.equal(state.residentRoots, 3, 'the publication includes the newcomer and both protected roots');
      assert.equal(state.workerThreads, 2);
      // The retired home's sockets must all be gone. Each surviving home may
      // have one session per receiving owner; derive those exact identities
      // independently from successful native receipts, not the socket counter.
      const sessions = new Map();
      const homes = new Set();
      for (const tenant of [second, third]) {
        const rows = executions.filter(row => row.kind === 'durable' &&
          row.target === `${tenant.name}/worker@v1` && row.dispatched);
        assert.ok(rows.length > 0);
        const tenantHomes = new Set();
        for (const row of rows) {
          assert.equal(row.openAttempts.length, 1);
          const open = row.openAttempts[0];
          assert.equal(open.outcome, 'prepared');
          assert.ok(loops ? open.nodeOwner >= 1 && open.nodeOwner <= loops : open.nodeOwner === 0);
          const home = `${open.owner}:${open.ownerIncarnation}`;
          tenantHomes.add(home); homes.add(home);
          const key = `${open.nodeOwner}:${home}`;
          if (sessions.has(key)) assert.equal(open.session, sessions.get(key), 'one cached session per receiving owner and home');
          else sessions.set(key, open.session);
        }
        assert.equal(tenantHomes.size, 1, 'both roots retain the same home');
      }
      assert.equal(homes.size, 2);
      assert.equal(state.nativeSocketReservedDescriptors, sessions.size);
      assert.equal(state.homeRetirements, 1);
      assert.equal(state.admissionRetirements, 2);
    }, { interval: 25 });

    const reopened = await read(first, 'a');
    assert.equal(reopened.value, 'home-first-a');
    assert.notEqual(reopened.instance, roots.get(reopened.value).instance);
    assert.notEqual(reopened.copy, roots.get(reopened.value).copy);
    const sibling = await read(first, 'b');
    assert.equal(sibling.value, 'home-first-b');
    assert.notEqual(sibling.instance, roots.get(sibling.value).instance);
    assert.equal(sibling.copy, reopened.copy);
    json(await call(second, 'a', { op: 'release' }), 200, 'release the protected home');
    json(await holdSecond, 200, 'the event on the protected home completed');
  } finally {
    await Promise.allSettled([first, second].map(tenant => call(tenant, 'a', { op: 'release' })));
    await Promise.allSettled([holdFirst, holdSecond]);
  }
}

function assertDurableResourceAdmission({ processes }) {
  assert.ok(!Object.hasOwn(processes.configuration, 'durableInFlightLimit'));
  assert.ok(!Object.hasOwn(processes.configuration, 'durableRawInFlightLimit'));
  assert.ok(processes.nativeExecutionMemory.limit > 0);
  assert.ok(processes.invocationDescriptors.limit > 0);
}

async function durableResponseCredit(cluster) {
  const [owner] = cluster.nodes;
  const tenant = await cluster.tenant('response-credit');
  await cluster.deploy(tenant, 'worker', `
    import { DurableObject } from 'cloudflare:workers';
    export class Reply extends DurableObject {
      fetch(request) {
        const path = new URL(request.url).pathname;
        if (path.endsWith('/fixed')) return new Response('complete');
        if (path.endsWith('/empty')) return new Response(null, { status: 204 });
        if (path.endsWith('/stream')) {
          return new Response(new ReadableStream({
            start(controller) {
              controller.enqueue(new TextEncoder().encode('complete'));
              controller.close();
            }
          }));
        }
        const { readable, writable } = new FixedLengthStream(2);
        const writer = writable.getWriter();
        void writer.write(new Uint8Array([97])).catch(() => {});
        return new Response(readable);
      }
    }
    export default { fetch(request, env) { return env.OBJECT.getByName('reply').fetch(request); } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'Reply' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Reply'] }],
  } });
  const address = cluster.urls[owner] + '/' + tenant.name + '/worker/';
  const gate = join(cluster.durableLifecycleGate, 'hold-durable-http-release');
  assertDurableResourceAdmission(await cluster.state(owner));
  const admissions = async (inFlight, admissionInFlight) => {
    const { placement, processes } = await cluster.state(owner);
    const process = processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(process.state, 'ready');
    assert.equal(process.inFlight, inFlight, 'attempts still retained by the node');
    // This is a node-wide counter: the ordinary Worker awaiting a partial DO
    // response also retains charged progress/lifetime records. Do not treat it
    // as the durable process's private counter or hard-code C++ record sizes.
    const attemptBytes = processes.nativeExecutionMemory.attemptBytes;
    if (inFlight === 0) assert.equal(attemptBytes, 0, 'all attempt records returned');
    else assert.ok(attemptBytes >= inFlight * 4096, 'retained durable attempt records remain charged');
    assert.ok(attemptBytes <= processes.nativeExecutionMemory.limit, 'attempt records remain within the node budget');
    console.log('  response-credit ' + JSON.stringify({inFlight, admissionInFlight, attemptBytes,
      ordinaryInFlight: processes.entries.filter(entry => entry.processClass === 'ordinary')
        .reduce((sum, entry) => sum + entry.inFlight, 0)}));
    assert.equal(process.admissionInFlight, admissionInFlight, 'process admission count');
    assert.equal(placement.active.nested, inFlight, 'node drain count');
    assert.equal(placement.inFlight.nested, admissionInFlight, 'node admission count');
  };
  const waitForReleaseGate = count => eventually('node holds the transport release', async () => {
    const log = await cluster.compose(['logs', '--no-color', owner]);
    const holds = log.split('[durable-http-test] release held').length - 1;
    assert.equal(holds, count);
  }, { timeout: 5000, interval: 25 });

  let holds = 0;
  for (const [kind, status, content] of [['fixed', 200, 'complete'], ['stream', 200, 'complete'], ['empty', 204, '']]) {
    await writeFile(gate, '');
    try {
      const response = await fetch(address + kind, { signal: AbortSignal.timeout(8000) });
      assert.equal(response.status, status);
      assert.equal(await response.text(), content);
      await waitForReleaseGate(++holds);
      await admissions(1, 0);
    } finally {
      await unlink(gate);
    }
    await eventually('completed transport releases its remaining count', () => admissions(0, 0),
      { timeout: 3000, interval: 25 });
  }

  await writeFile(gate, '');
  const abort = new AbortController();
  try {
    const response = await fetch(address + 'partial', {
      signal: AbortSignal.any([abort.signal, AbortSignal.timeout(8000)]),
    });
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('content-length'), '2');
    const reader = response.body.getReader();
    const { value, done } = await reader.read();
    assert.equal(done, false);
    assert.deepEqual([...value], [97]);
    await admissions(1, 1);
    abort.abort();
    await waitForReleaseGate(++holds);
    await admissions(1, 1);
  } finally {
    abort.abort();
    await unlink(gate);
  }
  await eventually('cancelled transport releases its admission count on teardown', () => admissions(0, 0),
    { timeout: 3000, interval: 25 });
}

async function durableProcessSelectionRefusal(cluster) {
  const [owner] = cluster.nodes;
  const loops = await cluster.forwardingLoopCount(owner);
  const tenant = await cluster.tenant('durable-selection-refusal');
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 1]]));
  const [db] = databases.get(owner);
  const query = sql => request(cluster.urls.apiserver, db.path + '/query', {
    method: 'POST', token: tenant.token, body: { sql }, timeout: 12000,
  });
  json(await query('CREATE TABLE verification (value INT)'), 200, 'create verification table');
  await cluster.deploy(tenant, 'worker', `
    import { DurableObject } from 'cloudflare:workers';
    export class Reply extends DurableObject {
      fetch(request) {
        if (new URL(request.url).pathname.endsWith('/completed')) return new Response('complete');
        const { readable, writable } = new FixedLengthStream(2);
        const writer = writable.getWriter();
        void writer.write(new Uint8Array([97])).catch(() => {});
        return new Response(readable);
      }
    }
    export default { fetch(request, env) { return env.OBJECT.getByName('held').fetch(request); } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'Reply' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Reply'] }],
  } });
  let idleOffset = 0;
  const retirePreparedHome = async () => {
    const before = await durableGeneration(cluster, owner);
    // Preparation must not leave the database's only home competing with the
    // object whose held response is supposed to consume it in the actual test.
    const next = join(cluster.durableLifecycleGate, 'idle-offset-next');
    idleOffset += 180000;
    await writeFile(next, String(idleOffset));
    await rename(next, join(cluster.durableLifecycleGate, 'idle-offset-ms'));
    await eventually('idle preparation releases its root and exclusive home', async () => {
      const current = await durableGeneration(cluster, owner);
      assert.equal(current.pid, before.pid);
      assert.equal(current.generation, before.generation);
      assert.equal(current.lifecycle.durableAdmission.running, 0);
      assert.equal(current.lifecycle.durableAdmission.waiting, 0);
      assert.equal(current.lifecycle.durableAdmission.residentRoots, 0);
      assert.equal(current.lifecycle.durableAdmission.homes, 0);
    });
  };
  await retirePreparedHome();
  const gate = join(cluster.durableLifecycleGate, 'hold-durable-process-selection');
  const waitForSelection = count => eventually('the SQL write is waiting to select its process', async () => {
    const log = await cluster.compose(['logs', '--no-color', owner]);
    assert.equal(log.split('[durable-process-test] selection held').length - 1, count);
  }, { timeout: 5000, interval: 25 });
  const releaseSelection = () => unlink(gate).catch(error => {
    if (error.code !== 'ENOENT') throw error;
  });
  const abort = new AbortController();
  await writeFile(gate, '');
  const write = query('INSERT INTO verification VALUES (1)');
  void write.catch(() => {});
  try {
    await waitForSelection(1);
    const held = await fetch(cluster.urls[owner] + '/' + tenant.name + '/worker', {
      signal: AbortSignal.any([abort.signal, AbortSignal.timeout(8000)]),
    });
    assert.equal(held.status, 200);
    assert.deepEqual([...(await held.body.getReader().read()).value], [97]);
    const { admissionInFlight, state } = await durableGeneration(cluster, owner);
    assert.equal(state, 'ready');
    assert.equal(admissionInFlight, 1);
    await unlink(gate);
    const refusal = json(await write, 503, 'the ready process has no home available for the SQL event');
    assert.equal(refusal.code, 'OVERLOADED');
    assert.equal(refusal.dispatched, false);
    assert.equal(refusal.retryable, true);
  } finally {
    abort.abort();
    await releaseSelection();
    await Promise.allSettled([write]);
  }
  await eventually('the process returns capacity after cancellation', async () => {
    assert.equal((await durableGeneration(cluster, owner)).admissionInFlight, 0);
  }, { timeout: 5000, interval: 25 });
  assert.deepEqual(json(await query('SELECT value FROM verification'), 200, 'refused write did not execute').results, []);
  json(await query('INSERT INTO verification VALUES (1)'), 200, 'retry the refused write');
  assert.deepEqual(json(await query('SELECT value FROM verification'), 200, 'the write ran once').results, [{ value: 1 }]);

  const attemptCounts = (retained, admitted) => eventually('durable attempt records and foreground activity settle', async () => {
    const snapshot = await cluster.state(owner);
    assertDurableResourceAdmission(snapshot);
    const { processes } = snapshot;
    const memory = processes.nativeExecutionMemory;
    assert.equal(memory.durableAttemptRecordBytes, 4096);
    assert.ok(Number.isSafeInteger(memory.mailboxAttemptRecordBytes) && memory.mailboxAttemptRecordBytes > 0);
    // A retained receiving HTTP service also keeps its prepaid native reports,
    // CONTROL report owner and synchronized client state. Count their declared
    // charges exactly; CONTROL's legacy durable service retains only the call.
    const bytesPerAttempt = memory.durableAttemptRecordBytes + (loops ? memory.mailboxAttemptRecordBytes : 0);
    assert.equal(memory.attemptBytes, retained * bytesPerAttempt);
    const durable = processes.entries.find(entry => entry.processClass === 'durable');
    const ordinary = processes.entries.find(entry => entry.processClass === 'ordinary');
    assert.equal(durable.state, 'ready');
    assert.equal(durable.inFlight, retained);
    assert.equal(durable.admissionInFlight, admitted);
    assert.equal(ordinary.inFlight, 0);
  }, { timeout: 3000, interval: 25 });
  await attemptCounts(0, 0);
  await retirePreparedHome();
  const holdRelease = join(cluster.durableLifecycleGate, 'hold-durable-http-release');
  const completed = () => request(cluster.urls[owner], '/' + tenant.name + '/worker/completed');
  await writeFile(holdRelease, '');
  try {
    const first = await completed();
    assertStatus(first, 200, 'the first response completed');
    assert.equal(first.text, 'complete');
    await attemptCounts(1, 0);

    for (let retained = 2; retained <= 3; ++retained) {
      const replacement = await completed();
      assertStatus(replacement, 200, 'a new event can use the same home with earlier responses still retained');
      assert.equal(replacement.text, 'complete');
      await attemptCounts(retained, 0);
    }
  } finally {
    await unlink(holdRelease);
  }
  await attemptCounts(0, 0);
  assert.deepEqual(json(await query('SELECT value FROM verification'), 200, 'only the retried write executed').results,
    [{ value: 1 }]);
}

// This load regression exercises callers that issue their next first open only
// after receiving the current reply. The gated cases assert the credit and
// replacement transitions deterministically.
async function durableRollingFirstCalls(cluster) {
  const [owner] = cluster.nodes;
  const callers = 48;
  const opensPerCaller = 96;
  const tenant = await cluster.tenant('rolling-first-calls');
  await cluster.deploy(tenant, 'worker', `
    import { DurableObject } from 'cloudflare:workers';
    export class Record extends DurableObject {
      async fetch(request) {
        const path = new URL(request.url).pathname;
        const previous = await this.ctx.storage.get('value');
        if (previous !== undefined) return new Response('duplicate execution', { status: 409 });
        await this.ctx.storage.put('value', path);
        if (path.endsWith('/stream')) {
          const body = new ReadableStream({
            start(controller) {
              controller.enqueue(new TextEncoder().encode(path));
              controller.close();
            }
          });
          return new Response(body);
        }
        return new Response(path);
      }
    }
    export default {
      fetch(request, env) {
        const path = new URL(request.url).pathname;
        return env.OBJECT.getByName(path).fetch(request);
      }
    };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'Record' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Record'] }],
  } });
  const state = await cluster.state(owner);
  assertDurableResourceAdmission(state);
  const original = await durableGeneration(cluster, owner);
  const prefix = '/' + tenant.name + '/worker';
  let attempted = 0;
  let completed = 0;
  let capacityRefusals = 0;
  const results = await Promise.allSettled(Array.from({ length: callers }, async (_, caller) => {
    for (let call = 0; call < opensPerCaller; ++call) {
      const path = `${prefix}/${caller}/${call}/${call % 2 ? 'stream' : 'fixed'}`;
      ++attempted;
      const reply = await request(cluster.urls[owner], path, { timeout: 12000 });
      if (reply.status === 503 && json(reply, 503, path).code === 'OVERLOADED') ++capacityRefusals;
      assertStatus(reply, 200, path);
      assert.equal(reply.text, path);
      ++completed;
    }
  }));
  console.log(`Rolling first calls with ${callers} callers: ${completed}/${attempted} complete, ${capacityRefusals} capacity refusals`);
  const errors = results.filter(result => result.status === 'rejected').map(result => result.reason);
  if (errors.length !== 0) throw new AggregateError(errors, errors[0].message);
  const after = await durableGeneration(cluster, owner);
  assert.equal(after.generation, original.generation);
  assert.equal(after.pid, original.pid);
}

async function threadedDatabaseAdmissionMixed(cluster) {
  const [owner] = cluster.nodes;
  const homes = 4;
  const count = 36;
  const competitorCount = 6;
  // Leave time to receive a refusal after the node's five-second preface wait.
  const requestTimeout = 7500;
  const sqlTenant = await cluster.tenant('sql-mixed', { durableObjectNamespaces: count });
  const objectTenant = await cluster.tenant('sql-mixed-objects', {
    workers: competitorCount, durableObjectNamespaces: competitorCount,
  });
  const workers = Array.from({ length: competitorCount }, (_, index) => 'object-' + index);
  for (const name of workers) {
    await cluster.deploy(objectTenant, name, `
      export class Service { fetch() { return new Response('admitted'); } }
      export default { fetch(request, env) { return env.SERVICE.getByName('one').fetch(request); } };
    `, { wrangler: {
      durable_objects: { bindings: [{ name: 'SERVICE', class_name: 'Service' }] },
      migrations: [{ tag: 'v1', new_sqlite_classes: ['Service'] }],
    } });
  }
  const { databases } = await createDatabaseHomes(cluster, sqlTenant, new Map([[owner, count]]));
  const names = databases.get(owner);
  const query = db => request(cluster.urls.apiserver, db.path + '/query', {
    method: 'POST', token: sqlTenant.token, body: { sql: 'SELECT 1 AS value' }, timeout: requestTimeout,
  });
  let capacityRefusals = 0;
  const expectQuery = async (db, retry = false) => {
    const until = performance.now() + 8000;
    for (;;) {
      const response = await query(db);
      if (response.status !== 503 || !retry) {
        assert.deepEqual(json(response, 200, db.name).results, [{ value: 1 }]);
        return;
      }
      assertDurableCapacityRefusal(json(response, 503, db.name));
      ++capacityRefusals;
      assert.ok(performance.now() < until, `${db.name} did not obtain an idle home`);
      await delay(40);
    }
  };
  for (const db of names.slice(0, homes)) await expectQuery(db);
  const before = await eventually('four homes hold settled databases before the scan', async () => {
    const state = await durableGeneration(cluster, owner);
    const { residentRoots, running } = state.lifecycle.durableAdmission;
    if (residentRoots !== homes || running !== 0) notReady(`${residentRoots} roots, ${running} running`);
    return state;
  }, { interval: 25 });

  const competitors = workers.map(name => ({ name, admitted: 0, refused: 0 }));
  const errors = [];
  let scanning = false;
  async function compete(worker) {
    const path = '/' + objectTenant.name + '/' + worker.name;
    let reply;
    try {
      reply = await request(cluster.urls[owner], path, { timeout: requestTimeout });
      if (reply.status === 503) {
        assertDurableCapacityRefusal(json(reply, 503, path));
        if (scanning) ++worker.refused;
      } else {
        assertStatus(reply, 200, path);
        assert.equal(reply.text, 'admitted');
        if (scanning) ++worker.admitted;
      }
    } catch (cause) {
      const answer = reply ? `HTTP ${reply.status} ${reply.text}` : cause.message;
      errors.push(new Error(`${owner} ${path}: ${answer}`, { cause }));
    }
  }
  function checkErrors() {
    if (errors.length) {
      throw new AggregateError(errors, `${errors.length} unexpected mixed-load results, first: ${errors[0].message}`);
    }
  }

  // One warm-up per Worker. Count only complete requests inside the SQL
  // scan. A pre-execution refusal can be retried but is never progress.
  await Promise.all(competitors.map(compete));
  checkErrors();
  scanning = true;
  const scan = async () => {
    try {
      for (const db of names.slice(homes)) {
        if (errors.length) break;
        await expectQuery(db, true);
      }
    } catch (error) {
      errors.push(error);
    } finally {
      scanning = false;
    }
  };
  await Promise.all([scan(), ...competitors.map(async worker => {
    while (scanning && !errors.length) await compete(worker);
  })]);
  checkErrors();
  const missing = competitors.filter(worker => worker.admitted === 0);
  assert.equal(missing.length, 0, `no progress during SQL scan: ${JSON.stringify(missing)}`);
  await eventually('the same process retires databases for the scan while tenant Workers compete', async () => {
    const after = await durableGeneration(cluster, owner);
    assert.equal(after.pid, before.pid);
    assert.equal(after.generation, before.generation);
    const retired = after.lifecycle.durableAdmission.admissionRetirements;
    if (retired < count - homes) notReady(`only ${retired} retirements`);
    assert.ok(retired >= count - homes);
  }, { interval: 25 });
  console.log(`Database scan completed with ${capacityRefusals} retryable capacity refusals`);
}

async function threadedSqlDefaultMailbox(cluster) {
  const [owner, ingress] = cluster.nodes;
  const tenant = await cluster.tenant('sql-default-mailbox', { durableObjectNamespaces: 64 });
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 1]]));
  const [db] = databases.get(owner);
  const query = { sql: 'SELECT value FROM records WHERE id = ?', params: [1] };
  const sql = body => cluster.api(`${db.path}/query`, {
    method: 'POST', token: tenant.token, body, timeout: 35000,
  });
  await cluster.deploy(tenant, 'read', `export default { async fetch(request, env) {
    const row = await env.DB.prepare(${JSON.stringify(query.sql)}).bind(1).first();
    return Response.json(row);
  } };`, { wrangler: { d1_databases: [{ binding: 'DB', database_name: db.name }] } });
  // Exercise the binding across nodes so the Worker roots and database calls
  // each use their node's default admission budget.
  const d1 = async () => json(await workerCall(cluster, ingress, tenant, 'read', { timeout: 35000 }), 200, 'D1 read');

  await waitForDurableMembership(cluster);
  const seed = await sql([
    { sql: 'CREATE TABLE records (id INTEGER PRIMARY KEY, value TEXT NOT NULL)' },
    { sql: 'INSERT INTO records VALUES (?, ?)', params: [1, db.name] },
  ]);
  assert.deepEqual(seed.map(result => result.success), [true, true]);
  const row = { value: db.name };
  const before = await eventually('the D1 Worker serves the row and the threaded owner reports the resident database', async () => {
    assert.deepEqual(await d1(), row);
    const process = await durableGeneration(cluster, owner);
    assert.equal(process.lifecycle.durableServer, 'threaded');
    assert.equal(process.lifecycle.durableAdmission.residentRoots, 1);
    return process;
  });

  const clients = 128;
  const failures = [];
  for (const [route, read] of [
    ['HTTP SQL', async () => {
      const result = await sql(query);
      assert.equal(result.success, true, result.error);
      assert.deepEqual(result.results, [row]);
    }],
    ['D1', async () => assert.deepEqual(await d1(), row)],
  ]) {
    await eventually(`${route} starts with idle node admission counters`, async () => {
      const states = await Promise.all(cluster.nodes.map(node => cluster.state(node)));
      for (const state of states) assert.equal(state.placement.inFlight.total, 0);
    });
    const start = performance.now();
    const replies = await Promise.allSettled(Array.from({ length: clients }, () => read()));
    const rejected = replies.filter(reply => reply.status === 'rejected');
    const summary = `${route}: ${clients - rejected.length}/${clients} concurrent single-row reads returned the seeded row`;
    console.log(`${summary} in ${Math.round(performance.now() - start)} ms`);
    if (rejected.length) failures.push(`${summary}\n${rejected[0].reason.stack}`);
  }
  assert.equal(failures.length, 0, failures.join('\n'));

  const after = await durableGeneration(cluster, owner);
  assert.equal(after.pid, before.pid);
  assert.equal(after.generation, before.generation);
  assert.equal(after.lifecycle.durableAdmission.overloaded, before.lifecycle.durableAdmission.overloaded);
}

async function threadedSqlMemoryLimit(cluster) {
  const [owner, ingress] = cluster.nodes;
  const tenant = await cluster.tenant('sql-memory-limit', { durableObjectNamespaces: 64 });
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 1]]));
  const [db] = databases.get(owner);
  const query = (body, status = 200) => cluster.api(`${db.path}/query`,
    { method: 'POST', token: tenant.token, body, status });
  const read = { sql: 'SELECT id, value FROM ledger ORDER BY id' };
  const tooLarge = 'SELECT length(hex(zeroblob(600000))) AS bytes';
  const fits = 'SELECT length(hex(zeroblob(250000))) AS bytes';
  const tooLargeWrite = 'UPDATE ledger SET value = hex(zeroblob(600000)) WHERE id = 1';

  await cluster.deploy(tenant, 'probe', `export default { async fetch(request, { DB }) {
    const mode = new URL(request.url).searchParams.get('mode');
    try {
      if (mode === 'batch') {
        return Response.json(await DB.batch([
          DB.prepare("INSERT INTO ledger VALUES (3, 'unconfirmed')"),
          DB.prepare(${JSON.stringify(tooLargeWrite)}),
        ]));
      }
      if (mode === 'exec') {
        return Response.json(await DB.exec(${JSON.stringify([
          "INSERT INTO ledger VALUES (4, 'confirmed')",
          tooLargeWrite,
          "INSERT INTO ledger VALUES (5, 'skipped')",
        ].join('\n'))}));
      }
      return Response.json(await DB.prepare(${JSON.stringify(read.sql)}).all());
    } catch (error) {
      return Response.json({ message: error.message, cause: error.cause?.message });
    }
  } };`, { wrangler: { d1_databases: [{ binding: 'DB', database_name: db.name }] } });
  const binding = async (mode = 'read') => json(await request(cluster.urls[ingress],
    `/${tenant.name}/probe?mode=${mode}`), 200, 'D1 memory limit');

  await eventually('the SQL memory owner sees all durable peers', async () => {
    const { membership } = await cluster.state(owner);
    for (const node of cluster.nodes.slice(1)) {
      assert.ok(membership.members.some(member => member.nodeId === node && member.durableProcesses > 0), node);
    }
  });

  await query([
    { sql: 'CREATE TABLE ledger (id INTEGER PRIMARY KEY, value TEXT)' },
    { sql: "INSERT INTO ledger VALUES (1, 'confirmed')" },
    { sql: 'CREATE TABLE checkpoint_probe (value BLOB)' },
    { sql: 'INSERT INTO checkpoint_probe VALUES (zeroblob(98304))' },
  ]);
  const log = async () => (await cluster.state(owner)).durableLog;
  const before = await eventually('the threaded SQL database checkpoints its confirmed WAL', async () => {
    const state = await log();
    assert.ok(state.threadedHomeIo.checkpointSamples > 0);
    assert.ok(state.threadedHomeIo.maxCheckpointWalBytes >= 65536);
    return state;
  });
  assert.equal(before.threadedHomeIo.openSamples, 1);
  assert.ok(before.threadedHomeIo.maxOpenNs > 0 && before.threadedHomeIo.maxCheckpointNs > 0);
  // The failed batches below must leave a real, nonempty owner journal unchanged.
  assert.ok(before.log.records > 0 && before.log.frames > 0 && BigInt(before.log.bytes) > 0n);
  assert.deepEqual((await query({ sql: 'SELECT length(value) AS bytes FROM checkpoint_probe' })).results,
    [{ bytes: 98304 }]);
  const committed = [{ id: 1, value: 'confirmed' }];
  const code = 'SQL_MEMORY_LIMIT_EXCEEDED';
  const reason = 'the statement exceeds the database SQLite memory limit';
  const failure = `${code}: ${reason}`;
  const expected = { success: false, error: failure, reason, code };

  for (let attempt = 0; attempt < 3; attempt++) {
    assert.deepEqual((await query({ sql: fits })).results, [{ bytes: 500000 }]);
    assert.deepEqual(await query({ sql: tooLarge }, 422), expected);
  }
  assert.deepEqual(await query([
    { sql: "INSERT INTO ledger VALUES (2, 'unconfirmed')" }, { sql: tooLargeWrite },
  ], 422), expected);
  assert.deepEqual(await binding('batch'), { message: `D1_ERROR: ${failure}`, cause: failure });
  const conflict = await query([
    { sql: "INSERT INTO ledger VALUES (6, 'unconfirmed')" },
    { sql: "INSERT OR ROLLBACK INTO ledger VALUES (1, 'duplicate')" },
  ]);
  assert.equal(conflict[0].success, false);
  assert.match(conflict[0].error, /UNIQUE constraint failed/);
  assert.deepEqual((await binding()).results, committed);
  assert.equal((await log()).log.records, before.log.records, 'failed batches wrote no log records');

  const rows = n => `WITH RECURSIVE r(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM r WHERE n < ${n})`;
  const sort = `${rows(1000)} SELECT n FROM r ORDER BY hex(zeroblob(16384)) || n`;
  assert.deepEqual(await query({ sql: sort }, 422), expected);
  assert.deepEqual(await query({ sql: 'SELECT zeroblob(1048576)' }, 422), expected);
  const value = await query({ sql: 'SELECT hex(zeroblob(100 * 1024 * 1024))' });
  assert.equal(value.success, false);
  assert.match(value.error, /string or blob too big/i);
  const reply = await query({ sql: `${rows(90)} SELECT hex(zeroblob(50000)) AS value FROM r` });
  assert.equal(reply.success, false);
  assert.match(reply.error, /^D1_RESULT_TOO_LARGE:/);
  assert.deepEqual((await query(read)).results, committed);

  const execFailure = `Error in line 2: ${tooLargeWrite}: ${failure}`;
  assert.deepEqual(await binding('exec'), { message: `D1_EXEC_ERROR: ${execFailure}`, cause: execFailure });
  assert.deepEqual((await query(read)).results, [...committed, { id: 4, value: 'confirmed' }]);
  const after = await log();
  assert.equal(after.threadedHomeIo.openSamples, before.threadedHomeIo.openSamples, 'the same database stayed open');
  assert.equal(after.objects.repairs, before.objects.repairs, 'the connection needed no repair');
  const childLogs = await cluster.compose(['logs', '--no-color', owner], { maxBuffer: 8 * 1024 * 1024 });
  assert.equal(Array.from(childLogs.matchAll(/sqliteMem\w+ did not find a valid scope/g)).length, 0,
    'SQLite allocations and frees during the checkpoint have a memory scope');
  assert.equal(Array.from(childLogs.matchAll(/sqliteMem\w+ would have triggered a memoryBytes underflow/g)).length, 0,
    'SQLite checkpoint allocations and frees balance');
  assert.equal(Array.from(childLogs.matchAll(/SQL transaction refusal cleanup did not finish/g)).length, 0,
    'the implicit rollback was settled before handling another request');
}

async function objectSqlHeapFixture(cluster) {
  const [owner] = cluster.nodes;
  const tenant = await cluster.tenant('object-sqlite-heap');
  await cluster.deploy(tenant, 'object', `
    import { DurableObject } from 'cloudflare:workers';
    export class Store extends DurableObject {
      instance = crypto.randomUUID();
      heldWork = new Map();
      holdWork(kind) {
        if (this.heldWork.has(kind)) throw new Error('work is already held: ' + kind);
        this.ctx.waitUntil(new Promise(resolve => this.heldWork.set(kind, resolve)));
      }
      releaseWork(kind) {
        const release = this.heldWork.get(kind);
        this.heldWork.delete(kind);
        release?.();
        return Boolean(release);
      }
      alarm() {}
      async fetch(request) {
        const { searchParams } = new URL(request.url);
        const storage = this.ctx.storage;
        const sql = storage.sql;
        const values = () => sql.exec('SELECT value FROM ledger ORDER BY value').toArray();
        const insert = n => sql.exec('INSERT INTO ledger VALUES (?)', n);
        const large = () => sql.exec('SELECT zeroblob(1310720) AS value').one();
        const mode = searchParams.get('mode');
        if (mode === 'socket-cache') {
          const [client, socket] = Object.values(new WebSocketPair());
          socket.accept();
          socket.addEventListener('message', event => {
            if (event.data === 'release-warm') {
              socket.send(this.releaseWork('warm') ? 'released' : 'not held');
              return;
            }
            this.holdWork('warm');
            sql.exec("SELECT instr(payload, x'01') FROM warm_pages").one();
            socket.send(this.instance);
          });
          socket.addEventListener('close', event => {
            this.releaseWork('warm');
            socket.close(event.code, event.reason);
          });
          return new Response(null, { status: 101, webSocket: client });
        }
        if (mode === 'release-warm' || mode === 'release-root') {
          return Response.json({ released: this.releaseWork(mode.slice('release-'.length)) });
        }
        if (mode === 'seed') {
          sql.exec('CREATE TABLE ledger (value INTEGER)');
          insert(1);
          return Response.json({ instance: this.instance, values: values() });
        }
        if (mode === 'probe') {
          if (searchParams.get('hold') === '1') this.holdWork('root');
          return Response.json({ instance: this.instance,
            values: sql.exec('SELECT 1 AS value').toArray() });
        }
        if (mode === 'warm-cache') {
          this.holdWork('warm');
          sql.exec('CREATE TABLE warm_pages AS SELECT zeroblob(196608) AS payload');
          sql.exec('SELECT length(payload) FROM warm_pages').one();
        }
        if (mode === 'hold-cursor') {
          this.holdWork('root');
          this.cursor = sql.exec('SELECT value FROM ledger UNION ALL SELECT 100');
        }
        let code, dispatched, retryable, blockedWrite, alarm;
        if (mode === 'alarm-seed') {
          await storage.setAlarm(Date.now() + 3600000);
        }
        if (mode === 'alarm-refusal') {
          const write = storage.deleteAlarm();
          try { large(); } catch (e) {
            if (e.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw e;
          }
          await write;
          return new Response('application reported success');
        }
        if (mode === 'alarm-sync') {
          try {
            storage.transactionSync(() => {
              void storage.deleteAlarm().catch(() => {});
              try { large(); } catch (e) {
                if (e.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw e;
              }
            });
          } catch (e) {
            if (e.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw e;
          }
          return new Response('application reported success');
        }
        if (mode === 'alarm-async') {
          try {
            await storage.transaction(async txn => {
              await txn.deleteAlarm();
              try { large(); } catch (e) {
                if (e.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw e;
              }
            });
          } catch (e) {
            if (e.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw e;
          }
          return new Response('application reported success');
        }
        if (mode.startsWith('alarm-')) alarm = await storage.getAlarm();
        if (mode === 'reserve') {
          this.buffer = new ArrayBuffer(Number(searchParams.get('bytes')));
        } else if (mode === 'process') {
          try {
            storage.transactionSync(() => {
              insert(2);
              sql.exec("SELECT printf('fits', randomblob(6291456), randomblob(6291456), "
                + "randomblob(6291456), randomblob(6291456)) AS value").one();
            });
          } catch (e) {
            ({ code, dispatched, retryable } = e);
          }
        } else if (mode === 'sync') {
          try {
            storage.transactionSync(() => {
              insert(2);
              try { large(); } catch (e) {
                if (e.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw e;
              }
              try {
                blockedWrite = storage.put('escaped', true).then(() => null, error => error.code);
              } catch (e) {
                blockedWrite = Promise.resolve(e.code);
              }
            });
          } catch (e) { code = e.code; }
        } else if (mode === 'async') {
          try {
            await storage.transaction(async () => {
              insert(2);
              try { large(); } catch (e) {
                if (e.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw e;
              }
            });
          } catch (e) { code = e.code; }
        } else if (mode === 'single-refusal') {
          try {
            sql.exec('INSERT INTO ledger SELECT length(randomblob(1310720))');
          } catch (e) { code = e.code; }
        } else if (mode === 'append') {
          insert(3);
        } else if (mode === 'implicit') {
          insert(2);
          try { sql.exec('SELECT randomblob(1310720)'); } catch (e) {
            if (e.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw e;
          }
          return new Response('application reported success');
        }
        const blockedCode = await blockedWrite;
        const escaped = mode === 'sync' ? (await storage.get('escaped')) ?? false : undefined;
        return Response.json({ instance: this.instance, values: values(), code, dispatched, retryable,
          blockedCode, escaped, alarm });
      }
    }
    export default { fetch(request, env) {
      const { searchParams } = new URL(request.url);
      return env.STORE.getByName(searchParams.get('name')).fetch(request);
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'STORE', class_name: 'Store' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Store'] }],
  } });
  const path = (name, mode, args = {}) => `object?${new URLSearchParams({ name, mode, ...args })}`;
  const call = (name, mode, args) => workerCall(cluster, owner, tenant, path(name, mode, args));
  const socketUrl = (name) => {
    const url = new URL(`/${tenant.name}/${path(name, 'socket-cache')}`, cluster.urls[owner]);
    url.protocol = 'ws:';
    return url;
  };
  const original = await durableGeneration(cluster, owner);
  const snapshot = async () => {
    const child = await durableGeneration(cluster, owner);
    assert.equal(child.pid, original.pid);
    assert.equal(child.generation, original.generation);
    return child.lifecycle.durableAdmission;
  };
  const logs = async () => (await cluster.state(owner)).durableLog;
  return { original, snapshot, call, logs, socketUrl };
}

async function threadedObjectSqlHeap(cluster) {
  const step = 64 * 1024;
  const { original, snapshot, call, logs, socketUrl } = await objectSqlHeapFixture(cluster);
  const observeHeap = async (description, round, baseline, check, options = {}) => {
    const started = performance.now();
    const samples = [];
    try {
      return await eventually(description, async () => {
        const state = await snapshot();
        samples.push({ elapsedMs: Math.round(performance.now() - started),
          residentRoots: state.residentRoots, connections: state.objectSqliteConnections,
          reservedBytes: state.sqliteHeapReservedBytes });
        check(state);
        return state;
      }, { timeout: 5000, interval: 20, ...options });
    } catch (error) {
      throw new Error(`${error.message}\nSQLite reservation observations ${JSON.stringify({ round, baseline, samples })}`,
        { cause: error });
    }
  };
  const baseline = await snapshot();
  assert.equal(baseline.residentRoots, 0);
  assert.equal(baseline.sqliteHeapReservedBytes, 0);
  assert.equal(baseline.objectSqliteConnections, 0);
  let first = json(await call(0, 'seed'), 200, 'open the first object');
  assert.deepEqual(first.values, [{ value: 1 }]);
  const opened = await eventually('the first connection is open', async () => {
    const state = await snapshot();
    assert.equal(state.residentRoots, 1, JSON.stringify(state));
    assert.equal(state.objectSqliteConnections, 1, JSON.stringify(state));
    assert.ok(state.sqliteHeapReservedBytes >= step, JSON.stringify(state));
    assert.ok(state.sqliteHeapReservedBytes < 1024 ** 2, JSON.stringify(state));
    return state;
  }, { timeout: 5000 });
  const firstOpenSample = (await logs()).threadedHomeIo.openSamples;
  assert.deepEqual(json(await call(0, 'sync'), 200, 'the refused sync scope still fails after a caught error'),
    { ...first, code: 'SQL_MEMORY_LIMIT_EXCEEDED', blockedCode: 'SQL_MEMORY_LIMIT_EXCEEDED', escaped: false });
  assert.deepEqual(json(await call(0, 'async'), 200, 'the refused async scope still fails after a caught error'),
    { ...first, code: 'SQL_MEMORY_LIMIT_EXCEEDED' });
  assert.deepEqual(json(await call(0, 'single-refusal'), 200, 'catch the only failed write in its event'),
    { ...first, code: 'SQL_MEMORY_LIMIT_EXCEEDED' });
  first.values.push({ value: 3 });
  assert.deepEqual(json(await call(0, 'append'), 200, 'write after the refusal on the same object'), first);
  assert.equal((await logs()).threadedHomeIo.openSamples, firstOpenSample);

  const failedAndReopened = async (mode, checkMode) => {
    const refused = await call(0, mode);
    assertStatus(refused, 503, mode + ' fails its output gate');
    assert.notEqual(refused.text, 'application reported success');
    return eventually('a replacement actor opens confirmed storage', async () => {
      const next = json(await call(0, checkMode), 200, 'reopen after rolling back implicit work');
      assert.notEqual(next.instance, first.instance);
      assert.deepEqual(next.values, first.values);
      return next;
    }, { timeout: 8000 });
  };
  first = await failedAndReopened('implicit', 'read');
  const confirmed = json(await call(0, 'alarm-seed'), 200, 'confirm an alarm before refusal');
  assert.ok(confirmed.alarm > Date.now());
  for (const mode of ['alarm-refusal', 'alarm-sync', 'alarm-async']) {
    const afterAlarm = await failedAndReopened(mode, 'alarm-read');
    assert.equal(afterAlarm.alarm, confirmed.alarm);
    first = { instance: afterAlarm.instance, values: afterAlarm.values };
  }

  assert.deepEqual(json(await call(0, 'warm-cache'), 200, 'warm the ordinary SQLite page cache'), first);
  // waitUntil keeps this event pending until the harness has observed its charge.
  // Reading the reply alone does not prevent the one-second idle trim.
  await delay(2000); // observation may arrive after an idle-trim interval
  const warmed = await observeHeap('the larger page cache is charged', 'http', opened.sqliteHeapReservedBytes, state => {
    assert.equal(state.objectSqliteConnections, 1);
    assert.ok(state.sqliteHeapReservedBytes > opened.sqliteHeapReservedBytes, JSON.stringify(state));
  });
  assert.deepEqual(json(await call(0, 'release-warm'), 200, 'release the warmed HTTP event'), { released: true });
  const trimmed = await eventually('idle SQLite gives back unpinned cache and unused credit', async () => {
    const state = await snapshot();
    assert.equal(state.objectSqliteConnections, 1);
    assert.ok(state.sqliteHeapReservedBytes < warmed.sqliteHeapReservedBytes, JSON.stringify(state));
    return state;
  }, { timeout: 5000 });

  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const socket = new WebSocket(socketUrl(0));
  try {
    const waitFor = event => once(socket, event, { signal: AbortSignal.timeout(5000) });
    await waitFor('open');
    let socketBaseline = trimmed;
    for (let i = 0; i < 2; ++i) {
      const message = waitFor('message');
      socket.send('warm');
      assert.equal((await message)[0].toString(), first.instance);
      await delay(2000); // keep the charge observable even when the reader is delayed
      const socketWarm = await observeHeap('the active WebSocket warmed its SQLite page cache', i + 1,
        socketBaseline.sqliteHeapReservedBytes, state => {
          assert.equal(state.objectSqliteConnections, 1);
          assert.ok(state.sqliteHeapReservedBytes > socketBaseline.sqliteHeapReservedBytes, JSON.stringify(state));
        });
      const released = waitFor('message');
      socket.send('release-warm');
      assert.equal((await released)[0].toString(), 'released');
      socketBaseline = await observeHeap('the idle WebSocket gives back excess SQLite credit', i + 1,
        socketWarm.sqliteHeapReservedBytes, state => {
          assert.equal(state.objectSqliteConnections, 1);
          assert.ok(state.sqliteHeapReservedBytes < socketWarm.sqliteHeapReservedBytes, JSON.stringify(state));
          assert.equal(socket.readyState, WebSocket.OPEN);
        });
    }
    const closed = waitFor('close');
    socket.close(1000);
    await closed;
  } finally {
    socket.terminate();
  }

  const opensStarted = performance.now();
  const holdLimitMs = 30000; // the kernel's WAIT_UNTIL_LIMIT after the response
  const checkHoldWindow = openedCount => {
    const elapsedMs = Math.round(performance.now() - opensStarted);
    assert.ok(elapsedMs < holdLimitMs, 'SQLite connection setup exceeded its waitUntil hold window: ' +
      JSON.stringify({ openedCount, elapsedMs, holdLimitMs }));
    return elapsedMs;
  };
  assert.deepEqual(json(await call(0, 'hold-cursor'), 200, 'keep a live cursor until retirement'), first);
  const count = 256;
  const openRoot = async index => {
    const response = await call(index, 'probe', { hold: '1' });
    if (response.status === 503) {
      console.error('Last storage rebuild error:', (await logs()).objects.lastError);
    }
    const reply = json(response, 200, `open ordinary object ${index}`);
    assert.deepEqual(reply.values, [{ value: 1 }]);
  };
  // Overlap first opens in small batches to limit concurrent bucket recovery.
  // Finish both observations within the first root's 30-second waitUntil hold,
  // before the additional ten seconds of idle time until retirement.
  const batchSize = 8;
  for (let start = 1; start < count; start += batchSize) {
    const length = Math.min(batchSize, count - start);
    await Promise.all(Array.from({ length }, (_, offset) => openRoot(start + offset)));
    checkHoldWindow(start + length);
  }
  const opensElapsedMs = checkHoldWindow(count);
  const allOpen = async () => {
    const state = await snapshot();
    checkHoldWindow(count);
    assert.equal(state.residentRoots, count);
    assert.equal(state.objectSqliteConnections, count);
    assert.ok(state.sqliteHeapReservedBytes >= count * step);
    assert.ok(state.sqliteHeapReservedBytes <= count * 4 * step);
    return state;
  };
  const full = await eventually('all 256 SQLite connections are open at the same time', allOpen,
    { timeout: 5000 });
  const heldOpen = await allOpen();
  const holdObservationElapsedMs = checkHoldWindow(count);
  // The single-connection rounds above check idle trimming. Here the held work
  // makes the simultaneous connection count stable; release it before closing.
  await Promise.all(Array.from({ length: count }, async (_, index) => {
    assert.deepEqual(json(await call(index, 'release-root'), 200, `release object ${index}`), { released: true });
  }));
  const advance = join(cluster.durableLifecycleGate, 'idle-offset-next');
  await writeFile(advance, '180000');
  await rename(advance, join(cluster.durableLifecycleGate, 'idle-offset-ms'));
  const idle = await eventually('confirmed close returns every SQLite reservation', async () => {
    const state = await snapshot();
    assert.equal(state.residentRoots, 0);
    assert.equal(state.sqliteHeapReservedBytes, 0);
    assert.equal(state.objectSqliteConnections, 0);
    return state;
  });
  assert.equal(idle.unconfirmedCloseIdentities, 0);
  // One request must reopen the confirmed storage without waiting for the
  // retained cursor from the old connection or starting repair.
  const reopened = json(await call(0, 'read'), 200, 'first request after confirmed SQLite close');
  assert.notEqual(reopened.instance, first.instance);
  assert.deepEqual(reopened.values, first.values);
  const afterReopen = await eventually('the reopened SQLite connection is charged', async () => {
    const after = await snapshot();
    assert.equal(after.objectSqliteConnections, 1);
    assert.ok(after.sqliteHeapReservedBytes > 0);
    return after;
  }, { timeout: 5000 });
  assert.equal(afterReopen.unconfirmedCloseIdentities, 0);
  assert.doesNotMatch(await cluster.compose(['logs', '--no-color', cluster.nodes[0]], {
    maxBuffer: 8 * 1024 ** 2,
  }), /did not find a valid scope|memoryBytes underflow|SQLite heap charge remained/);
  console.log(JSON.stringify({
    unconfirmedAfterRetirement: idle.unconfirmedCloseIdentities,
    unconfirmedAfterReopen: afterReopen.unconfirmedCloseIdentities,
    pid: original.pid, generation: original.generation, openConnections: count,
    opensElapsedMs, holdObservationElapsedMs, holdLimitMs, holdMarginMs: holdLimitMs - holdObservationElapsedMs,
    oneConnectionReservedBytes: opened.sqliteHeapReservedBytes,
    warmedConnectionReservedBytes: warmed.sqliteHeapReservedBytes,
    warmedConnectionIdleBytes: trimmed.sqliteHeapReservedBytes,
    fullSqliteReservedBytes: full.sqliteHeapReservedBytes,
    meanHeldConnectionReservedBytes: heldOpen.sqliteHeapReservedBytes / count,
    heldOpenSqliteReservedBytes: heldOpen.sqliteHeapReservedBytes,
    returnedSqliteBytes: heldOpen.sqliteHeapReservedBytes - idle.sqliteHeapReservedBytes,
    copyMemoryMaximum: full.copyMemoryMaximum, fullCopyMemoryReservedBytes: full.copyMemoryReservedBytes,
    idleCopyMemoryReservedBytes: idle.copyMemoryReservedBytes,
  }));
}

async function threadedObjectSqlProcessMemory(cluster) {
  const MiB = 1024 ** 2;
  const { original, snapshot, call, logs } = await objectSqlHeapFixture(cluster);
  const first = json(await call(0, 'seed'), 200, 'open an ordinary object');
  const started = await eventually('the open SQLite heap is charged', async () => {
    const state = await snapshot();
    assert.equal(state.objectSqliteConnections, 1);
    assert.ok(state.sqliteHeapReservedBytes > 0 && state.sqliteHeapReservedBytes < MiB);
    return state;
  }, { timeout: 5000 });
  const openSamples = (await logs()).threadedHomeIo.openSamples;
  const room = state => state.copyMemoryMaximum - state.copyMemoryReservedBytes;
  assert.ok(room(started) >= 2 * MiB, JSON.stringify(started));
  const bufferBytes = Math.max(0, room(started) - 12 * MiB);
  if (bufferBytes > 0) {
    assert.deepEqual(json(await call(0, 'reserve', { bytes: bufferBytes }), 200,
      'hold process memory in a live ArrayBuffer'), first);
  }
  const constrained = await eventually('the array buffer leaves room for the subsequent small read', async () => {
    const state = await snapshot();
    assert.ok(room(state) >= MiB && room(state) < 20 * MiB, `room: ${room(state)}`);
    return state;
  });
  assert.deepEqual(json(await call(0, 'process'), 200, 'roll back on shared SQLite heap refusal'),
    { ...first, code: 'OVERLOADED', dispatched: false, retryable: true });
  assert.deepEqual(json(await call(0, 'read'), 200, 'the same connection still reads'), first);
  await eventually('the same connection returns unused SQLite heap', async () => {
    const reused = await snapshot();
    assert.equal(reused.objectSqliteConnections, 1);
    assert.ok(reused.sqliteHeapReservedBytes > 0 && reused.sqliteHeapReservedBytes < MiB,
      JSON.stringify(reused));
    assert.equal(reused.actorResets, started.actorResets);
    assert.equal((await logs()).threadedHomeIo.openSamples, openSamples);
  }, { timeout: 5000 });
  console.log(JSON.stringify({ pid: original.pid, generation: original.generation,
    sqliteRequestedBytes: 24 * MiB, bufferBytes, processHeadroomBytes: room(constrained) }));
}

async function threadedSqlProcessMemory(cluster) {
  const MiB = 1024 ** 2;
  const [owner] = cluster.nodes;
  const tenant = await cluster.tenant('sql-process-memory', { durableObjectNamespaces: 8 });
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 3]]));
  const selected = databases.get(owner);
  const query = (db, body, status = 200) => cluster.api(`${db.path}/query`, {
    method: 'POST', token: tenant.token, body, status,
  });
  const read = { sql: 'SELECT value FROM ledger' };
  const original = await durableGeneration(cluster, owner);
  const snapshot = async () => {
    const child = await durableGeneration(cluster, owner);
    assert.equal(child.pid, original.pid);
    assert.equal(child.generation, original.generation);
    return child.lifecycle.durableAdmission;
  };

  const empty = await snapshot();
  let singleCopyCharge;
  for (const [index, db] of selected.entries()) {
    await query(db, [
      { sql: 'CREATE TABLE ledger (value INTEGER)' },
      { sql: 'INSERT INTO ledger VALUES (?)', params: [index] },
    ]);
    const opened = await eventually(`${index + 1} open databases have separate SQLite heap reservations`, async () => {
      const state = await snapshot();
      assert.equal(state.residentRoots, index + 1);
      assert.equal(state.sqliteHeapReservedBytes, (index + 1) * MiB);
      return state;
    });
    if (index === 0) singleCopyCharge = opened.copyMemoryReservedBytes - empty.copyMemoryReservedBytes;
  }

  const opens = async () => (await cluster.state(owner)).durableLog.threadedHomeIo.openSamples;
  const allOpen = await snapshot();
  const openSamples = await opens();
  const room = allOpen.copyMemoryMaximum - allOpen.copyMemoryReservedBytes;
  const step = allOpen.sqliteHeapReservedBytes / selected.length;
  assert.equal(step, MiB);
  const reopenedCharge = allOpen.copyMemoryReservedBytes - 2 * singleCopyCharge;
  // Leave one SQLite step for rounding and one free after reopening a single copy.
  const payloadBytes = Math.floor((allOpen.copyMemoryMaximum - reopenedCharge - 2 * step) / step) * step;
  const blobBytes = payloadBytes / 4;
  assert.ok(payloadBytes > room + step, `payload ${payloadBytes} must exceed three-copy room ${room}`);
  assert.ok(blobBytes >= MiB && blobBytes <= 7 * MiB,
    `expected room for a process-only refusal, got ${room} bytes`);
  const materialize = {
    sql: "SELECT printf('fits', randomblob(?), randomblob(?), randomblob(?), randomblob(?)) AS value",
    params: Array(4).fill(blobBytes),
  };
  const first = selected[0];
  const reason = 'the durable process SQLite memory budget is full';
  const batch = [{ sql: 'INSERT INTO ledger VALUES (9)' }, materialize];
  const refused = await query(first, batch, 503);
  assert.deepEqual(refused, {
    success: false, error: `OVERLOADED: ${reason}`, code: 'OVERLOADED', reason, retryable: true,
  });
  assert.deepEqual((await query(first, read)).results, [{ value: 0 }]);
  await eventually('the refused query returns temporary heap without closing its database', async () => {
    const afterRefusal = await snapshot();
    assert.equal(afterRefusal.residentRoots, 3);
    assert.equal(afterRefusal.sqliteHeapReservedBytes, 3 * MiB);
    assert.equal(afterRefusal.actorResets, allOpen.actorResets);
  }, { timeout: 3000 });
  assert.equal(await opens(), openSamples, 'the same database handled the next query');

  const advance = join(cluster.durableLifecycleGate, 'idle-offset-next');
  await writeFile(advance, '180000');
  await rename(advance, join(cluster.durableLifecycleGate, 'idle-offset-ms'));
  const idle = await eventually('closing the three databases returns their heap and copy reservations', async () => {
    const state = await snapshot();
    assert.equal(state.residentRoots, 0);
    assert.equal(state.homes, 0);
    assert.equal(state.sqliteHeapReservedBytes, 0);
    assert.ok(state.copyMemoryReservedBytes < allOpen.copyMemoryReservedBytes);
    return state;
  });

  assert.deepEqual((await query(first, read)).results, [{ value: 0 }]);
  const reopened = await eventually('the reopened copy has its own reservation', async () => {
    const state = await snapshot();
    assert.equal(state.residentRoots, 1);
    assert.equal(state.sqliteHeapReservedBytes, step);
    return state;
  });
  assert.ok(reopened.copyMemoryMaximum - reopened.copyMemoryReservedBytes >= payloadBytes + 2 * step,
    `reopened copy must leave rounding and free-step headroom for ${payloadBytes} bytes`);
  assert.deepEqual((await query(first, materialize)).results, [{ value: 'fits' }]);
  await eventually('the reopened database returns the temporary heap after executing the same query', async () => {
    const state = await snapshot();
    assert.equal(state.residentRoots, 1);
    assert.equal(state.sqliteHeapReservedBytes, MiB);
    assert.equal(await opens(), openSamples + 1);
  });
  const childLogs = await cluster.compose(['logs', '--no-color', owner], { maxBuffer: 8 * 1024 * 1024 });
  assert.doesNotMatch(childLogs, /did not find a valid scope|memoryBytes underflow|SQL transaction refusal cleanup did not finish/);
  assert.doesNotMatch(childLogs, /SQLite heap (charge remained|change exceeded|changed before)/);
  console.log(`SQLite heap steps with 3 databases: ${allOpen.sqliteHeapReservedBytes} bytes, `
    + `close returned ${allOpen.copyMemoryReservedBytes - idle.copyMemoryReservedBytes} copy bytes, `
    + `${4 * blobBytes} bytes of SQLite arguments refused with ${room} bytes of headroom `
    + 'and accepted after reopen');
}

async function threadedDatabaseAccounting(cluster) {
  const [threaded, secondOwner] = cluster.nodes;
  const tenant = await cluster.tenant('sql-accounting', { durableObjectNamespaces: 64 + 1 }); // Echo
  const databaseWorker = `${tenant.name}/__databases`;
  const platformWorker = `${tenant.name}/:platform`;
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[secondOwner, 1], [threaded, 1]]));
  await cluster.deploy(tenant, 'object', `
    import { DurableObject } from 'cloudflare:workers';
    export class Echo extends DurableObject {
      fetch() { return new Response('expected the platform class', { status: 500 }); }
    }
    export default { fetch(request, env) {
      return env.ECHO.getByName(new URL(request.url).searchParams.get('name')).fetch(request);
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'ECHO', class_name: 'Echo' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Echo'] }],
  } });
  const { namespaceId, shards } = await cluster.api(`${tenant.path}/workers/object/namespaces/Echo`, { token: tenant.token });
  const candidate = Array.from({ length: 64 }, (_, index) => `object-${index}`).find(name => {
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
    const shard = Number(id.readBigUInt64BE() % BigInt(shards));
    return shardOwnerOrder(cluster.nodes, namespaceId, shard)[0] === threaded;
  });
  assert.ok(candidate, 'the platform object is assigned to the threaded database owner');
  assert.equal((await durableGeneration(cluster, threaded)).lifecycle.durableServer, 'threaded');

  for (const [node, [db]] of databases) {
    await eventually(`public SQL serves the database on ${node}`, async () => {
      const reply = await cluster.api(`${db.path}/query`, {
        method: 'POST', token: tenant.token, body: { sql: 'SELECT 42 AS value' },
      });
      assert.deepEqual(reply.results, [{ value: 42 }]);
    });
  }
  await eventually('the same tenant loads the non-database platform class on the threaded owner', async () => {
    const response = await workerCall(cluster, threaded, tenant, `object?name=${candidate}`);
    assert.deepEqual(json(response, 200, 'platform control request'), { service: 'echo', build: threaded });
  });

  for (const [node, [db]] of databases) {
    const expected = new Map([[db.namespaceId.slice(0, 12), databaseWorker]]);
    if (node === threaded) expected.set(namespaceId.slice(0, 12), platformWorker);
    await eventually(`dispatch logs for the accounting requests on ${node}`, async () => {
      const logs = await cluster.compose(['logs', '--no-color', node]);
      const dispatches = logs.split('\n').filter(line => line.includes('[do] '))
        .map(line => JSON.parse(line.split('[do] ')[1]))
        .filter(row => row.status === 200 && expected.has(row.namespaceId));
      const { executions } = await cluster.state(node);
      for (const [namespace, worker] of expected) {
        const call = dispatches.find(row => row.namespaceId === namespace);
        assert.ok(call, `${node} served namespace ${namespace}`);
        assert.equal(call.workerId, worker, 'dispatch log Worker');
        const admitted = executions.find(row => row.invocationId === call.invocationId);
        assert.equal(admitted?.dispatched, true, 'the event was admitted for execution');
        assert.equal(admitted.target, `${worker}@${call.versionId}`, 'admitted Worker and version');
      }
    });

    await eventually(`native metering rows and tenant usage on ${node}`, async () => {
      const { processes, usage } = await cluster.state(node);
      for (const worker of expected.values()) {
        assert.ok(processes.workerMemoryStats.some(row => row.workerId === worker && row.peakUsedBytes > 0),
          `native usage row for ${worker}`);
      }
      const requestCount = Object.values(usage.hours).reduce((count, hour) => count + (hour[tenant.name]?.requests ?? 0), 0);
      assert.ok(requestCount >= expected.size, `durable requests are counted for ${tenant.name}`);
    });
  }
}

function sqlHttpWire(cluster, tenant, db, value) {
  const url = new URL(`${db.path}/query`, cluster.urls.apiserver);
  const body = JSON.stringify(value);
  return `POST ${url.pathname} HTTP/1.1\r\nHost: ${url.host}\r\nAuthorization: Bearer ${tenant.token}\r\n` +
    `Content-Type: application/json\r\nContent-Length: ${Buffer.byteLength(body)}\r\nConnection: close\r\n\r\n${body}`;
}

async function threadedSqlDeadline(cluster) {
  const [owner, ingress] = cluster.nodes;
  const tenant = await cluster.tenant('sql-deadline', { durableObjectNamespaces: 64 });
  const { databases: homes } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 4]]));
  const databases = homes.get(owner);
  const sql = (db, body, timeout = 40000) => request(cluster.urls.apiserver, `${db.path}/query`,
    { method: 'POST', token: tenant.token, body, timeout });
  const read = { sql: 'SELECT id FROM ledger ORDER BY id' };
  const put = id => ({ sql: 'INSERT INTO ledger VALUES (?)', params: [id] });
  const long = 'WITH RECURSIVE r(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM r WHERE n < 1000000000)';
  const select = `${long} SELECT sum(n) FROM r`;
  const insert = `${long} INSERT INTO ledger SELECT sum(n) FROM r`;
  const medium = select.replace('1000000000', '2000000');
  for (const db of databases) {
    await eventually(`${db.name} reaches its database home`, async () => {
      assert.equal(json(await sql(db, { sql: 'SELECT 1' }), 200, db.name).success, true);
    });
    assert.equal(json(await sql(db, { sql: 'CREATE TABLE ledger(id INTEGER PRIMARY KEY)' }), 200, db.name).success, true);
    assert.equal(json(await sql(db, put(1)), 200, db.name).success, true);
  }
  const original = await eventually('four database homes are resident on the threaded owner', async () => {
    const snapshot = await durableGeneration(cluster, owner);
    assert.equal(snapshot.lifecycle.durableServer, 'threaded');
    assert.equal(snapshot.lifecycle.durableAdmission.residentRoots, databases.length);
    return snapshot;
  });

  const measuredAt = performance.now();
  assert.equal(json(await sql(databases[0], { sql: medium }), 200, 'one short statement').success, true);
  const repeats = Math.max(180, Math.ceil(85000 / (performance.now() - measuredAt)));
  const batch = [put(2), ...Array(repeats).fill({ sql: medium })];
  await cluster.deploy(tenant, 'probe', `export default { async fetch(request, env) {
    const { searchParams } = new URL(request.url);
    const db = env['DB' + searchParams.get('db')];
    try {
      switch (searchParams.get('op')) {
        case 'single': return Response.json(await db.prepare(${JSON.stringify(select)}).all());
        case 'batch': return Response.json(await db.batch(${JSON.stringify(batch)}.map(q => db.prepare(q.sql).bind(...(q.params ?? [])))));
        case 'write': return Response.json(await db.batch([db.prepare('INSERT INTO ledger VALUES (2)'), db.prepare(${JSON.stringify(insert)})]));
        default: return Response.json((await db.prepare(${JSON.stringify(read.sql)}).all()).results);
      }
    } catch (e) {
      return Response.json({ message: e.message, cause: e.cause?.message }, { status: 503 });
    }
  } };`, { wrangler: { d1_databases: databases.map((db, index) => ({ binding: `DB${index}`, database_name: db.name })) } });
  const bindingPath = (i, op = 'read') => `/${tenant.name}/probe?db=${i}&op=${op}`;
  const binding = (i, op) => request(cluster.urls[ingress], bindingPath(i, op), { timeout: 40000 });
  for (const [i, db] of databases.entries()) {
    await eventually(`${db.name} is reachable by its D1 binding`, async () => {
      assert.deepEqual(json(await binding(i), 200, db.name), [{ id: 1 }]);
    });
  }

  const reason = 'SQL_LIMIT_EXCEEDED: wall limit 30000ms exceeded';
  const withTiming = async (label, run, check) => {
    const started = performance.now();
    const result = json(await run(), 503, label);
    const elapsed = performance.now() - started;
    check(result);
    assert.ok(elapsed >= 28500 && elapsed < 32000, `${label} took ${elapsed.toFixed(1)} ms`);
    console.log(`${label}: ${elapsed.toFixed(1)} ms`);
  };
  const checkHttp = result => {
    assert.equal(result.code, 'SQL_LIMIT_EXCEEDED', JSON.stringify(result));
    assert.equal(result.reason, reason);
  };
  const checkBinding = result => {
    assert.equal(result.message, `D1_ERROR: ${reason}`, JSON.stringify(result));
    assert.equal(result.cause, reason);
  };
  await Promise.all([
    withTiming('HTTP single deadline', () => sql(databases[0], { sql: select }), checkHttp),
    withTiming('HTTP batch deadline', () => sql(databases[1], batch), checkHttp),
    withTiming('D1 single deadline', () => binding(2, 'single'), checkBinding),
    withTiming('D1 batch deadline', () => binding(3, 'batch'), checkBinding),
    delay(2500).then(() => withTiming('HTTP deadline includes time queued behind another query',
      () => sql(databases[0], { sql: select }), checkHttp)),
  ]);
  for (const [i, db] of databases.entries()) {
    assert.deepEqual(json(await sql(db, read), 200, db.name).results, [{ id: 1 }]);
    assert.deepEqual(json(await binding(i), 200, db.name), [{ id: 1 }]);
  }

  const activity = async (running, waiting = 0) => {
    const snapshot = await durableGeneration(cluster, owner);
    assert.equal(snapshot.pid, original.pid);
    assert.equal(snapshot.generation, original.generation);
    assert.equal(snapshot.lifecycle.durableAdmission.running, running);
    if (waiting !== null) assert.equal(snapshot.lifecycle.durableAdmission.waiting, waiting);
  };
  const apiserverUrl = new URL(cluster.urls.apiserver);
  const halfClosed = createConnection({ host: apiserverUrl.hostname, port: Number(apiserverUrl.port) });
  const chunks = [];
  halfClosed.on('data', chunk => chunks.push(chunk));
  try {
    halfClosed.end(sqlHttpWire(cluster, tenant, databases[0], { sql: medium }));
    await once(halfClosed, 'end', { signal: AbortSignal.timeout(5000) });
    const reply = Buffer.concat(chunks).toString();
    assert.match(reply, /^HTTP\/1\.1 200 /, 'a SQL client can half-close its write side');
    const body = JSON.parse(reply.slice(reply.indexOf('\r\n\r\n') + 4));
    assert.deepEqual(body.results, [{ 'sum(n)': 2000001000000 }], 'a half-closed client receives the complete result');
  } finally {
    halfClosed.destroy();
  }

  const write = [put(2), { sql: insert }];
  const checkQueuedHttp = result => {
    const answer = json(result, 200, 'HTTP read queued behind an interrupted write');
    assert.deepEqual(answer.results, [{ id: 1 }]);
  };
  const checkQueuedBinding = result => {
    assert.deepEqual(json(result, 200, 'D1 read queued behind an interrupted write'), [{ id: 1 }]);
  };
  const openSamples = async () => (await cluster.state(owner)).durableLog.threadedHomeIo.openSamples;

  await eventually('SQL homes are idle before the live write deadlines', () => activity(0));
  const sqlExecutions = state => state.executions.filter(row =>
    row.processId === original.processId && row.processGeneration === original.generation &&
    row.target.startsWith(`${tenant.name}/__databases@`));
  const sessionKey = ({ nodeOwner, owner, ownerIncarnation, session }) =>
    `${nodeOwner}/${owner}/${ownerIncarnation}/${session}`;
  const callD1 = (client, op = 'read') => client.request(bindingPath(2, op), { signal: AbortSignal.timeout(40000) });
  const connections = [];
  try {
    // Warm two independent sockets on the same D1 home session so the read
    // can submit its Open while the write is still running.
    const bySession = new Map();
    const acceptingOwners = (await cluster.forwardingLoopCount(ingress)) || 1;
    let d1Writer, d1Reader, warmedSession;
    for (let index = 0; index <= acceptingOwners; ++index) {
      const client = pinnedIngress(cluster.urls[ingress]);
      connections.push(client);
      const before = new Set(sqlExecutions(await cluster.state(owner)).map(row => row.invocationId));
      assert.deepEqual(json(await callD1(client), 200, 'warm D1 connection'), [{ id: 1 }]);
      const open = await eventually('the home recorded the warm D1 call', async () => {
        const attempts = sqlExecutions(await cluster.state(owner)).filter(row => !before.has(row.invocationId))
          .flatMap(row => row.openAttempts ?? []);
        assert.equal(attempts.length, 1);
        assert.equal(attempts[0].outcome, 'prepared');
        return attempts[0];
      });
      const key = sessionKey(open);
      const previous = bySession.get(key);
      if (previous) {
        d1Writer = previous;
        d1Reader = client;
        warmedSession = key;
        break;
      }
      bySession.set(key, client);
    }
    assert.ok(d1Writer && d1Reader, 'two independent D1 sockets reached the same native session');

    const opensBeforeDeadline = await openSamples();
    const openBytes = state => state.processes.nativeExecutionMemory.openBytes;
    const idle = await eventually('the node has returned earlier SQL open credits', async () => {
      const state = await cluster.state(owner);
      assert.equal(openBytes(state), 0);
      return state;
    });
    const baseline = openBytes(idle);
    const earlier = new Set(sqlExecutions(idle).map(row => row.invocationId));
    const newAttempts = state => sqlExecutions(state).filter(row => !earlier.has(row.invocationId))
      .flatMap(row => row.openAttempts ?? []);
    const timedWrites = Promise.all([
      withTiming('HTTP write deadline', () => sql(databases[0], write), checkHttp),
      withTiming('D1 write deadline', () => callD1(d1Writer, 'write'), checkBinding),
    ]);
    void timedWrites.catch(() => {});
    await eventually('both writes are running before requests queue behind them', () => activity(2));
    const writers = await eventually('both writers were prepared on distinct sessions', async () => {
      const opens = newAttempts(await cluster.state(owner));
      assert.equal(opens.length, 2);
      assert.ok(opens.every(open => open.outcome === 'prepared'));
      assert.notEqual(opens[0].session, opens[1].session);
      assert.ok(opens.some(open => sessionKey(open) === warmedSession), 'the D1 writer uses the warmed session');
      return opens;
    });
    // Queue during both writes, with the same stagger as the earlier deadline
    // probe. The reads' own wall limits include their time in the queue.
    await delay(2500);
    const queued = Promise.all([sql(databases[0], read), callD1(d1Reader)]);
    void queued.catch(() => {});
    const pendingOpenBytes = await eventually('both writing sessions retain their next read Open', async () => {
      const state = await cluster.state(owner);
      const pending = newAttempts(state).filter(open => open.outcome === 'pendingReceipt');
      assert.equal(pending.length, 2);
      for (const writer of writers) {
        const reader = pending.find(open => open.session === writer.session);
        assert.ok(reader);
        assert.equal(reader.owner, writer.owner);
        assert.equal(reader.sequence, writer.sequence + 1);
        assert.ok(reader.reservedOpenBytes > 4096);
      }
      // The synchronous queries occupy both owner loops, ahead of the read RPCs.
      await activity(2, null);
      const retained = pending.reduce((bytes, open) => bytes + open.reservedOpenBytes, 0);
      assert.equal(openBytes(state), baseline + retained);
      return pending.map(open => open.reservedOpenBytes);
    });
    await timedWrites;
    const [queuedHttp, queuedBinding] = await queued;
    checkQueuedHttp(queuedHttp);
    checkQueuedBinding(queuedBinding);
    assert.equal(await openSamples(), opensBeforeDeadline, 'the HTTP and D1 queries reused their open databases');
    await eventually('the same process returns both retained SQL open credits', async () => {
      await activity(0);
      assert.equal(openBytes(await cluster.state(owner)), baseline);
    });
    console.log(JSON.stringify({event: 'sql-waiting-open-credit', pendingOpenBytes, baseline, returned: true}));
  } finally {
    connections.forEach(client => client.close());
  }

  await interruptSqlWriter(cluster, {
    owner, tenant, db: databases[0], write, read, sql, activity, shared: true,
  });
}

// A call from a loop without a session completes after a synchronous statement on the same home.
async function threadedSqlColdRegistration(cluster) {
  const [owner, peer] = cluster.nodes;
  await waitForDurableMembership(cluster, [owner]);
  const tenant = await cluster.tenant('sql-cold-registration');
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 1]]), { candidates: [owner] });
  const [db] = databases.get(owner);
  const peerAddress = await cluster.compose(['port', owner, '8934']);
  assert.match(peerAddress, /^127\.0\.0\.1:\d+$/);
  const ownerControl = `http://${peerAddress}`;
  const path = `/__coworkerd/databases/${tenant.name}/${db.name}/${db.namespaceId}/query`;
  const query = sql => request(ownerControl, path, {
    method: 'POST', token: cluster.management, body: { sql }, timeout: 35000,
  });
  const read = 'SELECT 17 AS value';
  await cluster.deploy(tenant, 'probe', `export default { async fetch(request, env) {
    if (new URL(request.url).searchParams.has('ready')) return new Response('ready');
    try {
      return Response.json((await env.DB.prepare(${JSON.stringify(read)}).all()).results);
    } catch (error) {
      return Response.json({ message: error.message, cause: error.cause?.message }, { status: 503 });
    }
  } };`, { wrangler: { d1_databases: [{ binding: 'DB', database_name: db.name }] } });
  const probe = (suffix = '') => request(cluster.urls[peer], `/${tenant.name}/probe${suffix}`, { timeout: 35000 });
  await eventually('the peer worker is ready without opening its D1 binding', async () => {
    assert.deepEqual(await probe('?ready'), { status: 200, text: 'ready' });
  });
  // All setup reaches the owning node via CONTROL. The peer call will need
  // a different native session on the owner's accepting loop.
  await eventually('the database has opened on CONTROL', async () => {
    assert.deepEqual(json(await query(read), 200).results, [{ value: 17 }]);
  });
  const sqlRows = state => state.executions.filter(row => row.target.startsWith(`${tenant.name}/__databases@`));
  const baseline = new Set(sqlRows(await cluster.state(owner)).map(row => row.invocationId));
  const currentRows = state => sqlRows(state).filter(row => !baseline.has(row.invocationId));
  const currentOpens = state => currentRows(state).flatMap(row =>
    (row.openAttempts ?? []).filter(open => open.outcome === 'prepared').map(open => ({
      ...open, invocationId: row.invocationId,
    })));
  const longQuery = 'WITH RECURSIVE r(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM r WHERE n < 1000000000)' +
    ' SELECT sum(n) FROM r';
  const blocker = fetch(ownerControl + path, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${cluster.management}`,
      'content-type': 'application/json',
      'x-coworkerd-sql-remaining-ms': '15000',
    },
    body: JSON.stringify({ sql: longQuery }),
    signal: AbortSignal.timeout(20000),
  }).then(async response => ({ status: response.status, text: await response.text() }));
  void blocker.catch(() => {});
  const blockingOpen = await eventually('the synchronous SQL statement is running on CONTROL', async () => {
    const state = await cluster.state(owner);
    const durable = state.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(durable.lifecycle.durableAdmission.running, 1);
    const [open] = currentOpens(state);
    assert.equal(open?.nodeOwner, 0);
    assert.equal(state.processes.nativeExecutionMemory.registrationBytes, 0);
    return open;
  });

  const started = performance.now();
  const cold = probe().then(response => ({ response, elapsed: performance.now() - started }));
  void cold.catch(() => {});
  await eventually('the accepting loop has a cold registration and has not submitted a read', async () => {
    const state = await cluster.state(owner);
    assert.ok(state.processes.nativeExecutionMemory.registrationBytes > 0);
    assert.deepEqual(currentOpens(state), [blockingOpen]);
  }, { timeout: 5000 });

  const [blocked, { response, elapsed }] = await Promise.all([blocker, cold]);
  const limit = json(blocked, 503, 'the synchronous statement reaches the SQL wall limit');
  assert.equal(limit.code, 'SQL_LIMIT_EXCEEDED');
  assert.deepEqual(json(response, 200, 'the read waits for its cold native session'), [{ value: 17 }]);
  assert.ok(elapsed >= 6000, `cold read only waited ${elapsed.toFixed(1)} ms`);
  await eventually('the two SQL statements used distinct sessions on the same home', async () => {
    const reads = currentRows(await cluster.state(owner))
      .filter(row => row.invocationId !== blockingOpen.invocationId);
    assert.equal(reads.length, 1, 'the cold call has no earlier refused attempt');
    assert.equal(reads[0].openAttempts?.length, 1);
    const [reader] = reads[0].openAttempts;
    assert.equal(reader.outcome, 'prepared');
    assert.equal(reader?.nodeOwner, 1);
    assert.equal(reader.owner, blockingOpen.owner);
    assert.equal(reader.ownerIncarnation, blockingOpen.ownerIncarnation);
    assert.notEqual(reader.session, blockingOpen.session);
  });
}

async function interruptSqlWriter(cluster, {owner, tenant, db, write, read, sql, activity, shared = false}) {
  const openSamples = async () => (await cluster.state(owner)).durableLog.threadedHomeIo.openSamples;
  const trace = () => cluster.compose(['logs', '--no-color', owner]);
  const sqlOpens = (value, phase) =>
    Array.from(value.matchAll(/\[native-shared-test\] (\{[^\n]*\})/g), match => JSON.parse(match[1]))
      .filter(record => record.kind === 'sql' && record.role === 'durable' && record.phase === phase);
  const previous = new Set(shared ? sqlOpens(await trace(), 'submitted').map(record => record.invocationId) : []);
  const newOpens = (logs, phase) => sqlOpens(logs, phase).filter(record => !previous.has(record.invocationId));
  // Send the reset directly to the listener. A Docker port proxy can turn it into a FIN.
  const apiserver = await cluster.compose(['ps', '-q', 'apiserver']);
  const writer = spawn('docker', ['run', '--rm', '-i', '--network', `container:${apiserver}`,
    'node:22-trixie', 'node', '-e', `
      const { createConnection } = require('node:net');
      const { createInterface } = require('node:readline');
      const socket = createConnection({ host: '127.0.0.1', port: 8940 });
      const input = createInterface({ input: process.stdin });
      input.once('line', line => socket.write(JSON.parse(line)));
      input.once('close', () => socket.resetAndDestroy());
    `], { cwd: cluster.directory, env: cluster.env, stdio: ['pipe', 'ignore', 'inherit'], signal: cluster.signal });
  const writerClosed = once(writer, 'close');
  void writerClosed.catch(() => {});
  writer.stdin.on('error', () => {});
  try {
    const opensBeforeDisconnect = await openSamples();
    writer.stdin.write(`${JSON.stringify(sqlHttpWire(cluster, tenant, db, write))}\n`);
    await eventually('the HTTP write is running before disconnect', () => activity(1));
    const behindDisconnect = sql(db, read, 5000);
    void behindDisconnect.catch(() => {});
    if (shared) {
      await eventually('the read was submitted while the shared owner is running the write', async () => {
        const logs = await trace();
        const submitted = newOpens(logs, 'submitted');
        assert.equal(submitted.length, 2);
        assert.equal(submitted[0].session, submitted[1].session);
        assert.deepEqual(newOpens(logs, 'prepared').map(record => record.invocationId), [submitted[0].invocationId]);
        // The synchronous query can keep the owner from reading the next
        // RPC message. Node submission precedes any home queue reservation.
        await activity(1, null);
      });
    } else {
      await eventually('the read is queued behind the HTTP write', () => activity(1, 1));
    }
    const disconnectedAt = performance.now();
    writer.stdin.end();
    assert.deepEqual(await writerClosed, [0, null], 'the TCP client sent its reset');
    assert.deepEqual(json(await behindDisconnect, 200, 'read behind the interrupted write').results, [{id: 1}]);
    assert.equal(await openSamples(), opensBeforeDisconnect, 'the read after TCP reset reused the open database');
    await eventually('the disconnect test leaves the same process idle', () => activity(0));
    if (shared) {
      const evidence = await eventually('the isolated cancellation and both SQL opens are recorded', async () => {
        const logs = await trace();
        const prepared = newOpens(logs, 'prepared');
        assert.equal(prepared.length, 2);
        const [interrupted, survived] = prepared;
        assert.equal(survived.session, interrupted.session);
        assert.equal(survived.owner, interrupted.owner);
        assert.equal(survived.generation, interrupted.generation);
        assert.equal(survived.sequence, interrupted.sequence + 1);
        const signals = Array.from(logs.matchAll(/\[native-shared-sql-test\] sent generation=(\d+) ticket=(\d+)$/gm),
          ([, generation, ticket]) => [Number(generation), Number(ticket)]);
        assert.deepEqual(signals, [[interrupted.generation, interrupted.budgetTicket]],
          'only the writer gets an independent cancellation');
        return {interrupted, survived};
      });
      console.log(JSON.stringify({scenario: 'threaded-shared-sql-cancel', ...evidence,
        rolledBack: true, transportRetained: true, elapsedMs: performance.now() - disconnectedAt}));
    } else {
      console.log(`HTTP disconnect and recovery: ${(performance.now() - disconnectedAt).toFixed(1)} ms`);
    }
  } finally {
    writer.stdin.end();
  }
}

async function threadedSharedSqlCancel(cluster) {
  // SELECT can succeed before the owner's partners see it. The first
  // write needs a confirmation from one of those partners.
  await waitForDurableMembership(cluster);
  const [owner] = cluster.nodes;
  const namespaceLimit = 36;
  const tenant = await cluster.tenant('shared-sql', { durableObjectNamespaces: namespaceLimit });
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 1]]), { limit: namespaceLimit });
  const [db] = databases.get(owner);
  const sql = (db, body, timeout = 5000) => request(cluster.urls.apiserver, `${db.path}/query`,
    {method: 'POST', token: tenant.token, body, timeout});
  await eventually('the database reaches its shared home', async () => {
    assert.equal(json(await sql(db, {sql: 'SELECT 1'}), 200, db.name).success, true);
  });
  assert.equal(json(await sql(db, {sql: 'CREATE TABLE ledger(id INTEGER PRIMARY KEY)'}), 200, db.name).success, true);
  assert.equal(json(await sql(db, {sql: 'INSERT INTO ledger VALUES (1)'}), 200, db.name).success, true);
  const original = await durableGeneration(cluster, owner);
  const activity = async (running, waiting = 0) => {
    const snapshot = await durableGeneration(cluster, owner);
    assert.equal(snapshot.pid, original.pid);
    assert.equal(snapshot.generation, original.generation);
    assert.equal(snapshot.lifecycle.durableAdmission.running, running);
    if (waiting !== null) assert.equal(snapshot.lifecycle.durableAdmission.waiting, waiting);
  };
  const write = [{sql: 'INSERT INTO ledger VALUES (2)'}, {
    sql: 'WITH RECURSIVE r(n) AS (VALUES(3) UNION ALL SELECT n+1 FROM r WHERE n < 1000000000) ' +
      'INSERT INTO ledger SELECT sum(n) FROM r',
  }];
  await interruptSqlWriter(cluster, {owner, tenant, db, write, read: {sql: 'SELECT id FROM ledger ORDER BY id'},
    sql, activity, shared: true});
}

async function invocationBudgets(cluster, { timeout } = {}) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('invocation-budget');
  const bindings = [{ binding: 'CHILD', service: 'budget-child' }];
  const runner = `export default { async fetch(request, env) {
    const params = new URL(request.url).searchParams;
    const count = Number(params.get('count') ?? '1');
    const binding = params.has('lowerChild') ? env.LOWER_CHILD : env.CHILD;
    const target = new URL('https://binding.test/');
    if (params.has('childCalls')) target.searchParams.set('count', params.get('childCalls'));
    const limit = request.cf.lease.subrequestLimit;
    let result;
    for (let completed = 0; completed < count; ++completed) {
      const reply = await binding.fetch(target);
      const value = await reply.json();
      if (!reply.ok) return Response.json({ limit, completed, refusal: { status: reply.status, code: value.code } });
      result = value;
    }
    return Response.json({ limit, completed: count, result });
  } };`;
  const leaf = [{ binding: 'CHILD', service: 'budget-leaf' }];
  await cluster.deploy(tenant, 'budget-leaf', 'export default { fetch() { return Response.json("ok"); } };');
  await cluster.deploy(tenant, 'budget-child', runner, { wrangler: { services: leaf } });
  await cluster.deploy(tenant, 'budget-small-child', runner,
    { wrangler: { services: leaf, limits: { subrequests: 2 } } });
  await cluster.deploy(tenant, 'budget-root', runner,
    { wrangler: { services: [...bindings, { binding: 'LOWER_CHILD', service: 'budget-small-child' }] } });
  await cluster.deploy(tenant, 'budget-one', runner,
    { wrangler: { services: bindings, limits: { subrequests: 1 } } });
  const call = async (worker, query) => json(
    await workerCall(cluster, node, tenant, `${worker}?${query}`, { timeout }),
    200, 'the budget test Worker handled its request');
  const normal = await call('budget-root', 'count=100');
  assert.deepEqual(normal, { limit: 10_000, completed: 100, result: { limit: 10_000, completed: 1, result: 'ok' } });
  const nested = await call('budget-one', 'childCalls=200');
  assert.deepEqual(nested, { limit: 1, completed: 1, result: { limit: 10_000, completed: 200, result: 'ok' } });
  const exhausted = { status: 429, code: 'SUBREQUEST_BUDGET_EXHAUSTED' };
  const lowerChild = await call('budget-root', 'childCalls=3&lowerChild');
  assert.deepEqual(lowerChild, { limit: 10_000, completed: 1, result: { limit: 2, completed: 2, refusal: exhausted } });

  await cluster.deploy(tenant, 'budget-object', `
    import { DurableObject } from 'cloudflare:workers';
    export class BudgetActor extends DurableObject {
      async fetch(request) {
        if (new URL(request.url).pathname === '/leaf') return new Response('ok');
        const leaf = this.env.OBJECT.getByName('leaf');
        for (let completed = 0; completed < 200; ++completed) {
          const reply = await leaf.fetch('https://object.test/leaf');
          if (!reply.ok) return reply;
          await reply.text();
        }
        return Response.json({ completed: 200 });
      }
    }
    export default {
      fetch(_request, env) { return env.OBJECT.getByName('parent').fetch('https://object.test/parent'); }
    };
  `, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['BudgetActor'] }],
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'BudgetActor' }] } } });
  // Tracing 200 serial calls across shard owners can exceed the ordinary harness timeout.
  const objectBudget = await workerCall(cluster, node, tenant, 'budget-object', { timeout: 20000 });
  assert.deepEqual(json(objectBudget, 200, 'Durable Object subrequest budget'), { completed: 200 });

  await cluster.api(tenant.path, { method: 'PATCH', body: { defaultLimits: { subrequests: 5, d1Queries: 2 } } });
  const lower = await eventually('tenant budget is visible', async () => {
    const value = await call('budget-root', 'count=6');
    assert.equal(value.limit, 5);
    return value;
  });
  assert.deepEqual(lower, { limit: 5, completed: 5, refusal: exhausted });

  const wrangler = { services: bindings, limits: { subrequests: 10_000_000 } };
  await cluster.deploy(tenant, 'budget-wide', runner, { wrangler });
  const wide = await call('budget-wide', 'count=10');
  assert.equal(wide.limit, 10_000_000);
  assert.equal(wide.completed, 10);
  assert.equal(wide.refusal, undefined);

  const loop = 'budget-loop';
  await cluster.deploy(tenant, loop, 'export default { fetch(request, env) { return env.SELF.fetch(request); } };', {
    wrangler: { services: [{ binding: 'SELF', service: loop }], limits: { subrequests: 10_000 } },
  });
  const loopReply = await workerCall(cluster, node, tenant, loop);
  assert.equal(json(loopReply, 508, 'recursive binding hop limit').code, 'BINDING_HOP_LIMIT');

  await cluster.deploy(tenant, 'budget-egress', `export default { async fetch(request, env) {
    const reply = await env.CHILD.fetch('https://binding.test/');
    if (!reply.ok) return reply;
    await reply.text();
    try {
      await fetch('http://127.0.0.1/');
      return new Response('egress unexpectedly ran');
    } catch (error) {
      return new Response(error.message);
    }
  } };`, { wrangler: { services: bindings, limits: { subrequests: 1 } } });
  const egress = await workerCall(cluster, node, tenant, 'budget-egress');
  assert.equal(egress.status, 200);
  assert.match(egress.text, /SUBREQUEST_BUDGET_EXHAUSTED/);
}

async function d1InvocationBudgets(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('d1-budget');
  const { change } = await cluster.api(tenant.path, {
    method: 'PATCH', body: { defaultLimits: { subrequests: 5, d1Queries: 2 } },
  });
  await cluster.waitForChange(tenant.path, change);
  await cluster.api(`${tenant.path}/databases/budget-db`, { method: 'POST', token: tenant.token });
  await cluster.deploy(tenant, 'budget-child', respondWith('ok'));
  await cluster.deploy(tenant, 'd1-edge', `
    async function exercise(env) {
      const statement = n => env.DB.prepare('SELECT ? AS value').bind(n);
      const batch = await env.DB.batch([statement(1), statement(2)]);
      const query = await statement(3).first('value');
      let refusal;
      try { await statement(4).run(); } catch (error) { refusal = error.message; }
      const bindings = [];
      for (let i = 0; i < 4; i++) {
        const reply = await env.CHILD.fetch('https://binding.test/');
        bindings.push(reply.ok ? await reply.text() : (await reply.json()).code);
      }
      return { batch: batch.map(result => result.results[0].value), query, refusal, bindings };
    }
    export default { async fetch(request, env) {
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return Response.json(await exercise(env));
      const [client, socket] = Object.values(new WebSocketPair());
      socket.accept();
      socket.addEventListener('message', async () => {
        try { socket.send(JSON.stringify(await exercise(env))); }
        catch (error) { socket.send(JSON.stringify({ unexpected: error.message })); }
      });
      return new Response(null, { status: 101, webSocket: client });
    } };
  `, { wrangler: { services: [{ binding: 'CHILD', service: 'budget-child' }],
    d1_databases: [{ binding: 'DB', database_name: 'budget-db' }] } });
  const verify = ({ batch, query, refusal, bindings, unexpected }) => {
    assert.equal(unexpected, undefined);
    assert.deepEqual(batch, [1, 2]);
    assert.equal(query, 3);
    assert.match(refusal, /^D1_ERROR: D1_QUERY_BUDGET_EXHAUSTED:/);
    assert.deepEqual(bindings, ['ok', 'ok', 'ok', 'SUBREQUEST_BUDGET_EXHAUSTED']);
  };
  verify(json(await workerCall(cluster, node, tenant, 'd1-edge'), 200, 'D1 budget over HTTP'));
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const url = new URL(`/${tenant.name}/d1-edge`, cluster.urls[node]);
  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  try {
    const waitFor = event => once(socket, event, { signal: AbortSignal.timeout(10000) });
    await waitFor('open');
    for (const message of ['first', 'second']) {
      const reply = waitFor('message');
      socket.send(message);
      verify(JSON.parse((await reply)[0]));
    }
  } finally {
    socket.terminate();
  }

  await cluster.deploy(tenant, 'd1-actor', `
    import { DurableObject } from 'cloudflare:workers';
    export class BudgetActor extends DurableObject {
      async fetch(request) {
        if (new URL(request.url).pathname === '/child') return new Response('child');
        const statement = n => this.env.DB.prepare('SELECT ? AS value').bind(n);
        const batch = await this.env.DB.batch([statement(1), statement(2)]);
        const query = await statement(3).first('value');
        let refusal;
        try { await statement(4).run(); } catch (error) { refusal = error.message; }
        const child = this.env.OBJECT.getByName('child');
        const ran = await child.fetch('https://object.test/child');
        const denied = await child.fetch('https://object.test/child');
        return Response.json({ batch: batch.map(result => result.results[0].value), query, refusal,
          child: await ran.text(), status: denied.status, code: (await denied.json()).code });
      }
    }
    export default {
      fetch(_request, env) {
        return env.OBJECT.getByName('parent').fetch('https://object.test/parent');
      }
    };
  `, { wrangler: { limits: { subrequests: 3 },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['BudgetActor'] }],
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'BudgetActor' }] },
    d1_databases: [{ binding: 'DB', database_name: 'budget-db' }] } });
  const object = json(await workerCall(cluster, node, tenant, 'd1-actor'), 200, 'D1 budget from a Durable Object');
  assert.deepEqual(object.batch, [1, 2]);
  assert.equal(object.query, 3);
  assert.match(object.refusal, /^D1_ERROR: D1_QUERY_BUDGET_EXHAUSTED:/);
  assert.deepEqual([object.child, object.status, object.code], ['child', 429, 'SUBREQUEST_BUDGET_EXHAUSTED']);
}

const budgetLifetime = { tenant: 'budget-lifetime', leaseMs: 5_000 };

async function invocationBudgetLifetime(cluster, withD1) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant(budgetLifetime.tenant);
  if (withD1) {
    const { change } = await cluster.api(tenant.path, { method: 'PATCH', body: { defaultLimits: { d1Queries: 1 } } });
    await cluster.waitForChange(tenant.path, change);
    await cluster.api(`${tenant.path}/databases/lifetime-db`, { method: 'POST', token: tenant.token });
  }
  await cluster.deploy(tenant, 'budget-lifetime', `
    import { DurableObject } from 'cloudflare:workers';
    const waitMs = ${budgetLifetime.leaseMs + 500};
    const origin = 'http://budget-origin:8080/';
    async function spend(env) {
      const first = await (await fetch(origin)).text();
      const second = env.DB ? await env.DB.prepare('SELECT 41 AS value').first('value') : await (await fetch(origin)).text();
      let extraFetch, extraFetchResult, extraQuery;
      try { extraFetchResult = await (await fetch(origin)).text(); } catch (error) { extraFetch = error.message; }
      if (env.DB) {
        try { await env.DB.prepare('SELECT 42').run(); } catch (error) { extraQuery = error.message; }
      }
      return { first, second, extraFetch, extraFetchResult, extraQuery };
    }
    export class BudgetLifetime extends DurableObject {
      async fetch(request) {
        const action = new URL(request.url).searchParams.get('action');
        if (action === 'schedule') {
          await this.ctx.storage.setAlarm(Date.now() + 50);
          return Response.json('scheduled');
        }
        if (action === 'result') return Response.json((await this.ctx.storage.get('result')) ?? null);
        if (action === 'alarm-started') return Response.json(this.alarmDone !== undefined);
        if (action === 'interleave') {
          const result = await spend(this.env).finally(() => this.interleavedSpend());
          await this.alarmDone;
          return Response.json(result);
        }
        if (action === 'timer') {
          const { invocationId, nodeId } = request.cf;
          setTimeout(() => {
            this.ctx.waitUntil(spend(this.env).then(
              result => console.log('budget-timer:' + JSON.stringify({ ...result, invocationId })),
              error => console.log('budget-timer:' + JSON.stringify({ unexpected: error.message, invocationId })),
            ));
          }, waitMs);
          return Response.json({ invocationId, nodeId });
        }
        if (action === 'start') {
          const first = await spend(this.env);
          const resumed = new Promise(resolve => { this.resumeBackground = resolve; });
          this.background = resumed.then(() => spend(this.env)).catch(error => ({ unexpected: error.message }));
          this.ctx.waitUntil(this.background);
          return Response.json(first);
        }
        await scheduler.wait(50);
        this.resumeBackground();
        const background = await this.background;
        const current = [];
        for (let i = 0; i < 3; i++) {
          try { current.push(await (await fetch(origin)).text()); }
          catch (error) { current.push(error.message); }
        }
        return Response.json({background, current});
      }
      async alarm() {
        const done = Promise.withResolvers();
        const interleaved = Promise.withResolvers();
        this.alarmDone = done.promise;
        this.interleavedSpend = interleaved.resolve;
        try {
          await Promise.all([scheduler.wait(waitMs), interleaved.promise]);
          const result = await spend(this.env).catch(error => ({ unexpected: error.message }));
          await this.ctx.storage.put('result', result);
        } finally {
          done.resolve();
        }
      }
    }
    export default { async fetch(request, env) {
      const action = new URL(request.url).searchParams.get('action');
      if (action === 'late-fetch') {
        await scheduler.wait(waitMs);
        const reply = await env.OBJECT.getByName('past-deadline').fetch('https://object.test/?action=result');
        const lateObject = { status: reply.status, value: await reply.json() };
        const first = await (await fetch(origin)).text();
        let extraFetch;
        try { await fetch(origin); } catch (error) { extraFetch = error.message; }
        return Response.json({ first, extraFetch, invocationId: request.cf.invocationId, lateObject });
      }
      const actor = action === 'timer' ? 'timer' :
        action === 'start' || action === 'resume' ? 'background' : 'alarm';
      return env.OBJECT.getByName(actor).fetch(request);
    } };
  `, { wrangler: { limits: { subrequests: 2 }, migrations: [{ tag: 'v1', new_sqlite_classes: ['BudgetLifetime'] }],
    durable_objects: { bindings: [{ name: 'OBJECT', class_name: 'BudgetLifetime' }] },
    ...(withD1 ? { d1_databases: [{ binding: 'DB', database_name: 'lifetime-db' }] } : {}) } });

  const call = async action => json(await workerCall(cluster, node, tenant, `budget-lifetime?action=${action}`, { timeout: 20_000 }),
    200, `invocation budget lifetime ${action}`);
  const verify = (value, checksD1 = withD1, detached = false) => {
    assert.equal(value.unexpected, undefined);
    assert.equal(value.first, 'origin');
    assert.equal(value.second, checksD1 ? 41 : 'origin');
    if (detached) {
      assert.equal(value.extraFetch, undefined, JSON.stringify(value));
      assert.equal(value.extraFetchResult, 'origin', 'the detached callback does not debit an unrelated event');
    } else {
      assert.match(value.extraFetch, /^SUBREQUEST_BUDGET_EXHAUSTED:/);
      assert.equal(value.extraFetchResult, undefined);
    }
    if (checksD1) assert.match(value.extraQuery, /^D1_ERROR: D1_QUERY_BUDGET_EXHAUSTED:/);
  };
  assert.equal(await call('schedule'), 'scheduled');
  const timer = await call('timer');
  assert.ok(timer.invocationId && cluster.nodes.includes(timer.nodeId));
  await eventually('the alarm is waiting before the interleaved request', async () => {
    assert.equal(await call('alarm-started'), true);
  });
  // Exhaust a newer request's allowance while the alarm is waiting, and keep it live until the alarm calls out.
  const [late, interleaved] = await Promise.all([call('late-fetch'), call('interleave')]);
  verify(interleaved);
  assert.deepEqual(late.lateObject, { status: 200, value: null });
  assert.equal(late.first, 'origin');
  assert.match(late.extraFetch, /^SUBREQUEST_BUDGET_EXHAUSTED:/);
  assert.ok(late.invocationId);
  await eventually('the completed invocation releases its lease record after the drain', async () => {
    assert.ok((await cluster.state(node)).leases.every(lease => lease.invocationId !== late.invocationId));
  }, { timeout: 35_000 });
  await eventually('the alarm uses its budget after the HTTP preparation interval', async () => {
    const result = await call('result');
    assert.ok(result);
    verify(result);
  });
  // Read the result out of band so the timer object receives no newer request.
  const timerResult = await eventually('the timer logs its result after the HTTP preparation interval', async () => {
    const { lines } = await cluster.api(`${tenant.path}/workers/budget-lifetime/logs`, { token: tenant.token });
    const marker = lines.find(line => line.message?.startsWith('budget-timer:'));
    assert.ok(marker);
    return JSON.parse(marker.message.slice('budget-timer:'.length));
  });
  assert.equal(timerResult.invocationId, timer.invocationId);
  verify(timerResult);
  await eventually('the drained timer releases its budget on the owning node', async () => {
    assert.ok((await cluster.state(timer.nodeId)).leases.every(lease => lease.invocationId !== timer.invocationId));
  });
  // The old event has spent both subrequests. Arrival of resume finishes its
  // drain; its detached global fetches must not borrow the new event's budget.
  verify(await call('start'));
  const resumed = await call('resume');
  console.log(`Resumed budget callback ${JSON.stringify(resumed)}`);
  verify(resumed.background, withD1, true);
  // D1 keeps its existing binding accounting: its successful query consumes
  // one of the new handler's subrequests. Detached global fetches consume none.
  const remaining = withD1 ? 1 : 2;
  assert.deepEqual(resumed.current.slice(0, remaining), Array(remaining).fill('origin'));
  assert.equal(resumed.current.length, 3);
  for (const refused of resumed.current.slice(remaining)) {
    assert.match(refused, /^SUBREQUEST_BUDGET_EXHAUSTED:/);
  }
}

async function ordinaryProcess(cluster, node) {
  const { processes } = await cluster.state(node);
  const ordinary = processes.entries.filter(entry => entry.processClass === 'ordinary');
  assert.equal(ordinary.length, 1, `${node} must have exactly one ordinary slot`);
  return ordinary[0];
}

function workerCall(cluster, node, tenant, worker, options) {
  return request(cluster.urls[node], `/${tenant.name}/${worker}`, options);
}

async function cpuIsolation(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('cpu-test');
  const burner = `export default { fetch(request) {
    if (new URL(request.url).pathname.endsWith('/burn')) {
      for (;;) { /* let the per-request CPU watchdog terminate this invocation */ }
    }
    return new Response('warm');
  } };`;
  await cluster.deploy(tenant, 'burner', burner);
  await cluster.deploy(tenant, 'neighbor', respondWith('neighbor'));
  const { change } = await cluster.api(`${tenant.path}/workers/burner`, {
    token: tenant.token, method: 'PATCH', body: { limits: { cpuMs: 1500 } },
  });
  await cluster.waitForChange(tenant.path, change);
  await eventually('both Workers warm in the target node', async () => {
    assert.deepEqual(await workerCall(cluster, node, tenant, 'burner'), { status: 200, text: 'warm' });
    assert.deepEqual(await workerCall(cluster, node, tenant, 'neighbor'), { status: 200, text: 'neighbor' });
  });

  const before = await eventually('the warmed slot is idle', async () => {
    const slot = await ordinaryProcess(cluster, node);
    assert.equal(slot.inFlight, 0);
    return slot;
  });
  let burnFinished = false;
  const burn = workerCall(cluster, node, tenant, 'burner/burn', { timeout: 12000 })
    .then(response => ({ response }), error => ({ error }))
    .finally(() => { burnFinished = true; });
  try {
    await eventually('CPU-bound invocation is in the ordinary process', async () => {
      const current = await ordinaryProcess(cluster, node);
      assert.equal(current.pid, before.pid);
      assert.equal(current.inFlight, 1);
    }, { timeout: 1100, interval: 20 });
    assert.equal(burnFinished, false, 'the burner is still running when the neighbor starts');
    assert.deepEqual(await workerCall(cluster, node, tenant, 'neighbor', { timeout: 1000 }),
      { status: 200, text: 'neighbor' }, 'the neighbor answers within one second');
    assert.equal(burnFinished, false, 'the neighbor answers before the burner gets its limit response');
  } finally {
    await burn;
  }
  const { response, error } = await burn;
  if (error) throw error;
  assert.equal(json(response, 503, 'CPU-bound Worker').code, 'CPU_LIMIT_EXCEEDED');
  const after = await ordinaryProcess(cluster, node);
  assert.equal(after.pid, before.pid, 'both invocations used the same live process generation');
  assert.equal(after.generation, before.generation);
  assert.equal(after.dispatchedCount, before.dispatchedCount + 2, 'both invocations were dispatched to that process');
}

async function processReplacement(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('restart-test');
  await cluster.deploy(tenant, 'hello', respondWith('alive'));
  await eventually('worker runs before the fault', async () => {
    assert.deepEqual(await workerCall(cluster, node, tenant, 'hello'), { status: 200, text: 'alive' });
  });

  const before = await ordinaryProcess(cluster, node);
  assert.ok(Number.isInteger(before.pid) && before.pid > 1);
  await cluster.compose(['exec', '-T', node, '/bin/sh', '-c', 'kill -KILL "$1"', 'sh', String(before.pid)]);
  await eventually(`${node} replaces ${before.processId} generation ${before.generation}`, async () => {
    const after = await ordinaryProcess(cluster, node);
    assert.equal(after.processId, before.processId);
    assert.notEqual(after.pid, before.pid);
    assert.ok(after.generation > before.generation, `generation is still ${after.generation}`);
    assert.equal(after.state, 'ready');
    assertStatus(await request(cluster.urls[node], '/__coworkerd/ready'), 200, `${node} readiness`);
  });
  const { processes } = await cluster.state(node);
  const exit = processes.recentFatalExits.find(entry => entry.pid === before.pid && entry.generation === before.generation);
  assert.equal(exit?.culpritStatus, 'undetermined', 'a process exit without evidence leaves the tenant unmarked');
  assert.equal(exit.culprit, null);
  assert.ok(!processes.suspects.entries.some(entry => entry.tenant === tenant.name));
  assert.deepEqual(await workerCall(cluster, node, tenant, 'hello'), { status: 200, text: 'alive' },
    'the first Worker call after the replacement is ready succeeds');
}

export async function fatalAttribution(cluster) {
  const [node, peer] = cluster.nodes;
  const tenant = await cluster.tenant('fatal-test');
  const neighbor = await cluster.tenant('fatal-neighbor');
  const target = `${tenant.name}/hello`;
  await cluster.deploy(tenant, 'hello', respondWith('hello'));
  await cluster.deploy(neighbor, 'hello', `export default { async fetch(request) {
    if (new URL(request.url).pathname.endsWith('/held')) {
      await new Promise(resolve => setTimeout(resolve, 15000));
    }
    return new Response('neighbor');
  } };`);
  const hello = (at = node) => workerCall(cluster, at, tenant, 'hello');
  const near = (worker = 'hello') => workerCall(cluster, node, neighbor, worker, { timeout: 18000 });
  const pool = async (at = node) => (await cluster.state(at)).processes;
  const sameGeneration = (entry, process) => entry.processId === process.processId && entry.generation === process.generation;
  const assertUncertain = (result, description) => assert.equal(json(result, 503, description).code, 'RESULT_UNCERTAIN');
  const assertQuarantineRoute = async (at, process) => {
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', at]);
    const prefix = '[execution] ';
    const call = logs.split('\n').filter(line => line.startsWith(prefix))
      .map(line => JSON.parse(line.slice(prefix.length)))
      .findLast(entry => entry.kind === 'ingress' && entry.target === `${target}@v1`);
    assert.equal(call?.processId, process.processId);
    assert.equal(call.processGeneration, process.generation);
  };
  const recovered = (process) => eventually('a new ordinary process is ready', async () => {
    const current = await ordinaryProcess(cluster, node);
    assert.equal(current.processId, process.processId);
    assert.ok(current.generation > process.generation);
    assert.equal(current.state, 'ready');
    return current;
  });
  const replacedQuarantine = (process) => eventually('a new quarantine process is ready', async () => {
    const current = (await pool()).entries.find(entry => entry.processId === process.processId);
    assert.ok(current?.generation > process.generation);
    assert.equal(current.state, 'ready');
    assert.ok(current.pid > 1);
    return current;
  });
  // What V8 itself said before the process with `pid` exited, from the node's log.
  const diagnosticOf = async (pid) => {
    const prefix = '[v8-fatal-diagnostic] ';
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
    return logs.split('\n').filter(line => line.startsWith(prefix))
      .map(line => JSON.parse(line.slice(prefix.length))).find(entry => entry.pid === pid);
  };
  const syntheticExit = async (process, event, check = result => assertUncertain(result, `synthetic ${event} from ${process.processClass}`)) => {
    const command = join(cluster.fatalControl, `command.${process.pid}`);
    const pending = `${command}.pending`;
    await writeFile(pending, `${event}\n${target}`, { flag: 'wx', mode: 0o644 });
    await rename(pending, command);
    try {
      check(await hello());
    } finally {
      await unlink(command);
    }
  };
  await eventually('both tenants run before the fault', async () => {
    assert.deepEqual(await hello(), { status: 200, text: 'hello' });
    assert.deepEqual(await near(), { status: 200, text: 'neighbor' });
    assert.deepEqual(await hello(peer), { status: 200, text: 'hello' });
  });

  const initial = await ordinaryProcess(cluster, node);
  await syntheticExit(initial, 'shared-oom');
  const before = await recovered(initial);
  const oom = (await pool()).recentMemoryCrashes.find(entry => sameGeneration(entry, initial));
  assert.equal(oom?.culpritStatus, 'undetermined');
  assert.equal(oom.culprit, null);
  assert.ok(!(await pool()).suspects.entries.some(entry => entry.tenant === tenant.name));
  assert.deepEqual(await hello(), { status: 200, text: 'hello' });

  const held = near('hello/held').then(response => ({ response }), error => ({ error }));
  let firstRoute;
  try {
    await eventually('the other tenant is in flight in the ordinary process', async () => {
      const current = await ordinaryProcess(cluster, node);
      assert.equal(current.pid, before.pid);
      assert.equal(current.inFlight, 1);
    }, { timeout: 5000, interval: 30 });
    // V8 reports this one itself, through the fatal handler the isolate ended up with.
    await syntheticExit(before, 'api-check');
    // Send the first call before polling state or waiting for an ordinary replacement.
    assert.deepEqual(await hello(), { status: 200, text: 'hello' });
    firstRoute = await pool();
  } finally {
    await held;
  }
  const { response, error } = await held;
  if (error) throw error;
  assertUncertain(response, 'neighbor affected by the ordinary exit');
  const first = firstRoute.recentFatalExits.find(entry => sameGeneration(entry, before));
  assert.equal(first?.culpritStatus, 'confirmed');
  assert.equal(first.culprit.workerId, target);
  assert.ok(first.inFlight.some(call => call.workerId === `${neighbor.name}/hello`));
  assert.deepEqual(await diagnosticOf(before.pid),
    { pid: before.pid, location: 'v8::ToLocalChecked', line: 0, message: 'Empty MaybeLocal' });
  const quarantine = firstRoute.entries.find(entry => entry.processClass === 'quarantine');
  assert.equal(quarantine?.state, 'ready');
  await assertQuarantineRoute(node, quarantine);
  const replacement = await recovered(before);
  assert.deepEqual(await near(), { status: 200, text: 'neighbor' });

  const adopted = await eventually('another node learns which tenant to quarantine', async () => {
    const view = await pool(peer);
    assert.ok(view.suspects.entries.some(entry => entry.tenant === tenant.name && entry.workerId === target));
    return view;
  });
  assert.deepEqual(await hello(peer), { status: 200, text: 'hello' });
  await assertQuarantineRoute(peer, adopted.entries.find(entry => entry.processClass === 'quarantine'));

  await syntheticExit(quarantine, 'fatal');
  const second = (await pool()).recentFatalExits.find(entry => sameGeneration(entry, quarantine));
  assert.equal(second?.culpritStatus, 'confirmed');
  assert.equal(second.culprit.workerId, target);
  assert.equal(second.processClass, 'quarantine');
  assert.deepEqual(await near(), { status: 200, text: 'neighbor' });
  assert.equal((await ordinaryProcess(cluster, node)).pid, replacement.pid);

  // V8's API check while the Worker loads cold in the replaced quarantine process, after its top level
  // ran (handler validation), where only the load's own scope names the Worker.
  const reloaded = await replacedQuarantine(quarantine);
  let loadResult;
  await syntheticExit(reloaded, 'load-api-check', result => { loadResult = result; });
  const third = (await pool()).recentFatalExits.find(entry => sameGeneration(entry, reloaded));
  assert.equal(third?.culpritStatus, 'confirmed', JSON.stringify(third));
  // The call that started the load is answered as a load failure.
  assert.equal(json(loadResult, 503, 'the call whose load ended the process').code, 'LOAD_FAILED');
  assert.equal(third.culprit.workerId, target);
  assert.equal((await diagnosticOf(reloaded.pid))?.message, 'Empty MaybeLocal');
  assert.deepEqual(await near(), { status: 200, text: 'neighbor' });
}

async function logQuota(cluster) {
  const [node] = cluster.nodes;
  const rate = 2;
  const buffer = 8192;
  const burst = 24;
  const limited = await cluster.tenant('log-limited', { logLinesPerSecond: rate, logBufferBytes: buffer });
  const other = await cluster.tenant('log-other');
  await cluster.deploy(limited, 'logger', `export default { fetch() {
    console.log('long-line:' + 'x'.repeat(8192));
    for (let i = 1; i < ${burst}; ++i) console.log('burst-' + i);
    return new Response('logged');
  } };`);
  await cluster.deploy(limited, 'latest', `export default { fetch() {
    console.log('latest-one:' + 'y'.repeat(3000));
    console.log('latest-two:' + 'z'.repeat(3000));
    return new Response('logged');
  } };`);
  await cluster.deploy(other, 'logger', `export default { fetch() {
    for (let i = 0; i < 4; ++i) console.log('other-' + i);
    return new Response('logged');
  } };`);
  const logs = (tenant, worker) => cluster.api(`${tenant.path}/workers/${worker}/logs`, { token: tenant.token });
  const onNode = (answer) => {
    const report = answer.nodes.find(entry => entry.nodeId === node);
    assert.ok(report, `logs must include ${node}`);
    assert.equal(report.problem, undefined);
    return report;
  };
  const log = { status: 200, text: 'logged' };
  assert.deepEqual(await Promise.all([
    workerCall(cluster, node, limited, 'logger'), workerCall(cluster, node, other, 'logger'),
  ]), [log, log]);

  const first = await eventually('all burst logs were processed and drops reported', async () => {
    const answer = await logs(limited, 'logger');
    const report = onNode(answer);
    assert.equal(report.keptLines + report.droppedLines, burst);
    assert.ok(answer.lines.some(line => line.reason === 'rate' && line.dropped > 0), 'missing rate-drop record');
    return answer;
  });
  const kept = first.lines.filter(line => typeof line.message === 'string');
  const windows = Map.groupBy(kept, line => Math.floor(line.atUnixMs / 1000));
  for (const lines of windows.values()) assert.ok(lines.length <= rate, `kept ${lines.length} lines in one second`);
  const long = kept.find(line => line.message.startsWith('long-line:'));
  assert.ok(long, 'the first line of the burst is visible');
  assert.equal(long.nodeId, node);
  assert.equal(long.truncated, true);
  assert.ok(Buffer.byteLength(long.message) <= 4096 && long.messageBytes > Buffer.byteLength(long.message),
    'the long line is marked and its retained message fits the documented 4 KiB limit');

  await eventually('the other tenant keeps all its lines on the same node', async () => {
    const answer = await logs(other, 'logger');
    assert.deepEqual(answer.lines.map(line => line.message), ['other-0', 'other-1', 'other-2', 'other-3']);
    assert.equal(onNode(answer).droppedLines, 0);
  });

  // The burst can straddle a second boundary. Let its last rate window expire before testing eviction.
  await delay(1000);
  assert.deepEqual(await workerCall(cluster, node, limited, 'latest'), log);
  const latest = await eventually('new log entries reach the tenant buffer', async () => {
    const answer = await logs(limited, 'latest');
    assert.equal(answer.lines.filter(line => line.message?.startsWith('latest-')).length, 2);
    return answer;
  });
  assert.ok(onNode(latest).bufferBytes <= buffer);
  assert.ok(onNode(latest).evictedLines > 0);
  assert.ok((await logs(limited, 'logger')).lines.every(line => !line.message?.startsWith('long-line:')),
    'new entries evict the oldest line across Workers of the same tenant');
}

async function heldPeerWrite(cluster, peers, url, value, readNeighbor) {
  await eventually('both peers finished releasing earlier acknowledgements', async () => {
    const observations = await Promise.all(peers.map(node => cluster.state(node)));
    if (observations.some(state => state.durableLog.peers.heldAcksForTest > 0)) notReady('previous peer holds remain');
    assert.ok(observations.every(state => state.durableLog.peers.heldAcksForTest === 0));
  });
  const gate = join(cluster.peerAckGate, 'hold');
  await writeFile(gate, '');
  let receivedHeaders = false;
  const write = fetch(url, {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify(value), signal: AbortSignal.timeout(10000),
  }).then(async response => {
    receivedHeaders = true;
    return { status: response.status, text: await response.text() };
  }).catch(error => ({ error }));
  let result;
  let early;
  try {
    await eventually(`both peers hold positive append acknowledgements for the ${value} write`, async () => {
      const observations = await Promise.all(peers.map(node => cluster.state(node)));
      if (observations.some(state => state.durableLog.peers.heldAcksForTest === 0)) notReady('waiting for peer holds');
      assert.ok(observations.every(state => state.durableLog.peers.heldAcksForTest > 0));
    }, { timeout: 3000, interval: 25 });
    await readNeighbor();
    await delay(250);
    early = receivedHeaders;
  } finally {
    await unlink(gate);
    result = await write;
  }
  if (result.error) throw result.error;
  assert.equal(json(result, 200, `${value} write after acknowledgement release`), value);
  return early;
}

async function durablePeerAck(cluster) {
  const tenant = await cluster.tenant('durable-ack-test');
  const worker = 'object';
  await cluster.deploy(tenant, worker, `
    import { DurableObject } from 'cloudflare:workers';
    export class Record extends DurableObject {
      write(value) {
        void this.ctx.storage.put('value', value);
        return value;
      }
      read() { return this.ctx.storage.get('value'); }
      async fetch(request) {
        if (request.method === 'POST') return Response.json(this.write(await request.json()));
        return Response.json(await this.read() ?? null);
      }
    }
    export class Neighbor extends DurableObject {
      fetch() { return new Response('neighbor'); }
    }
    export default {
      async fetch(request, env) {
        const path = new URL(request.url).pathname;
        if (path.endsWith('/neighbor')) return env.NEIGHBORS.getByName('neighbor').fetch(request);
        const record = env.RECORDS.getByName('record');
        if (path.endsWith('/rpc')) return Response.json(await record.write(await request.json()));
        return record.fetch(request);
      },
    };
  `, { wrangler: {
    durable_objects: { bindings: [
      { name: 'RECORDS', class_name: 'Record' },
      { name: 'NEIGHBORS', class_name: 'Neighbor' },
    ] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Record', 'Neighbor'] }],
  } });
  const [ingress] = cluster.nodes;
  const path = `/${tenant.name}/${worker}`;
  const read = suffix => request(cluster.urls[ingress], path + suffix);
  await eventually('both objects serve reads', async () => {
    assert.equal(json(await read(''), 200, 'warm record read'), null);
    assert.deepEqual(await read('/neighbor'), { status: 200, text: 'neighbor' });
  });
  const owner = await eventually('record has a live owner', async () => {
    const { owners } = await cluster.api(`${tenant.path}/workers/${worker}/namespaces/Record`, { token: tenant.token });
    assert.equal(owners.length, 1);
    assert.ok(!owners[0].released && cluster.nodes.includes(owners[0].nodeId));
    return owners[0].nodeId;
  });
  const warm = await workerCall(cluster, ingress, tenant, worker, { method: 'POST', body: 'warm' });
  assert.equal(json(warm, 200, 'warm write'), 'warm');
  const peers = await waitForWalPeers(cluster, owner);
  // A few writes in a row. Each partner checks one of them in full and takes the next ones under that check. Without
  // this a grant that never holds would only make every write slow.
  const hits = async () => Promise.all(peers.map(async peer => (await cluster.state(peer)).durableLog.partnerGrants.hits));
  const unasked = await hits();
  let row = 0;
  await eventually('both partners take writes without asking the store', async () => {
    const value = `row-${++row}`;
    assert.equal(json(await workerCall(cluster, ingress, tenant, worker, { method: 'POST', body: value }), 200, value), value);
    for (const [i, count] of (await hits()).entries())
      assert.ok(count > unasked[i], `${peers[i]} took no write under a grant`);
  });
  const earlyResponses = [];
  for (const [suffix, value] of [['', 'http'], ['/rpc', 'rpc']]) {
    const early = await heldPeerWrite(cluster, peers, cluster.urls[ingress] + path + suffix, value, async () => {
      assert.deepEqual(await read('/neighbor'), { status: 200, text: 'neighbor' });
      const { confirm } = (await cluster.state(owner)).durableLog;
      assert.equal(confirm.unconfirmed, 1);
      assert.ok(BigInt(confirm.unconfirmedBytes) > 0n);
    });
    const { confirm } = (await cluster.state(owner)).durableLog;
    assert.equal(confirm.unconfirmed, 0);
    assert.equal(confirm.unconfirmedBytes, '0');
    if (early) earlyResponses.push(value);
    assert.equal(json(await read(''), 200, `${value} stored value`), value);
  }
  assert.deepEqual(earlyResponses, [], 'responses arrived while both peers held their acknowledgements');
}

async function takeoverWriter(cluster, tenantName) {
  const tenant = await cluster.tenant(tenantName);
  await cluster.deploy(tenant, 'object', `
    import { DurableObject } from 'cloudflare:workers';
    export class Record extends DurableObject {
      async fetch(request) {
        if (request.method === 'POST') {
          const id = await request.json();
          await this.ctx.storage.put(String(id), true);
          return Response.json(id);
        }
        return Response.json(Array.from((await this.ctx.storage.list()).keys(), Number));
      }
    }
    export default { fetch(request, env) { return env.RECORDS.getByName('takeover').fetch(request); } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Record' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Record'] }],
  } });
  return tenant;
}

async function durableTakeover(cluster, platformTenant) {
  const tenant = platformTenant ?? await takeoverWriter(cluster, 'durable-test');
  const [node] = cluster.nodes;
  const namespace = () => cluster.api(`${tenant.path}/workers/object/namespaces/Record`, { token: tenant.token });
  await eventually('object and its shard are ready', async () => {
    assert.deepEqual(json(await workerCall(cluster, node, tenant, 'object'), 200, 'initial object read'), []);
  });
  const original = await eventually('public namespace state identifies the owner', async () => {
    const { owners } = await namespace();
    assert.equal(owners.length, 1);
    assert.ok(cluster.nodes.includes(owners[0].nodeId) && !owners[0].released);
    return owners[0];
  });
  await eventually('the owner sees both surviving members', async () => {
    const { membership } = await cluster.state(original.nodeId);
    const peers = membership.members.filter(member => member.durableProcesses > 0).map(member => member.nodeId);
    for (const peer of cluster.nodes.filter(id => id !== original.nodeId)) assert.ok(peers.includes(peer), `missing ${peer}`);
  });

  const survivor = cluster.nodes.find(id => id !== original.nodeId);
  const concurrency = 16;
  const warm = Promise.withResolvers();
  const acknowledged = new Set();
  const refused = new Set();
  let sent = 0;
  let pending = 0;
  let interrupted = 0;
  let writing = true;
  let killing = false;
  const writers = Promise.allSettled(Array.from({ length: concurrency }, async () => {
    try {
      while (writing) {
        const id = ++sent;
        ++pending;
        let response;
        try {
          response = await workerCall(cluster, survivor, tenant, 'object', { method: 'POST', body: id, timeout: 10000 });
        } catch (error) {
          if (!killing) throw error;
        } finally {
          --pending;
        }
        if (killing && (!response || response.status >= 500 || refusedWrite(response))) {
          if (refusedWrite(response)) refused.add(id);
          ++interrupted;
          writing = false;
          return;
        }
        assert.equal(json(response, 200, `object write ${id}`), id);
        acknowledged.add(id);
        if (acknowledged.size === concurrency) warm.resolve();
      }
    } catch (error) {
      writing = false;
      warm.reject(error);
      throw error;
    }
  }));
  let inFlightAtKill;
  let results;
  let gate;
  try {
    await warm.promise;
    assert.equal((await durableGeneration(cluster, original.nodeId)).lifecycle?.durableServer, 'threaded');
    if (cluster.peerAckGate) {
      gate = join(cluster.peerAckGate, 'hold');
      await writeFile(gate, '');
      await eventually('the surviving peers withhold positive confirmations during active writes', async () => {
        const peers = cluster.nodes.filter(node => node !== original.nodeId);
        const states = await Promise.all(peers.map(node => cluster.state(node)));
        assert.ok(states.every(state => state.durableLog.peers.heldAcksForTest > 0));
      }, { timeout: 3000, interval: 25 });
    }
    inFlightAtKill = pending;
    assert.ok(inFlightAtKill > 0, 'writes are in flight when the kill is requested');
    killing = true;
    await cluster.compose(['kill', '-s', 'SIGKILL', original.nodeId]);
  } finally {
    writing = false;
    if (gate) await unlink(gate);
    results = await writers;
  }
  for (const result of results) {
    if (result.status === 'rejected') throw result.reason;
  }
  console.log(`Durable writes through ${survivor} to ${original.nodeId}: ${acknowledged.size}/${sent} acknowledged, ` +
    `${inFlightAtKill} pending at kill request, ${interrupted} interrupted, ${refused.size} refused`);
  assert.ok(interrupted > 0, 'the owner loss interrupted at least one write');

  const recovered = await eventually('a surviving node serves a read after owner loss', async () => {
    const read = await workerCall(cluster, survivor, tenant, 'object', { timeout: 35000 });
    return json(read, 200, 'takeover read');
  }, { timeout: 100000, interval: 1000 });
  const stored = new Set(recovered);
  const missing = [...acknowledged].filter(id => !stored.has(id));
  assert.equal(missing.length, 0, `takeover lost acknowledged writes: ${missing.join(', ')}`);
  assert.ok(recovered.every(id => Number.isSafeInteger(id) && id > 0 && id <= sent), 'takeover returned an unsent write');
  await eventually('the shard has a new live owner and a later epoch', async () => {
    const { owners } = await namespace();
    const owner = owners.find(entry => entry.shard === original.shard);
    assert.ok(owner && !owner.released && owner.nodeId !== original.nodeId && cluster.nodes.includes(owner.nodeId));
    assert.ok(BigInt(owner.epoch) > BigInt(original.epoch));
  });
  for (const id of refused) assert.ok(!stored.has(id), 'stored a refused write ' + id);
  const { namespaceId } = await namespace();
  const { chain } = await ownership(cluster, namespaceId, original.shard);
  const { old, end, next } = transition(chain, original, 'taken');
  assert.ok(old.partners.length);
  assert.notEqual(end.nodeId, old.nodeId);
  assert.equal(next.nodeId, end.nodeId);
}

async function threadedPlatformDefinition(cluster) {
  const tenants = await Promise.all(['platform-first', 'platform-second'].map(name => cluster.tenant(name)));
  const classNames = ['Record', 'Probe', 'Echo'];
  const wrangler = {
    durable_objects: { bindings: classNames.map(name => ({ name: name.toUpperCase(), class_name: name })) },
    migrations: [{ tag: 'v1', new_sqlite_classes: classNames }],
  };
  const worker = `
    import { DurableObject } from 'cloudflare:workers';
    export class Record extends DurableObject { fetch() { return new Response('tenant Record ran', { status: 500 }); } }
    export class Probe extends DurableObject { fetch() { return new Response('tenant Probe ran', { status: 500 }); } }
    export class Echo extends DurableObject { fetch() { return new Response('tenant Echo ran', { status: 500 }); } }
    export default { fetch(request, env) {
      const params = new URL(request.url).searchParams;
      if (params.has('echo')) return env.ECHO.getByName('echo').fetch(request);
      const probe = params.get('probe');
      return probe === null ? env.RECORD.getByName('takeover').fetch(request) : env.PROBE.getByName(probe).fetch(request);
    } };
  `;
  for (const tenant of tenants) await cluster.deploy(tenant, 'object', worker, { wrangler });
  const [ingress] = cluster.nodes;
  const call = (tenant, name, node = ingress, action = 'identity') => workerCall(cluster, node, tenant,
    `object?${new URLSearchParams({ probe: name, action })}`);
  const generations = await eventually('all fixture nodes have a ready threaded durable generation', async () => {
    const entries = await Promise.all(cluster.nodes.map(async node => [node, await durableGeneration(cluster, node)]));
    for (const [, generation] of entries) assert.equal(generation.lifecycle.durableServer, 'threaded');
    return new Map(entries);
  });
  await eventually('the second class loads through the same definition', async () => {
    const echo = json(await workerCall(cluster, ingress, tenants[0], 'object?echo'), 200, 'second platform class');
    assert.equal(echo.service, 'echo');
    assert.ok(cluster.nodes.includes(echo.build));
  });

  const observations = tenants.map(() => new Map());
  let sameOwner;
  for (let attempt = 0; attempt < 24; ++attempt) {
    for (const [index, tenant] of tenants.entries()) {
      const name = `copy-${attempt}`;
      const identity = await eventually(`${tenant.name}/${name} runs the platform class`, async () =>
        json(await call(tenant, name), 200, 'platform copy identity'));
      assert.ok(cluster.nodes.includes(identity.build));
      assert.deepEqual(identity.env, []);
      const seen = observations[index];
      if (!seen.has(identity.build)) seen.set(identity.build, []);
      seen.get(identity.build).push({ name, ...identity });
    }
    sameOwner = cluster.nodes.find(node => observations.every(seen => seen.get(node)?.length >= 2));
    if (sameOwner && observations[0].size >= 2) break;
  }
  assert.ok(sameOwner, 'two objects of each tenant run in the same durable process');
  const [first, second] = observations.map(seen => seen.get(sameOwner).slice(0, 2));
  for (const [one, two] of [first, second]) {
    assert.equal(one.copy, two.copy, 'objects of the same tenant reuse the warm copy');
    assert.notEqual(one.instance, two.instance, 'the calls reached different objects');
  }
  assert.notEqual(first[0].copy, second[0].copy, 'different tenants never share the warm copy');
  const process = await durableGeneration(cluster, sameOwner);
  assert.equal(process.pid, generations.get(sameOwner).pid);
  assert.equal(process.generation, generations.get(sameOwner).generation);

  const otherOwner = [...observations[0].keys()].find(node => node !== sameOwner);
  assert.ok(otherOwner, 'the namespace placed objects on two fixture builds');
  const [other] = observations[0].get(otherOwner);
  for (const [sender, owner, object] of [[sameOwner, otherOwner, other], [otherOwner, sameOwner, first[0]]]) {
    const identity = json(await call(tenants[0], object.name, sender), 200, `${sender} forwards to ${owner}`);
    assert.equal(identity.build, owner);
    assert.equal(identity.implementation, `PlatformStore${owner.at(-1)}`, 'the owner selects its own exported class');
    assert.equal(identity.instance, object.instance, 'the forwarded call reaches the existing object');
  }

  const deniedTenant = await cluster.tenant('platform-denied');
  await assert.rejects(cluster.deploy(deniedTenant, 'object', 'export default { fetch() {} };', { wrangler: {
    durable_objects: { bindings: [{ name: 'STORE', class_name: 'PlatformStore' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['PlatformStore'] }],
  } }), /PlatformStore|class export/i);
  await assert.rejects(cluster.deploy(deniedTenant, 'object', worker, { wrangler: {
    durable_objects: { bindings: [{ name: 'PROBE', class_name: 'Probe', script_name: 'platform-first/object' }] },
  } }), /script_name names Worker/);
  const crossTenant = await request(cluster.urls.apiserver, `${tenants[0].path}/workers/object/namespaces/Probe`, {
    token: tenants[1].token,
  });
  assert.ok(crossTenant.status === 403 || crossTenant.status === 404, 'another tenant cannot access the platform namespace');

  const { name, instance } = first[0];
  assert.equal(json(await call(tenants[0], name, ingress, 'alarm'), 200, 'set platform alarm'), true);
  await eventually('the platform alarm commits on the owner', async () => {
    assert.equal(json(await call(tenants[0], name, ingress, 'alarmed'), 200, 'platform alarm result'), 1);
  });
  const advance = join(cluster.durableLifecycleGate, 'idle-offset-next');
  await writeFile(advance, '180000');
  await rename(advance, join(cluster.durableLifecycleGate, 'idle-offset-ms'));
  await eventually('idle platform objects release their home sessions', async () => {
    const { durableAdmission } = (await durableGeneration(cluster, sameOwner)).lifecycle;
    assert.equal(durableAdmission.residentRoots, 0);
  });
  assert.notEqual(json(await call(tenants[0], name), 200, 'reopen platform object').instance, instance);
  assert.equal(json(await call(tenants[0], name, ingress, 'alarmed'), 200, 'reopen persisted alarm result'), 1);

  await durableTakeover(cluster, tenants[0]);
}

function assertDurableCapacityRefusal(result) {
  assert.equal(result.code, 'OVERLOADED');
  assert.equal(result.dispatched, false);
  assert.equal(result.retryable, true);
  assert.equal(result.reason, 'The durable process refused the call before it started. The operation did not execute and can be retried.');
}

const refusalTestMailboxBytes = 8 * 1024;

async function durableAdmissionRefusal(cluster) {
  await waitForDurableMembership(cluster);
  const [objectOwner, databaseOwner] = cluster.nodes;
  const tenant = await cluster.tenant('durable-refusal', { durableObjectNamespaces: 64 + 1 }); // Counter
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[databaseOwner, 1]]));
  const [db] = databases.get(databaseOwner);
  await cluster.deploy(tenant, 'counter', `
    import { DurableObject } from 'cloudflare:workers';
    async function call(env, name, op) {
      const stub = env.COUNTER.getByName(name);
      if (op !== 'rpc') return stub.fetch('http://object/' + op, op === 'write' ? { method: 'POST', body: '1' } : {});
      try { return Response.json(await stub.write()); }
      catch (e) { return Response.json({ code: e.code, message: e.message }, { status: 503 }); }
    }
    export class Counter extends DurableObject {
      attempts = 0;
      async write() {
        this.attempts++;
        const count = 1 + ((await this.ctx.storage.get('count')) ?? 0);
        await this.ctx.storage.put('count', count);
        return { count, attempts: this.attempts };
      }
      async fetch(request) {
        const { pathname, searchParams } = new URL(request.url);
        if (pathname === '/write') {
          if (await request.text() !== '1') return new Response('missing write body', { status: 400 });
          return Response.json(await this.write());
        }
        if (pathname === '/hold') {
          await new Promise(resolve => { this.releaseHold = resolve; });
          return Response.json({ released: true });
        }
        if (pathname === '/held') return Response.json({ held: Boolean(this.releaseHold) });
        if (pathname === '/release') {
          this.releaseHold();
          this.releaseHold = undefined;
          return Response.json({ released: true });
        }
        if (pathname === '/background-timer') {
          setTimeout(() => { void this.ctx.storage.put('timer', 'timer committed'); }, 5000);
          return Response.json({ scheduled: true });
        }
        if (pathname === '/background-promise') {
          void scheduler.wait(5000)
            .then(() => this.ctx.storage.put('promise', 'promise committed'));
          return Response.json({ scheduled: true });
        }
        if (pathname === '/background-wal') {
          setTimeout(() => { void this.ctx.storage.put('wal', 'confirmed after release'); }, 1000);
          return Response.json({ scheduled: true });
        }
        if (pathname === '/background-result') {
          const value = await this.ctx.storage.get(searchParams.get('kind'));
          return Response.json({ value: value ?? null });
        }
        if (pathname === '/relay') return call(this.env, searchParams.get('target'), searchParams.get('op'));
        return Response.json({ count: (await this.ctx.storage.get('count')) ?? 0, attempts: this.attempts });
      }
    }
    export default { async fetch(request, env) {
      const { searchParams } = new URL(request.url);
      const op = searchParams.get('op');
      if (op === 'd1' || op === 'exec') {
        try {
          const result = op === 'd1' ? await env.DB.prepare('INSERT INTO ledger VALUES (2)').run()
            : await env.DB.exec('INSERT INTO ledger VALUES (3)');
          return Response.json(result);
        }
        catch (e) { return Response.json({ message: e.message, cause: e.cause?.message }, { status: 503 }); }
      }
      if (searchParams.has('via')) {
        return env.COUNTER.getByName(searchParams.get('via')).fetch('http://object/relay?' + searchParams);
      }
      return call(env, searchParams.get('target'), op);
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'COUNTER', class_name: 'Counter' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }],
    d1_databases: [{ binding: 'DB', database_name: db.name }],
  } });
  const { namespaceId, shards } = await cluster.api(`${tenant.path}/workers/counter/namespaces/Counter`, { token: tenant.token });
  const names = node => Array.from({ length: 64 }, (_, i) => `counter-${i}`).filter(name => {
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
    return shardOwnerOrder(cluster.nodes, namespaceId, Number(id.readBigUInt64BE() % BigInt(shards)))[0] === node;
  });
  const [blocker, target] = names(objectOwner);
  const [caller] = names(databaseOwner);
  assert.ok(blocker && target && caller, 'the fixture has objects on both owners');
  const call = (node, params) => workerCall(cluster, node, tenant, `counter?${new URLSearchParams(params)}`);
  const read = (node, target) => call(node, { target, op: 'read' });
  const zero = { count: 0, attempts: 0 };
  await eventually('the blocker and relay are resident on separate nodes', async () => {
    assert.deepEqual(json(await read(objectOwner, blocker), 200, 'blocker'), zero);
    assert.deepEqual(json(await read(databaseOwner, caller), 200, 'relay'), zero);
  });
  const hold = call(objectOwner, { target: blocker, op: 'hold' });
  void hold.catch(() => {});
  await eventually('the blocker is waiting for release', async () => {
    const reply = await call(objectOwner, { target: blocker, op: 'held' });
    assert.deepEqual(json(reply, 200, 'blocker holding its slot'), { held: true });
  });
  const initial = await eventually('the target owner publishes the held invocation', async () => {
    const snapshot = await durableGeneration(cluster, objectOwner);
    assert.equal(snapshot.lifecycle.durableAdmission.residentRoots, 1);
    assert.equal(snapshot.inFlight, 1);
    assert.equal(snapshot.lifecycle.durableAdmission.running, 1);
    assert.equal(snapshot.lifecycle.durableAdmission.admissionWalTimeouts, 0);
    return snapshot;
  });
  const calls = [
    ['Worker fetch', () => call(objectOwner, { target, op: 'write' }), false],
    ['Worker RPC', () => call(objectOwner, { target, op: 'rpc' }), true],
    ['object fetch', () => call(databaseOwner, { target, op: 'write', via: caller }), false],
    ['object RPC', () => call(databaseOwner, { target, op: 'rpc', via: caller }), true],
  ];
  try {
    for (const [label, write, rpc] of calls) {
      const reply = json(await write(), 503, `${label} refused before dispatch`);
      if (rpc) {
        assert.equal(reply.code, 'OVERLOADED');
        assert.match(reply.message, /^OVERLOADED: /);
        assertDurableCapacityRefusal(JSON.parse(reply.message.slice('OVERLOADED: '.length)));
      } else assertDurableCapacityRefusal(reply);
    }
    await eventually('only the child overload counter changed on the target owner', async () => {
      const after = await durableGeneration(cluster, objectOwner);
      assert.equal(after.generation, initial.generation);
      assert.equal(after.dispatchedCount, initial.dispatchedCount);
      assert.equal(after.lifecycle.durableAdmission.overloaded, initial.lifecycle.durableAdmission.overloaded + calls.length);
    });
  } finally {
    const release = await call(objectOwner, { target: blocker, op: 'release' });
    assert.deepEqual(json(release, 200, 'release blocker'), { released: true });
    assert.deepEqual(json(await hold, 200, 'held invocation completed'), { released: true });
  }
  await eventually('the held invocation has finished', async () => {
    const current = await durableGeneration(cluster, objectOwner);
    assert.equal(current.inFlight, 0);
    assert.equal(current.lifecycle.durableAdmission.running, 0);
    assert.equal(current.lifecycle.durableAdmission.residentRoots, 1);
  });
  await eventually('the refused object is admitted after the blocker finishes', async () => {
    assert.deepEqual(json(await read(objectOwner, target), 200, 'target after refusals'), zero);
    const after = await durableGeneration(cluster, objectOwner);
    assert.equal(after.lifecycle.durableAdmission.admissionRetirements,
      initial.lifecycle.durableAdmission.admissionRetirements + 1);
  });
  for (const [index, [label, write]] of calls.entries()) {
    assert.deepEqual(json(await write(), 200, `${label} retried once`), { count: index + 1, attempts: index + 1 });
  }
  assert.deepEqual(json(await read(objectOwner, target), 200, 'target after retries'), { count: 4, attempts: 4 });
  const resident = await eventually('the written object is resident before the clock advances', async () => {
    const current = await durableGeneration(cluster, objectOwner);
    assert.equal(current.generation, initial.generation);
    assert.equal(current.lifecycle.durableAdmission.residentRoots, 1);
    assert.equal(current.inFlight, 0);
    return current.lifecycle.durableAdmission;
  });
  const advance = join(cluster.durableLifecycleGate, 'idle-offset-next');
  await writeFile(advance, '360000');
  await rename(advance, join(cluster.durableLifecycleGate, 'idle-offset-ms'));
  await eventually('the written object releases its resident root', async () => {
    const idle = await durableGeneration(cluster, objectOwner);
    assert.equal(idle.generation, initial.generation);
    assert.equal(idle.lifecycle.durableAdmission.residentRoots, 0);
    assert.equal(idle.lifecycle.durableAdmission.idleRetirements, resident.idleRetirements + 1);
  });
  for (const reply of await Promise.all([read(objectOwner, target), read(objectOwner, target)])) {
    assert.deepEqual(json(reply, 200, 'target after idle reopen'), { count: 4, attempts: 0 });
  }
  const backgroundKinds = ['timer', 'promise'];
  for (const kind of backgroundKinds) {
    const background = await call(objectOwner, { target, op: 'background-' + kind });
    assert.deepEqual(json(background, 200, 'scheduled ' + kind), { scheduled: true });
    if (kind === 'timer') {
      await eventually('the scheduling request finished before its timer', async () => {
        const current = await durableGeneration(cluster, objectOwner);
        assert.equal(current.inFlight, 0);
        assert.equal(current.lifecycle.durableAdmission.running, 0);
      }, { timeout: 3000 });
    }
    const competing = json(await read(objectOwner, blocker), 503, 'retirement protects ' + kind);
    assertDurableCapacityRefusal(competing);
    const result = () => call(objectOwner, { target, op: 'background-result?kind=' + kind });
    const expected = { value: kind + ' committed' };
    await eventually(kind + ' wrote after the scheduling response', async () => {
      assert.deepEqual(json(await result(), 200, 'background result'), expected);
    });
    await eventually('the finished ' + kind + ' releases the root for admission', async () => {
      assert.deepEqual(json(await read(objectOwner, blocker), 200, 'admitted after ' + kind), zero);
    });
    await eventually('the ' + kind + ' value persists across reopen', async () => {
      assert.deepEqual(json(await result(), 200, 'background result after reopen'), expected);
    });
  }
  const objectAdmission = async () => {
    const current = await durableGeneration(cluster, objectOwner);
    assert.equal(current.pid, initial.pid);
    assert.equal(current.generation, initial.generation);
    assert.equal(current.lifecycle.durableAdmission.admissionWalTimeouts, 0);
    return current.lifecycle.durableAdmission;
  };
  const objectPeers = await waitForWalPeers(cluster, objectOwner);
  const beforeWal = await eventually('the retirements for both background writes are published', async () => {
    const admission = await objectAdmission();
    // Each check admitted the blocker and then reopened the object.
    assert.equal(admission.admissionRetirements, resident.admissionRetirements + 2 * backgroundKinds.length);
    assert.equal(admission.pendingCommits, 0);
    return admission;
  });
  const gate = join(cluster.peerAckGate, 'hold');
  await writeFile(gate, '');
  try {
    assert.deepEqual(json(await call(objectOwner, { target, op: 'background-wal' }), 200,
      'schedule an ordinary write after the response'), { scheduled: true });
    await eventually('the sole resident object has a WAL commit pending without a running event', async () => {
      const admission = await objectAdmission();
      assert.equal(admission.residentRoots, 1);
      assert.equal(admission.running, 0);
      assert.equal(admission.waiting, 0);
      assert.equal(admission.homeSessions, 0);
      assert.equal(admission.pendingCommits, 1);
      const states = await Promise.all(objectPeers.map(node => cluster.state(node)));
      assert.ok(states.every(state => state.durableLog.peers.heldAcksForTest > 0));
    }, { timeout: 5000, interval: 25 });
    // The only resident object is the oldest. The pending write is its remaining work.
    assertDurableCapacityRefusal(json(await read(objectOwner, blocker), 503,
      'the oldest object is protected while confirming its background write'));
    const held = await objectAdmission();
    assert.equal(held.admissionRetirements, beforeWal.admissionRetirements);
    assert.equal(held.idleRetirements, beforeWal.idleRetirements);
    assert.equal(held.pendingCommits, 1);
  } finally {
    await unlink(gate);
  }
  await eventually('the ordinary background write is confirmed', async () => {
    const admission = await objectAdmission();
    assert.equal(admission.pendingCommits, 0);
    assert.equal(admission.residentRoots, 1);
  });
  // The WAL counter can reach zero before the home publishes an idle retirement candidate.
  const admissionDeadline = performance.now() + 2000;
  let afterWal = await read(objectOwner, blocker);
  while (afterWal.status === 503 && performance.now() < admissionDeadline) {
    assertDurableCapacityRefusal(json(afterWal, 503, 'waiting for WAL-confirmed root to become eligible'));
    await delay(50);
    afterWal = await read(objectOwner, blocker);
  }
  assert.deepEqual(json(afterWal, 200, 'admitted after WAL confirmation'), zero);
  await eventually('confirmation made the object eligible for admission retirement', async () => {
    const admission = await objectAdmission();
    assert.equal(admission.admissionRetirements, beforeWal.admissionRetirements + 1);
    assert.equal(admission.idleRetirements, beforeWal.idleRetirements);
  });
  const savedWal = await call(objectOwner, { target, op: 'background-result?kind=wal' });
  assert.deepEqual(json(savedWal, 200, 'confirmed background write after reopening'),
    { value: 'confirmed after release' });
  const reopened = await eventually('the confirmed reopen publishes its retirement on the same generation', async () => {
    const admission = await objectAdmission();
    assert.equal(admission.residentRoots, 1);
    assert.equal(admission.idleRetirements, beforeWal.idleRetirements);
    assert.equal(admission.admissionRetirements, beforeWal.admissionRetirements + 2);
    return admission;
  }, { timeout: 3000, interval: 25 });
  console.log(JSON.stringify({
    event: 'durable-resident-wal-reopened',
    retirements: reopened.admissionRetirements - beforeWal.admissionRetirements,
    pendingCommits: reopened.pendingCommits,
    walTimeouts: reopened.admissionWalTimeouts,
  }));

  const sql = (sql, timeout = 10000) => request(cluster.urls.apiserver, `${db.path}/query`, {
    method: 'POST', token: tenant.token, body: { sql }, timeout,
  });
  const d1 = (op = 'd1') => call(databaseOwner, { op });
  const insert = 'INSERT INTO ledger VALUES (1)';
  const rows = 'SELECT value FROM ledger ORDER BY value';
  await eventually('the threaded database is ready', async () => {
    assert.equal(json(await sql('SELECT 1'), 200, 'database ready').success, true);
  });
  assert.equal(json(await sql('CREATE TABLE ledger(value INTEGER)'), 200, 'create ledger').success, true);
  const peers = await waitForWalPeers(cluster, databaseOwner);
  await writeFile(gate, '');
  const held = sql('INSERT INTO ledger VALUES (0)');
  void held.catch(() => {});
  const queued = [];
  const queueRead = async () => {
    const read = sql(rows);
    void read.catch(() => {});
    queued.push(read);
    return eventually('the database home accounts for each queued read', async () => {
      const snapshot = await durableGeneration(cluster, databaseOwner);
      assert.equal(snapshot.lifecycle.durableAdmission.running, 1);
      assert.equal(snapshot.lifecycle.durableAdmission.waiting, queued.length);
      assert.ok(snapshot.lifecycle.durableAdmission.waitingBytes <= refusalTestMailboxBytes);
      return snapshot;
    });
  };
  try {
    await eventually('the first SQL write is held by the output gate', async () => {
      const states = await Promise.all(peers.map(node => cluster.state(node)));
      assert.ok(states.every(state => state.durableLog.peers.heldAcksForTest > 0));
    });
    let before = await queueRead();
    const oneReadBytes = before.lifecycle.durableAdmission.waitingBytes;
    assert.ok(oneReadBytes > 0);
    let occupied = oneReadBytes;
    while (refusalTestMailboxBytes - occupied >= oneReadBytes) {
      before = await queueRead();
      const next = before.lifecycle.durableAdmission.waitingBytes;
      assert.ok(next > occupied);
      occupied = next;
    }
    const http = json(await sql(insert), 503, 'public HTTP SQL refused before dispatch');
    assertDurableCapacityRefusal(http);
    const binding = json(await d1(), 503, 'D1 refused before dispatch');
    assert.equal(binding.cause, `OVERLOADED: ${http.reason}`);
    assert.equal(binding.message, `D1_ERROR: ${binding.cause}`);
    const exec = json(await d1('exec'), 503, 'D1 exec refused before dispatch');
    assert.equal(exec.cause, `Error in line 1: INSERT INTO ledger VALUES (3): ${binding.cause}`);
    assert.equal(exec.message, `D1_EXEC_ERROR: ${exec.cause}`);
    await eventually('the full mailbox refused all three SQL writes without dispatch', async () => {
      const after = await durableGeneration(cluster, databaseOwner);
      assert.equal(after.generation, before.generation);
      assert.equal(after.dispatchedCount, before.dispatchedCount);
      assert.equal(after.lifecycle.durableAdmission.overloaded, before.lifecycle.durableAdmission.overloaded + 3);
    });
  } finally {
    await unlink(gate);
    await Promise.allSettled([held, ...queued]);
  }
  assert.equal(json(await held, 200, 'held insert after release').success, true);
  for (const read of queued)
    assert.deepEqual(json(await read, 200, 'queued read after refusals').results, [{ value: 0 }]);
  assert.equal(json(await sql(insert), 200, 'HTTP SQL retry').success, true);
  assert.equal(json(await d1(), 200, 'D1 retry').success, true);
  assert.equal(json(await d1('exec'), 200, 'D1 exec retry').count, 1);
  assert.deepEqual(json(await sql(rows), 200, 'one row per retried insert').results,
    [0, 1, 2, 3].map(value => ({ value })));
  assert.equal((await durableGeneration(cluster, databaseOwner)).lifecycle.durableAdmission.admissionWalTimeouts, 0);
}

async function durableCopyReservationRefusal(cluster) {
  const [owner, ingress] = cluster.nodes;
  await waitForDurableMembership(cluster);
  // Both counter-fetch and counter-rpc register a Counter namespace.
  const tenant = await cluster.tenant('copy-reservation-refusal', { durableObjectNamespaces: 64 + 2 });
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 1]]));
  const [db] = databases.get(owner);
  const sql = sql => request(cluster.urls.apiserver, `${db.path}/query`, {
    method: 'POST', token: tenant.token, body: { sql }, timeout: 10000,
  });
  assert.equal(json(await sql('CREATE TABLE ledger(value INTEGER PRIMARY KEY)'), 200, 'create SQL ledger').success, true);
  await waitForWalPeers(cluster, owner);
  const marker = join(cluster.durableLifecycleGate, 'copy-reservation-refusal');
  const recordedRefusals = async () =>
    (await cluster.state(owner)).placement.observability.total['refusal|durableObject|OVERLOADED'] ?? 0;
  let refusal = 0;
  const refuseNext = async call => {
    const initial = await durableGeneration(cluster, owner);
    const before = await recordedRefusals();
    const request = String(++refusal);
    await writeFile(`${marker}-next`, request);
    await rename(`${marker}-next`, marker);
    // The child reads the bind mount inside the owner container.
    await eventually('the owner container sees the new refusal marker', async () => {
      const observed = await cluster.compose(['exec', '-T', owner, 'sh', '-c',
        'cat "$COWORKERD_DO_TEST_LIFECYCLE_DIR/copy-reservation-refusal"']);
      assert.equal(observed, request);
    });
    const reply = await call();
    assert.equal(await recordedRefusals(), before + 1,
      `the owner records one refusal for marker ${request} (received HTTP ${reply.status})`);
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', owner]);
    const copyMemory = logs.split('\n').filter(line => line.startsWith('[durable-admission] '))
      .map(line => JSON.parse(line.slice('[durable-admission] '.length)))
      .filter(row => row.resource === 'copy-memory');
    assert.equal(copyMemory.length, refusal, 'event preparation refusal reports the copy memory budget');
    await eventually('the refused event released its mailbox credit in the same process', async () => {
      const current = await durableGeneration(cluster, owner);
      assert.equal(current.generation, initial.generation);
      assert.equal(current.lifecycle.durableAdmission.overloaded, initial.lifecycle.durableAdmission.overloaded);
      assert.equal(current.lifecycle.durableAdmission.running, 0);
      assert.equal(current.lifecycle.durableAdmission.waiting, 0);
    });
    return reply;
  };

  const worker = `
    import { DurableObject } from 'cloudflare:workers';
    export class Counter extends DurableObject {
      attempts = 0;
      async count() { return (await this.ctx.storage.get('count')) ?? 0; }
      async write() {
        ++this.attempts;
        const count = 1 + await this.count();
        await this.ctx.storage.put('count', count);
        return { count, attempts: this.attempts };
      }
      async writeThenThrow() {
        await this.write();
        throw new Error('OVERLOADED: process admission budget is full');
      }
      async fetch(request) {
        if (request.method === 'POST') return Response.json(await this.write());
        return Response.json({ count: await this.count(), attempts: this.attempts });
      }
    }
    export default { async fetch(request, env) {
      const params = new URL(request.url).searchParams;
      const op = params.get('op');
      if (op === 'run' || op === 'exec') {
        try {
          return Response.json(op === 'run' ? await env.DB.prepare('INSERT INTO ledger VALUES (2)').run()
            : await env.DB.exec('INSERT INTO ledger VALUES (3)'));
        } catch (e) { return Response.json({ message: e.message, cause: e.cause?.message }, { status: 503 }); }
      }
      const stub = env.COUNTER.getByName(params.get('name'));
      if (op === 'read') return stub.fetch('http://counter/');
      if (op === 'fetch') return stub.fetch('http://counter/', { method: 'POST', body: '1' });
      try { return Response.json(op === 'throw' ? await stub.writeThenThrow() : await stub.write()); }
      catch (e) { return Response.json({ code: e.code, message: e.message }, { status: 503 }); }
    } };
  `;
  const wrangler = {
    durable_objects: { bindings: [{ name: 'COUNTER', class_name: 'Counter' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }],
    d1_databases: [{ binding: 'DB', database_name: db.name }],
  };
  const callWorker = (workerName, op, name = '') => workerCall(cluster, ingress, tenant,
    `${workerName}?${new URLSearchParams({ name, op })}`);
  await cluster.deploy(tenant, 'counter-fetch', worker, { wrangler });

  const rows = async () => json(await sql('SELECT value FROM ledger ORDER BY value'), 200, 'SQL ledger').results;
  const executedSql = async () => (await cluster.state(owner)).executions
    .filter(row => row.target.startsWith(`${tenant.name}/__databases@`) && row.dispatched === true).length;
  let offset = 0;
  const expected = [];
  const writes = [
    () => sql('INSERT INTO ledger VALUES (1)'),
    () => callWorker('counter-fetch', 'run'),
    () => callWorker('counter-fetch', 'exec'),
  ];
  const databaseCopyState = async () => (await durableGeneration(cluster, owner)).lifecycle.durableAdmission;
  const setIdleOffset = async value => {
    const next = join(cluster.durableLifecycleGate, 'idle-offset-next');
    await writeFile(next, String(value));
    await rename(next, join(cluster.durableLifecycleGate, 'idle-offset-ms'));
  };
  for (const [index, write] of writes.entries()) {
    // Observe preparation's root fully retired before opening the root whose
    // retirement we measure. A 1/1 snapshot alone cannot distinguish an old
    // root awaiting retirement from the new root opened by this read.
    offset += 180000;
    await setIdleOffset(offset);
    await eventually('the previous database root and copy are retired before warm-up', async () => {
      const state = await databaseCopyState();
      assert.equal(state.residentRoots, 0);
      assert.equal(state.homes, 0);
    });
    assert.deepEqual(await rows(), expected, 'prepare the confirmed ledger for the retirement test');
    const resident = await eventually('the current database root and copy are reported resident', async () => {
      const state = await databaseCopyState();
      assert.equal(state.residentRoots, 1);
      assert.equal(state.homes, 1);
      return state;
    });
    offset += 360000;
    await setIdleOffset(offset);
    await eventually('a new idle retirement releases the database root and its exclusive home', async () => {
      const state = await databaseCopyState();
      assert.equal(state.idleRetirements, resident.idleRetirements + 1);
      assert.equal(state.residentRoots, 0);
      assert.equal(state.homes, 0);
    });
    const before = await executedSql();
    const reply = json(await refuseNext(write), 503, `SQL caller ${index + 1} received refusal`);
    if (index === 0) {
      assertDurableCapacityRefusal(reply);
    } else {
      const reason = 'OVERLOADED: The durable process refused the call before it started. The operation did not execute and can be retried.';
      assert.equal(reply.cause, index === 1 ? reason : `Error in line 1: INSERT INTO ledger VALUES (3): ${reason}`);
      assert.equal(reply.message, `${index === 1 ? 'D1_ERROR' : 'D1_EXEC_ERROR'}: ${reply.cause}`);
    }
    assert.equal(await executedSql(), before, 'the refusal did not count as an executed SQL request');
    assert.deepEqual(await rows(), expected, 'the refused insert left the ledger unchanged');
    const retried = json(await write(), 200, `SQL caller ${index + 1} retries once`);
    if (index === 0) assert.equal(retried.success, true, retried.error);
    expected.push({ value: index + 1 });
    assert.deepEqual(await rows(), expected, 'one row per retried operation');
  }
  const before = await executedSql();
  const conflict = json(await writes[0](), 200, 'SQL handler attempts a duplicate insert');
  assert.equal(conflict.success, false);
  assert.match(conflict.error, /UNIQUE constraint failed/);
  assert.equal(conflict.retryable, undefined);
  assert.equal(await executedSql(), before + 1);
  assert.deepEqual(await rows(), expected);

  for (const op of ['fetch', 'rpc']) {
    // Each definition has its own cold copy. The stateless caller runs on a peer.
    const workerName = `counter-${op}`;
    if (op === 'rpc') await cluster.deploy(tenant, workerName, worker, { wrangler });
    const { namespaceId, shards } = await cluster.api(`${tenant.path}/workers/${workerName}/namespaces/Counter`, { token: tenant.token });
    const name = Array.from({ length: 64 }, (_, i) => `counter-${i}`).find(candidate => {
      const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(candidate).digest();
      return shardOwnerOrder(cluster.nodes, namespaceId, Number(id.readBigUInt64BE() % BigInt(shards)))[0] === owner;
    });
    assert.ok(name, `the ${op} target belongs to ${owner}`);
    const call = operation => callWorker(workerName, operation, name);
    const reply = json(await refuseNext(() => call(op)), 503, `${op} copy reservation refused`);
    if (op === 'rpc') {
      assert.equal(reply.code, 'OVERLOADED');
      assert.match(reply.message, /^OVERLOADED: /);
      assertDurableCapacityRefusal(JSON.parse(reply.message.slice('OVERLOADED: '.length)));
    } else assertDurableCapacityRefusal(reply);
    assert.deepEqual(json(await call('read'), 200, `${op} target after refusal`), { count: 0, attempts: 0 });
    assert.deepEqual(json(await call(op), 200, `${op} retry`), { count: 1, attempts: 1 });
    if (op === 'rpc') {
      const error = json(await call('throw'), 503, 'application exception after the second write');
      assert.equal(error.code, undefined);
      assert.equal(error.message, 'OVERLOADED: process admission budget is full');
      assert.deepEqual(json(await call('read'), 200, 'RPC target after the exception'), { count: 2, attempts: 2 });
    }
  }
}

async function durableSlowHolder(cluster) {
  await waitForDurableMembership(cluster);
  const tenant = await takeoverWriter(cluster, 'slow-holder-test');
  const namespace = () => cluster.api(`${tenant.path}/workers/object/namespaces/Record`, { token: tenant.token });
  const response = await workerCall(cluster, cluster.nodes[0], tenant, 'object', { method: 'POST', body: 19 });
  assert.equal(json(response, 200, 'confirmed value'), 19);
  const { namespaceId, owners: [original] } = await namespace();
  assert.ok(original && !original.released);
  const peers = await waitForWalPeers(cluster, original.nodeId);
  const [successor, slow] = shardOwnerOrder(peers, namespaceId, original.shard);
  const before = await cluster.state(slow);
  const gate = join(cluster.recoveryRelayGate, slow);
  const read = () => workerCall(cluster, successor, tenant, 'object');
  const waiting = async () => {
    const { durableLog } = await cluster.state(successor);
    return durableLog.data.waiting.find(row => row.namespaceId === namespaceId && row.shard === original.shard);
  };
  const refused = async () => {
    assert.equal(json(await read(), 503, 'a live partner still owes finish').code, 'DO_SHARD_WAITING');
  };

  // P=2, Q=1. The successor can finish its own copy. The other partner
  // must also answer, even if the confirmed value is already in the bucket.
  await writeFile(gate, '');
  try {
    await cluster.compose(['kill', '-s', 'SIGKILL', original.nodeId]);
    const pending = await eventually('the successor is missing only the live partner', async () => {
      const entry = await waiting();
      assert.ok(entry && BigInt(entry.candidateTerm) > BigInt(original.epoch));
      assert.equal(entry.lastOpenTerm, String(original.epoch));
      assert.equal(entry.requiredAnswers, 2);
      assert.equal(entry.receivedAnswers, 1);
      assert.deepEqual(entry.missingPartners, [slow]);
      return entry;
    });
    await refused();
    // Hold replies for a full membership loss window beyond the first
    // timed-out round. The partner still renews its lease in the bucket.
    const { ttlSeconds, livenessGraceMs } = cluster.membership;
    await delay(ttlSeconds * 1000 + livenessGraceMs);
    await refused();
    assert.deepEqual(await waiting(), pending);
    const after = await cluster.state(slow);
    assert.equal(after.durableLog.nodeEpoch, before.durableLog.nodeEpoch);
    assert.equal(after.membership.selfExpired, false);
    assert.equal(after.membership.leaseFences, before.membership.leaseFences);
    await unlink(gate);
    await eventually('the same candidate opens and serves the confirmed value after finish', async () => {
      assert.deepEqual(json(await read(), 200, 'confirmed value after finish'), [19]);
      const owner = (await namespace()).owners.find(row => row.shard === original.shard);
      assert.equal(owner.nodeId, successor);
      assert.equal(String(owner.epoch), pending.candidateTerm);
      assert.equal(owner.released, false);
      assert.equal(await waiting(), undefined);
    });
  } finally {
    await unlink(gate).catch(error => { if (error.code !== 'ENOENT') throw error; });
  }
}

async function durableThreadedFence(cluster) {
  const tenant = await takeoverWriter(cluster, 'fenced-durable-test');
  const [first] = cluster.nodes;
  const namespace = () => cluster.api(`${tenant.path}/workers/object/namespaces/Record`, { token: tenant.token });
  await eventually('the object serves a confirmed write', async () => {
    assert.equal(json(await workerCall(cluster, first, tenant, 'object', { method: 'POST', body: 1 }),
      200, 'baseline write'), 1);
  });
  const { namespaceId, owners: [old] } = await namespace();
  assert.ok(old && cluster.nodes.includes(old.nodeId));
  const peers = await waitForWalPeers(cluster, old.nodeId);
  assert.equal(peers.length, 2);
  const [ingress] = peers;
  const child = await durableGeneration(cluster, old.nodeId);
  assert.equal(child.lifecycle?.durableServer, 'threaded');
  const { durableLog: before } = await cluster.state(old.nodeId);
  assert.equal(before.confirm.unconfirmed, 0);
  assert.deepEqual(before.data.pending, []);
  const gate = join(cluster.peerAckGate, 'hold');
  await writeFile(gate, '');
  const sentAt = performance.now();
  const staleWrite = workerCall(cluster, ingress, tenant, 'object', { method: 'POST', body: 2, timeout: 30000 })
    .catch(error => ({ error }));
  let paused = false;
  let recovery;
  try {
    await eventually('the old generation has a write waiting on two peers', async () => {
      const states = await Promise.all(peers.map(peer => cluster.state(peer)));
      assert.ok(states.every(state => state.durableLog.peers.heldAcksForTest > 0));
      const { durableLog } = await cluster.state(old.nodeId);
      assert.equal(durableLog.log.records, before.log.records + 1);
      assert.equal(durableLog.confirm.unconfirmed, 1);
      // This write did not shrink the database. It still counts until a
      // partner confirms it, under exactly the OPEN that served the write.
      assert.deepEqual(durableLog.data.pending, [{
        namespaceId, shard: old.shard, openTerm: String(old.epoch),
        databases: '1', heldBytes: '0',
      }]);
    }, { timeout: 3000, interval: 25 });
    await cluster.compose(['pause', old.nodeId]);
    paused = true;
    recovery = eventually('the survivor can read after acquiring the shard', async () =>
      json(await workerCall(cluster, ingress, tenant, 'object', { timeout: 10000 }), 200, 'fenced takeover read'),
    { timeout: 45000, interval: 100 }).catch(error => ({ error }));
    await eventually('a different node acquires a higher epoch while the old child stays frozen', async () => {
      const { owners } = await namespace();
      const owner = owners.find(entry => entry.shard === old.shard);
      assert.ok(owner && peers.includes(owner.nodeId) && BigInt(owner.epoch) > BigInt(old.epoch));
    }, { timeout: 20000, interval: 100 });
    assert.ok(performance.now() - sentAt < cluster.confirmTimeoutMs - 1000,
      'the old write has time left on its confirmation deadline when the new epoch is known');
  } finally {
    await unlink(gate);
    if (paused) await cluster.compose(['unpause', old.nodeId]);
  }
  const result = await staleWrite;
  assert.ok(result.error || result.status >= 400, 'a write from the fenced generation never returned success');
  await eventually('the old owner fenced the term and dropped the shard', async () => {
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', old.nodeId]);
    const prefix = '[do-log] ';
    const events = logs.split('\n').filter(line => line.startsWith(prefix))
      .map(line => JSON.parse(line.slice(prefix.length)));
    const fence = events.find(row => row.event === 'owner-fenced' && row.namespaceId === namespaceId &&
      row.shard === old.shard && BigInt(row.throughShardEpoch) >= BigInt(old.epoch));
    assert.ok(fence, `no fence for shard ${old.shard} epoch ${old.epoch} on ${old.nodeId}`);
    const { durableShards } = await cluster.state(old.nodeId);
    const held = durableShards.held.namespaces[namespaceId]?.shards ?? [];
    assert.ok(!held.some(row => row.shard === old.shard && BigInt(row.epoch) <= BigInt(old.epoch)),
      'the fenced shard is no longer held under the old term');
  });
  const saved = await recovery;
  if (saved.error) throw saved.error;
  // Both partners had flushed the second write. Finishing the old term
  // publishes it even though that owner could no longer return success.
  assert.deepEqual(saved, [1, 2], 'the successor keeps the confirmed write and the flushed tail');
}

// A scheduler-only test cannot tell whether the kernel accepted the
// eighth descriptor. Leave the original time in place until v2 succeeds.
export async function threadedAlarmRetry(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('alarm-retry');
  const deploy = version => cluster.deploy(tenant, 'alarms', `
    import { DurableObject } from 'cloudflare:workers';
    export class Alarm extends DurableObject {
      async fetch(request) {
        if (request.method === 'POST') await this.ctx.storage.setAlarm(Date.now() + 100);
        return Response.json({
          at: await this.ctx.storage.getAlarm(),
          result: await this.ctx.storage.get('result') ?? null,
        });
      }
      async alarm({ retryCount, isRetry }) {
        if (${version === 'v1'}) throw new Error('failed before setting a new time');
        await this.ctx.storage.put('result', { retryCount, isRetry });
      }
    }
    export default { fetch(request, env) {
      return env.ALARMS.getByName('unchanged').fetch(request);
    } };
  `, { version, wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Alarm'] }],
    durable_objects: { bindings: [{ name: 'ALARMS', class_name: 'Alarm' }] } } });
  const call = async method => json(await workerCall(cluster, node, tenant, 'alarms', { method }), 200, method);
  const stats = async () => (await cluster.state(node)).durableLog.alarms;
  await deploy('v1');
  const { at } = await call('POST');
  assert.ok(Number.isSafeInteger(at) && at > 0);
  await eventually('the throwing handler failed at least eight times', async () => {
    const state = await stats();
    assert.ok(state.failed >= 8, JSON.stringify(state));
    assert.equal(state.extendedRetry, 1);
    assert.equal(state.scheduled, 1);
    assert.deepEqual(state.next, []);
  });
  assert.deepEqual(await call('GET'), { at, result: null });
  await deploy('v2');
  await eventually('the repaired handler runs without a new setAlarm', async () => {
    assert.deepEqual(await call('GET'), { at: null, result: { retryCount: 6, isRetry: true } });
    const state = await stats();
    assert.equal(state.extendedRetry, 0);
    assert.equal(state.scheduled, 0);
  }, { timeout: 45000 });
}

async function threadedAlarmTakeover(cluster) {
  const tenant = await cluster.tenant('threaded-alarm-fence');
  const [entry] = cluster.nodes;
  const namespace = () => cluster.api(`${tenant.path}/workers/alarms/namespaces/Alarm`,
    { token: tenant.token });
  const deploy = (version, brokenConstructor = '') => cluster.deploy(tenant, 'alarms', `
    import { DurableObject } from 'cloudflare:workers';
    export class Alarm extends DurableObject {
      constructor(ctx, env) {
        super(ctx, env);
        if (ctx.id.toString() === ${JSON.stringify(brokenConstructor)}) {
          throw new Error('alarm actor constructor failed');
        }
      }
      async fetch(request) {
        if (request.method === 'POST') {
          const at = await request.json();
          const flags = new URL(request.url).searchParams;
          if (flags.has('stop')) await this.ctx.storage.put('stop', true);
          if (flags.has('defer-to-v2')) await this.ctx.storage.put('defer-to-v2', true);
          await this.ctx.storage.setAlarm(at);
          return Response.json(at);
        }
        if (request.method === 'DELETE') {
          await this.ctx.storage.deleteAlarm();
          return Response.json(await this.ctx.storage.getAlarm());
        }
        return Response.json({
          at: await this.ctx.storage.getAlarm(),
          fired: (await this.ctx.storage.get('fired')) ?? 0,
        });
      }
      async alarm() {
        // Keep the constructor alarm pending while this node still serves v1.
        if (${version === 'v1'} && await this.ctx.storage.get('defer-to-v2')) {
          await this.ctx.storage.setAlarm(Date.now() + 1000);
          return;
        }
        if (await this.ctx.storage.get('stop')) this.ctx.abort('stop this alarm', { retryAlarm: false });
        await this.ctx.storage.put('fired', ((await this.ctx.storage.get('fired')) ?? 0) + 1);
      }
    }
    export default { fetch(request, env) {
      const name = new URL(request.url).searchParams.get('object');
      return env.ALARMS.getByName(name).fetch(request);
    } };
  `, { version, wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Alarm'] }],
    durable_objects: { bindings: [{ name: 'ALARMS', class_name: 'Alarm' }] } } });
  await deploy('v1');
  const { namespaceId, shards } = await namespace();
  const idOf = name => createHash('sha256').update(Buffer.from(namespaceId, 'hex'))
    .update('name').update(name).digest('hex');
  const shardOf = name => {
    const id = idOf(name);
    return Number(BigInt(`0x${id.slice(0, 16)}`) % BigInt(shards));
  };
  const confirmed = 'confirmed';
  const shard = shardOf(confirmed);
  const sameShard = label => {
    for (let i = 0; i < shards * 16; ++i) {
      const name = `${label}-${i}`;
      if (shardOf(name) === shard) return name;
    }
    assert.fail(`no ${label} object maps to shard ${shard}`);
  };
  const unconfirmed = sameShard('unconfirmed');
  const untouched = sameShard('untouched');
  const rescheduled = sameShard('rescheduled');
  const ownerOfShard = async () => (await namespace()).owners.find(owner => owner.shard === shard && !owner.released);
  const call = (node, object, options) => workerCall(cluster, node, tenant, `alarms?object=${object}`, options);
  const alarmEvents = async (object, ...nodes) => {
    const logs = await cluster.compose(['logs', '--no-color', ...nodes]);
    const prefix = '[do-log] ';
    return logs.split('\n').filter(line => line.includes(prefix)).map(line => JSON.parse(line.split(prefix)[1]))
      .filter(row => row.namespaceId === namespaceId && row.objectId === idOf(object).slice(0, 12) &&
        row.event.startsWith('alarm-'));
  };

  // Both behaviors are exercised while the three nodes can still confirm writes normally.
  const constructorFailure = 'constructor-failure';
  const noRetry = 'no-retry';
  const reviewAt = Date.now() + 12000;
  await eventually('schedule the two reviewed alarm outcomes', async () => {
    const set = { method: 'POST', body: reviewAt };
    assert.equal(json(await call(entry, constructorFailure + '&defer-to-v2', set), 200, 'constructor schedule'), reviewAt);
    assert.equal(json(await call(entry, noRetry + '&stop', set), 200, 'nonretrying schedule'), reviewAt);
  });
  await deploy('v2', idOf(constructorFailure));
  await eventually('abort without retry clears the schedule and constructor failures are counted', async () => {
    const stopped = await alarmEvents(noRetry);
    assert.equal(stopped.filter(row => row.event === 'alarm-no-retry').length, 1);
    assert.deepEqual(json(await call(entry, noRetry), 200, 'nonretrying alarm after clear'), { at: null, fired: 0 });
    const failed = (await alarmEvents(constructorFailure)).filter(row => row.event === 'alarm-failed');
    assert.deepEqual(failed.slice(0, 2).map(row => row.retries), [1, 2]);
    assert.ok(failed[0].afterMs >= 1750 && failed[0].afterMs < 2250);
    assert.ok(failed[1].afterMs >= 3500 && failed[1].afterMs < 4500);
  }, { timeout: 45000, interval: 500 });

  const at = Date.now() + 65000;
  await eventually('all four schedules are confirmed under the same shard owner', async () => {
    for (const object of [confirmed, unconfirmed, rescheduled, untouched]) {
      assert.equal(json(await call(entry, object, { method: 'POST', body: at }), 200, object), at);
    }
  });
  const original = await ownerOfShard();
  assert.ok(original && cluster.nodes.includes(original.nodeId));
  const peers = cluster.nodes.filter(node => node !== original.nodeId);
  const [survivor] = peers;
  const clear = { method: 'DELETE', timeout: 30000 };
  assert.equal(json(await call(entry, confirmed, clear), 200, 'confirmed clear'), null);
  const gate = join(cluster.peerAckGate, 'hold');
  await writeFile(gate, '');
  const sentAt = performance.now();
  const pending = call(survivor, unconfirmed, clear).catch(error => ({ error }));
  let paused = false;
  let recovery;
  try {
    await eventually('the old owner has started a clear that cannot be confirmed', async () => {
      const states = await Promise.all(peers.map(node => cluster.state(node)));
      assert.ok(states.every(state => state.durableLog.peers.heldAcksForTest > 0));
      assert.equal((await cluster.state(original.nodeId)).durableLog.confirm.unconfirmed, 1);
    }, { timeout: 3000, interval: 25 });
    await cluster.compose(['pause', original.nodeId]);
    paused = true;
    recovery = eventually('the new owner reopens the confirmed clear', async () =>
      json(await call(survivor, confirmed, { timeout: 10000 }), 200, 'fenced alarm takeover'),
    { timeout: 45000, interval: 100 }).catch(error => ({ error }));
    await eventually('a survivor acquires the alarm shard at a higher epoch while the old owner is frozen', async () => {
      const owner = await ownerOfShard();
      assert.ok(owner && peers.includes(owner.nodeId) && BigInt(owner.epoch) > BigInt(original.epoch));
    }, { timeout: 20000, interval: 100 });
    assert.ok(performance.now() - sentAt < cluster.confirmTimeoutMs - 1000,
      'the old clear still has time on its confirmation deadline when the new epoch is known');
  } finally {
    await unlink(gate);
    if (paused) await cluster.compose(['unpause', original.nodeId]);
  }
  const result = await pending;
  assert.ok(result.error || result.status >= 400, 'the fenced clear never returns success');
  const saved = await recovery;
  if (saved.error) throw saved.error;
  assert.deepEqual(saved, { at: null, fired: 0 }, 'the previously confirmed clear survives recovery');
  const newTime = at + 120000;
  await eventually('the successor replaces the inherited schedule', async () => {
    assert.equal(json(await call(survivor, rescheduled, { method: 'POST', body: newTime, timeout: 10000 }),
      200, 'replace the inherited schedule'), newTime);
  });
  assert.ok(Date.now() < at, 'the successor replaces the alarm before its former due time');
  // The partners flushed the clear before the old owner lost the shard.
  // Finish publishes their records even when the client never got success.
  assert.deepEqual(json(await call(survivor, unconfirmed), 200, 'clear with replies held'),
    { at: null, fired: 0 });
  // Leave this object cold until the successor actually delivers its alarm.
  const untilDue = Math.max(0, at - Date.now());
  await delay(untilDue);
  await eventually('the successor fires only the untouched alarm', async () => {
    assert.equal((await alarmEvents(untouched, ...peers)).filter(row => row.event === 'alarm-fired').length, 1);
    assert.deepEqual(json(await call(survivor, untouched), 200, 'untouched schedule'),
      { at: null, fired: 1 });
    assert.deepEqual(json(await call(survivor, unconfirmed), 200, 'clear after the old due time'),
      { at: null, fired: 0 });
    assert.deepEqual(json(await call(survivor, confirmed), 200, 'confirmed clear recovery'),
      { at: null, fired: 0 });
    assert.deepEqual(json(await call(survivor, rescheduled), 200, 'superseded alarm hint'),
      { at: newTime, fired: 0 }, 'the previous due time cannot fire the replacement schedule');
  }, { timeout: 85000 - untilDue, interval: 250 });
  const previouslyConfirmed = (await alarmEvents(confirmed, ...peers)).length;
  assert.ok(Date.now() >= at, 'observe across the previous scheduled time');
  await delay(2500);
  assert.equal((await alarmEvents(confirmed, ...peers)).length, previouslyConfirmed,
    'the successor stops dispatching for the confirmed clear');
  assert.deepEqual(json(await call(survivor, untouched), 200, 'the untouched alarm fired exactly once'),
    { at: null, fired: 1 });
  assert.deepEqual(json(await call(survivor, rescheduled), 200, 'replacement after previous due time'),
    { at: newTime, fired: 0 });
}

async function durableGeneration(cluster, node) {
  const { processes } = await cluster.state(node);
  const durable = processes.entries.filter(entry => entry.processClass === 'durable');
  assert.equal(durable.length, 1, `${node} must have one durable slot`);
  assert.equal(durable[0].state, 'ready', `${node}'s durable slot is ready`);
  return durable[0];
}

async function rotationRequest(cluster, node, slot) {
  const { requests: [rotation] } = json(await request(cluster.urls[node], `/__coworkerd/rotate?process=${slot}`, {
    method: 'POST', token: cluster.management,
  }), 200, 'durable rotation request');
  return rotation.requestId;
}

async function rotationStatus(cluster, node, requestId) {
  return json(await request(cluster.urls[node], `/__coworkerd/rotation?requests=${requestId}`, {
    token: cluster.management,
  }), 200, 'durable rotation status');
}

async function waitForDurableRotation(cluster, node, before, requestId, drainOutcome) {
  await eventually(`durable generation ${before.generation} rotates after ${drainOutcome}`, async () => {
    const { requests: [status], records: [record] } =
      await rotationStatus(cluster, node, requestId);
    if (['queued', 'active'].includes(status.status)) notReady(status.status);
    assert.equal(status.status, 'completed');
    assert.equal(record.oldGeneration, before.generation);
    assert.equal(record.drainOutcome, drainOutcome);
    const after = await durableGeneration(cluster, node);
    assert.ok(after.generation > before.generation && after.pid !== before.pid);
  }, { timeout: 45000 });
}

async function durableUnconfirmedClose(cluster) {
  const [owner, ...peers] = cluster.nodes;
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('unconfirmed-close');
  await cluster.deploy(tenant, 'record', `
    import { DurableObject } from 'cloudflare:workers';
    export class Record extends DurableObject {
      async fetch(request) {
        if (request.method === 'POST') {
          const value = await request.json();
          await this.ctx.storage.put('value', value);
          return Response.json(value);
        }
        return Response.json(await this.ctx.storage.get('value') ?? null);
      }
    }
    export default { async fetch(request, env) {
      const url = new URL(request.url);
      if (url.searchParams.has('upload')) return new Response(await request.text());
      return env.RECORDS.getByName(url.searchParams.get('object')).fetch(request);
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Record' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Record'] }],
  } });
  const namespace = () => cluster.api(`${tenant.path}/workers/record/namespaces/Record`, { token: tenant.token });
  const { namespaceId, shards } = await namespace();
  const path = `/${tenant.name}/record`;
  let target;
  for (let i = 0; i < 32 && !target; ++i) {
    const name = `object-${i}`;
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest('hex');
    const shard = Number(BigInt(`0x${id.slice(0, 16)}`) % BigInt(shards));
    const candidate = `${path}?object=${name}`;
    await eventually('the candidate Durable Object opens', async () => {
      const reply = await request(cluster.urls[owner], candidate);
      assert.equal(durableAnswer(reply, 'initial read', ['DO_SHARD_WAITING', 'DO_RECOVERING']), null);
    });
    if ((await namespace()).owners.some(row => row.shard === shard && row.nodeId === owner && !row.released)) {
      target = candidate;
    }
  }
  assert.ok(target, 'the threaded node owns a candidate object');
  assert.equal(json(await request(cluster.urls[owner], target, { method: 'POST', body: 'warm' }),
    200, 'open the peer confirmation streams'), 'warm');
  await waitForWalPeers(cluster, owner);
  const report = generation => writeFile(join(cluster.durableLifecycleGate,
    `unconfirmed-close-${generation.processId}-${generation.generation}`), '');
  const rotation = async () => (await cluster.state(owner)).processes.rotation;
  const old = await durableGeneration(cluster, owner);
  assert.equal(old.lifecycle.durableAdmission.unconfirmedCloseIdentities, 0);
  const confirmed = 'confirmed during recovery drain';
  let reportedAt;
  assert.equal(await heldPeerWrite(cluster, peers, cluster.urls[owner] + target, confirmed, async () => {
    reportedAt = performance.now();
    await report(old);
    await eventually('the close report drains the old generation while peer acknowledgements are held', async () => {
      const { inProgress } = await rotation();
      if (!inProgress) notReady('close report has not reached the rotation queue');
      assert.equal(inProgress.reason, 'unconfirmed-close');
      assert.equal(inProgress.oldGeneration, old.generation);
      assert.equal(inProgress.phase, 'draining');
      assert.ok(inProgress.inFlightAtSwitch > 0);
      assert.equal(inProgress.oldExitedAtUnixMs, 0);
      assert.equal(inProgress.newGeneration, 0);
    }, { timeout: 2500, interval: 25 });
    const refusal = json(await request(cluster.urls[owner], target), 503, 'read during close recovery');
    assert.equal(refusal.code, 'DO_UNAVAILABLE');
    assert.equal(refusal.dispatched, false);
    assert.equal(refusal.retryable, true);
  }), false, 'the old generation waits for write confirmation before it exits');

  const recovered = await eventually('the reported generation exits and its successor reads the confirmed write', async () => {
    const { recent } = await rotation();
    const record = recent.find(row => row.reason === 'unconfirmed-close');
    if (!record) notReady('waiting for the close rotation record');
    assert.equal(record.outcome, 'completed');
    assert.equal(record.oldGeneration, old.generation);
    assert.ok(record.queuedMs >= 0);
    assert.equal(record.drainOutcome, 'drained');
    assert.equal(record.sigkill, false);
    assert.ok(record.terminatedAtUnixMs > 0 && record.oldExitedAtUnixMs >= record.terminatedAtUnixMs);
    const successor = await durableGeneration(cluster, owner);
    assert.equal(successor.generation, old.generation + 1);
    assert.equal(successor.generation, record.newGeneration);
    assert.equal(successor.pid, record.newPid);
    assert.ok(successor.spawnedAtUnixMs >= record.oldExitedAtUnixMs);
    const reply = await request(cluster.urls[owner], target);
    assert.equal(durableAnswer(reply, `confirmed value on ${owner} after exit`, ['DO_RECOVERING', 'DO_UNAVAILABLE']), confirmed);
    return { record, successor, reportToReadMs: Math.round(performance.now() - reportedAt) };
  }, { interval: 25 });
  const { record, successor, reportToReadMs } = recovered;
  console.log(`Unconfirmed close recovery ${JSON.stringify({
    reportToReadMs, queuedMs: record.queuedMs, drainMs: record.drainMs, closeMs: record.closeMs,
    exitToReadyMs: record.readyAtUnixMs - record.oldExitedAtUnixMs,
  })}`);
  assert.equal((await rotation()).requestedByReason['unconfirmed-close'], 1);

  // Keep a separate rotation active until the next reported generation has exited on its own.
  const ordinary = (await cluster.state(owner)).processes.entries.find(row => row.processClass === 'ordinary');
  let upload;
  const held = fetch(`${cluster.urls[owner]}${path}?upload`, {
    method: 'POST', duplex: 'half', signal: AbortSignal.timeout(15000),
    body: new ReadableStream({
      start(controller) {
        upload = controller;
        upload.enqueue(new TextEncoder().encode('held'));
      },
      cancel() { upload = undefined; },
    }),
  }).catch(error => ({ error }));
  let queued;
  let replacement;
  let heldResponse;
  try {
    await eventually('the ordinary generation holds the upload', async () => {
      const entry = (await cluster.state(owner)).processes.entries.find(row => row.processId === ordinary.processId);
      if (entry.inFlight === 0) notReady('upload has not started');
      assert.ok(entry.inFlight > 0);
    });
    const blocker = await rotationRequest(cluster, owner, ordinary.processId);
    await eventually('the upload holds the ordinary rotation in drain', async () => {
      const { records: [current] } = await rotationStatus(cluster, owner, blocker);
      assert.equal(current?.phase, 'draining');
    });
    await report(successor);
    queued = await eventually('the second report queues against the still-live generation', async () => {
      const { queue } = await rotation();
      const rows = queue.filter(row => row.reason === 'unconfirmed-close');
      if (rows.length === 0) notReady('second close report has not arrived');
      assert.equal(rows.length, 1);
      assert.equal(rows[0].requestIds.length, 1);
      return rows[0].requestIds[0];
    }, { interval: 25 });
    await cluster.compose(['exec', '-T', owner, 'sh', '-c', 'kill -TERM "$1"', 'sh', String(successor.pid)]);
    replacement = await eventually('the regular reaper replaces the generation while its report is queued', async () => {
      const generation = await durableGeneration(cluster, owner);
      if (generation.generation === successor.generation) notReady('reaper has not replaced the child');
      assert.equal(generation.generation, successor.generation + 1);
      const row = (await rotation()).queue.find(row => row.requestIds.includes(queued));
      assert.deepEqual(row?.requestIds, [queued]);
      return generation;
    }, { interval: 25 });
  } finally {
    upload?.close();
    heldResponse = await held;
  }
  if (heldResponse.error) throw heldResponse.error;
  assert.equal(heldResponse.status, 200);
  assert.equal(await heldResponse.text(), 'held');
  await eventually('the stale report is skipped without retiring the ready successor', async () => {
    const { requests: [status] } = await rotationStatus(cluster, owner, queued);
    if (['queued', 'active'].includes(status.status)) notReady(status.status);
    assert.equal(status.status, 'skipped');
  }, { interval: 25 });
  assert.equal((await durableGeneration(cluster, owner)).pid, replacement.pid);
  assert.equal(json(await request(cluster.urls[owner], target), 200, 'confirmed value after a stale report'), confirmed);
  assert.equal((await rotation()).requestedByReason['unconfirmed-close'], 2);
}

async function durableRotationRecovery(cluster) {
  const [threaded, ingress, other] = cluster.nodes;
  const peers = [ingress, other];
  const tenant = await cluster.tenant('durable-rotation-test');
  const worker = `
    import { DurableObject } from 'cloudflare:workers';
    export class Record extends DurableObject {
      write(value) {
        void this.ctx.storage.put('value', value);
        return value;
      }
      async fetch(request) {
        const path = new URL(request.url).pathname;
        if (path.endsWith('/checkpoint')) {
          const payload = await request.json();
          await this.ctx.storage.put('blob', payload);
          return Response.json(payload.length);
        }
        if (path.endsWith('/alarm')) {
          const at = await request.json();
          await this.ctx.storage.put('fired', false);
          await this.ctx.storage.setAlarm(at);
          return Response.json(at);
        }
        if (path.endsWith('/clone-facet')) {
          try {
            this.ctx.facets.clone('source', 'destination');
            return Response.json({ cloned: true });
          } catch (error) {
            return Response.json({ error: String(error) });
          }
        }
        if (request.method === 'POST') return Response.json(this.write(await request.json()));
        const value = await this.ctx.storage.get('value');
        const fired = await this.ctx.storage.get('fired');
        return Response.json({ id: this.ctx.id.toString(), value: value ?? null, fired: fired ?? false });
      }
      async alarm() { await this.ctx.storage.put('fired', true); }
    }
    export default {
      async fetch(request, env) {
        const url = new URL(request.url);
        const record = env.RECORDS.getByName(url.searchParams.get('object'));
        if (url.pathname.endsWith('/rpc')) return Response.json(await record.write(await request.json()));
        return record.fetch(request);
      },
    };
  `;
  const wrangler = {
    durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Record' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Record'] }],
  };
  for (const name of ['writer', 'reader']) await cluster.deploy(tenant, name, worker, { wrangler });
  const send = await directTrial(cluster, threaded, tenant, 'writer');
  const trial = json(await send(), 200, 'trial load on a threaded node');
  assert.equal(trial.ok, true, trial.message);
  assert.equal(trial.dispatched, true);
  assert.match(trial.processId, /^q\d+$/);
  const findObject = async name => {
    const namespace = () => cluster.api(`${tenant.path}/workers/${name}/namespaces/Record`, { token: tenant.token });
    const { namespaceId, shards } = await namespace();
    for (let i = 0; i < 32; ++i) {
      const object = `object-${i}`;
      const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(object).digest('hex');
      const shard = Number(BigInt(`0x${id.slice(0, 16)}`) % BigInt(shards));
      const path = action => `/${tenant.name}/${name}${action}?object=${object}`;
      const read = async (node = ingress, waitingFor = []) =>
        durableAnswer(await request(cluster.urls[node], path(''), { timeout: 35000 }), `${name} read via ${node}`, waitingFor);
      const owner = async () => (await namespace()).owners.find(entry => entry.shard === shard && !entry.released);
      const opened = await eventually(`${name} candidate serves on its owner`, () =>
        read(ingress, ['DO_SHARD_WAITING', 'DO_RECOVERING']));
      assert.equal(opened.id, id);
      if ((await owner())?.nodeId === threaded) return { id, namespaceId, path, read, owner };
    }
    assert.fail(`no ${name} candidate acquired on the threaded node`);
  };
  const target = await findObject('writer');
  const neighbor = await findObject('reader');
  const write = async (suffix, value, node = ingress) => json(await request(cluster.urls[node], target.path(suffix), {
    method: 'POST', body: value,
  }), 200, 'durable write');
  assert.equal(await write('', 'warm'), 'warm');
  assert.match((await write('/clone-facet', null)).error, /NOT_SUPPORTED/);
  const first = await eventually('separate definitions occupy two homes in the same threaded generation', async () => {
    const generation = await durableGeneration(cluster, threaded);
    assert.equal(generation.lifecycle?.durableServer, 'threaded');
    assert.ok(generation.lifecycle.durableAdmission.homes >= 2);
    assert.ok(generation.lifecycle.durableAdmission.residentRoots >= 2);
    return generation;
  });
  const early = [];
  for (const [suffix, value] of [['', 'threaded-http'], ['/rpc', 'threaded-rpc']]) {
    if (await heldPeerWrite(cluster, peers, cluster.urls[ingress] + target.path(suffix), value, async () => {
      assert.equal((await neighbor.read()).id, neighbor.id);
      assert.equal((await durableGeneration(cluster, threaded)).pid, first.pid);
    })) early.push(value);
  }
  assert.deepEqual(early, [], 'threaded responses escaped while both peers held acknowledgements');
  assert.equal((await target.read()).value, 'threaded-rpc');
  assert.equal(await write('/checkpoint', 'x'.repeat(65536)), 65536);
  const io = await eventually('the threaded SQLite open and checkpoint are measured', async () => {
    const { durableLog } = await cluster.state(threaded);
    const io = durableLog.threadedHomeIo;
    assert.ok(io.openSamples > 0 && io.maxOpenNs > 0);
    assert.ok(io.checkpointSamples > 0 && io.maxCheckpointNs > 0 && io.maxCheckpointWalBytes >= 65536);
    return io;
  });
  console.log(`Threaded home I/O for the isolated workload ${JSON.stringify(io)}`);
  let rotation;
  const confirmed = 'committed-during-drain';
  assert.equal(await heldPeerWrite(cluster, peers, cluster.urls[ingress] + target.path(''), confirmed, async () => {
    rotation = await rotationRequest(cluster, threaded, first.processId);
    await eventually('rotation waits in its drain phase while the write is unconfirmed', async () => {
      const { requests: [status], records: [record] } = await rotationStatus(cluster, threaded, rotation);
      assert.equal(status.status, 'active');
      assert.equal(record.phase, 'draining');
    }, { timeout: 1500, interval: 25 });
  }), false);
  await waitForDurableRotation(cluster, threaded, first, rotation, 'drained');
  assert.equal((await target.read()).value, confirmed, 'clean child rotation reopens the value committed during drain');

  const beforeLoss = await durableGeneration(cluster, threaded);
  const loss = join(cluster.peerAckGate, `loss-${threaded}`);
  const channelId = `${beforeLoss.processId}-${beforeLoss.generation}`;
  await writeFile(loss, channelId);
  try {
    await eventually('the daemon cuts the WAL socket of the live child', async () => {
      const logs = await cluster.compose(['logs', '--no-color', '--tail', '120', threaded]);
      if (!logs.split('\n').some(line => line.includes('"event":"channel-cut-for-test"') &&
          line.endsWith(`"processId":"${channelId}","pid":${beforeLoss.pid}}`))) notReady('no channel cut recorded');
    });
  } finally {
    await unlink(loss);
  }
  await eventually('channel loss recovery reopens the confirmed value after replacing the child', async () => {
    const saved = await target.read(ingress, ['DO_RECOVERING', 'DO_UNAVAILABLE']);
    assert.equal(saved.value, confirmed);
    const afterLoss = await durableGeneration(cluster, threaded);
    if (afterLoss.generation === beforeLoss.generation) notReady('waiting for child replacement');
    assert.ok(afterLoss.generation > beforeLoss.generation && afterLoss.pid !== beforeLoss.pid);
  }, { timeout: 45000 });

  const stalled = await durableGeneration(cluster, threaded);
  await cluster.compose(['exec', '-T', threaded, '/bin/sh', '-c', 'kill -STOP "$1"', 'sh', String(stalled.pid)]);
  const stalledRotation = await rotationRequest(cluster, threaded, stalled.processId);
  await waitForDurableRotation(cluster, threaded, stalled, stalledRotation, 'timeout');
  assert.equal((await target.read()).value, confirmed, 'unresponsive generation exits before the image reopens');

  const localAlarm = Date.now() + 500;
  assert.equal(await write('/alarm', localAlarm), localAlarm);
  await eventually('the threaded owner delivers a due alarm', async () => {
    const saved = await target.read();
    assert.equal(saved.value, confirmed);
    if (saved.fired === false) notReady('local alarm pending');
    assert.equal(saved.fired, true);
    assert.equal((await target.owner()).nodeId, threaded);
  });

  const at = Date.now() + 25000;
  assert.equal(await write('/alarm', at), at);
  assert.equal((await target.read()).fired, false, 'the replacement alarm is still pending');
  const startingOwner = await target.owner();
  await cluster.compose(['stop', '--timeout', '45', threaded], { timeout: 70000 });
  const drained = await cluster.compose(['ps', '-a', '-q', threaded]);
  assert.equal(await cluster.command('docker', ['inspect', '--format', '{{.State.ExitCode}}', drained]), '0',
    'the threaded node completed its drain before Compose stopped it');
  const successor = await eventually('a new owner recovers the threaded write and fires the due alarm', async () => {
    const saved = await target.read(ingress, ['DO_SHARD_WAITING', 'DO_OWNER_EXPIRED', 'DO_RECOVERING', 'PEER_UNAVAILABLE']);
    assert.equal(saved.value, confirmed);
    if (saved.fired === false) notReady('successor alarm pending');
    assert.equal(saved.fired, true);
    const owner = await target.owner();
    assert.ok(peers.includes(owner.nodeId) && BigInt(owner.epoch) > BigInt(startingOwner.epoch));
    const logs = await cluster.compose(['logs', '--no-color', owner.nodeId]);
    assert.ok(logs.split('\n').some(line => line.includes('[do-log]') &&
      line.includes('"event":"alarm-fired"') && line.includes(`"objectId":"${target.id.slice(0, 12)}"`) &&
      line.includes(`"atUnixMs":${at},`)), 'the new owner dispatched this exact alarm');
    return owner;
  }, { timeout: 120000, interval: 1000 });

  await cluster.compose(['start', threaded]);
  await cluster.refreshUrl(threaded);
  // Membership alone does not add a partner to the current OPEN.
  // Wait for stable readmission and verify the same value under the
  // successor's new term before holding both append replies.
  const readmitted = await eventually('the successor opens a term with the returning partner', async () => {
    await durableGeneration(cluster, threaded);
    const { membership } = await cluster.state(successor.nodeId);
    if (!membership.members.some(member => member.nodeId === threaded && member.durableProcesses > 0)) {
      notReady('returning partner not yet visible');
    }
    const owner = await target.owner();
    assert.equal(owner.nodeId, successor.nodeId);
    if (owner.epoch === successor.epoch) notReady('waiting for successor to add a partner');
    assert.ok(BigInt(owner.epoch) > BigInt(successor.epoch));
    assert.equal((await target.read()).value, confirmed);
    return owner;
  }, { timeout: 45000 });
  const secondPeer = peers.find(node => node !== successor.nodeId);
  const earlyAfterTakeover = await heldPeerWrite(cluster, [threaded, secondPeer],
    cluster.urls[successor.nodeId] + target.path(''), 'successor-write', async () => {});
  assert.equal(earlyAfterTakeover, false, 'the successor waits for the restarted threaded peer');
  await cluster.compose(['stop', '--timeout', '45', secondPeer], { timeout: 70000 });
  await cluster.compose(['kill', '-s', 'SIGKILL', successor.nodeId]);
  // With two recorded partners and one required confirmation, both
  // finish replies are due. A stopped process has no retirement record.
  const pending = await eventually('the previous OPEN still needs the stopped partner', async () => {
    const response = await request(cluster.urls[threaded], target.path(''), { timeout: 35000 });
    assert.equal(json(response, 503, 'an absent partner still owes finish').code, 'DO_SHARD_WAITING');
    const { durableLog } = await cluster.state(threaded);
    const entry = durableLog.data.waiting.find(row =>
      row.namespaceId === target.namespaceId && row.shard === readmitted.shard);
    assert.ok(entry && BigInt(entry.candidateTerm) > BigInt(readmitted.epoch));
    assert.equal(entry.lastOpenTerm, String(readmitted.epoch));
    assert.equal(entry.requiredAnswers, 2);
    assert.equal(entry.receivedAnswers, 1);
    assert.deepEqual(entry.missingPartners, [secondPeer]);
    return entry;
  }, { timeout: 120000, interval: 1000 });
  await cluster.compose(['start', secondPeer]);
  await cluster.refreshUrl(secondPeer);
  await eventually('the restarted threaded owner replays confirmed successor history', async () => {
    const saved = await target.read(threaded, ['DO_SHARD_WAITING', 'DO_RECOVERING']);
    assert.equal(saved.value, 'successor-write');
    assert.equal(saved.fired, true);
    const owner = await target.owner();
    assert.equal(owner.nodeId, threaded);
    assert.ok(BigInt(owner.epoch) > BigInt(readmitted.epoch));
    assert.equal(String(owner.epoch), pending.candidateTerm);
  }, { timeout: 140000, interval: 1000 });
}

async function threadedClassMigration(cluster) {
  const { WebSocket: TestSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const [ingress] = cluster.nodes;
  const tenant = await cluster.tenant('threaded-migration');
  const name = 'records';
  const url = `/${tenant.name}/${name}`;
  const call = (path, options) => request(cluster.urls[ingress], url + path, options);
  const namespace = className => cluster.api(`${tenant.path}/workers/${name}/namespaces/${className}`,
    { token: tenant.token });
  const initial = { tag: 'v1', new_sqlite_classes: ['Record'] };
  const renamed = { tag: 'v2', renamed_classes: [{ from: 'Record', to: 'RenamedRecord' }] };
  const deleted = { tag: 'v3', deleted_classes: ['RenamedRecord'] };
  const source = (className, version) => `
    import { DurableObject, RpcTarget } from 'cloudflare:workers';
    class Retained extends RpcTarget {
      ping() { return '${version}'; }
    }
    export class MigrationFacet extends DurableObject {
      constructor(ctx, env) {
        super(ctx, env);
        this.constructedWith = ctx.getWebSockets().length;
      }
      fetch(request) {
        if (!request.headers.has('upgrade')) {
          return Response.json({ constructedWith: this.constructedWith, version: this.ctx.props.version });
        }
        const [client, socket] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(socket);
        return new Response(null, { status: 101, webSocket: client });
      }
      webSocketMessage(socket, message) { socket.send(this.ctx.props.version + ':' + message); }
    }
    export class ${className} extends DurableObject {
      retain() { return new Retained(); }
      async fetch(request) {
        const path = new URL(request.url).pathname;
        if (path.endsWith('/facet-socket') || path.endsWith('/facet-status')) {
          return this.ctx.facets.get('migration', () => ({
            class: this.ctx.exports.MigrationFacet({ props: { version: '${version}' } }),
          })).fetch(request);
        }
        if (path.endsWith('/alarm')) {
          const at = await request.json();
          await this.ctx.storage.setAlarm(at);
          return Response.json(at);
        }
        if (path.endsWith('/socket') || path.endsWith('/hibernatable')) {
          const [client, socket] = Object.values(new WebSocketPair());
          if (path.endsWith('/hibernatable')) {
            this.ctx.acceptWebSocket(socket, ['old']);
          } else {
            socket.accept();
            socket.addEventListener('message', event => socket.send('${version}:' + event.data));
          }
          return new Response(null, { status: 101, webSocket: client });
        }
        if (path.endsWith('/waiting')) return Response.json(await this.ctx.storage.get('waiting') ?? false);
        if (path.endsWith('/wait-starts')) return Response.json(await this.ctx.storage.get('wait-starts') ?? 0);
        if (path.endsWith('/wait-for-headers')) {
          await this.ctx.storage.put('wait-starts', (await this.ctx.storage.get('wait-starts') ?? 0) + 1);
          await this.ctx.storage.put('waiting', true);
          await scheduler.wait(90000);
          return new Response('old handler completed');
        }
        if (path.endsWith('/held')) {
          const encoder = new TextEncoder();
          return new Response(new ReadableStream({
            async start(controller) {
              controller.enqueue(encoder.encode('entered:'));
              for (let i = 0; i < 45; i++) {
                await scheduler.wait(2000);
                controller.enqueue(encoder.encode('${version}'));
              }
              controller.close();
            },
          }));
        }
        if (request.method === 'POST') await this.ctx.storage.put('value', await request.json());
        return Response.json({
          id: this.ctx.id.toString(),
          value: await this.ctx.storage.get('value'),
          alarmVersion: (await this.ctx.storage.get('alarm-version')) ?? null,
          version: '${version}',
        });
      }
      webSocketMessage(socket, message) { socket.send('${version}:' + message); }
      async alarm() { await this.ctx.storage.put('alarm-version', '${version}'); }
    }
    export default { async fetch(request, env) {
      const path = new URL(request.url).pathname;
      const stub = env.OBJECT.getByName(path.endsWith('/facet-socket') || path.endsWith('/facet-status') ?
        'parked' : 'stable');
      if (!path.endsWith('/retain')) return stub.fetch(request);
      const retained = await stub.retain();
      const encoder = new TextEncoder();
      return new Response(new ReadableStream({
        async start(controller) {
          controller.enqueue(encoder.encode('retained:' + await retained.ping()));
          await scheduler.wait(18000);
          try {
            controller.enqueue(encoder.encode('still:' + await retained.ping()));
          } catch {
            controller.enqueue(encoder.encode('released'));
          }
          controller.close();
        },
      }));
    } };
  `;
  const deploy = (version, className, migrations, activate = true) => cluster.deploy(tenant, name, source(className, version), {
    version, activate, wrangler: { migrations, durable_objects: { bindings: [{ name: 'OBJECT', class_name: className }] } },
  });
  await deploy('v1', 'Record', [initial]);
  await deploy('v2', 'RenamedRecord', [initial, renamed], false);
  const first = await eventually('v1 creates a threaded record', async () => {
    const value = json(await call('', { method: 'POST', body: 'retained' }), 200, 'write v1');
    assert.equal(value.version, 'v1');
    return value;
  });
  const { namespaceId: identity, owners: [owner] } = await namespace('Record');
  const generation = (await durableGeneration(cluster, owner.nodeId)).generation;
  const openSocket = async mode => {
    const address = new URL(url + mode, cluster.urls[ingress]);
    address.protocol = 'ws:';
    const socket = new TestSocket(address);
    await once(socket, 'open', { signal: AbortSignal.timeout(5000) });
    const echoed = once(socket, 'message', { signal: AbortSignal.timeout(5000) });
    socket.send('probe');
    assert.equal((await echoed)[0].toString(), 'v1:probe');
    return socket;
  };
  const sockets = await Promise.all(['/socket', '/hibernatable'].map(openSocket));
  const facetSocket = await openSocket('/facet-socket');
  const facetClosed = once(facetSocket, 'close', { signal: AbortSignal.timeout(65000) });
  void facetClosed.catch(() => {});
  await eventually('the old definition has a parked facet WebSocket', async () => {
    const statistics = await Promise.all(cluster.nodes.map(node => cluster.state(node)));
    assert.ok(statistics.some(state => state.webSockets.parked > 0));
    assert.equal(facetSocket.readyState, TestSocket.OPEN);
  }, { timeout: 25000 });
  const socketsClosed = sockets.map(socket => once(socket, 'close', { signal: AbortSignal.timeout(35000) }));
  for (const closing of socketsClosed) void closing.catch(() => {});
  const heldRpc = await fetch(cluster.urls[ingress] + url + '/retain', { signal: AbortSignal.timeout(45000) });
  await assertStreamingStatus(heldRpc, 200, 'retained RPC stream');
  const rpcReader = heldRpc.body.getReader();
  assert.equal(Buffer.from((await rpcReader.read()).value).toString(), 'retained:v1');
  const waiting = call('/wait-for-headers', { timeout: 60000 }).then(
    value => ({ value }), error => ({ error }),
  );
  await eventually('the second v1 request is waiting before response headers', async () => {
    assert.equal(json(await call('/waiting'), 200, 'v1 handler entered'), true);
  });
  const held = await fetch(cluster.urls[ingress] + url + '/held', { signal: AbortSignal.timeout(30000) });
  await assertStreamingStatus(held, 200, 'held v1 stream');
  const reader = held.body.getReader();
  try {
    const firstChunk = await reader.read();
    assert.equal(Buffer.from(firstChunk.value).toString(), 'entered:');
    // v2 is already packaged and uploaded. The alarm is due within the ten-second version drain.
    const due = Date.now() + 9000;
    assert.equal(json(await call('/alarm', { method: 'POST', body: due }), 200, 'schedule v1 alarm'), due);
    await cluster.api(`${tenant.path}/workers/${name}/versions/v2:activate`, { method: 'POST', token: tenant.token });
    await eventually('the first v2 request is refused while v1 still holds the tree', async () => {
      const response = await call('');
      assertStatus(response, 503, 'the first v2 request while v1 still holds the tree');
      assert.match(response.text, /DO_VERSION_DRAINING/);
    });
    assert.ok(Date.now() < due, 'the v2 version drain starts before the scheduled alarm is due');
    const oldChunk = await reader.read();
    assert.match(Buffer.from(oldChunk.value).toString(), /^(v1)+$/, 'an open stream keeps its code pin');
    await assert.rejects(async () => {
      for (;;) {
        const chunk = await reader.read();
        if (chunk.done) return;
      }
    }, /terminated|closed|reset|aborted/i, 'the new definition cuts the old stream at the drain bound');
    const pending = await waiting;
    if (pending.error) throw pending.error;
    assertStatus(pending.value, 503, 'an old call without response headers has an uncertain result');
    assert.match(pending.value.text, /DO_CODE_UPDATED/);
    assert.match(pending.value.text, /Durable Object reset because its code was updated/);
    assert.match(pending.value.text, /execution result uncertain/);
  } finally {
    await reader.cancel().catch(() => {});
  }
  const freshFacet = await eventually('the new definition opens without the old facet socket or props', async () => {
    return json(await call('/facet-status'), 200, 'new facet');
  });
  assert.deepEqual(freshFacet, { constructedWith: 0, version: 'v2' });
  const [facetCode, facetReason] = await facetClosed;
  assert.equal(facetCode, 1001);
  assert.match(facetReason.toString(), /definition changed/i);

  await eventually('renamed class uses the existing threaded storage', async () => {
    assert.equal((await namespace('RenamedRecord')).namespaceId, identity);
    const entry = json(await call(''), 200, 'read v2');
    assert.deepEqual(entry, { id: first.id, value: 'retained', version: 'v2', alarmVersion: 'v2' });
  });
  assert.equal((await durableGeneration(cluster, owner.nodeId)).generation, generation,
    'the target tree releases its sessions without replacing the process');
  assert.equal(json(await call('/wait-starts'), 200, 'confirmed call count'), 1,
    'the platform does not replay an old call with an uncertain result');
  assert.equal(Buffer.from((await rpcReader.read()).value).toString(), 'released',
    'a retained RPC capability from the old tree is revoked');
  await rpcReader.cancel();
  for (const closed of socketsClosed) assert.equal((await closed)[0], 1001, 'version drain closes both socket kinds');
  await cluster.deploy(tenant, name, respondWith('v3'), {
    version: 'v3', wrangler: { migrations: [initial, renamed, deleted] },
  });
  await eventually('deletion removes admission to the renamed namespace', async () => {
    assert.deepEqual(await call(''), { status: 200, text: 'v3' });
    const gone = await request(cluster.urls.apiserver,
      `${tenant.path}/workers/${name}/namespaces/RenamedRecord`, { token: tenant.token });
    if (gone.status === 200) {
      const record = JSON.parse(gone.text);
      assert.equal(record.namespaceId, identity);
      assert.ok(record.status === 'deleting' || record.status === 'deleted');
    } else {
      assertStatus(gone, 404, 'renamed namespace after deletion');
    }
  });
}

async function threadedSocketFrameBudget(cluster) {
  const { WebSocket: Client } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const tenant = await cluster.tenant('socket-frame-budget');
  const [node] = cluster.nodes;
  const path = `/${tenant.name}/socket`;
  const origin = cluster.urls[node];
  await cluster.deploy(tenant, 'socket', `
    import { DurableObject } from 'cloudflare:workers';
    export class Echo extends DurableObject {
      fetch(request) {
        const action = new URL(request.url).pathname.split('/').at(-1);
        if (action === 'terminal') return Response.json(this.terminal ?? null);
        if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response('ready');
        const [client, socket] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(socket);
        return new Response(null, { status: 101, webSocket: client });
      }
      webSocketMessage(socket, message) { socket.send(message); }
      webSocketClose(socket, code, reason, wasClean) {
        if (code === 1013) socket.close(code, reason);
        this.terminal = { code, reason, wasClean };
      }
    }
    export default {
      fetch(request, env) {
        return env.ECHO.getByName(new URL(request.url).searchParams.get('id') ?? 'first').fetch(request);
      }
    };
  `, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Echo'] }],
    durable_objects: { bindings: [{ name: 'ECHO', class_name: 'Echo' }] } } });
  const call = (suffix = '') => request(origin, path + suffix);
  await eventually('the two test objects answer on the same node', async () => {
    assertStatus(await call(), 200, 'first object');
    assertStatus(await call('?id=second'), 200, 'second object');
  });
  const url = new URL(path, origin);
  url.protocol = 'ws:';
  const first = new Client(url);
  let second;
  const next = (socket, event) => once(socket, event, { signal: AbortSignal.timeout(7000) });
  const sockets = async () => (await cluster.state(node)).webSockets;
  const budget = async () => (await sockets()).homeFrames;
  const control = file => join(cluster.durableLifecycleGate, file);
  const gate = control('hold-socket-adopt');
  const reason = 'Durable Object socket frame capacity';
  try {
    await next(first, 'open');
    await writeFile(control('idle-offset-next'), '60000');
    await rename(control('idle-offset-next'), control('idle-offset-ms'));
    await eventually('the first socket parks on the node', async () => {
      assert.equal((await sockets()).parked, 1);
    });
    second = new Client(new URL('?id=second', url));
    await next(second, 'open');
    await writeFile(gate, '');
    const echo = next(first, 'message');
    void echo.catch(() => {});
    first.send('hold');
    await eventually('one delivery reserves the full eight-byte budget', async () => {
      assert.deepEqual(await budget(), { limitBytes: 8, reservedBytes: 8, refused: 0 });
    }, { timeout: 3000 });
    const close = next(second, 'close');
    second.send(Buffer.from([1]));
    const [code, closeReason] = await close;
    assert.equal(code, 1013);
    assert.equal(closeReason.toString(), reason);
    assert.deepEqual(await budget(), { limitBytes: 8, reservedBytes: 8, refused: 1 });
    await unlink(gate);
    await eventually('the second home gets the terminal event', async () => {
      assert.deepEqual(json(await call('/terminal?id=second'), 200, 'capacity close'),
        { code: 1013, reason, wasClean: false });
    });
    assert.equal((await echo)[0].toString(), 'hold');
    await eventually('the upload returns the reservation', async () => {
      assert.deepEqual(await budget(), { limitBytes: 8, reservedBytes: 0, refused: 1 });
    });
    const binary = next(first, 'message');
    first.send(Buffer.from([0, 128, 255]));
    const [bytes, isBinary] = await binary;
    assert.equal(isBinary, true);
    assert.deepEqual(bytes, Buffer.from([0, 128, 255]));
  } finally {
    await unlink(gate).catch(() => {});
    first.terminate();
    second?.terminate();
  }
}

async function threadedSocketHibernation(cluster) {
  const { WebSocket: PingSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const tenant = await cluster.tenant('threaded-hibernation');
  const [ingress] = cluster.nodes;
  const path = `/${tenant.name}/sleeper`;
  const namespace = () => cluster.api(`${tenant.path}/workers/sleeper/namespaces/Sleeper`,
    { token: tenant.token });
  await cluster.deploy(tenant, 'sleeper', `
    import { DurableObject, WorkerEntrypoint } from 'cloudflare:workers';
    export class ServiceProbe extends WorkerEntrypoint {
      async fetch() { return Response.json({ target: 'service', label: this.ctx.props.label }); }
    }
    export class ObjectProbe extends DurableObject {
      async fetch() { return Response.json({ target: 'object', id: this.ctx.id.toString() }); }
    }
    class SocketActor extends DurableObject {
      constructor(ctx, env) {
        super(ctx, env);
        this.role = ctx.props?.role ?? 'root';
        this.attachment = { field: 42, role: this.role };
        this.autoRequest = this.role === 'root' ? 'tick' : 'facet-tick';
        this.autoReply = this.role === 'root' ? 'tock' : 'facet-tock';
        const retained = ctx.getWebSockets('retained');
        const automatic = ctx.getWebSocketAutoResponse();
        this.constructedWith = retained.length;
        this.restored = retained.every(socket =>
          ctx.getTags(socket).join(',') === 'retained,' + this.role &&
          JSON.stringify(socket.deserializeAttachment()) === JSON.stringify(this.attachment)) &&
          (retained.length === 0 || (automatic?.request === this.autoRequest &&
            automatic.response === this.autoReply));
        this.sequence = 0;
        ctx.blockConcurrencyWhile(async () => {
          this.instance = (await ctx.storage.get('constructors') ?? 0) + 1;
          await ctx.storage.put('constructors', this.instance);
        });
      }
      async fetch(request) {
        const route = new URL(request.url).pathname;
        if (route.endsWith('/terminal')) {
          return Response.json(await this.ctx.storage.get('terminal') ?? null);
        }
        if (route.endsWith('/hold')) {
          return new Response(new ReadableStream({
            async start(controller) {
              controller.enqueue(new TextEncoder().encode('entered'));
              await scheduler.wait(20000);
              controller.close();
            },
          }));
        }
        if (route.endsWith('/discarded')) {
          return Response.json({ sockets: this.ctx.getWebSockets('retained').length,
            state: this.lastSocket?.readyState });
        }
        if (request.headers.get('upgrade')?.toLowerCase() === 'websocket') {
          const [client, socket] = Object.values(new WebSocketPair());
          this.ctx.acceptWebSocket(socket, ['retained', this.role]);
          this.lastSocket = socket;
          socket.serializeAttachment(this.attachment);
          this.ctx.setWebSocketAutoResponse(
            new WebSocketRequestResponsePair(this.autoRequest, this.autoReply));
          return new Response(null, { status: 101, webSocket: client });
        }
        return Response.json({ instance: this.instance, sockets: this.ctx.getWebSockets('retained').length,
          constructedWith: this.constructedWith, restored: this.restored, role: this.role });
      }
      async webSocketMessage(socket, message) {
        if (message === 'binding targets') {
          const { service, object } = this.ctx.props.bindings;
          socket.send(JSON.stringify(await Promise.all([service, object].map(async binding =>
            (await binding.fetch('http://binding/probe')).json()))));
          return;
        }
        socket.send(JSON.stringify({
          instance: this.instance, constructedWith: this.constructedWith, restored: this.restored,
          role: this.role, sequence: ++this.sequence, id: this.ctx.id.toString(),
          message: typeof message === 'string' ? message : [...new Uint8Array(message)],
          attachment: socket.deserializeAttachment(),
          retained: this.ctx.getWebSockets('retained').length,
          automatic: this.ctx.getWebSocketAutoResponseTimestamp(socket)?.getTime(),
        }));
      }
      async webSocketClose(socket, code, reason, wasClean) {
        await this.ctx.storage.put('terminal', { code, reason, wasClean });
        if (wasClean) socket.close(code, reason);
      }
      async webSocketError(socket, error) {
        await this.ctx.storage.put('terminal', { error: String(error) });
      }
    }
    export class SocketFacet extends SocketActor {}
    export class Parent extends DurableObject {
      fetch(request) {
        return this.ctx.facets.get('leaf', () => {
          if (new URL(request.url).pathname.endsWith('/status')) throw new Error('The saved facet must reopen.');
          return {
            class: this.ctx.exports.SocketFacet({ props: { role: 'leaf', bindings: {
              service: this.ctx.exports.ServiceProbe({ props: { label: 'original' } }),
              object: this.env.PROBE.getByName('original-object'),
            } } }),
            id: 'original-facet',
          };
        }).fetch(request);
      }
    }
    export class Sleeper extends SocketActor {
      async fetch(request) {
        const route = new URL(request.url).pathname;
        if (route.endsWith('/delete-facet')) {
          this.ctx.facets.delete('parent');
          return new Response(null, { status: 204 });
        }
        const parts = route.split('/');
        const actionIndex = parts.findIndex(part => ['delete-facet', 'abort-facet', 'probe-facet'].includes(part));
        const [action, child] = actionIndex === -1 ? [] : parts.slice(actionIndex);
        if (action === 'delete-facet' || action === 'abort-facet') {
          if (action === 'delete-facet') this.ctx.facets.delete(child);
          else this.ctx.facets.abort(child, new Error('test abort'));
          return new Response(null, { status: 204 });
        }
        if (action === 'probe-facet') {
          const facet = this.ctx.facets.get(child, () => ({
            id: child,
            class: this.ctx.exports.SocketFacet({ props: {
              role: 'leaf',
              ...(child === 'too-large' || child.startsWith('large-') ?
                { payload: 'x'.repeat(child === 'too-large' ? 70000 : 63000) } : {}),
            } }),
          }));
          try {
            const response = await facet.fetch(request);
            if (child === 'discard' && response.status === 101) {
              try { response.webSocket.accept(); } catch (error) {
                if (route.endsWith('/throw')) throw new Error('Discarding the upgrade after a throw.');
                return Response.json({ name: error.name });
              }
              throw new Error('Accepted an unforwarded facet peer.');
            }
            return response;
          } catch (error) {
            if (child === 'discard' && route.endsWith('/throw')) throw error;
            return Response.json({ name: error.name, message: error.message }, { status: 422 });
          }
        }
        if (route.includes('/facet/')) {
          return this.ctx.facets.get('parent', () => ({ class: this.ctx.exports.Parent })).fetch(request);
        }
        return super.fetch(request);
      }
    }
    export default {
      fetch(request, env) { return env.TREE.getByName('parked').fetch(request); }
    };
  `, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Sleeper', 'ObjectProbe'] }],
    durable_objects: { bindings: [
      { name: 'TREE', class_name: 'Sleeper' }, { name: 'PROBE', class_name: 'ObjectProbe' },
    ] } } });

  await eventually('the threaded object answers successfully', async () => {
    assert.deepEqual(json(await request(cluster.urls[ingress], path), 200, 'open sleeper'),
      { instance: 1, sockets: 0, constructedWith: 0, restored: true, role: 'root' });
  });
  const owner = (await namespace()).owners[0];
  assert.ok(owner && cluster.nodes.includes(owner.nodeId));
  const activity = async () => (await durableGeneration(cluster, owner.nodeId)).lifecycle.durableAdmission;
  const retired = after => eventually('the tree and its live sessions leave the home', async () => {
    const state = await activity();
    assert.ok(state.idleRetirements > after, JSON.stringify(state));
    assert.equal(state.residentRoots, 0, JSON.stringify(state));
    assert.equal(state.homeSessions, 0, JSON.stringify(state));
    assert.equal(state.running, 0);
    return state.idleRetirements;
  }, { timeout: 25000 });

  const socketUrl = new URL(path, cluster.urls[owner.nodeId]);
  socketUrl.protocol = 'ws:';
  const first = new PingSocket(socketUrl);
  const second = new PingSocket(socketUrl);
  const facet = new PingSocket(new URL(socketUrl.pathname + '/facet/socket', socketUrl));
  const sockets = [first, second, facet];
  const next = async (socket, event, timeout = 7000) => {
    const abort = new AbortController();
    const deadline = setTimeout(() => abort.abort(new Error(`WebSocket ${event} timed out`)), timeout);
    try {
      return await once(socket, event, { signal: abort.signal });
    } catch (error) {
      if (abort.signal.aborted) throw abort.signal.reason;
      throw error;
    } finally {
      clearTimeout(deadline);
    }
  };
  const ping = async (socket, text) => {
    const pong = next(socket, 'pong');
    socket.ping(text);
    assert.equal((await pong)[0].toString(), text);
  };
  const send = async (socket, text) => {
    const answer = next(socket, 'message');
    socket.send(text);
    return (await answer)[0].toString();
  };
  const facetPath = (name, operation = 'socket') => `/probe-facet/${name}/${operation}`;
  const openFacet = async name => {
    const socket = new PingSocket(new URL(path + facetPath(name), socketUrl));
    sockets.push(socket);
    await next(socket, 'open');
    return socket;
  };
  const upgradeResponse = async (name, operation = 'socket') => {
    const socket = new PingSocket(new URL(path + facetPath(name, operation), socketUrl));
    sockets.push(socket);
    const [, response] = await next(socket, 'unexpected-response');
    try {
      const chunks = [];
      for await (const chunk of response) chunks.push(chunk);
      const text = Buffer.concat(chunks).toString();
      const body = response.headers['content-type']?.startsWith('application/json') ? JSON.parse(text) : text;
      return { status: response.statusCode, body };
    } finally {
      socket.on('error', () => {});
      socket.terminate();
    }
  };
  const lookup = suffix => request(cluster.urls[owner.nodeId], path + suffix);
  const closeFacet = async (socket, action, name) => {
    const closed = next(socket, 'close');
    void closed.catch(() => {});
    assertStatus(await lookup(`/${action}-facet/${name}`), 204, `${action} facet ${name}`);
    const [code, reason] = await closed;
    assert.equal(code, 1001);
    assert.match(reason.toString(), new RegExp(action === 'abort' ? 'facet was aborted' : 'facet was deleted', 'i'));
  };
  let paused = false;
  try {
    await Promise.all(sockets.map(socket => next(socket, 'open')));
    await ping(first, 'before');
    assert.equal(await send(first, 'tick'), 'tock');
    const firstEvent = JSON.parse(await send(first, 'warm'));
    assert.equal(firstEvent.instance, 1);
    assert.equal(firstEvent.retained, 2);
    assert.deepEqual(firstEvent.attachment, { field: 42, role: 'root' });
    assert.ok(Number.isSafeInteger(firstEvent.automatic));
    await ping(facet, 'facet before retirement');
    assert.equal(await send(facet, 'facet-tick'), 'facet-tock');
    const warmFacet = JSON.parse(await send(facet, 'warm facet'));
    assert.equal(warmFacet.instance, 1);
    assert.equal(warmFacet.id, 'original-facet');
    assert.ok(Number.isSafeInteger(warmFacet.automatic));
    const warmBindings = JSON.parse(await send(facet, 'binding targets'));
    assert.deepEqual(warmBindings[0], { target: 'service', label: 'original' });
    assert.equal(warmBindings[1].target, 'object');
    assert.match(warmBindings[1].id, /^[0-9a-f]{64}$/);

    for (const operation of ['socket', 'throw']) {
      const discarded = await upgradeResponse('discard', operation);
      if (operation === 'throw') assert.ok(discarded.status >= 500, JSON.stringify(discarded));
      else assert.deepEqual(discarded, { status: 200, body: { name: 'NotSupportedError' } });
      await eventually(`the unforwarded socket closes and leaves its manager after ${operation}`, async () => {
        assert.deepEqual(json(await lookup(facetPath('discard', 'discarded')), 200, 'discarded socket'),
          { sockets: 0, state: PingSocket.CLOSED });
      }, { timeout: 7000 });
    }

    assertStatus(await lookup(facetPath('too-large', 'status')), 200, 'large facet status');
    const rejected = await upgradeResponse('too-large');
    assert.equal(rejected.status, 422, JSON.stringify(rejected.body));
    assert.equal(rejected.body.name, 'NotSupportedError');
    assert.match(rejected.body.message, /startup options cannot be restored/i);
    assert.deepEqual(json(await lookup(facetPath('too-large', 'discarded')), 200, 'rejected socket'),
      { sockets: 0, state: PingSocket.CLOSED });

    const largeSockets = [];
    for (let i = 0; i < 16; ++i) largeSockets.push(await openFacet(`large-${i}`));
    const treeLimit = await upgradeResponse('large-over-limit');
    assert.equal(treeLimit.status, 422, JSON.stringify(treeLimit.body));
    assert.equal(treeLimit.body.name, 'NotSupportedError');
    assert.match(treeLimit.body.message, /1 MiB/);
    // Each deletion also schedules a close event on this home.
    for (const [i, socket] of largeSockets.entries()) await closeFacet(socket, 'delete', `large-${i}`);

    await closeFacet(await openFacet('idle-abort'), 'abort', 'idle-abort');
    const busy = await openFacet('busy-abort');
    const signal = AbortSignal.timeout(15000);
    const streaming = await fetch(cluster.urls[owner.nodeId] + path + facetPath('busy-abort', 'hold'),
      { signal });
    await assertStreamingStatus(streaming, 200, 'busy facet stream');
    const reader = streaming.body.getReader();
    try {
      assert.equal(Buffer.from((await reader.read()).value).toString(), 'entered');
      await closeFacet(busy, 'abort', 'busy-abort');
      const end = await reader.read().catch(() => ({ done: true }));
      assert.equal(end.done, true);
      assert.equal(signal.aborted, false, 'the facet abort cancels its running request');
    } finally {
      await reader.cancel().catch(() => {});
    }

    const firstRetirement = await retired(0);
    const parked = (await cluster.state(owner.nodeId)).webSockets;
    assert.equal(parked.parked, 3);
    await ping(second, 'while parked');
    assert.equal(await send(second, 'tick'), 'tock');
    await ping(facet, 'facet while parked');
    assert.equal(await send(facet, 'facet-tick'), 'facet-tock');
    const afterAutomatic = await activity();
    assert.equal(afterAutomatic.residentRoots, 0);
    assert.equal(afterAutomatic.homeSessions, 0);
    assert.equal(afterAutomatic.idleRetirements, firstRetirement);
    assert.equal((await cluster.state(owner.nodeId)).webSockets.socketWakes, parked.socketWakes);
    assert.deepEqual(json(await request(cluster.urls[owner.nodeId], path), 200, 'normal HTTP wake'),
      { instance: 2, sockets: 2, constructedWith: 2, restored: true, role: 'root' },
      'a normal reopen restores the root sockets before the constructor runs');
    const secondRetirement = await retired(firstRetirement);
    assert.equal((await cluster.state(owner.nodeId)).webSockets.parked, 3,
      'the facet socket parks again even though only the root opened');
    assert.equal(await send(facet, 'facet-tick'), 'facet-tock');
    const burst = ['facet wake', Buffer.from([0, 128, 255]), 'last'];
    const replies = [];
    const onMessage = body => replies.push(JSON.parse(body.toString()));
    facet.on('message', onMessage);
    try {
      const last = eventually('the sleeping facet receives all queued frames', () => {
        assert.equal(replies.length, burst.length);
      }, { timeout: 7000 });
      for (const frame of burst) facet.send(frame);
      await last;
      const marker = next(facet, 'message');
      facet.send('marker');
      assert.equal(JSON.parse((await marker)[0].toString()).message, 'marker');
    } finally {
      facet.off('message', onMessage);
    }
    assert.deepEqual(replies.map(reply => [reply.sequence, reply.message]), [
      [1, 'facet wake'], [2, [0, 128, 255]], [3, 'last'], [4, 'marker'],
    ]);
    for (const reply of replies) {
      assert.equal(reply.id, 'original-facet');
      assert.equal(reply.role, 'leaf');
      assert.equal(reply.instance, 2);
      assert.equal(reply.constructedWith, 1);
      assert.equal(reply.retained, 1);
      assert.equal(reply.restored, true);
      assert.deepEqual(reply.attachment, { field: 42, role: 'leaf' });
      assert.ok(reply.automatic > warmFacet.automatic);
    }
    assert.deepEqual(JSON.parse(await send(facet, 'binding targets')), warmBindings,
      'the reopened facet reaches the original service binding and Durable Object stub');

    assert.equal(await send(first, 'tick'), 'tock');
    const wake = JSON.parse(await send(first, 'wake'));
    assert.equal(wake.instance, 3);
    assert.equal(wake.message, 'wake');
    assert.equal(wake.retained, 2);
    assert.equal(wake.constructedWith, 2);
    assert.deepEqual(wake.attachment, { field: 42, role: 'root' });
    assert.ok(wake.automatic > firstEvent.automatic);
    assert.deepEqual(JSON.parse(await send(second, Buffer.from([0, 128, 255]))).message, [0, 128, 255]);
    const controlText = 'NUL\0 tab\t newline\n quote" backslash\\ 雪';
    assert.equal(JSON.parse(await send(second, controlText)).message, controlText);
    assert.equal(JSON.parse(await send(second, '')).message, '');
    assert.deepEqual(JSON.parse(await send(second, Buffer.alloc(0))).message, []);

    const thirdRetirement = await retired(secondRetirement);
    assert.deepEqual(json(await lookup('/facet/status'), 200, 'facet HTTP wake'),
      { instance: 3, sockets: 1, constructedWith: 1, restored: true, role: 'leaf' },
      'a normal reopen restores the facet socket, tags, attachment and automatic reply before its constructor');

    const readTerminal = async () => json(await request(cluster.urls[owner.nodeId], path + '/terminal'),
      200, 'socket termination');
    const clean = new PingSocket(socketUrl);
    await next(clean, 'open');
    const cleanClose = next(clean, 'close');
    const reason = 'a\0' + '雪'.repeat(40) + 'b';
    clean.close(1000, reason);
    const [cleanCode, echoedReason] = await cleanClose;
    assert.equal(cleanCode, 1000);
    assert.equal(echoedReason.toString(), reason);
    await eventually('the actor receives the clean close code and its reason', async () => {
      assert.deepEqual(await readTerminal(), { code: 1000, reason, wasClean: true });
    }, { timeout: 7000 });
    const interrupted = new PingSocket(socketUrl);
    await next(interrupted, 'open');
    assert.equal(JSON.parse(await send(interrupted, 'armed')).message, 'armed');
    interrupted.terminate();
    await eventually('the actor receives one abnormal close', async () => {
      const terminal = await readTerminal();
      assert.equal(terminal?.code, 1006);
      assert.equal(terminal.wasClean, false);
    }, { timeout: 7000 });
    const fourthRetirement = await retired(thirdRetirement);
    assert.equal((await cluster.state(owner.nodeId)).webSockets.parked, 3);
    const facetClosed = next(facet, 'close');
    void facetClosed.catch(() => {});
    assertStatus(await lookup('/delete-facet'), 204, 'delete parent facet');
    const [facetCloseCode, facetCloseReason] = await facetClosed;
    assert.equal(facetCloseCode, 1001);
    assert.match(facetCloseReason.toString(), /facet was deleted/i);
    assert.equal(await send(first, 'tick'), 'tock');
    await retired(fourthRetirement);

    const survivor = cluster.nodes.find(node => node !== owner.nodeId);
    const closed = [first, second].map(socket => next(socket, 'close', 45000));
    closed.forEach(promise => void promise.catch(() => {}));
    await cluster.compose(['pause', owner.nodeId]);
    paused = true;
    await eventually('a surviving node takes the parked socket shard', async () => {
      const read = json(await request(cluster.urls[survivor], path, { timeout: 7000 }), 200, 'takeover wake');
      assert.deepEqual(read, { instance: 6, sockets: 0, constructedWith: 0, restored: true, role: 'root' });
      const nextOwner = (await namespace()).owners[0];
      assert.notEqual(nextOwner.nodeId, owner.nodeId);
      assert.ok(BigInt(nextOwner.epoch) > BigInt(owner.epoch));
    }, { timeout: 35000 });
    await cluster.compose(['unpause', owner.nodeId]);
    paused = false;
    for (const close of closed) assert.equal((await close)[0], 1001, 'loss of shard fences the parked socket');
  } finally {
    if (paused) await cluster.compose(['unpause', owner.nodeId]);
    for (const socket of sockets) socket.terminate();
  }
}

async function threadedSocketRetirement(cluster) {
  const { WebSocket: Socket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const tenant = await cluster.tenant('threaded-retirement');
  const [ingress] = cluster.nodes;
  const path = `/${tenant.name}/sleeper`;
  const call = (route, options) => request(cluster.urls[ingress], path + route, options);
  await cluster.deploy(tenant, 'sleeper', `
    import { DurableObject } from 'cloudflare:workers';
    export class Sleeper extends DurableObject {
      constructor(ctx, env) {
        super(ctx, env);
        ctx.blockConcurrencyWhile(async () => {
          this.instance = (await ctx.storage.get('constructors') ?? 0) + 1;
          await ctx.storage.put('constructors', this.instance);
        });
      }
      async fetch(request) {
        const path = new URL(request.url).pathname;
        if (path.endsWith('/ordinary') || path.endsWith('/managed')) {
          const [client, socket] = Object.values(new WebSocketPair());
          if (path.endsWith('/managed')) {
            this.ctx.acceptWebSocket(socket, ['managed']);
            socket.serializeAttachment({ token: 'preserved' });
            this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('tick', 'tock'));
            socket.send('welcome');
          } else {
            socket.accept();
            socket.addEventListener('message', event => {
              if (event.data === 'reset') this.ctx.abort('reset the old home after transfer');
              const managed = this.ctx.getWebSockets('managed')[0];
              const changes = [
                () => managed.serializeAttachment({ token: 'lost' }),
                () => this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('tick', 'lost')),
                () => managed.send('lost'),
                () => managed.close(1000, 'lost'),
              ];
              socket.send(JSON.stringify(changes.map(change => {
                try { change(); return 'accepted'; } catch (error) { return error.name; }
              })));
            });
          }
          return new Response(null, { status: 101, webSocket: client });
        }
        if (path.endsWith('/local')) {
          const [peer, socket] = Object.values(new WebSocketPair());
          this.ctx.acceptWebSocket(socket, ['local']);
          try { peer.accept(); } catch (error) {
            return Response.json({ name: error.name, message: error.message });
          }
          return Response.json({ name: 'accepted' });
        }
        if (path.endsWith('/hold')) this.ctx.waitUntil(scheduler.wait(120000));
        if (path.endsWith('/write')) this.ctx.getWebSockets('managed')[0].send('write-finished');
        if (path.endsWith('/reset')) this.ctx.abort('reset the listening socket');
        return Response.json(this.instance);
      }
      webSocketMessage(socket, message) {
        socket.send(this.instance + ':' + socket.deserializeAttachment().token);
      }
      webSocketClose(socket, code, reason) { if (code !== 1006) socket.close(code, reason); }
    }
    export default { fetch(request, env) { return env.TREE.getByName('stable').fetch(request); } };
  `, { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Sleeper'] }],
    durable_objects: { bindings: [{ name: 'TREE', class_name: 'Sleeper' }] } } });
  await eventually('a hibernatable pair cannot be used without an HTTP upgrade', async () => {
    const local = json(await call('/local'), 200, 'local pair');
    assert.equal(local.name, 'NotSupportedError');
    assert.match(local.message, /requires an HTTP upgrade/);
  });
  const { owners: [owner] } = await cluster.api(`${tenant.path}/workers/sleeper/namespaces/Sleeper`, { token: tenant.token });
  const activity = async () => (await durableGeneration(cluster, owner.nodeId)).lifecycle.durableAdmission;
  const generation = (await durableGeneration(cluster, owner.nodeId)).generation;
  const control = name => join(cluster.durableLifecycleGate, name);
  const advance = async elapsed => {
    const next = control('idle-offset-next');
    await writeFile(next, String(elapsed), { mode: 0o644 });
    await rename(next, control('idle-offset-ms'));
    await delay(550);
  };
  const open = route => {
    const address = new URL(path + route, cluster.urls[owner.nodeId]);
    address.protocol = 'ws:';
    return new Socket(address);
  };
  const next = (socket, event, timeout = 7000) => once(socket, event, { signal: AbortSignal.timeout(timeout) })
    .catch(error => { throw new Error(`WebSocket ${socket.url} did not deliver ${event}`, { cause: error }); });
  const send = async (socket, message) => {
    const answer = next(socket, 'message');
    socket.send(message);
    return (await answer)[0].toString();
  };
  const retired = () => eventually('the ordinary socket or expired work releases the tree with its managed socket parked', async () => {
    const current = await activity();
    assert.equal(current.homeSessions, 0);
    assert.equal(current.residentRoots, 0);
    assert.equal((await cluster.state(owner.nodeId)).webSockets.parked, 1);
  });
  const ordinary = open('/ordinary'), managed = open('/managed');
  const welcome = next(managed, 'message');
  try {
    await Promise.all([next(ordinary, 'open'), next(managed, 'open')]);
    assert.equal((await welcome)[0].toString(), 'welcome', 'writes queued before 101 move to the upgraded transport');
    const before = json(await call('/status'), 200, 'read before retirement');
    const onlyOrdinarySession = () => eventually('only the ordinary transport still holds an event ticket', async () => {
      const state = await activity();
      assert.equal(state.homeSessions, 0, JSON.stringify(state));
      assert.equal(state.running, 1, JSON.stringify(state));
      assert.ok(state.nativeSocketReservedDescriptors > 0, JSON.stringify(state));
    });
    await onlyOrdinarySession();
    await advance(65000);
    assert.equal(ordinary.readyState, Socket.OPEN);
    await writeFile(control('hold-socket-park'), '');
    await advance(150000);
    assert.equal(ordinary.readyState, Socket.OPEN, 'the ordinary socket remains open until the managed socket is parked');
    // Sample the settled baseline before `mutate`: its outgoing reply holds
    // transient sender and write-window credit until downstream write
    // completion, which can still appear in the 100 ms admission publication
    // right after the client receives the frame.
    const baseline = await activity();
    assert.deepEqual(JSON.parse(await send(ordinary, 'mutate')), Array(4).fill('InvalidStateError'),
      'an ordinary handler cannot change the managed transport after the snapshot');
    const opens = snapshot => snapshot.executions.filter(row =>
      row.target.startsWith(`${tenant.name}/sleeper@`) &&
      row.kind === 'durable' && row.processGeneration === generation);
    const beforeOpen = await cluster.state(owner.nodeId);
    const currentOpens = async () => opens(await cluster.state(owner.nodeId));
    const sessions = new Set(opens(beforeOpen).flatMap(row => (row.openAttempts ?? []).map(open => open.session)));
    const sessionBytes = baseline.nativeSocketReservedBytes / baseline.nativeSocketReservedDescriptors;
    assert.ok(Number.isSafeInteger(sessionBytes) && sessionBytes > 0);
    const textWireBytes = length => 8 * Math.ceil((length + 1) / 8);
    const canceledOpen = new AbortController();
    const canceledRequest = fetch(cluster.urls[ingress] + path + '/status', { signal: canceledOpen.signal });
    void canceledRequest.catch(() => {});
    const reservationCounters = ({ reservedBytes, reservedDescriptors, nativeSocketReservedBytes,
      nativeSocketReservedDescriptors, running, waiting }) =>
      ({ reservedBytes, reservedDescriptors, nativeSocketReservedBytes, nativeSocketReservedDescriptors, running, waiting });
    const samples = [];
    const observationStarted = performance.now();
    let waiting;
    try {
      waiting = await eventually('the open waits at the home and holds only its close-wait bytes', async () => {
        const pending = (await currentOpens()).filter(row =>
          row.openAttempts?.some(open => open.outcome === 'pendingReceipt'));
        const sample = {
          pendingAtMs: Math.round(performance.now() - observationStarted),
          pendingOpens: pending.length,
        };
        samples.push(sample);
        assert.equal(pending.length, 1);
        const state = await activity();
        sample.countersAtMs = Math.round(performance.now() - observationStarted);
        sample.counters = reservationCounters(state);
        assert.equal(state.running, baseline.running);
        assert.equal(state.waiting, baseline.waiting);
        const [row] = pending;
        const [open] = row.openAttempts;
        // A cold loop registers a real socket to the durable process. The
        // waiting Open itself adds no descriptor and holds only its record.
        const newSessions = sessions.has(open.session) ? 0 : 1;
        const newSessionBytes = newSessions * sessionBytes;
        assert.equal(state.nativeSocketReservedDescriptors, baseline.nativeSocketReservedDescriptors + newSessions);
        assert.equal(state.nativeSocketReservedBytes, baseline.nativeSocketReservedBytes + newSessionBytes);
        assert.equal(state.reservedDescriptors, baseline.reservedDescriptors + newSessions);
        // This fetch has no native props. The kernel charges 4096 bytes plus
        // the Open parameters (7 words), attempt (3), endpoint (6), and texts.
        // The node's Open credit includes the descriptor text without padding.
        const recordBytes = 4096 + 8 * (7 + 3 + 6)
          + textWireBytes(open.reservedOpenBytes - 4096)
          + textWireBytes(Buffer.byteLength(row.invocationId))
          + textWireBytes(Buffer.byteLength(beforeOpen.membership.epoch));
        assert.equal(state.reservedBytes, baseline.reservedBytes + newSessionBytes + recordBytes);
        return { row, newSessions, newSessionBytes, recordBytes };
      }, { timeout: 2000, interval: 25 });
    } catch (error) {
      const diagnostics = { baseline: reservationCounters(baseline), samples };
      throw new Error(`${error.message}
Close-wait reservation observations ${JSON.stringify(diagnostics)}`, { cause: error });
    } finally {
      canceledOpen.abort();
    }
    await assert.rejects(canceledRequest, { name: 'AbortError' });
    await eventually('cancel returns the close-wait bytes before parking can finish', async () => {
      const row = (await currentOpens()).find(row => row.invocationId === waiting.row.invocationId);
      assert.equal(row.dispatched, false);
      assert.deepEqual(row.openAttempts, [{
        ...waiting.row.openAttempts[0], outcome: 'refused', refusal: 'leaseExpired',
      }]);
      const state = await activity();
      assert.equal(state.nativeSocketReservedBytes, baseline.nativeSocketReservedBytes + waiting.newSessionBytes);
      assert.equal(state.nativeSocketReservedDescriptors, baseline.nativeSocketReservedDescriptors + waiting.newSessions);
      assert.equal(state.reservedBytes, baseline.reservedBytes + waiting.newSessionBytes);
      assert.equal(state.reservedDescriptors, baseline.reservedDescriptors + waiting.newSessions);
      assert.equal(state.running, baseline.running);
      assert.equal(state.waiting, baseline.waiting);
    }, { timeout: 2000, interval: 25 });
    console.log(JSON.stringify({event: 'durable-close-wait-canceled', invocationId: waiting.row.invocationId,
      generation, ...waiting.row.openAttempts[0], baselineBytes: baseline.reservedBytes,
      newSessions: waiting.newSessions, recordBytes: waiting.recordBytes, resourcesReturned: true}));
    let settled = false;
    const racingRequest = call('/status', { timeout: 7000 })
      .then(response => { settled = true; return response; });
    void racingRequest.catch(() => {});
    await delay(400);
    assert.equal(settled, false, 'new requests wait at the retiring tree fence');
    const raced = await racingRequest;
    if (raced.status === 200) assert.equal(JSON.parse(raced.text), before);
    else assert.equal(raced.status, 503, raced.text);
    await eventually('a timed out park resumes admission to the same tree', async () => {
      assert.equal(json(await call('/status'), 200, 'park refused'), before);
    });
    await onlyOrdinarySession();
    await unlink(control('hold-socket-park'));
    await writeFile(control('hold-socket-park-reply'), '');
    const ordinaryClosed = next(ordinary, 'close', 13000);
    await advance(305000);
    await eventually('the node parks the socket while the original reply is held', async () => {
      assert.equal((await cluster.state(owner.nodeId)).webSockets.parked, 1);
    });
    await ordinaryClosed.catch(async error => {
      const state = await cluster.state(owner.nodeId);
      throw new Error(`Ordinary socket stayed open. ${JSON.stringify({ activity: await activity(), websockets: state.webSockets })}`,
        { cause: error });
    });
    await unlink(control('hold-socket-park-reply'));
    await retired();
    assert.equal(await send(managed, 'tick'), 'tock');
    assert.equal((await activity()).homeSessions, 0);

    await writeFile(control('hold-socket-adopt'), '');
    const stalled = await call('/status', { timeout: 7500 }).catch(() => null);
    if (stalled) assertStatus(stalled, 503, 'no request starts before adoption succeeds');
    assert.equal((await cluster.state(owner.nodeId)).webSockets.parked, 1);
    await unlink(control('hold-socket-adopt'));
    await writeFile(control('hold-socket-adopt-reply'), '');
    const cancelled = call('/status', { timeout: 2200 }).catch(() => null);
    await eventually('the node adopts while the reply is held', async () => {
      assert.equal((await cluster.state(owner.nodeId)).webSockets.parked, 0);
    });
    assert.equal(await cancelled, null, 'the first caller disconnects while waiting for adoption');
    await delay(5400);
    await advance(322000);
    await retired();
    await unlink(control('hold-socket-adopt-reply'));
    const restored = await eventually('a new open restores the parked socket after adoption lost its reply', async () => {
      const instance = json(await call('/status'), 200, 'adopt after timeout');
      // The interrupted ingress may finish its submitted event when adoption
      // resolves. Either way a single subsequent open restores the socket.
      assert.ok(instance === before + 1 || instance === before + 2, String(instance));
      return instance;
    });
    assert.equal(await send(managed, 'resumed'), restored + ':preserved');

    const oldHome = open('/ordinary');
    try {
      await next(oldHome, 'open');
      await onlyOrdinarySession();
      await writeFile(control('hold-socket-park-reply'), '');
      await advance(482000);
      await eventually('the node has parked the managed socket before the old home resets', async () => {
        assert.equal((await cluster.state(owner.nodeId)).webSockets.parked, 1);
      });
      const oldHomeClosed = next(oldHome, 'close', 3500);
      oldHome.send('reset');
      await oldHomeClosed;
      await retired();
      await unlink(control('hold-socket-park-reply'));
      assert.equal(await send(managed, 'tick'), 'tock', 'a reset of the old home leaves the parked socket live');
      assert.equal(await send(managed, 'after old home reset'), (restored + 1) + ':preserved');
    } finally {
      oldHome.terminate();
    }

    assert.equal(json(await call('/hold'), 200, 'start pending work'), restored + 1);
    await eventually('the pending-work request releases its session', async () => {
      assert.equal((await activity()).homeSessions, 0);
    });
    await advance(482000 + 14 * 60 * 1000);
    assert.equal((await activity()).residentRoots, 1, 'pending work protects the tree before 15 minutes');
    const afterPendingExpiry = 482000 + 15 * 60 * 1000 + 1000;
    await advance(afterPendingExpiry);
    await retired();
    assert.equal(await send(managed, 'after the deadline'), (restored + 2) + ':preserved',
      'expiry parks the attachment before aborting pending work');
    const resetClosed = next(managed, 'close');
    await call('/reset', { timeout: 7000 }).catch(() => null);
    const [code, reason] = await resetClosed;
    assert.equal(code, 1011);
    assert.equal(reason.toString(), 'Durable Object reset');
    await eventually('the forced reset releases its home before the next upgrade', async () => {
      const current = await activity();
      assert.equal(current.homeSessions, 0);
      assert.equal(current.residentRoots, 0);
    });
    await eventually('a fresh request opens on the surviving generation', async () => {
      json(await call('/status'), 200, 'read after reset');
    });

    const slow = open('/managed');
    const greeting = next(slow, 'message');
    void greeting.catch(() => {});
    const nodeLogs = () => cluster.compose(['logs', '--no-color', '--tail', '100', owner.nodeId]);
    const waitForHeldWrite = count => eventually('the managed write reaches the node test gate', async () => {
      assert.equal((await nodeLogs()).match(/\[websocket-test\] managed write held/g)?.length ?? 0, count);
    });
    try {
      await next(slow, 'open');
      assert.equal((await greeting)[0].toString(), 'welcome');
      await writeFile(control('hold-socket-write'), '');
      const delivered = next(slow, 'message', 10000);
      json(await call('/write'), 200, 'start a slow write');
      await waitForHeldWrite(1);
      await delay(5300);
      assert.equal(slow.readyState, Socket.OPEN, 'a write may take more than five seconds outside parking');
      await unlink(control('hold-socket-write'));
      assert.equal((await delivered)[0].toString(), 'write-finished');
      await writeFile(control('hold-socket-write'), '');
      json(await call('/write'), 200, 'start a write that will block parking');
      await waitForHeldWrite(2);
      const stalledClosed = next(slow, 'close', 12000);
      await advance(afterPendingExpiry + 15 * 60 * 1000 + 3000);
      await stalledClosed;
      const logs = await nodeLogs();
      assert.ok(logs.includes('"cause":"park-write-timeout"'), 'the node closed the write that prevented parking');
      await unlink(control('hold-socket-write'));
    } finally {
      slow.terminate();
    }
    assert.equal((await durableGeneration(cluster, owner.nodeId)).generation, generation);
  } finally {
    ordinary.terminate();
    managed.terminate();
  }
}

// The profiler uses the standard cluster. Its node-level fault runs last.
export const cases = { 'version-provenance': versionProvenance, deployment, 'trial-load-limits': trialLoadLimits,
  'upload-archive-example': uploadArchive,
  'version-upload-limits': versionUploadLimits, 'version-activation-concurrency': versionActivationConcurrency,
  'node-module-verdicts': nodeModuleVerdicts,
  'node-module-guide': nodeModuleGuide,
  'module-registry-selection': moduleRegistrySelection, 'bundle-fs': bundleFs, 'sql-atomicity': sqlAtomicity,
  'invocation-budgets': invocationBudgets, 'd1-invocation-budgets': d1InvocationBudgets, 'cpu-isolation': cpuIsolation,
  'process-replacement': processReplacement, 'log-quota': logQuota,
  'durable-takeover': durableTakeover };

export const webSocketCases = { 'websocket-admission': webSocketAdmission };
export const webSocketAdmissionAccounting = cluster => webSocketAdmission(cluster, { handshakesOnly: true });

const ownershipOptions = {
  nodes: ['node-1', 'node-2', 'node-3'], membership: shortLeaseMembership, holdPeerAcks: false,
};

// Two hosts give the owner one indispensable partner. Keep the
// third node live for forwarding, without a durable process.
const partnerOptions = {
  ...ownershipOptions,
  configureNode: node => node === 'node-3' ? { durableObjects: { processes: 0 } } : {},
};

export const durableGatedCases = {
  'durable-cache-preview': { test: durableCachePreview, weight: 2, holdPeerAcks: false,
    configureNode: () => ({ durableObjects: { processes: 1, peers: 2, diskBytes: previewLimit } }) },
  'durable-drain-traffic': { test: drainTraffic, weight: 2, ...ownershipOptions },
  'durable-drain-finish': { test: drainFinish, ...ownershipOptions },
  'durable-rolling-release': { test: rollingRelease, ...ownershipOptions },
  'durable-change-partners': { test: changePartners, ...partnerOptions },
  'durable-continuation': { test: continuation, ...partnerOptions },
  'durable-sole-return': { test: soleReturn, ...ownershipOptions },
  'durable-retained-facet-return': {
    test: cluster => retainedFacets(cluster, 'return'), singleNode: true, holdPeerAcks: false,
  },
  'durable-retained-facet-departure': {
    test: cluster => retainedFacets(cluster, 'depart'), singleNode: true, holdPeerAcks: false,
  },
  'durable-deleted-facet-return': {
    test: cluster => retainedFacets(cluster, 'delete'), singleNode: true, holdPeerAcks: false,
  },
  'durable-old-directory': { test: oldDirectory, ...ownershipOptions },
  // Both variants create budget-lifetime, but only the first changes its D1 limit.
  'invocation-budget-lifetime': { test: cluster => invocationBudgetLifetime(cluster, true), budgetLifetime },
  'invocation-budget-threaded-background': {
    test: cluster => invocationBudgetLifetime(cluster, false), budgetLifetime, nodes: ['node-1', 'node-2', 'node-3'],
  },
  // The acknowledgement test stalls writes through the shared peer gate.
  'durable-peer-ack': { test: durablePeerAck },
  // The object store pause ends every node's lease; the nodes return in place.
  'durable-store-pause-lease-return': {
    test: cluster => storePauseLeaseReturn(cluster), nodes: ['node-1', 'node-2', 'node-3'], holdPeerAcks: false,
  },
  'durable-store-pause-lease-return-short': {
    test: cluster => storePauseLeaseReturn(cluster, shortLeaseMembership), nodes: ['node-1', 'node-2', 'node-3'],
    holdPeerAcks: false, membership: shortLeaseMembership,
  },
  // A single node: the owner's term has no partners.
  'durable-store-pause-lease-return-single-node': {
    test: cluster => storePauseLeaseReturn(cluster, shortLeaseMembership), nodes: ['node-1'], singleNode: true,
    holdPeerAcks: false, membership: shortLeaseMembership,
  },
  // A client holds a hibernating WebSocket to the object across the pause.
  'durable-store-pause-lease-return-websocket': {
    test: cluster => storePauseLeaseReturn(cluster, shortLeaseMembership, { webSocket: true }),
    nodes: ['node-1', 'node-2', 'node-3'], holdPeerAcks: false, membership: shortLeaseMembership,
  },
  // Only the owner node loses its lease; a successor takes the shard over first.
  'durable-owner-pause-lease-return-short': {
    test: cluster => storePauseLeaseReturn(cluster, shortLeaseMembership, { pause: 'owner' }),
    nodes: ['node-1', 'node-2', 'node-3'], holdPeerAcks: false, membership: shortLeaseMembership,
  },
  // The slow holder needs a recovery relay between the nodes.
  'durable-slow-holder': {
    test: durableSlowHolder, delayRecoveryPeers: true,
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
  },
  // Recovery rotates a child, cuts its durable channel and kills the successor node.
  'durable-threaded-rotation-recovery': { test: durableRotationRecovery, nodes: ['node-1', 'node-2', 'node-3'] },
  // The alarm probe needs the database alarm fixture and rotates the owner process.
  'durable-threaded-database-alarm': {
    test: threadedDatabaseAlarm, nodes: ['node-1', 'node-2', 'node-3'],
    databaseAlarmFixture: true, holdPeerAcks: false,
  },
  'durable-threaded-database-placement': {
    test: threadedDatabasePlacement, nodes: ['node-1', 'node-2'],
    publishPeerPorts: true, controlDurableLifecycle: true, holdPeerAcks: false,
    // Keep a third node for ingress and leave exactly one eligible owner after either kill.
    configureNode: node => node === 'node-3' ? { durableObjects: { processes: 0 } } : {},
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
  },
  // Admission fills a three-home pool while peer acknowledgements are on hold.
  'durable-threaded-database-admission': {
    test: threadedDatabaseAdmission, nodes: ['node-1'],
    controlDurableLifecycle: true, confirmTimeoutMs: 15000,
    configureNode: () => ({ durableObjects: { confirmTimeoutMs: 15000, maxHomes: 3 } }),
  },
  // The drain probe controls the only database owner through its lifecycle gate.
  'durable-threaded-database-owner-drain': {
    test: durableDatabaseOwnerDrain, nodes: ['node-1'], singleNode: true, controlDurableLifecycle: true,
    holdPeerAcks: false,
    nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }),
    configureNode: () => ({ durableObjects: { peers: 0, processes: 1 } }),
  },
  // Reopening needs a trace of idle retirement and loop identity on a two-CPU node.
  'durable-threaded-idle-shared-reopen': {
    test: durableIdleSharedReopen, nodes: ['node-1'], singleNode: true, controlDurableLifecycle: true,
    holdPeerAcks: false,
    nodeComposeResources: { cpus: 2 },
    nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1', COWORKERD_FORWARDING_HEADER_FOR_TEST: '1' }),
    configureNode: () => ({ durableObjects: { peers: 0, processes: 1 } }),
  },
  // All three home reuse cases create the same tenants and expect zero prior home retirements.
  'durable-threaded-home-reuse': {
    test: durableHomeReuse, nodes: ['node-1'], singleNode: true, holdPeerAcks: false,
    controlDurableLifecycle: true,
    nodeComposeResources: { cpus: 2 },
    configureNode: () => ({ durableObjects: { peers: 0, maxHomes: 2 } }),
  },
  'durable-threaded-shared-home-reuse': {
    test: durableHomeReuse, nodes: ['node-1'], singleNode: true, holdPeerAcks: false,
    controlDurableLifecycle: true,
    nodeComposeResources: { cpus: 2 },
    nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }),
    configureNode: () => ({ durableObjects: { peers: 0, maxHomes: 2 } }),
  },
  'durable-threaded-home-wait-placement': {
    test: cluster => durableHomeReuse(cluster, true), nodes: ['node-1'], singleNode: true, holdPeerAcks: false,
    controlDurableLifecycle: true,
    nodeComposeResources: { cpus: 2 },
    nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }),
    configureNode: () => ({ durableObjects: { peers: 0, maxHomes: 2 } }),
  },
  // The credit check holds HTTP response release on the only Object node.
  'durable-threaded-response-credit': {
    test: durableResponseCredit, nodes: ['node-1'], singleNode: true, holdPeerAcks: false,
    controlDurableLifecycle: true,
    configureNode: () => ({ durableObjects: { peers: 0 } }),
  },
  // The SQL refusal check needs a single home already occupied by an Object.
  'durable-threaded-process-selection-refusal': {
    test: durableProcessSelectionRefusal, nodes: ['node-1'], singleNode: true, holdPeerAcks: false,
    controlDurableLifecycle: true,
    configureNode: () => ({
      durableObjects: { peers: 0, maxHomes: 1 },
    }),
  },
  // First calls compete for four homes on a single node without peers.
  'durable-threaded-rolling-first-calls': {
    test: durableRollingFirstCalls, weight: 3, nodes: ['node-1'], singleNode: true, holdPeerAcks: false,
    configureNode: () => ({ durableObjects: { peers: 0, maxHomes: 4 } }),
  },
  // Mixed admission needs a fresh four-home pool for each repetition.
  'durable-threaded-database-admission-mixed': {
    test: threadedDatabaseAdmissionMixed, nodes: ['node-1'],
    singleNode: true, holdPeerAcks: false,
    configureNode: () => ({ durableObjects: { maxHomes: 4 } }),
  },
  // Accounting installs a platform binding for the sql-accounting tenant.
  'durable-threaded-database-accounting': {
    test: threadedDatabaseAccounting, nodes: ['node-1'], holdPeerAcks: false,
    platformFixture: () => [{ worker: 'sql-accounting/object', bindingClass: 'Echo', className: 'PlatformEcho' }],
  },
  // Limit the Object owner to one resident and the database owner to an 8 KiB mailbox.
  'durable-threaded-admission-refusal': {
    test: durableAdmissionRefusal, nodes: ['node-1', 'node-2'],
    controlDurableLifecycle: true, confirmTimeoutMs: 25000,
    configureNode: node => node === 'node-1' ? ({
      durableObjects: { residentObjects: 1, confirmTimeoutMs: 25000 },
    }) : ({}),
    nodeEnvironment: node => node === 'node-2' ? { COWORKERD_DO_TEST_MAILBOX_BYTES: String(refusalTestMailboxBytes) } : {},
  },
  // The reservation probe controls the database owner while checking mailbox release.
  'durable-threaded-copy-reservation-refusal': {
    test: durableCopyReservationRefusal, nodes: ['node-1'],
    controlDurableLifecycle: true, holdPeerAcks: false,
  },
  // The deadline test traces native SQL calls with the peer gate installed.
  'threaded-sql-deadline': {
    test: threadedSqlDeadline, nodes: ['node-1'],
    nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }),
  },
  // The cold registration probe needs a single accepting loop and published peer ports.
  'threaded-sql-cold-registration': {
    test: threadedSqlColdRegistration, nodes: ['node-1'], holdPeerAcks: false, publishPeerPorts: true,
    configureNode: node => ({ durableObjects: { processes: node === 'node-1' ? 1 : 0, peers: 0 } }),
    nodeComposeResources: { cpus: 2 },
    nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '1' }),
  },
  // The cancellation test traces shared SQL sessions with the sandbox disabled.
  'threaded-shared-sql-cancel': {
    test: threadedSharedSqlCancel, nodes: ['node-1'], holdPeerAcks: false,
    nodeEnvironment: () => ({COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1'}),
    configureNode: () => ({sandbox: {mode: 'off', syscalls: {mode: 'off'}}}),
  },
  // The mailbox test needs the owner's default limits without a peer acknowledgement gate.
  'threaded-sql-default-mailbox': {
    test: threadedSqlDefaultMailbox, nodes: ['node-1'], holdPeerAcks: false,
  },
  'threaded-sql-transaction-limit': {
    test: threadedSqlTransactionLimit, nodes: ['node-1'], holdPeerAcks: true,
    // Only the owner uses the small record cap. Its two peers need room to
    // hold the schema record and the boundary record together.
    configureNode: node => node === 'node-1' ? ({
      durableObjects: { peerBufferBytes: sqlWalPeerBufferBytes,
        checkpointBytes: 8 * 1024 * 1024 },
    }) : ({}),
  },
  // The SQL memory limit applies only to the owner with a small checkpoint threshold.
  'threaded-sql-memory-limit': {
    test: threadedSqlMemoryLimit, nodes: ['node-1'], holdPeerAcks: false,
    configureNode: node => node === 'node-1' ? ({
      durableObjects: { checkpointBytes: 65536 },
    }) : ({}),
    nodeEnvironment: node => node === 'node-1' ? { COWORKERD_DO_TEST_SQL_MEMORY_BYTES: '1048576' } : {},
  },
  // The spill test sets separate database and process budgets on the owner.
  'threaded-sql-spill-limit': {
    test: threadedSqlSpillLimit, nodes: ['node-1'], holdPeerAcks: false,
    configureNode: node => node === 'node-1' ? ({
      sandbox: { mode: 'off' },
      durableObjects: { sqlDatabaseSpillBytes, sqlProcessSpillBytes,
        checkpointBytes: 32 * 1024 * 1024 },
    }) : ({}),
  },
  // The Object SQLite heap check requires its own memory limit on the single owner.
  'durable-threaded-object-sqlite-heap': {
    test: threadedObjectSqlHeap, nodes: ['node-1'],
    singleNode: true, controlDurableLifecycle: true, holdPeerAcks: false,
    configureNode: () => ({ durableObjects: { processes: 1, peers: 0 } }),
    nodeEnvironment: () => ({ COWORKERD_DO_TEST_OBJECT_SQL_MEMORY_BYTES: '1048576' }),
  },
  // The Object probe needs a dedicated process memory budget without lifecycle controls.
  'durable-threaded-object-sqlite-process-memory': {
    test: threadedObjectSqlProcessMemory, nodes: ['node-1'], singleNode: true, holdPeerAcks: false,
    configureNode: () => ({
      processPool: { count: 1, inFlightLimit: 16, threadedMemoryBytes: 112 * 1024 ** 2 },
      durableObjects: { processes: 1, peers: 0 },
    }),
  },
  // The SQL probe also needs lifecycle controls on the memory-limited process.
  'threaded-sql-process-memory': {
    test: threadedSqlProcessMemory, nodes: ['node-1'],
    singleNode: true, controlDurableLifecycle: true, holdPeerAcks: false,
    configureNode: () => ({
      processPool: { count: 1, inFlightLimit: 16, threadedMemoryBytes: 112 * 1024 ** 2 },
      durableObjects: { processes: 1, peers: 0 },
    }),
  },
  // CLI parity creates the same sql-test tenant as the regular project.
  'threaded-sql-cli-parity': {
    test: threadedSqlCliParity, nodes: ['node-1', 'node-2', 'node-3'],
    holdPeerAcks: false,
    configureNode: () => ({ durableObjects: { segmentIntervalMs: 1000 } }),
  },
  // Takeover kills the owner with writes still in flight.
  'durable-threaded-takeover': { test: durableTakeover, nodes: ['node-1', 'node-2', 'node-3'] },
  'durable-platform-definition': {
    test: threadedPlatformDefinition, nodes: ['node-1', 'node-2', 'node-3'], controlDurableLifecycle: true,
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
    platformFixture: node => ['platform-first/object', 'platform-second/object'].flatMap(worker => [
      // Each node deliberately forwards a different class name for the same namespace.
      ...['Record', 'Probe'].map(bindingClass => ({ worker, bindingClass, className: `PlatformStore${node.at(-1)}` })),
      { worker, bindingClass: 'Echo', className: 'PlatformEcho' },
    ]),
  },
  // Both fence tests hold peer acknowledgements and pause the owner to force a takeover.
  'durable-threaded-fence': {
    test: durableThreadedFence, nodes: ['node-1', 'node-2', 'node-3'],
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
    confirmTimeoutMs: 25000,
  },
  'durable-threaded-alarm-fence': {
    test: threadedAlarmTakeover, weight: 2, nodes: ['node-1', 'node-2', 'node-3'],
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
    confirmTimeoutMs: 25000,
  },
  // Migration needs a dedicated version drain timeout on all three nodes.
  'durable-threaded-migration': {
    test: threadedClassMigration, nodes: ['node-1', 'node-2', 'node-3'], versionDrainTimeoutMs: 10000,
  },
  // The hibernation test pauses a node under short membership timeouts.
  'durable-threaded-hibernation': {
    test: threadedSocketHibernation, nodes: ['node-1', 'node-2', 'node-3'],
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 200 },
  },
  // The frame check reduces the entire node's socket frame budget to eight bytes.
  'durable-threaded-socket-frame-budget': {
    test: threadedSocketFrameBudget, nodes: ['node-1'], singleNode: true, holdPeerAcks: false, controlDurableLifecycle: true,
    configureNode: () => ({ durableObjects: { peers: 0, socketFrameBytesPerNode: 8 } }),
  },
  // Socket retirement controls the lifecycle of all three potential owners.
  'durable-threaded-retirement': {
    test: threadedSocketRetirement, nodes: ['node-1', 'node-2', 'node-3'], controlDurableLifecycle: true,
  },
  // An upload holds the ordinary process in drain while the owner queues another rotation.
  'durable-threaded-unconfirmed-close': {
    test: durableUnconfirmedClose, nodes: ['node-1'], controlDurableLifecycle: true, confirmTimeoutMs: 10000,
  },
};
