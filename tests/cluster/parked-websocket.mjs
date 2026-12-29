import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { lstat, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { text } from 'node:stream/consumers';
import { setTimeout as delay } from 'node:timers/promises';
import { waitForDurableMembership } from './cases.mjs';
import { crashChild, eventually, json, request } from './cluster.mjs';

const connectionSignal = cluster => AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]);

export const parkedWorkerOptions = { wrangler: {
  migrations: [{ tag: 'v1', new_sqlite_classes: ['Receiver'] }],
  durable_objects: { bindings: [{ name: 'RECEIVER', class_name: 'Receiver' }] },
} };

export const parkedWorker = `
  import { DurableObject } from 'cloudflare:workers';
  export class Receiver extends DurableObject {
    actor = crypto.randomUUID();
    sequence = 0;
    release;
    fetch(request) {
      const url = new URL(request.url);
      if (url.pathname.endsWith('/home-health')) return new Response('home ready');
      if (url.pathname.endsWith('/close-sockets')) {
        for (const socket of this.ctx.getWebSockets()) socket.close(1000, 'object closes during deferral');
        return new Response(null, { status: 204 });
      }
      if (url.pathname.endsWith('/home-close')) {
        return this.ctx.storage.get('observed-close').then(record =>
          Response.json({ record, sockets: this.ctx.getWebSockets().length }));
      }
      const hold = url.pathname.endsWith('/hold');
      if (url.pathname.endsWith('/release')) {
        if (!this.release) return new Response('no hold', { status: 409 });
        this.release();
        this.release = undefined;
        return new Response(null, { status: 204 });
      }
      if (hold || url.searchParams.has('hold')) {
        if (this.release) return new Response('already held', { status: 409 });
        const pending = new Promise(resolve => { this.release = resolve; });
        this.ctx.waitUntil(pending);
      }
      if (hold) return new Response(null, { status: 204 });
      const [client, socket] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(socket, ['retained']);
      socket.serializeAttachment(url.searchParams.has('observe-close')
        ? { attached: true, observeClose: true } : { attached: true });
      this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('tick', 'tock'));
      return new Response(null, { status: 101, webSocket: client, headers: { 'x-actor': this.actor } });
    }
    webSocketMessage(socket, data) {
      socket.send(JSON.stringify({ actor: this.actor, sequence: ++this.sequence,
        data: typeof data === 'string' ? data : Array.from(new Uint8Array(data)),
        attachment: socket.deserializeAttachment(), tags: this.ctx.getTags(socket) }));
    }
    webSocketClose(socket, code, reason, wasClean) {
      if (wasClean) socket.close(code, reason);
      if (socket.deserializeAttachment()?.observeClose) {
        return this.ctx.storage.get('observed-close').then(previous => this.ctx.storage.put('observed-close',
          { code, wasClean, events: (previous?.events ?? 0) + 1 }));
      }
    }
  }
  export default { async fetch(request, env) {
    if (new URL(request.url).pathname.endsWith('/health')) return new Response('ready');
    const reply = await env.RECEIVER.getByName('same-object').fetch(request);
    if (reply.status !== 101) return reply;
    const socket = reply.webSocket;
    if (new URL(request.url).searchParams.has('listen')) {
      const listener = () => {};
      socket.addEventListener('message', listener);
      socket.removeEventListener('message', listener);
    }
    const headers = new Headers(reply.headers);
    headers.set('x-upgrade-source', 'ordinary-response');
    return new Response(null, { status: 101, headers, webSocket: socket });
  } };
`;

export async function setParkedHomeHold(endpoint, enabled, signal) {
  const action = enabled ? 'hold' : 'release';
  const url = new URL(endpoint);
  url.pathname = url.pathname.replace(/\/$/, '') + '/' + action;
  url.protocol = 'http:';
  const response = await fetch(url, { headers: { connection: 'close' }, signal });
  assert.equal(response.status, 204, action + ' the home');
}

async function observedDisconnect(cluster, home, endpoint) {
  const url = new URL(endpoint.pathname.replace(/\/$/, '') + '/home-close' + endpoint.search, cluster.urls[home]);
  await eventually('the Durable Object records one abnormal close and removes its socket', async () => {
    const response = await fetch(url, { signal: cluster.signal });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { record: { code: 1006, wasClean: false, events: 1 }, sockets: 0 });
    assert.equal((await cluster.state(home)).webSockets.parked, 0);
  });
}

export async function parkedWebSocketLifecycle(cluster) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const [node] = cluster.nodes;
  const expectLateHandoff = process.env.COWORKERD_TEST_SOCKET_HANDOFF_LATE === '1';
  const expectHandoff = expectLateHandoff || process.env.COWORKERD_TEST_SOCKET_HANDOFF_COMMIT === '1';
  const expectProof = expectHandoff || process.env.COWORKERD_TEST_SOCKET_HANDOFF_PROOF === '1';
  const tenant = await cluster.tenant('parked-lifecycle');
  await cluster.deploy(tenant, 'socket', parkedWorker, parkedWorkerOptions);
  const path = `/${tenant.name}/socket`;
  const health = async () => assert.deepEqual(await request(cluster.urls[node], path + '/health'),
    { status: 200, text: 'ready' });
  await eventually('the ordinary Worker is ready', health);

  const url = new URL(path + '/?hold', cluster.urls[node]);
  url.protocol = 'ws:';
  const ackGate = expectLateHandoff ? join(cluster.durableLifecycleGate, 'hold-socket-handoff-ack') : null;
  if (ackGate) await writeFile(ackGate, '');
  const ws = new WebSocket(url, { handshakeTimeout: 10000, perMessageDeflate: false });
  ws.on('error', () => {});
  const next = event => once(ws, event, { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]) });
  let originalActor;
  let upgradeSource;
  ws.once('upgrade', response => {
    originalActor = response.headers['x-actor'];
    upgradeSource = response.headers['x-upgrade-source'];
    assert.equal(response.headers['x-coworkerd-managed-socket'], undefined);
  });

  const assertReply = (reply, data, sequence) => {
    assert.ok(typeof reply.actor === 'string' && reply.actor.length > 0, 'reply identifies its actor');
    assert.notEqual(reply.actor, originalActor, 'the upgrade actor has retired');
    assert.deepEqual(reply, { actor: reply.actor, sequence, data, attachment: { attached: true }, tags: ['retained'] });
  };
  const send = async data => {
    const reply = next('message');
    ws.send(data);
    return JSON.parse((await reply)[0].toString());
  };

  const roles = (open, parked, roots) => eventually('socket places and home residency settle', async () => {
    const state = await cluster.state(node);
    const { webSockets } = state;
    assert.equal(webSockets.inUse, open, 'ingress place');
    assert.equal(webSockets.ingress.open, open, 'ingress relay');
    assert.equal(webSockets.parked, parked, 'parked transport');
    assert.equal(webSockets.homeFrames.reservedBytes, 0, 'frame credit returned');
    if (open === 0) assert.equal(webSockets.execution.open, 0, 'execution relays released');
    const ready = processClass => state.processes.entries.find(row => row.processClass === processClass && row.state === 'ready');
    const ordinary = ready('ordinary');
    const durable = ready('durable');
    assert.equal(ordinary?.inFlight, 0, 'ordinary node admission returned');
    assert.equal(durable?.lifecycle?.durableAdmission?.residentRoots, roots, 'resident roots');
    if (roots === 0) assert.equal(durable.lifecycle.durableAdmission.homeSessions, 0, 'home sessions');
    return state;
  }, { timeout: 25000 });

  try {
    await next('open');
    assert.ok(originalActor);
    assert.equal(upgradeSource, 'ordinary-response');
    await roles(1, 0, 1);
    const managedOpen = await eventually('find the durable relay in the upgrade log', async () => {
      const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
      const open = logs.split('\n').filter(line => line.startsWith('[websocket] '))
        .map(line => JSON.parse(line.slice('[websocket] '.length)))
        .find(event => event.event === 'open' && event.workerId === tenant.name + '/socket' &&
            event.role === 'execution' && /^d\d/.test(event.processId));
      assert.ok(open?.invocationId);
      return open;
    });
    const route = () => request(cluster.urls[node], '/__coworkerd/state?managedSocket=' + managedOpen.invocationId,
      { token: cluster.management });
    let activeRoute = json(await route(), 200, 'active WebSocket route');
    if (ackGate) {
      assert.equal(activeRoute.route, 'managed');
      const earlierReply = next('message');
      ws.send('before the boundary');
      assert.equal(JSON.parse((await earlierReply)[0].toString()).data, 'before the boundary');
      ws.send('partially received ', { fin: false });
      await rm(ackGate);
      activeRoute = await eventually('the local route commits after 101', async () => {
        const current = json(await route(), 200, 'late WebSocket route');
        assert.equal(current.route, 'local-handoff');
        return current;
      }, { timeout: 2500, interval: 25 });
      const reply = next('message');
      ws.send('frame', { fin: true });
      assert.equal(JSON.parse((await reply)[0].toString()).data, 'partially received frame');
    }
    assert.equal(activeRoute.id, managedOpen.invocationId);
    if (expectHandoff) assert.equal(activeRoute.route, 'local-handoff');
    else if (!expectProof) assert.equal(activeRoute.route, 'managed');
    assert.equal(activeRoute.parked, false);
    assert.match(activeRoute.processId, /^d\d/);
    if (expectHandoff) {
      const settlement = await eventually(
        'the ordinary native request completes while the socket and its home stay open', async () => {
          const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
          const completions = logs.split('\n').filter(line => line.startsWith('[phase-time] '))
            .map(line => JSON.parse(line.slice('[phase-time] '.length)));
          const ordinary = completions.filter(event => event.treeId === managedOpen.treeId && /^p\d/.test(event.processId));
          if (ordinary.some(event => event.stage === 'websocket-accepting-open')) {
            assert.equal(ordinary.filter(event => event.stage === 'websocket-accepting-handoff').length, 1,
              'the accepting owner committed this exact socket once');
          }
          const settled = ordinary.find(event => event.stage === 'websocket-workerd-complete' ||
            event.stage === 'websocket-workerd-handoff-disconnected');
          assert.ok(settled, `no native settlement in ${JSON.stringify(ordinary)}`);
          return settled;
        }, { timeout: 6000 });
      console.log('Ordinary socket bridge settlement:', JSON.stringify(settlement));
    }
    await setParkedHomeHold(url, false, AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]));
    const parked = await roles(1, 1, 0);
    if (expectProof) {
      assert.equal(parked.webSockets.handoffProofs.matched, 1);
    }
    if (expectHandoff) {
      assert.equal(parked.webSockets.handoffDispositions['local-committed'], 1);
      if (expectLateHandoff) assert.equal(parked.webSockets.handoffDispositions['local-committed-after-101'], 1);
      assert.equal(parked.webSockets.execution.open, 1, 'the ordinary relay retired while the socket stayed open');
      const ordinary = parked.processes.entries.find(
        row => row.processClass === 'ordinary' && row.state === 'ready');
      await crashChild(cluster, node, ordinary);
    }
    const parkedRoute = json(await route(), 200, 'parked WebSocket route');
    assert.deepEqual(parkedRoute, { ...activeRoute, parked: true, processId: '' });
    await health();

    const automatic = next('message');
    ws.send('tick');
    assert.equal((await automatic)[0].toString(), 'tock');
    assert.equal((await roles(1, 1, 0)).webSockets.socketWakes, parked.webSockets.socketWakes);

    const replies = [];
    const receive = data => replies.push(data.toString());
    ws.on('message', receive);
    try {
      ws.send('first');
      ws.send(Buffer.from([0, 128, 255]));
      await eventually('both frames arrive in order after adoption', () => assert.equal(replies.length, 2));
    } finally {
      ws.off('message', receive);
    }
    const [first, second] = replies.map(reply => JSON.parse(reply));
    assertReply(first, 'first', 1);
    // The relay orders frames, and the home can park again between deliveries.
    const sameActor = first.actor === second.actor;
    assertReply(second, [0, 128, 255], sameActor ? 2 : 1);
    const afterBurst = await roles(1, 1, 0);
    assert.equal(afterBurst.webSockets.socketWakes - parked.webSockets.socketWakes, sameActor ? 1 : 2);

    const separatedFirst = await send('before re-parking');
    assertReply(separatedFirst, 'before re-parking', 1);
    assert.notEqual(separatedFirst.actor, second.actor, 'the burst actor has retired');
    const reparked = await roles(1, 1, 0);
    assert.equal(reparked.webSockets.socketWakes - afterBurst.webSockets.socketWakes, 1);

    const separatedSecond = await send(Buffer.from([255, 128, 0]));
    assertReply(separatedSecond, [255, 128, 0], 1);
    assert.notEqual(separatedSecond.actor, separatedFirst.actor, 'a new actor handles the next frame after re-parking');
    const beforeClose = await roles(1, 1, 0);
    assert.equal(beforeClose.webSockets.socketWakes - reparked.webSockets.socketWakes, 1);

    const closed = next('close');
    ws.close(1000, 'parked-close');
    const [code, reason] = await closed;
    assert.deepEqual([code, reason.toString()], [1000, 'parked-close']);
    await roles(0, 0, 0);
    assert.equal(json(await route(), 404, 'closed WebSocket route').code, 'WEBSOCKET_NOT_FOUND');
    await health();
  } finally {
    if (ackGate) await rm(ackGate, { force: true });
    ws.terminate();
  }

  if (expectProof) {
    const fallbackUrl = new URL(url);
    fallbackUrl.search = '?listen';
    const fallback = new WebSocket(fallbackUrl, { handshakeTimeout: 10000, perMessageDeflate: false });
    const nextFallback = event => once(fallback, event,
      { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]) });
    fallback.on('error', () => {});
    try {
      await nextFallback('open');
      const reply = nextFallback('message');
      fallback.send('listener observed');
      assert.equal(JSON.parse((await reply)[0].toString()).data, 'listener observed');
      const closed = nextFallback('close');
      fallback.close(1000, 'fallback-close');
      const [code, reason] = await closed;
      assert.deepEqual([code, reason.toString()], [1000, 'fallback-close']);
      const released = await roles(0, 0, 0);
      assert.equal(released.webSockets.handoffProofs.matched, 1, 'a removed listener cannot restore eligibility');
      if (expectHandoff) assert.equal(released.webSockets.handoffDispositions['local-committed'], 1);
    } finally {
      fallback.terminate();
    }
  }

  if (ackGate) {
    await writeFile(ackGate, '');
    const closeUrl = new URL(url);
    closeUrl.search = '';
    const closing = new WebSocket(closeUrl, { handshakeTimeout: 10000, perMessageDeflate: false });
    const options = { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]) };
    closing.on('error', () => {});
    try {
      await once(closing, 'open', options);
      const closed = once(closing, 'close', options);
      closing.close(1000, 'before-ack');
      const [code, reason] = await closed;
      assert.deepEqual([code, reason.toString()], [1000, 'before-ack']);
      await rm(ackGate);
      const released = await roles(0, 0, 0);
      assert.equal(released.webSockets.handoffDispositions['local-committed-after-101'], 1);
    } finally {
      await rm(ackGate, { force: true });
      closing.terminate();
    }

    const cancelGate = join(cluster.durableLifecycleGate, 'cancel-committed-local-exchange');
    const canceledUrl = new URL(url);
    canceledUrl.search = '?observe-close';
    await writeFile(cancelGate, '');
    const committedBefore = (await cluster.state(node)).webSockets.handoffDispositions['local-committed'];
    const canceled = new WebSocket(canceledUrl, { handshakeTimeout: 10000, perMessageDeflate: false });
    canceled.on('error', () => {});
    const nextCanceled = event => once(canceled, event,
      { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
    try {
      await nextCanceled('open');
      await eventually('the cancelable local exchange commits and parks', async () => {
        const { webSockets } = await cluster.state(node);
        assert.equal(webSockets.handoffDispositions['local-committed'], committedBefore + 1);
        assert.equal(webSockets.parked, 1);
      });
      const canceledClose = nextCanceled('close');
      await rm(cancelGate);
      assert.equal((await canceledClose)[0], 1006);
      await observedDisconnect(cluster, node, canceledUrl);
      await health();
    } finally {
      await rm(cancelGate, { force: true });
      canceled.terminate();
    }

    const retiredGate = join(cluster.durableLifecycleGate, 'hold-retired-socket-relay');
    const raceUrl = new URL(url);
    raceUrl.search = '';
    for (const action of ['crash', 'drain']) {
      await writeFile(ackGate, '');
      await writeFile(retiredGate, '');
      const before = (await cluster.state(node)).webSockets.handoffDispositions['local-committed-after-101'];
      const racing = new WebSocket(raceUrl, { handshakeTimeout: 10000, perMessageDeflate: false });
      racing.on('error', () => {});
      const nextRacing = event => once(racing, event,
        { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
      try {
        await nextRacing('open');
        await rm(ackGate);
        const retired = await eventually('the late commit retains the retired relay during the lifecycle action', async () => {
          const state = await cluster.state(node);
          assert.equal(state.webSockets.handoffDispositions['local-committed-after-101'], before + 1);
          assert.equal(state.webSockets.execution.open, 2);
          const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
          assert.match(logs, /\[websocket-test\] retired ordinary relay held/);
          return state.processes.entries.find(row => row.processClass === 'ordinary' && row.state === 'ready');
        });
        const closed = nextRacing('close');
        if (action === 'crash') {
          await crashChild(cluster, node, retired);
          const message = nextRacing('message');
          racing.send('the former process has crashed');
          assert.equal(JSON.parse((await message)[0].toString()).data, 'the former process has crashed');
          racing.close(1000, 'crash preserved the socket');
          assert.deepEqual((await closed).map((value, i) => i ? value.toString() : value),
            [1000, 'crash preserved the socket']);
          await rm(retiredGate);
          await eventually('both local socket relays retire', async () =>
            assert.equal((await cluster.state(node)).webSockets.execution.open, 0));
        } else {
          const response = await request(cluster.urls[node], '/__coworkerd/drain', { method: 'POST', token: cluster.management });
          assert.equal(response.status, 200);
          assert.deepEqual((await closed).map((value, i) => i ? value.toString() : value), [1001, 'the node is draining']);
        }
      } finally {
        await Promise.all([ackGate, retiredGate].map(gate => rm(gate, { force: true })));
        racing.terminate();
      }
    }
  }
}

export async function forwardedParkedWebSocketHandoff(cluster) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const [ingress, home] = cluster.nodes;
  const tenant = await cluster.tenant('parked-forwarded');
  const scores = (key, node) => createHash('sha256').update(`${key}\0${node}`).digest().readBigUInt64BE();
  const placedOnHome = key => cluster.nodes.every(node => node === home || scores(key, home) > scores(key, node));
  const name = Array.from({ length: 64 }, (_, index) => 'worker-' + index)
    .find(candidate => placedOnHome(`${tenant.name}/${candidate}`));
  assert.ok(name);
  await cluster.deploy(tenant, name, parkedWorker.replace("getByName('same-object')",
    "getByName(new URL(request.url).searchParams.get('name'))"), parkedWorkerOptions);
  const path = `/${tenant.name}/${name}`;
  const { namespaceId, shards } = await cluster.api(`${tenant.path}/workers/${name}/namespaces/Receiver`,
    { token: tenant.token });
  const objects = Array.from({ length: 64 }, (_, index) => 'object-' + index).filter(candidate => {
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(candidate).digest();
    return placedOnHome(`${namespaceId}/${id.readBigUInt64BE() % BigInt(shards)}`);
  }).slice(0, 3);
  assert.equal(objects.length, 3);
  const object = objects[0];
  await eventually('the ordinary Worker has an execution peer', async () => {
    const [placement] = json(await request(cluster.urls[ingress],
      '/__coworkerd/placement?workers=' + tenant.name + '/' + name, { token: cluster.management }), 200, 'placement');
    assert.equal(placement.home, home);
  });
  const readyOrdinary = state => state.processes.entries.find(
    row => row.processClass === 'ordinary' && row.state === 'ready');
  assert.deepEqual(await request(cluster.urls[ingress], path + '/health'), { status: 200, text: 'ready' });
  const warmed = await eventually('the warm-up and load check have finished', async () => {
    const state = await cluster.state(home);
    const ordinary = readyOrdinary(state);
    assert.ok(ordinary?.contextsCompleted > 0);
    assert.ok(ordinary.lifecycle.copyOwners.every(owner => owner.inFlight === 0));
    assert.equal(state.processes.nativeExecutionMemory.attemptBytes, 0);
    return { contexts: ordinary.openContexts, completed: ordinary.contextsCompleted,
      attemptBytes: state.processes.nativeExecutionMemory.attemptBytes };
  });
  const url = new URL(path, cluster.urls[ingress]);
  url.searchParams.set('name', object);
  url.protocol = 'ws:';
  const ackGate = cluster.durableLifecycleGate && join(cluster.durableLifecycleGate, 'hold-socket-handoff-ack');
  if (ackGate) await writeFile(ackGate, '');
  const socket = new WebSocket(url, { handshakeTimeout: 10000, perMessageDeflate: false });
  const additional = [];
  const next = event => once(socket, event,
    { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]) });
  socket.on('error', () => {});
  try {
    await next('open');
    const managed = await eventually('the durable socket opens on the execution peer', async () => {
      const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', home]);
      const open = logs.split('\n').filter(line => line.startsWith('[websocket] '))
        .map(line => JSON.parse(line.slice('[websocket] '.length)))
        .find(row => row.event === 'open' && row.role === 'execution' &&
          row.workerId === tenant.name + '/' + name && /^d\d/.test(row.processId));
      assert.ok(open?.invocationId);
      return open;
    });
    const socketRoute = async () => json(await request(cluster.urls[home],
      '/__coworkerd/state?managedSocket=' + managed.invocationId,
      { token: cluster.management }), 200, 'forwarded route').route;
    if (ackGate) {
      assert.equal(await socketRoute(), 'managed');
      const original = next('message');
      socket.send('before the peer boundary');
      assert.equal(JSON.parse((await original)[0].toString()).data, 'before the peer boundary');
      await rm(ackGate);
    }
    await eventually('the execution peer owns the handed-off socket', async () =>
      assert.equal(await socketRoute(), 'forwarded-handoff'));
    const states = await eventually('the ordinary peer bridge settles while the ingress relay stays open', async () => {
      const [front, back] = await Promise.all([cluster.state(ingress), cluster.state(home)]);
      assert.equal(front.webSockets.inUse, 1);
      assert.equal(front.webSockets.ingress.open, 1);
      assert.equal(back.webSockets.inUse, 0);
      assert.equal(back.webSockets.execution.open, 1);
      assert.equal(back.webSockets.handoffDispositions['forwarded-committed'], 1);
      if (ackGate) assert.equal(back.webSockets.handoffDispositions['forwarded-committed-after-101'], 1);
      const ordinary = readyOrdinary(back);
      const nativeState = { openContexts: ordinary?.openContexts, contextsCompleted: ordinary?.contextsCompleted,
        copyOwners: ordinary?.lifecycle?.copyOwners, residentWorkers: ordinary?.lifecycle?.residentWorkers,
        memory: back.processes.nativeExecutionMemory };
      const details = JSON.stringify({ warmed, current: nativeState });
      assert.equal(ordinary?.openContexts, warmed.contexts, 'the ordinary context returns to baseline: ' + details);
      assert.equal(ordinary?.contextsCompleted, warmed.completed + 1, 'the upgrade context is complete: ' + details);
      assert.ok(ordinary.lifecycle.copyOwners.every(owner => owner.inFlight === 0), 'the copy is idle: ' + details);
      assert.equal(back.processes.nativeExecutionMemory.attemptBytes, warmed.attemptBytes,
        'the opening attempt bytes return to baseline: ' + details);
      const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', home]);
      assert.ok(logs.split('\n').filter(line => line.startsWith('[phase-time] '))
        .map(line => JSON.parse(line.slice('[phase-time] '.length)))
        .some(row => row.treeId === managed.treeId && /^p\d/.test(row.processId) &&
          ['websocket-workerd-handoff-disconnected', 'websocket-workerd-complete'].includes(row.stage)));
      return back;
    });
    // Keep several independent parked relays alive together. No ordinary
    // report reservation may accumulate per socket on their execution peer.
    for (const object of objects.slice(1)) {
      const otherUrl = new URL(url);
      otherUrl.searchParams.set('name', object);
      const other = new WebSocket(otherUrl, { handshakeTimeout: 10000, perMessageDeflate: false });
      additional.push(other);
      other.on('error', () => {});
      await once(other, 'open', { signal: connectionSignal(cluster) });
    }
    await eventually('all parked peer sockets release their ordinary report reservations', async () => {
      const [front, back] = await Promise.all([cluster.state(ingress), cluster.state(home)]);
      assert.equal(front.webSockets.ingress.open, objects.length);
      assert.equal(back.webSockets.execution.open, objects.length);
      assert.equal(back.webSockets.handoffDispositions['forwarded-committed'], objects.length);
      assert.equal(back.processes.nativeExecutionMemory.attemptBytes, 0);
      const ordinary = readyOrdinary(back);
      assert.equal(ordinary.openContexts, warmed.contexts);
      assert.equal(ordinary.contextsCompleted, warmed.completed + objects.length);
      assert.ok(ordinary.lifecycle.copyOwners.every(owner => owner.inFlight === 0));
    });
    const ordinary = readyOrdinary(states);
    await crashChild(cluster, home, ordinary);
    const message = next('message');
    socket.send('through the existing peer leg');
    assert.equal(JSON.parse((await message)[0].toString()).data, 'through the existing peer leg');
    const closed = next('close');
    socket.close(1000, 'forwarded-close');
    const [code, reason] = await closed;
    assert.deepEqual([code, reason.toString()], [1000, 'forwarded-close']);
    for (const other of additional) {
      const echoed = once(other, 'message', { signal: connectionSignal(cluster) });
      other.send('survives ordinary crash');
      assert.equal(JSON.parse((await echoed)[0].toString()).data, 'survives ordinary crash');
      const closed = once(other, 'close', { signal: connectionSignal(cluster) });
      other.close(1000, 'forwarded-close');
      assert.equal((await closed)[0], 1000);
    }
    await eventually('the ingress place and both relays are released', async () => {
      const [front, back] = await Promise.all([cluster.state(ingress), cluster.state(home)]);
      assert.equal(front.webSockets.inUse, 0);
      assert.equal(front.webSockets.ingress.open, 0);
      assert.equal(back.webSockets.execution.open, 0);
    });
  } finally {
    if (ackGate) await rm(ackGate, { force: true });
    socket.terminate();
    for (const other of additional) other.terminate();
  }

  if (ackGate) {
    const disconnectedUrl = new URL(url);
    disconnectedUrl.searchParams.set('observe-close', '');
    const dropped = new WebSocket(disconnectedUrl, { handshakeTimeout: 10000, perMessageDeflate: false });
    dropped.on('error', () => {});
    const nextDropped = event => once(dropped, event,
      { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(20000)]) });
    try {
      await nextDropped('open');
      await eventually('the forwarded socket commits and parks on its surviving execution peer', async () => {
        const state = await cluster.state(home);
        assert.equal(state.webSockets.handoffDispositions['forwarded-committed'], objects.length + 1);
        assert.equal(state.webSockets.parked, 1);
        assert.equal(state.webSockets.execution.open, 1);
      });
      const closed = nextDropped('close');
      await cluster.compose(['kill', '-s', 'SIGKILL', ingress]);
      assert.equal((await closed)[0], 1006);
      await observedDisconnect(cluster, home, disconnectedUrl);
      assert.equal((await cluster.state(home)).webSockets.execution.open, 0);
    } finally {
      dropped.terminate();
    }
  }
}

export async function parkedWebSocketHomePeerProof(cluster, forwarded = false, peerCapable = true) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const [ingress, home, peer] = cluster.nodes;
  const execution = forwarded ? peer : ingress;
  const tenant = await cluster.tenant(forwarded ? 'parked-two-peers' : 'parked-home-peer');
  await waitForDurableMembership(cluster);
  const rank = (key, node) => createHash('sha256').update(`${key}\0${node}`).digest().readBigUInt64BE();
  const placedOn = (key, owner) => cluster.nodes.every(node => node === owner || rank(key, owner) > rank(key, node));
  const worker = forwarded ? Array.from({ length: 64 }, (_, n) => 'socket-' + n)
    .find(candidate => placedOn(`${tenant.name}/${candidate}`, execution)) : 'socket';
  assert.ok(worker);
  await cluster.deploy(tenant, worker, parkedWorker.replace("getByName('same-object')",
    "getByName(new URL(request.url).searchParams.get('name'))"), parkedWorkerOptions);
  const { namespaceId, shards } = await cluster.api(`${tenant.path}/workers/${worker}/namespaces/Receiver`,
    { token: tenant.token });
  const object = Array.from({ length: 64 }, (_, index) => 'object-' + index).find(candidate => {
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(candidate).digest();
    const key = `${namespaceId}/${id.readBigUInt64BE() % BigInt(shards)}`;
    return placedOn(key, home);
  });
  assert.ok(object);
  const httpUrl = new URL(`/${tenant.name}/${worker}/`, cluster.urls[ingress]);
  httpUrl.searchParams.set('name', object);
  await setParkedHomeHold(httpUrl, true, cluster.signal);
  await setParkedHomeHold(httpUrl, false, cluster.signal);
  const ackGate = join(cluster.durableLifecycleGate, 'hold-socket-handoff-ack');
  const duplicateGate = join(cluster.durableLifecycleGate, 'duplicate-socket-handoff-ack');
  const dropGate = join(cluster.durableLifecycleGate, 'drop-socket-handoff-ack');
  const replayGate = join(cluster.durableLifecycleGate, 'check-replayed-socket-proof');
  const releaseGate = join(cluster.durableLifecycleGate, 'hold-socket-handoff-release');
  const proofs = async () => (await cluster.state(execution)).webSockets.handoffProofs;
  const disposition = forwarded ? 'two-peers-committed' : 'home-peer-committed';
  const readyOrdinary = state => state.processes.entries.find(
    row => row.processClass === 'ordinary' && row.state === 'ready');
  const readyHome = state => state.processes.entries.find(
    row => row.processClass === 'durable' && row.state === 'ready');
  const crashHome = async () => {
    const owner = readyHome(await cluster.state(home));
    assert.ok(owner);
    await crashChild(cluster, home, owner);
    return owner;
  };
  const warmed = await eventually('the opening calls have settled on both nodes', async () => {
    const [exec, durable] = await Promise.all([cluster.state(execution), cluster.state(home)]);
    const ordinary = readyOrdinary(exec);
    assert.ok(ordinary?.contextsCompleted > 0);
    assert.ok(ordinary.lifecycle.copyOwners.every(owner => owner.inFlight === 0));
    // The home can still be releasing its warm-up attempt after the ordinary call completes.
    assert.equal(durable.processes.nativeExecutionMemory.attemptBytes, 0);
    return { open: ordinary.openContexts, completed: ordinary.contextsCompleted,
      homeBytes: durable.processes.nativeExecutionMemory.attemptBytes, inbound: durable.peerInbound };
  });

  async function runUpgrade(path, duringUpgrade, closeFromHome, abortClient = false) {
    const url = new URL(httpUrl);
    url.protocol = 'ws:';
    if (path === 'listened') url.searchParams.set('listen', '1');
    const socket = new WebSocket(url, { handshakeTimeout: 10000, perMessageDeflate: false });
    socket.on('error', () => {});
    const next = event => once(socket, event,
      { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]) });
    try {
      const [[response]] = await Promise.all([next('upgrade'), next('open')]);
      assert.equal(response.statusCode, 101);
      assert.equal(response.headers['x-coworkerd-managed-socket'], undefined);
      assert.equal(response.headers['x-upgrade-source'], 'ordinary-response');
      async function echo(text) {
        const message = next('message');
        socket.send(text);
        const reply = JSON.parse((await message)[0].toString());
        assert.equal(reply.data, text);
        return reply;
      }
      await echo(path + ' before receipt');
      await duringUpgrade(echo, socket);
      await echo(path + ' after receipt decision');
      const closed = next('close');
      if (closeFromHome) await closeFromHome();
      else if (abortClient) socket.terminate();
      else socket.close(1000, 'peer proof test');
      const [code, reason] = await closed;
      const expected = closeFromHome ? [1011, 'RESULT_UNCERTAIN'] :
        abortClient ? [1006, ''] : [1000, 'peer proof test'];
      assert.deepEqual([code, reason.toString()], expected, path);
      await eventually('both nodes release the completed WebSocket', async () => {
        const [front, exec, durable] = await Promise.all([cluster.state(ingress), cluster.state(execution), cluster.state(home)]);
        assert.equal(front.webSockets.inUse, 0);
        assert.equal(exec.webSockets.execution.open, 0);
        assert.equal(durable.webSockets.execution.open, 0);
      });
    } catch (error) {
      console.error(`Parked WebSocket scenario ${path} failed (ingress ${ingress}, execution ${execution}, home ${home})`);
      throw error;
    } finally {
      socket.terminate();
    }
  }

  if (!peerCapable) {
    await runUpgrade('peer-without-handoff', async () => {
      const [front, back] = await Promise.all([cluster.state(execution), cluster.state(home)]);
      assert.equal(front.webSockets.execution.open, 1);
      assert.equal(back.webSockets.execution.open, 1);
      assert.equal(front.webSockets.handoffProofs['peer-matched'] ?? 0, 0);
      assert.equal(front.webSockets.handoffDispositions[disposition] ?? 0, 0);
    });
    return;
  }

  try {
    await writeFile(ackGate, '');
    await writeFile(duplicateGate, '');
    await runUpgrade('delayed', async (echo, socket) => {
      assert.equal((await proofs())['peer-matched'] ?? 0, 0);
      const frames = Array.from({ length: 24 }, (_, index) => `handoff ${index} ${'x'.repeat(16384)}`);
      const replies = [];
      const receive = data => replies.push(JSON.parse(data.toString()).data);
      socket.on('message', receive);
      try {
        for (const frame of frames.slice(0, 12)) socket.send(frame);
        await rm(ackGate);
        for (const frame of frames.slice(12, 20)) socket.send(frame);
        await eventually('the requested socket commits during or after the first numbered burst', async () => {
          assert.equal((await cluster.state(execution)).webSockets.handoffDispositions[disposition], 1);
        }, { interval: 20 });
        for (const frame of frames.slice(20)) socket.send(frame);
        await eventually('both sides preserve every numbered frame through the switch', () => {
          assert.deepEqual(replies, frames);
        }, { interval: 20 });
      } finally {
        socket.off('message', receive);
      }
      const ordinary = await eventually('the ordinary attempt retires while the peer sockets stay open', async () => {
        const [front, exec, durable] = await Promise.all([cluster.state(ingress), cluster.state(execution), cluster.state(home)]);
        assert.equal(exec.webSockets.handoffProofs['peer-matched'], 1);
        assert.equal(exec.webSockets.handoffDispositions[disposition], 1);
        assert.equal(front.webSockets.inUse, 1);
        assert.equal(front.webSockets.ingress.open, 1);
        assert.equal(front.webSockets.ingress.opened, 1);
        assert.equal(exec.webSockets.execution.open, forwarded ? 1 : 0);
        assert.equal(exec.webSockets.execution.opened, 1);
        assert.equal(durable.webSockets.execution.open, 1);
        const current = readyOrdinary(exec);
        const details = JSON.stringify({ warmed, open: current.openContexts, completed: current.contextsCompleted,
          copyOwners: current.lifecycle.copyOwners, homeBytes: durable.processes.nativeExecutionMemory.attemptBytes });
        assert.equal(current.openContexts, warmed.open, details);
        assert.equal(current.contextsCompleted, warmed.completed + 1, details);
        assert.ok(current.lifecycle.copyOwners.every(owner => owner.inFlight === 0), details);
        assert.equal(durable.processes.nativeExecutionMemory.attemptBytes, warmed.homeBytes, details);
        return current;
      });
      const inbound = (await cluster.state(home)).peerInbound;
      assert.ok(inbound.nativeGrants > warmed.inbound.nativeGrants, 'the object home granted a loop execution');
      assert.equal(inbound.legacyFallbacks, warmed.inbound.legacyFallbacks);
      // Keep the object home running. Only the node which used to relay
      // the two sockets on CONTROL is paused for this round trip.
      const gate = (...args) => cluster.compose(['exec', '-T', execution, ...args]);
      await gate('mkdir', '-p', '/tmp/control-gate');
      await gate('rm', '-f', '/tmp/control-gate/state', '/tmp/control-gate/release');
      const pause = fetch(cluster.urls[execution] + '/__coworkerd/test-control-pause', {
        method: 'POST', headers: { authorization: 'Bearer ' + cluster.management }, signal: cluster.signal,
      });
      void pause.catch(() => {});
      try {
        await eventually('execution CONTROL is paused after the handoff', async () => {
          assert.equal(await gate('cat', '/tmp/control-gate/state'), 'paused');
        }, { timeout: 5000, interval: 25 });
        await echo('while execution CONTROL is paused').catch(error => {
          if (cluster.signal.aborted || error.name !== 'AbortError') throw error;
          throw new Error('the parked peer socket still depends on execution CONTROL', { cause: error });
        });
        assert.equal(await gate('cat', '/tmp/control-gate/state'), 'paused');
      } finally {
        await gate('touch', '/tmp/control-gate/release');
        const resumed = await pause;
        assert.equal(resumed.status, 200);
        assert.equal(await resumed.text(), 'resumed\n');
      }
      const exec = await cluster.state(execution);
      assert.equal(exec.webSockets.handoffDispositions['loop-peer-spliced'], 1);
      await crashChild(cluster, execution, ordinary);
      const live = await echo('after ordinary crash');
      await eventually('the socket parks on the original home', async () =>
        assert.equal((await cluster.state(home)).webSockets.parked, 1), { timeout: 120000 });
      // The node owns a parked socket even if its former durable process dies.
      await crashHome();
      assert.equal((await cluster.state(home)).webSockets.parked, 1);
      const woken = await echo('after waking on the replacement home');
      assert.notEqual(woken.actor, live.actor);
      assert.deepEqual(woken.attachment, { attached: true });
      assert.deepEqual(woken.tags, ['retained']);
    });
    await rm(duplicateGate);
    await runUpgrade('listened', async () => {
      await eventually('the offer expires without an untouched Worker result', async () =>
        assert.equal((await proofs()).expired, 1));
      assert.equal((await proofs())['peer-matched'], 1);
    });
    await writeFile(ackGate, '');
    await runUpgrade('close-before-receipt', async () => {
      assert.equal((await proofs())['peer-matched'], 1);
    });
    await rm(ackGate);
    await eventually('a closed native transport cannot consume its offer', async () => {
      assert.equal((await proofs()).expired, 2);
      assert.equal((await proofs())['peer-matched'], 1);
    });
    await writeFile(ackGate, '');
    await runUpgrade('expired', async () => {
      await eventually('the offer expires while the home receipt is held', async () =>
        assert.equal((await proofs()).expired, 3));
      await rm(ackGate);
      assert.equal((await proofs())['peer-matched'], 1);
    });
    const unready = (await cluster.state(execution)).webSockets.handoffDispositions['peer-home-unready'] ?? 0;
    await writeFile(dropGate, '');
    await runUpgrade('dropped-receipt', async () => {
      await eventually('the lost receipt leaves the original socket in service', async () => {
        const state = await cluster.state(execution);
        assert.equal(state.webSockets.handoffProofs.expired, 4);
        assert.equal(state.webSockets.handoffProofs['peer-matched'], 1);
        assert.equal(state.webSockets.handoffDispositions['peer-home-unready'], unready + 1);
      });
    });
    await rm(dropGate);
    await writeFile(releaseGate, '');
    let fencedOwner;
    await runUpgrade('home-fenced-before-commit', async () => {
      await eventually('the home holds the release request on the original generation', async () => {
        const log = await cluster.compose(['logs', '--no-color', '--no-log-prefix', home]);
        assert.match(log, /\[websocket-test\] peer HTTP release held/);
        assert.equal((await proofs())['peer-matched'], 2);
      });
    }, async () => { fencedOwner = await crashHome(); });
    await rm(releaseGate);
    await eventually('the fenced generation cannot hand off its socket to the replacement', async () => {
      const owner = readyHome(await cluster.state(home));
      assert.ok(owner);
      assert.notEqual(owner.generation, fencedOwner.generation);
      assert.equal((await cluster.state(execution)).webSockets.handoffDispositions[disposition], 1);
    });
    await runUpgrade('home-crash', async () => {
      await eventually('the second handoff leaves the socket on the home', async () =>
        assert.equal((await cluster.state(execution)).webSockets.handoffDispositions[disposition], 2));
    }, crashHome);
    assert.equal((await proofs())['peer-matched'], 3);

    const holdCount = async () => (await cluster.compose(['logs', '--no-color', '--no-log-prefix', home]))
      .split('\n').filter(line => line.includes('[websocket-test] peer HTTP release held')).length;
    const priorHolds = await holdCount();
    await writeFile(releaseGate, '');
    await runUpgrade('disconnect-during-release', async () => {
      await eventually('the home handles release while the original client is connected', async () => {
        assert.equal(await holdCount(), priorHolds + 1);
        assert.equal((await proofs())['peer-matched'], 4);
      });
    }, undefined, true);
    await rm(releaseGate);
    assert.equal((await cluster.state(execution)).webSockets.handoffDispositions[disposition], 2);

    const rotateKey = step => cluster.compose(['run', '--rm', '--no-deps', '-T', 'secrets', 'rotate-cluster-key', step]);
    await rotateKey('add');
    const keys = await eventually('both peers accept the additional key', async () => {
      const states = await Promise.all([cluster.state(execution), cluster.state(home)]);
      assert.equal(states[0].peerAuth.keys.length, 2);
      assert.deepEqual(states[1].peerAuth.keys, states[0].peerAuth.keys);
      return states[0].peerAuth.keys;
    });
    await writeFile(ackGate, '');
    await runUpgrade('superseded-peer-session', async () => {
      // The execution node's CONTROL pool does not own forwarding-loop sessions.
      // Observe authentication at the destination for either implementation.
      const accepted = async () => (await cluster.state(home)).peerAuth.accepted[keys[1]] ?? 0;
      const before = await accepted();
      await rotateKey('promote');
      await eventually('execution signs new peer sessions with the second key', async () => {
        const state = await cluster.state(execution);
        assert.equal(state.peerAuth.signingKey, keys[1]);
        assert.ok(state.peerAuth.keys.includes(keys[0]), 'the original session can still relay ordinary traffic');
      }, { interval: 20 });
      // An ordinary fetch can use a forwarding loop's own peer session. Ask for an upgrade
      // to replace the session carrying the pending handoff. The home declines it with HTTP 200.
      const health = new URL(httpUrl);
      health.protocol = 'ws:';
      health.pathname += 'home-health';
      const probe = new WebSocket(health, { handshakeTimeout: 10000, perMessageDeflate: false });
      probe.on('error', () => {});
      try {
        const [, response] = await once(probe, 'unexpected-response', { signal: connectionSignal(cluster) });
        assert.equal(response.statusCode, 200);
        assert.equal(await text(response), 'home ready');
      } finally {
        probe.terminate();
      }
      assert.ok(await accepted() > before,
        'an unrelated call has opened a new authenticated peer session');
      await rm(ackGate);
      await eventually('the original session delivers a now-fenced home receipt', async () => {
        const { handoffDispositions, handoffProofs } = (await cluster.state(execution)).webSockets;
        assert.equal(handoffDispositions['peer-session-fenced'], 1);
        assert.equal(handoffDispositions[disposition], 2);
        assert.equal(handoffProofs['peer-matched'], 4);
      }, { interval: 20 });
    });

    await writeFile(ackGate, '');
    await writeFile(replayGate, '');
    const replayUrl = new URL(httpUrl);
    replayUrl.protocol = 'ws:';
    const replayed = Array.from({ length: 2 }, () => new WebSocket(replayUrl,
      { handshakeTimeout: 10000, perMessageDeflate: false }));
    const replayDeadline = AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]);
    replayed.forEach(socket => socket.on('error', () => {}));
    try {
      await Promise.all(replayed.map(socket => once(socket, 'open', { signal: replayDeadline })));
      const outcome = await proofs();
      assert.equal(outcome['ordinary-replayed'], 2);
      assert.equal(outcome['ordinary-attempt-mismatch'], 1);
      assert.equal(outcome['peer-matched'], 4);
      const closing = replayed.map(socket => once(socket, 'close', { signal: replayDeadline }));
      for (const socket of replayed) socket.close(1000, 'replay test completed');
      for (const [code, reason] of await Promise.all(closing)) {
        assert.deepEqual([code, reason.toString()], [1000, 'replay test completed']);
      }
      await eventually('both original relay paths release after the proof checks', async () => {
        const [front, exec, durable] = await Promise.all([cluster.state(ingress), cluster.state(execution), cluster.state(home)]);
        assert.equal(front.webSockets.inUse, 0);
        assert.equal(exec.webSockets.execution.open, 0);
        assert.equal(durable.webSockets.execution.open, 0);
      });
    } finally {
      for (const socket of replayed) socket.terminate();
    }
  } finally {
    await Promise.all([ackGate, duplicateGate, dropGate, releaseGate, replayGate].map(gate => rm(gate, { force: true })));
  }

  if (!forwarded) {
    // The WAL can report EOF before waitpid observes a crash. Cut the
    // channel while the child is alive to exercise that ordering.
    const loss = join(cluster.peerAckGate, 'loss-' + home);
    const writer = readyHome(await cluster.state(home));
    assert.ok(writer);
    try {
      await runUpgrade('home-channel-loss', async () => {
        await eventually('the socket commits on the current writer', async () =>
          assert.equal((await cluster.state(execution)).webSockets.handoffDispositions[disposition], 3));
      }, () => writeFile(loss, writer.processId + '-' + writer.generation));
      await eventually('the slot recovers from the lost writer channel', async () => {
        const next = readyHome(await cluster.state(home));
        assert.equal(next?.generation, writer.generation + 1);
        assert.match(next.lastReason, /^channel/);
      }, { timeout: 45000 });
    } finally {
      await rm(loss, { force: true });
    }
  }
}

async function deployParkedWorker(cluster, tenant, execution) {
  const rank = (key, node) => createHash('sha256').update(`${key}\0${node}`).digest().readBigUInt64BE();
  const placedOn = (key, owner) => cluster.nodes.every(node => node === owner || rank(key, owner) > rank(key, node));
  const worker = Array.from({ length: 128 }, (_, n) => 'socket-' + n)
    .find(name => placedOn(`${tenant.name}/${name}`, execution));
  assert.ok(worker);
  await cluster.deploy(tenant, worker, parkedWorker.replace("getByName('same-object')",
    "getByName(new URL(request.url).searchParams.get('name'))"), parkedWorkerOptions);
  const { namespaceId, shards } = await cluster.api(`${tenant.path}/workers/${worker}/namespaces/Receiver`,
    { token: tenant.token });
  return home => {
    const object = Array.from({ length: 128 }, (_, n) => 'object-' + n).find(name => {
      const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
      return placedOn(`${namespaceId}/${id.readBigUInt64BE() % BigInt(shards)}`, home);
    });
    assert.ok(object);
    const url = new URL(`/${tenant.name}/${worker}/`, cluster.urls[cluster.nodes[0]]);
    url.searchParams.set('name', object);
    return url;
  };
}

export async function parkedWebSocketDefaultPlacement(cluster) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const [ingress, peer] = cluster.nodes;
  const tenant = await cluster.tenant('parked-default');
  await waitForDurableMembership(cluster);
  const endpoint = await deployParkedWorker(cluster, tenant, ingress);
  for (const home of [ingress, peer]) {
    const local = home === ingress;
    const disposition = local ? 'local-committed' : 'home-peer-committed';
    const url = endpoint(home);
    await setParkedHomeHold(url, true, cluster.signal);
    await setParkedHomeHold(url, false, cluster.signal);
    const before = (await cluster.state(ingress)).webSockets;
    url.protocol = 'ws:';
    const socket = new WebSocket(url, { handshakeTimeout: 10000, perMessageDeflate: false });
    socket.on('error', () => {});
    const next = event => once(socket, event, { signal: connectionSignal(cluster) });
    try {
      await next('open');
      // Leave the socket idle. A missed commit must not depend on a client frame to retry.
      await eventually('default placement reaches ' + disposition, async () => {
        const state = (await cluster.state(ingress)).webSockets;
        assert.equal(state.handoffDispositions[disposition], 1, JSON.stringify(state.handoffDispositions));
      }, { timeout: 5000, interval: 50 });
      await delay(150, undefined, { signal: cluster.signal });
      const state = (await cluster.state(ingress)).webSockets;
      const offers = state.handoffPrepareAttempts - before.handoffPrepareAttempts;
      assert.ok(offers >= 1 && offers <= 4, disposition + ' prepare attempts: ' + offers);
      assert.equal(state.ingress.open, 1);
      assert.equal((await cluster.state(home)).webSockets.execution.open, 1);
      const message = next('message');
      socket.send(disposition);
      assert.equal(JSON.parse((await message)[0].toString()).data, disposition);
      const closed = next('close');
      socket.close(1000, 'done');
      assert.equal((await closed)[0], 1000);
    } finally {
      socket.terminate();
    }
    await eventually('both WebSocket places are returned', async () => {
      assert.equal((await cluster.state(ingress)).webSockets.inUse, 0);
      assert.equal((await cluster.state(home)).webSockets.execution.open, 0);
    });
  }
}

export async function parkedWebSocketBusyHandoff(cluster, route, options = {},
    { exercise = exerciseBusyHandoff, check = eventually } = {}) {
  const ingress = cluster.nodes[0];
  const execution = route === 'forwarded' ? cluster.nodes[1]
    : route === 'two-peers' ? cluster.nodes[2] : ingress;
  const home = route === 'local' ? ingress : cluster.nodes[1];
  const shared = !options.ending && (route === 'forwarded' || route === 'two-peers');
  const gates = ['hold-socket-handoff-ack', 'hold-socket-handoff-write', 'socket-handoff-write-held',
    'signal-socket-handoff-write', 'hold-socket-handoff-client-write'];
  const paths = gates.map(name => join(cluster.durableLifecycleGate, name));
  const checkGates = async () => {
    assert.ok((await stat(cluster.durableLifecycleGate)).isDirectory());
    for (const path of paths) {
      try {
        await lstat(path); // A dangling symlink is a stale gate too.
      } catch (error) {
        if (error.code === 'ENOENT') continue;
        throw error;
      }
      assert.fail('stale busy handoff gates');
    }
  };
  if (shared) await checkGates();
  let url;
  try {
    url = await exercise(cluster, route, options, { ingress, execution, home }, paths);
  } finally {
    await Promise.all(paths.map(path => rm(path, { force: true })));
  }
  if (options.ending) return; // The terminal path checks charges on the surviving nodes.
  try {
    // Releasing the upgrade's waitUntil promise can hide a retained charge.
    await check('all relay and frame charges are released', async () => {
      for (const node of new Set([ingress, execution, home])) {
        const state = await cluster.state(node);
        assert.equal(state.webSockets.inUse, 0);
        assert.equal(state.webSockets.execution.open, 0);
        assert.equal(state.webSockets.homeFrames.reservedBytes, 0);
      }
    });
  } finally {
    if (shared) {
      await setParkedHomeHold(url, false, connectionSignal(cluster));
      await checkGates();
    }
  }
}

// Hold a real relay write across the first offer window, with both original
// proofs matched. The relay itself releases the proof when its write is held;
// the host observes a marker without racing a Docker log query against expiry.
async function exerciseBusyHandoff(cluster, route, { holdMs = 0, park = false, ending },
    { ingress, execution, home }, gates) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const peer = execution !== home;
  const tenant = await cluster.tenant('busy-' + route);
  if (cluster.nodes.length > 1) await waitForDurableMembership(cluster);
  const endpoint = await deployParkedWorker(cluster, tenant, execution);
  const url = endpoint(home);
  url.searchParams.set('hold', '1');
  url.searchParams.set('observe-close', '1');
  await setParkedHomeHold(url, true, cluster.signal);
  await setParkedHomeHold(url, false, cluster.signal);
  const readyOrdinary = state => state.processes.entries.find(row => row.processClass === 'ordinary' && row.state === 'ready');
  const baseline = await eventually('the setup calls have settled', async () => {
    const ordinary = readyOrdinary(await cluster.state(execution));
    assert.ok(ordinary?.contextsCompleted > 0);
    assert.ok(ordinary.lifecycle.copyOwners.every(owner => owner.inFlight === 0));
    return { open: ordinary.openContexts, completed: ordinary.contextsCompleted };
  });
  url.protocol = 'ws:';
  const [ackGate, writeGate, marker, signal, clientWrite] = gates;
  if (ending) await writeFile(clientWrite, '');
  await writeFile(signal, '');
  await writeFile(ackGate, '');
  await writeFile(writeGate, '');
  const socket = new WebSocket(url, { handshakeTimeout: 10000, perMessageDeflate: false });
  socket.on('error', () => {});
  const replies = [];
  let terminalEvents = 0;
  socket.on('close', () => ++terminalEvents);
  socket.on('message', data => replies.push(JSON.parse(data.toString()).data));
  const next = event => once(socket, event,
    { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
  const deferred = peer ? 'peer-deferred-busy' : 'local-deferred-busy';
  const committed = route === 'local' ? 'local-committed' : route === 'forwarded' ? 'forwarded-committed'
    : route === 'home-peer' ? 'home-peer-committed' : 'two-peers-committed';
  const frames = [];
  let sending;
  const send = () => {
    const frame = `numbered ${frames.length} ${'x'.repeat(1024)}`;
    frames.push(frame);
    socket.send(frame);
  };
  try {
    await next('open');
    // Sending starts a write while the receipt is still held, so the immediate
    // handoff path cannot commit before this case has made the route busy.
    for (let n = 0; n < 8; ++n) send();
    await eventually('the relay is holding an actual frame write', async () => {
      assert.equal(await readFile(marker, 'utf8'), '1');
    }, { interval: 10, timeout: 8000 });
    await eventually('the busy connection crosses its first handoff deadline', async () => {
      const state = await cluster.state(execution);
      assert.equal(state.webSockets.handoffProofs[peer ? 'peer-matched' : 'matched'], 1);
      assert.equal((state.webSockets.handoffDispositions[deferred] ?? 0) +
        (state.webSockets.handoffDispositions[peer ? 'peer-leg-busy' : 'local-leg-busy'] ?? 0), 1);
      assert.equal(state.webSockets.handoffDispositions[committed] ?? 0, 0);
    }, { interval: 25, timeout: 8000 });
    assert.deepEqual(await request(cluster.urls[ingress], url.pathname + 'health'),
      { status: 200, text: 'ready' }, 'an unrelated call still completes');
    if (ending) {
      const closed = next('close');
      closed.catch(() => {});
      const aliveNodes = new Set([ingress, execution, home]);
      if (ending === 'client') socket.close(1000, 'client closes during deferral');
      else if (ending === 'object') {
        const closeUrl = new URL(url);
        closeUrl.protocol = 'http:';
        closeUrl.pathname += 'close-sockets';
        assert.equal((await fetch(closeUrl, { signal: cluster.signal })).status, 204);
      } else {
        assert.equal(ending, 'lost-leg');
        assert.notEqual(ingress, execution, 'the killed ingress must not own the waiter');
        await cluster.compose(['kill', '-s', 'SIGKILL', ingress]);
        aliveNodes.delete(ingress);
      }
      // An object close follows the held response frame on the same ordered
      // peer leg. Release that frame after the object has initiated close;
      // otherwise the fixture itself prevents the terminal signal arriving.
      if (ending === 'object') await rm(writeGate);
      await eventually('deferral records exactly one terminal disposition', async () => {
        const dispositions = (await cluster.state(execution)).webSockets.handoffDispositions;
        const terminal = Object.entries(dispositions).filter(([key]) =>
          key !== deferred && !key.includes('committed') && !key.includes('busy'));
        assert.equal(terminal.reduce((n, [, count]) => n + count, 0), 1, JSON.stringify(dispositions));
        assert.equal(dispositions[committed] ?? 0, 0);
      });
      await rm(writeGate, { force: true });
      const [code] = await closed;
      assert.equal(code, ending === 'lost-leg' ? 1006 : 1000);
      const closeUrl = new URL(url.pathname + 'home-close' + url.search, cluster.urls[home]);
      await eventually('the object records one close for the deferred connection', async () => {
        const response = await fetch(closeUrl, { signal: cluster.signal });
        assert.equal(response.status, 200);
        assert.deepEqual(await response.json(), { record: { code: ending === 'lost-leg' ? 1006 : 1000,
          wasClean: ending !== 'lost-leg', events: 1 }, sockets: 0 });
      });
      await eventually('closed deferred relays release all charges and their waiter', async () => {
        assert.equal(terminalEvents, 1);
        for (const node of aliveNodes) {
          const state = await cluster.state(node);
          assert.equal(state.webSockets.inUse, 0);
          assert.equal(state.webSockets.execution.open, 0);
          assert.equal(state.webSockets.homeFrames.reservedBytes, 0);
        }
        const ordinary = readyOrdinary(await cluster.state(execution));
        assert.equal(ordinary.openContexts, baseline.open);
        assert.ok(ordinary.lifecycle.copyOwners.every(owner => owner.inFlight === 0));
        const dispositions = (await cluster.state(execution)).webSockets.handoffDispositions;
        assert.equal(Object.entries(dispositions).filter(([key]) =>
          key !== deferred && !key.includes('committed') && !key.includes('busy'))
          .reduce((n, [, count]) => n + count, 0), 1, 'the released waiter cannot record a second outcome');
      });
      return;
    }
    if (park) {
      await setParkedHomeHold(url, false, cluster.signal);
      await eventually('the home parks while the original frame write is held', async () => {
        const state = await cluster.state(home);
        assert.equal(state.webSockets.parked, 1);
        assert.equal(state.webSockets.handoffDispositions['local-deferred-home-ended'] ?? 0, 0);
        assert.equal(state.webSockets.handoffDispositions['local-leg-unavailable'] ?? 0, 0);
      });
    }
    if (holdMs) await new Promise(resolve => setTimeout(resolve, holdMs));
    // Continue producing numbered frames while the old writes drain and the
    // state query observes the commit, rather than sending a second batch after it.
    sending = setInterval(send, 10);
    await rm(writeGate);
    await eventually('the quiet connection commits after the first window', async () => {
      const state = await cluster.state(execution);
      assert.equal(state.webSockets.handoffDispositions[committed], 1, JSON.stringify(state.webSockets.handoffDispositions));
      assert.equal(state.webSockets.handoffDispositions[deferred], 1);
      assert.equal(state.webSockets.handoffDispositions[peer ? 'peer-leg-busy' : 'local-leg-busy'] ?? 0, 0);
    });
    clearInterval(sending);
    sending = undefined;
    await eventually('every numbered frame arrives exactly once across the switch', () =>
      assert.deepEqual(replies, frames));
    await eventually('the ordinary context retires while the connection stays open', async () => {
      const state = await cluster.state(execution);
      const ordinary = readyOrdinary(state);
      assert.ok(ordinary);
      assert.equal(ordinary.openContexts, baseline.open, 'ordinary contexts return to the pre-upgrade baseline: ' +
        JSON.stringify({ baseline, open: ordinary.openContexts, completed: ordinary.contextsCompleted,
          owners: ordinary.lifecycle.copyOwners, relays: state.webSockets.execution }));
      assert.ok(ordinary.contextsCompleted >= baseline.completed + 2, 'the upgrade and unrelated call completed');
      assert.ok(ordinary.lifecycle.copyOwners.every(owner => owner.inFlight === 0));
      assert.equal(state.webSockets.execution.open, route === 'home-peer' ? 0 : 1, 'the old execution relay retired');
    });

    const closed = next('close');
    socket.close(1000, 'after deferred handoff');
    const [code, reason] = await closed;
    assert.deepEqual([code, reason.toString()], [1000, 'after deferred handoff']);
    const closeUrl = new URL(url);
    closeUrl.protocol = 'http:';
    closeUrl.pathname += 'home-close';
    closeUrl.searchParams.delete('hold');
    await eventually('the home receives exactly one terminal close', async () => {
      const response = await fetch(closeUrl, { signal: cluster.signal });
      assert.equal(response.status, 200);
      assert.deepEqual(await response.json(), { record: { code: 1000, wasClean: true, events: 1 }, sockets: 0 });
    });
    return url;
  } finally {
    socket.terminate();
    clearInterval(sending);
  }
}
