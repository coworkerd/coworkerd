import assert from 'node:assert/strict';
import { once } from 'node:events';
import { eventually, json, request, waitForDurableMembership } from './cluster.mjs';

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
        this.instance = crypto.randomUUID();
        this.calls = 0;
      }
      inspectName() {
        return { call: ++this.calls, initial: this.initial, current: this.ctx.id.name };
      }
      ['coworkerd-bind'](value) {
        return this.ctx.id.name + ':' + value;
      }
      snapshot() {
        return { instance: this.instance, initial: this.initial, current: this.ctx.id.name };
      }
      async schedule() {
        await this.ctx.storage.setAlarm(Date.now() + 9000);
        return this.snapshot();
      }
      unload() {
        this.ctx.abort('unload before alarm');
      }
      async alarm() {
        await this.ctx.storage.put('fired', this.snapshot());
      }
      readAlarm() {
        return this.ctx.storage.get('fired');
      }
      webSocketMessage(socket) {
        socket.send(JSON.stringify(this.snapshot()));
      }
      webSocketClose(socket, code, reason) {
        if (code !== 1006) socket.close(code, reason);
      }
      fetch(request) {
        if (request.headers.has('upgrade')) {
          const [client, server] = Object.values(new WebSocketPair());
          this.ctx.acceptWebSocket(server);
          return new Response(null, { status: 101, webSocket: client });
        }
        return Response.json(this.inspectName());
      }
    }
    export default {
      async fetch(request, env) {
        const ns = env.PROBE;
        const byString = name => ns.get(ns.idFromString(ns.idFromName(name).toString()));
        const path = new URL(request.url).pathname;
        if (request.headers.has('upgrade')) return ns.getByName('socket').fetch(request);
        if (path.endsWith('/bind')) return new Response(await ns.getByName('room')['coworkerd-bind']('payload'));
        if (path.endsWith('/schedule')) return Response.json(await ns.getByName('alarm').schedule());
        if (path.endsWith('/unload')) {
          try { await byString('alarm').unload(); }
          catch { return new Response('unloaded'); }
          return new Response('still loaded', { status: 500 });
        }
        if (path.endsWith('/result')) return Response.json(await byString('alarm').readAlarm() ?? null);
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

  const url = new URL('/object-name/probe/', cluster.urls[caller]);
  const call = op => request(cluster.urls[caller], url.pathname + op);
  const before = (await cluster.state(owner)).peerInbound.nativeGrants;
  const result = json(await call(''), 200, 'read object names');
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

  // The internal binding handshake must leave a user method with the same name callable.
  assert.deepEqual(await call('bind'), { status: 200, text: 'room:payload' });

  const checkName = (snapshot, name) => {
    assert.ok(snapshot?.instance);
    assert.equal(snapshot.initial, name);
    assert.equal(snapshot.current, name);
  };
  const fired = async () => (await cluster.state(owner)).durableLog.alarms.fired;
  const previous = await fired();
  const scheduled = json(await call('schedule'), 200, 'set named alarm');
  checkName(scheduled, 'alarm');
  assert.deepEqual(await call('unload'), { status: 200, text: 'unloaded' });
  // Poll only the node. A read of the object would open it before the alarm.
  await eventually('the owner fires the alarm on a cold object', async () => {
    assert.equal(await fired(), previous + 1);
  }, { timeout: 30000 });
  const alarm = json(await call('result'), 200, 'read alarm snapshot by ID');
  checkName(alarm, 'alarm');
  assert.notEqual(alarm.instance, scheduled.instance);

  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  const next = event => once(socket, event, { signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(10000)]) });
  const ping = async () => {
    const reply = next('message');
    socket.send('ping');
    return JSON.parse((await reply)[0].data);
  };
  try {
    await next('open');
    const awake = await ping();
    checkName(awake, 'socket');
    await eventually('the owner parks the named socket', async () => {
      assert.equal((await cluster.state(owner)).webSockets.parked, 1);
    }, { timeout: 30000 });
    const restored = await ping();
    checkName(restored, 'socket');
    assert.notEqual(restored.instance, awake.instance);
    const closed = next('close');
    socket.close(1000, 'done');
    await closed;
  } finally {
    socket.close();
  }
}
