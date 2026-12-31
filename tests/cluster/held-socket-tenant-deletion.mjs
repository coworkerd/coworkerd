// Unlike deleted-tenant-running-work, hold only one ordinary socket per tenant.
// A registered endpoint can be the last thing keeping its owner alive.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
export const socketLingerMs = 1000;
const program = `
  export default {
    fetch(request) {
      if (!request.headers.get('Upgrade')) return new Response('here');
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      let calls = 0;
      server.addEventListener('message', () => server.send('reply-' + ++calls));
      server.addEventListener('close', event => server.close(event.code, event.reason));
      return new Response(null, { status: 101, webSocket: client });
    }
  };
`;

export async function heldSocketTenantDeletion(cluster) {
  const node = cluster.nodes[0];
  const origin = cluster.urls[node];
  const gone = await cluster.tenant('pins-delete');
  const live = await cluster.tenant('pins-keep');
  const tenants = [gone, live];
  const worker = tenant => tenant.name + '/long';
  const path = tenant => '/' + worker(tenant);
  const sockets = new Map();
  const closes = new Map();
  const echo = async (tenant, sequence) => {
    const socket = sockets.get(tenant);
    const reply = once(socket, 'message', { signal: AbortSignal.timeout(10000) });
    socket.send('check');
    assert.equal(String((await reply)[0]), 'reply-' + sequence);
  };

  let warm;
  const read = async expected => {
    const state = await cluster.state(node);
    const ready = state.processes.entries.filter(e => e.processClass === 'ordinary' && e.state === 'ready');
    assert.equal(ready.length, 1);
    const child = ready[0];
    const { copyOwners, copyThreads, residentWorkers, resourceBudget: budget } = child.lifecycle;
    const count = expected.length;
    if (warm) {
      assert.equal(child.pid, warm.pid);
      assert.equal(child.generation, warm.generation);
      assert.equal(budget.copyThreadChargeBytes, warm.charge);
    }
    assert.equal(child.admissionInFlight, 0);
    assert.equal(copyOwners.length, count);
    assert.equal(copyThreads, count);
    assert.ok(budget.processRssBytes > 0);
    if (copyOwners.length) {
      if (Object.hasOwn(copyOwners[0], 'retainedEndpoints')) assert.equal(budget.copyThreadChargeBytes, 0);
      else assert.ok(budget.copyThreadChargeBytes > 0);
    }
    assert.equal(budget.copyThreadReservedBytes, count * budget.copyThreadChargeBytes);
    assert.equal(state.leases.length, count);
    for (const side of [state.webSockets.ingress, state.webSockets.execution]) {
      assert.equal(side.open, count);
      const ended = Object.values(side.closeCodes ?? {}).reduce((a, b) => a + b, 0);
      assert.equal(ended, sockets.size - count, 'settle each side exactly once');
    }
    const owners = expected.map(tenant => {
      const active = residentWorkers.filter(c => c.workerId === worker(tenant) && c.active === 1);
      assert.equal(active.length, 1);
      const owner = copyOwners.find(o => o.instance === active[0].instance);
      assert.ok(owner);
      // The published kernel keeps the original request until close.
      const registered = Object.hasOwn(owner, 'retainedEndpoints');
      assert.equal(owner.inFlight, registered ? 0 : 1);
      if (registered) assert.equal(owner.retainedEndpoints, 1);
      return { id: owner.instance, fg: owner.inFlight, pins: owner.retainedEndpoints };
    });
    assert.equal(new Set(owners.map(o => o.id)).size, count);
    const bytes = state.processes.nativeExecutionMemory.ingressBytes;
    const descriptors = budget.descriptors;
    if (count === 0) {
      assert.equal(bytes, 0);
      assert.equal(descriptors, 0);
    } else {
      assert.ok(bytes > 0 && descriptors > 0);
    }
    if (closes.has(gone)) assert.ok(!residentWorkers.some(c => c.workerId === worker(gone)));
    return { pid: child.pid, generation: child.generation, charge: budget.copyThreadChargeBytes, owners,
      reserved: budget.copyThreadReservedBytes, descriptors, bytes, leases: state.leases.length };
  };
  const log = (label, state) => console.log('PINS ' + label + ' ' + JSON.stringify(state));
  try {
    for (const t of tenants) await cluster.deploy(t, 'long', program);
    await eventually('both tenants answer over HTTP', async () => {
      for (const t of tenants) assert.equal((await request(origin, path(t))).text, 'here');
    });
    warm = await eventually('both HTTP owners retire without pins', () => read([]));
    log('warm', warm);
    for (const t of tenants) {
      const url = new URL(path(t), origin);
      url.protocol = 'ws:';
      const socket = new WebSocket(url);
      sockets.set(t, socket);
      socket.on('error', () => {});  // Tenant removal may interrupt a read.
      socket.once('close', code => closes.set(t, code));
      await once(socket, 'open', { signal: AbortSignal.timeout(10000) });
      await echo(t, 1);
    }
    const pinned = await eventually('each socket holds its own owner', () => read(tenants));
    log('pinned', pinned);
    // Cross multiple idle deadlines without sending any application traffic.
    await delay(3 * socketLingerMs + 200);
    const idle = await read(tenants);
    assert.deepEqual(idle.owners, pinned.owners);
    for (const t of tenants) await echo(t, 2);
    assert.equal(closes.size, 0);
    log('idle', idle);

    const started = performance.now();
    assert.equal((await cluster.api(gone.path, { method: 'DELETE', timeout: 60000 })).deleted, true);
    // Publication and status sampling are outside the owner's handoff timer.
    const after = await eventually('the deleted socket closes and only its owner and credits leave', async () => {
      assert.ok(closes.has(gone) && !closes.has(live));
      const state = await read([live]);
      assert.ok(state.descriptors < pinned.descriptors && state.bytes < pinned.bytes);
      return state;
    }, { timeout: 20000, interval: 100 });
    assert.deepEqual(after.owners, [pinned.owners[1]]);
    log('removed', { ...after, elapsedMs: Math.round(performance.now() - started), code: closes.get(gone) });
    await eventually('the removed tenant no longer routes', async () => {
      assert.equal((await request(origin, path(gone))).status, 404);
    });
    await echo(live, 3);
    await delay(socketLingerMs + 500);  // The remaining pin must still defeat normal retirement.
    const neighbor = await read([live]);
    assert.deepEqual(neighbor.owners, after.owners);
    await echo(live, 4);
    log('neighbor', neighbor);
    sockets.get(live).close(1000, 'done');
    const closed = await eventually('normal close returns the last lease, thread and credits', async () => {
      assert.equal(closes.get(live), 1000);
      return read([]);
    });
    log('closed', closed);
  } finally {
    for (const socket of sockets.values()) socket.terminate();
  }
}
