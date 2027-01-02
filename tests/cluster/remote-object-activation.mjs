import assert from 'node:assert/strict';
import { eventually, json, request, waitForDurableMembership } from './cluster.mjs';

// The caller has no durable process. Both operations must arrive at the
// other node as new events even when they borrow the same SQLite opening.
export async function remoteObjectActivation(cluster) {
  const [caller, owner] = cluster.nodes;
  await waitForDurableMembership(cluster, [owner]);
  const tenant = await cluster.tenant('object-activation');
  await cluster.waitForChange(tenant.path, tenant.creation);
  await cluster.deploy(tenant, 'probe', `
    import { DurableObject } from 'cloudflare:workers';
    export class Ledger extends DurableObject {
      id = crypto.randomUUID();
      calls = 0;
      setup() {
        this.ctx.storage.sql.exec('CREATE TABLE ledger (source TEXT)');
        this.ctx.storage.sql.exec('INSERT INTO ledger VALUES (?)', this.id);
        return this.id;
      }
      read() {
        const { source } = this.ctx.storage.sql.exec('SELECT source FROM ledger').one();
        return { source, instance: this.id, call: ++this.calls };
      }
      unload() { this.ctx.abort('end this activation'); }
      fetch() { return Response.json(this.read()); }
    }
    export default { async fetch(request, env) {
      const ledger = env.LEDGER.getByName('one');
      const path = new URL(request.url).pathname;
      if (path.endsWith('/setup')) return Response.json({ caller: request.cf.nodeId, source: await ledger.setup() });
      if (path.endsWith('/method')) return Response.json(await ledger.read());
      if (path.endsWith('/unload')) {
        try { await ledger.unload(); }
        catch { return new Response('unloaded'); }
        throw new Error('unload returned');
      }
      return ledger.fetch('https://ledger.test/');
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'LEDGER', class_name: 'Ledger' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
  } });
  const call = op => request(cluster.urls[caller], '/' + tenant.name + '/probe/' + op);
  const { caller: worker, source } = json(await call('setup'), 200, 'write once');
  assert.equal(worker, caller);
  assert.ok(source);

  async function checkWarm(instance, calls) {
    // A completed response can precede the release of the original LOG
    // reservation. Wait for a real claim before measuring the steady path.
    const initial = await cluster.state(owner);
    let before;
    for (const op of ['fetch', 'method', 'fetch', 'method']) {
      assert.deepEqual(json(await call(op), 200, op), { source, instance, call: ++calls });
      before = await cluster.state(owner);
      if (before.durableLog.activationClaims > initial.durableLog.activationClaims) break;
    }
    assert.ok(before.durableLog.activationClaims > initial.durableLog.activationClaims, 'root was activated');
    assert.ok(before.durableLog.threadedHomeIo.openSamples > 0, 'SQLite was opened');
    const events = ['method', 'fetch', 'fetch', 'method'];
    for (const op of events) {
      assert.deepEqual(json(await call(op), 200, op), { source, instance, call: ++calls });
    }
    const after = await cluster.state(owner);
    assert.equal(after.peerInbound.nativeGrants - before.peerInbound.nativeGrants, events.length);
    assert.equal(after.peerInbound.legacyFallbacks, before.peerInbound.legacyFallbacks);
    assert.equal(after.durableLog.activationClaims - before.durableLog.activationClaims, events.length);
    assert.equal(after.durableLog.writerReservations, before.durableLog.writerReservations);
    assert.equal(after.objectDispatch.bindingBuilds, before.objectDispatch.bindingBuilds);
    assert.ok(after.objectDispatch.bindingReuses - before.objectDispatch.bindingReuses >= events.length);
    assert.equal(after.durableLog.threadedHomeIo.openSamples, before.durableLog.threadedHomeIo.openSamples);
  }
  await checkWarm(source, 0);
  assert.deepEqual(await call('unload'), { status: 200, text: 'unloaded' });
  const before = await cluster.state(owner);
  // Only a read may be repeated while CLOSE is in flight.
  const response = await eventually('reopen the old ledger', async () => {
    const response = await call('fetch');
    if (response.status === 503 || response.status === 409) throw new Error(response.text);
    return response;
  });
  const reply = json(response, 200, 'first event after unload');
  assert.ok(reply.instance);
  assert.notEqual(reply.instance, source);
  assert.deepEqual(reply, { source, instance: reply.instance, call: 1 });
  const after = await cluster.state(owner);
  assert.ok(after.durableLog.writerReservations > before.durableLog.writerReservations);
  await checkWarm(reply.instance, 1);
}
