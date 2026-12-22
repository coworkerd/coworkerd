import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { shardOwnerOrder } from '../cases.mjs';
import { eventually, json, request, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { fixtureProcesses } from './register.mjs';

const worker = `
  import { DurableObject } from 'cloudflare:workers';
  export class Clock extends DurableObject {
    instance = crypto.randomUUID();
    async fetch(request) {
      const storage = this.ctx.storage;
      const { action, at, instance } = await request.json();
      if (instance && instance !== this.instance) return new Response('unexpected reopen', { status: 409 });
      if (action === 'set') await storage.setAlarm(at);
      if (action === 'write') await storage.put('marker', 'confirmed');
      if (action === 'refuse') {
        // Same implicit rollback as durable-threaded-object-sqlite-heap.
        const write = storage.deleteAlarm();
        try { storage.sql.exec('SELECT zeroblob(1310720) AS value').one(); }
        catch (error) { if (error.code !== 'SQL_MEMORY_LIMIT_EXCEEDED') throw error; }
        await write;
        return new Response('unexpected clear');
      }
      return Response.json({ instance: this.instance, at: await storage.getAlarm(),
        marker: await storage.get('marker'), fires: await storage.get('fires') ?? [] });
    }
    async alarm() {
      const at = Date.now();
      const storage = this.ctx.storage;
      await storage.put('fires', [...(await storage.get('fires') ?? []), at]);
    }
  }
  export default { fetch(req, env) { return env.CLOCK.getByName('clock').fetch(req); } };
`;

export async function arm(cluster) {
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('firing');
  await cluster.deploy(tenant, 'probe', worker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Clock'] }],
    durable_objects: { bindings: [{ name: 'CLOCK', class_name: 'Clock' }] },
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Clock',
    { token: tenant.token });
  const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('nameclock').digest('hex');
  const shard = Number(BigInt('0x' + id.slice(0, 16)) % BigInt(shards));
  const [owner, client] = shardOwnerOrder(cluster.nodes, namespaceId, shard);
  const daemon = fixtureProcesses(cluster).get(owner);
  const call = body => request(cluster.urls[client], '/firing/probe', { method: 'POST', body, timeout: 15000 });
  const read = async () => json(await call({ action: 'read' }), 200, 'read clock');
  const list = async prefix => (await fixtureStore(cluster, 'list', prefix)).keys;
  const root = 'do/' + namespaceId + '/';
  const prefix = root + 'shards/' + shard + '/alarms/' + id + '/';
  const hints = () => list(prefix);
  const due = Date.now() + 30000;
  const seed = json(await call({ action: 'set', at: due }), 200, 'set alarm');
  assert.equal(seed.at, due);
  const old = await eventually('the setter is uploaded', async () => {
    const names = await hints();
    assert.equal(names.length, 1);
    assert.ok(names[0].endsWith('-' + due.toString(16).padStart(16, '0')));
    return names[0];
  });

  const alarms = async () => (await cluster.state(owner)).durableLog.alarms;
  async function restart() {
    const previous = (await cluster.state(owner)).membership;
    await daemon.stop('kill');
    await daemon.restore('kill');
    await eventually('the owner returns in a later epoch', async () => {
      const now = (await cluster.state(owner)).membership;
      assert.notEqual(now.instance, previous.instance);
      assert.ok(BigInt(now.epoch) > BigInt(previous.epoch));
    });
    await waitForDurableMembership(cluster);
    await eventually('the original due time is scheduled cold', async () => {
      const { alarms, objects } = (await cluster.state(owner)).durableLog;
      assert.equal(objects.rootInstalls, 0);
      assert.equal(alarms.dispatchAttempts, 0);
      assert.equal(alarms.next.length, 1);
      assert.equal(alarms.next[0].objectId, id.slice(0, 12));
      assert.equal(alarms.next[0].fromHint, true);
      assert.equal(alarms.next[0].atUnixMs, due);
    });
    assert.ok(Date.now() < due, 'restart completed before the alarm fell due');
  }

  async function checkFiring() {
    // Never open the object to poll for delivery. A read could restore a lost alarm.
    await eventually('one cold firing', async () => assert.equal((await alarms()).fired, 1),
      { timeout: due - Date.now() + 10000 });
    // Allow two more discovery intervals for duplicates to surface.
    await delay(2000);
    const result = await read();
    assert.equal(result.at, null);
    assert.equal(result.fires.length, 1);
    const late = result.fires[0] - due;
    assert.ok(late >= 0 && late <= 5000, 'alarm offset in ms: ' + late);
    const state = await alarms();
    assert.equal(state.dispatchAttempts, 1);
    assert.equal(state.fired, 1);
    assert.equal(state.retries, 0);
    assert.equal(state.scheduled, 0);
    console.log('cold alarm delivered', { owner, due, late, fires: result.fires });
    return result;
  }
  return { owner, id, root, prefix, list, hints, old, seed, call, read, restart, checkFiring };
}
