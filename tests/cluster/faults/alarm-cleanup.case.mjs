import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { shardOwnerOrder } from '../cases.mjs';
import { eventually, json, request, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { fixtureProcesses } from './register.mjs';

const options = {
  nodeEnvironment: () => ({ COWORKERD_UPLOAD_POLICY_FOR_TEST: '200,256,33554432,33554432,300000,0' }),
  configureNode: () => ({ durableObjects: { alarmDiscoveryIntervalMs: 1000 } }),
};

const worker = `
  import { DurableObject } from 'cloudflare:workers';
  export class Clock extends DurableObject {
    async fetch(request) {
      const storage = this.ctx.storage;
      if (request.method === 'POST') {
        const { at } = await request.json();
        if (at) await storage.setAlarm(at);
        else await storage.deleteAlarm();
      }
      return Response.json(await storage.getAlarm());
    }
    async alarm() { await this.ctx.storage.put('fired', true); }
  }
  export default { fetch(req, env) { return env.CLOCK.getByName(new URL(req.url).searchParams.get('name')).fetch(req); } };
`;

async function run(cluster) {
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('clocks');
  await cluster.deploy(tenant, 'probe', worker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Clock'] }],
    durable_objects: { bindings: [{ name: 'CLOCK', class_name: 'Clock' }] },
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Clock',
    { token: tenant.token });
  const object = name => {
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
    return { id: id.toString('hex'), shard: Number(id.readBigUInt64BE() % BigInt(shards)), name };
  };
  const cleared = object('cleared');
  let future;
  for (let i = 0; i < 50000; ++i) {
    const candidate = object('future-' + i);
    if (candidate.shard === cleared.shard) { future = candidate; break; }
  }
  assert.ok(future);
  const { shard } = cleared;
  const [owner, client] = shardOwnerOrder(cluster.nodes, namespaceId, shard);
  const daemon = fixtureProcesses(cluster).get(owner);
  const call = async (target, at) => json(await request(cluster.urls[client], '/clocks/probe?name=' + target.name,
    { timeout: 20000, ...(at !== undefined && { method: 'POST', body: { at } }) }), 200, target.name);
  const list = async prefix => (await fixtureStore(cluster, 'list', prefix)).keys;
  const hints = 'do/' + namespaceId + '/shards/' + shard + '/alarms/';
  const locators = async () => (await list('alarm-wake/')).filter(key => key.includes('/' + namespaceId + '/' + shard + '/'));
  const events = async node => (await cluster.compose(['logs', '--no-color', node], { maxBuffer: 32 << 20 }))
    .split('\n').filter(line => /"event":"alarm-(would-remove|discovery)"/.test(line))
    .map(line => JSON.parse(line.slice(line.indexOf('{'))));
  const restart = async () => {
    const previous = (await cluster.state(owner)).membership;
    await daemon.stop('kill');
    await daemon.restore('kill');
    await eventually('owner rejoins in a new epoch', async () => {
      const now = (await cluster.state(owner)).membership;
      assert.notEqual(now.instance, previous.instance);
      assert.ok(BigInt(now.epoch) > BigInt(previous.epoch));
    });
    await waitForDurableMembership(cluster);
  };

  const due = Date.now() + 3600000;
  assert.equal(await call(future, due), due);
  assert.equal(await call(cleared, due + 1000), due + 1000);
  const before = await eventually('both hints published', async () => {
    const keys = await list(hints);
    assert.equal(keys.length, 2);
    return keys;
  });
  const keep = before.find(key => key.startsWith(hints + future.id + '/'));
  const drop = before.find(key => key.startsWith(hints + cleared.id + '/'));
  assert.ok(keep.endsWith('-' + due.toString(16).padStart(16, '0')));
  assert.ok(drop);
  const initial = await locators();
  assert.equal(initial.length, 1);
  assert.equal(await call(cleared, null), null);
  await eventually('only the cleared alarm is eligible', async () => {
    const rows = (await events(owner)).filter(row => row.key);
    assert.deepEqual(rows.map(row => row.key), [drop]);
    assert.ok(rows[0].through > parseInt(drop.split('-').at(-2), 16));
  });
  assert.deepEqual(await list(hints), before);
  await restart();
  await eventually('new OPEN records only its predecessor', async () => {
    const rows = (await events(owner)).filter(row => row.key?.startsWith('alarm-wake/'));
    assert.deepEqual([...new Set(rows.map(row => row.key))], initial);
    assert.ok(rows.every(row => row.term > parseInt(initial[0].split('/').at(-1), 16)));
  }, { timeout: 90000 });
  const after = await locators();
  assert.ok(after.includes(initial[0]) && after.length === 2);
  assert.deepEqual(await list(hints), before);
  assert.equal(await call(future), due);
  console.log('alarm-cleanup record-only', { owner, drop, keep, initial, after });
}

export default { name: 'alarm-cleanup', options, run, timeoutMs: 300000 };
