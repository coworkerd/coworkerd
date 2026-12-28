import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { createHash } from 'node:crypto';
import { shardOwnerOrder } from '../cases.mjs';
import { eventually, json, request, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { fixtureProcesses } from './register.mjs';

export const options = {
  membership: { ttlSeconds: 4, heartbeatIntervalMs: 500, livenessGraceMs: 3000, listIntervalMs: 200 },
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

export async function prepare(cluster, clearAfterMs = 15000) {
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
    .split('\n').filter(line => /"event":"alarm-(would-remove|would-ensure|discovery)"/.test(line))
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
  const expired = Date.now() + clearAfterMs;
  assert.equal(await call(cleared, expired), expired);
  const before = await eventually('both hints published', async () => {
    const keys = await list(hints);
    assert.equal(keys.length, 2);
    return keys;
  });
  const keep = before.find(key => key.startsWith(hints + future.id + '/'));
  const drop = before.find(key => key.startsWith(hints + cleared.id + '/'));
  assert.ok(keep.endsWith('-' + due.toString(16).padStart(16, '0')));
  assert.ok(drop.endsWith('-' + expired.toString(16).padStart(16, '0')));
  const first = parseInt(drop.split('-').at(-2), 16);
  const logs = 'do/' + namespaceId + '/objects/' + cleared.id + '/00000000/log0-';
  const initial = await locators();
  assert.equal(initial.length, 1);
  return { owner, call, cleared, future, due, expired, list, hints, locators, events, restart,
    before, keep, drop, first, logs, initial, namespaceId };
}

export function replacementHint(keep, locator) {
  const term = locator.split('/').at(-1).split('-')[0];
  return keep.replace(/\/[0-9a-f]{8}-/, '/' + term + '-');
}

async function run(cluster) {
  const { owner, call, cleared, future, due, expired, list, hints, locators, events, restart,
    keep, first, logs, initial, namespaceId } = await prepare(cluster);
  // Sample each batch only after its cancellation is in a small log.
  let maxHints = 0;
  for (let cycle = 1; cycle <= 100; ++cycle) {
    if (cycle > 1) {
      const at = due + cycle;
      assert.equal(await call(cleared, at), at);
    }
    assert.equal(await call(cleared, null), null);
    if (cycle % 20 === 0) {
      const endpoint = first + 2 * cycle - 1;
      await eventually('published cancellation ' + cycle, async () => {
        const keys = await list('do/' + namespaceId + '/');
        assert.ok(keys.some(key => key.startsWith(logs) && parseInt(key.split('-').at(-2), 16) >= endpoint));
        const names = keys.filter(key => key.startsWith(hints));
        maxHints = Math.max(maxHints, names.length);
        assert.deepEqual(names, [keep]);
      });
    }
  }
  assert.ok(maxHints <= 21, 'a batch plus the future alarm');
  // An obsolete minimum would now trigger a cold load.
  await delay(Math.max(0, expired - Date.now() + 200));
  let previous = initial[0];
  for (let i = 1; i <= 10; ++i) {
    await restart();
    const epoch = (await cluster.state(owner)).membership.epoch;
    previous = await eventually('only the current locator after restart ' + i, async () => {
      const keys = await locators();
      assert.equal(keys.length, 1);
      assert.notEqual(keys[0], previous);
      assert.ok(keys[0].startsWith('alarm-wake/' + owner + '/' + String(epoch).padStart(10, '0') + '/'));
      return keys[0];
    }, { timeout: 90000 });
    await eventually('cold scheduling without opening either object', async () => {
      const { alarms, objects } = (await cluster.state(owner)).durableLog;
      assert.equal(alarms.next.length, 1);
      const [scheduled] = alarms.next;
      assert.equal(scheduled.objectId, future.id.slice(0, 12));
      assert.equal(scheduled.atUnixMs, due);
      assert.equal(scheduled.fromHint, true);
      assert.equal(alarms.dispatchAttempts, 0);
      assert.equal(objects.rootInstalls, 0);
    });
  }

  const reads = {};
  for (const node of cluster.nodes) {
    // One pass a second after the last restart, until some have found nothing. Then no node looks again.
    const passes = async () => (await events(node)).filter(row => row.event === 'alarm-discovery');
    reads[node] = await eventually('the last discovery pass on ' + node, async () => {
      const rows = await passes();
      assert.ok(rows.length > 0);
      assert.equal(rows.at(-1).locators, 0, 'healthy owner epoch is skipped');
      await delay(5000);
      assert.equal((await passes()).length, rows.length, 'still looking');
      return rows.at(-1).locators;
    });
    const { alarms, objects } = (await cluster.state(node)).durableLog;
    assert.equal(alarms.dispatchAttempts, 0);
    assert.equal(objects.rootInstalls, 0);
  }
  assert.deepEqual(await list(hints), [keep]);
  assert.equal(await call(future), due);
  await eventually('the reopened alarm has its exact replacement', async () => {
    assert.deepEqual(await list(hints), [replacementHint(keep, previous)]);
  });
  assert.equal(await call(cleared), null);
  console.log('alarm-cleanup', { owner, cycles: 100, maxHints, restarts: 10, reads });
}

export default {
  name: 'alarm-cleanup', run, timeoutMs: 480000,
  options: {
    ...options,
    nodeEnvironment: () => ({ ...options.nodeEnvironment(), COWORKERD_ALARM_CLEANUP_DELETE_FOR_TEST: '1' }),
  },
};
