// Run only against a fresh, disposable three-node fixture. No remote URL inputs.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { shardOwnerOrder } from '../cases.mjs';
import { json, request, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { check, latestSchedules } from './check.mjs';
import { rollNode, waitForCompaction } from './roll.mjs';

export const policies = {
  // During the compatibility hold, keep the normal 30 s cadence. Too many
  // small logs can select a snapshot before we can observe the first merge.
  merge: '30000,8,33554432,1073741824,300000,86400000',
  snapshot: '1000,64,33554432,524288,300000,86400000',
};

function homes(nodes, namespaceId, shards) {
  const selected = new Map();
  for (let i = 0; i < 2048 && selected.size < nodes.length; ++i) {
    const name = 'ticker-' + i;
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
    const shard = Number(id.readBigUInt64BE() % BigInt(shards));
    const [owner, client] = shardOwnerOrder(nodes, namespaceId, shard);
    const prefix = 'do/' + namespaceId + '/objects/' + id.toString('hex') + '/00000000/';
    if (!selected.has(owner)) selected.set(owner, {
      name, owner, client, shard, prefix, alarmKey: namespaceId + '/' + id.toString('hex'), history: [],
    });
  }
  assert.equal(selected.size, 3);
  return nodes.map(n => selected.get(n));
}

function publication(keys, { prefix, name }) {
  const files = keys.filter(k => k.startsWith(prefix)).map(k => k.slice(prefix.length));
  function tip(re) {
    return Math.max(0, ...files.map(f => Number.parseInt(re.exec(f)?.[1], 16) || 0));
  }
  return { name, small: files.filter(f => f.startsWith('log0-')).length,
    through: tip(/^log0-[a-f0-9]+-([a-f0-9]+)-/), merged: tip(/^log1-[a-f0-9]+-([a-f0-9]+)-/),
    snapshot: tip(/^snapshot-([a-f0-9]+)-/) };
}

// replace(node, policy) drains just that node and brings back the target build
// with the same volume and identity. emit receives only test data.
export async function runU1(cluster, { replace, readNodeLogs, quietStore, vmNow, emit, smoke = false }) {
  const { nodes } = cluster;
  assert.equal(nodes.length, 3);
  const period = 2000;
  const target = smoke ? 2 : 48;
  const batch = smoke ? 8 : 64;
  const hold = smoke ? 12000 : 30000;
  const local = node => {
    const url = cluster.urls[node];
    assert.match(url, /^http:\/\/127\.0\.0\.1:\d+$/);
    return url;
  };
  [...nodes, 'apiserver'].forEach(local);
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('alarms', { durableObjectNamespaces: 64 });
  const worker = await readFile(new URL('./worker.mjs', import.meta.url), 'utf8');
  await cluster.deploy(tenant, 'probe', worker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ticker'] }],
    durable_objects: { bindings: [{ name: 'TICKERS', class_name: 'Ticker' }] },
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Ticker',
    { token: tenant.token });
  const objects = homes(nodes, namespaceId, shards);
  const all = fn => Promise.all(objects.map(fn));
  let quiet = false;
  const call = async (o, body) => {
    assert.ok(!quiet, 'no client traffic during autonomous windows');
    const response = await request(local(o.client), '/alarms/probe?name=' + o.name,
      { timeout: 30000, ...(body && { method: 'POST', body }) });
    return json(response, 200, o.name);
  };
  const list = async () => {
    const { keys } = await fixtureStore(cluster, 'list', 'do/' + namespaceId + '/objects/');
    return objects.map(o => publication(keys, o));
  };
  async function waitFiles(phase, condition, timeout, interval) {
    const until = performance.now() + timeout;
    for (;;) {
      const files = await list();
      if (files.every(condition)) {
        emit(phase, files);
        return files;
      }
      assert.ok(performance.now() < until, phase + ' timed out ' + JSON.stringify(files));
      await delay(interval);
    }
  }

  await quietStore('before-seed');
  // The release combines many commits into one file. Pace on actual LIST results.
  for (let round = 1; round <= target; ++round) {
    await all(async o => {
      for (let i = 0; i < batch; ++i) {
        const n = o.history.length + 1;
        const value = createHash('sha256').update(o.name + '/' + n).digest('hex');
        const row = await call(o, { kind: 'seed', n, value });
        assert.deepEqual(row, { n, value });
        o.history.push(row);
      }
    });
    await waitFiles('history-' + round, f => f.small >= round, 105000, 4000);
  }
  emit('seeded', objects.map(({ name, owner, shard, history }) => ({ name, owner, shard, rows: history.length })));
  await quietStore('before-arm');
  await all(async o => {
    const { firstDue, pending, databaseBytes } = await call(o, { kind: 'arm', period });
    assert.ok(Number.isSafeInteger(firstDue));
    assert.equal(pending, firstDue);
    emit('armed', { name: o.name, databaseBytes });
    Object.assign(o, { firstDue, period });
  });
  quiet = true;
  const windows = [];
  async function observe(phase) {
    const start = await vmNow();
    await delay(hold);
    // A cold takeover may need another discovery pass (60 s by default). Never
    // wake an object by reading it to find out whether a late alarm ran.
    const until = performance.now() + 180000;
    for (;;) {
      const latest = latestSchedules(await readNodeLogs());
      const waiting = objects.filter(o => !(latest.get(o.alarmKey) > start + period));
      if (!waiting.length) break;
      emit('waiting-for-reschedule', { phase, waiting: waiting.map(o => o.name) });
      assert.ok(performance.now() < until, 'no passive evidence of rescheduling during ' + phase);
      await delay(4000);
    }
    const window = { phase, start, end: await vmNow() };
    windows.push(window);
    emit('quiet', window);
  }
  const uptime = new Map();
  let round = 0;
  let targetHeld;
  const roll = async (node, policy) => {
    targetHeld = await rollNode(cluster, { round: ++round, node, policy }, replace, emit, { uptime, targetHeld });
  };

  await observe('0.7.2');
  const before = await list();
  emit('before-upgrade', before);
  for (const [index, node] of nodes.entries()) {
    await roll(node, 'merge');
    await observe('upgraded-' + (index + 1));
  }
  await waitForCompaction(cluster, emit);
  const merges = await waitFiles('merged', (f, i) => f.merged > before[i].merged, 180000, 2500);
  await observe('after-merge');
  for (const node of nodes) await roll(node, 'snapshot');
  await waitFiles('snapshotted', (f, i) => f.snapshot > Math.max(merges[i].snapshot, merges[i].merged), 240000, 3000);
  await observe('after-snapshot');
  // Ensure a hot actor cannot account for all the post-snapshot dispatches.
  for (const node of nodes) await roll(node, 'snapshot');
  await observe('reopened');
  quiet = false;
  const results = await all(async o => {
    const result = await call(o);
    emit('readback', { name: o.name, databaseBytes: result.databaseBytes, firstDue: o.firstDue,
      pending: result.pending, ticks: result.ticks });
    return result;
  });
  const reports = objects.map((o, i) => check(o, results[i], windows));
  emit(smoke ? 'smoke-only' : 'verified', reports);
  return reports;
}
