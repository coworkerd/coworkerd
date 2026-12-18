// Manual comparison on pre-cutover main. Do not use these controls for OX.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { Cluster, eventually, json, request } from './cluster.mjs';
import { measure, populate, worker } from './durable-interruption-measure.mjs';

// Select names by the member ring. Confirm actual placement separately.
export function selectObject({ namespaceId, shards }, nodes, preferred, exclude) {
  for (let i = 0; i < 10000; ++i) {
    const name = 'record-' + i;
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
    const shard = Number(id.readBigUInt64BE() % BigInt(shards));
    if (shard === exclude) continue;
    const order = nodes.map(node => [node, createHash('sha256')
      .update(namespaceId + '/' + shard + '\0' + node).digest().readBigUInt64BE()]);
    order.sort(([a, x], [b, y]) => x > y ? -1 : x < y ? 1 : a.localeCompare(b));
    if (preferred.every((node, index) => order[index][0] === node)) return { namespaceId, shard, name };
  }
  assert.fail('no suitable shard');
}

function holder(state, nodeId, { namespaceId, shard }) {
  const row = state.durableShards.held.namespaces[namespaceId]?.shards.find(s => s.shard === shard);
  if (row) return { namespaceId, shard, epoch: row.epoch, nodeId, instance: row.nodeEpoch, dataEpoch: row.dataEpoch };
}

async function verify(cluster, node, object) {
  const owners = (await Promise.all(cluster.nodes.map(async id =>
    holder(await cluster.state(id), id, object)))).filter(Boolean);
  assert.deepEqual(owners.map(o => o.nodeId), [node], 'unexpected held shards');
  return owners[0];
}

async function active(cluster) {
  await eventually('full durable membership', async () => {
    for (const node of cluster.nodes) {
      const { membership } = await cluster.state(node);
      const live = membership.members.filter(m => m.durableProcesses > 0 && m.state === 'active');
      assert.deepEqual(live.map(m => m.nodeId).sort(), cluster.nodes);
    }
  }, { timeout: 60000 });
}

const stop = (cluster, node) => cluster.compose(['stop', '--timeout', '60', node], { timeout: 90000 });

async function restart(cluster, owner) {
  await cluster.compose(['start', owner.nodeId]);
  await cluster.refreshUrl(owner.nodeId);
  return eventually('restarted with original directory', async () => {
    const { durableLog } = await cluster.state(owner.nodeId);
    assert.ok(durableLog.localRecovery.startupReady);
    assert.notEqual(durableLog.nodeEpoch, owner.instance);
    return durableLog.nodeEpoch;
  }, { timeout: 60000 });
}

async function readSeed(url, seed) {
  await eventually('seed readable', async () => {
    const answer = json(await request(url, '', { method: 'POST', body: { id: 'check', key: seed.key } }), 200, 'seed');
    assert.equal(answer.value, seed.value);
  }, { timeout: 90000 });
}

// The stop and the sampling overlap. A survivor can take a released shard
// even before the original container exits. Use a single observer clock.
export async function interrupt(cluster, before, mode, observe, signal, deadline) {
  const { nodeId, epoch } = before;
  const survivors = cluster.nodes.filter(n => n !== nodeId);
  let exited = false;
  let online = false;
  async function operate() {
    if (mode === 'takeover') await cluster.compose(['kill', '-s', 'SIGKILL', nodeId]);
    else await stop(cluster, nodeId);
    observe({ type: 'exit', nodeId, epoch });
    exited = true;
    if (mode === 'restart') {
      observe({ type: 'launch', nodeId });
      const instance = await restart(cluster, before);
      observe({ type: 'process-ready', nodeId, instance });
      online = true;
    }
  }
  async function sample() {
    let lost = false;
    let found = false;
    while (performance.now() < deadline) {
      signal?.throwIfAborted();
      const nodes = online ? cluster.nodes : survivors;
      const states = await Promise.all(nodes.map(node => cluster.state(node)));
      if (performance.now() >= deadline) break;
      if (mode === 'takeover' && exited && !lost &&
          states.every(s => !s.membership.members.some(m => m.nodeId === nodeId))) {
        observe({ type: 'membership-lost', nodeId, epoch });
        lost = true;
      }
      const owners = states.map((s, i) => holder(s, nodes[i], before)).filter(Boolean);
      assert.ok(owners.length <= 1, 'multiple concurrent holders');
      if (!found && owners.length) {
        observe({ type: 'held', ...owners[0] });
        found = true;
      }
      if (found && (mode !== 'takeover' || lost)) break;
      await delay(200, undefined, { signal });
    }
  }
  const tasks = await Promise.allSettled([operate(), sample()]);
  for (const task of tasks) if (task.status === 'rejected') throw task.reason;
}

// Read the service logs only after observation. Discard unrelated data and
// keep server durations separate from observer timestamps.
export function records(log, before, next, objectId) {
  const result = { release: null, acquired: null, rebuilds: [] };
  for (const line of log.split('\n')) {
    const match = /^\[do-(shard|log)\] (\{.*\})$/.exec(line);
    if (!match) continue;
    const row = JSON.parse(match[2]);
    if (match[1] === 'log') {
      if (next && row.event === 'rebuilt' && row.nodeId === next.nodeId && row.nodeEpoch === next.instance &&
          row.object === before.namespaceId + '/' + objectId + '/' + next.dataEpoch) {
        const { ms, laps, segments } = row;
        result.rebuilds.push({ ms, laps, segments });
      }
    } else if (row.namespaceId === before.namespaceId.slice(0, 12) && row.shard === before.shard) {
      if (row.event === 'released' && row.nodeId === before.nodeId && row.epoch === before.epoch) result.release = row;
      if (next && row.event === 'acquired' && row.nodeId === next.nodeId && row.epoch === next.epoch) result.acquired = row;
    }
  }
  return result;
}

// Defaults in common/schema/coworkerd.capnp. No timing overrides in this fixture.
export const timers = {
  ttlSeconds: 15, heartbeatIntervalMs: 5000, listIntervalMs: 10000, livenessGraceMs: 10000,
  clockSkewToleranceMs: 2000, createSettleMs: 1000, confirmTimeoutMs: 5000,
  recoverTimeoutMs: 30000, segmentIntervalMs: 30000, drainTimeoutMs: 30000,
};

async function createFixture(kernel, { nodes, temperature, payloadBytes, mode }, signal) {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-interruption-'));
  const composeOverlay = nodes === 2 ? join(directory, 'two.yaml') : undefined;
  const cluster = new Cluster(directory, kernel, signal, { fourNodes: nodes === 4, composeOverlay });
  try {
    if (composeOverlay) {
      cluster.nodes = cluster.nodes.slice(0, 2);
      await writeFile(composeOverlay, `services:
  node-3:
    profiles: !override [unused]
  secrets:
    environment:
      COWORKERD_NODE_IDS: node-1,node-2
`);
    }
    await cluster.start();
    const images = await cluster.compose(['config', '--images']);
    const storeVersion = images.split('\n').find(name => name.includes('seaweedfs:'));
    assert.ok(storeVersion?.includes('@sha256:'));
    const [owner, ingress] = cluster.nodes;
    const tenant = await cluster.tenant('interruption');
    await cluster.deploy(tenant, 'measure', worker, { wrangler: {
      durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Record' }] },
      migrations: [{ tag: 'v1', new_sqlite_classes: ['Record'] }],
    } });
    const path = '/' + tenant.name + '/measure/';
    const url = (node, object) => cluster.urls[node] + path + object.name;
    await eventually('deployment on every node', async () => {
      for (const node of cluster.nodes) {
        assert.ok(json(await request(cluster.urls[node], path + 'ready'), 200, 'deployment').ready);
      }
    });
    const space = await cluster.api(tenant.path + '/workers/measure/namespaces/Record', { token: tenant.token });
    await active(cluster);
    const hot = temperature === 'hot';
    const target = selectObject(space, cluster.nodes, hot ? [ingress, owner] : [owner, ingress]);
    const control = selectObject(space, cluster.nodes, [ingress], target.shard);
    const seed = await populate(url(ingress, target), payloadBytes, signal);
    let prior = null;
    if (hot) {
      // Give the preferred successor a real copy, then move ownership off
      // it without removing either directory. Do this before the control.
      prior = await verify(cluster, ingress, target);
      await stop(cluster, ingress);
      await readSeed(url(owner, target), seed);
      assert.ok(holder(await cluster.state(owner), owner, target));
      await restart(cluster, prior);
      await active(cluster);
    }
    const urls = { target: url(ingress, target), control: url(ingress, control) };
    await readSeed(urls.target, seed);
    const controlSeed = await populate(urls.control, payloadBytes, signal);
    assert.ok(controlSeed.databaseBytes >= payloadBytes && seed.objectId && controlSeed.objectId);
    const before = await verify(cluster, owner, target);
    const unaffected = await verify(cluster, ingress, control);
    const hashes = new Set();
    for (const node of cluster.nodes) {
      const { processes } = await cluster.state(node);
      const children = processes.entries.filter(p => p.processClass === 'durable' && p.state === 'ready');
      assert.equal(children.length, 1);
      hashes.add(children[0].binarySha256);
    }
    assert.equal(hashes.size, 1);
    return {
      protocol: '0.6', nodes: cluster.nodes, timers, storeVersion, kernelHash: [...hashes][0],
      databaseBytes: seed.databaseBytes,
      target: { url: urls.target, owner: before, seed },
      control: { url: urls.control, owner: unaffected, seed: controlSeed },
      interrupt: (...args) => interrupt(cluster, before, ...args),
      controlOwner: async () => holder(await cluster.state(ingress), ingress, control),
      async evidence(events) {
        const next = events.find(e => e.type === 'held');
        const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', ...cluster.nodes],
          { maxBuffer: 64 * 1024 * 1024 });
        return { prior, controlBytes: controlSeed.databaseBytes, ...records(logs, before, next, seed.objectId) };
      },
      async prepareAudit(events) {
        if (mode !== 'restart' && !events.some(e => e.type === 'held')) await restart(cluster, before);
        await readSeed(urls.target, seed);
        await readSeed(urls.control, controlSeed);
        return urls;
      },
      close: () => cluster.close(),
    };
  } catch (error) {
    await cluster.close();
    throw error;
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  assert.equal(process.platform, 'linux', 'dedicated Linux measurement host required');
  assert.ok(!process.env.COWORKERD_CLUSTER_RELEASE_IMAGE && !process.env.COWORKERD_CLUSTER_BIN_DIR);
  const [, , directory, report, productCommit] = process.argv;
  assert.match(productCommit, /^[a-f0-9]{40}$/);
  const kernel = resolve(directory);
  const controller = new AbortController();
  for (const name of ['SIGTERM', 'SIGINT']) process.once(name, () => controller.abort());
  await measure({
    kernel, report, productCommit, signal: controller.signal, repetitions: 3,
    cadenceMs: 100, warmupMs: 5000, durationMs: 90000, timeoutMs: 5000,
    createFixture: (scenario, signal) => createFixture(kernel, scenario, signal),
  });
}
