// Manual Linux measurement of the registered shard routes.
import assert from 'node:assert/strict';
import { mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { Cluster, eventually, json, request, waitForDurableMembership } from './cluster.mjs';
import { selectObject, timers } from './durable-interruption-baseline.mjs';
import { measure, populate, worker } from './durable-interruption-measure.mjs';

async function listen(cluster, controller) {
  const address = await cluster.compose(['port', 'observer', '8765']);
  assert.match(address, /^127\.0\.0\.1:\d+$/);
  const response = await fetch('http://' + address, { signal: controller.signal });
  assert.ok(response.ok);
  const rows = [], pending = new Map();
  let failure;
  async function read() {
    for await (const line of createInterface({ input: Readable.fromWeb(response.body) })) {
      const row = JSON.parse(line);
      if (row.method) pending.set(row.id, { ...row, start: performance.now() });
      else {
        assert.ok(pending.has(row.id));
        rows.push({ ...pending.get(row.id), ...row, at: performance.now() });
        pending.delete(row.id);
      }
    }
    throw new Error('store observer disconnected');
  }
  read().catch(error => { failure = error; });
  return () => {
    if (failure) throw failure;
    return rows;
  };
}

// A create alone is insufficient. Join the conditional winner to its
// matching start record, retaining the actual predecessor and partner set.
export function history(rows, { namespaceId, shard }) {
  const prefix = 'do/' + namespaceId + '/shards/' + shard + '/epochs/';
  const terms = new Map(), events = [];
  let previous;
  for (const row of rows) {
    if (row.method !== 'PUT' || row.status !== 200 || !row.key.startsWith(prefix)) continue;
    const [number, suffix] = row.key.slice(prefix.length).split('.');
    const epoch = BigInt('0x' + number).toString();
    const record = JSON.parse(row.body);
    const at = row.at;
    const term = terms.get(epoch);
    if (!suffix) {
      assert.ok(!term && record.nodeId === row.node && record.epoch === epoch);
      assert.equal(record.namespaceId, namespaceId);
      assert.equal(record.shard, shard);
      assert.deepEqual(record.previous, previous);
      previous = { epoch, nodeId: row.node, nodeEpoch: record.nodeEpoch };
      terms.set(epoch, record);
      events.push({ ...record, type: 'term', at });
    } else if (suffix === 'start') {
      assert.equal(row.node, term.nodeId);
      assert.ok(['open', 'void'].includes(record.start));
      events.push({ ...term, ...record, type: record.start, at });
    } else {
      assert.equal(suffix, 'released');
      for (const k of ['epoch', 'nodeId', 'nodeEpoch', 'namespaceId', 'shard']) assert.equal(record[k], term[k]);
      assert.equal(row.node, term.nodeId);
      events.push({ ...record, type: 'release', at });
    }
  }
  return events;
}

// Confirm the node installed the stored winner. An owner hint and a
// successful proposal do not imply it is serving requests.
export function checkHolder(views, term) {
  const held = [];
  for (const [nodeId, { durableShards, membership }] of views) {
    const space = durableShards.held.namespaces[term.namespaceId];
    for (const entry of space?.shards ?? []) {
      if (entry.shard === term.shard) held.push({ nodeId, instance: membership.instance, nodeEpoch: entry.nodeEpoch });
    }
  }
  assert.deepEqual(held, [{ nodeId: term.nodeId, instance: term.instance, nodeEpoch: term.nodeEpoch }]);
  return held[0];
}

async function views(cluster, nodes) {
  return Promise.all(nodes.map(async n => [n, await cluster.state(n)]));
}

async function readSeed(endpoint, value) {
  await eventually('read seed', async () => {
    const reply = await request(endpoint, '', { method: 'POST', body: { id: 'check', key: 'seed' } });
    assert.equal(json(reply, 200, 'seed').value, value);
  }, { timeout: 90000 });
}

const stopNode = (cluster, node) => cluster.compose(['stop', '--timeout', '60', node], { timeout: 90000 });

// The next member after a released owner wins, wrapping at the end of
// the shard order. To return to the first node on the measured stop,
// walk every other member before measuring the last one.
export function targetOrder([owner, ingress, ...others], hot) {
  return hot ? [ingress, ...others, owner] : [owner, ingress];
}

async function directoryIdentity(cluster, node) {
  const id = await cluster.compose(['exec', '-T', node, 'sh', '-ec',
    'cat /proc/sys/kernel/random/boot_id; stat -c "%d/%i" /var/lib/coworkerd']);
  assert.match(id, /^[a-f0-9-]{36}\n[0-9]+\/[0-9]+$/);
  return id;
}

// Same volume and boot, new daemon. SIGKILL publishes no restart mark.
// A takeover by another member cannot qualify as a same-owner return.
async function startAgain(cluster, before, observe, kernelHash) {
  const nodeId = before.nodeId;
  observe({ type: 'launch', nodeId });
  await cluster.compose(['start', nodeId]);
  await cluster.refreshUrl(nodeId);
  const { epoch, instance } = await eventually('returning durable process', async () => {
    const { processes, membership } = await cluster.state(nodeId);
    const children = processes.entries.filter(p => p.processClass === 'durable');
    assert.equal(children.length, 1);
    assert.equal(children[0].state, 'ready');
    assert.equal(children[0].binarySha256, kernelHash);
    assert.notEqual(membership.instance, before.instance);
    return membership;
  }, { timeout: 60000 });
  observe({ type: 'process-ready', nodeId, nodeEpoch: epoch, instance });
  observe({ type: 'directory', nodeId, identity: await directoryIdentity(cluster, nodeId) });
  return epoch;
}

async function createFixture(kernel, { nodes, payloadBytes, temperature, mode }, signal, report) {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-interruption-'));
  const composeOverlay = join(directory, 'observer.yml');
  const relay = fileURLToPath(new URL('./faults/interruption-store.mjs', import.meta.url));
  const cluster = new Cluster(directory, kernel, signal, { fourNodes: nodes === 4, composeOverlay,
    configureNode: node => ({ storage: {
      endpoint: 'http://observer:' + (8334 + Number(node.at(-1))),
      credentialsFile: '/var/lib/coworkerd-secrets/server.json',
    } }),
  });
  cluster.nodes = cluster.nodes.slice(0, nodes);
  const controller = new AbortController();
  const close = async () => { controller.abort(); await cluster.close(); };
  let rows;
  try {
    await writeFile(composeOverlay, `services:
  observer:
    image: node:22-trixie
    user: "10001:10001"
    networks: [frontend, backend]
    ports: ["127.0.0.1:0:8765"]
    command: ["node", "/observer.mjs"]
    volumes: [${JSON.stringify(relay + ':/observer.mjs:ro')}]
${nodes === 2 ? `  node-3:
    profiles: !override [unused]
  secrets:
    environment:
      COWORKERD_NODE_IDS: node-1,node-2` : ''}
`);
    await cluster.start();
    rows = await listen(cluster, controller);
    const images = await cluster.compose(['config', '--images']);
    const storeVersion = images.split('\n').find(name => name.includes('seaweedfs:'));
    assert.ok(storeVersion?.includes('@sha256:'));
    const [owner, ingress] = cluster.nodes;
    const tenant = await cluster.tenant('interruption');
    const change = await cluster.deploy(tenant, 'measure', worker, { wrangler: {
      durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Record' }] },
      migrations: [{ tag: 'v1', new_sqlite_classes: ['Record'] }],
    } });
    await cluster.waitForChange(tenant.path, change);
    const path = '/' + tenant.name + '/measure/';
    const url = (node, object) => cluster.urls[node] + path + object.name;
    const space = await cluster.api(tenant.path + '/workers/measure/namespaces/Record', { token: tenant.token });
    const hot = temperature === 'hot';
    const order = targetOrder(cluster.nodes, hot);
    const target = selectObject(space, cluster.nodes, order);
    const control = selectObject(space, cluster.nodes, [ingress], target.shard);
    const urls = { target: url(ingress, target), control: url(ingress, control) };
    const current = (object, node) => {
      const open = history(rows(), object).findLast(e => e.type === 'open');
      assert.equal(open?.nodeId, node, 'unexpected OPEN for ' + object.name);
      return open;
    };
    const seed = await populate(urls.target, payloadBytes, signal);
    if (hot) {
      for (const [index, from] of order.slice(0, -1).entries()) {
        const to = order[index + 1];
        const prior = current(target, from);
        await stopNode(cluster, from);
        await readSeed(url(to, target), seed.value);
        const next = current(target, to);
        assert.ok(history(rows(), target).some(e => e.type === 'release' &&
          e.nodeId === from && e.epoch === prior.epoch && e.at < next.at));
        await cluster.compose(['start', from]);
        await cluster.refreshUrl(from);
        await waitForDurableMembership(cluster);
      }
      urls.target = url(ingress, target);
      urls.control = url(ingress, control);
      await readSeed(urls.target, seed.value);
      await eventually('owner again has all partners', () => {
        assert.equal(current(target, owner).partners.length, nodes - 1);
      }, { timeout: 90000 });
    }
    const controlSeed = await populate(urls.control, payloadBytes, signal);
    const hashes = new Set();
    for (const node of cluster.nodes) {
      const { processes } = await cluster.state(node);
      const children = processes.entries.filter(p => p.processClass === 'durable' && p.state === 'ready');
      assert.equal(children.length, 1);
      hashes.add(children[0].binarySha256);
    }
    assert.equal(hashes.size, 1);
    const before = current(target, owner);
    assert.ok(before.partners.length, 'no partner before stop');
    const returning = mode === 'return';
    const identity = returning ? await directoryIdentity(cluster, owner) : undefined;
    const survivors = cluster.nodes.filter(n => n !== owner);
    const monitoring = returning ? cluster.nodes : survivors;
    const initial = await views(cluster, cluster.nodes);
    checkHolder(initial, before);
    checkHolder(initial, current(control, ingress));
    const scope = 'do/' + space.namespaceId + '/objects/' + seed.objectId + '/00000000/';
    return {
      protocol: '0.7', nodes: cluster.nodes, timers, storeVersion, kernelHash: [...hashes][0],
      databaseBytes: seed.databaseBytes,
      target: { url: urls.target, owner: before, seed },
      control: { url: urls.control, owner: current(control, ingress), seed: controlSeed },
      async interrupt(mode, observe, signal, deadline) {
        if (mode === 'departure') await stopNode(cluster, owner);
        else {
          assert.ok(returning || mode === 'takeover');
          await cluster.compose(['kill', '-s', 'SIGKILL', owner]);
        }
        observe({ type: 'exit', nodeId: owner, epoch: before.epoch, identity });
        const newEpoch = returning ? await startAgain(cluster, before, observe, [...hashes][0]) : null;
        let detected = false;
        while (performance.now() < deadline) {
          const states = await Promise.all(monitoring.map(node => cluster.state(node)));
          if (performance.now() >= deadline) break;
          if (!detected && states.every(s => {
            const member = s.membership.members.find(m => m.nodeId === owner);
            return returning ? member?.epoch === newEpoch && member.state === 'active' : !member;
          })) {
            observe({ type: returning ? 'membership-returned' : 'membership-lost',
              nodeId: owner, epoch: before.epoch, nodeEpoch: newEpoch });
            detected = true;
          }
          for (const [index, state] of states.entries()) {
            for (const w of state.durableLog.data.waiting) {
              if (w.namespaceId === target.namespaceId && w.shard === target.shard) {
                observe({ type: 'waiting', nodeId: monitoring[index], ...w });
              }
            }
          }
          if (detected && history(rows(), target).some(e => e.type === 'open' && e.at > before.at)) break;
          await delay(200, undefined, { signal });
        }
      },
      controlOwner: async () => current(control, ingress),
      async evidence(events, stop, until) {
        const observed = rows().filter(e => e.at <= until);
        // Keep the relay evidence even if verification stops this run
        // before the analyser can append the sample.
        await writeFile(report + '.store.json', JSON.stringify(observed));
        const targetHistory = history(observed, target);
        assert.equal(targetHistory.findLast(e => e.type === 'open' && e.at < stop).epoch, before.epoch);
        events.push(...targetHistory.filter(e => e.at >= stop));
        const final = await views(cluster, monitoring);
        const controlHistory = history(observed, control);
        checkHolder(final, controlHistory.findLast(e => e.type === 'open'));
        const successor = events.find(e => e.type === 'open');
        if (successor) {
          assert.equal(successor.nodeId, returning ? owner : ingress, 'unexpected successor history');
          checkHolder(final, targetHistory.findLast(e => e.type === 'open'));
        }
        const traffic = observed.filter(e => e.key.startsWith(scope) && e.at >= stop);
        events.push(...traffic.filter(e => e.method === 'GET').map(e => ({ ...e, type: 'read' })));
        const suffix = '-' + BigInt(before.epoch).toString(16).padStart(16, '0') + '.ltx';
        events.push(...traffic.filter(e => e.method === 'PUT' && e.status === 200 &&
          before.partners.includes(e.node) && e.key.endsWith(suffix)).map(e => ({ ...e, type: 'partner-upload' })));
        return { targetHistory, controlHistory, traffic,
          controlBytes: controlSeed.databaseBytes };
      },
      async prepareAudit(events) {
        if (!returning && !events.some(e => e.type === 'open')) await cluster.compose(['start', owner]);
        return urls;
      },
      checkSeed: lane => readSeed(urls[lane], lane === 'target' ? seed.value : controlSeed.value),
      close,
    };
  } catch (error) {
    if (rows) await writeFile(report + '.store.json', JSON.stringify(rows()));
    await close();
    throw error;
  }
}

// A return below is an unannounced stop with an immediate start. Keep
// it distinct from the protected restart trace in the analyser.
export function liveCases(scope, skipGroups = 0) {
  assert.ok(scope === 'interruption' || skipGroups === 0, 'only full measurements can skip groups');
  const modes = ['departure', 'takeover', 'return'];
  if (scope === 'interruption' || scope === 'interruption-four') {
    return { modes, repetitions: 3, skipGroups, select: s => scope === 'interruption' || s.nodes === 4 };
  }
  if (scope === 'interruption-returns') {
    return { modes: ['return'], repetitions: 3, select: () => true };
  }
  if (scope === 'interruption-hot-return') {
    return { modes: ['return'], repetitions: 3,
      select: s => s.nodes === 2 && s.temperature === 'hot' && s.payloadBytes === 4096 };
  }
  if (scope === 'interruption-check') {
    return { modes, repetitions: 1, select: s =>
      s.nodes === 2 && s.temperature === 'hot' && s.payloadBytes === 4096 && s.mode === 'takeover' ||
      s.nodes === 4 && s.temperature === 'cold' && s.payloadBytes === 8388608 && s.mode === 'departure' };
  }
  assert.ok(scope === 'interruption-smoke' || scope === 'interruption-return');
  return { modes: [scope === 'interruption-return' ? 'return' : 'departure'], repetitions: 1,
    select: s => s.nodes === 2 && s.temperature === 'cold' && s.payloadBytes === 4096 };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  assert.equal(process.platform, 'linux');
  assert.ok(!process.env.COWORKERD_CLUSTER_RELEASE_IMAGE && !process.env.COWORKERD_CLUSTER_BIN_DIR);
  const [, , directory, report, productCommit, scope = 'interruption-smoke'] = process.argv;
  assert.match(productCommit, /^[a-f0-9]{40}$/);
  const kernel = resolve(directory);
  const controller = new AbortController();
  for (const name of ['SIGTERM', 'SIGINT']) process.once(name, () => controller.abort());
  await measure({
    kernel, report, productCommit, signal: controller.signal, ...liveCases(scope, Number(process.env.SKIP_GROUPS ?? 0)),
    cadenceMs: 100, warmupMs: 5000, durationMs: 90000, timeoutMs: 5000,
    createFixture: (scenario, signal) => createFixture(kernel, scenario, signal, report),
  });
}
