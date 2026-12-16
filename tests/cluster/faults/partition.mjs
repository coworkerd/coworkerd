import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { eventually } from '../cluster.mjs';
import { hash } from '../storage/s3-request.mjs';
import { withBarriers } from './barriers.mjs';
import { oxKeys } from './ox.mjs';
import { checkPartitionHistory, checkDrainOrder } from './partition-history.mjs';
import { peerLink, peerLinkOptions } from './peer-link.mjs';

const pair = ['node-1', 'node-2'];
const route = '/partition/probe';
const membership = { ttlSeconds: 4, heartbeatIntervalMs: 500, livenessGraceMs: 2500, listIntervalMs: 200 };
const windowMs = 1000 * membership.ttlSeconds + membership.livenessGraceMs;
const source = `import { DurableObject } from 'cloudflare:workers';
export class Root extends DurableObject {
  async fetch(request) {
    const key = new URL(request.url).searchParams.get('key');
    if (request.method === 'PUT') await this.ctx.storage.put(key, await request.text());
    return Response.json({ id: this.ctx.id.toString(), value: await this.ctx.storage.get(key) });
  }
}
export default {
  fetch(request, env) {
    return env.DB.getByName(new URL(request.url).searchParams.get('root')).fetch(request);
  }
};
`;

export function partitionOptions(twoNodes, switching = false) {
  const peer = peerLinkOptions();
  const probe = fileURLToPath(new URL('./partition-bucket.yml', import.meta.url));
  const options = { ...peer, twoNodes, membership, apiserverMembership: membership, composeOverlay: [peer.composeOverlay, probe] };
  if (!twoNodes || switching) {
    options.composeOverlay.push(fileURLToPath(new URL('./partition-uploads.yml', import.meta.url)));
    options.configureNode = node => ({
      ...peer.configureNode(node),
      storage: { endpoint: 'http://partition-uploads:' + (8381 + ['node-1', 'node-2', 'node-3'].indexOf(node)),
        credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
    });
  }
  return options;
}

async function deploy(cluster, signal) {
  const tenant = '/v1/tenants/partition';
  await cluster.api('/v1/tenants', { method: 'POST', body: { id: 'partition' } });
  const { credential: token } = await cluster.api(tenant + '/credentials', { method: 'POST', body: {} });
  const pkg = JSON.stringify({ modules: [
    { bytes: Buffer.byteLength(source), name: 'index.js', sha256: hash(source), type: 'esm' },
  ] });
  const version = {
    versionId: 'v1', format: 'v2', mainModule: 'index.js', compatibilityDate: '2026-10-01', contentHash: hash(pkg),
    durableObjects: [{ binding: 'DB', className: 'Root' }], classes: { declared: ['Root'], deleted: [], renamed: [] },
  };
  const manifest = {
    workers: [{ workerId: 'probe', activeVersion: 'v1', versions: [version] }],
    routes: [{ host: '*', pathPrefix: route, workerId: 'probe' }],
  };
  const dir = cluster.directory;
  await mkdir(join(dir, 'probe/v1'), { recursive: true });
  await writeFile(join(dir, 'manifest.json'), JSON.stringify(manifest));
  await writeFile(join(dir, 'probe/v1/package.json'), pkg);
  await writeFile(join(dir, 'probe/v1/index.js'), source);
  await cluster.command('tar', ['--format=ustar', '-cf', 'probe.tar',
    'manifest.json', 'probe/v1/package.json', 'probe/v1/index.js'], { env: { COPYFILE_DISABLE: '1' } });
  const response = await fetch(cluster.urls.apiserver + tenant + '/workers/probe/versions/v1?activate=true', {
    method: 'PUT', body: await readFile(join(dir, 'probe.tar')), redirect: 'error',
    headers: { authorization: 'Bearer ' + token, 'content-type': 'application/x-tar' },
    signal: AbortSignal.any([signal, AbortSignal.timeout(30000)]),
  });
  assert.equal(response.status, 200, 'partition fixture deployment');
  const { activated, change: { writer, sequence } } = await response.json();
  assert.equal(activated, true);
  const applied = tenant + '/deployment?' + new URLSearchParams({ writer, sequence });
  await eventually('partition deployment', async () => assert.equal((await cluster.api(applied, { token })).complete, true));
  return cluster.api(tenant + '/workers/probe/namespaces/Root', { token });
}

// The first two roots must receive local ingress on opposite sides of the
// partition. Use a different shard for the idle control even on two nodes.
export function targets(nodes, { namespaceId, shards }, members) {
  const chosen = new Set();
  return [...pair, pair[0]].map((nodeId, index) => {
    const { epoch, instance } = members.find(row => row.node === nodeId);
    for (let i = 0; i < 1024; ++i) {
      const root = 'root-' + i;
      const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(root).digest();
      const shard = Number(id.readBigUInt64BE() % BigInt(shards));
      if (chosen.has(shard)) continue;
      const score = name => createHash('sha256').update(namespaceId + '/' + shard + '\0' + name).digest().readBigUInt64BE();
      const [owner, ...partners] = nodes.slice().sort((a, b) =>
        score(a) > score(b) ? -1 : score(a) < score(b) ? 1 : a.localeCompare(b));
      if (owner !== nodeId) continue;
      chosen.add(shard);
      return { namespaceId, shard, nodeId, nodeEpoch: epoch, instance, partners, root,
        objectId: id.toString('hex'), idle: index === 2, receipts: [] };
    }
    assert.fail('no distinct local shard for ' + nodeId);
  });
}

async function local(cluster, b, target, key, value) {
  const method = value === undefined ? 'GET' : 'PUT';
  const { nodeId, root, shard } = target;
  const step = b.step(nodeId, method, root + '/' + key, 1);
  const response = await fetch(cluster.urls[nodeId] + route + '?' + new URLSearchParams({ root, key }), {
    method, body: value, redirect: 'error', signal: AbortSignal.any([b.signal, AbortSignal.timeout(30000)]),
  });
  const result = await response.json().catch(() => null);
  const code = result?.error?.code ?? result?.code;
  const errorCode = typeof code === 'string' && /^[A-Z][A-Z0-9_]{0,63}$/.test(code) ? code : undefined;
  b.clientResult(step, { shard, status: response.status, errorCode });
  assert.equal(response.status, 200,
    [nodeId, shard, key, method, 'returned', response.status, errorCode].filter(v => v !== undefined).join(' '));
  assert.ok(result && typeof result === 'object', 'missing root response');
  assert.equal(result.id, target.objectId, 'local request reached a different root');
  return result.value;
}

async function write(cluster, b, target, key) {
  const value = randomUUID();
  assert.equal(await local(cluster, b, target, key, value), value);
  target.receipts.push({ key, value });
}

function keyReader(cluster) {
  return resolve(process.env.COWORKERD_CLUSTER_BIN_DIR ?? join(cluster.productRoot, 'build'), 'coworkerd-data-ox-keys');
}

async function history(cluster, b, roots, phase, count = 1) {
  const probe = async (...keys) => JSON.parse(await cluster.compose([
    'exec', '-T', 'partition-bucket', 'node', '/partition-bucket.mjs', ...keys,
  ]));
  const binary = keyReader(cluster);
  const rows = await oxKeys(binary, await probe(), { signal: b.signal });
  const names = rows.filter(({ parsed: p }) => p && ['term', 'start'].includes(p.kind) &&
    roots.some(root => root.namespaceId === p.namespaceId && root.shard === p.shard)).map(row => row.key);
  const [marker, ...records] = await probe('cluster/bucket', ...names);
  const bodies = new Map(names.map((key, i) => [key, records[i]]));
  for (const root of roots) {
    const { nodeId, shard } = root;
    const own = rows.filter(({ parsed: p }) => p && p.namespaceId === root.namespaceId && p.shard === shard);
    b.observe(b.step(nodeId, 'history', root.root + '/' + phase, 1),
      own.map(({ key, parsed }) => ({ ...parsed, body: bodies.get(key) })));
    const plan = [root.partners, [], root.partners].slice(0, root.idle ? 1 : count);
    await checkPartitionHistory(rows, key => bodies.get(key), { ...root, format: marker.format }, plan);
    root.records ??= new Map();
    for (const { key } of own) {
      if (!bodies.has(key)) continue;
      if (root.records.has(key)) assert.deepEqual(bodies.get(key), root.records.get(key), 'immutable record changed');
      else root.records.set(key, bodies.get(key));
    }
  }
  console.log(phase, 'OPEN on', roots.map(t => [t.nodeId, t.shard, t.idle ? 1 : count]));
}

// With a remaining partner the clients must finish before release. Without
// one they must still be waiting when the old tail reaches the gate. Never
// hold membership, terms, starts or the idle root.
async function guardedWrites(cluster, b, active, pending) {
  const command = async (action, ...args) => JSON.parse(await cluster.compose([
    'exec', '-T', 'partition-uploads', 'node', '/partition-uploads.mjs', action, ...args,
  ], { cleanup: action === 'release' }));
  let released = false;
  async function release() {
    if (!released) {
      await command('release');
      released = true;
    }
  }
  const owners = active.map(({ nodeId, namespaceId, objectId }) => ({ nodeId, namespaceId, objectId }));
  b.onCleanup(release);
  const start = await command('arm', JSON.stringify(owners));
  assert.equal(start.state, 'held');
  const initial = await oxKeys(keyReader(cluster), start.events.map(e => e.key), { signal: b.signal });
  for (const root of active) {
    assert.ok(initial.some(({ parsed }, i) => parsed?.kind === 'cut' && parsed.namespaceId === root.namespaceId &&
      parsed.objectId === root.objectId && start.events[i].node === root.nodeId && start.events[i].status === 200),
      'missing initial root upload through the selected relay');
  }
  const settled = new Map();
  const requests = Promise.allSettled(active.map(async root => {
    try {
      await write(cluster, b, root, 'isolated');
      settled.set(root.nodeId, 'confirmed');
    } catch (e) {
      settled.set(root.nodeId, e.message);
      throw e;
    }
  }));
  const inspect = async () => {
    if (pending) await pending.wait();
    else await requests;
    const end = await command('status');
    assert.equal(end.state, 'held');
    const entries = end.events.slice(start.events.length);
    const binary = keyReader(cluster);
    const rows = await oxKeys(binary, entries.map(e => e.key), { signal: b.signal });
    const tails = new Set();
    for (const [i, { parsed }] of rows.entries()) {
      const { held, node, sent, arrival } = entries[i];
      const root = active.find(t => t.namespaceId === parsed?.namespaceId && t.objectId === parsed?.objectId);
      if (!held && !root) continue;
      assert.equal(root?.nodeId, node, 'delayed an unrelated upload');
      assert.equal(held, true, 'an owner upload bypassed the hold');
      assert.equal(sent, undefined, 'an owner upload left before the client result');
      b.observe(b.step(node, 'held-upload', root.root, arrival), parsed);
      if (['small-log', 'merged-log'].includes(parsed.kind) && parsed.term === '1' && parsed.generation === 1 &&
          parsed.number === 0 && BigInt(parsed.last) >= 2n) tails.add(node);
    }
    if (pending) await pending.observe();
    return { prior: [...settled], tails };
  };
  const { prior, tails } = await inspect().finally(async () => {
    await release();
    await requests;
  });
  const outcomes = await requests;
  console.log('isolated writes', [...settled], 'held old tails', [...tails]);
  const refusals = outcomes.filter(r => r.status === 'rejected').map(r => r.reason);
  if (refusals.length) throw new AggregateError(refusals, refusals.map(error => error.message).join('\n'));
  if (!pending) return;
  assert.equal(prior.length, 0, 'confirmed without a partner or upload');
  assert.equal(tails.size, 2, 'expected the unconfirmed tail from each owner');
  // Upload completion can acknowledge the old commit before OPEN arrives.
  // Poll only for the appearance of both starts, then check the whole order.
  const trace = await eventually('partnerless starts', async () => {
    const { events } = await command('status');
    const rows = await oxKeys(keyReader(cluster), events.map(e => e.key), { signal: b.signal });
    const entries = events.map((e, i) => ({ ...e, parsed: rows[i].parsed }));
    for (const root of active) {
      assert.ok(entries.some(({ parsed: p, end }) => end && p?.namespaceId === root.namespaceId &&
        p.shard === root.shard && p.kind === 'start' && p.term === '2'));
    }
    return entries;
  });
  for (const root of active) checkDrainOrder(trace, root);
  await pending.open();
}

async function controls(cluster, b, switching) {
  const services = await cluster.compose(['ps', '--services', '--status', 'running']);
  assert.deepEqual(services.split('\n').filter(name => name.startsWith('node-')).sort(), cluster.nodes);
  const link = await peerLink(cluster, b, ...pair);
  for (const node of cluster.nodes) {
    const { membership: current } = await cluster.state(node);
    assert.equal(current.grantedTtlSeconds * 1000 + current.livenessGraceMs, windowMs);
    assert.equal(current.listIntervalMs, membership.listIntervalMs);
  }
  const roots = targets(cluster.nodes, await deploy(cluster, b.signal), link.initial);
  const active = roots.filter(root => !root.idle);
  for (const root of roots) await write(cluster, b, root, 'before');
  await history(cluster, b, roots, 'before');
  const earliest = performance.now();
  const cut = await link.isolate();
  const latest = performance.now();
  let pendingFailure;
  if (switching) {
    // Begin before the earliest possible relay deadline. Sample only after
    // the latest one. The equality decision belongs to the native clock.
    // Leave headroom for the relay commands while keeping both writes
    // inside the ordinary confirmation timeout until the gate is lifted.
    const sendAt = earliest + windowMs - 1450;
    await delay(Math.max(0, sendAt - performance.now()), undefined, { signal: b.signal });
    await guardedWrites(cluster, b, active, {
      wait: async () => {
        const issuedBy = performance.now() - earliest;
        b.observe(b.step('peer-link', 'issued', 0, 1), { issuedBy, bracketMs: latest - earliest });
        assert.ok(issuedBy < windowMs, 'missed the pending-write window');
        await delay(Math.max(0, latest + windowMs + 150 - performance.now()), undefined, { signal: b.signal });
      },
      observe: async () => {
        assert.ok(performance.now() - latest > windowMs, 'sampled too early');
        await history(cluster, b, roots, 'draining');
      },
      open: async () => history(cluster, b, roots, 'reduced', 2),
    }).catch(error => {
      pendingFailure = error;
      console.log('transition stopped', error.message);
    });
    if (!pendingFailure) {
      for (const root of active) await write(cluster, b, root, 'alone');
    }
  } else {
    await delay(windowMs + 100, undefined, { signal: b.signal });
    if (cluster.nodes.length === 3) await guardedWrites(cluster, b, active);
  }
  const during = await link.sample();
  if (!pendingFailure) await history(cluster, b, roots, 'isolated', switching ? 2 : 1);
  const first = await link.recover();
  console.log('isolated ms', first.atMs - cut.atMs, 'drops', first.previousDrops,
    'bucket progress', during.map((r, i) => [r.node,
      r.read.lists - cut.evidence[i].read.lists, r.write.puts - cut.evidence[i].write.puts]));
  assert.ok(first.atMs - cut.atMs > windowMs);
  assert.ok(Object.values(first.previousDrops).some(n => n > 0), 'no peer connection interrupted');
  if (!pendingFailure) {
    const flap = await link.isolate();
    assert.ok(flap.atMs - first.atMs < windowMs, 'recovery lasted a full interval before the flap');
    if (switching) await history(cluster, b, roots, 'flap', 2);
    const stable = await link.recover();
    if (switching) assert.ok(Object.values(stable.previousDrops).some(n => n > 0), 'no reconnect before the flap');
  }
  await delay(windowMs, undefined, { signal: b.signal });
  await link.sample();
  // A refusal on one side must not erase the evidence from the other.
  // Send each operation once and preserve the first failure through cleanup.
  const failures = pendingFailure ? [pendingFailure] : [];
  const check = async operation => {
    try {
      await operation();
    } catch (error) {
      b.signal.throwIfAborted();
      failures.push(error);
    }
  };
  if (!pendingFailure) {
    for (const root of active) await check(() => write(cluster, b, root, 'healed'));
    await check(() => history(cluster, b, roots, 'healed', switching ? 3 : 1));
  }
  for (const root of roots) {
    for (const { key, value } of root.receipts) {
      await check(async () => {
        assert.equal(await local(cluster, b, root, key), value);
        console.log('verified', root.nodeId, root.shard, key);
      });
    }
  }
  if (failures.length) throw new AggregateError(failures, failures.map(error => error.message).join('\n'));
}

export async function runPartition(cluster, switching = false) {
  let scope;
  try {
    await withBarriers('partition', b => {
      scope = b;
      return controls(cluster, b, switching);
    }, { signal: cluster.signal });
  } catch (error) {
    console.dir(scope?.events, { depth: null, maxArrayLength: null });
    throw error;
  }
}
