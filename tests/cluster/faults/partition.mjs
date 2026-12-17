import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { hash } from '../storage/s3-request.mjs';
import { withBarriers } from './barriers.mjs';
import { oxKeys } from './ox.mjs';
import { checkPartitionHistory } from './partition-history.mjs';
import { peerLink, peerLinkOptions } from './peer-link.mjs';

const pair = ['node-1', 'node-2'];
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

export function partitionOptions() {
  const peer = peerLinkOptions();
  const probe = fileURLToPath(new URL('./partition-bucket.yml', import.meta.url));
  return { ...peer, membership, apiserverMembership: membership, composeOverlay: [peer.composeOverlay, probe] };
}

async function deploy(cluster, signal, id) {
  const { path: tenant, token } = await cluster.tenant(id);
  const route = '/' + id + '/probe';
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
  const { activated, change } = await response.json();
  assert.equal(activated, true);
  await cluster.waitForChange(tenant, change);
  const { namespaceId, shards } = await cluster.api(tenant + '/workers/probe/namespaces/Root', { token });
  return { namespaceId, shards, route };
}

// Keep the object name identical. Only the tenant namespace changes the
// derived object id and shard. Choose a name with local ingress on each side.
function targets(nodes, tenants, members) {
  assert.notEqual(tenants[0].namespaceId, tenants[1].namespaceId);
  for (let i = 0; i < 1024; ++i) {
    const root = 'root-' + i;
    const roots = tenants.map(({ namespaceId, shards, route }) => {
      const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(root).digest();
      const shard = Number(id.readBigUInt64BE() % BigInt(shards));
      const score = name => createHash('sha256').update(namespaceId + '/' + shard + '\0' + name).digest().readBigUInt64BE();
      const [nodeId, ...partners] = nodes.slice().sort((a, b) =>
        score(a) > score(b) ? -1 : score(a) < score(b) ? 1 : a.localeCompare(b));
      return { route, namespaceId, shard, nodeId, partners, root, objectId: id.toString('hex'), receipts: [] };
    });
    if (!roots.every((r, index) => r.nodeId === pair[index])) continue;
    assert.notEqual(roots[0].objectId, roots[1].objectId);
    return roots.map(r => {
      const { epoch, instance } = members.find(m => m.node === r.nodeId);
      return { ...r, nodeEpoch: epoch, instance };
    });
  }
  assert.fail('no common root name with opposite local owners');
}

async function local(cluster, b, target, key, operation, value) {
  const method = value === undefined ? 'GET' : 'PUT';
  const { nodeId, root, shard, route } = target;
  const step = b.step(nodeId, method, root + '/' + key + '/' + operation, 1);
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
  assert.equal(await local(cluster, b, target, key, 'write', value), value);
  target.receipts.push({ key, value });
  return value;
}

async function exercise(cluster, b, [first, second], key) {
  const value = await write(cluster, b, first, key);
  assert.equal(await local(cluster, b, second, key, 'absent'), undefined, 'read the other tenant\'s value');
  assert.notEqual(await write(cluster, b, second, key), value);
  assert.equal(await local(cluster, b, first, key, 'unchanged'), value, 'another tenant changed the value');
  console.log(key, 'isolated tenant values on', first.nodeId, second.nodeId);
}

function keyReader(cluster) {
  return resolve(process.env.COWORKERD_CLUSTER_BIN_DIR ?? join(cluster.productRoot, 'build'), 'coworkerd-data-ox-keys');
}

async function history(cluster, b, roots, phase) {
  const probe = async (...keys) => JSON.parse(await cluster.compose([
    'exec', '-T', 'partition-bucket', 'node', '/partition-bucket.mjs', ...keys,
  ]));
  const binary = keyReader(cluster);
  const rows = await oxKeys(binary, await probe(), { signal: b.signal });
  for (const { parsed } of rows) {
    assert.ok(roots.some(r => r.namespaceId === parsed?.namespaceId), 'unknown bucket key or unexpected namespace');
  }
  const names = rows.filter(({ parsed }) => ['term', 'start'].includes(parsed.kind)).map(row => row.key);
  const [marker, ...records] = await probe('cluster/bucket', ...names);
  assert.ok(Number.isSafeInteger(marker.format) && marker.format > 0);
  const bodies = new Map(names.map((key, i) => [key, records[i]]));
  for (const root of roots) {
    const { nodeId } = root;
    const own = rows.filter(({ parsed: p }) => p.namespaceId === root.namespaceId);
    b.observe(b.step(nodeId, 'history', root.root + '/' + phase, 1),
      own.map(({ key, parsed }) => ({ ...parsed, body: bodies.get(key) })));
    checkPartitionHistory(own, bodies, root, marker.format);
    root.records ??= new Map();
    for (const { key } of own) {
      if (!bodies.has(key)) continue;
      if (root.records.has(key)) assert.deepEqual(bodies.get(key), root.records.get(key), 'immutable record changed');
      else root.records.set(key, bodies.get(key));
    }
  }
  console.log(phase, 'term 1 OPEN on', roots.map(t => [t.nodeId, t.shard]));
}

async function partition(cluster, b) {
  assert.deepEqual(cluster.nodes, [...pair, 'node-3']);
  const link = await peerLink(cluster, b, ...pair);
  for (const node of cluster.nodes) {
    const { membership: current } = await cluster.state(node);
    assert.equal(current.grantedTtlSeconds * 1000 + current.livenessGraceMs, windowMs);
  }
  const left = await deploy(cluster, b.signal, 'partition-left');
  const right = await deploy(cluster, b.signal, 'partition-right');
  const roots = targets(cluster.nodes, [left, right], link.initial);
  await exercise(cluster, b, roots, 'before');
  await history(cluster, b, roots, 'before');

  const cut = await link.isolate();
  await delay(windowMs + 100, undefined, { signal: b.signal });
  await exercise(cluster, b, roots.toReversed(), 'isolated');
  const during = await link.sample();
  await history(cluster, b, roots, 'isolated');
  const healed = await link.recover();
  console.log('isolated ms', healed.atMs - cut.atMs, 'drops', healed.previousDrops,
    'bucket progress', during.map((r, i) => [r.node,
      r.read.lists - cut.evidence[i].read.lists, r.write.puts - cut.evidence[i].write.puts]));
  assert.ok(healed.atMs - cut.atMs > windowMs);
  assert.ok(Object.values(healed.previousDrops).some(n => n > 0), 'no peer connection interrupted');

  await exercise(cluster, b, roots, 'healed');
  for (const root of roots) {
    for (const { key, value } of root.receipts) {
      assert.equal(await local(cluster, b, root, key, 'verify'), value);
      console.log('verified', root.nodeId, root.shard, key);
    }
  }
  await history(cluster, b, roots, 'healed');
}

export async function runPartition(cluster) {
  let scope;
  try {
    await withBarriers('partition', b => {
      scope = b;
      return partition(cluster, b);
    }, { signal: cluster.signal });
  } catch (error) {
    console.dir(scope?.events, { depth: null, maxArrayLength: null });
    throw error;
  }
}
