import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { shardOwnerOrder } from '../cases.mjs';
import { eventually, json, request } from '../cluster.mjs';

const usagePublishMs = 10000;
const worker = `
  import { DurableObject } from 'cloudflare:workers';
  export class Page extends DurableObject {
    async fetch(req) {
      const { storage } = this.ctx;
      if (req.method === 'POST') {
        const { key, bytes } = await req.json();
        await storage.put(key, 'x'.repeat(bytes));
      }
      return Response.json([...(await storage.list()).entries()].map(([key, value]) => [key, value.length]));
    }
  }
  export class Root extends Page {
    async fetch(req) {
      const result = await super.fetch(req.clone());
      if (new URL(req.url).searchParams.has('facet')) {
        const page = this.ctx.facets.get('child', () => ({ class: this.ctx.exports.Page }));
        const child = await page.fetch(req);
        if (!child.ok) return child;
        return Response.json([await result.json(), await child.json()]);
      }
      return result;
    }
  }
  export default {
    fetch(req, env) {
      return env.DB.getByName(new URL(req.url).searchParams.get('name')).fetch(req);
    }
  };
`;

async function run(cluster) {
  const { nodes } = cluster;
  assert.equal(nodes.length, 3);
  const tenant = await cluster.tenant('library');
  const neighbor = await cluster.tenant('adjacent');
  const each = fn => Promise.all(nodes.map(fn));
  async function deploy(owner, name) {
    await cluster.deploy(owner, name, worker, { wrangler: {
      migrations: [{ tag: 'v1', new_sqlite_classes: ['Root'] }],
      durable_objects: { bindings: [{ name: 'DB', class_name: 'Root' }] },
    } });
    const path = owner.path + '/workers/' + name + '/namespaces/Root';
    const { namespaceId, shards } = await cluster.api(path, { token: owner.token });
    const names = new Map();
    for (let i = 0; i < 256 && names.size < nodes.length; ++i) {
      const object = 'book-' + i;
      const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(object).digest();
      const [node] = shardOwnerOrder(nodes, namespaceId, Number(id.readBigUInt64BE() % BigInt(shards)));
      names.set(node, object);
    }
    assert.equal(names.size, nodes.length);
    const call = (node, body, timeout = 15000) => request(cluster.urls[node],
      '/' + owner.name + '/' + name + '?name=' + names.get(node) + (name === 'old' ? '&facet' : ''),
      body ? { method: 'POST', body, timeout } : {});
    return { path, namespaceId, call };
  }
  const keep = await deploy(tenant, 'keep');
  const old = await deploy(tenant, 'old');
  const other = await deploy(neighbor, 'keep');
  const seed = { key: 'seed', bytes: 65536 };
  const grow = { key: 'grow', bytes: 98304 };
  const initial = [['seed', seed.bytes]];
  const grown = [['grow', grow.bytes], ...initial];
  async function snapshot() {
    return each(async node => {
      const { durableLog, membership, server } = await cluster.state(node);
      assert.equal(durableLog.settings.usagePublishMs, usagePublishMs);
      const { storage } = durableLog;
      const row = owner => storage.tenants.find(t => t.tenant === owner.name);
      return { identity: [membership.instance, membership.epoch, server.startedAtUnixMs],
        local: Number(row(tenant).bytesHere), total: Number(row(tenant).bytes),
        neighbor: Number(row(neighbor).bytesHere), refusals: storage.quotaRefusals,
        releasePublishes: storage.releasePublishes };
    });
  }
  await each(async node => {
    assert.deepEqual(json(await keep.call(node, seed), 200, node), initial);
    assert.deepEqual(json(await other.call(node, seed), 200, node), initial);
  });
  const before = await snapshot();
  for (const row of before) assert.ok(row.local > 0 && row.neighbor > 0);
  await each(async node => assert.deepEqual(json(await old.call(node, seed), 200, node), [initial, initial]));
  const sum = rows => rows.reduce((n, row) => n + row.local, 0);
  const full = await eventually('every owner counts both namespaces', async () => {
    const rows = await snapshot();
    rows.forEach((row, i) => {
      assert.ok(row.local > before[i].local + grow.bytes);
      assert.equal(row.total, sum(rows));
    });
    return rows;
  });
  // Leave less than one page of headroom. All three writes fit together after deletion.
  const limit = sum(full) + 1;
  const { change } = await cluster.api(tenant.path, { method: 'PATCH', body: { quotas: { durableObjectBytes: limit } } });
  await cluster.waitForChange(tenant.path, change);
  await each(async node => {
    const reply = await keep.call(node, grow);
    assert.ok(reply.status >= 400, reply.text);
    assert.match(reply.text, /QUOTA_EXCEEDED/);
    assert.deepEqual(json(await keep.call(node), 200, node), initial);
  });
  const refused = await snapshot();
  refused.forEach((row, i) => assert.ok(row.refusals > full[i].refusals));
  const deleted = await cluster.api(old.path, { token: tenant.token, method: 'DELETE', timeout: 35000 });
  const start = performance.now();
  const remainingMs = () => {
    const ms = Math.floor(usagePublishMs - (performance.now() - start));
    assert.ok(ms > 0, 'deletion and growth must fit in one usage interval');
    return ms;
  };
  assert.equal(deleted.namespace.namespaceId, old.namespaceId);
  await eventually('only the surviving namespace remains charged', async () => {
    const rows = await snapshot();
    rows.forEach((row, i) => {
      assert.equal(row.local, before[i].local);
      // A peer that read just before another node published can still
      // count the old charge. Each local release alone makes room here.
      assert.ok(row.total >= sum(before) && row.total < sum(full));
      assert.equal(row.releasePublishes, refused[i].releasePublishes + 1, nodes[i] + ' must publish once on release');
      assert.equal(row.neighbor, before[i].neighbor);
    });
  }, { timeout: remainingMs(), interval: 100 });
  // The deletion notice can release storage before the tenant catalog
  // installs the final revision. Confirm that revision on all three nodes
  // within the same deadline, then attempt each write exactly once.
  await cluster.waitForChange(tenant.path, deleted.change, { timeout: remainingMs(), interval: 100 });
  await each(async node => assert.deepEqual(json(await keep.call(node, grow, remainingMs()), 200, node), grown));
  const elapsed = performance.now() - start;
  assert.ok(elapsed <= usagePublishMs, 'all three owners must accept growth within one interval: ' + elapsed);
  console.log('namespace-storage', { limit, remaining: sum(before), elapsed, usagePublishMs });
  await each(async node => {
    assert.deepEqual(json(await keep.call(node), 200, node), grown);
    assert.deepEqual(json(await other.call(node), 200, node), initial);
  });
  // Check the independently scheduled peer reads separately from the
  // common deadline for the three successful writes.
  await eventually('peers count only the surviving databases including the new writes', async () => {
    const rows = await snapshot();
    for (const row of rows) assert.equal(row.total, sum(rows));
  }, { timeout: 3 * usagePublishMs });
  await each(async node => {
    const reply = await keep.call(node, { key: 'large', bytes: 196608 });
    assert.ok(reply.status >= 400, reply.text);
    assert.match(reply.text, /QUOTA_EXCEEDED/);
  });
  (await snapshot()).forEach((row, i) => {
    assert.deepEqual(row.identity, before[i].identity);
    assert.ok(row.local > before[i].local && row.refusals > refused[i].refusals);
    assert.equal(row.neighbor, before[i].neighbor);
  });
}

export default { name: 'namespace-storage', options: { configureNode: () => ({ durableObjects: { usagePublishMs } }) }, run };
