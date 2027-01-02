import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createDatabaseHomes, shardOwnerOrder } from '../cases.mjs';
import { eventually, json, request, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { termsPrefix } from './ownership-chain.mjs';
import { fixtureProcesses } from './register.mjs';

// Keep these small histories below the snapshot threshold.
const restartOwner = 'node-1';
const options = {
  nodeEnvironment: node => ({
    // Keep covered files for a day, so that every name stays to be inspected.
    COWORKERD_UPLOAD_POLICY_FOR_TEST: '1000,3,33554432,1073741824,300000,86400000',
    // The partnered restart rebuilds from the bucket. Give publication
    // only the verified tip, as it would receive from a reused image.
    // The two possible takeover nodes keep the full cold-open index.
    COWORKERD_UPLOAD_TIP_ONLY_FOR_TEST: node === restartOwner ? '1' : '0',
  }),
};

const worker = `
  import { DurableObject } from 'cloudflare:workers';
  export class Page extends DurableObject {
    async fetch(request) {
      if (request.method === 'POST') await this.ctx.storage.put('value', await request.json());
      return Response.json(await this.ctx.storage.get('value'));
    }
  }
  export class Ledger extends DurableObject {
    async alarm() {}
    async fetch(request) {
      if (request.method === 'DELETE') {
        this.ctx.facets.delete('page');
        return Response.json(true);
      }
      if (new URL(request.url).searchParams.has('alarm')) {
        await this.ctx.storage.setAlarm(Date.now() + 3600000);
      }
      const child = this.ctx.facets.get('page', () => ({ class: this.ctx.exports.Page }));
      if (request.method === 'POST') await this.ctx.storage.put('value', await request.clone().json());
      const response = await child.fetch(request);
      if (!response.ok) return response;
      return Response.json([await this.ctx.storage.get('value'), await response.json()]);
    }
  }
  export default { fetch(req, env) { return env.DB.getByName(new URL(req.url).searchParams.get('name')).fetch(req); } };
`;

function logs(keys, prefix, level) {
  return keys.filter(k => k.startsWith(prefix + 'log' + level + '-')).map(key => {
    const [, a, b, term] = /log[01]-([\da-f]+)-([\da-f]+)-([\da-f]+)\.ltx$/.exec(key);
    return { key, start: parseInt(a, 16), end: parseInt(b, 16), term };
  });
}

export async function publicationFixture(cluster) {
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('publication', { durableObjectNamespaces: 64 + 1 }); // Ledger
  await cluster.deploy(tenant, 'probe', worker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
    durable_objects: { bindings: [{ name: 'DB', class_name: 'Ledger' }] },
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Ledger',
    { token: tenant.token });
  const object = (id, name) => createHash('sha256').update(Buffer.from(id, 'hex')).update('name').update(name).digest();
  // Put both roots on the node whose restart exercises the tip-only path.
  const placement = name => {
    const root = object(namespaceId, name);
    const shard = Number(root.readBigUInt64BE() % BigInt(shards));
    const [owner, client] = shardOwnerOrder(cluster.nodes, namespaceId, shard);
    const prefix = 'do/' + namespaceId + '/objects/' + root.toString('hex') + '/';
    return { prefix, shard, owner, client, name };
  };
  let home = placement('primary');
  for (let i = 0; home.owner !== restartOwner && i < 256; ++i) home = placement('primary-' + i);
  const { prefix, shard, owner, client } = home;
  assert.equal(owner, restartOwner);
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map([[owner, 1]]));
  const [db] = databases.get(owner);
  const scopes = {
    root: prefix + '00000000/', facet: prefix + '00000001/',
    d1: 'do/' + db.namespaceId + '/objects/' + object(db.namespaceId, 'database').toString('hex') + '/00000000/',
  };
  const sql = async sql => json(await request(cluster.urls.apiserver, db.path + '/query',
    { method: 'POST', token: tenant.token, body: { sql }, timeout: 20000 }), 200, sql).results;
  const call = async (value, target = home) => {
    const path = '/publication/probe?name=' + target.name;
    return json(await request(cluster.urls[target.client], path,
      { timeout: 20000, ...(value && { method: 'POST', body: value }) }), 200, 'root and child');
  };
  const rootTerms = termsPrefix({ namespaceId, shard });
  const databaseTerms = termsPrefix({ namespaceId: db.namespaceId,
    shard: Number(object(db.namespaceId, 'database').readBigUInt64BE() % BigInt(db.shards)) });
  const retained = new Set();
  const list = async () => {
    const { keys } = await fixtureStore(cluster, 'list', 'do/');
    for (const k of keys) if (Object.values(scopes).some(dir => k.startsWith(dir))) retained.add(k);
    return keys;
  };
  const daemon = fixtureProcesses(cluster).get(owner);
  // A separate object can lose a facet without resetting the measured histories.
  const scratch = async (name, method) => json(await request(cluster.urls[client],
    '/publication/probe?name=' + name + (method === 'POST' ? '&alarm' : ''),
    { method, timeout: 20000, ...(method === 'POST' && { body: { name } }) }), 200, method);
  return { owner, scopes, rootTerms, databaseTerms, call, sql, daemon, list, retained, scratch, tenant, placement };
}

async function run(cluster) {
  const { owner, scopes, rootTerms, databaseTerms, call, sql, daemon, list, retained } =
      await publicationFixture(cluster);
  let value = 0;
  async function verify(recovery) {
    // Retry routing during a transition, never an incorrect successful read.
    const read = (target, probe) => recovery ? eventually(recovery + ' ' + target, probe, { timeout: 90000 }) : probe();
    assert.deepEqual(await read('root and facet', () => call()), [value, value]);
    assert.deepEqual(await read('D1', () => sql('SELECT value FROM ledger ORDER BY value')),
      Array.from({ length: value }, (_, i) => ({ value: i + 1 })));
  }
  const previousTerm = {};
  async function phase(stage, writes) {
    const before = await list();
    for (let i = 0; i < writes; i++) {
      const previous = await list();
      ++value;
      assert.deepEqual(await call(value), [value, value]);
      await sql(value === 1 ? 'CREATE TABLE ledger AS SELECT 1 AS value' : 'INSERT INTO ledger VALUES (' + value + ')');
      await eventually('all three writes published ' + value, async () => {
        const keys = await list();
        for (const [name, dir] of Object.entries(scopes)) {
          assert.ok(logs(keys, dir, 0).some(f => !previous.includes(f.key)), name + ' small log missing');
        }
      });
    }
    const result = await eventually('new multi-log merges after ' + stage, async () => {
      const keys = await list();
      const result = {};
      for (const [name, dir] of Object.entries(scopes)) {
        const small = logs(keys, dir, 0);
        const merged = logs(keys, dir, 1).find(f => !before.includes(f.key) &&
          small.filter(g => !before.includes(g.key) && g.start >= f.start && g.end <= f.end).length >= 2);
        assert.ok(merged, name + ': ' + keys.filter(k => k.startsWith(dir)).join(' '));
        result[name] = { small: small.length, merged };
      }
      return result;
    });
    await verify();
    const { records } = await fixtureStore(cluster, 'chains', 'do/');
    for (const [name, { small, merged }] of Object.entries(result)) {
      const record = records[(name === 'd1' ? databaseTerms : rootTerms) + merged.term];
      if (stage === 'takeover') assert.notEqual(record.nodeId, owner);
      else assert.equal(record.nodeId, owner);
      if (stage !== 'fresh') {
        assert.ok(merged.term > previousTerm[name], 'same term after restart or takeover');
        assert.ok(logs(before, scopes[name], 0).some(f => f.term === previousTerm[name] &&
          f.start >= merged.start && f.end <= merged.end), 'merge omitted inherited log');
      }
      if (stage === 'restart') {
        const tip = Math.max(...logs(before, scopes[name], 0).map(f => f.end));
        // The node's data threads queue their lines for the control loop. The
        // merged file can be listed a moment before its line can be read.
        await eventually('restart replay for ' + name, async () => {
          const replay = (await cluster.compose(['logs', '--no-color', owner], { maxBuffer: 16 << 20 })).split('\n');
          assert.ok(replay.some(line => {
            if (!line.includes('publication-merge-replay') || !line.includes(scopes[name])) return false;
            const event = JSON.parse(line.slice(line.indexOf('{')));
            return event.openedThrough === tip && event.verifiedThrough >= merged.end;
          }), 'missing restart replay for ' + name);
        }, { timeout: 10000 });
      }
      previousTerm[name] = merged.term;
      console.log('publication-merges', stage, name, record.nodeId, small, merged.key.slice(scopes[name].length));
    }
  }

  // Leave one published small log on both sides of the restart. Each
  // successor has to merge an inherited boundary with two new files.
  await phase('fresh', 4);
  const previous = (await cluster.state(owner)).membership;
  await daemon.stop('kill');
  await daemon.restore('kill');
  await eventually('same node restarted', async () => {
    const now = (await cluster.state(owner)).membership;
    assert.notEqual(now.instance, previous.instance);
    assert.ok(BigInt(now.epoch) > BigInt(previous.epoch));
  });
  await waitForDurableMembership(cluster);
  await verify('restart');
  await phase('restart', 3);
  await daemon.stop('kill');
  try {
    await verify('takeover');
    await phase('takeover', 2);
  } finally {
    await daemon.restore('kill');
  }
  const final = new Set(await list());
  for (const key of retained) assert.ok(final.has(key), 'lost ' + key);
  const trace = await cluster.compose(['logs', '--no-color', ...cluster.nodes], { maxBuffer: 16 << 20 });
  for (const line of trace.split('\n')) {
    if (line.includes('publication-merge-replay')) {
      assert.equal(JSON.parse(line.slice(line.indexOf('{'))).nodeId, owner, 'cold index missed an inherited end');
    }
    if (/task-failed|object-operation-failed|error/i.test(line)) {
      assert.doesNotMatch(line, /checksum|chain|plan exceeds|record limit|planning (limit|capacity)|publication boundary|too many (files|records)|merge history|merge input|file job already active/i);
    }
  }
}

export default { name: 'publication-merges', options, run, timeoutMs: 300000 };
