import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { json, request, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';

const interval = 30000;
const floor = 4 << 20;
const worker = `
  import { DurableObject } from 'cloudflare:workers';
  export class Ledger extends DurableObject {
    async fetch(req) {
      const sql = this.ctx.storage.sql;
      const n = await req.json();
      if (n === 1) sql.exec('CREATE TABLE ledger (slot INTEGER PRIMARY KEY, n INTEGER, pad BLOB)');
      // Keep the database below the floor while changing more than half of it per interval.
      sql.exec('INSERT OR REPLACE INTO ledger VALUES (?, ?, randomblob(16384))', n % 160, n);
      return Response.json({ n, id: this.ctx.id.toString(), bytes: sql.databaseSize });
    }
  }
  export default { fetch(req, env) { return env.DB.getByName('steady').fetch(req); } };
`;

async function run(cluster) {
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('steady');
  await cluster.deploy(tenant, 'probe', worker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
    durable_objects: { bindings: [{ name: 'DB', class_name: 'Ledger' }] },
  } });
  const { namespaceId } = await cluster.api(tenant.path + '/workers/probe/namespaces/Ledger',
    { token: tenant.token });

  let confirmed = 0, id, done = false;
  async function write() {
    const reply = json(await request(cluster.urls['node-1'], '/steady/probe',
      { method: 'POST', body: confirmed + 1, timeout: 20000 }), 200, 'steady write');
    id ??= reply.id;
    assert.equal(reply.id, id);
    assert.equal(reply.n, ++confirmed);
    assert.ok(reply.bytes > 0 && reply.bytes < floor, 'unexpected database size ' + reply.bytes);
  }

  const start = performance.now();
  await write();
  const prefix = 'do/' + namespaceId + '/objects/' + id + '/00000000/';
  // LIST runs independently. Never wait between a confirmation and the next request.
  const writer = (async () => {
    while (!done) await write();
  })().finally(() => { done = true; });
  writer.catch(() => {}); // Joined below, including on a failed observation.
  try {
    let previous = start, threshold;
    while (!done) {
      const before = performance.now();
      const { records } = await fixtureStore(cluster, 'sizes', prefix);
      const files = Object.keys(records);
      const small = files.filter(k => k.startsWith(prefix + 'log0-'));
      const bytes = small.reduce((total, k) => total + records[k], 0);
      const snapshot = files.find(k => k.startsWith(prefix + 'snapshot-'));
      const now = performance.now();
      // Before the first snapshot the selected chain consists entirely of small logs.
      assert.ok(!files.some(k => k.startsWith(prefix + 'log1-')), 'unexpected merge');
      if (bytes >= floor && threshold === undefined) threshold = previous;
      if (snapshot || now - start > 4 * interval) {
        console.log('steady writes', prefix, confirmed, small.length, bytes, 'thresholdMs',
          Math.round(threshold - start), 'elapsedMs', Math.round(now - start), snapshot);
      }
      assert.ok(threshold !== undefined || now - start < 4 * interval, 'snapshot threshold never reached');
      // Use the start of the preceding LIST as a lower bound on the crossing time.
      assert.ok(threshold === undefined || now - threshold <= 2 * interval, 'overdue snapshot for ' + prefix);
      if (snapshot) {
        assert.ok(threshold !== undefined, 'snapshot before threshold');
        return;
      }
      previous = before;
      await delay(1000);
    }
  } finally {
    done = true;
    await writer;
  }
}

// The usual policy, but covered logs stay for a day to be counted.
const options = {
  nodeEnvironment: () => ({ COWORKERD_UPLOAD_POLICY_FOR_TEST: '30000,64,33554432,4194304,300000,86400000' }),
};

export default { name: 'publication-steady-writes', options, run, timeoutMs: 220000, weight: 2 };
