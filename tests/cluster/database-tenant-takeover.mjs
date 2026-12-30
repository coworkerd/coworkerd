import assert from 'node:assert/strict';
import { eventually, waitForDurableMembership } from './cluster.mjs';

// Limit concurrent setup and SQL so the test measures pinned tenants,
// independently of connection, miss-rate and in-flight request limits.
async function each(rows, concurrency, run) {
  const pending = rows.values();
  await Promise.all(Array.from({ length: concurrency }, async () => {
    for (const row of pending) await run(row);
  }));
}

export async function databaseTenantTakeover(cluster) {
  assert.deepEqual(cluster.nodes, ['node-1', 'node-2']);
  await waitForDurableMembership(cluster);
  const rows = Array.from({ length: 300 }, (_, i) => {
    const name = 'dbt-' + String(i + 1).padStart(3, '0');
    return { name, value: i + 1, path: '/v1/tenants/' + name };
  });
  const last = new Map();
  await each(rows, 4, async row => {
    await cluster.api('/v1/tenants', { method: 'POST', body: { name: row.name }, timeout: 20000 });
    const { database, change } = await cluster.api(row.path + '/databases/records', { method: 'POST', timeout: 20000 });
    row.namespace = database.namespaceId;
    // Sequences from different writers cannot be compared.
    const previous = last.get(change.writer);
    if (!previous || BigInt(previous.change.sequence) < BigInt(change.sequence))
      last.set(change.writer, { path: row.path, change });
  });
  assert.equal(new Set(rows.map(row => row.namespace)).size, rows.length);
  await Promise.all([...last.values()].map(({ path, change }) =>
    cluster.waitForChange(path, change, { timeout: 60000 })));

  const query = async (row, sql) => {
    const result = await cluster.api(row.path + '/databases/records/query', {
      method: 'POST', body: { sql }, timeout: 40000,
    });
    assert.equal(result.success, true, row.name);
    return result.results;
  };
  const verify = () => each(rows, 2, async row => {
    assert.deepEqual(await query(row, 'SELECT v FROM proof'), [{ v: row.value }], row.name);
  });
  const ownership = async nodes => {
    const owners = new Map();
    for (const node of nodes) {
      const { deployment, durableShards } = await cluster.state(node, { timeout: 15000 });
      const resident = new Set(deployment.residentTenants);
      let held = 0;
      for (const row of rows) {
        if (!durableShards.held.namespaces[row.namespace]?.shards.length) continue;
        assert.ok(resident.has(row.name), node + ' lost its tenant ' + row.name);
        assert.ok(!owners.has(row.namespace), 'two owners for ' + row.name);
        owners.set(row.namespace, node);
        ++held;
      }
      assert.ok(held > 0, node + ' must own databases');
      console.log(node, { held, resident: resident.size });
    }
    assert.equal(owners.size, rows.length, 'expected one held shard per tenant database');
  };
  await each(rows, 2, row => query(row, 'CREATE TABLE proof AS SELECT ' + row.value + ' AS v'));
  await verify();
  await ownership(cluster.nodes);

  const [survivor, lost] = cluster.nodes;
  await cluster.compose(['kill', '-s', 'SIGKILL', lost]);
  await eventually('the surviving node and the API server agree on membership', async () => {
    const { membership } = await cluster.state(survivor);
    const active = members => members.filter(member => member.state === 'active').map(member => member.nodeId);
    assert.deepEqual(active(membership.members), [survivor]);
    assert.deepEqual(active((await cluster.api('/v1/status')).nodes), [survivor]);
  }, { timeout: 90000, interval: 1000 });

  // Every query must succeed on its first attempt. The surviving node now
  // holds the default tenant and all 300 databases, past the old 256 limit.
  await verify();
  await ownership([survivor]);
}
