import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { json, request } from '../cluster.mjs';
import { restartCold, runProbe } from './combined-root.mjs';

const select = 'SELECT id, value FROM ledger ORDER BY id';
const worker = `export default {
  async fetch(request, env) {
    return Response.json((await env.DB.prepare(${JSON.stringify(select)}).all()).results);
  }
};`;

export function checkReplacement(source, neighbor, replacement, tables) {
  assert.equal(replacement.name, source.name);
  assert.notEqual(replacement.namespaceId, source.namespaceId, 'reused the deleted namespace');
  assert.notEqual(replacement.namespaceId, neighbor.namespaceId, 'reused the sibling namespace');
  assert.deepEqual(tables, [], 'found the old table in the new database');
}

async function run(cluster, barriers) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('smoke');
  const path = name => tenant.path + '/databases/' + name;
  const progress = tenant.path + '/database-restores/' + randomUUID();
  assert.deepEqual(await cluster.api(progress), { known: false });
  const create = async name => {
    const { change, database } = await cluster.api(path(name), { method: 'POST' });
    assert.equal(database.name, name);
    assert.equal(database.status, 'active');
    assert.match(database.namespaceId, /^[a-f0-9]{64}$/);
    await cluster.waitForChange(tenant.path, change);
    return database;
  };
  const source = await create('source');
  const neighbor = await create('neighbor');
  assert.notEqual(source.namespaceId, neighbor.namespaceId);
  await cluster.deploy(tenant, 'reader', worker, { wrangler: {
    d1_databases: [{ binding: 'DB', database_name: neighbor.name }],
  } });
  const cold = await restartCold(cluster, barriers, [tenant.name]);
  const query = async (db, sql, params) => {
    const reply = await cluster.api(path(db.name) + '/query', { method: 'POST', body: { sql, params }, timeout: 35000 });
    assert.equal(reply.success, true);
    return reply.results;
  };
  async function populate(db) {
    await query(db, 'CREATE TABLE ledger(id INTEGER PRIMARY KEY, value TEXT)');
    const value = randomUUID();
    await query(db, 'INSERT INTO ledger VALUES (1, ?)', [value]);
    const rows = [{ id: 1, value }];
    assert.deepEqual(await query(db, select), rows);
    return rows;
  }
  const original = await populate(source);
  const sibling = await populate(neighbor);
  assert.notDeepEqual(original, sibling);
  const boundRead = async operation => {
    const result = await request(cluster.urls[node], '/' + tenant.name + '/reader', { timeout: 35000 });
    barriers.clientResult(barriers.step(node, operation, neighbor.namespaceId, 1), { status: result.status });
    assert.deepEqual(json(result, 200, 'sibling D1 binding'), sibling);
  };
  await boundRead('before-deletion');
  console.log('Cold SQL write, SQL reads and adjacent D1 binding matched', { epoch: cold.membership.epoch });
  const removed = await cluster.api(path(source.name), { method: 'DELETE' });
  assert.equal(removed.database.namespaceId, source.namespaceId);
  await cluster.waitForChange(tenant.path, removed.change);
  const denied = await cluster.api(path(source.name) + '/query', {
    method: 'POST', body: { sql: select }, status: 404,
  });
  assert.equal(denied.code, 'NOT_FOUND');
  // Keep the original Worker result. An independent SQL request may
  // succeed even when the binding is refused, so read it only afterwards.
  let failure;
  try {
    await boundRead('after-deletion');
  } catch (error) {
    failure = error;
    console.error('First sibling binding read failed', error.message);
  }
  const current = await cluster.api(path(neighbor.name));
  assert.equal(current.database.namespaceId, neighbor.namespaceId);
  assert.deepEqual(await query(neighbor, select), sibling);
  console.log('Deleted SQL refused and the original sibling registration returned its row by SQL');
  const replacement = await create(source.name);
  const tables = await query(replacement, "SELECT name FROM sqlite_schema WHERE name = 'ledger'");
  checkReplacement(source, neighbor, replacement, tables);
  const fresh = await populate(replacement);
  assert.notDeepEqual(fresh, original);
  assert.deepEqual(await query(neighbor, select), sibling);
  console.log('A fresh namespace under the old name started empty and retained its own value');
  await boundRead('after-replacement');
  assert.deepEqual(await cluster.api(progress), { known: false });
  const after = await cluster.state(node);
  assert.equal(after.server.startedAtUnixMs, cold.server.startedAtUnixMs);
  assert.equal(after.membership.epoch, cold.membership.epoch);
  if (failure) throw failure;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  await runProbe('combined-database', { singleNode: true, nodeComposeResources: { cpus: 2 } }, run);
}
