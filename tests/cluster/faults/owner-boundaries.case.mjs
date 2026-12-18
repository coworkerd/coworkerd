import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { DatabaseSync } from 'node:sqlite';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { eventually, json, request } from '../cluster.mjs';
import { checkRows, ownerFiles, replayOwner } from './owner-history.mjs';

const source = `
  import { DurableObject } from 'cloudflare:workers';
  export class Ledger extends DurableObject {
    async fetch(request) {
      const { sql } = this.ctx.storage;
      if (request.method === 'POST') {
        const { id, value } = await request.json();
        this.ctx.storage.transactionSync(() => {
          sql.exec('CREATE TABLE IF NOT EXISTS writes(id INTEGER PRIMARY KEY, value TEXT NOT NULL)');
          sql.exec('INSERT OR IGNORE INTO writes VALUES (?, ?)', id, value);
        });
      }
      return Response.json({ object: this.ctx.id.toString(),
        rows: sql.exec('SELECT id, value FROM writes ORDER BY id').toArray() });
    }
  }
  export default { fetch(req, env) { return env.DB.getByName('ledger').fetch(req); } };
`;

async function deploy(cluster, name, values) {
  const tenant = await cluster.tenant(name);
  await cluster.deploy(tenant, 'ledger', source, { wrangler: {
    durable_objects: { bindings: [{ name: 'DB', class_name: 'Ledger' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
  } });
  const { namespaceId } = await cluster.api(tenant.path + '/workers/ledger/namespaces/Ledger',
    { token: tenant.token });
  assert.match(namespaceId, /^[a-f0-9]{64}$/);
  const object = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('nameledger').digest('hex');
  const directory = 'do/' + namespaceId + '/objects/' + object + '/00000000/';
  const rows = values.map((value, i) => ({ id: i + 1, value }));
  return { name, route: '/' + name + '/ledger', namespaceId, directory, object, rows };
}

// The fresh root has one small log and its cuts. Bind the two positions
// and term in that name to the actual bytes read back from the bucket.
function rootListing(directory, listing) {
  const [, namespaceId, , objectId] = directory.split('/');
  const db = { namespaceId, objectId, number: 0 };
  const rows = listing.map(({ key, body }) => {
    assert.ok(key.startsWith(directory));
    const name = key.slice(directory.length);
    const hex = value => BigInt('0x' + value);
    const log = /^log0-([a-f0-9]{16})-([a-f0-9]{16})-([a-f0-9]{8})-([a-f0-9]{16})\.ltx$/.exec(name);
    if (log) return { key, bytes: Buffer.from(body, 'base64'), parsed: { ...db, kind: 'small-log',
      first: hex(log[1]), last: hex(log[2]), generation: hex(log[3]), term: hex(log[4]) } };
    const cut = /^cut-([a-f0-9]{16})-([a-f0-9]{8})-([a-f0-9]{16})-([a-f0-9]{8})-([a-f0-9]{16})$/.exec(name);
    if (cut) return { key, parsed: { ...db, kind: 'cut', first: hex(cut[1]),
      generation: hex(cut[2]), term: hex(cut[3]),
      previousCut: hex(cut[5]) ? { generation: hex(cut[4]), term: hex(cut[5]) } : null } };
    return { key, parsed: null };
  });
  return ownerFiles(rows, db);
}

async function run(cluster, b) {
  const [node] = cluster.nodes;
  const step = (op, pos, attempt = 1) => b.step(node, op, pos, attempt);
  const control = async (op, ...args) => JSON.parse(await cluster.compose(
    ['exec', '-T', 'owner-relay', 'node', '/faults/owner-relay.mjs', op, ...args], { cleanup: op === 'close' }));
  b.onCleanup(() => control('close'));
  // Keep the Worker, class, binding, object name and request numbers identical.
  // An accidental lookup by any of these alone must return the wrong value.
  const a = await deploy(cluster, 'history', ['one', 'two']);
  const other = await deploy(cluster, 'witness', ['red', 'blue']);
  assert.notEqual(a.namespaceId, other.namespaceId);
  assert.notEqual(a.object, other.object);
  const clients = db => b.clientResults.filter(event => event.detail.namespaceId === db.namespaceId);
  async function call(db, row, attempt = 1) {
    const reply = json(await request(cluster.urls[node], db.route,
      { ...(row && { method: 'POST', body: row }), timeout: 20_000 }), 200, db.name);
    if (row) b.clientResult(step('write', db.name + '/' + row.id, attempt),
      { namespaceId: db.namespaceId, database: 0, ...row, outcome: 'confirmed' });
    assert.equal(reply.object, db.object);
    checkRows(clients(db), 0, reply.rows);
  }
  for (const i of [0, 1]) {
    await call(a, a.rows[i]);
    await call(other, other.rows[i]);
  }
  await call(a);
  await call(other);
  await control('arm/' + a.namespaceId);

  const state = await cluster.state(node);
  const child = state.processes.entries.find(p => p.processClass === 'durable' && p.state === 'ready');
  assert.ok(child);
  // Rotation retires the process. The next routed read opens the root
  // and triggers the drain of the old writer.
  const rotate = '/__coworkerd/rotate?process=' + child.processId;
  const { requests: [rotation] } = json(await request(cluster.urls[node], rotate,
    { method: 'POST', token: cluster.management }), 200, 'rotate');
  await eventually('replacement process ready', async () => {
    const status = '/__coworkerd/rotation?requests=' + rotation.requestId;
    const progress = json(await request(cluster.urls[node], status, { token: cluster.management }), 200, 'drain');
    assert.equal(progress.requests[0].status, 'completed');
    const { processes } = await cluster.state(node);
    const next = processes.entries.find(p => p.processId === child.processId);
    assert.equal(next.state, 'ready');
    assert.equal(next.generation, child.generation + 1);
  });
  async function inspect(db, stage) {
    const list = await control('probe', db.directory);
    const files = rootListing(db.directory, list);
    const firstTerm = (1n << 64n) | 1n;
    assert.ok(files.some(f => f.kind === 'cut' && f.term === firstTerm && f.first === 1n));
    const log = files.find(f => f.kind === 'small-log' && f.term === firstTerm);
    assert.equal(log?.first, 1n);
    assert.equal(log.last, 2n);
    const history = replayOwner(files);
    assert.deepEqual(history.selected, [log.key]);
    assert.equal(history.through, 2n);
    b.observe(step('listing', db.name + '/' + stage), { names: list.map(f => f.key), selected: history.selected,
      through: history.through, checksum: history.sum, pages: history.pages.length });
    const path = join(cluster.directory, db.name + '-' + stage + '.sqlite');
    await writeFile(path, Buffer.concat(history.pages));
    const sql = new DatabaseSync(path, { readOnly: true });
    try {
      assert.equal(sql.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
      const rows = sql.prepare('SELECT id, value FROM writes ORDER BY id').all().map(row => ({ ...row }));
      checkRows(clients(db), 0, rows);
      assert.deepEqual(rows, db.rows);
    } finally {
      sql.close();
    }
    return history;
  }

  // The witness has drained before the other tenant loses its storage reply.
  await call(other);
  const witness = await inspect(other, 'before');
  const event = step('small-log-after', a.object);
  const gate = b.hold(event);
  const opening = request(cluster.urls[node], a.route, { timeout: 30_000 })
    .then(response => ({ response }), error => ({ error }));
  const pending = b.afterWrite(event, () => control('after'));
  const receipt = await Promise.race([gate.reached, pending]);
  assert.equal(receipt.status, 200);
  assert.equal(receipt.conditional, true);
  await gate.stop('kill');
  const image = await inspect(a, 'created');
  assert.deepEqual(image.selected, [receipt.key]);
  assert.notEqual(image.sum, witness.sum);
  assert.deepEqual(await control('finish'), { creates: 1 });
  gate.release();
  await pending;
  await gate.restore();
  const interrupted = await opening;
  assert.equal(interrupted.error?.name, 'TypeError', 'expected a broken connection at reopen');
  const next = await eventually('the original node restarted', async () => {
    const current = await cluster.state(node);
    assert.notEqual(current.server.startedAtUnixMs, state.server.startedAtUnixMs);
    assert.ok(current.processes.entries.some(p => p.processClass === 'durable' && p.state === 'ready'));
    return current;
  });
  assert.ok(BigInt(next.membership.epoch) > BigInt(state.membership.epoch));
  await call(a);
  await call(other);
  await call(a, a.rows[1], 2);
  await call(other);
  for (const [db, prior] of [[a, image], [other, witness]]) {
    const recovered = await inspect(db, 'reopened');
    assert.deepEqual(recovered.pages, prior.pages);
    console.log('Owner replay', db.name, recovered.selected[0], recovered.pages.length,
      'pages, checksum', recovered.sum.toString(16));
  }
}

export default {
  name: 'owner-boundaries', run,
  options: {
    singleNode: true, nodeComposeResources: { cpus: 2 },
    composeOverlay: fileURLToPath(new URL('./owner-relay.yml', import.meta.url)),
    configureNode: () => ({ storage: { endpoint: 'http://owner-relay:8335',
      credentialsFile: '/var/lib/coworkerd-secrets/server.json' } }),
  },
};
