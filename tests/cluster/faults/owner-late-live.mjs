// Explicit run with coworkerd-data-ox-keys in COWORKERD_CLUSTER_BIN_DIR:
// node tests/cluster/faults/owner-late-live.mjs <kernel>
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import { waitForDurableMembership } from '../cases.mjs';
import { eventually, json, request } from '../cluster.mjs';
import { withBarriers } from './barriers.mjs';
import { checkRows, ownerFiles, replayOwner } from './owner-history.mjs';
import { partnerRecords } from './owner-journal.mjs';
import { loseReply } from './owner-reply.mjs';
import { oxKeys } from './ox.mjs';
import { fixtureProcesses } from './register.mjs';

const route = '/history/ledger';
const source = `import { DurableObject } from 'cloudflare:workers';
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
export default { fetch(req, env) { return env.DB.getByName('ledger').fetch(req); } };`;

async function deploy(cluster) {
  const tenant = await cluster.tenant('history');
  await cluster.deploy(tenant, 'ledger', source, { wrangler: {
    durable_objects: { bindings: [{ name: 'DB', class_name: 'Ledger' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/ledger/namespaces/Ledger',
    { token: tenant.token });
  const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('nameledger').digest();
  const shard = Number(id.readBigUInt64BE() % BigInt(shards));
  const rank = node => createHash('sha256').update(namespaceId + '/' + shard + '\0' + node).digest().readBigUInt64BE();
  const nodes = cluster.nodes.toSorted((a, b) => Number(rank(b) - rank(a)) || a.localeCompare(b));
  return { database: { namespaceId, objectId: id.toString('hex'), number: 0 }, shard, nodes };
}

async function rotate(cluster, node) {
  const state = await cluster.state(node);
  const child = state.processes.entries.find(p => p.processClass === 'durable' && p.state === 'ready');
  const url = cluster.urls[node], token = cluster.management;
  const start = '/__coworkerd/rotate?process=' + child.processId;
  const { requests: [turn] } = json(await request(url, start, { method: 'POST', token }), 200, 'rotate');
  await eventually('replacement reader', async () => {
    const query = '/__coworkerd/rotation?requests=' + turn.requestId;
    assert.equal(json(await request(url, query, { token }), 200, 'rotation').requests[0].status, 'completed');
    const { processes } = await cluster.state(node);
    const replacement = processes.entries.find(p => p.processId === child.processId);
    assert.equal(replacement.state, 'ready');
    assert.equal(replacement.generation, child.generation + 1);
  });
}

async function retained(cluster, term, objectId) {
  const command = 'cd /var/lib/coworkerd/partner-records; for f in *.head *.record; do ' +
    '[ -f "$f" ] || continue; echo "$f"; base64 -w0 "$f"; echo; done';
  const copies = await Promise.all(term.partners.map(async node => {
    const lines = (await cluster.compose(['exec', '-T', node, 'sh', '-ec', command])).split('\n');
    const files = new Map();
    for (let i = 0; i + 1 < lines.length; i += 2) files.set(lines[i], Buffer.from(lines[i + 1], 'base64'));
    return partnerRecords({ ...term, number: term.epoch }, objectId, files);
  }));
  const best = copies.toSorted((a, b) => b.length - a.length)[0];
  assert.equal(best.length, 2);
  for (const records of copies) assert.deepEqual(records, best.slice(0, records.length));
  assert.ok(copies.filter(copy => copy.length === 2).length >= term.confirmations);
  return best;
}

async function run(cluster, b) {
  const { database, shard, nodes } = await deploy(cluster);
  const [owner, successor] = nodes;
  const { namespaceId, objectId } = database;
  const step = (node, op, position) => b.step(node, op, position, 1);
  const execute = async (script, op, ...args) => JSON.parse(await cluster.compose(
    ['exec', '-T', 'owner-late', 'node', '/faults/' + script, op, ...args], { cleanup: op === 'close' }));
  const control = (...args) => execute('owner-late-store.mjs', ...args);
  b.onCleanup(() => control('close'));
  await waitForDurableMembership(cluster);
  const names = await control('select', namespaceId, objectId, String(shard), owner, successor);
  const directory = names.log.slice(0, names.log.lastIndexOf('/') + 1);
  const parser = join(process.env.COWORKERD_CLUSTER_BIN_DIR ?? 'build', 'coworkerd-data-ox-keys');

  async function replay(list) {
    const parsed = await oxKeys(parser, list.map(f => f.key), { signal: b.signal });
    return replayOwner(ownerFiles(parsed.map((row, i) => ({
      ...row, bytes: list[i].body && Buffer.from(list[i].body, 'base64'),
    })), database));
  }
  const rows = [{ id: 1, value: 'one' }, { id: 2, value: 'two' }];
  const expected = { object: objectId, rows };
  const write = body => request(cluster.urls[owner], route, { method: 'POST', body, timeout: 60_000 });
  const record = (row, outcome) => b.clientResult(step(owner, 'write', row.id), { database: 0, ...row, outcome });
  assert.deepEqual(json(await write(rows[0]), 200, 'first'), { object: objectId, rows: [rows[0]] });
  record(rows[0], 'confirmed');
  await loseReply(b, step(owner, 'reply-before', 2), rows[1],
    async row => json(await write(row), 200, 'second'), reply => assert.deepEqual(reply, expected));

  const old = await control('term', '1');
  assert.equal(old.nodeId, owner);
  assert.equal(old.start, 'open');
  assert.equal(old.epoch, '1');
  assert.equal(old.shard, shard);
  assert.equal(old.namespaceId, namespaceId);
  assert.deepEqual(old.partners.toSorted(), nodes.slice(1).sort());
  assert.equal(old.confirmations, 2);

  // The third request must reopen this root. Stop the old owner while
  // its drain is in flight, before dispatch of that request.
  await rotate(cluster, owner);
  const third = { id: 3, value: 'three' };
  const oldPut = step(owner, 'small-log-before', names.log);
  const stopped = b.hold(oldPut);
  const thirdReply = write(third).catch(error => ({ status: 0, text: error.message }));
  const sending = b.afterWrite(oldPut, () => control('owner'));
  const capture = await Promise.race([stopped.reached, sending]);
  assert.ok(capture.conditional && capture.node === owner);
  await stopped.stop();
  const copies = await retained(cluster, old, objectId);
  const image = copies.at(-1);
  async function inspect(stage, selected) {
    const list = await execute('owner-relay.mjs', 'probe', directory);
    const result = await replay(list);
    b.observe(step('storage', 'listing', stage), { names: list.map(f => f.key), selected: result.selected,
      through: result.through, sum: result.sum });
    assert.deepEqual(result.selected, selected ? [selected] : []);
    assert.equal(result.through, selected ? 2n : 0n);
    if (selected) assert.deepEqual(result.pages, image.pages);
  }
  async function compare(put) {
    assert.equal(put.key, names.log);
    assert.equal(put.conditional, true);
    const pending = await replay([{ key: put.key, body: put.blob }]);
    assert.deepEqual(pending.pages, image.pages);
  }
  await compare(capture);
  await inspect('before', null);
  const part = await control('stage');
  assert.equal(part.length, Buffer.from(capture.blob, 'base64').length);
  await inspect('staged', null);

  const survivors = nodes.slice(1).sort();
  await eventually('both votes available without the owner', () => Promise.all(survivors.map(async node => {
    const { membership } = await cluster.state(node);
    assert.equal(membership.selfExpired, false);
    const active = membership.members.filter(m => m.state === 'active' && m.durableProcesses > 0);
    assert.deepEqual(active.map(m => m.nodeId).sort(), survivors);
  })), { timeout: 45_000, interval: 400 });
  async function read() {
    const result = json(await request(cluster.urls[successor], route, { timeout: 20_000 }), 200, 'successor');
    checkRows(b.clientResults, 0, result.rows);
    assert.deepEqual(result, expected);
  }
  await read();
  const next = await control('term', '2');
  assert.equal(next.nodeId, successor);
  assert.equal(next.start, 'open');
  assert.equal(next.epoch, '2');
  assert.deepEqual(next.previous, { epoch: old.epoch, nodeId: owner, nodeEpoch: old.nodeEpoch });
  const held = await control('partner');
  assert.ok(old.partners.includes(held.node) && held.node !== successor);
  await compare(held);
  await inspect('open', names.log);
  const late = await control('release-partner');
  assert.equal(late.status, 412);
  const open = (await control('traffic')).find(e => e.key === names.epochs + '0000000000000002.start' &&
    e.method === 'PUT' && e.status === 200);
  assert.ok(held.start < open.start && open.end < late.end, 'partner upload must straddle OPEN');
  await inspect('late-partner', names.log);

  const completion = step(owner, 'multipart', names.snapshot);
  const gate = b.hold(completion);
  const publishing = b.afterWrite(completion, () => control('complete'));
  const receipt = await Promise.race([gate.reached, publishing]);
  assert.deepEqual(receipt, { key: names.snapshot, status: 200 });
  await inspect('snapshot', names.snapshot);
  gate.release();
  await publishing;
  await rotate(cluster, successor);
  await read();
  const traffic = await control('traffic');
  assert.ok(traffic.some(e => e.node === successor && e.method === 'GET' && e.key === names.snapshot &&
    [200, 206].includes(e.status)), 'fresh reader must fetch the delayed snapshot');
  assert.equal((await control('release-owner')).status, 412);
  await inspect('late-owner', names.snapshot);
  stopped.release();
  await sending;
  await stopped.restore();
  const refusal = json(await thirdReply, 409, 'third');
  assert.equal(refusal.code, 'DO_SHARD_EPOCH_MISMATCH');
  assert.match(refusal.reason, /before dispatch/);
  record(third, 'refused');
  await inspect('resumed', names.snapshot);
  await read();
  const path = join(cluster.directory, 'independent.sqlite');
  await writeFile(path, Buffer.concat(image.pages));
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
    const actual = db.prepare('SELECT id, value FROM writes ORDER BY id').all().map(row => ({ ...row }));
    checkRows(b.clientResults, 0, actual);
    assert.deepEqual(actual, rows);
  } finally {
    db.close();
  }
  console.log('Owner takeover', { owner, successor, shard, delayed: held.node,
    checksums: copies.map(record => record.after.toString(16)), refused: refusal.code });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { runSuite } = await import('../run.mjs');
  const kernel = process.argv[2];
  assert.ok(kernel, 'expected kernel directory');
  const name = 'owner-late';
  const probe = cluster => withBarriers(name, b => run(cluster, b),
    { signal: cluster.signal, processes: fixtureProcesses(cluster) });
  const options = {
    fourNodes: true, nodeComposeResources: { cpus: 2 },
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3000, listIntervalMs: 200 },
    composeOverlay: fileURLToPath(new URL('./owner-late-store.yml', import.meta.url)),
    configureNode: node => ({ storage: { endpoint: 'http://owner-late:' + (8334 + Number(node.at(-1))),
      credentialsFile: '/var/lib/coworkerd-secrets/server.json' } }),
  };
  process.exitCode = await runSuite([[name, probe]], kernel, new AbortController().signal, options);
}
