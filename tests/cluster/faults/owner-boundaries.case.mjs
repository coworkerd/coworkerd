import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { eventually, json, request } from '../cluster.mjs';
import { hash } from '../storage/s3-request.mjs';
import { loseReply } from './owner-reply.mjs';
import { checkRows, ownerFiles, replayOwner } from './owner-history.mjs';

const route = '/history/ledger';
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

// Use the public upload and wait for this change before the first write.
async function deploy(cluster) {
  const tenant = '/v1/tenants/history';
  await cluster.api('/v1/tenants', { method: 'POST', body: { id: 'history' } });
  const { credential: token } = await cluster.api(tenant + '/credentials', { method: 'POST', body: {} });
  const pkg = JSON.stringify({ modules: [
    { bytes: Buffer.byteLength(source), name: 'index.js', sha256: hash(source), type: 'esm' },
  ] });
  const version = { versionId: 'v1', format: 'v2', mainModule: 'index.js', compatibilityDate: '2026-10-01',
    contentHash: hash(pkg), durableObjects: [{ binding: 'DB', className: 'Ledger' }],
    classes: { declared: ['Ledger'] } };
  const manifest = { workers: [{ workerId: 'ledger', activeVersion: 'v1', versions: [version] }],
    routes: [{ host: '*', pathPrefix: route, workerId: 'ledger' }] };
  const dir = cluster.directory;
  await mkdir(join(dir, 'ledger/v1'), { recursive: true });
  await writeFile(join(dir, 'manifest.json'), JSON.stringify(manifest));
  await writeFile(join(dir, 'ledger/v1/package.json'), pkg);
  await writeFile(join(dir, 'ledger/v1/index.js'), source);
  await cluster.command('tar', ['--format=ustar', '-cf', 'ledger.tar', 'manifest.json',
    'ledger/v1/package.json', 'ledger/v1/index.js'], { env: { COPYFILE_DISABLE: '1' } });
  const response = await fetch(cluster.urls.apiserver + tenant + '/workers/ledger/versions/v1?activate=true', {
    method: 'PUT', headers: { authorization: 'Bearer ' + token, 'content-type': 'application/x-tar' },
    body: await readFile(join(dir, 'ledger.tar')), signal: AbortSignal.timeout(30_000),
  });
  const { activated, change } = json({ status: response.status, text: await response.text() }, 200, 'upload ledger');
  assert.equal(activated, true);
  const path = tenant + '/deployment?' + new URLSearchParams({ writer: change.writer, sequence: change.sequence });
  await eventually('ledger active', async () => assert.equal((await cluster.api(path, { token })).complete, true));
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
  await deploy(cluster);
  const rows = [{ id: 1, value: 'one' }, { id: 2, value: 'two' }];
  const call = async body => json(await request(cluster.urls[node], route,
    { ...(body && { method: 'POST', body }), timeout: 20_000 }), 200, 'routed ledger');
  const first = await call(rows[0]);
  assert.deepEqual(first.rows, [rows[0]]);
  assert.match(first.object, /^[a-f0-9]{64}$/);
  const result = (row, outcome, attempt = 1) => b.clientResult(step('write', row.id, attempt),
    { database: 0, ...row, outcome });
  result(rows[0], 'confirmed');

  async function stopped(event, receipt, check, mode = 'pause') {
    const gate = b.hold(event);
    const pending = b.afterWrite(event, receipt);
    const detail = await Promise.race([gate.reached, pending]);
    await gate.stop(mode);
    await check(detail);
    gate.release();
    await pending;
    await gate.restore();
  }
  await stopped(step('reply-after', 1), () => first, () => assert.equal(b.clientResults.length, 1));

  // The fixture receives the server result, then drops it before handing
  // anything to the caller. The SQL read must still contain both rows.
  await loseReply(b, step('reply-before', 2), rows[1], call, receipt => {
    assert.deepEqual(receipt, { object: first.object, rows });
    assert.equal(b.clientResults.length, 1);
  });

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
  // Do not let an HTTP rejection or an unrelated timeout stand in for
  // the connection lost when this node is killed.
  const opening = request(cluster.urls[node], route, { timeout: 30_000 })
    .then(response => ({ response }), error => ({ error }));
  let key, directory;
  async function inspect(stage) {
    const list = await control('probe', directory);
    const files = rootListing(directory, list);
    const firstTerm = (1n << 64n) | 1n;
    assert.ok(files.some(f => f.kind === 'cut' && f.term === firstTerm && f.first === 1n));
    if (stage !== 'before') {
      const log = files.find(f => f.key === key);
      assert.equal(log?.term, firstTerm);
      assert.equal(log.first, 1n);
      assert.equal(log.last, 2n);
    }
    const history = replayOwner(files);
    b.observe(step('listing', stage), { names: list.map(f => f.key), selected: history.selected,
      through: history.through, checksum: history.sum, pages: history.pages.length });
    return history;
  }

  await stopped(step('small-log-before', first.object), () => control('before'), async receipt => {
    assert.equal(receipt.conditional, true);
    key = receipt.key;
    directory = key.slice(0, key.lastIndexOf('/') + 1);
    assert.ok(directory.endsWith('/objects/' + first.object + '/00000000/'));
    assert.equal((await inspect('before')).through, 0n);
  });
  await control('forward');
  let image;
  await stopped(step('small-log-after', first.object), () => control('after'), async receipt => {
    assert.deepEqual(receipt, { key, status: 200 });
    image = await inspect('created');
    assert.deepEqual(image.selected, [key]);
    assert.deepEqual(await control('finish'), { creates: 1 });
  }, 'kill');

  const interrupted = await opening;
  assert.equal(interrupted.error?.name, 'TypeError', 'expected a broken connection at reopen');
  const { DatabaseSync } = await import('node:sqlite');
  const path = join(cluster.directory, 'replay.sqlite');
  await writeFile(path, Buffer.concat(image.pages));
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
    assert.deepEqual(db.prepare('SELECT id, value FROM writes ORDER BY id').all().map(r => ({ ...r })), rows);
  } finally {
    db.close();
  }
  const next = await eventually('the original node restarted', async () => {
    const current = await cluster.state(node);
    assert.notEqual(current.server.startedAtUnixMs, state.server.startedAtUnixMs);
    assert.ok(current.processes.entries.some(p => p.processClass === 'durable' && p.state === 'ready'));
    return current;
  });
  assert.ok(BigInt(next.membership.epoch) > BigInt(state.membership.epoch));
  const read = await call();
  checkRows(b.clientResults, 0, read.rows);
  assert.deepEqual(read, { object: first.object, rows });
  const reopened = await inspect('reopened');
  assert.deepEqual(reopened.pages, image.pages);
  assert.equal(reopened.through, image.through);
  const retry = await call(rows[1]);
  result(rows[1], 'confirmed', 2);
  assert.deepEqual(retry, read);
  checkRows(b.clientResults, 0, retry.rows);
  console.log('Owner replay', key, image.pages.length, 'pages, checksum', image.sum.toString(16));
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
