import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { eventually, getDefaultHost, json } from '../cluster.mjs';

const source = `
  import { DurableObject } from 'cloudflare:workers';

  export class Page extends DurableObject {
    async fetch(request) {
      const value = request.headers.get('value');
      if (value) await this.ctx.storage.put('page', value);
      return Response.json(await this.ctx.storage.get('page') ?? null);
    }
  }

  export class Notebook extends DurableObject {
    async alarm() {}
    async fetch(request) {
      const action = new URL(request.url).pathname.split('/').pop();
      const storage = this.ctx.storage;
      if (action === 'clear') await storage.deleteAll();
      if (action === 'put') await storage.put('root', 'scratch');
      if (action === 'seed') {
        await storage.put('root', 'book');
        await storage.setAlarm(Date.now() + 3600000);
      }
      const root = await storage.get('root') ?? null;
      if (root !== 'book') return Response.json(root);
      const pages = [];
      for (const name of ['first', 'last']) {
        const child = this.ctx.facets.get(name, () => ({ class: this.ctx.exports.Page }));
        const result = await child.fetch(request.url, {
          headers: action === 'seed' ? { value: name } : {},
        });
        if (!result.ok) throw new Error('facet read failed');
        pages.push(await result.json());
      }
      return Response.json({ root, pages, alarm: await storage.getAlarm() });
    }
  }

  export default {
    fetch(request, env) {
      const id = new URL(request.url).pathname.split('/').at(-2);
      return env.BOOKS.getByName(id).fetch(request);
    },
  };
`;

async function run(cluster) {
  const tenant = await cluster.tenant('library', { durableObjectNamespaces: 2 });
  const neighbor = await cluster.tenant('adjacent');
  const { path, token } = tenant;
  const classPath = path + '/workers/books/namespaces/Notebook';
  const dbPath = path + '/databases/ledger';
  const api = (url, options) => cluster.api(url, { token, timeout: 35000, ...options });
  const store = async (prefix, action = 'list') => JSON.parse(await cluster.compose([
    'exec', '-T', 'deletion-store', 'node', '/deletion-store.mjs', action, prefix,
  ]));
  const call = action => getDefaultHost(cluster.urls[cluster.nodes[0]],
    '/library/books/' + action, AbortSignal.timeout(30000));
  const book = async action => json(await call(action), 200, action);

  async function full() {
    const result = await api(path + '/databases/extra', { method: 'POST', status: 422 });
    assert.equal(result.code, 'QUOTA_EXCEEDED');
  }

  async function createDatabase(owner) {
    const url = owner.path + '/databases/ledger';
    const { change, database } = await api(url, { method: 'POST', token: owner.token });
    await cluster.waitForChange(owner.path, change);
    assert.equal(database.status, 'active');
    const query = async sql => {
      const result = await api(url + '/query', { method: 'POST', token: owner.token, body: { sql } });
      assert.equal(result.success, true);
      return result.results;
    };
    await eventually('D1 serves ' + owner.name, async () => {
      assert.deepEqual(await query('SELECT 1 AS ready'), [{ ready: 1 }]);
    });
    await query('CREATE TABLE ledger(value INTEGER)');
    const read = () => query('SELECT value FROM ledger ORDER BY value');
    return { id: database.namespaceId, read, query };
  }

  async function history(value) {
    const db = await createDatabase(tenant);
    const info = async (suffix = '') => (await api(dbPath + '/time-travel/info' + suffix)).point;
    // The owner publishes every 30 seconds. Observe the actual bookmark,
    // allowing a full interval plus time for the upload and lookup.
    const published = after => eventually('D1 publishes after revision ' + after, async () => {
      const point = await info();
      assert.ok(BigInt(point.revision) > after && point.bookmark);
      return point;
    }, { timeout: 75000, interval: 750 });
    const initial = await published(0n);
    await db.query('INSERT INTO ledger VALUES (' + value + ')');
    const latest = await published(BigInt(initial.revision));
    assert.notEqual(latest.bookmark, initial.bookmark);
    console.log('D1 recovery points', initial.revision, latest.revision);
    assert.deepEqual(await info('?timestamp=' + initial.writtenAtUnixMs), initial);
    assert.deepEqual(await db.read(), [{ value }]);
    return db;
  }

  async function deploy(version) {
    const change = await cluster.deploy(tenant, 'books', source, {
      version, wrangler: {
        migrations: [{ tag: 'v1', new_sqlite_classes: ['Notebook'] }],
        durable_objects: { bindings: [{ name: 'BOOKS', class_name: 'Notebook' }] },
      },
    });
    await cluster.waitForChange(path, change);
    const { namespaceId, status } = await api(classPath);
    assert.equal(status, 'active');
    assert.equal(await book('primary/read'), null, 'a fresh namespace starts empty');
    const saved = await book('primary/seed');
    assert.equal(saved.root, 'book');
    assert.deepEqual(saved.pages, ['first', 'last']);
    assert.ok(Number.isSafeInteger(saved.alarm) && saved.alarm > 0);
    assert.deepEqual(await book('primary/read'), saved);
    return { id: namespaceId, saved };
  }

  // A missing prefix proves nothing unless the same id had real data and
  // a pending upload before DELETE. Keep the upload open until the purge.
  async function populateUpload(id, facets) {
    const prefix = 'do/' + id + '/';
    await eventually('published data under ' + prefix, async () => {
      const { keys } = await store(prefix);
      const logs = keys.filter(k => k.endsWith('.ltx'));
      assert.ok(logs.some(k => k.includes('/00000000/')), 'no root LTX');
      if (facets) {
        assert.ok(keys.some(k => k.includes('/alarms/')), 'no alarm hint');
        const children = keys.filter(k => k.includes('/facets/'));
        assert.equal(children.length, 2);
        for (const key of children) {
          const directory = key.replace('/facets/', '/') + '/';
          assert.ok(logs.some(k => k.startsWith(directory)), 'no facet LTX');
        }
      }
    }, { timeout: 60000, interval: 500 });
    const { uploads } = await store(prefix, 'start');
    assert.deepEqual(uploads, [prefix + 'unfinished']);
  }

  async function empty(prefix) {
    assert.deepEqual(await store(prefix), { keys: [], uploads: [] }, 'purge of ' + prefix);
  }

  async function purged(id) {
    await empty('do/' + id + '/');
    const mark = 'namespaces/' + id + '.deleted';
    assert.deepEqual((await store(mark)).keys, [mark]);
  }

  // Nodes that hold database files of the namespace.
  async function holders(id) {
    const held = await Promise.all(cluster.nodes.map(node => cluster.compose(['exec', '-T', node, 'sh', '-c',
      'ls /var/lib/coworkerd/do | grep -c "$0" || true', 'coworkerd-do-root-v1-' + id])));
    return held.filter(count => Number(count)).length;
  }

  async function remove(url, kind, id) {
    await full();
    assert.ok(await holders(id), 'no node has a database file');
    const result = await api(url, { method: 'DELETE' });
    assert.equal(result[kind].namespaceId, id);
    await cluster.waitForChange(path, result.change);
    await purged(id);
    await eventually('nodes drop the files of ' + id, async () => assert.equal(await holders(id), 0));
    assert.equal((await api(url, { status: 404 })).code, 'NOT_FOUND');
  }

  const other = await createDatabase(neighbor);
  await other.query('INSERT INTO ledger VALUES (73)');
  async function intact() {
    const { database } = await api(neighbor.path + '/databases/ledger', { token: neighbor.token });
    assert.equal(database.namespaceId, other.id);
    assert.deepEqual(await other.read(), [{ value: 73 }]);
  }
  await intact();

  const original = await deploy('v1');
  const first = await history(11);
  await full();
  assert.equal(await book('scratch/put'), 'scratch');
  assert.equal(await book('scratch/clear'), null);
  assert.equal((await api(classPath)).namespaceId, original.id);
  assert.equal(await book('scratch/read'), null);
  assert.equal(await book('scratch/put'), 'scratch');
  assert.deepEqual(await book('primary/read'), original.saved);
  await full();

  console.log('deleteAll cleared one object and preserved the namespace, its quota and the other root');
  await populateUpload(original.id, true);
  await populateUpload(first.id, false);
  await remove(classPath, 'namespace', original.id);
  const refused = await call('primary/read');
  assert.equal(refused.status, 503, 'expected the deleted class to refuse the request');
  console.log('deleted class response', refused.status);
  assert.deepEqual(await first.read(), [{ value: 11 }]);
  assert.deepEqual((await store('do/' + first.id + '/')).uploads, ['do/' + first.id + '/unfinished']);

  // Reclaim the exact class name and the only free namespace slot.
  const replacement = await deploy('v2');
  assert.notEqual(replacement.id, original.id);
  console.log('class purged and recreated with a new id, adjacent D1 row and upload preserved');
  await remove(dbPath, 'database', first.id);
  const missing = await api(dbPath + '/query', { method: 'POST', body: { sql: 'SELECT 1' }, status: 404 });
  assert.equal(missing.code, 'NOT_FOUND');
  assert.deepEqual(await book('primary/read'), replacement.saved);
  const second = await history(22);
  assert.notEqual(second.id, first.id);
  await full();

  console.log('D1 history purged and name reused with a new id, adjacent class preserved');
  await populateUpload(replacement.id, true);
  await populateUpload(second.id, false);
  const directory = 'tenants/' + tenant.name + '/';
  const credentials = 'credentials/' + tenant.name + '/';
  assert.ok((await store(directory)).keys.length);
  assert.ok((await store(credentials)).keys.length);
  await intact();
  const result = await cluster.api(path, { method: 'DELETE', timeout: 60000 });
  assert.equal(result.deleted, true);
  await purged(replacement.id);
  await purged(second.id);
  await empty(directory);
  await empty(credentials);
  const mark = 'tenant-ids/' + tenant.name + '.deleted';
  assert.deepEqual((await store(mark)).keys, [mark]);
  await cluster.api(path, { status: 404 });
  await eventually('tenant route withdrawn', async () => assert.equal((await call('primary/read')).status, 404));
  await cluster.api(dbPath + '/query', { method: 'POST', status: 404, body: { sql: 'SELECT 1' } });
  // A tenant id, unlike a class or D1 name, is permanently retired.
  await cluster.api('/v1/tenants', { method: 'POST', status: 409, body: { name: tenant.name } });
  await intact();
  console.log('tenant retired, both namespaces and tenant directories purged, neighbor preserved');
}

export default {
  name: 'namespace-purge',
  options: {
    singleNode: true,
    nodeComposeResources: { cpus: 2 },
    composeOverlay: fileURLToPath(new URL('./deletion-store.yml', import.meta.url)),
  },
  run,
};
