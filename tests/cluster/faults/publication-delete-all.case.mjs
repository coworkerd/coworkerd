import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually, json, request, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { termName } from './ownership-chain.mjs';
import { place, stop } from './takeover-live.mjs';

const worker = `
  import { DurableObject } from 'cloudflare:workers';

  function rows(storage, row) {
    const { sql } = storage;
    if (row) {
      storage.transactionSync(() => {
        sql.exec('CREATE TABLE IF NOT EXISTS ledger(id INTEGER PRIMARY KEY, value TEXT NOT NULL)');
        sql.exec('INSERT INTO ledger VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET value = excluded.value',
          row.id, row.value);
      });
    }
    // Reading a reused facet name must not create or modify a table.
    if (!sql.exec("SELECT name FROM sqlite_schema WHERE name = 'ledger'").toArray().length) return [];
    return sql.exec('SELECT id, value FROM ledger ORDER BY id').toArray();
  }

  export class Page extends DurableObject {
    async fetch(req) {
      return Response.json(rows(this.ctx.storage, req.method === 'POST' ? await req.json() : null));
    }
  }

  export class Book extends DurableObject {
    async fetch(req) {
      if (req.method === 'DELETE') {
        await this.ctx.storage.deleteAll();
        return Response.json(true);
      }
      const body = req.method === 'POST' ? await req.json() : null;
      const result = { root: rows(this.ctx.storage, body?.root) };
      if (new URL(req.url).searchParams.has('facet')) {
        const page = this.ctx.facets.get('page', () => ({ class: this.ctx.exports.Page }));
        const reply = await page.fetch(req.url, body ? { method: 'POST', body: JSON.stringify(body.facet) } : {});
        if (!reply.ok) return reply;
        result.facet = await reply.json();
      }
      return Response.json(result);
    }
  }
  export default { fetch(req, env) { return env.DB.getByName(new URL(req.url).searchParams.get('name')).fetch(req); } };
`;

async function run(cluster, barriers) {
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('clear');
  const change = await cluster.deploy(tenant, 'probe', worker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Book'] }],
    durable_objects: { bindings: [{ name: 'DB', class_name: 'Book' }] },
  } });
  await cluster.waitForChange(tenant.path, change);
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Book',
    { token: tenant.token });
  const home = name => place({ name: tenant.name, namespaceId, shards }, name, cluster.nodes);
  const plain = home('plain');
  const [owner, client] = plain.order;
  let book = home('book');
  for (let i = 0; book.order[0] !== owner && i < 256; ++i) book = home('book' + i);
  assert.equal(book.order[0], owner);
  const roots = [plain, book];
  const prefix = root => 'do/' + namespaceId + '/objects/' + root.object + '/';
  const directory = root => prefix(root) + '00000000/';
  const directories = [...roots.map(directory), prefix(book) + '00000001/'];
  const list = async () => (await fixtureStore(cluster, 'list', 'do/' + namespaceId + '/objects/')).keys;
  const call = (root, method, body) => {
    const facet = root === book && (method === 'GET' || body?.facet);
    return request(cluster.urls[client], root.route + (facet ? '&facet' : ''), { method, body, timeout: 20000 });
  };

  // Three separate 48 KiB uploads cross the 120 KiB floor. Update
  // the first row in place so the history also exceeds the database size.
  const history = new Map([[plain, { root: [] }], [book, { root: [], facet: [] }]]);
  for (const [n, id] of [1, 2, 1].entries()) {
    for (const root of roots) {
      const body = {};
      const expected = history.get(root);
      for (const [scope, rows] of Object.entries(expected)) {
        const value = createHash('shake256', { outputLength: 36 * 1024 })
          .update(root.object + scope + n).digest('base64');
        body[scope] = { id, value };
        rows[id - 1] = body[scope];
      }
      assert.deepEqual(json(await call(root, 'POST', body), 200, 'write history'), expected);
    }
    await eventually('published history ' + (n + 1), async () => {
      const keys = await list();
      for (const dir of directories) {
        assert.ok(keys.filter(k => k.startsWith(dir + 'log0-')).length >= n + 1, dir);
      }
    });
  }

  const snapshots = await eventually('snapshots of both roots and the populated facet', async () => {
    const keys = await list();
    return directories.map(dir => {
      const key = keys.find(k => k.startsWith(dir + 'snapshot-0000000000000003-'));
      assert.ok(key, 'missing snapshot for ' + dir + ' among ' + keys.filter(k => k.startsWith(dir)).join(' '));
      return key;
    });
  });
  const terms = () => fixtureStore(cluster, 'chains', 'do/' + namespaceId + '/shards/');
  const before = await terms();
  for (const root of roots) {
    assert.equal(before.records[termName(root, 1)].nodeId, owner);
    assert.deepEqual(json(await call(root, 'GET'), 200, 'before clear'), history.get(root));
  }
  console.log('publication-delete-all', owner, snapshots);

  // Do not reopen the deleted facet until a successor serves the root.
  for (const root of roots) {
    assert.equal(json(await call(root, 'DELETE'), 200, 'deleteAll'), true);
    const row = { id: 3, value: 'new-' + root.object };
    assert.deepEqual(json(await call(root, 'POST', { root: row }), 200, 'new row'), { root: [row] });
    history.set(root, root === book ? { root: [row], facet: [] } : { root: [row] });
  }
  const gate = await stop(barriers, owner, 'after-clear', 'new-rows', snapshots);
  try {
    for (const root of roots) {
      const reply = await eventually('read on successor', async () => {
        const response = await call(root, 'GET');
        assert.ok(![502, 503, 504].includes(response.status), 'routing HTTP ' + response.status);
        return response;
      }, { timeout: 90000 });
      assert.deepEqual(json(reply, 200, 'takeover'), history.get(root));
    }
    const after = await terms();
    const trace = await cluster.compose(['logs', '--no-color', ...cluster.nodes.filter(n => n !== owner)],
      { maxBuffer: 16 << 20 });
    const opens = trace.split('\n').filter(line => line.includes('publication-open-snapshot'))
      .map(line => JSON.parse(line.slice(line.indexOf('{'))));
    for (const root of roots) {
      const successor = after.records[termName(root, 2)].nodeId;
      assert.notEqual(successor, owner);
      assert.equal(after.records[termName(root, 1) + '.end'].kind, 'taken');
      const opened = opens.find(e => e.nodeId === successor && e.database === directory(root));
      assert.ok(opened, 'successor did not open the snapshot for ' + root.object);
      assert.equal(opened.snapshotThrough, 3);
      console.log('publication-delete-all', successor, opened.snapshotThrough, opened.through, history.get(root));
    }
  } finally {
    await gate.restore();
  }
}

export default {
  name: 'publication-delete-all',
  options: { nodeEnvironment: () => ({ COWORKERD_UPLOAD_POLICY_FOR_TEST: '1000,16,33554432,122880,300000,86400000' }) },
  run,
};
