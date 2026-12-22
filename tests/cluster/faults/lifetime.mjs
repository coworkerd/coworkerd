import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { publicationFixture } from './publication-merges.case.mjs';

const rounds = 3;
const hex = n => n.toString(16).padStart(16, '0');
const options = {
  nodeEnvironment: () => ({
    COWORKERD_UPLOAD_POLICY_FOR_TEST: '1000,2,33554432,163840,6000,1000',
  }),
};

async function events(cluster, event) {
  const log = await cluster.compose(['logs', '--no-color', ...cluster.nodes], { maxBuffer: 32 << 20 });
  return log.split('\n').filter(line => line.includes('"event":"' + event + '"'))
    .map(line => JSON.parse(line.slice(line.indexOf('{'))));
}

async function restart(cluster, { daemon, owner }) {
  const old = (await cluster.state(owner)).membership;
  await daemon.stop('kill');
  await daemon.restore('kill');
  await eventually('a new owner process and epoch', async () => {
    const now = (await cluster.state(owner)).membership;
    assert.notEqual(now.instance, old.instance);
    assert.ok(BigInt(now.epoch) > BigInt(old.epoch));
  });
  await waitForDurableMembership(cluster);
}

async function history(cluster, fixture, kind) {
  const { call, sql, scopes, list, retained, scratch } = fixture;
  const dirs = Object.values(scopes);
  const only = (keys, dir, prefix) => keys.filter(k => k.startsWith(dir + prefix + '-'));
  let value, rows;
  const contents = () => sql('SELECT value, hex(body) AS bytes FROM ledger');
  async function read(stage) {
    // Retry routing during elections, never a successful but incorrect read.
    const retry = probe => eventually(stage, probe, { timeout: 90000 });
    assert.deepEqual(await retry(() => call()), [value, value]);
    assert.deepEqual(await retry(contents), rows);
  }

  async function write(n, bytes) {
    const pad = createHash('shake256', { outputLength: bytes * 3 / 4 }).update(String(n)).digest('base64');
    value = { n, pad };
    assert.deepEqual(await call(value), [value, value]);
    const blob = 'randomblob(' + bytes + ')';
    await sql(n === 1 ? 'CREATE TABLE ledger AS SELECT 1 AS value, ' + blob + ' AS body'
      : 'UPDATE ledger SET value=' + n + ', body=' + blob);
    rows = await contents();
    assert.equal(rows[0].value, n);
    await eventually('all three logs through ' + n, async () => {
      const keys = await list();
      for (const dir of dirs) assert.equal(only(keys, dir, 'log0').length, n, dir);
    });
  }

  for (let round = 1; round <= rounds; round++) {
    const start = (round - 1) * 4 + 1;
    // First stay below the image threshold and cross the merge count.
    await write(start, 1024);
    await write(start + 1, 1024);
    await eventually('two distinct logs merged at ' + start, async () => {
      const keys = await list();
      for (const dir of dirs) assert.ok(only(keys, dir, 'log1-' + hex(start) + '-' + hex(start + 1)).length, dir);
    });
    await write(start + 2, 98304);
    await write(start + 3, 98304);
    const files = await eventually('image for round ' + round, async () => {
      const keys = await list();
      for (const dir of dirs) assert.ok(only(keys, dir, 'snapshot-' + hex(start + 3)).length, dir);
      return keys;
    });
    // Go idle through real store retention. Every covered small log in
    // this round must be reported by name, and remain in the bucket.
    const covered = dirs.flatMap(dir => only(files, dir, 'log0'));
    await eventually('expired logs named in record-only cleanup', async () => {
      const reported = new Set((await events(cluster, 'publication-would-remove')).map(e => e.key));
      for (const key of covered) assert.ok(reported.has(key), key);
    }, { timeout: 45000, interval: 1000 });
    const current = new Set(await list());
    for (const key of retained) assert.ok(current.has(key), 'record-only lost ' + key);
    for (const dir of dirs) {
      const count = files.filter(k => k.startsWith(dir)).length;
      // Each round permits four small logs, one merge, one image and a cut.
      assert.ok(count <= 7 * round, dir + ' has ' + count + ' files');
    }
    console.log('lifetime', kind, round, 'through', start + 3, 'covered', covered.length);
    const name = 'retire-' + round;
    assert.deepEqual(await scratch(name, 'POST'), [{ name }, { name }]);
    assert.equal(await scratch(name, 'DELETE'), true);
    await eventually('facet deletion ' + round, async () => {
      const keys = await list();
      assert.equal(keys.filter(k => k.endsWith('/facets/00000001.deleted')).length, round);
    });
    if (round === 1) await restart(cluster, fixture);
    if (kind === 'node' && round === 2) await fixture.daemon.stop('kill');
    await read('read after round ' + round);
  }
  return read;
}

async function deleteTenant(cluster, { tenant, scopes }) {
  const neighbor = await cluster.tenant('neighbor');
  const database = neighbor.path + '/databases/db-0';
  const { change } = await cluster.api(database, { token: neighbor.token, method: 'POST' });
  await cluster.waitForChange(neighbor.path, change);
  const query = sql => cluster.api(database + '/query', {
    token: neighbor.token, method: 'POST', body: { sql },
  });
  await query('CREATE TABLE ledger AS SELECT 73 AS value');
  const result = await cluster.api(tenant.path, { method: 'DELETE', timeout: 60000 });
  assert.equal(result.deleted, true);
  await cluster.api(tenant.path, { status: 404 });
  const ids = [scopes.root, scopes.d1].map(dir => dir.split('/')[1]);
  await eventually('retired namespaces empty', async () => {
    const { keys } = await fixtureStore(cluster, 'list', 'do/');
    for (const id of ids) assert.ok(!keys.some(k => k.startsWith('do/' + id + '/')), id);
  });
  const marks = (await fixtureStore(cluster, 'list', 'namespaces/')).keys;
  for (const id of ids) assert.ok(marks.includes('namespaces/' + id + '.deleted'));
  assert.deepEqual((await query('SELECT value FROM ledger')).results, [{ value: 73 }]);
}

async function coldRead(cluster, fixture, read) {
  await fixture.daemon.stop('kill');
  await read('cold replay');
  const opened = await events(cluster, 'publication-open-snapshot');
  for (const dir of Object.values(fixture.scopes)) {
    const entry = opened.find(e => e.nodeId !== fixture.owner && e.database === dir);
    assert.ok(entry, 'missing cold open for ' + dir);
    assert.equal(entry.snapshotThrough, rounds * 4);
    assert.equal(entry.through, rounds * 4);
    assert.equal(entry.logs, 0);
  }
}

async function returnedOwner(cluster, fixture, read) {
  const { records } = await fixtureStore(cluster, 'chains', 'do/');
  for (const [name, dir] of Object.entries(fixture.scopes)) {
    const prefix = name === 'd1' ? fixture.databaseTerms : fixture.rootTerms;
    const image = [...fixture.retained].find(k => k.startsWith(dir + 'snapshot-' + hex(rounds * 4) + '-'));
    assert.ok(image, 'missing final image for ' + name);
    const [, term] = /-([a-f0-9]{8})\.ltx$/.exec(image);
    const owner = records[prefix + term].nodeId;
    assert.ok(cluster.nodes.includes(owner) && owner !== fixture.owner, 'successor image for ' + name);
  }
  await fixture.daemon.restore('kill');
  await waitForDurableMembership(cluster);
  await read('after the previous owner returns');
}

export function lifetime(kind) {
  return { name: 'lifetime-' + kind, options, timeoutMs: 360000, async run(cluster) {
    const fixture = await publicationFixture(cluster);
    try {
      const read = await history(cluster, fixture, kind);
      if (kind === 'database') await coldRead(cluster, fixture, read);
      if (kind === 'tenant') await deleteTenant(cluster, fixture);
      if (kind === 'node') await returnedOwner(cluster, fixture, read);
    } finally {
      await fixture.daemon.restore('kill');
    }
  } };
}
