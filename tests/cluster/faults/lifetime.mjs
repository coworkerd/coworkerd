import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { publicationFixture } from './publication-merges.case.mjs';

const rounds = 3;
const hex = n => n.toString(16).padStart(16, '0');
const only = (keys, dir, prefix) => keys.filter(k => k.startsWith(dir + prefix + '-'));
// The last commit in the bucket below dir. A merge or an image may already have replaced its small log.
const through = (keys, dir) => Math.max(0, ...keys.filter(k => k.startsWith(dir) && /\/(log[01]|snapshot)-/.test(k))
  .map(k => parseInt(k.split('-').at(-2), 16)));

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

// At an idle checkpoint the latest image covers the entire history, and
// everything it covers is gone. A successor opening that image adds one cut
// for the next commit.
async function checkFiles({ list, retained, scopes }, through, stage) {
  await eventually('only the latest image remains ' + stage, async () => {
    const current = await list();
    for (const [name, dir] of Object.entries(scopes)) {
      const files = current.filter(k => k.startsWith(dir));
      const images = only(files, dir, 'snapshot-' + hex(through));
      assert.equal(images.length, 1, dir);
      const keep = [...images, ...only(files, dir, 'cut-' + hex(through + 1))];
      assert.ok(keep.length <= 2, 'too many uncovered files in ' + dir);
      assert.deepEqual(files, keep.sort(), 'covered files remain in ' + dir);
      console.log('lifetime', stage, name, dir, 'files', files.length, 'seen so far',
        [...retained].filter(k => k.startsWith(dir)).length, ...keep.map(k => k.slice(dir.length)));
    }
  }, { timeout: 45000, interval: 1000 });
}

// Tie the image (or the cold reader's new cut) to an open shard term.
// A previous owner may already have been replaced before the kill.
async function owners(cluster, fixture, file, previous, merge, merged = []) {
  const keys = await fixture.list();
  const { records } = await fixtureStore(cluster, 'chains', 'do/');
  const result = {};
  for (const [name, dir] of Object.entries(fixture.scopes)) {
    const matches = only(keys, dir, file);
    assert.equal(matches.length, 1, dir + file);
    const [term] = matches[0].slice((dir + file + '-').length).split(/[.-]/);
    const prefix = name === 'd1' ? fixture.databaseTerms : fixture.rootTerms;
    const record = records[prefix + term];
    assert.ok(record && !records[prefix + term + '.end'], 'expected open term for ' + matches[0]);
    assert.equal(record.term, parseInt(term, 16));
    if (merge) assert.ok(merged.includes(dir + merge + '-' + term + '.ltx'), 'wrong merge term for ' + name);
    const { nodeId, nodeEpoch, instance } = record;
    if (previous) {
      assert.ok(cluster.nodes.includes(nodeId) && nodeId !== fixture.owner, 'wrong successor for ' + name);
      assert.ok(record.term > previous[name].term, 'term did not advance for ' + name);
    } else {
      assert.equal(nodeId, fixture.owner, 'lost ' + name + ' before kill');
    }
    const { membership } = await cluster.state(nodeId);
    assert.deepEqual([nodeEpoch, instance], [membership.epoch, membership.instance], 'stale owner for ' + name);
    console.log('lifetime', name, matches[0].slice(dir.length), nodeId, 'epoch', nodeEpoch, 'term', record.term);
    result[name] = record;
  }
  return result;
}

async function history(cluster, fixture, kind) {
  const { call, sql, scopes, list, scratch } = fixture;
  const dirs = Object.values(scopes);
  let value, rows, previous;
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
    await eventually('all three databases uploaded through ' + n, async () => {
      const keys = await list();
      for (const dir of dirs) assert.equal(through(keys, dir), n, dir);
    });
  }

  for (let round = 1; round <= rounds; round++) {
    const start = (round - 1) * 4 + 1;
    // First stay below the image threshold and cross the merge count.
    await write(start, 1024);
    await write(start + 1, 1024);
    const merge = 'log1-' + hex(start) + '-' + hex(start + 1);
    const merged = await eventually('two distinct logs merged at ' + start, async () => {
      const keys = await list();
      for (const dir of dirs) assert.ok(only(keys, dir, merge).length, dir);
      return keys;
    });
    await write(start + 2, 98304);
    await write(start + 3, 98304);
    // All four kinds go, old images and covered cuts included.
    await checkFiles(fixture, start + 3, 'after round ' + round);
    const name = 'retire-' + round;
    assert.deepEqual(await scratch(name, 'POST'), [{ name }, { name }]);
    assert.equal(await scratch(name, 'DELETE'), true);
    await eventually('facet deletion ' + round, async () => {
      const keys = await list();
      assert.equal(keys.filter(k => k.endsWith('/facets/00000001.deleted')).length, round);
    });
    const current = await owners(cluster, fixture, 'snapshot-' + hex(start + 3), previous, merge, merged);
    if (round === 1) await restart(cluster, fixture);
    if (kind === 'node' && round === 2) {
      previous = current;
      await fixture.daemon.stop('kill');
    }
    await read('read after round ' + round);
  }
  return read;
}

async function deleteTenant(cluster, fixture) {
  const { tenant, scopes } = fixture;
  const neighbor = await cluster.tenant('neighbor');
  const database = neighbor.path + '/databases/db-0';
  const { change, database: other } = await cluster.api(database, { token: neighbor.token, method: 'POST' });
  await cluster.waitForChange(neighbor.path, change);
  const query = sql => cluster.api(database + '/query', {
    token: neighbor.token, method: 'POST', body: { sql },
  });
  await query('CREATE TABLE ledger AS SELECT 73 AS value');
  const adjacent = async () => (await fixtureStore(cluster, 'list', 'do/' + other.namespaceId + '/')).keys;
  const before = await eventually('neighbor published before deletion', async () => {
    const keys = await adjacent();
    assert.ok(through(keys, 'do/' + other.namespaceId + '/'));
    assert.ok(keys.some(k => /\/terms\/[a-f0-9]{8}$/.test(k)));
    return keys;
  });
  await checkFiles(fixture, rounds * 4, 'before tenant deletion');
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
  const after = new Set(await adjacent());
  // Its own merges may have replaced a file meanwhile. Nothing else is gone.
  const own = 'do/' + other.namespaceId + '/';
  assert.equal(through([...after], own), through(before, own), 'neighbor lost a commit');
  for (const key of before) assert.ok(after.has(key) || key.includes('/objects/'), 'neighbor lost ' + key);
  await query('INSERT INTO ledger VALUES (74)');
  assert.deepEqual((await query('SELECT value FROM ledger ORDER BY value')).results, [{ value: 73 }, { value: 74 }]);
  await eventually('neighbor published after deletion', async () => {
    assert.ok(through(await adjacent(), own) > through(before, own));
  });
  console.log('lifetime neighbor kept its data and published a new commit');
}

async function coldRead(cluster, fixture, read) {
  const before = await events(cluster, 'publication-open-snapshot');
  const previous = await owners(cluster, fixture, 'snapshot-' + hex(rounds * 4));
  await fixture.daemon.stop('kill');
  await read('cold replay');
  const next = await owners(cluster, fixture, 'cut-' + hex(rounds * 4 + 1), previous);
  const opened = await events(cluster, 'publication-open-snapshot');
  for (const [name, dir] of Object.entries(fixture.scopes)) {
    const matches = e => e.nodeId === next[name].nodeId && e.database === dir;
    const entry = opened.filter(matches)[before.filter(matches).length];
    assert.ok(entry, 'missing cold open for ' + dir);
    assert.equal(entry.snapshotThrough, rounds * 4);
    assert.equal(entry.through, rounds * 4);
    assert.equal(entry.logs, 0);
    console.log('lifetime cold open', name, entry.nodeId, 'through', entry.snapshotThrough, 'logs', entry.logs);
  }
  await checkFiles(fixture, rounds * 4, 'after cold open');
}

async function returnedOwner(cluster, fixture, read) {
  await fixture.daemon.restore('kill');
  await waitForDurableMembership(cluster);
  await read('after the previous owner returns');
  await checkFiles(fixture, rounds * 4, 'after owner return');
}

export function lifetime(kind) {
  const options = {
    nodeEnvironment: () => ({
      COWORKERD_UPLOAD_POLICY_FOR_TEST: '1000,2,33554432,163840,6000,0',
    }),
  };
  return { name: 'lifetime-' + kind, options, weight: 2, timeoutMs: 360000, async run(cluster) {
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
