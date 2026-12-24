import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { publicationFixture } from './publication-merges.case.mjs';

const rounds = 3;
const hex = n => n.toString(16).padStart(16, '0');
const only = (keys, dir, prefix) => keys.filter(k => k.startsWith(dir + prefix + '-'));
const burstOwner = 'node-2';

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

// At an idle checkpoint the latest image covers the entire history.
// A successor opening that image adds one cut for the next commit.
function cleanupPlan(keys, dir, through) {
  const files = keys.filter(k => k.startsWith(dir));
  const images = only(files, dir, 'snapshot-' + hex(through));
  assert.equal(images.length, 1, dir);
  const keep = [...images, ...only(files, dir, 'cut-' + hex(through + 1))];
  assert.ok(keep.length <= 2, 'too many uncovered files in ' + dir);
  return { files, keep, covered: files.filter(k => !keep.includes(k)) };
}

async function checkFiles(cluster, { list, retained, scopes }, through, stage) {
  const current = await list();
  const present = new Set(current);
  for (const key of retained) assert.ok(present.has(key), 'record-only lost ' + key);
  const reported = (await events(cluster, 'publication-would-remove')).map(e => e.key);
  for (const [name, dir] of Object.entries(scopes)) {
    const { files, keep, covered } = cleanupPlan(current, dir, through);
    const named = new Set(reported.filter(k => k.startsWith(dir)));
    assert.equal(only(files, dir, 'log0').length, through, dir);
    assert.deepEqual(named, new Set(covered), 'wrong cleanup set for ' + dir);
    console.log('lifetime', stage, name, dir, 'files', files.length, 'reported', named.size,
      'remaining', files.length - named.size, 'limit 2', ...keep.map(k => k.slice(dir.length)));
  }
}

// Tie the image (or the cold reader's new cut) to an open shard term.
// A previous owner may already have been replaced before the kill.
async function owners(cluster, fixture, file, previous, merge) {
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
    if (merge) assert.ok(keys.includes(dir + merge + '-' + term + '.ltx'), 'wrong merge term for ' + name);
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
    const merge = 'log1-' + hex(start) + '-' + hex(start + 1);
    await eventually('two distinct logs merged at ' + start, async () => {
      const keys = await list();
      for (const dir of dirs) assert.ok(only(keys, dir, merge).length, dir);
    });
    await write(start + 2, 98304);
    await write(start + 3, 98304);
    const files = await eventually('image for round ' + round, async () => {
      const keys = await list();
      for (const dir of dirs) assert.ok(only(keys, dir, 'snapshot-' + hex(start + 3)).length, dir);
      return keys;
    });
    // Wait for all four kinds, including old images and covered cuts.
    const covered = dirs.flatMap(dir => cleanupPlan(files, dir, start + 3).covered);
    await eventually('all covered files named in record-only cleanup', async () => {
      const reported = new Set((await events(cluster, 'publication-would-remove')).map(e => e.key));
      for (const key of covered) assert.ok(reported.has(key), key);
    }, { timeout: 45000, interval: 1000 });
    await checkFiles(cluster, fixture, start + 3, 'after cleanup ' + round);
    const name = 'retire-' + round;
    assert.deepEqual(await scratch(name, 'POST'), [{ name }, { name }]);
    assert.equal(await scratch(name, 'DELETE'), true);
    await eventually('facet deletion ' + round, async () => {
      const keys = await list();
      assert.equal(keys.filter(k => k.endsWith('/facets/00000001.deleted')).length, round);
    });
    const current = await owners(cluster, fixture, 'snapshot-' + hex(start + 3), previous, merge);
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
    assert.ok(keys.some(k => k.includes('/log0-')));
    assert.ok(keys.some(k => /\/terms\/[a-f0-9]{8}$/.test(k)));
    return keys;
  });
  await checkFiles(cluster, fixture, rounds * 4, 'before tenant deletion');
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
  for (const key of before) assert.ok(after.has(key), 'neighbor lost ' + key);
  await query('INSERT INTO ledger VALUES (74)');
  assert.deepEqual((await query('SELECT value FROM ledger ORDER BY value')).results, [{ value: 73 }, { value: 74 }]);
  await eventually('neighbor published after deletion', async () => {
    assert.ok((await adjacent()).some(k => k.includes('/log0-') && !after.has(k)));
  });
  console.log('lifetime neighbor retained', before.length, 'keys and published a new log');
}

// Keep the original three histories on their short cleanup cycle. A
// separate object uses the ordinary 30 s interval on another owner.
async function shortBursts(cluster, { placement, call, list }) {
  let target = placement('bursts');
  for (let i = 0; target.owner !== burstOwner && i < 256; ++i) target = placement('bursts-' + i);
  assert.equal(target.owner, burstOwner);
  const dir = target.prefix + '00000000/';
  for (let n = 1; n <= 4; ++n) {
    if (n > 1) await delay(12000);
    const pad = createHash('shake256', { outputLength: 72 * 1024 }).update(String(n)).digest('base64');
    const value = { n, pad };
    assert.deepEqual(await call(value, target), [value, value]);
    if (n !== 2 && n !== 4) continue;
    // Compare reads below the floor and during the early snapshot window.
    // Slow hosts affect the readings, never the pass criterion.
    const samples = [];
    const until = performance.now() + 1800;
    do {
      await delay(25);
      const start = performance.now();
      const result = await call(undefined, target);
      samples.push(performance.now() - start);
      assert.deepEqual(result, [value, value]);
    } while (performance.now() < until);
    samples.sort((a, b) => a - b);
    const percentile = p => samples[Math.ceil(samples.length * p) - 1].toFixed(1);
    console.log('lifetime bursts', n, 'reads', samples.length, 'p50/p90/max ms',
      percentile(0.5), percentile(0.9), percentile(1));
  }
  const keys = await eventually('snapshot before the normal timer', async () => {
    const keys = await list();
    assert.equal(only(keys, dir, 'snapshot-' + hex(4)).length, 1);
    return keys;
  }, { timeout: 8000 });
  const opens = (await events(cluster, 'publication-open')).filter(e => e.database === dir && e.nodeId === burstOwner);
  assert.deepEqual(opens.map(e => e.through), [0, 1, 2, 3]);
  assert.equal(only(keys, dir, 'log0').length, 3, 'extra small PUT in the opening turn');
  console.log('lifetime bursts', dir, burstOwner, 'four opens, three logs, snapshot through 4');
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
  await checkFiles(cluster, fixture, rounds * 4, 'after cold open');
}

async function returnedOwner(cluster, fixture, read) {
  await fixture.daemon.restore('kill');
  await waitForDurableMembership(cluster);
  await read('after the previous owner returns');
  await checkFiles(cluster, fixture, rounds * 4, 'after owner return');
}

export function lifetime(kind) {
  const options = {
    nodeEnvironment: node => ({
      COWORKERD_RECORD_CLEANUP_FOR_TEST: '1',
      COWORKERD_UPLOAD_POLICY_FOR_TEST: kind === 'database' && node === burstOwner
        ? '30000,16,33554432,235520,300000,0' : '1000,2,33554432,163840,6000,1000',
    }),
  };
  return { name: 'lifetime-' + kind, options, weight: 2, timeoutMs: 360000, async run(cluster) {
    const fixture = await publicationFixture(cluster);
    try {
      const read = await history(cluster, fixture, kind);
      if (kind === 'database') {
        await shortBursts(cluster, fixture);
        await coldRead(cluster, fixture, read);
      }
      if (kind === 'tenant') await deleteTenant(cluster, fixture);
      if (kind === 'node') await returnedOwner(cluster, fixture, read);
    } finally {
      await fixture.daemon.restore('kill');
    }
  } };
}
