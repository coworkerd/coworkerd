import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually } from '../cluster.mjs';
import { publicationFixture } from './publication-merges.case.mjs';

const options = {
  nodeEnvironment: () => ({
    COWORKERD_UPLOAD_POLICY_FOR_TEST: '30000,16,33554432,235520,300000,0',
  }),
};

async function trace(cluster, nodes) {
  const log = await cluster.compose(['logs', '--no-color', ...nodes], { maxBuffer: 32 << 20 });
  return log.split('\n').filter(line => /"event":"publication-open(-snapshot)?"/.test(line))
    .map(line => JSON.parse(line.slice(line.indexOf('{'))));
}

async function run(cluster) {
  const { owner, scopes, call, sql, list, daemon } = await publicationFixture(cluster);
  const dirs = Object.entries(scopes);
  const images = [];
  let value, last, events;
  for (let n = 1; n <= 9; n++) {
    const gap = n <= 6 ? 15000 : 45000;
    if (last) await delay(Math.max(0, last + gap - performance.now()));
    const pad = createHash('shake256', { outputLength: 72 * 1024 }).update(String(n)).digest('base64');
    value = { n, pad };
    const started = performance.now();
    const elapsed = () => Math.round(performance.now() - started);
    const [rootMs, d1Ms] = await Promise.all([
      call(value).then(result => {
        assert.deepEqual(result, [value, value]);
        return elapsed();
      }),
      sql(n === 1 ? "CREATE TABLE ledger AS SELECT 1 AS n, '" + pad + "' AS pad"
        : "UPDATE ledger SET n=" + n + ", pad='" + pad + "'").then(elapsed),
    ]);
    console.log('short bursts', n, 'gapMs', last ? Math.round(started - last) : 0, 'root+facetMs', rootMs, 'd1Ms', d1Ms);
    last = started;
    if (n !== 6 && n !== 9) continue;
    // Stay idle beyond close and the first ordinary maintenance tick.
    // Do not probe the object or query D1 between writes.
    await delay(35000);
    const keys = await list();
    events = await trace(cluster, [owner]);
    const ends = {};
    for (const [name, dir] of dirs) {
      const files = keys.filter(k => k.startsWith(dir)).map(k => k.slice(dir.length));
      const snapshots = files.filter(f => f.startsWith('snapshot-')).map(f => parseInt(f.split('-')[1], 16));
      ends[name] = Math.max(0, ...snapshots);
      const opens = events.filter(e => e.database === dir && e.nodeId === owner).map(e => e.through);
      console.log('short bursts', n, name, 'open positions', opens.join(','), 'files', files.join(' '));
    }
    images.push(ends);
  }

  await daemon.stop('kill');
  try {
    const retry = probe => eventually('cold read after idle writes', probe, { timeout: 90000 });
    assert.deepEqual(await retry(() => call()), [value, value]);
    assert.deepEqual(await retry(() => sql('SELECT n, pad FROM ledger')), [value]);
    const opened = await trace(cluster, cluster.nodes.filter(node => node !== owner));
    console.log('short bursts cold read', value.n, 'images', images);
    for (const [name, dir] of dirs) {
      assert.ok(images[0][name] > 0, 'no snapshot after 15 s wakes for ' + name);
      assert.ok(images[1][name] > 6, 'no new snapshot after 45 s wakes for ' + name);
      const opens = events.filter(e => e.database === dir && e.nodeId === owner).map(e => e.through);
      // An object with a facet is read from the store after each idle close. A database without one is not.
      assert.deepEqual(opens, name === 'd1' ? [0] : Array.from({ length: 9 }, (_, i) => i), 'wrong opens of ' + name);
      const entry = opened.find(e => e.database === dir && e.event === 'publication-open-snapshot');
      assert.ok(entry, 'no cold snapshot for ' + name);
      assert.equal(entry.snapshotThrough, images[1][name]);
      assert.equal(entry.through, 9);
      assert.ok(entry.logs <= 2, 'cold replay too long for ' + name);
      console.log('short bursts cold open', name, entry.nodeId, entry.snapshotThrough, entry.through, entry.logs);
    }
  } finally {
    await daemon.restore('kill');
  }
}

export default { name: 'publication-short-bursts', options, run, timeoutMs: 420000, weight: 5 };
