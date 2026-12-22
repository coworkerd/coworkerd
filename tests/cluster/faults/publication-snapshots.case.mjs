import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually, waitForDurableMembership } from '../cluster.mjs';
import { publicationFixture } from './publication-merges.case.mjs';

// A 96 KiB value is below the per-key limit. Its database plus SQLite
// metadata crosses a batch boundary. Three distinct WAL uploads trigger
// a snapshot before the merge count is reached.
const options = {
  nodeEnvironment: () => ({
    COWORKERD_UPLOAD_POLICY_FOR_TEST: '1000,16,33554432,235520,300000,0',
  }),
};

async function run(cluster) {
  const { owner, scopes, call, sql, daemon, list, retained } = await publicationFixture(cluster);
  const dirs = Object.entries(scopes);
  const inDir = (keys, dir, type) => keys.filter(k => k.startsWith(dir + type + '-'));
  let body, rows;
  async function write(n) {
    const before = await list();
    const pad = createHash('shake256', { outputLength: 72 * 1024 }).update(String(n)).digest('base64');
    body = { n, pad };
    assert.deepEqual(await call(body), [body, body]);
    const row = n + ' AS value, randomblob(98304) AS body';
    await sql(n === 1 ? 'CREATE TABLE ledger AS SELECT ' + row
      : 'UPDATE ledger SET value=' + n + ', body=randomblob(98304)');
    rows = await contents();
    assert.equal(rows[0].value, n);
    await eventually('all three small logs ' + n, async () => {
      const keys = await list();
      for (const [name, dir] of dirs) {
        assert.ok(inDir(keys, dir, 'log0').some(k => !before.includes(k)), name);
      }
    });
  }
  const contents = () => sql('SELECT value, hex(body) AS bytes FROM ledger');
  async function publish(n) {
    await write(n);
    if (n % 3 === 0) {
      await eventually('published snapshots through write ' + n, async () => {
        const keys = await list();
        for (const [name, dir] of dirs) {
          assert.equal(inDir(keys, dir, 'snapshot').length, n / 3,
            name + ' ' + keys.filter(k => k.startsWith(dir)).join(' '));
        }
      });
    }
  }
  // Do not retry a successful response with the wrong contents.
  async function verify(stage) {
    const read = (name, probe) => eventually(name, probe, { timeout: 90000 });
    assert.deepEqual(await read(stage + ' root and facet', () => call()), [body, body]);
    assert.deepEqual(await read(stage + ' D1', contents), rows);
  }

  for (let n = 1; n <= 4; ++n) await publish(n);
  const previous = (await cluster.state(owner)).membership;
  await daemon.stop('kill');
  await daemon.restore('kill');
  await eventually('same writer restarted', async () => {
    const now = (await cluster.state(owner)).membership;
    assert.notEqual(now.instance, previous.instance);
    assert.ok(BigInt(now.epoch) > BigInt(previous.epoch));
  });
  await waitForDurableMembership(cluster);
  await verify('restart');
  for (let n = 5; n <= 7; ++n) await publish(n);

  const before = await list();
  await daemon.stop('kill');
  try {
    await verify('takeover');
    const trace = await cluster.compose(['logs', '--no-color', ...cluster.nodes.filter(n => n !== owner)],
      { maxBuffer: 16 << 20 });
    const opens = trace.split('\n').filter(line => line.includes('publication-open-snapshot'))
      .map(line => JSON.parse(line.slice(line.indexOf('{'))));
    for (const [name, dir] of dirs) {
      const opened = opens.find(e => e.database === dir);
      assert.ok(opened, 'missing cold open for ' + name);
      const tip = Math.max(...inDir(before, dir, 'log0').map(k => parseInt(k.slice(dir.length).split('-')[2], 16)));
      const snap = Math.max(...inDir(before, dir, 'snapshot').map(k => parseInt(k.slice(dir.length).split('-')[1], 16)));
      assert.ok(snap < tip);
      assert.equal(opened.snapshotThrough, snap);
      assert.equal(opened.through, tip);
      assert.equal(opened.logs, 1);
      console.log('publication-snapshots', name, opened, 'listed', before.filter(k => k.startsWith(dir)).length);
    }
    // Both successors must publish their own next image, with the
    // inherited log and two new logs contributing to eligibility.
    await publish(8);
    await publish(9);
    await verify('successor');
    const final = new Set(await list());
    for (const key of retained) assert.ok(final.has(key), 'record-only lost ' + key);
  } finally {
    await daemon.restore('kill');
  }
  const trace = await cluster.compose(['logs', '--no-color', ...cluster.nodes], { maxBuffer: 16 << 20 });
  for (const line of trace.split('\n')) {
    if (/task-failed|object-operation-failed|error/i.test(line)) {
      assert.doesNotMatch(line, /checksum|chain|plan exceeds|record limit|planning (limit|capacity)|publication boundary|too many (files|records)|snapshot read failed|different pinned image/i);
    }
  }
}

export default { name: 'publication-snapshots', options, run, timeoutMs: 300000 };
