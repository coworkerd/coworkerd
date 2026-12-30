import assert from 'node:assert/strict';
import { eventually } from '../cluster.mjs';
import { publicationFixture } from './publication-merges.case.mjs';

export const options = {
  // The first owner's share is at most 8 MiB (one eighth of /tmp).
  // Keep normal space on both cold-open nodes.
  nodeComposeResources: node => node === 'node-1' ? { tmpfs: ['/tmp:size=64m,mode=1777'] } : {},
  nodeEnvironment: () => ({
    COWORKERD_UPLOAD_POLICY_FOR_TEST: '1000,64,33554432,11534336,5000,86400000',
  }),
};

export async function firstPart(cluster, overlap = false) {
  const { owner, sql, scopes: { d1 }, daemon, list, retained } = await publicationFixture(cluster);
  const probe = async (mode = 'state') => JSON.parse(await cluster.census('snapshot-' + mode));
  const rows = () => sql('SELECT i, hex(substr(bytes, 1, 32)) AS sample FROM ledger ORDER BY i');
  const logs = async n => eventually('small log ' + n, async () => {
    assert.ok((await list()).filter(k => k.startsWith(d1 + 'log0-')).length >= n);
  }, { timeout: 60000 });
  await sql('CREATE TABLE ledger AS WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<18) ' +
    'SELECT i, randomblob(524288) AS bytes FROM n');
  await logs(1);
  if (overlap) await eventually('first log under verification', async () => {
    assert.ok((await probe()).lookup);
  });
  await sql('UPDATE ledger SET bytes=randomblob(524288) WHERE i<=8');
  await logs(2);
  if (overlap) {
    assert.equal((await probe()).overlapped, true);
    const trace = await cluster.compose(['logs', '--no-color', owner], { maxBuffer: 16 << 20 });
    assert.doesNotMatch(trace, /database file job already active|delivery-failed/);
  }
  const part = await eventually('first multipart part reached the store', async () => {
    const { part } = await probe();
    assert.ok(part);
    return part;
  }, { timeout: 60000 });
  assert.ok(part.key.startsWith(d1 + 'snapshot-') && part.id);
  assert.equal(part.bytes, 8 << 20);

  return { owner, d1, sql, daemon, list, retained, probe, rows, logs, part };
}

async function run(cluster) {
  const { owner, sql, daemon, list, retained, probe, rows, logs, part } = await firstPart(cluster);
  // The relay still holds the acknowledgement of part one. Prove a new
  // WAL commit and its small log can finish before losing this writer.
  await sql('UPDATE ledger SET i=19 WHERE i=18');
  await logs(3);
  const expected = await rows();
  assert.equal(expected.at(-1).i, 19);
  assert.ok(!(await list()).includes(part.key));
  await daemon.stop('kill');
  try {
    await probe('age');
    const recovered = await eventually('read past interrupted upload', rows, { timeout: 90000 });
    assert.deepEqual(recovered, expected);
    await eventually('new owner reports the precise expired upload', async () => {
      const { lists, agedLists } = await probe();
      assert.ok(agedLists, 'exact upload not aged in ' + lists + ' listing(s)');
      const trace = await cluster.compose(['logs', '--no-color', ...cluster.nodes.filter(n => n !== owner)],
        { maxBuffer: 16 << 20 });
      const events = trace.split('\n').filter(line => line.includes('publication-would-abort'))
        .map(line => JSON.parse(line.slice(line.indexOf('{'))));
      assert.ok(events.some(e => e.key === part.key && e.uploadId === part.id && e.ageMs >= 86400000));
    }, { timeout: 30000 });
    const status = await probe();
    assert.ok(status.agedLists > 0);
    assert.equal(status.deletes, 0);
    console.log('publication-interrupt', 'part bytes', part.bytes, 'aged lists', status.agedLists,
      'object and upload deletes', status.deletes);
    const after = new Set(await list());
    assert.ok(!after.has(part.key));
    for (const key of retained) assert.ok(after.has(key), 'lost ' + key);
  } finally {
    await daemon.restore('kill');
  }
}

export default { name: 'publication-interrupt', options: {
  ...options,
  nodeEnvironment: () => ({ ...options.nodeEnvironment(), COWORKERD_RECORD_CLEANUP_FOR_TEST: '1' }),
}, run, timeoutMs: 300000 };
