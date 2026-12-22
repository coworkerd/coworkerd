import assert from 'node:assert/strict';
import { eventually } from '../cluster.mjs';
import { firstPart, options as streamed } from './publication-interrupt.case.mjs';

// Isolate reader expiry from the store's independent 5 s read timeout.
const options = {
  ...streamed,
  configureNode: () => ({ storage: {
    endpoint: 'http://storage:8333', credentialsFile: '/var/lib/coworkerd-secrets/server.json',
    readTimeoutMs: 15000,
  } }),
};

async function run(cluster) {
  const { owner, d1, part, probe, list, rows, sql, logs, daemon } = await firstPart(cluster, true);
  // Change rows at both ends of the image after the first part reached
  // storage. Confirmation must finish before the relay releases its reply.
  await sql('UPDATE ledger SET i=i+20, bytes=randomblob(524288) WHERE i IN (1,18)');
  assert.equal((await probe()).delayMs, undefined, 'commit missed the first-part pause');
  const expected = await rows();
  assert.deepEqual(expected.slice(-2).map(row => row.i), [21, 38]);
  await logs(3);
  // The store holds the first 8 MiB part reply longer than the child's
  // default 5 s idle limit. A new upload on the next tick cannot pass.
  const status = await eventually('snapshot completed', async () => {
    const state = await probe();
    assert.ok(state.completed);
    return state;
  }, { timeout: 45000 });
  assert.ok(status.delayMs > 5000, status.delayMs);
  assert.equal(status.completed, part.id);
  const keys = await list();
  assert.ok(keys.includes(part.key));
  const snapshot = parseInt(part.key.slice(d1.length).split('-')[1], 16);
  const tip = Math.max(...keys.filter(key => key.startsWith(d1 + 'log0-'))
    .map(key => parseInt(key.slice(d1.length).split('-')[2], 16)));
  assert.equal(tip, snapshot + 1);
  await daemon.stop('kill');
  try {
    assert.deepEqual(await eventually('cold read after slow part', rows, { timeout: 90000 }), expected);
    const trace = await cluster.compose(['logs', '--no-color', ...cluster.nodes.filter(n => n !== owner)],
      { maxBuffer: 16 << 20 });
    const opened = trace.split('\n').filter(line => line.includes('publication-open-snapshot'))
      .map(line => JSON.parse(line.slice(line.indexOf('{')))).find(e => e.database === d1);
    assert.ok(opened, 'successor did not open the D1 snapshot');
    assert.equal(opened.snapshotThrough, snapshot);
    assert.equal(opened.through, tip);
    assert.equal(opened.logs, 1);
    console.log('publication-slow-part', part.bytes, 'bytes, delay', status.delayMs, 'ms, same upload', opened);
  } finally {
    await daemon.restore('kill');
  }
}

export default { name: 'publication-slow-part', options, run, timeoutMs: 180000 };
