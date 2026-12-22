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
  const { part, probe, list, rows, daemon } = await firstPart(cluster, true);
  const expected = await rows();
  // The store holds the first 8 MiB part reply longer than the child's
  // default 5 s idle limit. A new upload on the next tick cannot pass.
  const status = await eventually('snapshot completed', async () => {
    const state = await probe();
    assert.ok(state.completed);
    return state;
  }, { timeout: 45000 });
  assert.ok(status.delayMs > 5000, status.delayMs);
  assert.equal(status.completed, part.id);
  assert.ok((await list()).includes(part.key));
  await daemon.stop('kill');
  try {
    assert.deepEqual(await eventually('cold read after slow part', rows, { timeout: 90000 }), expected);
    console.log('publication-slow-part', part.bytes, 'bytes, delay', status.delayMs, 'ms, same upload');
  } finally {
    await daemon.restore('kill');
  }
}

export default { name: 'publication-slow-part', options, run, timeoutMs: 180000 };
