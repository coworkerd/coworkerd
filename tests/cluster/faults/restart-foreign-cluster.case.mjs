import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { eventually } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { firstSmokeOptions } from './first-smoke.mjs';
import { checkForeign } from './restart-evidence.mjs';

async function run(cluster, barriers) {
  const [node] = cluster.nodes;
  const trace = async () => {
    const result = JSON.parse(await cluster.compose(['exec', '-T', 'smoke-relay',
      'node', '/first-smoke-relay.mjs', 'read']));
    assert.ok(!result.overflow && Number.isSafeInteger(result.order) && Array.isArray(result.events),
      'incomplete startup bucket trace');
    return result;
  };
  const path = '/var/lib/coworkerd/cluster-id';
  const clusterId = await cluster.compose(['exec', '-T', node, 'cat', path]);
  assert.match(clusterId, /^[a-f0-9]{32}$/);
  const marker = await fixtureStore(cluster, 'get', 'cluster/bucket');
  assert.equal(marker.status, 200);
  assert.equal(JSON.parse(marker.body).clusterId, clusterId);
  const directoryId = randomBytes(16).toString('hex');
  assert.notEqual(directoryId, clusterId);

  await cluster.compose(['stop', '-t', '45', node], { timeout: 90_000 });
  // Change only the binding file in the stopped fixture's private volume.
  const written = await cluster.compose(['run', '--rm', '--no-deps', '-T', '--entrypoint', 'sh',
    node, '-ec', 'printf %s "$1" > "$2"; cat "$2"', 'cluster-binding-fixture', directoryId, path]);
  assert.equal(written, directoryId);
  const before = await trace();
  const container = await cluster.compose(['ps', '-a', '-q', node]);
  assert.match(container, /^[a-f0-9]{64}$/);
  const inspect = async () => JSON.parse(await cluster.command('docker', ['inspect', '--format',
    '{{json .State}}', container]));
  const stopped = await inspect();
  assert.equal(stopped.Status, 'exited');
  await cluster.compose(['start', node], { timeout: 90_000 });
  const rejected = await eventually('the foreign directory is refused', async () => {
    const state = await inspect();
    assert.equal(state.Status, 'exited');
    assert.notEqual(state.StartedAt, stopped.StartedAt);
    assert.notEqual(state.ExitCode, 0);
    return state;
  });
  barriers.observe(barriers.step(node, 'start', path, 1), {
    instance: rejected.StartedAt, cluster: clusterId, directory: directoryId,
  });
  const logs = await cluster.compose(['logs', '--no-color', '--since', rejected.StartedAt, node]);
  assert.match(logs, /node data directory belongs to another cluster/);
  barriers.observe(barriers.step(node, 'startup-refused', path, 1), {
    instance: rejected.StartedAt, reason: 'cluster-mismatch',
  });
  const after = await trace();
  const traffic = after.events.filter(event => event.client === 'node' && event.start > before.order);
  assert.ok(traffic.some(event => event.key === 'cluster/bucket' && event.method === 'GET' && event.status === 200),
    'the restarted node did not read the live cluster marker');
  for (const event of traffic) {
    if (event.method === 'PUT' || event.method === 'DELETE' || event.key.startsWith('do/')) {
      barriers.observe(barriers.step(node, 'unexpected-bucket-work', path, 1), { method: event.method, key: event.key });
    }
  }
  checkForeign(barriers.events, node);
  assert.deepEqual(await fixtureStore(cluster, 'get', 'cluster/bucket'), marker);
}

export default {
  name: 'restart-foreign-cluster', run, options: firstSmokeOptions, timeoutMs: 120_000,
};
