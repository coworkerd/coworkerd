import assert from 'node:assert/strict';
import { rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { eventually, json, request } from './cluster.mjs';

export async function statelessDaemonAdmission(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('daemon-admission');
  const path = `/${tenant.name}/worker`;
  await cluster.deploy(tenant, 'worker', 'export default { fetch() { return new Response("ready"); } };');
  const incoming = () => request(cluster.urls[node], path);
  assert.deepEqual(await incoming(), { status: 200, text: 'ready' });
  const memory = async () => (await cluster.state(node)).memory;
  const initial = await memory();
  const line = initial.stopOrdinaryBytes;
  async function sample(bytes, pressureLevel) {
    const file = join(cluster.daemonSampleDirectory, 'sample');
    await writeFile(file + '.next', String(bytes));
    await rename(file + '.next', file);
    await eventually('node sampled the synthetic observation', async () => {
      const state = await memory();
      assert.equal(state.serviceBytes, bytes);
      assert.equal(state.pressureLevel, pressureLevel);
    }, { timeout: 3000, interval: 25 });
  }
  async function refused() {
    const result = json(await incoming(), 503, 'daemon admission');
    const local = result.attempts?.[0]?.failure ?? result;
    assert.equal(local.code, 'OVERLOADED');
    assert.equal(local.reason, 'node memory');
    assert.equal(result.dispatched, false);
    assert.equal(result.retryable, true);
  }
  await sample(line, 2);
  await refused();
  await sample(initial.stopObjectsBytes, 3);
  await refused();
  await sample(initial.stopExpansionBytes - 1, 0);
  assert.deepEqual(await incoming(), { status: 200, text: 'ready' });
}
