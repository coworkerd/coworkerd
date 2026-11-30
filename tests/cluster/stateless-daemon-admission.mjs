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
  const line = initial.daemonBudgetBytes - initial.daemonClaimHeadroomBytes;
  const resume = initial.daemonResumeBytes;
  assert.ok(resume < line);
  async function sample(bytes) {
    const file = join(cluster.daemonSampleDirectory, 'sample');
    await writeFile(file + '.next', String(bytes));
    await rename(file + '.next', file);
    await eventually('daemon sampled the synthetic observation', async () => {
      assert.equal((await memory()).daemonAdmissionBytes, bytes);
    }, { timeout: 3000, interval: 25 });
  }
  async function refused() {
    const result = json(await incoming(), 503, 'daemon admission');
    assert.equal(result.code, 'OVERLOADED');
    assert.equal(result.reason, 'node memory');
    assert.equal(result.dispatched, false);
    assert.equal(result.retryable, true);
  }
  await sample(line + 1);
  await refused();
  await sample(line);
  await refused();
  await sample(resume);
  assert.deepEqual(await incoming(), { status: 200, text: 'ready' });
}
