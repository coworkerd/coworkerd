import assert from 'node:assert/strict';
import { eventually } from './cluster.mjs';

// More than the former 32-session cap, with one process and one forwarding loop.
// Cold publication is allowed to settle first; repeated warm requests must not
// reconnect the most recently used copies while keeping older idle copies.
export async function nativeSessionWorkingSet(cluster) {
  const node = cluster.nodes[0];
  const tenant = await cluster.tenant('native-working-set');
  const names = Array.from({length: 40}, (_, i) => 'worker' + i);
  const request = async name => {
    const response = await fetch(cluster.urls[node] + '/' + tenant.name + '/' + name,
      {signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)])});
    assert.equal(response.status, 200);
    assert.equal(await response.text(), name);
  };
  for (const name of names) {
    await cluster.deploy(tenant, name, `export default { fetch() { return new Response(${JSON.stringify(name)}); } };`);
    await eventually(name + ' is warm', () => request(name));
  }
  const generations = state => state.processes.entries.filter(p => p.processClass === 'ordinary' && p.state === 'ready')
    .map(p => ({pid:p.pid, generation:p.generation}));
  const registrations = async () => (await cluster.compose(['logs', '--no-color', node]))
    .split('\n').filter(line => line.includes('[native-shared-transport-test] ordinary register')).length;
  const afterPublication = await registrations();
  // Deploying the next Worker can invalidate previously prepared routes. Warm
  // every copy after the final publication before measuring steady-state reuse.
  for (const name of names) await request(name);
  const before = generations(await cluster.state(node));
  assert.equal(before.length, 1);
  const initial = await registrations();
  assert.ok(initial >= names.length);
  for (let round = 0; round < 2; ++round) {
    for (const name of round === 0 ? names : [...names].reverse()) await request(name);
  }
  assert.deepEqual(generations(await cluster.state(node)), before);
  const final = await registrations();
  assert.equal(final, initial, 'warm working set must retain sessions beyond 32 copies');
  console.log(JSON.stringify({workers:names.length, warmRequests:80, registrationsAfterPublication:afterPublication, registrationsBefore:initial,
    registrationsAfter:final, generations:before, loops:1}));
}
