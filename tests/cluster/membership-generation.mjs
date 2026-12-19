import assert from 'node:assert/strict';
import { fixtureStore } from './fixture-store.mjs';
import { eventually } from './cluster.mjs';

export async function membershipGeneration(cluster) {
  const restarting = cluster.nodes[2];
  const initial = await cluster.state(restarting);
  const generation = initial.membership.interNodeGeneration;
  assert.ok(Number.isInteger(generation) && generation > 0);
  const store = (action, prefix) => fixtureStore(cluster, action, prefix);
  await cluster.compose(['stop', '--timeout', '10', restarting]);
  const before = await store('list', `members/${restarting}/`);
  await store('seed');
  const seedAt = performance.now();
  await cluster.compose(['start', restarting]);
  await cluster.refreshUrl(restarting);
  await eventually('starting node names the incompatible legacy member', async () => {
    const log = await cluster.compose(['logs', '--no-color', restarting]);
    assert.match(log, /"event":"inter-node-generation-mismatch".*"member":"legacy-generation".*"memberGeneration":0.*"phase":"registration"/);
  }, { timeout: 10000, interval: 100 });
  assert.deepEqual(await store('list', `members/${restarting}/`), before,
    'no new registration or heartbeat may be published while legacy generation is live');
  const incompatible = await eventually('registered node exposes the later incompatible member', async () => {
    const state = await cluster.state(cluster.nodes[0]);
    const mismatch = state.membership.generationMismatches.find(row => row.nodeId === 'legacy-generation');
    assert.ok(mismatch);
    assert.equal(mismatch.interNodeGeneration, 0);
    return mismatch;
  }, { timeout: 5000, interval: 100 });
  assert.equal(incompatible.epoch, '1');
  const joined = await eventually('restarting node registers after legacy heartbeat expiry', async () => {
    const state = await cluster.state(restarting);
    assert.notEqual(state.membership.epoch,initial.membership.epoch);
    assert.equal(state.membership.interNodeGeneration,generation);
    assert.deepEqual(state.membership.generationMismatches, []);
    assert.ok(state.membership.members.some(row => row.nodeId === restarting && row.interNodeGeneration === generation));
    return state;
  }, { timeout: 20000, interval: 100 });
  assert.ok(performance.now() - seedAt > 3000, 'compatibility wait survives the ordinary startup timeout');
  assert.equal(joined.membership.leaseStatus, 'active');
  assert.ok((await store('list', 'members/legacy-generation/')).keys.length,
    'legacy record expires by age; the test does not delete it to permit registration');
}
