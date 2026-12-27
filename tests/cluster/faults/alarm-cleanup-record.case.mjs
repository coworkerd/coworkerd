import assert from 'node:assert/strict';
import { eventually } from '../cluster.mjs';
import { options, prepare, replacementHint } from './alarm-cleanup.case.mjs';

async function run(cluster) {
  // Keep both times in the future so a due scan cannot open the cleared object.
  const { owner, call, cleared, future, due, list, hints, locators, events, restart,
    before, keep, drop, initial } = await prepare(cluster, 3600000);
  assert.equal(await call(cleared, null), null);
  await eventually('only the cleared alarm is eligible', async () => {
    const rows = (await events(owner)).filter(row => row.event === 'alarm-would-remove');
    assert.deepEqual(rows.map(row => row.key), [drop]);
    assert.ok(rows[0].through > parseInt(drop.split('-').at(-2), 16));
  });
  assert.deepEqual(await list(hints), before);
  await restart();
  const [current] = await eventually('the new term leaves only its own locator', async () => {
    const names = await locators();
    assert.equal(names.length, 1);
    assert.notEqual(names[0], initial[0]);
    return names;
  }, { timeout: 90000 });
  const term = parseInt(current.split('/').at(-1), 16);
  const replacement = replacementHint(keep, current);
  assert.ok(!before.includes(replacement));
  assert.deepEqual(await list(hints), before);
  assert.equal(await call(future), due);
  await eventually('reopened pending alarm would first ensure its new hint', async () => {
    const rows = (await events(owner)).filter(row => row.term === term && row.key?.startsWith(hints));
    assert.deepEqual(rows.map(row => [row.event, row.key]), [
      ['alarm-would-ensure', replacement],
      ['alarm-would-remove', keep],
    ]);
  });
  const passes = async () => (await events(owner)).filter(row => row.event === 'alarm-discovery');
  const seen = (await passes()).length;
  await eventually('later passes have no old locator to look at', async () => {
    const rows = (await passes()).slice(seen);
    assert.ok(rows.length >= 2 && rows.at(-1).locators === 0);
  });
  assert.deepEqual(await list(hints), before);
  assert.deepEqual(await locators(), [current]);
  console.log('alarm-cleanup record-only', { owner, drop, keep, replacement, initial, current });
}

export default { name: 'alarm-cleanup-record', options: {
  ...options,
  nodeEnvironment: () => ({ ...options.nodeEnvironment(), COWORKERD_RECORD_CLEANUP_FOR_TEST: '1' }),
}, run, timeoutMs: 180000 };
