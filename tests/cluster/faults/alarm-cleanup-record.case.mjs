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
  const term = await eventually('new OPEN records only its predecessor', async () => {
    const rows = (await events(owner)).filter(row => row.key?.startsWith('alarm-wake/'));
    assert.deepEqual(rows.map(row => row.key), initial);
    assert.ok(rows[0].term > parseInt(initial[0].split('/').at(-1), 16));
    return rows[0].term;
  }, { timeout: 90000 });
  const after = await locators();
  assert.ok(after.includes(initial[0]) && after.length === 2);
  const replacement = replacementHint(keep, after.find(key => key !== initial[0]));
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
  await eventually('two more passes see the retained locator without repeating the proof', async () => {
    const rows = await events(owner);
    const passes = rows.slice(rows.findIndex(row => row.key === initial[0]) + 1)
      .filter(row => row.event === 'alarm-discovery' && row.locators > 0);
    assert.ok(passes.length >= 2);
    assert.deepEqual(rows.filter(row => row.key?.startsWith('alarm-wake/')).map(row => row.key), initial);
  });
  assert.deepEqual(await list(hints), before);
  assert.deepEqual(await locators(), after);
  console.log('alarm-cleanup record-only', { owner, drop, keep, replacement, initial, after });
}

export default { name: 'alarm-cleanup-record', options: {
  ...options,
  nodeEnvironment: () => ({ ...options.nodeEnvironment(), COWORKERD_RECORD_CLEANUP_FOR_TEST: '1' }),
}, run, timeoutMs: 180000 };
