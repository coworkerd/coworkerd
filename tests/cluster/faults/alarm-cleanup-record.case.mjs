import assert from 'node:assert/strict';
import { eventually } from '../cluster.mjs';
import { options, prepare } from './alarm-cleanup.case.mjs';

async function run(cluster) {
  const { owner, call, cleared, future, due, list, hints, locators, events, restart,
    before, keep, drop, initial } = await prepare(cluster);
  assert.equal(await call(cleared, null), null);
  await eventually('only the cleared alarm is eligible', async () => {
    const rows = (await events(owner)).filter(row => row.key);
    assert.deepEqual(rows.map(row => row.key), [drop]);
    assert.ok(rows[0].through > parseInt(drop.split('-').at(-2), 16));
  });
  assert.deepEqual(await list(hints), before);
  await restart();
  await eventually('new OPEN records only its predecessor', async () => {
    const rows = (await events(owner)).filter(row => row.key?.startsWith('alarm-wake/'));
    assert.deepEqual([...new Set(rows.map(row => row.key))], initial);
    assert.ok(rows.every(row => row.term > parseInt(initial[0].split('/').at(-1), 16)));
  }, { timeout: 90000 });
  const after = await locators();
  assert.ok(after.includes(initial[0]) && after.length === 2);
  assert.deepEqual(await list(hints), before);
  assert.equal(await call(future), due);
  console.log('alarm-cleanup record-only', { owner, drop, keep, initial, after });
}

export default {
  name: 'alarm-cleanup-record', run, timeoutMs: 180000,
  options: {
    ...options,
    nodeEnvironment: () => ({ ...options.nodeEnvironment(), COWORKERD_ALARM_RECORD_ONLY_FOR_TEST: '1' }),
  },
};
