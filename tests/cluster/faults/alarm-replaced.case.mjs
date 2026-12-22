import assert from 'node:assert/strict';
import { eventually } from '../cluster.mjs';
import cleanup, { replacementHint } from './alarm-cleanup.case.mjs';
import { arm } from './alarm-firing.mjs';

async function run(cluster) {
  const { old, seed, hints, list, read, restart, checkFiring } = await arm(cluster);
  await restart();
  const reopened = await read();
  assert.notEqual(reopened.instance, seed.instance);
  assert.equal(reopened.at, seed.at);
  assert.deepEqual(reopened.fires, []);
  const replacement = await eventually('only the new term covers the pending alarm', async () => {
    const locators = await list('alarm-wake/');
    assert.equal(locators.length, 1);
    const exact = replacementHint(old, locators[0]);
    assert.ok(exact > old);
    assert.deepEqual(await hints(), [exact]);
    return exact;
  });
  await restart();
  assert.deepEqual(await hints(), [replacement]);
  await checkFiring();
}

export default { name: 'alarm-replaced', options: cleanup.options, run, timeoutMs: 150000 };
