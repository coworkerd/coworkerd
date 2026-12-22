import assert from 'node:assert/strict';
import { assertStatus, eventually, json } from '../cluster.mjs';
import { options } from './alarm-cleanup.case.mjs';
import { arm } from './alarm-firing.mjs';

async function run(cluster) {
  const { owner, id, root, prefix, list, hints, old, seed, call, read, restart, checkFiring } = await arm(cluster);
  const { instance } = seed;
  const written = json(await call({ action: 'write', instance }), 200, 'unrelated write after set');
  assert.deepEqual(written, { ...seed, marker: 'confirmed' });
  assertStatus(await call({ action: 'refuse', instance }), 503, 'the clear fails its output gate');

  const [term, commit, due] = old.slice(prefix.length).split('-');
  const through = parseInt(commit, 16) + 1;
  const logs = root + 'objects/' + id + '/00000000/log0-';
  await eventually('the unrelated write reaches the bucket', async () => {
    assert.ok((await list(logs)).some(key => parseInt(key.split('-').at(-2), 16) === through));
  });
  // Reopening after rollback must observe the pending alarm at the later position.
  const recovered = await eventually('a fresh actor opens confirmed storage', read);
  assert.notEqual(recovered.instance, instance);
  assert.deepEqual(recovered, { ...written, instance: recovered.instance });
  const exact = prefix + term + '-' + through.toString(16).padStart(16, '0') + '-' + due;
  await eventually('the pass covers the original hint before proposing its removal', async () => {
    const rows = (await cluster.compose(['logs', '--no-color', owner], { maxBuffer: 32 << 20 }))
      .split('\n').filter(line => /"event":"alarm-would-(ensure|remove)"/.test(line))
      .map(line => JSON.parse(line.slice(line.indexOf('{')))).filter(row => row.key.startsWith(prefix));
    assert.deepEqual(rows.map(row => [row.event, row.key, row.through]), [
      ['alarm-would-ensure', exact, through],
      ['alarm-would-remove', old, through],
    ]);
  });
  assert.deepEqual(await hints(), [old]);
  await restart();
  assert.equal((await checkFiring()).marker, 'confirmed');
}

export default {
  name: 'alarm-refused-clear', run, timeoutMs: 150000,
  options: {
    ...options,
    nodeEnvironment: () => ({ ...options.nodeEnvironment(), COWORKERD_DO_TEST_OBJECT_SQL_MEMORY_BYTES: '1048576' }),
  },
};
