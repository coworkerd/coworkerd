import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { addFaultCases } from './register.mjs';

test('only case files register and each case controls its own project', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'fault-cases-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const url = pathToFileURL(dir + '/');
  const ordinary = { selected: [['ordinary', () => {}]] };
  const suites = [ordinary];
  await writeFile(new URL('helper.test.mjs', url), 'throw new Error("unexpected import")');
  await addFaultCases(suites, url);
  assert.deepEqual(suites, [ordinary]);
  for (const name of ['second', 'first']) {
    await writeFile(new URL(`${name}.case.mjs`, url), `
      export default {
        name: '${name}', options: { singleNode: true },
        async run(cluster, b) {
          for (const mode of ['pause', 'kill']) {
            const s = b.step('node-1', mode, 1, 1);
            cluster.cases.push(s.case);
            const gate = b.hold(s);
            const pending = b.reach(s);
            await gate.reached;
            await gate.stop(mode);
            await gate.restore();
            gate.release();
            await pending;
          }
        },
      };
    `);
  }
  await addFaultCases(suites, url);
  assert.equal(suites[0], ordinary);
  assert.deepEqual(suites.map(s => s.selected.map(([name]) => name)), [['ordinary'], ['first'], ['second']]);
  for (const { selected: [[name, run]], options } of suites.slice(1)) {
    assert.deepEqual(options, { singleNode: true });
    const calls = [];
    const cases = [];
    await run({
      nodes: ['node-1'], cases, signal: new AbortController().signal,
      compose(args, options) {
        assert.equal(options.cleanup, true);
        calls.push(args);
      },
    });
    assert.deepEqual(cases, [name, name]);
    assert.deepEqual(calls, [
      ['pause', 'node-1'], ['unpause', 'node-1'], ['kill', '-s', 'SIGKILL', 'node-1'], ['start', 'node-1'],
    ]);
  }
  await assert.rejects(addFaultCases(suites, url), /duplicate cluster case/);
  await writeFile(new URL('bad.case.mjs', url), 'export default { name: "mismatch", run() {} }');
  await assert.rejects(addFaultCases([], url), /case name must match/);
});
