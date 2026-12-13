import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { addFaultCases, fixtureProcesses } from './register.mjs';

function fixture(service) {
  const id = 'a'.repeat(64);
  const calls = [];
  const cluster = {
    nodes: ['node-1'], project: 'disposable', cases: [], signal: new AbortController().signal,
    id, projectLabel: 'disposable', serviceLabel: service, status: 'running true false',
    compose(args, options) {
      assert.equal(options.cleanup, true);
      assert.deepEqual(args, ['ps', '-a', '-q', service]);
      return this.id;
    },
    command(program, args, options) {
      assert.equal(program, 'docker');
      assert.equal(options.cleanup, true);
      assert.equal(args.at(-1), id);
      if (args[0] === 'inspect') return [this.projectLabel, this.serviceLabel, this.status].join(' ');
      calls.push(args);
      if (args[0] !== this.ignore) {
        this.status = { pause: 'paused true true', kill: 'exited false false',
          unpause: 'running true false', start: 'running true false' }[args[0]];
      }
      if (args[0] === this.lose) throw new Error('lost reply');
    },
  };
  return { cluster, calls, id, process: fixtureProcesses(cluster).get(service) };
}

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
    const { cluster, calls, id } = fixture('node-1');
    await run(cluster);
    assert.deepEqual(cluster.cases, [name, name]);
    assert.deepEqual(calls, [
      ['pause', id], ['unpause', id], ['kill', '-s', 'SIGKILL', id], ['start', id],
    ]);
  }
  await assert.rejects(addFaultCases(suites, url), /duplicate cluster case/);
  await writeFile(new URL('bad.case.mjs', url), 'export default { name: "mismatch", run() {} }');
  await assert.rejects(addFaultCases([], url), /case name must match/);
});

test('reject ambiguous, foreign and already stopped containers before taking control', async () => {
  for (const [change, error] of [
    [{ id: '' }, /one fixture container/],
    [{ id: 'a'.repeat(64) + '\n' + 'b'.repeat(64) }, /one fixture container/],
    [{ projectLabel: 'other' }, /wrong fixture project/],
    [{ serviceLabel: 'other' }, /wrong fixture service/],
    [{ status: 'paused true true' }, /must start running/],
  ]) {
    const { cluster, process, calls } = fixture('storage');
    Object.assign(cluster, change);
    await assert.rejects(process.stop('pause'), error);
    await process.restore('pause');
    assert.deepEqual(calls, []);
  }
});

for (const [mode, resume] of [['pause', 'unpause'], ['kill', 'start']]) {
  test(`verify ${mode} and ${resume} on the original service even after a lost reply`, async () => {
    const { cluster, process, calls, id } = fixture('storage');
    cluster.ignore = mode;
    await assert.rejects(process.stop(mode), /did not stop/);
    await process.restore(mode);
    assert.equal(calls.length, 1);
    cluster.ignore = resume;
    cluster.lose = mode;
    await assert.rejects(process.stop(mode), /lost reply/);
    cluster.id = 'b'.repeat(64);
    await assert.rejects(process.restore(mode), /did not resume/);
    cluster.ignore = undefined;
    await process.restore(mode);
    assert.deepEqual(calls.at(-1), [resume, id]);
    assert.equal(cluster.status, 'running true false');
  });
}
