import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { Cluster } from '../cluster.mjs';
import { withBarriers } from './barriers.mjs';
import { addFaultCases, fixtureProcesses } from './register.mjs';

function fixture(service) {
  const id = 'a'.repeat(64);
  const calls = [];
  const cluster = {
    nodes: ['node-1'], project: 'disposable', cases: [], signal: new AbortController().signal,
    id, projectLabel: 'disposable', serviceLabel: service, status: 'running true false',
    urls: { [service]: 'http://127.0.0.1:41000' },
    refreshUrl: Cluster.prototype.refreshUrl,
    compose(args, options) {
      if (args[0] === 'port') {
        assert.equal(options?.cleanup, true);
        assert.deepEqual(args, ['port', service, service === 'apiserver' ? '8940' : '8930']);
        return '127.0.0.1:41001';
      }
      assert.ok(!options?.cleanup);
      assert.deepEqual(args, ['ps', '-a', '-q', service]);
      return this.id;
    },
    command(program, args, options) {
      assert.equal(program, 'docker');
      if (args[0] !== 'inspect') assert.equal(options.cleanup, ['start', 'unpause'].includes(args[0]));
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

test('a longer fault project leaves the existing one-unit projects in place', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'weighted-cases-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  await writeFile(join(dir, 'a.case.mjs'), "export default { name: 'a', weight: 2, run() {} };");
  await writeFile(join(dir, 'b.case.mjs'), "export default { name: 'b', run() {} };");
  const suites = [];
  await addFaultCases(suites, pathToFileURL(dir + '/'));
  assert.deepEqual(suites.map(s => [s.selected[0][0], s.weight]), [['b', 1], ['a', 2]]);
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

for (const boundary of ['ps', 'inspect']) {
  test(`interrupt during ${boundary} prevents a late kill`, async () => {
    const { cluster, calls } = fixture('node-1');
    const controller = new AbortController();
    const lookup = boundary === 'ps' ? 'compose' : 'command';
    const original = cluster[lookup].bind(cluster);
    const started = Promise.withResolvers();
    const finish = Promise.withResolvers();
    cluster[lookup] = async (...args) => {
      const value = original(...args);
      started.resolve();
      await finish.promise;
      return value;
    };
    const result = withBarriers('late-stop', async b => {
      const s = b.step('node-1', 'write', 1, 1);
      const gate = b.hold(s);
      b.reach(s);
      await gate.reached;
      await gate.stop('kill');
    }, { signal: controller.signal, processes: fixtureProcesses(cluster) });
    await started.promise;
    controller.abort(new Error('cancelled'));
    finish.resolve();
    await assert.rejects(result, /cancelled/);
    assert.deepEqual(calls, []);
  });
}

test('a lost pause response can precede the effect and a running observation', async () => {
  const { cluster, calls, process } = fixture('storage');
  cluster.lose = cluster.ignore = 'pause';
  await assert.rejects(process.stop('pause'), /lost reply/);
  const original = cluster.command.bind(cluster);
  const timeouts = [];
  cluster.command = (program, args, options) => {
    assert.ok(options.cleanup);
    if (args[0] === 'inspect' && timeouts.length < 2) {
      timeouts.push(options.timeout);
      if (timeouts.length === 2) cluster.status = 'paused true true';
    }
    return original(program, args, options);
  };
  await process.restore('pause');
  assert.ok(timeouts[0] <= 5000 && timeouts[1] > 0 && timeouts[1] < timeouts[0]);
  assert.deepEqual(calls.map(args => args[0]), ['pause', 'unpause']);
  assert.equal(cluster.status, 'running true false');
});

test('an unaccounted kill cannot be reported as restored', async () => {
  const { cluster } = fixture('storage');
  cluster.lose = cluster.ignore = 'kill';
  let trace;
  await assert.rejects(withBarriers('unknown', async b => {
    trace = b;
    const s = b.step('storage', 'write', 1, 1);
    const gate = b.hold(s);
    b.reach(s);
    await gate.reached;
    await gate.stop('kill');
  }, { processes: fixtureProcesses(cluster, 0) }), /lost reply\nunresolved kill/);
  assert.equal(trace.events.at(-1).action, 'restore-failed');
});

for (const node of ['node-1', 'apiserver']) {
  test(`restart refreshes the published URL for ${node}`, async t => {
    const { cluster } = fixture(node);
    const path = node === 'apiserver' ? '/v1/status' : '/__coworkerd/state';
    t.mock.method(globalThis, 'fetch', async url => {
      assert.equal(url, 'http://127.0.0.1:41001' + path);
      return Response.json({});
    });
    const controller = new AbortController();
    cluster.signal = controller.signal;
    await assert.rejects(withBarriers('cancel-restart', async b => {
      b.onCleanup(async () => {
        if (node === 'apiserver') await Cluster.prototype.api.call(cluster, path);
        else await Cluster.prototype.state.call(cluster, node);
      });
      const step = b.step(node, 'write', 1, 1);
      const gate = b.hold(step);
      b.reach(step);
      await gate.reached;
      await gate.stop('kill');
      controller.abort(new Error('interrupted'));
    }, { signal: controller.signal, processes: fixtureProcesses(cluster) }), e => e === controller.signal.reason);
    assert.equal(globalThis.fetch.mock.callCount(), 1);
  });
}
