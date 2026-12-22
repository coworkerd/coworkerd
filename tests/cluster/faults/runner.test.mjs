import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFile, mkdir, mkdtemp, readdir, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

// Run the unmodified entry point in a child with a fake cluster, its log
// reader and isolated cases. A missing step must not end Node early.
test('runner lists, shards, selects, times out and closes an isolated case', async t => {
  const root = await mkdtemp(join(tmpdir(), 'fault-runner-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const source = new URL('../', import.meta.url);
  const cases = join(root, 'faults');
  await mkdir(cases);
  await copyFile(new URL('run.mjs', source), join(root, 'run.mjs'));
  for (const name of await readdir(source)) {
    if (name.endsWith('.mjs') && !['run.mjs', 'cluster.mjs', 'case-logs.mjs'].includes(name)) {
      await symlink(new URL(name, source), join(root, name));
    }
  }
  for (const name of ['barriers.mjs', 'register.mjs']) {
    await copyFile(new URL(name, import.meta.url), join(cases, name));
  }
  for (const name of ['first-smoke.mjs', 'partition.mjs']) {
    await symlink(new URL(name, import.meta.url), join(cases, name));
  }
  // Unselected WebSocket suites import ws while building their case list.
  await writeFile(join(root, 'ws.js'), 'module.exports = {};');
  await writeFile(join(root, 'case-logs.mjs'), `
    export class CaseLogs {
      run(cluster, name, test) { return test(cluster); }
    }
  `);
  await writeFile(join(root, 'cluster.mjs'), `
    import { rm } from 'node:fs/promises';
    export class Cluster {
      nodes = ['node-1'];
      project = 'test';
      status = 'running true false';
      constructor(dir, kernel, signal) { this.dir = dir; this.signal = signal; }
      start() {}
      reportMemory() {}
      diagnostics() {}
      compose() { return 'a'.repeat(64); }
      census(action) {
        if (action !== 'finish') throw new Error('unexpected case switch');
        const writes = [['cluster/bucket', { apiserver: [this.firstCase] }]];
        if (this.extra) writes.push([this.extra, { apiserver: [this.firstCase] }]);
        return JSON.stringify({ writes, final: ['cluster/bucket'] });
      }
      command(program, [action]) {
        if (action === 'inspect') return 'test node-1 ' + this.status;
        console.log('command', action);
        this.status = action === 'pause' ? 'paused true true' : 'running true false';
      }
      async close() {
        await rm(this.dir, { recursive: true, force: true });
        console.log('closed', this.status);
      }
    }
  `);
  function run(status, ...args) {
    const result = spawnSync(process.execPath, ['run.mjs', ...args], {
      cwd: root, encoding: 'utf8', timeout: 10_000, env: { ...process.env, NODE_PATH: root },
    });
    assert.ifError(result.error);
    assert.equal(result.status, status, result.stdout + result.stderr);
    return result;
  }
  const add = (name, body) => writeFile(join(cases, name + '.case.mjs'),
    `export default {name: '${name}', timeoutMs: 100, cleanupTimeoutMs: 100, async run(cluster, b) { ${body} }};`);
  const before = run(0, '--list').stdout;
  await add('missing-event', `
    const first = b.step('node-1', 'write', 1, 1);
    const second = b.hold(b.step('node-1', 'write', 1, 2));
    const pause = b.hold(b.step('node-1', 'pause', 1, 1));
    b.reach(b.step('node-1', 'pause', 1, 1));
    await pause.reached;
    await pause.stop();
    await b.reach(first);
    await second.reached;
  `);
  await add('trace-error', `
    const s = b.step('node-1', 'write', 1, 1);
    for (let i = 0; i < 105; ++i) b.observe(s, i);
    b.clientResult(s, 'last result');
    b.onCleanup(() => { throw new Error('cleanup error'); });
    throw new Error('body error');
  `);
  assert.equal(run(0, '--list').stdout, before + 'missing-event\ntrace-error\n');
  const shards = ['1/2', '2/2'].map(shard => run(0, '--list', '--shard', shard).stdout.split('\n'));
  for (const name of ['missing-event', 'trace-error']) {
    assert.equal(shards.filter(list => list.includes(name)).length, 1);
  }

  const missing = run(1, '.', 'missing-event');
  assert.match(missing.stdout, /command pause\ncommand unpause\nBucket census: [^\n]*\nclosed running true false\n1 executed, 1 failed/);
  assert.match(missing.stderr, /missing-event exceeded 100 ms/);
  const trace = run(1, '.', 'trace-error');
  assert.match(trace.stderr, /last result/);
  assert.match(trace.stderr, /body error\ncleanup error/);

  await add('stalled-cleanup', `
    const step = b.step('node-1', 'reply', 1, 1);
    const gate = b.hold(step);
    const request = b.afterWrite(step, () => new Promise(() => {}));
    b.onCleanup(() => console.log('remaining cleanup'));
    b.onCleanup(() => request);
    await gate.reached;
  `);
  const stalled = run(1, '.', 'stalled-cleanup');
  assert.match(stalled.stderr, /stalled-cleanup exceeded 100 ms/);
  assert.match(stalled.stderr, /stalled-cleanup cleanup exceeded 100 ms/);
  assert.match(stalled.stdout, /remaining cleanup\nBucket census: [^\n]*\nclosed running true false\n1 executed, 1 failed/);

  await add('extra-key', "cluster.extra = 'gone/by-teardown';");
  const extra = run(1, '.', 'extra-key');
  assert.match(extra.stdout, /PASS extra-key/);
  assert.match(extra.stderr, /undocumented key "gone\/by-teardown" written by extra-key/);
  await add('known-key', '');
  assert.match(run(0, '.', 'known-key').stdout, /unwritten bucket patterns/);

  await add('fatal-attribution', '');
  assert.match(run(1, '.', 'fatal-attribution').stderr, /duplicate cluster case: fatal-attribution/);
});
