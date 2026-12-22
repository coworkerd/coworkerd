import assert from 'node:assert/strict';
import { appendFileSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { CaseLogs, failureKind, nodeLogs } from './case-logs.mjs';
import { Cluster } from './cluster.mjs';
import { runSuite } from './run.mjs';

function scratch(t) {
  const path = mkdtempSync(join(tmpdir(), 'case-logs-'));
  t.after(() => rmSync(path, { recursive: true, force: true }));
  return path;
}

test('only KJ errors and fatal diagnostics and the six durable failures count', () => {
  assert.equal(failureKind('__kj/async.c++:91: error: failed'), 'error');
  assert.equal(failureKind('/src/api.c++:123: fatal: lost'), 'fatal');
  assert.equal(failureKind('[do-log] {"event":"task-failed","step":"request"}'), 'task-failed');
  for (const step of ['background', 'request-late', 'Request']) {
    assert.equal(failureKind(`[do-log] {"event":"object-operation-failed","step":"${step}"}`),
      'object-operation-failed');
  }
  for (const event of ['task-failed', 'delivery-failed', 'object-operation-failed', 'usage-failed',
    'usage-publish-failed', 'disk-usage-failed']) {
    assert.equal(failureKind(`[do-log] {"nodeId":"node-1","event":"${event}"}`), event);
  }
  for (const line of ['error: ordinary text', 'src/a.c++:2: warning: error: msg',
    'worker says src/a.c++:2: error: msg', '[do-log] {"event":"task-failed-again"}',
    '[do-log] {"event":"ok","error":"task-failed"}', '[other] {"event":"task-failed"}']) {
    assert.equal(failureKind(line), undefined, line);
  }
});

test('file boundaries survive rotation, repeated lines, restarts and new files', t => {
  const dir = scratch(t);
  const file = join(dir, 'workerd.log');
  const error = 'kj/a.c++:2: error: repeated\n';
  writeFileSync(file, error);
  writeFileSync(file + '.1', error);
  mkdirSync(file + '.history');
  writeFileSync(join(file + '.history', 'worker'), error);
  writeFileSync(join(dir, 'p0.pid'), '20');
  const before = nodeLogs(dir, 'node-1').files;
  appendFileSync(file, error);
  renameSync(file + '.1', file + '.2');
  renameSync(file, file + '.1');
  writeFileSync(file, error + error);
  const after = nodeLogs(dir, 'node-1', before);
  assert.deepEqual(after.findings.map(r => r.source).sort(),
    ['node-1/workerd.log', 'node-1/workerd.log', 'node-1/workerd.log.1']);
  assert.deepEqual(nodeLogs(dir, 'node-1', after.files).findings, []);
  writeFileSync(file, '');
  assert.throws(() => nodeLogs(dir, 'node-1', after.files), /truncated/);
  rmSync(file);
  assert.throws(() => nodeLogs(dir, 'node-1', after.files), /rotated out/);
});

test('shared project reads every service and both streams before diagnostics, excludes other windows', async t => {
  const report = join(scratch(t), 'report.jsonl');
  const events = [];
  t.mock.method(console, 'log', () => {});
  t.mock.method(console, 'error', () => {});
  t.mock.method(Cluster.prototype, 'start', async () => {});
  t.mock.method(Cluster.prototype, 'reportMemory', async () => {});
  t.mock.method(Cluster.prototype, 'diagnostics', async (name, error) => events.push([name, error.message]));
  t.mock.method(Cluster.prototype, 'command', async function (command, args) {
    assert.equal(command, 'docker');
    const before = JSON.parse(args.at(-1));
    events.push(before ? 'end' : 'start');
    return JSON.stringify(Object.fromEntries(this.nodes.map(node => [node, { files: {}, findings: [], requestFailures: 0 }])));
  });
  t.mock.method(Cluster.prototype, 'composeWithOutput', async args => {
    assert.equal(args[0], 'logs');
    const since = args[args.indexOf('--since') + 1];
    const until = args[args.indexOf('--until') + 1];
    const old = new Date(Date.parse(since) - 1).toISOString();
    return {
      stdout: `${old} x:1: error: old\n${since} [do-log] {"event":"task-failed"}\n${until} x:1: error: late`,
      stderr: `${since} x:1: fatal: stderr\n${since} [do-log] {"event":"object-operation-failed","step":"request"}`,
    };
  });
  const cases = [['bad', async () => { events.push('bad'); throw new Error('original'); }],
    ['good', async () => events.push('good')]];
  assert.equal(await runSuite(cases, 'kernel', new AbortController().signal, { fourNodes: true },
    false, undefined, new CaseLogs(report, '2/9')), 1);
  assert.deepEqual(events, ['start', 'bad', 'end', ['bad', 'original'], 'start', 'good', 'end']);
  const rows = readFileSync(report, 'utf8').trim().split('\n').map(JSON.parse);
  assert.deepEqual(rows.map(row => row.name), ['bad', 'good']);
  for (const { shard, services, files, requestFailures, gaps } of rows) {
    assert.equal(shard, '2/9');
    assert.equal(requestFailures, 5);
    assert.deepEqual(gaps, []);
    const nodes = ['node-1', 'node-2', 'node-3', 'node-4'];
    assert.deepEqual(Object.keys(files), nodes);
    for (const source of [...nodes, 'apiserver']) {
      assert.deepEqual(services[source].findings.map(f => [f.source, f.kind]),
        [[source, 'task-failed'], [source, 'fatal']]);
    }
  }
});

test('a missing directory and an unreadable service appear as gaps even on a passing case', async t => {
  const report = join(scratch(t), 'report.jsonl');
  t.mock.method(console, 'error', () => {});
  const cluster = {
    nodes: ['node-1'],
    command() { throw new Error('missing directory'); },
    composeWithOutput(args) {
      if (args.at(-1) === 'apiserver') throw new Error('unavailable');
      return { stdout: '', stderr: '' };
    },
  };
  let ran = false;
  await new CaseLogs(report).run(cluster, 'case', async () => { ran = true; });
  assert.ok(ran);
  const row = JSON.parse(readFileSync(report, 'utf8'));
  assert.deepEqual(row.gaps, ['initial directories: missing directory', 'apiserver: unavailable']);
  assert.equal(row.services['node-1'].lines, 0);
});
