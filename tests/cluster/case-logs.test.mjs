import assert from 'node:assert/strict';
import { appendFileSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { CaseLogs, failureKind, nodeLogs } from './case-logs.mjs';
import { mergeCaseLogs } from './merge-case-logs.mjs';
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
  t.mock.method(Cluster.prototype, 'compose', async function (args) {
    assert.deepEqual(args, ['ps', '--all', '--services']);
    return [...this.nodes, 'apiserver'].join('\n');
  });
  t.mock.method(Cluster.prototype, 'command', async function (command, args) {
    assert.equal(command, 'docker');
    const before = JSON.parse(args.at(-1));
    events.push(before ? 'end' : 'start');
    return JSON.stringify(Object.fromEntries(this.nodes.map(node =>
      [node, { files: { log: { name: 'workerd.log', end: 0 } }, findings: [], requestFailures: 0 }])));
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
    ['logged', async () => events.push('logged')]];
  assert.equal(await runSuite(cases, 'kernel', new AbortController().signal, { fourNodes: true },
    false, undefined, new CaseLogs(report, '2/9')), 2);
  assert.deepEqual(events.slice(0, -1), ['start', 'bad', 'end', ['bad', 'original'], 'start', 'logged', 'end']);
  assert.equal(events.at(-1)[0], 'logged');
  assert.match(events.at(-1)[1], /apiserver: x:1: fatal: stderr/);
  const rows = readFileSync(report, 'utf8').trim().split('\n').map(JSON.parse);
  assert.deepEqual(rows.map(row => row.name), ['bad', 'logged']);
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

test('a missing directory and an unreadable service fail an otherwise passing case', async t => {
  const report = join(scratch(t), 'report.jsonl');
  t.mock.method(console, 'error', () => {});
  const cluster = {
    nodes: ['node-1'],
    compose() { return 'node-1\napiserver'; },
    command() { throw new Error('missing directory'); },
    composeWithOutput(args) {
      if (args.at(-1) === 'apiserver') throw new Error('unavailable');
      return { stdout: '', stderr: '' };
    },
  };
  let ran = false;
  await assert.rejects(new CaseLogs(report).run(cluster, 'case', async () => { ran = true; }), /missing directory/);
  assert.ok(ran);
  const row = JSON.parse(readFileSync(report, 'utf8'));
  assert.deepEqual(row.gaps, ['initial directories: missing directory', 'apiserver: unavailable']);
  assert.equal(row.services['node-1'].lines, 0);
});

function row(name, findings, shard = '1/2') {
  return {
    shard, name, nodes: ['node-1'], gaps: [],
    services: { 'node-1': { findings }, apiserver: { findings: [] } },
    files: { 'node-1': { files: { log: { name: 'workerd.log', end: 0 } }, findings: [] } },
  };
}

const rule = { issue: 980, cases: ['kill'], pattern: 'node kj/http.c++:123: error: peer gone' };
const hit = { source: 'node-1', line: 'kj/http.c++:123: error: peer gone stack: coworkerd@12ab' };

test('exceptions require an exact case, source, severity and whole diagnostic', () => {
  const logs = new CaseLogs(null, null, [rule]);
  logs.check(row('kill', [hit]));
  for (const change of [{ source: 'apiserver' }, { source: 'node-1/workerd.log' },
    { line: hit.line.replace('error', 'fatal') }, { line: hit.line + ' another error' }]) {
    assert.throws(() => logs.check(row('kill', [hit, { ...hit, ...change }])), /Case logs failed/);
  }
  assert.throws(() => logs.check(row('killed', [hit])), /Case logs failed/);
  assert.throws(() => logs.check(row('kill', [{ source: 'node-1', line: '[do-log] {"event":"task-failed"}' }])),
    /task-failed/);
  for (const issue of [undefined, 0, -1, 1.5, '980']) {
    assert.throws(() => new CaseLogs(null, null, [{ ...rule, issue }]), /issue number/);
  }
});

test('only a full selection rejects unused exceptions and CI requires complete shards and open issues', () => {
  const first = [{ shard: '1/2', selectedNames: ['first'] }, row('first', [])];
  const second = [{ shard: '2/2', selectedNames: ['kill'] }, row('kill', [hit], '2/2')];
  const logs = () => new CaseLogs(null, null, [rule]);
  const check = (reports, isOpen = number => number === rule.issue) => mergeCaseLogs(reports, logs(), isOpen);
  const local = logs();
  local.check(first[1]);
  assert.throws(() => local.finish(), /Unmatched log exceptions/);
  local.check(second[1]);
  local.finish();
  check([second, first]);
  assert.throws(() => check([first]), /incomplete/);
  assert.throws(() => check([first, first]), /duplicate/);
  assert.throws(() => check([first, [second[0]]]), /empty/);
  assert.throws(() => check([first, [{ ...second[0], selectedNames: ['kill', 'omitted'] }, second[1]]]), /incomplete/);
  assert.throws(() => check([first, second], () => false), /#980 is not an open issue/);
  assert.throws(() => check([first, [second[0], row('kill', [], '2/2')]]), /Unmatched log exceptions/);
});
