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

test('KJ errors and fatal diagnostics and the durable background failures count', () => {
  assert.equal(failureKind('__kj/async.c++:91: error: failed'), 'error');
  assert.equal(failureKind('/src/api.c++:123: fatal: lost'), 'fatal');
  assert.equal(failureKind('[do-log] {"event":"task-failed","step":"request"}'), 'task-failed');
  for (const line of ['[do-log] not json', '[do-log] null', '[do-log] {"event":"task-failed"']) {
    assert.equal(failureKind(line), 'malformed-do-log', line);
  }
  for (const step of ['background', 'request-late', 'Request']) {
    assert.equal(failureKind(`[do-log] {"event":"object-operation-failed","step":"${step}"}`),
      'object-operation-failed');
  }
  for (const event of ['task-failed', 'delivery-failed', 'object-operation-failed', 'usage-failed',
    'usage-publish-failed', 'disk-usage-failed', 'database-preview-failed']) {
    assert.equal(failureKind(`[do-log] {"nodeId":"node-1","event":"${event}"}`), event);
  }
  for (const line of ['error: ordinary text', 'src/a.c++:2: warning: error: msg',
    'worker says src/a.c++:2: error: msg', '[do-log] {"event":"task-failed-again"}',
    '[do-log] {"event":"ok","error":"task-failed"}', '[other] {"event":"task-failed"}']) {
    assert.equal(failureKind(line), undefined, line);
  }
});

test('malformed do-log lines keep their source and do not hide later lines or nodes', async t => {
  const dir = scratch(t);
  const report = join(dir, 'report.jsonl');
  const nodes = ['node-1', 'node-2'];
  const file = node => join(dir, node, 'workerd.log');
  for (const node of nodes) {
    mkdirSync(join(dir, node));
    writeFileSync(file(node), '');
  }
  const torn = '[do-log] {"event":"task-failed"';
  const later = 'kj/a.c++:2: error: later';
  const cluster = {
    nodes,
    compose() { return [...nodes, 'apiserver'].join('\n'); },
    command(command, args) {
      const before = JSON.parse(args.at(-1));
      return JSON.stringify(Object.fromEntries(nodes.map(node =>
        [node, nodeLogs(join(dir, node), node, before?.[node])])));
    },
    composeLines(args, read) {
      if (args.at(-1) !== 'node-1') return;
      const at = args[args.indexOf('--since') + 1];
      read(at + ' [do-log] null');
      read(at + ' ' + later);
    },
  };
  await assert.rejects(new CaseLogs(report, '1/2').run(cluster, 'torn', () => {
    appendFileSync(file('node-1'), torn + '\n' + later + '\n');
    appendFileSync(file('node-2'), later + '\n');
  }), error => error.message.includes(`node-1/workerd.log: ${torn}`));
  const { files, services, gaps } = JSON.parse(readFileSync(report, 'utf8'));
  assert.deepEqual(gaps, []);
  assert.deepEqual(files['node-1'].findings, [
    { source: 'node-1/workerd.log', kind: 'malformed-do-log', line: torn },
    { source: 'node-1/workerd.log', kind: 'error', line: later },
  ]);
  assert.deepEqual(files['node-2'].findings, [{ source: 'node-2/workerd.log', kind: 'error', line: later }]);
  assert.deepEqual(services['node-1'].findings, [
    { source: 'node-1', kind: 'malformed-do-log', line: '[do-log] null' },
    { source: 'node-1', kind: 'error', line: later },
  ]);
});

test('partial lines carry over by byte offset through a rotation', t => {
  const dir = scratch(t);
  const file = join(dir, 'workerd.log');
  const old = 'previous π\n';
  writeFileSync(file, old);
  const before = nodeLogs(dir, 'node-1').files;
  appendFileSync(file, 'kj/a.c++:2: er');
  const first = nodeLogs(dir, 'node-1', before);
  assert.deepEqual(first.findings, []);
  assert.equal(Object.values(first.files)[0].end, Buffer.byteLength(old));
  appendFileSync(file, 'ror: late\n');
  renameSync(file, file + '.1');
  const next = nodeLogs(dir, 'node-1', first.files);
  assert.deepEqual(next.findings, [{ source: 'node-1/workerd.log.1', kind: 'error', line: 'kj/a.c++:2: error: late' }]);
  assert.deepEqual(nodeLogs(dir, 'node-1', next.files).findings, []);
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

test('a busy Compose service keeps errors beyond 64 MiB and a failed command leaves a gap', async t => {
  const dir = scratch(t);
  const report = join(dir, 'report.jsonl');
  const cluster = new Cluster(dir, 'kernel', new AbortController().signal, { singleNode: true });
  cluster.env.PATH = dir + ':' + process.env.PATH;
  cluster.compose = async () => 'node-1\napiserver';
  cluster.command = async () => JSON.stringify({ 'node-1': {
    files: { log: { name: 'workerd.log', end: 0 } }, findings: [], gaps: [], requestFailures: 0,
  } });
  t.mock.method(console, 'error', () => {});
  // Use the real child process path. outbound-worker-measure exceeded
  // the old execFile limit on one pipe with timestamps enabled.
  writeFileSync(join(dir, 'docker'), [
    '#!/usr/bin/env node',
    'const { once } = require("node:events");',
    'const at = process.argv[process.argv.indexOf("--since") + 1] + " ";',
    'if (process.argv.at(-1) === "apiserver") process.exit(7);',
    '(async () => {',
    '  const chunk = (at + "x".repeat(1024) + "\\n").repeat(1024);',
    '  for (let n = 0; n < 64; ++n) if (!process.stdout.write(chunk)) await once(process.stdout, "drain");',
    '  process.stdout.write(at + "kj/a.c++:1: error: tail\\n");',
    '  process.stderr.write(at + "kj/b.c++:2: fatal: stderr\\n");',
    '})();',
  ].join('\n'), { mode: 0o700 });
  await assert.rejects(new CaseLogs(report, '1/2').run(cluster, 'busy', async () => {}), /error: tail/);
  const { services, gaps } = JSON.parse(readFileSync(report, 'utf8'));
  assert.equal(services['node-1'].lines, 65538);
  assert.deepEqual(services['node-1'].findings.map(f => f.kind).sort(), ['error', 'fatal']);
  assert.deepEqual(gaps, ['apiserver: docker compose logs exited with 7']);
});

test('shared project reads every service before diagnostics and excludes other windows', async t => {
  const report = join(scratch(t), 'report.jsonl');
  const events = [];
  let now = Date.now();
  t.mock.method(Date, 'now', () => now += 1000);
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
    const end = before ? before['node-1'].log.end + 10 : 10;
    events.push(end);
    return JSON.stringify(Object.fromEntries(this.nodes.map(node =>
      [node, { files: { log: { name: 'workerd.log', end } }, findings: [], gaps: [], requestFailures: 0 }])));
  });
  t.mock.method(Cluster.prototype, 'composeLines', async (args, read) => {
    assert.equal(args[0], 'logs');
    const since = args[args.indexOf('--since') + 1];
    const until = args[args.indexOf('--until') + 1];
    const old = new Date(Date.parse(since) - 1).toISOString();
    read(`${old} x:1: error: old`);
    read(`${since} [do-log] {"event":"task-failed"}`);
    read(`${until} x:1: error: late`);
    read(`${since} x:1: fatal: stderr`);
    read(`${since} [do-log] {"event":"object-operation-failed","step":"request"}`);
  });
  const cases = [['bad', async () => { events.push('bad'); throw new Error('original'); }],
    ['logged', async () => events.push('logged')]];
  assert.equal(await runSuite(cases, 'kernel', new AbortController().signal, { fourNodes: true },
    false, undefined, new CaseLogs(report, '10/10')), 2);
  assert.deepEqual(events.slice(0, -1), [10, 'bad', 20, ['bad', 'original'], 'logged', 30]);
  assert.equal(events.at(-1)[0], 'logged');
  assert.match(events.at(-1)[1], /apiserver: x:1: fatal: stderr/);
  const rows = readFileSync(report, 'utf8').trim().split('\n').map(JSON.parse);
  assert.deepEqual(rows.map(row => row.name), ['bad', 'logged']);
  assert.equal(rows[1].since, rows[0].until);
  for (const { shard, services, files, requestFailures, gaps } of rows) {
    assert.equal(shard, '10/10');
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
    composeLines(args) {
      if (args.at(-1) === 'apiserver') throw new Error('unavailable');
    },
  };
  let ran = false;
  await assert.rejects(new CaseLogs(report, '1/2').run(cluster, 'case', async () => { ran = true; }), /missing directory/);
  assert.ok(ran);
  const row = JSON.parse(readFileSync(report, 'utf8'));
  assert.deepEqual(row.gaps.sort(), ['apiserver: unavailable', 'directories: missing directory',
    'initial directories: missing directory']);
  assert.equal(row.services['node-1'].lines, 0);
});

test('lost node, API, runtime and cross-thread lines are gaps and only CI shards enforce them', async t => {
  const dir = scratch(t);
  const report = join(dir, 'report.jsonl');
  const file = join(dir, 'workerd.log');
  writeFileSync(file, '');
  const output = [];
  t.mock.method(console, 'log', message => output.push(message));
  const cluster = {
    nodes: ['node-1'],
    compose() { return 'node-1\napiserver'; },
    command(command, args) {
      const before = JSON.parse(args.at(-1));
      return JSON.stringify({ 'node-1': nodeLogs(dir, 'node-1', before?.['node-1']) });
    },
    composeLines(args, read) {
      const at = args[args.indexOf('--since') + 1];
      read(at + ' [log-dropped] {"count":1}');
      if (args.at(-1) === 'node-1') read(at + ' [do-log] {"event":"lines-dropped","lines":3}');
    },
  };
  const drop = () => appendFileSync(file, '[log-dropped] {"source":"workerd","count":2}\n');
  await assert.rejects(new CaseLogs(report, '1/2').run(cluster, 'gaps', drop), /Case logs failed/);
  const { gaps } = JSON.parse(readFileSync(report, 'utf8'));
  assert.deepEqual(gaps.map(gap => gap.split(':')[0]).sort(), ['apiserver', 'node-1', 'node-1', 'node-1/workerd.log']);
  for (const logs of [new CaseLogs(), new CaseLogs(report), new CaseLogs(undefined, '1/2')]) {
    output.length = 0;
    await logs.run(cluster, 'reported', () => {
      drop();
      appendFileSync(file, 'kj/a.c++:2: error: reported\n');
    });
    assert.match(output[0], /report only.*1 findings.*4 collection errors/);
    assert.ok(output.some(line => line.includes('error: reported')));
    assert.ok(output.some(line => line.includes('lines-dropped')));
  }
});

function row(name, findings, shard = '1/2') {
  return {
    shard, name, nodes: ['node-1'], gaps: [],
    services: { 'node-1': { findings }, apiserver: { findings: [] } },
    files: { 'node-1': { files: { log: { name: 'workerd.log', end: 0 } }, findings: [] } },
  };
}

const rule = { issue: 980, case: 'kill', max: 1, pattern: 'node kj/http.c++:123: error: peer gone' };
const hit = { source: 'node-1', line: 'kj/http.c++:123: error: peer gone stack: coworkerd@12ab' };

test('the health probe reset from #1026 fails even cases with known HTTP errors', () => {
  const line = 'kj/compat/http.c++:8677: error: unhandled exception in HTTP server; exception = ' +
    'kj/async-io-unix.c++:571: disconnected: ::read(fd, buffer, maxBytes): Connection reset by peer';
  assert.equal(failureKind(line), 'error');
  const logs = new CaseLogs();
  for (const name of new Set(['probe', ...logs.entries.map(entry => entry.case)])) {
    for (const source of ['node-1', 'apiserver']) {
      const report = row(name, []);
      report.services[source].findings.push({ source, kind: 'error', line });
      assert.throws(() => logs.check(report), { message: `Case logs failed for ${name}\n${source}: ${line}` });
    }
  }
});

// hold-socket-adopt prevents one adoption. The second hold delays an already accepted reply.
test('durable-threaded-retirement allows one exact restoration failure in the child log', () => {
  const name = 'durable-threaded-retirement';
  const line = "workerd/jsg/util.c++:323: error: e = (remote):0: overloaded: remote exception: the node could not restore the durable object's WebSockets";
  const finding = { source: 'node-1/workerd.log', kind: 'error', line };
  const report = row(name, []);
  report.files['node-1'].findings.push(finding);
  const logs = new CaseLogs();
  logs.check(report);
  assert.throws(() => logs.check(report), /#980 exceeds max 1/);
  assert.throws(() => new CaseLogs().check({ ...report, name: 'another-case' }), /Case logs failed/);
  assert.throws(() => new CaseLogs().check(row(name, [{ ...finding, source: 'node-1' }])), /Case logs failed/);
  finding.line += ' unexpectedly';
  assert.throws(() => new CaseLogs().check(report), /Case logs failed/);
});

test('exceptions require an exact case, source, severity and whole diagnostic', () => {
  const logs = new CaseLogs(null, null, [rule]);
  logs.check(row('kill', [hit]));
  for (const change of [{ source: 'apiserver' }, { source: 'node-1/workerd.log' },
    { line: hit.line.replace('error', 'fatal') }, { line: hit.line + ' another error' }]) {
    assert.throws(() => new CaseLogs(null, null, [rule]).check(row('kill', [{ ...hit, ...change }])), /Case logs failed/);
  }
  assert.throws(() => logs.check(row('killed', [hit])), /Case logs failed/);
  assert.throws(() => logs.check(row('kill', [{ source: 'node-1', line: '[do-log] {"event":"task-failed"}' }])),
    /task-failed/);
  for (const issue of [undefined, 0, -1, 1.5, '980']) {
    assert.throws(() => new CaseLogs(null, null, [{ ...rule, issue }]), /issue number/);
  }
  for (const max of [undefined, 0, -1, 1.5, '1']) {
    assert.throws(() => new CaseLogs(null, null, [{ ...rule, max }]), /invalid log maximum/);
  }
});

test('each case has its own maximum and must use its own exception', () => {
  const logs = new CaseLogs(null, null, [rule, { ...rule, case: 'restart', max: 2 }]);
  logs.check(row('restart', [hit, hit]));
  assert.throws(() => logs.finish(), /"case":"kill"/);
  assert.throws(() => logs.check(row('kill', [hit, hit])), /#980 exceeds max 1/);
  const task = { issue: 979, case: 'task', max: 4, pattern: 'node [do-log] {"event":"task-failed"}' };
  const repeated = Array(5).fill({ source: 'node-1', line: '[do-log] {"event":"task-failed"}' });
  const check = hits => new CaseLogs(null, null, [task]).check(row('task', hits));
  check(repeated.slice(0, 4));
  assert.throws(() => check(repeated), /#979 exceeds max 4/);
});

test('CI requires complete shards, matching exceptions and open issues', () => {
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
