import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Cluster } from '../tests/cluster/cluster.mjs';
import { main, runSuite } from '../tests/cluster/run.mjs';
import { mergeCensus } from '../tests/cluster/merge-census.mjs';
import { checkReports } from './release-evidence.mjs';

const identity = { arch: 'amd64', run: '1', commit: 'a'.repeat(40), candidate: 'b'.repeat(64) };
const list = (_, shard) => shard ? (shard === '1/2' ? ['a', 'b'] : ['c']) : ['a', 'b', 'c'];
const merge = (groups, exceptions) => mergeCensus(groups, exceptions, new Map([['object', ['store.md']]]));
const check = reports => checkReports(reports, identity, 2, '', list, merge);

function group(key, names, coverage = {}) {
  return { key, report: { ...identity, attempt: '1', shard: key.startsWith('syscalls-') ? undefined : key + '/2',
    complete: true, ms: 10, executed: names.length, passed: names.length, failed: 0,
    cases: names.map(name => ({ name, passed: true, ms: 1 })), coverage } };
}

function reports() {
  return [group('1', ['a', 'b'], { object: { node: ['a'] } }), group('2', ['c']),
    group('syscalls-observe', ['syscalls-observe']), group('syscalls-enforce', ['syscalls-enforce'])];
}

test('one case missing despite consistent counts', () => {
  const input = reports();
  input[0] = group('1', ['a']);
  assert.throws(() => check(input), /group 1 differs/);
});

test('one case twice despite the right total', () => {
  const input = reports();
  input[1] = group('2', ['a']);
  assert.throws(() => check(input), /duplicate case a/);
});

test('one group from another candidate, architecture, run or commit', () => {
  for (const field of Object.keys(identity)) {
    const input = reports();
    input[1].report[field] = 'other';
    assert.throws(() => check(input), new RegExp('wrong ' + field));
  }
});

test('requires both system call rounds and a passing bucket census from the regular groups', () => {
  const input = reports();
  assert.throws(() => check(input.slice(0, -1)), /missing group syscalls-enforce/);
  input[0].report.coverage = {};
  input[2].report.coverage = { object: { node: ['syscalls-observe'] } };
  assert.throws(() => check(input), /unwritten: object/);
  input[0].report.coverage = { object: { node: ['c'] } };
  assert.throws(() => check(input), /outside group 1/);
});

test('keeps a failed first attempt and replaces only that group on the same candidate', () => {
  const input = reports();
  const first = input[1].report;
  first.failed = 1;
  first.passed = 0;
  first.cases[0].passed = false;
  assert.throws(() => check(input), /failed group 2/);
  const retry = group('2', ['c']);
  retry.report.attempt = '2';
  const result = check([retry, ...input]);
  assert.equal(result.executed, 5);
  assert.deepEqual(result.runs.map(row => row.attempt), ['1', '2', '1', '1']);
  assert.equal(result.previous[0].failed, 1);
  assert.deepEqual(result.coverage.object.node, ['a']);
  assert.throws(() => check([...reports(), retry]), /cannot replace successful/);
  first.candidate = 'other';
  assert.throws(() => check([...input, retry]), /wrong candidate/);
});

test('the runner records actual verdicts, elapsed time and incomplete runs without parsing logs', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'release-test-'));
  const saved = process.env, code = process.exitCode;
  const file = join(directory, 'report.json'), summary = join(directory, 'summary');
  process.env = { ...saved, COWORKERD_CLUSTER_REPORT_FILE: file, GITHUB_STEP_SUMMARY: summary };
  t.after(() => {
    process.env = saved;
    process.exitCode = code;
    rmSync(directory, { recursive: true, force: true });
  });
  for (const method of ['start', 'reportMemory', 'diagnostics']) t.mock.method(Cluster.prototype, method, async () => {});
  t.mock.method(console, 'log', () => {});
  t.mock.method(console, 'error', () => {});
  const args = ['kernel', 'syscalls-observe'];
  await main(args, async (selected, kernel, signal, options, fresh, census, results) =>
    runSuite([['first', async () => {}], ['second', async () => { throw Error('failed'); }]],
      kernel, signal, options, fresh, undefined, results));
  const report = JSON.parse(readFileSync(file));
  assert.deepEqual(report.cases.map(row => [row.name, row.passed]), [['first', true], ['second', false]]);
  assert.ok(report.cases.every(row => row.ms >= 0));
  assert.match(readFileSync(summary, 'utf8'), /2 executed, 1 passed, 1 failed/);
  await assert.rejects(main(args, async () => { throw Error('setup'); }), /setup/);
  const partial = JSON.parse(readFileSync(file));
  assert.equal(partial.complete, false);
  assert.equal(partial.executed, 0);
});
