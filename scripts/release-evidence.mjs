// Validate one architecture at a time, against the candidate still on disk in the tested job.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { mergeCensus } from '../tests/cluster/merge-census.mjs';

const system = ['syscalls-observe', 'syscalls-enforce'];

function list(...args) {
  return execFileSync(process.execPath, ['tests/cluster/run.mjs', '--list', ...args], { encoding: 'utf8' })
    .trim().split('\n');
}

function elapsed(ms) {
  assert.ok(Number.isFinite(ms) && ms >= 0, 'missing or invalid duration');
}

function readReports(directory, arch) {
  const reports = [];
  for (const entry of readdirSync(directory)) {
    const match = /^release-report-(amd64|arm64)-(syscalls|[1-9]\d*)-([1-9]\d*)$/.exec(entry);
    assert.ok(match && match[1] === arch, `unexpected report directory ${entry}`);
    const [, , group, attempt] = match;
    const path = join(directory, entry);
    const keys = group === 'syscalls' ? system : [group];
    assert.deepEqual(readdirSync(path).sort(), keys.map(key => key + '.json').sort(), entry);
    for (const key of keys) {
      const report = JSON.parse(readFileSync(join(path, key + '.json'), 'utf8'));
      assert.equal(report.attempt, attempt, `${entry} attempt`);
      reports.push({ key, report });
    }
  }
  return reports;
}

export function checkReports(input, identity, count, exceptions, names = list, merge = mergeCensus) {
  const expected = names();
  assert.ok(expected.length && expected.every(Boolean) && new Set(expected).size === expected.length,
    'empty or duplicate case in --list');
  const groups = Array.from({ length: count }, (_, i) => String(i + 1));
  const selected = new Map();
  const previous = [];
  for (const { key, report } of input.sort((a, b) => Number(a.report.attempt) - Number(b.report.attempt))) {
    assert.ok(groups.includes(key) || system.includes(key), `unknown group ${key}`);
    for (const [field, value] of Object.entries(identity)) {
      assert.equal(report[field], value, `${key} wrong ${field}`);
    }
    assert.equal(report.shard, system.includes(key) ? undefined : `${key}/${count}`, `${key} wrong shard`);
    assert.match(report.attempt, /^[1-9]\d*$/);
    assert.equal(typeof report.complete, 'boolean');
    elapsed(report.ms);
    const passed = report.cases.filter(row => row.passed).length;
    assert.equal(report.executed, report.cases.length, `${key} executed`);
    assert.equal(report.passed, passed, `${key} passed`);
    assert.equal(report.failed, report.executed - passed, `${key} failed`);
    for (const row of report.cases) {
      assert.equal(typeof row.passed, 'boolean');
      elapsed(row.ms);
    }

    const old = selected.get(key);
    if (old) {
      assert.ok(Number(old.attempt) < Number(report.attempt), `duplicate attempt for ${key}`);
      assert.ok(!old.complete || old.failed > 0, `cannot replace successful group ${key}`);
      previous.push({ key, ...old });
    }
    selected.set(key, report);
  }

  const runs = [];
  const seen = new Set();
  for (const key of [...groups, ...system]) {
    const report = selected.get(key);
    assert.ok(report, `missing group ${key}`);
    assert.ok(report.complete && report.failed === 0, `incomplete or failed group ${key}`);
    const actual = report.cases.map(row => row.name);
    for (const name of actual) {
      assert.ok(!seen.has(name), `duplicate case ${name}`);
      seen.add(name);
    }
    const wanted = system.includes(key) ? [key] : names('--shard', report.shard);
    assert.deepEqual(actual, wanted, `group ${key} differs from its list`);
    for (const writers of Object.values(report.coverage)) {
      for (const cases of Object.values(writers)) {
        for (const name of cases) assert.ok(actual.includes(name), `bucket write outside group ${key}: ${name}`);
      }
    }
    runs.push({ key, ...report });
  }
  assert.deepEqual([...seen].sort(), [...expected, ...system].sort(), 'expected every --list case and both system calls');
  // Only the regular groups may satisfy the same bucket gate as CI.
  const coverage = merge(groups.map(group => selected.get(group)), exceptions);
  return { ...identity, executed: seen.size, runs, previous, coverage };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [assets, reports, output] = process.argv.slice(2);
  const { ARCH: arch, GITHUB_RUN_ID: run, GITHUB_SHA: commit, CLUSTER_GROUPS, VERSION } = process.env;
  const sums = readFileSync(join(assets, 'SHA256SUMS'), 'utf8');
  const name = `coworkerd-${VERSION}-linux-${arch}`;
  // sha256sum --check verified the bytes. Also require every input to be covered by the digest.
  assert.deepEqual(sums.trimEnd().split('\n').map(line => {
    assert.match(line, /^[0-9a-f]{64}  [^/]+$/);
    return line.slice(66);
  }).sort(), [name + '.json', name + '.tar.gz', name + '-image.tar.gz', 'cluster-fixtures.tar'].sort());
  const candidate = createHash('sha256').update(sums).digest('hex');
  const result = checkReports(readReports(reports, arch), { arch, run, commit, candidate }, Number(CLUSTER_GROUPS),
    readFileSync(new URL('../tests/cluster/bucket-exceptions.txt', import.meta.url), 'utf8'));
  writeFileSync(output, JSON.stringify(result, null, 2) + '\n');
  const summary = [`### ${arch} candidate \`${candidate}\`\n`, '| Group | Attempt | Executed | Passed | Failed | Seconds |',
    '|---|---:|---:|---:|---:|---:|'];
  for (const row of result.runs) {
    summary.push(`| ${row.key} | ${row.attempt} | ${row.executed} | ${row.passed} | ${row.failed} | ${(row.ms / 1000).toFixed(1)} |`);
  }
  summary.push(`\n${result.executed} cases passed exactly once, including both system call rounds. Bucket census passed.\n`);
  appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary.join('\n'));
}
