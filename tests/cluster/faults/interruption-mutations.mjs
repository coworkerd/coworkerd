// Manual mutation check. Run each change alone in a temporary directory.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const mutations = [
  ["late-reply", "} else if (start < stop) {", "} else if (false) {"],
  ["failed-probe", "if (error != null)", "if (false)"],
  ["first-completion", "completions[0] ?? null", "completions.at(-1) ?? null"],
  ["completion-order", "completions.sort((a, b) => a - b);", ""],
  ["later-failures", "p.start >= first", "p.end >= first"],
  ["later-interval", "completions[i] - completions[i - 1]", "completions[i] - completions[0]"],
  ["later-missing", "let longestIntervalMs = null", "let longestIntervalMs = 0"],
  ["later-unavailable", "afterFirst: first == null", "afterFirst: false"],
  ["last-completion", "end > last)", "end < last)"],
  ["before-open", "&& start >= ready", "&& end >= ready"],
  ["first-after-stop", "firstAfterStop = end", "firstAfterStop = start"],
  ["missing-zero", "gapMs: interval(last, first)", "gapMs: interval(last, first) ?? 0"],
  ["cadence", "start - sent[i]", "start - sent[0]"],
  ["uint64-term", "BigInt(value)", "BigInt(Number(value))"],
  ["wrong-owner", "assert.notEqual(winner.nodeId, before.nodeId", "assert.ok(true"],
  ["proposal", "e.type === 'open' && epoch(e.epoch)", "e.type !== 'release' && e.epoch && epoch(e.epoch)"],
  ["term-void", "term.start === 'open'", "true"],
  ["wrong-shard", "assert.equal(term.shard, before.shard);", ""],
  ["wrong-namespace", "assert.equal(term.namespaceId, before.namespaceId);", ""],
  ["startup", "startupMs: interval(launch,", "startupMs: interval(exit,"],
  ["wrong-restart", "assert.equal(winner.nodeId, before.nodeId,", "assert.ok(true,"],
  ["same-instance", "assert.notEqual(winner.instance, before.instance,", "assert.ok(true,"],
  ["restart-released", "assert.equal(release, null, 'restart released the shard');", ""],
  ["unplanned-release", "assert.equal(release, null, 'unexpected release on loss');", ""],
  ["skip-release", "assert.notEqual(release, null, 'missing maintenance release');", ""],
  ["skip-detection", "exit != null && lost != null", "exit != null"],
  ["release-time", "interval(stop, release)", "interval(release, ready)"],
  ["members", "detectionMs: interval(exit, lost)", "detectionMs: interval(stop, lost)"],
  ["answers", "find('answers-ready')?.at", "ready"],
  ["uploads", "e.type === 'partner-upload'", "false"],
  ["waiting", "winner ? null : until - stop", "0"],
  ["one-copy", "ongoing: true", "ongoing: false"],
  ["second-copy", "ms: interval(singleSince, term.at)", "ms: interval(singleSince, until)"],
  ["storage-bytes", "storageBytes: sumBytes(ordered.filter(e => e.type === 'read'))", "storageBytes: 86"],
  ["read-range", "bytes += read.bytes;", "bytes = read.bytes;"],
  ["overlap", "Math.max(through, read.start)", "read.start"],
  ["wrong-attempt", "e.attempt === serve.attempt && ", ""],
  ["demand", "demandMs: interval(ready, open.at)", "demandMs: 0"],
  ["open-cost", "openMs: interval(open.at, serve.at)", "openMs: 0"],
  ["full-download", "allBytes < serve.imageBytes", "allBytes <= serve.imageBytes"],
  ["bucket-reuse", "serve.source === 'local' && ", ""],
  ["local-verification", "verified?.ok === true && ", ""],
  ["boot", "verified.sameBoot === true &&", ""],
  ["unconfirmed", "kind === 'write' && p.confirmed !== true", "false"],
  ["readback", "assert.equal(run.readback[lane][p.id], p.expected, 'lost confirmed write');", ""],
  ["wrong-read", "assert.equal(p.returned, p.expected, 'incorrect value');", ""],
  ["control-change", "assert.equal(run.controlAfter[field], run.control[field], 'control changed ' + field);", ""],
  ["zero-summary", "values.filter(value => value != null)", "values.map(value => value ?? 0)"],
  ["median", "Math.ceil(sorted.length / 2) - 1", "0"],
  ["worst", "sorted.at(-1)", "sorted.at(0)"],
  ["counter", "missing: values.length - sorted.length", "missing: 0"],
  ["term-envelope", "interval(create.at, ready)", "interval(stop, ready)"],
  ["answer-count", "before.confirmations + 1", "before.confirmations"],
  ["wait-snapshot", "e.candidateTerm === winner.epoch", "false"],
  ["first-use", "p.first && p.start >= stop", "p.start >= stop"],
  ["first-old", "!prior.has(p.incarnation)", "true"],
  ["first-late", "p.first && p.start >= stop", "p.first"],
  ["first-write", "p.kind === 'read' || p.confirmed === true", "true"],
  ["first-predecessor", "assert.deepEqual(create.previous,", "assert.deepEqual({ epoch: before.epoch, nodeId: before.nodeId, nodeEpoch: before.nodeEpoch },"],
  ["first-store", "interval(earliest, first.end)", "interval(ready, first.end)"],
  ["first-reply", "openToReplyMs: interval(ready,", "openToReplyMs: interval(stop,"],
  ["first-bytes", "e.node === winner.nodeId &&", "true &&"],
  ["first-list", "!e.list && e.key", "e.key"],
  ["first-cutoff", "e.at <= first.end", "true"],
  ["first-source", "source: data.length ?", "source: false ?"],
  ["first-reuse", "reuseProved: false", "reuseProved: true"],
  ["return-directory", "stopped.identity === directory.identity", "true"],
  ["return-mark", "!find('restarting')", "true"],
  ["return-release", "release == null && !find", "true && !find"],
  ["return-daemon", "process.instance !== before.instance", "true"],
  ["return-epoch", "assert.equal(epoch(process.nodeEpoch), epoch(before.nodeEpoch) + 1n);", ""],
  ["return-winner", "assert.equal(winner.nodeId, process.nodeId,", "assert.ok(true,"],
  ["return-member", "assert.equal(winner.nodeEpoch, process.nodeEpoch);", ""],
  ["return-instance", "assert.equal(winner.instance, process.instance);", ""],
  ["return-reason", "assert.equal(winner.reason, 'restart');", ""],
  ["return-observation", "interval(launch, previous('membership-returned'))", "interval(exit, previous('membership-returned'))"],
  ["legacy-marker", "release?.markerWritten && ", "release && "],
  ["legacy-term", "release.epoch === before.epoch &&", ""],
  ["legacy-issuer", "release.nodeId === before.nodeId &&", ""],
  ["legacy-shard", "release.shard === before.shard &&", ""],
  ["legacy-namespace", "release.namespaceId === before.namespaceId.slice(0, 12)", "true"],
  ["legacy-holder", "acquired.nodeId === next.nodeId &&", ""],
  ["legacy-holder-instance", "acquired.nodeEpoch === next.instance &&", ""],
  ["legacy-holder-term", "acquired.epoch === next.epoch", "true"],
  ["legacy-predecessor", "acquired.previous?.nodeId === before.nodeId &&", ""],
  ["legacy-predecessor-instance", "acquired.previous.nodeEpoch === before.instance &&", ""],
  ["legacy-predecessor-term", "acquired.previous.epoch === before.epoch &&", ""],
  ["legacy-released", "acquired.previous.released === (mode !== 'takeover')", "true"],
  ["legacy-control", "if (legacy) assert.equal(run.controlAfter.epoch, run.control.epoch, 'control changed epoch');", ""],
  ["legacy-missing", "next ? null : until - stop", "0"],
  ["legacy-ready", "ready: next?.at ?? null", "ready: exit.at"],
  ["legacy-loss", "if (mode === 'takeover') assert.ok(lost && lost.nodeId === before.nodeId, 'no membership loss');", ""],
  ["legacy-detection", "detectionMs: interval(exit.at, lost?.at)", "detectionMs: interval(stop, lost?.at)"],
  ["legacy-release-operation", "release?.elapsedMs ?? null", "null"],
  ["legacy-startup", "interval(launch?.at, started?.at)", "null"],
];

const source = await readFile(new URL('./interruption.mjs', import.meta.url), 'utf8');
const tests = await readFile(new URL('./interruption.test.mjs', import.meta.url), 'utf8');
const directory = await mkdtemp(join(tmpdir(), 'interruption-mutations-'));
try {
  // The remaining tests use the HTTP fixture or the checkout's kernel pin.
  const boundary = tests.indexOf("test('real HTTP probes");
  assert.ok(boundary > 0);
  await writeFile(join(directory, 'interruption.test.mjs'), tests.slice(0, boundary));
  for (const [rule, from, to] of [['control'], ...mutations]) {
    if (from) assert.equal(source.split(from).length, 2, rule + ' must change exactly one site');
    await writeFile(join(directory, 'interruption.mjs'), from ? source.replace(from, to) : source);
    const run = spawnSync(process.execPath, ['--test', '--test-reporter=tap', 'interruption.test.mjs'],
      { cwd: directory, encoding: 'utf8', timeout: 30000 });
    const output = run.stdout + run.stderr;
    assert.equal(run.status, from ? 1 : 0, rule + '\n' + output);
    if (from) {
      assert.match(output, /ERR_ASSERTION/, rule);
      assert.doesNotMatch(output, /SyntaxError|TypeError|ReferenceError|ERR_MODULE_NOT_FOUND/, rule);
    }
    console.log(rule, from ? 'detected' : 'passed');
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
