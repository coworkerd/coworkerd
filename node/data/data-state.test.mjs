import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

// Parse the C++ formatter's output independently, including the highest
// format 2 term. The tool gets only the saved response.
const samples = Object.fromEntries(execFileSync(process.argv[2], { encoding: "utf8" }).trim().split("\n").map(line => {
  const i = line.indexOf(" ");
  return [line.slice(0, i), JSON.parse(line.slice(i + 1))];
}));
const a = "a".repeat(64), b = "b".repeat(64);
const position = { namespaceId: a, shard: 3, openTerm: "4294967293" };
const script = fileURLToPath(new URL("./inspect-state.mjs", import.meta.url));
function inspect(data, ...args) {
  return spawnSync(process.execPath, [script, ...args], {
    input: JSON.stringify({ durableLog: { data } }), encoding: "utf8",
  });
}
function output(data, ...args) {
  const result = inspect(data, ...args);
  assert.equal(result.status, 0, result.stderr);
  return result.stdout.trim();
}

test("idle inspection preserves the sampled fence and shows an incomplete increase", () => {
  const first = { ...position, recordedPartners: 0, defaultPartners: 3, localFlushAlone: true, blocker: "eligibility" };
  assert.deepEqual(samples.idle.shortfalls, [first]);
  assert.deepEqual(samples.failed.shortfalls, [{ ...first, localFlushAlone: false, blocker: "uploadFailed" }]);
  assert.deepEqual(samples.partial.shortfalls, [{
    ...first, openTerm: "4294967294", recordedPartners: 1, localFlushAlone: false,
  }]);
  assert.deepEqual(samples.full.shortfalls, []);
  assert.match(output(samples.idle), /partners 0\/3 default  local flush alone yes  no eligible increase/);
  assert.match(output(samples.failed), /local flush alone no  old term upload failed\nPending write accounting unavailable/);
});

test("the largest live small-log tail names one database even on a tie", () => {
  const database = `do/${a}/objects/0000000000000403${"f".repeat(48)}/00000007/`;
  assert.deepEqual(samples.pending.maxSmallLogs, { count: 1024, database });
  assert.deepEqual(samples.full.maxSmallLogs, { count: 0, database: null });
  assert.equal(samples.failed.maxSmallLogs, null);
});

test("only matching pending histories count, including a facet with no shrink", () => {
  assert.deepEqual(samples.pending.pending, [
    { ...position, databases: "2", heldBytes: "8192" },
    { ...position, namespaceId: b, databases: "1", heldBytes: "12288" },
  ]);
  assert.deepEqual(samples.replaced.pending, []);
  assert.deepEqual(samples.newerLog.pending, []);
  assert.deepEqual(samples.currentLog.pending, [{
    ...position, openTerm: "4294967294", databases: "1", heldBytes: "0",
  }]);
  assert.match(output(samples.pending, "--namespace", a), /databases awaiting confirmation 2  bytes held after shrink 8192$/);
  assert.match(output(samples.replaced), /^No matching/);
});

test("filters keep exact terms and distinguish missing holders from a pending create", () => {
  const state = samples.mixed;
  assert.equal(output(state, "--namespace", a, "--shard", "3"),
      `${a} shard 3  open term ${position.openTerm}  partners 0/2 default  local flush alone no  opening the next term`);
  assert.match(output(state, "--namespace", b),
      /candidate 4294967295 after open term 4294967293  answers 1\/2  missing holders two, three$/);
  assert.equal(output(samples.unavailable, "--shard", "4"),
      `Pending write accounting unavailable\n${a} shard 4  candidate 9 after open term 8  answers 1/1  awaiting creation`);
  assert.equal(output(state, "--shard", "4"), `${a} shard 4  candidate 9 after open term 8  answers 1/1  awaiting creation`);
  const retired = { ...state.waiting[1], receivedAnswers: 0, requiredAnswers: 0, missingPartners: [] };
  assert.equal(output({ ...state, waiting: [retired] }, "--shard", "4"),
      `${a} shard 4  candidate 9 after open term 8  answers 0/0  awaiting creation`);
});

test("missing state, non-string terms and invalid filters cannot produce a clean report", () => {
  const bad = structuredClone(samples.idle);
  bad.shortfalls[0].openTerm = Number(position.openTerm);
  for (const result of [inspect(undefined), inspect(bad), inspect(samples.idle, "--shard", "1024")]) {
    assert.equal(result.status, 1);
    assert.equal(result.stdout, "");
  }
});

test("each pending database contributes one maximum above its confirmed prefix", () => {
  for (const [name, databases, heldBytes] of [
    ["both", "2", "24576"], ["partialAnswer", "2", "16384"], ["oneLeft", "1", "8192"],
  ]) assert.deepEqual(samples[name].pending, [{ ...position, databases, heldBytes }]);
  assert.deepEqual(samples.settled.pending, []);
});

test("a fenced selection can be stale even with an eligible replacement", () => {
  const prefix = `${a} shard 3  open term ${position.openTerm}  partners 0/3 default  local flush alone no  `;
  for (const [sample, reason] of [
    ["checking", "checking the partner set"],
    ["membership", "recheck membership and partner connections"],
    ["policy", "confirmation policy prevents the change"],
    ["uploading", "draining and uploading the old term"],
    ["reselect", "old term fenced, waiting for a fresh partner selection"],
  ]) assert.equal(output(samples[sample]), prefix + reason);
});

test("a filter cannot hide an impossible saved row", () => {
  for (const invalid of [
    { shard: 1024 }, { candidateTerm: "1", lastOpenTerm: "2" }, { lastOpenTerm: "0" },
    { missingPartners: [".."] }, { missingPartners: ["x", "x"] },
    { requiredAnswers: 0, receivedAnswers: 0 }, { requiredAnswers: 0, missingPartners: [] },
  ]) {
    const state = structuredClone(samples.mixed);
    Object.assign(state.waiting[0], invalid);
    const result = inspect(state, "--shard", "0");
    assert.equal(result.status, 1);
    assert.equal(result.stdout, "");
  }
});

test("damage and exhaustion identify shards even across namespaces", () => {
  assert.deepEqual(samples.problems.damaged, [{ namespaceId: a, shard: 3 }, { namespaceId: a, shard: 4 }]);
  assert.deepEqual(samples.problems.exhausted, [{ namespaceId: b, shard: 3 }]);
  assert.equal(output(samples.problems, "--shard", "3"),
      `${a} shard 3  damaged ownership chain\n${b} shard 3  term numbers exhausted`);
  assert.equal(inspect({ ...samples.problems, damaged: [{ namespaceId: a, shard: -1 }] }).status, 1);
});
