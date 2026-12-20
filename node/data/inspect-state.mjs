// Read one authenticated /__coworkerd/state response. All filtering is local.
import { parseArgs } from "node:util";

const blockers = new Map([
  ["checking", "checking the partner set"],
  ["membership", "recheck membership and partner connections"],
  ["reselect", "old term fenced, waiting for a fresh partner selection"],
  ["eligibility", "no eligible increase"],
  ["policy", "confirmation policy prevents the change"],
  ["uploading", "draining and uploading the old term"],
  ["uploadFailed", "old term upload failed"],
  ["opening", "opening the next term"],
]);

function check(ok) {
  if (!ok) throw new Error("Invalid or missing durableLog.data in node state");
}

const namespace = value => typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
const count = value => Number.isInteger(value) && value >= 0 && value <= 0xffffffff;
const decimal = value => typeof value === "string" && /^(0|[1-9][0-9]{0,19})$/.test(value)
    && BigInt(value) <= 0xffffffffffffffffn;

const shard = value => count(value) && value < 1024;
const holder = id => typeof id === "string" && /^[a-zA-Z0-9._-]{1,255}$/.test(id) && id !== "." && id !== "..";

function describe(data, filter) {
  check(Array.isArray(data?.shortfalls) && Array.isArray(data.waiting) &&
      (data.pending === null || Array.isArray(data.pending)));
  const lines = [];
  function row(item, text) {
    check(namespace(item.namespaceId) && shard(item.shard));
    if (filter.namespace !== undefined && filter.namespace !== item.namespaceId) return;
    if (filter.shard !== undefined && filter.shard !== String(item.shard)) return;
    lines.push(`${item.namespaceId} shard ${item.shard}  ${text}`);
  }
  function position(item) {
    check(count(item.generation) && item.generation > 0 && decimal(item.openTerm) && item.openTerm !== "0");
    return `generation ${item.generation} open term ${item.openTerm}`;
  }
  for (const kind of ["damaged", "exhausted"]) {
    if (data[kind] === undefined) continue;
    check(Array.isArray(data[kind]));
    for (const item of data[kind]) row(item, kind === "damaged" ? "damaged ownership chain" : "term numbers exhausted");
  }
  for (const gap of data.shortfalls) {
    check(count(gap.recordedPartners) && count(gap.defaultPartners) && gap.recordedPartners < gap.defaultPartners &&
        typeof gap.localFlushAlone === "boolean" && blockers.has(gap.blocker));
    row(gap, `${position(gap)}  partners ${gap.recordedPartners}/${gap.defaultPartners} default` +
        `  local flush alone ${gap.localFlushAlone ? "yes" : "no"}  ${blockers.get(gap.blocker)}`);
  }
  if (data.pending === null) lines.push("Pending write accounting unavailable");
  for (const debt of data.pending ?? []) {
    check(decimal(debt.databases) && debt.databases !== "0" && decimal(debt.heldBytes));
    row(debt, `${position(debt)}  databases awaiting confirmation ${debt.databases}` +
        `  bytes held after shrink ${debt.heldBytes}`);
  }
  for (const wait of data.waiting) {
    check(decimal(wait.candidateTerm) && decimal(wait.lastOpenTerm) && wait.lastOpenTerm !== "0" &&
        BigInt(wait.candidateTerm) > BigInt(wait.lastOpenTerm) && count(wait.receivedAnswers) &&
        count(wait.requiredAnswers) && Array.isArray(wait.missingPartners) &&
        wait.missingPartners.every(holder) && new Set(wait.missingPartners).size === wait.missingPartners.length);
    // Once all partners retire no answer is required or supplied.
    if (wait.requiredAnswers === 0) check(wait.receivedAnswers === 0 && !wait.missingPartners.length);
    const ready = wait.receivedAnswers >= wait.requiredAnswers;
    check(ready || wait.missingPartners.length > 0);
    row(wait, `candidate ${wait.candidateTerm} after open term ${wait.lastOpenTerm}` +
        `  answers ${wait.receivedAnswers}/${wait.requiredAnswers}  ` +
        (ready ? "awaiting creation" : `missing holders ${wait.missingPartners.join(", ")}`));
  }
  return lines.length ? lines.join("\n") : "No matching shard issues reported by this node";
}

try {
  const { values } = parseArgs({ options: { namespace: { type: "string" }, shard: { type: "string" } } });
  if ((values.namespace !== undefined && !namespace(values.namespace)) ||
      (values.shard !== undefined && (!/^(0|[1-9][0-9]{0,3})$/.test(values.shard) || !shard(Number(values.shard)))))
    throw new Error("Usage: node node/data/inspect-state.mjs [--namespace ID] [--shard 0..1023] < state.json");
  let input = "";
  for await (const chunk of process.stdin.setEncoding("utf8")) input += chunk;
  let state;
  try { state = JSON.parse(input); } catch { throw new Error("Expected one node state JSON object on stdin"); }
  console.log(describe(state?.durableLog?.data, values));
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
