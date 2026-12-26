import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import test from 'node:test';
// Both the document-only job and CTest run this entry point.
import '../tests/tenant-operations.test.mjs';

const read = (path) => readFileSync(new URL(path, import.meta.url), 'utf8');
// main.c++ is one text in several files: each of its parts (serving/*.h) stands at the place of its first include.
const parts = new Set();
const join = (path) => read(path).replace(/^#include "(serving\/[^"]+)"$/gm,
  (_, part) => parts.has(part) ? '' : (parts.add(part), join(`./${part}`)));
const node = join('./main.c++');
assert.deepEqual([...parts].sort(), readdirSync(new URL('./serving/', import.meta.url))
  .filter((file) => file.endsWith('.h')).map((file) => `serving/${file}`).sort(), 'main.c++ does not include all its parts');
assert.ok(parts.size > 0, 'main.c++ includes none of its parts');
const assets = read('./asset-layer.h');
const placement = read('./placement-contract.h');
const guide = read('../docs/guide/errors.md');

function section(source, start, end) {
  const a = source.indexOf(start);
  const b = source.indexOf(end, a + start.length);
  assert.ok(a >= 0 && b > a, `Missing contract section: ${start} / ${end}`);
  return source.slice(a, b);
}

function evidence(source, pattern) {
  const result = source.match(pattern);
  assert.ok(result, `Public error source shape changed: ${pattern}`);
  return result;
}

function table(text) {
  const rows = new Map();
  for (const line of text.split('\n').filter((line) => /^\| \d{3} \|/.test(line))) {
    const [status, codes, meaning, executed, action] = line.slice(2, -2).split(' | ');
    for (const [, code] of codes.matchAll(/`([A-Z][A-Z_]+)`/g)) {
      const key = `${status}:${code}`;
      assert.ok(!rows.has(key), `Duplicate row: ${key}`);
      rows.set(key, { meaning, executed, action });
    }
  }
  assert.ok(rows.size > 0, 'No Worker HTTP error rows parsed');
  return rows;
}

// Inventories the node-owned Worker HTTP responses and Binding refusals in the
// first table. DO stub replies, management endpoints and raw WebSocket closes
// are separate protocols. These checks read the producers; no status/code list
// is copied from the guide. Keep the producer boundaries explicit so a change
// to a helper or to a branch fails visibly instead of dropping its rows.
function workerResponses() {
  const expected = new Map();
  const add = (status, code, executed = 'Not executed', flags = {}) => {
    const key = `${status}:${code}`;
    assert.ok(!expected.has(key) || expected.get(key).executed === executed,
      `Conflicting execution semantics for ${key}`);
    expected.set(key, { executed, ...flags });
  };
  const [, defaultStatus] = evidence(node, /InvocationRejection refusal\(std::string code, std::string reason, uint status = (\d{3})/);
  const generic = [
    section(node, 'class ServerCore final', node.includes('std::optional<std::string> confirmPreparation') ? 'std::optional<std::string> confirmPreparation' : 'std::optional<std::string> confirmCapacityRejection'),
    // The same producers whose bodies stand after the class: admission, and execution up to the capacity rejection.
    section(node, 'ServerCore::catalogClass(', 'ServerCore::confirmCapacityRejection('),
    section(node, 'class PeerForwarder final', 'class PeerBootstrap final'),
    section(node, 'class PeerBootstrap final', 'class PeerRpcService final'),
    section(node, 'class GatewayService final', '\n};'),
  ].join('\n');
  // Refusals with literal codes. The only DO branch in these shared producer
  // sections is separated by its DO_ prefix; its HTTP table is independent.
  for (const [, code, tail] of generic.matchAll(/\b(?:refusal|rejected)\("([A-Z_]+)",([^;]+);/gs)) {
    if (code.startsWith('DO_') || code === 'LOAD_FAILED') continue;
    const status = tail.match(/,\s*(\d{3})(?:\s*[,);}]|$)/g)?.at(-1)?.match(/\d{3}/)[0] ?? defaultStatus;
    add(status, code, code === 'RESULT_UNCERTAIN' ? 'Result uncertain' : 'Not executed');
  }
  const [, quarantine, unavailable, processStatus] = evidence(generic,
    /\brefusal\(error\.quarantine \? "([A-Z_]+)" : "([A-Z_]+)",[\s\S]*?, (\d{3}), root\);/);
  for (const code of [quarantine, unavailable]) add(processStatus, code);

  const [, cpuFull, saturationStatus] = evidence(generic,
    /refusal\(coworkerd::(\w+), "node CPU full", (\d{3}), root\)/);
  const [, saturationCode] = evidence(placement, new RegExp(`const char\\* ${cpuFull} = "([A-Z_]+)"`));
  add(saturationStatus, saturationCode);

  const [, missing, brokenRoute, brokenWorker] = evidence(generic,
    /std::string code = missing \? "([A-Z_]+)" : selected\.kind == Kind::ROUTE_INVALID \? "([A-Z_]+)" : "([A-Z_]+)"/);
  const [, missingStatus, invalidStatus] = evidence(generic, /refusal\(code, reason, missing \? (\d{3}) : (\d{3})/);
  add(missingStatus, missing);
  for (const code of [brokenRoute, brokenWorker]) add(invalidStatus, code);

  const dispatch = section(node, 'class AdmissionHttpService final', 'struct RemoteInvocationData');
  // Ordinary ingress outcomes now return through the owner-local publisher;
  // other adapters still report directly. Check both branches pass the same
  // status/code through unchanged before reading the response producer below.
  const reporter = section(dispatch, '  void report(uint status, const std::string& code)',
    '  kj::Promise<void> refuseBeforeDispatch');
  evidence(reporter, /if \(httpEvents\.outcome\) httpEvents\.outcome\(status, code\.c_str\(\)\);\s*else slot->report\(status, code\);/);
  let uncertain;
  const limitSection = section(dispatch, 'std::string limitCode() const', 'kj::Own<kj::HttpService> inner');
  const limits = [...limitSection.matchAll(/process->([a-zA-Z]+)\(\)\) return "([A-Z_]+)";/g)];
  assert.ok(limits.length >= 2, 'CPU and memory limit producers');
  const classification = section(node, 'ExecutionFailureResponse executionFailureResponse(',
    'std::string rejectionJson(');
  const [, unsupported, specialStatus, normalStatus] = evidence(classification,
    /return \{code == "([A-Z_]+)" \? (\d{3})u : (\d{3})u,/);
  const [, reportedUncertain] = evidence(classification, /if \(code\.empty\(\)\) code = "([A-Z_]+)";/);
  uncertain = reportedUncertain;
  // Both execution adapters must use the same producer and preserve its result.
  evidence(dispatch, /executionFailureResponse\(limitCode\(\), platformCode, failure,\s*slot->threadedSql, slot->outboundPolicy\)/);
  evidence(dispatch, /report\(result\.status, result\.code\);/);
  const local = section(node, 'class LocalIngressExecutionPolicy final', '\n};');
  evidence(local, /executionFailureResponse\(std::move\(code\), rpcFailureCode\(error\), value\.detail,\s*slot->threadedSql, slot->outboundPolicy\)/);
  evidence(local, /slot->report\(result\.status, result\.code\);/);
  add(specialStatus, unsupported, 'Partly executed');
  add(normalStatus, uncertain, 'Result uncertain');
  for (const [, method, code] of limits) {
    add(normalStatus, code, method === 'processMemoryPressure' ? 'Result uncertain' : 'Partly executed');
  }

  const [, budget, expired, outOfOrder] = evidence(node,
    /server\.refusal\(budget \? "([A-Z_]+)" :\s*expired \? "([A-Z_]+)" : "([A-Z_]+)", detail, status\)/);
  const [, budgetStatus, expiredStatus] = evidence(node,
    /const uint status = budget \? (\d{3}) : expired \? (\d{3}) : (\d{3});/);
  add(budgetStatus, budget);
  const [, hopCode, hopStatus] = evidence(node, /server\.refusal\("(BINDING_HOP_LIMIT)", detail, (\d{3})\)/);
  add(hopStatus, hopCode);
  add(expiredStatus, expired);
  // The ordering refusal is only reachable in the intentionally incorrect
  // lease counterexample. Check that guard before excluding it from the table.
  assert.equal(outOfOrder, 'BINDING_ARRIVAL_OUT_OF_ORDER');
  const orderCheck = section(node, '  if (leaseConfig.naive()) {\n    auto orderKey', '  debitBinding(budget');
  evidence(orderCheck, /if \(orderSequence != expected\)[\s\S]*lastRejection = "Binding arrival out of order:/);
  for (const [, status, code] of node.matchAll(/sendText\(response, (\d{3}), "[^"]+",\s*rejectionJson\("([A-Z_]+)"/g)) {
    add(status, code, code === uncertain ? 'Result uncertain' : 'Not executed');
  }

  // Both asset failures prepare the same reply before the accepting loop sends it.
  const prepare = section(assets, 'prepare(const VersionDefinition&', 'static std::optional<std::string> requestHeader');
  evidence(prepare, /if \(!index\) \{\s*\+\+counters\.unavailable;\s*co_return unavailable\(manifest\.reason, deadline\);/);
  evidence(prepare, /if \(!read\.reason\.empty\(\)\) \{\s*\+\+counters\.unavailable;\s*co_return unavailable\(read\.reason, deadline\);/);
  const assetFailure = section(assets, 'kj::Own<PreparedHttpReply> unavailable(', 'static std::string unavailableJson(');
  evidence(assetFailure, /headers\.setPtr\(kj::HttpHeaderId::CONTENT_TYPE, "application\/json"\);/);
  const [, assetStatus] = evidence(assetFailure,
    /return kj::heap<PreparedHttpReply>\((\d{3}), "[^"]+", headers, unavailableJson\(reason, deadline\)\);/);
  const assetJson = section(assets, 'static std::string unavailableJson(', 'kj::Duration remaining(');
  evidence(assetJson, /\\"error\\":\\"execution rejected before start\\",\\"reason\\":\\"" << jsonEscape\(reason\)/);
  const [, assetCode] = evidence(assetJson, /\\"code\\":\\"([A-Z_]+)\\",\\"observedAtUnixMs\\":" << wallTimeMsForTest\(\)/);
  evidence(assetJson, /\\"expiresAtMonotonicMs\\":" << deadline/);
  const reply = section(assets, 'class PreparedHttpReply final', '\n};');
  evidence(reply, /: status\(status\),/);
  evidence(reply, /bytes\(std::move\(bytes\)\)/);
  evidence(reply, /auto output = response\.send\(status, text, headers, length\);/);
  evidence(reply, /output->write\(kj::arrayPtr\(bytes\.data\(\), bytes\.size\(\)\)\.asBytes\(\)\)/);
  add(assetStatus, assetCode);

  if (node.includes('std::optional<std::string> confirmPreparation')) {
  const [, loadCode, prepareStatus, loadStatus] = evidence(generic,
    /refusal\("([A-Z_]+)", trialClean\(message, secrets, variables\), preparationLimit \? (\d{3}) : (\d{3}), root\)/);
  evidence(generic, /flag\("preparationLimit"\)\) \{\s*category = "limit"; detail = "PREPARATION_LIMIT";[^\n]*preparationLimit = true;/);
  evidence(generic, /else if \(!probe\.culprit\.empty\(\)\) \{\s*category = "limit";[^\n]*\n[^}]*memory limit exceeded while loading[^}]*CPU limit exceeded while loading/);
  const confirm = section(node, 'std::optional<std::string> confirmPreparation', '  void reload()');
  const [, runtimeLimit, runtimeUnavailable, limited, unavailableStatus] = evidence(confirm,
    /refusal\(slot->preparationLimit \? "([A-Z_]+)" : "([A-Z_]+)", slot->preparationReason, slot->preparationLimit \? (\d{3}) : (\d{3})/);
  assert.equal(runtimeLimit, loadCode);
  assert.equal(limited, prepareStatus);
  evidence(confirm, /slot->decide\(false\);/);
  evidence(confirm, /if \(slot->preparationLimit\) refused\.category = "limit";/);
  const [, serialCode, serialStatus, serialCategory, dispatched, retryable] = evidence(node,
    /if \(code == "([A-Z_]+)" && status == (\d{3}) && category == "([a-z-]+)"\)\s*out << ",\\"dispatched\\":(true|false),\\"retryable\\":(true|false)";/);
  assert.deepEqual([serialCode, serialStatus, serialCategory, dispatched], [loadCode, prepareStatus, 'limit', 'false']);
  const [, unavailableDispatched, unavailableRetryable] = evidence(confirm,
    /if \(!slot->preparationLimit\) \{\s*body\.pop_back\(\); body \+= ",\\"dispatched\\":(true|false),\\"retryable\\":(true|false)\}";/);
  assert.equal(unavailableDispatched, 'false');
  add(prepareStatus, loadCode, 'Not executed', { dispatched, retryable, category: serialCategory });
  add(loadStatus, loadCode);
  add(unavailableStatus, runtimeUnavailable, 'Not executed', { dispatched: unavailableDispatched, retryable: unavailableRetryable });
  } else {
    // Ordinary preparation and its 409/CODE_UNAVAILABLE HTTP
    // producers are retired. Do not import dead producers just to match the main table.
    const [, loadCode, loadStatus] = evidence(generic,
      /refusal\("([A-Z_]+)", trialClean\(message, secrets, variables\), (\d{3}), root\)/);
    add(loadStatus, loadCode);
    evidence(node, /confirmCapacityRejection/);
  }
  return expected;
}

test('Worker HTTP error table ↔ node producers', () => {
  const actual = table(section(guide, '## 1. When calling a Worker', 'Once the Worker accepted a WebSocket'));
  const expected = workerResponses();
  assert.deepEqual({ undocumented: [...expected.keys()].filter((key) => !actual.has(key)).sort(),
    hasNoProducer: [...actual.keys()].filter((key) => !expected.has(key)).sort() },
  { undocumented: [], hasNoProducer: [] });
  for (const [key, contract] of expected) {
    const { meaning, executed, action } = actual.get(key);
    assert.equal(executed, contract.executed, `${key}: execution`);
    for (const field of ['dispatched', 'retryable', 'category']) {
      if (contract[field] !== undefined) assert.ok(meaning.includes(`\`${field}: ${contract[field]}\``), `${key}: ${field}`);
    }
    if (contract.retryable === 'false') assert.doesNotMatch(action, /\bretry\b/i, `${key}: retry advice`);
    else if (contract.retryable === 'true') assert.match(action, /\bretry\b/i, `${key}: retry advice`);
    if (key === '503:RESULT_UNCERTAIN') assert.match(action, /\bidempotent\b/i, `${key}: retry advice`);
    if (key === '503:LOAD_FAILED') {
      assert.match(meaning, /`limit` \(exceeding the CPU or memory limit while loading the Worker\)/);
      assert.doesNotMatch(meaning, /preparation memory budget|`retryable:/);
    }
  }
});
