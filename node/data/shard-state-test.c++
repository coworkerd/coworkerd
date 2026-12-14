#include "shard-state.h"

#include "json.h"
#include "object-store.h"
#include "state/keys.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <functional>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const std::string NS1(64, 'a');
const std::string NS2(64, 'b');

void check(bool condition, const std::string& message) {
  if (!condition) throw std::runtime_error("FAILED: " + message);
}

template <typename F>
void expectInvalidArg(F&& fn, const std::string& message) {
  try {
    fn();
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("EXPECTED std::invalid_argument: " + message);
}

template <typename F>
void expectKjFailure(F&& fn, const std::string& message) {
  try {
    fn();
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("EXPECTED kj::Exception: " + message);
}

std::string hexObjectIdForShard(uint32_t targetShard, uint32_t shardCount, uint64_t suffix = 1) {
  uint64_t high = static_cast<uint64_t>(targetShard) + static_cast<uint64_t>(shardCount) * 7u;
  std::ostringstream out;
  out << std::hex;
  auto pad16 = [&](uint64_t v) {
    std::ostringstream s;
    s << std::hex << v;
    auto str = s.str();
    return std::string(16 - str.size(), '0') + str;
  };
  return pad16(high) + pad16(suffix) + std::string(32, '0');
}

TermRecord makeTerm(const Shard& shard, uint64_t number, std::string ownerId, uint64_t ownerEpoch,
    std::vector<std::string> partners, uint32_t confirmations) {
  TermRecord record{};
  record.shard = shard;
  record.number = number;
  record.owner = Member{std::move(ownerId), ownerEpoch};
  record.instance = "inst-1";
  record.nonce = std::string(32, 'f');
  record.acquiredAtUnixMs = 1000;
  record.reason = "takeover";
  record.previousTerm = number > 1 ? number - 1 : 0;
  if (record.previousTerm > 0) record.previousOwner = Member{"prev-owner", 1};
  record.partners = std::move(partners);
  record.confirmations = confirmations;
  return record;
}

capnp::JsonValue::Reader parseJson(capnp::MallocMessageBuilder& msg, std::string_view bytes) {
  auto root = msg.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
  return root.asReader();
}

// ---------------------------------------------------------------------------
// Controllable in-memory fake RetirementStore & NodeExclusion
// ---------------------------------------------------------------------------
class FakeRetirementStore final : public RetirementStore {
public:
  std::map<std::string, Retirement> retiredRecords;
  std::map<std::string, std::set<std::string>> membershipKeys;
  std::set<std::string> durableUsageNodes;
  std::map<std::string, std::set<std::string>> hourlyUsageFiles;

  // Fault injection controls
  bool failCreateBeforeWrite = false;
  bool loseCreateReplyAfterWrite = false;
  bool failRetiredRead = false;
  bool failRemoveMembership = false;
  bool failRemoveDurableUsage = false;

  // Event log for strict ordering assertions
  std::vector<std::string> ops;
  bool deletedBeforeRetirement = false;

  // Optional hook fired right when createOnce persists the record (for race tests)
  std::function<void(const std::string&)> onRecordPersisted;

  void seedNode(const std::string& nodeId, uint64_t epoch = 1) {
    membershipKeys[nodeId].insert(state::key(state::MemberKey{nodeId, epoch, state::MemberKey::REGISTRATION}));
    membershipKeys[nodeId].insert(state::key(state::MemberKey{nodeId, epoch, state::MemberKey::HEARTBEAT}));
    membershipKeys[nodeId].insert(state::key(state::MemberKey{nodeId, epoch, state::MemberKey::SUMMARY}));
    durableUsageNodes.insert(nodeId);
    hourlyUsageFiles[nodeId].insert(state::key(state::HourlyUsageKey{nodeId, "2026-12-14T05"}));
    hourlyUsageFiles[nodeId].insert(state::key(state::HourlyUsageKey{nodeId, "2026-12-14T06"}));
  }

  kj::Promise<Retirement> createOnce(Retirement request) override {
    ops.push_back("createOnce:" + request.nodeId);
    if (failCreateBeforeWrite) {
      failCreateBeforeWrite = false;
      KJ_FAIL_REQUIRE("simulated store failure before persisting retirement", request.nodeId.c_str());
    }
    auto [it, inserted] = retiredRecords.emplace(request.nodeId, request);
    if (inserted && onRecordPersisted) onRecordPersisted(request.nodeId);
    if (loseCreateReplyAfterWrite) {
      loseCreateReplyAfterWrite = false;
      KJ_FAIL_REQUIRE("simulated lost reply after persisting retirement", request.nodeId.c_str());
    }
    co_return it->second;
  }

  kj::Promise<bool> retired(std::string nodeId) override {
    if (failRetiredRead) KJ_FAIL_REQUIRE("simulated retirement lookup error", nodeId.c_str());
    co_return retiredRecords.contains(nodeId);
  }

  kj::Promise<void> removeMembership(std::string nodeId) override {
    ops.push_back("removeMembership:" + nodeId);
    if (!retiredRecords.contains(nodeId)) deletedBeforeRetirement = true;
    if (failRemoveMembership) {
      failRemoveMembership = false;
      KJ_FAIL_REQUIRE("simulated membership delete error", nodeId.c_str());
    }
    membershipKeys.erase(nodeId);
    co_return;
  }

  kj::Promise<void> removeDurableUsage(std::string nodeId) override {
    ops.push_back("removeDurableUsage:" + nodeId);
    if (!retiredRecords.contains(nodeId)) deletedBeforeRetirement = true;
    if (failRemoveDurableUsage) {
      failRemoveDurableUsage = false;
      KJ_FAIL_REQUIRE("simulated durable-usage delete error", nodeId.c_str());
    }
    durableUsageNodes.erase(nodeId);
    co_return;
  }
};

class FakeExclusion final : public NodeExclusion {
public:
  std::map<std::string, uint64_t> excludedAt;
  std::map<std::string, MembershipView> views;
  std::set<std::string> durableNotified;
  uint32_t membershipReads = 0;

  std::optional<uint64_t> excludedSinceMs(const std::string& nodeId) const override {
    if (auto it = excludedAt.find(nodeId); it != excludedAt.end()) return it->second;
    return std::nullopt;
  }

  kj::Promise<MembershipView> currentMembership(std::string nodeId) override {
    ++membershipReads;
    if (auto it = views.find(nodeId); it != views.end()) co_return it->second;
    co_return MembershipView{};
  }

  void noteRetirementDurable(const std::string& nodeId) override {
    durableNotified.insert(nodeId);
    excludedAt.erase(nodeId);
  }
};

// ---------------------------------------------------------------------------
// 1. Placement tests
// ---------------------------------------------------------------------------
void testPlacement() {
  const uint32_t count = 1024;
  for (uint32_t s : {0u, 1u, 17u, 511u, 1023u}) {
    auto oid = hexObjectIdForShard(s, count, s + 1);
    check(placedOn(Object{NS1, oid}, Shard{NS1, s}, count), "expected object placed on matching shard");
    check(!placedOn(Object{NS1, oid}, Shard{NS1, (s + 1) % count}, count), "wrong shard must fail");
    check(!placedOn(Object{NS2, oid}, Shard{NS1, s}, count), "wrong namespace must fail");
  }
  auto oid7 = hexObjectIdForShard(3, 7);
  check(placedOn(Object{NS1, oid7}, Shard{NS1, 3}, 7), "custom shard count 7");
  check(!placedOn(Object{NS1, oid7}, Shard{NS1, 7}, 7), "shard >= shardCount must fail");
  check(!placedOn(Object{NS1, oid7}, Shard{NS1, 0}, 0), "shardCount == 0 must fail");
  check(!placedOn(Object{NS1, "NOT_HEX"}, Shard{NS1, 0}, 1024), "invalid objectId must return false");
  check(!placedOn(Object{"bad-ns", oid7}, Shard{"bad-ns", 3}, 7), "invalid namespaceId must return false");
  check(!placedOn(Object{NS1, std::string(64, 'A')}, Shard{NS1, 0}, 1024), "uppercase objectId must fail");
}

// ---------------------------------------------------------------------------
// 2. Waiting shard detection, error JSON & status JSON
// ---------------------------------------------------------------------------
void testWaitingAndFormatting() {
  const Shard shard{NS1, 42};
  const auto prev3 = makeTerm(shard, 7, "node-a", 1, {"node-b", "node-c"}, 1);  // P=2, C=1 -> req=2

  // Non-waiting statuses return nullopt.
  for (auto st : {Takeover::OPEN, Takeover::SUPERSEDED, Takeover::INELIGIBLE, Takeover::NAMESPACE_GONE}) {
    Takeover t{st, 8, 7, 2, 2, {}};
    check(!waiting(prev3, t).has_value(), "non-WAITING status must return nullopt");
  }

  // Waiting for one missing partner out of two.
  Takeover waitOne{Takeover::WAITING, 8, 7, 2, 1, {"node-c"}};
  auto w1 = waiting(prev3, waitOne);
  check(w1.has_value(), "expected waiting shard");
  check(w1->shard == shard && w1->candidate == 8 && w1->lastOpen == 7 &&
      w1->required == 2 && w1->received == 1 && w1->missing == std::vector<std::string>{"node-c"},
      "waiting shard fields mismatch");

  // Unrelated node in waitingFor is ignored; inflated received from unrelated partner is not credited.
  Takeover withUnrelated{Takeover::WAITING, 8, 7, 2, 1, {"node-c", "node-b", "unrelated-9"}};
  auto wUnrel = waiting(prev3, withUnrelated);
  check(wUnrel.has_value(), "expected waiting shard with unrelated stripped");
  check(wUnrel->received == 0, "unrelated partner answer must not be counted");
  check((wUnrel->missing == std::vector<std::string>{"node-b", "node-c"}),
      "missing list must preserve recorded partner order and drop unrelated ids");

  // Missing partner omitted from waitingFor while received==0 must fail validation.
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 7, 2, 0, {"node-c"}});
  }, "inconsistent waitingFor omitting unanswered partner");

  // Claiming WAITING when enough recorded partners are not in waitingFor must fail.
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 7, 2, 2, {"unrelated-9"}});
  }, "WAITING with zero recorded partners missing");

  // Mismatched lastOpen / candidate / required must fail.
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 6, 2, 1, {"node-c"}});
  }, "mismatched lastOpen");
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 7, 7, 2, 1, {"node-c"}});
  }, "candidate <= lastOpen");
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 7, 1, 0, {"node-b", "node-c"}});
  }, "required count disagreeing with previous term");

  // Sole holder term (partners empty, confirmations == 0): sole holder MUST be in missing!
  const auto solePrev = makeTerm(shard, 10, "sole-owner", 3, {}, 0);
  auto wSole1 = waiting(solePrev, Takeover{Takeover::WAITING, 11, 10, 1, 0, {"sole-owner"}});
  check(wSole1.has_value() && wSole1->required == 1 && wSole1->received == 0 &&
      wSole1->missing == std::vector<std::string>{"sole-owner"}, "sole holder explicit waitingFor");
  auto wSole2 = waiting(solePrev, Takeover{Takeover::WAITING, 11, 10, 1, 0, {}});
  check(wSole2.has_value() && wSole2->required == 1 && wSole2->received == 0 &&
      wSole2->missing == std::vector<std::string>{"sole-owner"}, "sole holder empty waitingFor still names owner");

  // Verify waitingStatus JSON (including 64-bit term above 2^53).
  WaitingShard bigWait{shard, (uint64_t{1} << 55) + 9, (uint64_t{1} << 55) + 8, 2, 1, {"node-c"}};
  auto statusStr = waitingStatus(bigWait);
  {
    capnp::MallocMessageBuilder msg;
    auto obj = parseJson(msg, statusStr);
    check(json::text(obj, "namespaceId") == NS1, "status namespaceId");
    check(json::field(obj, "shard").getNumber() == 42, "status shard");
    check(json::integer(obj, "candidateTerm") == bigWait.candidate, "status candidateTerm exact 64-bit");
    check(json::integer(obj, "lastOpenTerm") == bigWait.lastOpen, "status lastOpenTerm exact 64-bit");
    check(json::field(obj, "requiredAnswers").getNumber() == 2, "status requiredAnswers");
    check(json::field(obj, "receivedAnswers").getNumber() == 1, "status receivedAnswers");
    auto missingArr = json::field(obj, "missingPartners").getArray();
    check(missingArr.size() == 1 && std::string(missingArr[0].getString().cStr()) == "node-c",
        "status missingPartners");
  }

  // Verify waitingError JSON: DO_SHARD_WAITING, 503, not executed, retryable.
  auto errStr = waitingError(*wSole1);
  {
    capnp::MallocMessageBuilder msg;
    auto obj = parseJson(msg, errStr);
    check(json::text(obj, "code") == "DO_SHARD_WAITING", "error code");
    check(json::field(obj, "status").getNumber() == 503, "error status 503");
    check(!json::boolean(obj, "dispatched"), "error dispatched must be false");
    check(json::boolean(obj, "retryable"), "error retryable must be true");
    check(json::text(obj, "namespaceId") == NS1, "error namespaceId");
    check(json::field(obj, "shard").getNumber() == 42, "error shard");
    check(json::integer(obj, "candidateTerm") == 11, "error candidateTerm");
    check(json::integer(obj, "lastOpenTerm") == 10, "error lastOpenTerm");
    check(json::text(obj, "reason").find("sole-owner") != std::string::npos,
        "error reason must name missing sole holder");
  }
}

// ---------------------------------------------------------------------------
// 3. Retirement JSON codec tests
// ---------------------------------------------------------------------------
void testRetirementCodec() {
  const Retirement r{"node-7.az1", "hardware lost; disk unrecoverable \"rack-4\"\nline2", "ops@example", 1765692000123ULL};
  auto encoded = encodeRetirement(r, 1);
  auto decoded = decodeRetirement(encoded, 1);
  check(decoded == r, "basic retirement round-trip");
  check(!decodeRetirement(encoded, 2).has_value(), "wrong format must return nullopt");
  check(!decodeRetirement(encoded, 0).has_value(), "zero format must return nullopt");

  // Extreme 64-bit values: unixMs == 0, unixMs == UINT64_MAX, format == UINT64_MAX.
  Retirement edges{"n1", "lost", "op", 0};
  check(decodeRetirement(encodeRetirement(edges, UINT64_MAX), UINT64_MAX) == edges, "max format and zero unixMs");
  edges.unixMs = UINT64_MAX;
  check(decodeRetirement(encodeRetirement(edges, 42), 42) == edges, "max unixMs");

  // Escaped control character and multibyte UTF-8 round-trip cleanly.
  Retirement utf8Rec{"n1", std::string("disk failed \x01 \xE6\x95\x85\xE9\x9A\x9C"), "ops-\xE4\xB8\xAD", 77};
  check(decodeRetirement(encodeRetirement(utf8Rec, 1), 1) == utf8Rec, "control+utf8 round-trip");

  // Exact text length bound (1024) accepted; 1025 rejected.
  Retirement atBound{"n1", std::string(MAX_RETIREMENT_TEXT_BYTES, 'x'),
      std::string(MAX_RETIREMENT_TEXT_BYTES, 'y'), 100};
  check(decodeRetirement(encodeRetirement(atBound, 1), 1) == atBound, "exact 1024-byte text accepted");
  expectInvalidArg([&] {
    Retirement over{"n1", std::string(MAX_RETIREMENT_TEXT_BYTES + 1, 'x'), "op", 100};
    (void)encodeRetirement(over, 1);
  }, "reason over 1024 bytes rejected");
  expectInvalidArg([&] {
    Retirement over{"n1", "lost", std::string(MAX_RETIREMENT_TEXT_BYTES + 1, 'y'), 100};
    (void)encodeRetirement(over, 1);
  }, "requestedBy over 1024 bytes rejected");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"..", "lost", "op", 1}, 1); }, "invalid nodeId ..");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"n1", "", "op", 1}, 1); }, "empty reason");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"n1", "lost", "", 1}, 1); }, "empty requestedBy");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"n1", std::string("a\0b", 3), "op", 1}, 1); }, "NUL in reason");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"n1", "lost", "op", 1}, 0); }, "format == 0");

  // Unknown fields ignored up to depth 64; depth 65 rejected.
  auto withExtra = [&](const std::string& extraField) {
    return "{" + extraField + "," + encoded.substr(1);
  };
  check(decodeRetirement(withExtra(R"("extra":{"nested":[true,false,null,-1.5e+2,"ok"]})"), 1) == r,
      "unknown valid extension field ignored");
  // Depth 64: top-level object (1) + 63 nested arrays = 64 -> accepted.
  check(decodeRetirement(withExtra("\"d\":" + std::string(63, '[') + "0" + std::string(63, ']')), 1) == r,
      "depth 64 accepted");
  // Depth 65: top-level object (1) + 64 nested arrays = 65 -> rejected.
  check(!decodeRetirement(withExtra("\"d\":" + std::string(64, '[') + "0" + std::string(64, ']')), 1).has_value(),
      "depth 65 rejected");

  // Duplicate keys (top-level known, top-level unknown, and nested unknown) all rejected.
  check(!decodeRetirement(withExtra(R"("reason":"dup")"), 1).has_value(), "duplicate known key rejected");
  check(!decodeRetirement(withExtra(R"("ext":1,"ext":2)"), 1).has_value(), "duplicate unknown key rejected");
  check(!decodeRetirement(withExtra(R"("ext":{"a":1,"a":2})"), 1).has_value(), "duplicate nested key rejected");

  // Surrogate pair decoding & invalid UTF-8 / lone surrogates / NUL / trailing data / bad numbers rejected.
  auto surrogateJson = R"({"format":1,"nodeId":"n1","unixMs":"5","reason":"ok \uD83D\uDE00","requestedBy":"op"})";
  auto decodedEmoji = decodeRetirement(surrogateJson, 1);
  check(decodedEmoji.has_value() && decodedEmoji->reason == "ok \xF0\x9F\x98\x80", "valid surrogate pair");
  check(!decodeRetirement(
      R"({"format":1,"nodeId":"n1","unixMs":"5","reason":"bad \uD800","requestedBy":"op"})", 1).has_value(),
      "lone high surrogate rejected");
  check(!decodeRetirement(
      R"({"format":1,"nodeId":"n1","unixMs":"5","reason":"bad \uDC00","requestedBy":"op"})", 1).has_value(),
      "lone low surrogate rejected");
  check(!decodeRetirement(
      R"({"format":1,"nodeId":"n1","unixMs":"5","reason":"bad \u0000","requestedBy":"op"})", 1).has_value(),
      "escaped NUL in reason rejected");
  check(!decodeRetirement(encoded + std::string("\0", 1), 1).has_value(), "raw trailing NUL rejected");
  check(!decodeRetirement(encoded + " {}", 1).has_value(), "trailing JSON rejected");
  check(!decodeRetirement(
      R"({"format":1.0,"nodeId":"n1","unixMs":"5","reason":"r","requestedBy":"op"})", 1).has_value(),
      "float format rejected");
  check(!decodeRetirement(
      R"({"format":01,"nodeId":"n1","unixMs":"5","reason":"r","requestedBy":"op"})", 1).has_value(),
      "leading zero format rejected");
  check(!decodeRetirement(
      R"({"format":1,"nodeId":"n1","unixMs":"05","reason":"r","requestedBy":"op"})", 1).has_value(),
      "leading zero unixMs rejected");
  check(!decodeRetirement(
      R"({"format":1,"nodeId":"n1","unixMs":5,"reason":"r","requestedBy":"op"})", 1).has_value(),
      "numeric unixMs rejected");
  check(!decodeRetirement(
      std::string(R"({"format":1,"nodeId":"n1","unixMs":"5","reason":"raw)") + "\x01" + R"(","requestedBy":"op"})", 1)
      .has_value(), "unescaped control char rejected");
  check(!decodeRetirement(
      std::string(R"({"format":1,"nodeId":"n1","unixMs":"5","reason":")") + "\xff" + R"(","requestedBy":"op"})", 1)
      .has_value(), "invalid UTF-8 rejected");
}

// ---------------------------------------------------------------------------
// 4. Operator prompt, confirmation, lease refresh before exclusion, retry
// ---------------------------------------------------------------------------
void testOperatorConfirmationAndLeaseExpiry(kj::WaitScope& ws) {
  auto promptNormal = retirementPrompt(RetirementPromptOptions{"node-2", false});
  check(promptNormal.find("node-2") != std::string::npos, "prompt names node");
  check(promptNormal.find("confirmed writes") != std::string::npos, "prompt explains data loss");
  check(promptNormal.find("run or restart") != std::string::npos, "prompt prints requirement 1");
  check(promptNormal.find("membership leases") != std::string::npos, "prompt prints requirement 2");
  check(promptNormal.find("two-node") != std::string::npos &&
      promptNormal.find("last upload") != std::string::npos, "prompt calls out two-node case");

  auto promptTwoNode = retirementPrompt(RetirementPromptOptions{"node-2", true});
  check(promptTwoNode.find("sole surviving owner") != std::string::npos &&
      promptTwoNode.find("everything confirmed since its last upload") != std::string::npos,
      "two-node prompt highlights sole surviving owner loss");

  FakeRetirementStore store;
  store.seedNode("node-2", 1);
  FakeExclusion exclusion;

  const Retirement req{"node-2", "permanent host failure", "operator-alice", 1600};

  // Peer is unreachable with a live lease (expires at 1000). Not excluded yet.
  exclusion.views["node-2"] = MembershipView{500, {MembershipLease{1, 1000}}, false};

  // Missing confirmation (neither, only 1, only 2) must all refuse.
  for (auto conf : {OperatorConfirmation{false, false}, OperatorConfirmation{true, false},
                    OperatorConfirmation{false, true}}) {
    expectKjFailure([&] {
      retireUnreachableNode(store, exclusion, req, conf).wait(ws);
    }, "missing operator confirmation must refuse");
  }
  check(store.retiredRecords.empty(), "refused confirmation wrote no record");

  // Both confirmed, peer unreachable, but NO exclusion -> must refuse!
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "peer silence without exclusion must refuse");
  check(store.retiredRecords.empty(), "refused without exclusion wrote no record");

  // Refresh the lease BEFORE exclusion (renewed to 1600), then engage exclusion at 700.
  exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 1600}}, false};
  exclusion.excludedAt["node-2"] = 700;

  // At t=1000 (old lease 1000 would have expired, but renewed lease 1600 is still active; peer unreachable!).
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "unreachable peer with active renewed lease must refuse");
  check(store.retiredRecords.empty() && !store.membershipKeys["node-2"].empty() &&
      store.durableUsageNodes.contains("node-2"),
      "refused active-lease attempt changed nothing");

  // A stale membership observation predating exclusion (observedAtMs=650 < excludedAt=700) must refuse even if leases appear expired!
  exclusion.views["node-2"] = MembershipView{650, {MembershipLease{1, 600}}, false};
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "stale membership check predating exclusion must refuse");
  check(store.retiredRecords.empty(), "stale membership view wrote no record");

  // A lease with missing expiresAtMs == 0 must fail closed instead of looking expired.
  exclusion.views["node-2"] = MembershipView{1600, {MembershipLease{1, 0}}, false};
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "zero expiresAtMs lease must fail closed");

  // Now wait until renewed lease expires (t=1600 >= 1600, excluded since 700 <= 1600).
  exclusion.views["node-2"] = MembershipView{1600, {MembershipLease{1, 1600}}, false};

  // Even when excluded AND all leases have expired, missing either operator confirmation must refuse!
  for (auto conf : {OperatorConfirmation{false, false}, OperatorConfirmation{true, false},
                    OperatorConfirmation{false, true}}) {
    expectKjFailure([&] {
      retireUnreachableNode(store, exclusion, req, conf).wait(ws);
    }, "missing operator confirmation must refuse even when excluded and expired");
  }
  check(store.retiredRecords.empty() && !store.membershipKeys["node-2"].empty() &&
      store.durableUsageNodes.contains("node-2"),
      "unconfirmed operator attempts modified nothing");

  store.loseCreateReplyAfterWrite = true;

  // First attempt persists the record, then loses the reply!
  uint32_t readsBefore = exclusion.membershipReads;
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "lost create reply must fail the first attempt");
  check(exclusion.membershipReads == readsBefore + 1, "first attempt read current membership");
  // Exclusion MUST remain in force after lost reply, and cleanup MUST NOT have run yet!
  check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{700},
      "exclusion must stay active after lost reply");
  check(!exclusion.durableNotified.contains("node-2"), "noteRetirementDurable must not fire on lost reply");
  check(!store.membershipKeys["node-2"].empty() && store.durableUsageNodes.contains("node-2"),
      "cleanup must not run on uncertain create reply");

  // Retry with a later timestamp (unixMs=1700): must recheck current membership, read back the single
  // immutable record (unixMs=1600), run cleanup, preserve hourly usage, and only now notify durable.
  exclusion.views["node-2"] = MembershipView{1700, {MembershipLease{1, 1600}}, false};
  Retirement retryReq{"node-2", "retry reason", "operator-bob", 1700};
  auto recorded = retireUnreachableNode(store, exclusion, retryReq, OperatorConfirmation{true, true}).wait(ws);
  check(exclusion.membershipReads == readsBefore + 2, "retry must recheck current membership");
  check(recorded == req, "retry must return original immutable retirement record");
  check(store.retiredRecords.size() == 1, "exactly one retirement record exists");
  check(!store.membershipKeys.contains("node-2"), "membership removed after retirement");
  check(!store.durableUsageNodes.contains("node-2"), "durable-usage removed after retirement");
  check(store.hourlyUsageFiles["node-2"].size() == 2, "hourly usage preserved");
  check(!store.deletedBeforeRetirement, "cleanup never ran before retirement");
  check(exclusion.durableNotified.contains("node-2"), "exclusion notified only once retirement is durable");

  auto decisionText = formatRetirementDecision(recorded);
  check(decisionText.find("node-2") != std::string::npos &&
      decisionText.find("operator-alice") != std::string::npos &&
      decisionText.find("permanent host failure") != std::string::npos &&
      decisionText.find("1600") != std::string::npos,
      "decision text must display recorded decision");
}

// ---------------------------------------------------------------------------
// 5. Delayed retirement create across restart attempt with new epoch & lost reply
// ---------------------------------------------------------------------------
void testDelayedRetirementAcrossRestartAndPostRegistration(kj::WaitScope& ws) {
  const Shard shard{NS1, 3};
  const auto prev = makeTerm(shard, 1, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2

  // Subcase A: during active exclusion before retirement reaches the bucket,
  // neither epoch 2 can activate nor can successor waive node-2.
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    NodeRegistrationGate gate("node-2", store, &exclusion);
    bool published = false;
    bool ok = gate.registerAndActivateEpoch(2, [&](uint64_t) -> kj::Promise<void> {
      published = true;
      co_return;
    }).wait(ws);
    check(!ok && !published && !gate.activeEpoch().has_value(),
        "excluded node must not register or activate epoch 2");

    // Successor without a durable record must keep waiting.
    ShardWaitTracker tracker("node-3");
    tracker.observeTakeover(prev, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"node-2", "node-3"}});
    check(!tracker.applyVerifiedRetirement(store, "node-2").wait(ws),
        "successor must not waive node-2 without durable retirement record");
    auto dec = tracker.checkRequest(shard);
    check(dec.action == ShardRequestAction::WAIT_ERROR && dec.httpStatus == 503 && !dec.writesAllowed,
        "shard must remain waiting with writes closed");
  }

  // Subcase B: First retirement create is delayed beyond a restart attempt's pre-registration
  // check and publishEpoch(2), then lands in the bucket and loses its reply!
  // Post-registration check MUST stop node-2 from using epoch 2, and exclusion MUST stay active on timeout!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    // Simulate a node without direct visibility of external exclusion attempting restart
    // (relying on the bucket pre- and post-registration retirement checks).
    NodeRegistrationGate gate("node-2", store, nullptr);
    store.loseCreateReplyAfterWrite = true;

    bool retirementAttemptThrew = false;
    bool epoch2Activated = gate.registerAndActivateEpoch(2, [&](uint64_t ep) -> kj::Promise<void> {
      // Publish epoch 2 membership record while delayed retirement create lands and loses its reply.
      store.membershipKeys["node-2"].insert(
          state::key(state::MemberKey{"node-2", ep, state::MemberKey::REGISTRATION}));
      try {
        (void)co_await retireUnreachableNode(store, exclusion,
            Retirement{"node-2", "lost host", "ops", 1000}, OperatorConfirmation{true, true});
      } catch (const kj::Exception&) {
        retirementAttemptThrew = true;
      }
      co_return;
    }).wait(ws);

    check(retirementAttemptThrew, "first retirement attempt lost its reply");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500},
        "exclusion must stay active after timeout/lost reply");
    check(!epoch2Activated && !gate.activeEpoch().has_value() && gate.stoppedForGood(),
        "post-registration check must reject epoch 2 and stop node-2 for good");

    // Existing membership entry for epoch 2 is still in bucket before retry cleanup,
    // yet filterActiveMembers ignores node-2 and mayRegister returns false.
    check(!mayRegister(store, "node-2").wait(ws), "retired id cannot register again");
    auto activeMembers = filterActiveMembers(store,
        {Member{"node-1", 1}, Member{"node-2", 2}, Member{"node-3", 1}}).wait(ws);
    check(activeMembers.size() == 2 && activeMembers[0].nodeId == "node-1" &&
        activeMembers[1].nodeId == "node-3",
        "retired node must be ignored even while its membership entry is still listed");

    // A further restart attempt (epoch 3) is permanently refused.
    bool ep3 = gate.registerAndActivateEpoch(3, [&](uint64_t) -> kj::Promise<void> { co_return; }).wait(ws);
    check(!ep3 && gate.stoppedForGood(), "retired node stays permanently stopped");

    // Operator retries retirement; single record confirmed, epoch 2 membership cleaned up, hourly usage kept.
    exclusion.views["node-2"] = MembershipView{1100, {MembershipLease{1, 900}}, false};
    auto rec = retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "retry", "ops", 1100}, OperatorConfirmation{true, true}).wait(ws);
    check(rec.unixMs == 1000 && !store.membershipKeys.contains("node-2") &&
        store.hourlyUsageFiles["node-2"].size() == 2,
        "retry confirmed single record and cleaned membership while preserving hourly usage");
  }

  // Subcase C: Timeout/failure BEFORE retirement reaches the bucket: exclusion stays active AND
  // successor keeps waiting!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    store.failCreateBeforeWrite = true;
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    expectKjFailure([&] {
      retireUnreachableNode(store, exclusion,
          Retirement{"node-2", "lost", "ops", 1000}, OperatorConfirmation{true, true}).wait(ws);
    }, "timeout before write fails");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500},
        "exclusion must stay active when create fails before write");

    // Node attempting epoch 2 under exclusion must not serve!
    NodeRegistrationGate gate("node-2", store, &exclusion);
    check(!gate.registerAndActivateEpoch(2, [&](uint64_t) -> kj::Promise<void> { co_return; }).wait(ws),
        "new epoch must not serve during exclusion even before retirement lands");

    // Successor keeps waiting without a durable record.
    ShardWaitTracker tracker("node-3");
    tracker.observeTakeover(prev, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"node-2", "node-3"}});
    check(!tracker.applyVerifiedRetirement(store, "node-2").wait(ws),
        "successor keeps waiting without durable record");
    check(tracker.waitingFor(shard).has_value(), "wait remains active");
  }
}

// ---------------------------------------------------------------------------
// 6. Voluntary departure preconditions vs temporary absence / planned restart
// ---------------------------------------------------------------------------
void testVoluntaryRetirementAndPlannedRestart(kj::WaitScope& ws) {
  FakeRetirementStore store;
  store.seedNode("node-5", 1);

  // Planned restart / temporary absence does not retire node-5; epoch 2 activates cleanly.
  NodeRegistrationGate gate("node-5", store);
  check(gate.registerAndActivateEpoch(2, [&](uint64_t) -> kj::Promise<void> { co_return; }).wait(ws),
      "planned restart allows new epoch under same node id");
  check(gate.activeEpoch() == std::optional<uint64_t>{2} && gate.verifyStillActive().wait(ws),
      "node-5 active after planned restart");

  // Missing ANY O13 voluntary departure precondition must refuse retirement.
  const Retirement req{"node-5", "decommission", "node-5", 2000};
  for (int omit = 0; omit < 4; ++omit) {
    VoluntaryDeparturePreconditions pre{omit != 0, omit != 1, omit != 2, omit != 3};
    expectKjFailure([&] {
      retireVoluntaryNode(store, req, pre).wait(ws);
    }, "missing voluntary precondition must refuse");
  }
  check(store.retiredRecords.empty() && !store.membershipKeys["node-5"].empty(),
      "refused voluntary retirement modified nothing");

  // With all 4 preconditions satisfied, retirement succeeds and retires before cleanup.
  auto rec = retireVoluntaryNode(store, req, VoluntaryDeparturePreconditions{true, true, true, true}).wait(ws);
  check(rec == req && !store.deletedBeforeRetirement &&
      !store.membershipKeys.contains("node-5") && !store.durableUsageNodes.contains("node-5") &&
      store.hourlyUsageFiles["node-5"].size() == 2,
      "voluntary retirement recorded and cleaned up in order");

  // Node seeing its own retirement stops for good.
  check(!gate.verifyStillActive().wait(ws) && gate.stoppedForGood() && !gate.activeEpoch().has_value(),
      "retired node stops for good when it reads its own record");
  check(!mayRegister(store, "node-5").wait(ws), "retired id cannot be reused");
}

// ---------------------------------------------------------------------------
// 7. Local partner upload gate, unrelated partner, timeout/expiry, self-stop
// ---------------------------------------------------------------------------
void testTrackerRules(kj::WaitScope& ws) {
  const Shard shard{NS1, 5};
  const auto prev = makeTerm(shard, 4, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2
  ShardWaitTracker tracker("node-3");

  auto w = tracker.observeTakeover(prev, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-2", "node-3"}});
  check(w.has_value() && w->received == 0 && w->missing.size() == 2, "initial wait");

  // Unrelated partner is ignored.
  check(!tracker.recordPartnerAnswer(shard, 5, "node-9", true), "unrelated partner ignored");
  check(tracker.waitingFor(shard)->received == 0, "unrelated partner did not increment received");

  // Local partner BEFORE its own upload completes is ignored!
  check(!tracker.recordPartnerAnswer(shard, 5, "node-3", false), "local partner before upload ignored");
  check(tracker.waitingFor(shard)->received == 0, "unfinished local upload did not count");

  // Local partner AFTER its own upload completes counts ONCE!
  check(tracker.recordPartnerAnswer(shard, 5, "node-3", true), "local partner after upload counted");
  check(!tracker.recordPartnerAnswer(shard, 5, "node-3", true), "local partner duplicate ignored");
  check(tracker.waitingFor(shard)->received == 1 &&
      tracker.waitingFor(shard)->missing == std::vector<std::string>{"node-2"},
      "local partner counted once");

  // Timeout / membership expiry alone NEVER waives node-2!
  tracker.notePeerTimeoutOrLeaseExpiry(shard, "node-2");
  check(!tracker.readyToOpen(shard, 5) && !tracker.markOpened(shard, 5),
      "timeout/expiry must not waive missing partner");
  auto dec = tracker.checkRequest(shard);
  check(dec.action == ShardRequestAction::WAIT_ERROR && dec.httpStatus == 503 && !dec.writesAllowed,
      "writes stay closed after timeout/expiry");

  // Sole-holder release test on another shard.
  const Shard soleShard{NS2, 1};
  const auto solePrev = makeTerm(soleShard, 2, "solo", 1, {}, 0);
  tracker.observeTakeover(solePrev, Takeover{Takeover::WAITING, 3, 2, 1, 0, {"solo"}});
  check(!tracker.recordPartnerAnswer(soleShard, 3, "solo", true),
      "partner answer API does not apply to sole-holder term");
  check(!tracker.recordSoleHolderRelease(soleShard, 3, "other"), "wrong sole holder ignored");
  check(tracker.recordSoleHolderRelease(soleShard, 3, "solo"), "sole holder release counted");
  check(tracker.readyToOpen(soleShard, 3), "sole shard ready to open");
  // Writes remain closed until markOpened!
  check(!tracker.checkRequest(soleShard).writesAllowed, "writes closed before markOpened");
  check(tracker.markOpened(soleShard, 3), "markOpened succeeds");
  check(tracker.checkRequest(soleShard).writesAllowed &&
      tracker.checkRequest(soleShard).action == ShardRequestAction::SERVE,
      "writes open after markOpened");

  // Self-retirement stops tracker for good and clears all waits/opened shards.
  FakeRetirementStore store;
  store.seedNode("node-3", 1);
  (void)retireNode(store, Retirement{"node-3", "self retired", "ops", 5000}).wait(ws);
  check(tracker.applyVerifiedRetirement(store, "node-3").wait(ws), "self retirement observed");
  check(tracker.selfRetired() && tracker.allWaiting().empty() &&
      tracker.checkRequest(soleShard).action == ShardRequestAction::NOT_HELD &&
      !tracker.checkRequest(soleShard).writesAllowed,
      "self-retired node stops and clears all shard authority");
}

// ---------------------------------------------------------------------------
// 8. Exhaustive schedules across two waiting shards, partner return,
//    operator retry, successor replacement, cleanup, late membership ops
// ---------------------------------------------------------------------------
void testExhaustiveSchedules(kj::WaitScope& ws) {
  const Shard shardA{NS1, 1};
  const Shard shardB{NS1, 2};
  const auto prevA = makeTerm(shardA, 2, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2
  const auto prevB = makeTerm(shardB, 4, "node-1", 1, {"node-3", "node-4"}, 1);  // req=2

  // Sweep 1: All 6! = 720 permutations of:
  //   0: partner node-2 returns and finishes upload on shardA
  //   1: operator first retirement attempt for node-3 (uncertain create: persists, loses reply)
  //   2: operator retry for node-3 (reads back single record, runs cleanup)
  //   3: successor replacement on shardB (term 6)
  //   4: late membership create for node-3 (epoch 9)
  //   5: late membership delete for node-3
  std::array<int, 6> perm{0, 1, 2, 3, 4, 5};
  uint32_t schedulesRun = 0;
  do {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    store.seedNode("node-3", 1);
    store.seedNode("node-4", 1);

    FakeExclusion exclusion;
    exclusion.excludedAt["node-3"] = 100;
    exclusion.views["node-3"] = MembershipView{500, {MembershipLease{1, 400}}, false};

    ShardWaitTracker tracker("node-5");
    tracker.observeTakeover(prevA, Takeover{Takeover::WAITING, 3, 2, 2, 0, {"node-2", "node-3"}});
    tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}});

    bool n2Returned = false;
    bool n3RetiredDurable = false;
    bool shardBReplaced = false;
    bool shardAOpened = false;
    bool firstAttemptDone = false;

    for (int ev : perm) {
      switch (ev) {
        case 0:  // Partner node-2 returns and finishes upload on shardA.
          check(tracker.recordPartnerAnswer(shardA, 3, "node-2", true), "n2 answer accepted");
          n2Returned = true;
          break;
        case 1:  // Operator first retirement attempt with lost reply after write.
          store.loseCreateReplyAfterWrite = true;
          try {
            (void)retireUnreachableNode(store, exclusion,
                Retirement{"node-3", "lost", "ops-1", 500}, OperatorConfirmation{true, true}).wait(ws);
          } catch (const kj::Exception&) {
            // Expected when reply is lost.
          }
          n3RetiredDurable = store.retiredRecords.contains("node-3");
          firstAttemptDone = true;
          break;
        case 2: {  // Operator retry (or first clean attempt if ordered before case 1).
          if (!exclusion.excludedSinceMs("node-3").has_value()) {
            // Re-engage if already notified earlier; retry still tests idempotency.
            exclusion.excludedAt["node-3"] = 100;
          }
          auto rec = retireUnreachableNode(store, exclusion,
              Retirement{"node-3", "lost-retry", "ops-2", 600}, OperatorConfirmation{true, true}).wait(ws);
          check(rec.nodeId == "node-3", "retirement nodeId matches");
          if (firstAttemptDone) check(rec.unixMs == 500, "retry preserved original immutable unixMs");
          n3RetiredDurable = true;
          break;
        }
        case 3:  // Successor replacement on shardB.
          tracker.markReplaced(shardB, 6);
          shardBReplaced = true;
          // Stale takeover for term 5 must NOT resurrect shardB's wait.
          tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}});
          break;
        case 4:  // Late membership create for node-3.
          store.membershipKeys["node-3"].insert(
              state::key(state::MemberKey{"node-3", 9, state::MemberKey::REGISTRATION}));
          break;
        case 5:  // Late membership delete for node-3 (after or before retirement via external race).
          store.membershipKeys.erase("node-3");
          break;
      }

      // Successor polls retirement state for node-3 after every event.
      bool sawRetired = tracker.applyVerifiedRetirement(store, "node-3").wait(ws);
      check(sawRetired == n3RetiredDurable, "successor observes retirement iff durable");

      // If shardA has collected all required answers, open it.
      if (!shardAOpened && tracker.readyToOpen(shardA, 3)) {
        check(n2Returned && n3RetiredDurable, "shardA readyToOpen iff both n2 and retired n3");
        check(tracker.markOpened(shardA, 3), "shardA opens");
        shardAOpened = true;
      }

      // Verify exact status & request result for Shard A.
      auto decA = tracker.checkRequest(shardA);
      if (shardAOpened) {
        check(decA.action == ShardRequestAction::SERVE && decA.writesAllowed &&
            !tracker.waitingFor(shardA).has_value(), "opened shardA serves writes");
      } else {
        check(decA.action == ShardRequestAction::WAIT_ERROR && decA.httpStatus == 503 &&
            !decA.writesAllowed && decA.wait.has_value(), "waiting shardA refuses writes with 503");
        uint32_t expectedRecv = (n2Returned ? 1u : 0u) + (n3RetiredDurable ? 1u : 0u);
        check(decA.wait->received == expectedRecv && decA.wait->required == 2,
            "shardA exact received count");
      }

      // Verify exact status & request result for Shard B (NEVER opens because node-4 never answered!).
      auto decB = tracker.checkRequest(shardB);
      if (shardBReplaced) {
        check(decB.action == ShardRequestAction::NOT_HELD && !decB.writesAllowed &&
            !tracker.waitingFor(shardB).has_value(), "replaced shardB cleared wait");
      } else {
        check(decB.action == ShardRequestAction::WAIT_ERROR && decB.httpStatus == 503 &&
            !decB.writesAllowed && decB.wait.has_value(), "unreplaced shardB stays waiting");
        check(decB.wait->received == (n3RetiredDurable ? 1u : 0u), "shardB counts only n3 if retired");
        auto expectedMissing = n3RetiredDurable
            ? std::vector<std::string>{"node-4"}
            : std::vector<std::string>{"node-3", "node-4"};
        check(decB.wait->missing == expectedMissing, "shardB exact missing partners");
        check(!tracker.readyToOpen(shardB, 5), "retiring n3 never waives n4 on shardB");
      }

      // Verify registration & active member filtering for node-3 even across late membership creates.
      check(mayRegister(store, "node-3").wait(ws) == !n3RetiredDurable, "mayRegister matches durability");
      auto members = filterActiveMembers(store,
          {Member{"node-2", 1}, Member{"node-3", 9}, Member{"node-4", 1}}).wait(ws);
      bool n3Active = std::any_of(members.begin(), members.end(),
          [](const Member& m) { return m.nodeId == "node-3"; });
      check(n3Active == !n3RetiredDurable, "filterActiveMembers ignores retired node-3 despite late create");

      // Verify cleanup ordering and surviving hourly usage files at EVERY step!
      check(!store.deletedBeforeRetirement, "retireNode never deletes before retirement");
      check(store.hourlyUsageFiles["node-3"].size() == 2, "node-3 hourly usage survives every step");
      check(store.hourlyUsageFiles["node-2"].size() == 2 && store.hourlyUsageFiles["node-4"].size() == 2,
          "other nodes hourly usage survives every step");
    }

    // Parse combined statusJson cleanly at end of every schedule.
    capnp::MallocMessageBuilder msg;
    auto arr = parseJson(msg, tracker.statusJson()).getArray();
    check(arr.size() == 0, "both shardA (opened) and shardB (replaced) cleared at schedule end");
    ++schedulesRun;
  } while (std::next_permutation(perm.begin(), perm.end()));
  check(schedulesRun == 720, "expected all 720 6-event schedules");

  // Sweep 2: Without replacing shardB, verify retiring n3 lets shardA open while shardB keeps waiting for n4
  // across all 5! = 120 orders, and statusJson() shows exactly shardB with missing ["node-4"].
  std::array<int, 5> perm5{0, 1, 2, 3, 4};
  uint32_t sweep2 = 0;
  do {
    FakeRetirementStore store;
    store.seedNode("node-3", 1);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-3"] = 100;
    exclusion.views["node-3"] = MembershipView{500, {MembershipLease{1, 400}}, false};

    ShardWaitTracker tracker("node-5");
    tracker.observeTakeover(prevA, Takeover{Takeover::WAITING, 3, 2, 2, 0, {"node-2", "node-3"}});
    tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}});

    for (int ev : perm5) {
      if (ev == 0) tracker.recordPartnerAnswer(shardA, 3, "node-2", true);
      else if (ev == 1) tracker.notePeerTimeoutOrLeaseExpiry(shardB, "node-4");
      else if (ev == 2) tracker.recordPartnerAnswer(shardB, 5, "unrelated-9", true);
      else if (ev == 3) {
        (void)retireUnreachableNode(store, exclusion,
            Retirement{"node-3", "lost", "ops", 500}, OperatorConfirmation{true, true}).wait(ws);
      } else if (ev == 4) {
        (void)tracker.applyVerifiedRetirement(store, "node-3").wait(ws);
      }
      if (tracker.readyToOpen(shardA, 3)) tracker.markOpened(shardA, 3);
    }
    (void)tracker.applyVerifiedRetirement(store, "node-3").wait(ws);
    if (tracker.readyToOpen(shardA, 3)) tracker.markOpened(shardA, 3);

    check(tracker.checkRequest(shardA).action == ShardRequestAction::SERVE, "shardA opened");
    auto decB = tracker.checkRequest(shardB);
    check(decB.action == ShardRequestAction::WAIT_ERROR && decB.wait->received == 1 &&
        decB.wait->missing == std::vector<std::string>{"node-4"},
        "shardB still waiting strictly for node-4");
    capnp::MallocMessageBuilder msg;
    auto arr = parseJson(msg, tracker.statusJson()).getArray();
    check(arr.size() == 1 && json::field(arr[0], "shard").getNumber() == 2,
        "statusJson reports only shardB");
    ++sweep2;
  } while (std::next_permutation(perm5.begin(), perm5.end()));
  check(sweep2 == 120, "expected all 120 5-event schedules");
}

// ---------------------------------------------------------------------------
// 9. End-to-end loopback HTTP S3 integration test for makeRetirementStore
// ---------------------------------------------------------------------------
class MiniS3Service final : public kj::HttpService {
public:
  std::map<std::string, std::string> objects;
  std::vector<std::string> log;
  bool loseNextCreateReplyAfterWrite = false;
  bool failAllGets = false;
  bool return409OnNextCreate = false;
  bool repeatContinuationToken = false;
  bool failAllHeads = false;
  uint32_t listPageSize = 2;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::AsyncInputStream& requestBody,
      Response& response) override {
    std::string target(url.cStr());
    std::string path = target;
    std::string query;
    if (auto q = target.find('?'); q != std::string::npos) {
      path = target.substr(0, q);
      query = target.substr(q + 1);
    }
    const std::string bucketPrefix = "/coworkerd/";
    std::string key = path.starts_with(bucketPrefix) ? path.substr(bucketPrefix.size()) : "";
    auto bodyBytes = co_await requestBody.readAllText();

    kj::HttpHeaders respHeaders(headerTable);
    respHeaders.setPtr(kj::HttpHeaderId::DATE, "Mon, 14 Dec 2026 06:00:00 GMT");

    if (method == kj::HttpMethod::GET && query.find("list-type=2") != std::string::npos) {
      auto param = [&](std::string_view name) -> std::string {
        size_t pos = 0;
        while (pos < query.size()) {
          auto amp = query.find('&', pos);
          auto part = query.substr(pos, amp == std::string::npos ? std::string::npos : amp - pos);
          if (part.starts_with(std::string(name) + "=")) {
            return urlDecode(part.substr(name.size() + 1));
          }
          if (amp == std::string::npos) break;
          pos = amp + 1;
        }
        return {};
      };
      std::string prefix = param("prefix");
      std::string token = param("continuation-token");
      std::vector<std::string> matched;
      for (const auto& [k, v] : objects) {
        if (k.starts_with(prefix) && (token.empty() || repeatContinuationToken || k > token)) {
          matched.push_back(k);
        }
      }
      size_t count = std::min<size_t>(matched.size(), listPageSize);
      bool truncated = repeatContinuationToken ? true : (count < matched.size());
      std::string nextToken;
      if (repeatContinuationToken) {
        // Produce an A -> B -> A cycle across pages to catch single-previous-token guards.
        nextToken = (token == "tok-A") ? "tok-B" : "tok-A";
      } else if (count > 0) {
        nextToken = matched[count - 1];
      }

      std::ostringstream xml;
      xml << "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          << "<ListBucketResult><IsTruncated>" << (truncated ? "true" : "false") << "</IsTruncated>";
      if (truncated) xml << "<NextContinuationToken>" << nextToken << "</NextContinuationToken>";
      for (size_t i = 0; i < count; ++i) {
        xml << "<Contents><Key>" << matched[i] << "</Key>"
            << "<LastModified>2026-12-14T06:00:00.000Z</LastModified>"
            << "<Size>" << objects[matched[i]].size()
            << "</Size><ETag>\"e1\"</ETag></Contents>";
      }
      xml << "</ListBucketResult>";
      auto xmlStr = xml.str();
      auto out = response.send(200, "OK", respHeaders, static_cast<uint64_t>(xmlStr.size()));
      co_await out->write(kj::StringPtr(xmlStr.data(), xmlStr.size()).asBytes());
      co_return;
    }

    if (method == kj::HttpMethod::PUT) {
      log.push_back("PUT:" + key);
      bool ifNoneMatch = false;
      headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
        std::string lower;
        for (char c : name) lower.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
        if (lower == "if-none-match" && value == "*") ifNoneMatch = true;
      });
      if (ifNoneMatch && return409OnNextCreate) {
        return409OnNextCreate = false;
        auto out = response.send(409, "Conflict", respHeaders, uint64_t{0});
        co_return;
      }
      if (ifNoneMatch && objects.contains(key)) {
        auto out = response.send(412, "Precondition Failed", respHeaders, uint64_t{0});
        co_return;
      }
      objects[key] = std::string(bodyBytes.cStr(), bodyBytes.size());
      if (loseNextCreateReplyAfterWrite) {
        loseNextCreateReplyAfterWrite = false;
        auto out = response.send(500, "Internal Server Error", respHeaders, uint64_t{0});
        co_return;
      }
      auto out = response.send(200, "OK", respHeaders, uint64_t{0});
      co_return;
    }

    if (method == kj::HttpMethod::HEAD) {
      log.push_back("HEAD:" + key);
      if (failAllHeads) {
        auto out = response.send(500, "Internal Server Error", respHeaders, uint64_t{0});
        co_return;
      }
      if (auto it = objects.find(key); it != objects.end()) {
        auto out = response.send(200, "OK", respHeaders, uint64_t{0});
        co_return;
      }
      auto out = response.send(404, "Not Found", respHeaders, uint64_t{0});
      co_return;
    }

    if (method == kj::HttpMethod::GET) {
      log.push_back("GET:" + key);
      if (failAllGets) {
        auto out = response.send(500, "Internal Server Error", respHeaders, uint64_t{0});
        co_return;
      }
      if (auto it = objects.find(key); it != objects.end()) {
        auto out = response.send(200, "OK", respHeaders, static_cast<uint64_t>(it->second.size()));
        co_await out->write(kj::StringPtr(it->second.data(), it->second.size()).asBytes());
        co_return;
      }
      auto out = response.send(404, "Not Found", respHeaders, uint64_t{0});
      co_return;
    }

    if (method == kj::HttpMethod::DELETE) {
      log.push_back("DELETE:" + key);
      objects.erase(key);
      auto out = response.send(204, "No Content", respHeaders, uint64_t{0});
      co_return;
    }

    auto out = response.send(405, "Method Not Allowed", respHeaders, uint64_t{0});
    co_return;
  }

private:
  kj::HttpHeaderTable headerTable;

  static std::string urlDecode(std::string_view in) {
    std::string out;
    for (size_t i = 0; i < in.size(); ++i) {
      if (in[i] == '%' && i + 2 < in.size()) {
        auto hex = [](char c) -> int {
          if (c >= '0' && c <= '9') return c - '0';
          if (c >= 'a' && c <= 'f') return 10 + c - 'a';
          if (c >= 'A' && c <= 'F') return 10 + c - 'A';
          return 0;
        };
        out.push_back(static_cast<char>((hex(in[i + 1]) << 4) | hex(in[i + 2])));
        i += 2;
      } else if (in[i] == '+') {
        out.push_back(' ');
      } else {
        out.push_back(in[i]);
      }
    }
    return out;
  }
};

void testObjectStoreIntegration(kj::AsyncIoContext& io) {
  auto& ws = io.waitScope;
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();

  MiniS3Service s3;
  kj::HttpHeaderTable serverTable;
  kj::HttpServer server(timer, serverTable, s3);
  auto listener = network.parseAddress("127.0.0.1", 0).wait(ws)->listen();
  const uint port = listener->getPort();
  auto serveTask = server.listenHttp(*listener);

  ObjectStoreConfig cfg;
  cfg.backend = "s3";
  cfg.endpoint = "http://127.0.0.1:" + std::to_string(port);
  cfg.bucket = "coworkerd";
  cfg.accessKey = "test";
  cfg.secretKey = "test";
  cfg.timeoutMs = 5000;

  // Populate membership (5 keys -> forces 3 pages at listPageSize=2), durable usage,
  // hourly usage, and sibling node keys.
  const std::string target = "node-lost";
  const std::string sibling = "node-lost-2";
  const auto m1 = state::key(state::MemberKey{target, 1, state::MemberKey::REGISTRATION});
  const auto m2 = state::key(state::MemberKey{target, 1, state::MemberKey::HEARTBEAT});
  const auto m3 = state::key(state::MemberKey{target, 1, state::MemberKey::SUMMARY});
  const auto m4 = state::key(state::MemberKey{target, 1, state::MemberKey::DRAINING});
  const auto m5 = state::key(state::MemberKey{target, 1, state::MemberKey::SUSPECTS});
  const auto du = state::key(state::DurableUsageKey{target});
  const auto hu1 = state::key(state::HourlyUsageKey{target, "2026-12-14T04"});
  const auto hu2 = state::key(state::HourlyUsageKey{target, "2026-12-14T05"});
  const auto sibM = state::key(state::MemberKey{sibling, 1, state::MemberKey::HEARTBEAT});
  const auto sibDu = state::key(state::DurableUsageKey{sibling});
  const auto retKey = state::key(state::RetiredNodeKey{target});

  for (const auto& k : {m1, m2, m3, m4, m5, du, hu1, hu2, sibM, sibDu}) s3.objects[k] = "{}";

  ObjectStore store(cfg, network, timer);
  auto retStore = makeRetirementStore(store, 7);

  check(mayRegister(*retStore, target).wait(ws), "unretired node may register");
  check(!readRetirement(store, target, 7).wait(ws).has_value(), "no retirement record yet");

  // Single-attempt createOnce: PUT persists the record then returns 500 -> fails immediately without
  // replaying or deleting anything!
  s3.loseNextCreateReplyAfterWrite = true;
  const Retirement firstReq{target, "rack power loss", "ops-1", 1765692000000ULL};
  expectKjFailure([&] {
    retireNode(*retStore, firstReq).wait(ws);
  }, "uncertain single-attempt create reply fails first attempt");

  // Confirm ZERO deletes ran before retirement succeeded cleanly!
  for (const auto& entry : s3.log) {
    check(!entry.starts_with("DELETE:"), "no DELETE may run on uncertain create reply");
  }
  check(s3.objects.contains(retKey), "record persisted in S3");
  check(!mayRegister(*retStore, target).wait(ws), "persisted record immediately blocks registration");

  // Retry with a different timestamp: must read back original immutable record, then delete
  // all 5 membership keys across pages and durable-usage, keeping hourly usage and sibling intact!
  const Retirement retryReq{target, "retry", "ops-2", 1765692099000ULL};
  auto recorded = retireNode(*retStore, retryReq).wait(ws);
  check(recorded == firstReq, "S3 retry returned original immutable record");
  auto fetched = readRetirement(store, target, 7).wait(ws);
  check(fetched == firstReq, "readRetirement decodes persisted record");

  for (const auto& removed : {m1, m2, m3, m4, m5, du}) {
    check(!s3.objects.contains(removed), "expected removed key: " + removed);
  }
  for (const auto& kept : {retKey, hu1, hu2, sibM, sibDu}) {
    check(s3.objects.contains(kept), "expected preserved key: " + kept);
  }

  // Competing 409 where the key is not yet readable (404) must fail closed without cleanup!
  s3.return409OnNextCreate = true;
  expectKjFailure([&] {
    retireNode(*retStore, Retirement{sibling, "race", "ops-3", 1765692100000ULL}).wait(ws);
  }, "409 with absent read-back must fail closed");
  check(s3.objects.contains(sibM) && s3.objects.contains(sibDu),
      "failed 409 retirement did not delete sibling membership or durable usage");

  // HEAD error on retired() must fail closed (throw, never return false).
  s3.failAllHeads = true;
  expectKjFailure([&] {
    (void)mayRegister(*retStore, target).wait(ws);
  }, "HEAD 500 must fail closed");
  s3.failAllHeads = false;

  // Repeated continuation token during membership removal must throw storage error (no infinite loop).
  s3.objects[m1] = "{}";
  s3.repeatContinuationToken = true;
  expectKjFailure([&] {
    retStore->removeMembership(target).wait(ws);
  }, "repeated continuation token must fail with storage error");
}

}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  auto& ws = io.waitScope;

  testPlacement();
  testWaitingAndFormatting();
  testRetirementCodec();
  testOperatorConfirmationAndLeaseExpiry(ws);
  testDelayedRetirementAcrossRestartAndPostRegistration(ws);
  testVoluntaryRetirementAndPlannedRestart(ws);
  testTrackerRules(ws);
  testExhaustiveSchedules(ws);
  testObjectStoreIntegration(io);

  std::cout << "shard-state tests passed\n";
  return 0;
}
