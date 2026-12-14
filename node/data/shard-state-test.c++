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
#include <cctype>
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

std::string padHex16(uint64_t v) {
  std::ostringstream s;
  s << std::hex << v;
  auto str = s.str();
  return std::string(16 - str.size(), '0') + str;
}

std::string hexNamespace(uint64_t index) {
  return padHex16(index) + std::string(48, 'c');
}

std::string hexObjectIdForShard(uint32_t targetShard, uint32_t shardCount, uint64_t suffix = 1) {
  uint64_t high = static_cast<uint64_t>(targetShard) + static_cast<uint64_t>(shardCount) * 7u;
  return padHex16(high) + padHex16(suffix) + std::string(32, '0');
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
// Controllable in-memory fake RetirementStore, NodeExclusion, NodeDirectory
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

  // Optional async suspension gates (single-use per gate)
  kj::Maybe<kj::Promise<void>> suspendNextCreate;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onCreateSuspended;
  kj::Maybe<kj::Promise<void>> suspendNextRemoveDurableUsage;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onRemoveDurableUsageSuspended;
  kj::Maybe<kj::Promise<void>> suspendNextRetiredResult;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onRetiredResultSuspended;

  ~FakeRetirementStore() noexcept override {
    try {
      suspendNextCreate = kj::none;
      onCreateSuspended = kj::none;
      suspendNextRemoveDurableUsage = kj::none;
      onRemoveDurableUsageSuspended = kj::none;
      suspendNextRetiredResult = kj::none;
      onRetiredResultSuspended = kj::none;
    } catch (...) {}
  }

  // Event log and invariants
  std::vector<std::string> ops;
  bool deletedBeforeRetirement = false;

  void seedNode(const std::string& nodeId, uint64_t epoch = 1) {
    membershipKeys[nodeId].insert(state::key(state::MemberKey{nodeId, epoch, state::MemberKey::REGISTRATION}));
    membershipKeys[nodeId].insert(state::key(state::MemberKey{nodeId, epoch, state::MemberKey::HEARTBEAT}));
    membershipKeys[nodeId].insert(state::key(state::MemberKey{nodeId, epoch, state::MemberKey::SUMMARY}));
    durableUsageNodes.insert(nodeId);
    hourlyUsageFiles[nodeId].insert(state::key(state::HourlyUsageKey{nodeId, "2026-12-14T05"}));
    hourlyUsageFiles[nodeId].insert(state::key(state::HourlyUsageKey{nodeId, "2026-12-14T06"}));
  }

  std::vector<Member> listedMembers() const {
    std::map<std::string, uint64_t> maxEpochByNode;
    for (const auto& [nodeId, keys] : membershipKeys) {
      for (const auto& k : keys) {
        auto parsed = state::parseKey(k);
        if (!parsed || !std::holds_alternative<state::MemberKey>(*parsed)) continue;
        const auto& mk = std::get<state::MemberKey>(*parsed);
        auto it = maxEpochByNode.find(mk.nodeId);
        if (it == maxEpochByNode.end() || mk.epoch > it->second) maxEpochByNode[mk.nodeId] = mk.epoch;
      }
    }
    std::vector<Member> out;
    out.reserve(maxEpochByNode.size());
    for (const auto& [id, epoch] : maxEpochByNode) out.push_back(Member{id, epoch});
    return out;
  }

  kj::Promise<Retirement> createOnce(Retirement request) override {
    ops.push_back("createOnce:" + request.nodeId);
    KJ_IF_SOME(gate, suspendNextCreate) {
      auto p = kj::mv(gate);
      suspendNextCreate = kj::none;
      KJ_IF_SOME(sig, onCreateSuspended) {
        auto f = kj::mv(sig);
        onCreateSuspended = kj::none;
        f->fulfill();
      }
      co_await kj::mv(p);
    }
    if (failCreateBeforeWrite) {
      failCreateBeforeWrite = false;
      KJ_FAIL_REQUIRE("simulated store failure before persisting retirement", request.nodeId.c_str());
    }
    auto [it, inserted] = retiredRecords.emplace(request.nodeId, request);
    (void)inserted;
    if (loseCreateReplyAfterWrite) {
      loseCreateReplyAfterWrite = false;
      KJ_FAIL_REQUIRE("simulated lost reply after persisting retirement", request.nodeId.c_str());
    }
    co_return it->second;
  }

  kj::Promise<bool> retired(std::string nodeId) override {
    if (failRetiredRead) KJ_FAIL_REQUIRE("simulated retirement lookup error", nodeId.c_str());
    // Capture the lookup answer BEFORE suspending delivery so we can simulate
    // a delayed negative lookup across suspension, retirement and exclusion release.
    bool result = retiredRecords.contains(nodeId);
    KJ_IF_SOME(gate, suspendNextRetiredResult) {
      auto p = kj::mv(gate);
      suspendNextRetiredResult = kj::none;
      KJ_IF_SOME(sig, onRetiredResultSuspended) {
        auto f = kj::mv(sig);
        onRetiredResultSuspended = kj::none;
        f->fulfill();
      }
      co_await kj::mv(p);
    }
    co_return result;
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
    KJ_IF_SOME(gate, suspendNextRemoveDurableUsage) {
      auto p = kj::mv(gate);
      suspendNextRemoveDurableUsage = kj::none;
      KJ_IF_SOME(sig, onRemoveDurableUsageSuspended) {
        auto f = kj::mv(sig);
        onRemoveDurableUsageSuspended = kj::none;
        f->fulfill();
      }
      co_await kj::mv(p);
    }
    if (failRemoveDurableUsage) {
      failRemoveDurableUsage = false;
      KJ_FAIL_REQUIRE("simulated durable-usage delete error", nodeId.c_str());
    }
    durableUsageNodes.erase(nodeId);
    co_return;
  }
};

class FakeNodeDirectory final : public state::NodeDirectory {
public:
  explicit FakeNodeDirectory(FakeRetirementStore& store) : store(store) {}

  std::optional<std::string> bound;
  std::vector<state::NodeRegistration> localHistory;
  std::optional<state::NodeRegistration> bucketNewest;
  std::optional<state::NodeRegistration> activated;
  bool fenced = false;

  std::optional<std::string> boundNodeId() const override { return bound; }
  bool recorded(const state::NodeRegistration& reg) const override {
    return std::find(localHistory.begin(), localHistory.end(), reg) != localHistory.end();
  }
  kj::Promise<std::optional<state::NodeRegistration>> newest(std::string nodeId) override {
    if (bucketNewest && bucketNewest->nodeId == nodeId) co_return bucketNewest;
    co_return std::nullopt;
  }
  kj::Promise<bool> retired(std::string nodeId) override {
    co_return store.retiredRecords.contains(nodeId);
  }
  kj::Promise<bool> bindAndFlush(state::NodeRegistration reg) override {
    if (fenced) co_return false;
    if (bound && *bound != reg.nodeId) co_return false;
    bound = reg.nodeId;
    if (!recorded(reg)) localHistory.push_back(reg);
    co_return true;
  }
  bool activateIfCurrent(const state::NodeRegistration& reg) override {
    // Local exclusive directory fence: atomically rejects activation when
    // fenced by exclusion/retirement or superseded by a newer local/bucket epoch.
    if (fenced || !bound || *bound != reg.nodeId || !recorded(reg)) return false;
    if (bucketNewest && bucketNewest->nodeId == reg.nodeId && *bucketNewest != reg) return false;
    activated = reg;
    return true;
  }

private:
  FakeRetirementStore& store;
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
// 1. Placement tests (including uppercase 'A' against its numeric shard 682!)
// ---------------------------------------------------------------------------
void testPlacement() {
  const uint32_t count = 1024;
  for (uint32_t s : {0u, 1u, 17u, 511u, 682u, 1023u}) {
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

  // 0xAAAAAAAAAAAAAAAA % 1024 == 682: lowercase matches shard 682, uppercase must fail on shard 682!
  check(placedOn(Object{NS1, std::string(64, 'a')}, Shard{NS1, 682}, 1024),
      "lowercase 'a' objectId maps to shard 682");
  check(!placedOn(Object{NS1, std::string(64, 'A')}, Shard{NS1, 682}, 1024),
      "uppercase 'A' objectId must fail even against its numeric shard 682");
}

// ---------------------------------------------------------------------------
// 2. Waiting shard detection, error JSON & status JSON
// ---------------------------------------------------------------------------
void testWaitingAndFormatting() {
  const Shard shard{NS1, 42};
  const auto prev3 = makeTerm(shard, 7, "node-a", 1, {"node-b", "node-c"}, 1);  // P=2, C=1 -> req=2

  for (auto st : {Takeover::OPEN, Takeover::SUPERSEDED, Takeover::INELIGIBLE, Takeover::NAMESPACE_GONE}) {
    Takeover t{st, 8, 7, 2, 2, {}};
    check(!waiting(prev3, t).has_value(), "non-WAITING status must return nullopt");
  }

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

  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 7, 2, 0, {"node-c"}});
  }, "inconsistent waitingFor omitting unanswered partner");
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 7, 2, 2, {"unrelated-9"}});
  }, "WAITING with zero recorded partners missing");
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

  // Verify waitingError JSON: DO_SHARD_WAITING, 503, explicit boolean dispatched:false and retryable:true.
  auto errStr = waitingError(*wSole1);
  {
    capnp::MallocMessageBuilder msg;
    auto obj = parseJson(msg, errStr);
    check(json::text(obj, "code") == "DO_SHARD_WAITING", "error code");
    check(json::field(obj, "status").getNumber() == 503, "error status 503");
    auto dispField = json::field(obj, "dispatched");
    check(dispField.isBoolean() && !dispField.getBoolean(), "error dispatched must be boolean false");
    auto retryField = json::field(obj, "retryable");
    check(retryField.isBoolean() && retryField.getBoolean(), "error retryable must be boolean true");
    check(json::text(obj, "namespaceId") == NS1, "error namespaceId");
    check(json::field(obj, "shard").getNumber() == 42, "error shard");
    check(json::integer(obj, "candidateTerm") == 11, "error candidateTerm");
    check(json::integer(obj, "lastOpenTerm") == 10, "error lastOpenTerm");
    check(json::text(obj, "reason").find("sole-owner") != std::string::npos,
        "error reason must name missing sole holder");
  }
}

// ---------------------------------------------------------------------------
// 3. Retirement JSON codec tests (format 0..2^64-1, repeated unknowns, bounds)
// ---------------------------------------------------------------------------
void testRetirementCodec() {
  const Retirement r{"node-7.az1", "hardware lost; disk unrecoverable \"rack-4\"\nline2", "ops@example", 1765692000123ULL};
  auto encoded = encodeRetirement(r, 1);
  check(decodeRetirement(encoded, 1) == r, "basic retirement round-trip");
  check(!decodeRetirement(encoded, 2).has_value(), "wrong format 2 vs 1 must return nullopt");
  check(!decodeRetirement(encoded, 0).has_value(), "wrong format 0 vs 1 must return nullopt");

  // Format 0 is valid (bucket-format.md §11: 0 through 2^64 - 1)!
  auto encodedZero = encodeRetirement(r, 0);
  check(decodeRetirement(encodedZero, 0) == r, "format 0 round-trip");
  check(!decodeRetirement(encodedZero, 1).has_value(), "wrong format 1 vs 0 must return nullopt");

  // Extreme 64-bit values: unixMs == 0, unixMs == UINT64_MAX, format == UINT64_MAX.
  Retirement edges{"n1", "lost", "op", 0};
  check(decodeRetirement(encodeRetirement(edges, UINT64_MAX), UINT64_MAX) == edges, "max format and zero unixMs");
  edges.unixMs = UINT64_MAX;
  check(decodeRetirement(encodeRetirement(edges, 42), 42) == edges, "max unixMs");

  // Escaped control character and multibyte UTF-8 round-trip cleanly.
  Retirement utf8Rec{"n1", std::string("disk failed \x01 \xE6\x95\x85\xE9\x9A\x9C"), "ops-\xE4\xB8\xAD", 77};
  check(decodeRetirement(encodeRetirement(utf8Rec, 1), 1) == utf8Rec, "control+utf8 round-trip");

  // Independent literal 1,024- and 1,025-byte inputs (not derived from header constant!).
  Retirement atBound{"n1", std::string(1024, 'x'), std::string(1024, 'y'), 100};
  check(decodeRetirement(encodeRetirement(atBound, 1), 1) == atBound, "exact 1024-byte text accepted");
  expectInvalidArg([&] {
    Retirement over{"n1", std::string(1025, 'x'), "op", 100};
    (void)encodeRetirement(over, 1);
  }, "reason 1025 bytes rejected");
  expectInvalidArg([&] {
    Retirement over{"n1", "lost", std::string(1025, 'y'), 100};
    (void)encodeRetirement(over, 1);
  }, "requestedBy 1025 bytes rejected");
  check(!decodeRetirement(
      R"({"format":1,"nodeId":"n1","unixMs":"1","reason":")" + std::string(1025, 'x') + R"(","requestedBy":"op"})", 1)
      .has_value(), "decoded reason 1025 bytes rejected");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"..", "lost", "op", 1}, 1); }, "invalid nodeId ..");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"n1", "", "op", 1}, 1); }, "empty reason");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"n1", "lost", "", 1}, 1); }, "empty requestedBy");
  expectInvalidArg([&] { (void)encodeRetirement(Retirement{"n1", std::string("a\0b", 3), "op", 1}, 1); }, "NUL in reason");

  // Unknown fields ignored even when repeated (bucket-format.md §5), up to depth 64; depth 65 rejected.
  auto withExtra = [&](const std::string& extraField) {
    return "{" + extraField + "," + encoded.substr(1);
  };
  check(decodeRetirement(withExtra(R"("extra":{"nested":[true,false,null,-1.5e+2,"ok"]})"), 1) == r,
      "unknown valid extension field ignored");
  check(decodeRetirement(withExtra(R"("ext":1,"ext":2)"), 1) == r,
      "repeated top-level unknown field must be ignored");
  check(decodeRetirement(withExtra(R"("ext":{"a":1,"a":2})"), 1) == r,
      "repeated nested unknown field must be ignored");
  // Depth 64: top-level object (1) + 63 nested arrays = 64 -> accepted; 64 nested arrays = 65 -> rejected.
  check(decodeRetirement(withExtra("\"d\":" + std::string(63, '[') + "0" + std::string(63, ']')), 1) == r,
      "depth 64 accepted");
  check(!decodeRetirement(withExtra("\"d\":" + std::string(64, '[') + "0" + std::string(64, ']')), 1).has_value(),
      "depth 65 rejected");

  // Duplicate KNOWN fields MUST still be rejected!
  check(!decodeRetirement(withExtra(R"("reason":"dup")"), 1).has_value(), "duplicate reason rejected");
  check(!decodeRetirement(withExtra(R"("format":1)"), 1).has_value(), "duplicate format rejected");
  check(!decodeRetirement(withExtra(R"("nodeId":"node-7.az1")"), 1).has_value(), "duplicate nodeId rejected");
  check(!decodeRetirement(withExtra(R"("unixMs":"1")"), 1).has_value(), "duplicate unixMs rejected");
  check(!decodeRetirement(withExtra(R"("requestedBy":"op2")"), 1).has_value(), "duplicate requestedBy rejected");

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
      R"({"format":-1,"nodeId":"n1","unixMs":"5","reason":"r","requestedBy":"op"})", 1).has_value(),
      "negative format rejected");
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
// 4. No public retirement path can bypass prerequisites (Review Item 1)
// ---------------------------------------------------------------------------
void testNoBypassOnPublicRetireNode(kj::WaitScope& ws) {
  const Shard shard{NS1, 1};
  // B ("node-b") holds the only surviving copy of a confirmed commit and still has a live lease.
  const auto prev = makeTerm(shard, 3, "node-a", 1, {"node-b"}, 1);
  FakeRetirementStore store;
  store.seedNode("node-b", 1);
  FakeExclusion exclusion;
  exclusion.views["node-b"] = MembershipView{500, {MembershipLease{1, 1000}}, false};

  ShardWaitTracker successor("node-c");
  successor.observeTakeover(prev, Takeover{Takeover::WAITING, 4, 3, 1, 0, {"node-b"}});

  const Retirement req{"node-b", "premature", "ops", 500};
  // Null exclusion, unexcluded, live lease, and incomplete voluntary preconditions ALL refuse!
  expectKjFailure([&] {
    retireNode(store, req, UnreachableProof{nullptr, OperatorConfirmation{true, true}}).wait(ws);
  }, "null exclusion must fail");
  expectKjFailure([&] {
    retireNode(store, req, UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
  }, "unexcluded live-lease node must fail");
  exclusion.excludedAt["node-b"] = 400;
  expectKjFailure([&] {
    retireNode(store, req, UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
  }, "excluded node with live lease must fail");
  expectKjFailure([&] {
    retireNode(store, req, VoluntaryDeparturePreconditions{true, true, true, false, true}).wait(ws);
  }, "voluntary retirement missing deleted settlement must fail");

  check(store.retiredRecords.empty(), "no retirement record was created");
  check(!successor.applyVerifiedRetirement(store, "node-b").wait(ws),
      "successor cannot waive B without prerequisites satisfied");
  check(!successor.readyToOpen(shard, 4) &&
      successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR,
      "successor keeps waiting for B");
}

// ---------------------------------------------------------------------------
// 5. Operator prompt, confirmation, lease refresh, retry & cleanup failures
// ---------------------------------------------------------------------------
void testOperatorConfirmationLeaseExpiryAndCleanupRetry(kj::WaitScope& ws) {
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

  // Stale membership observation predating exclusion (observedAtMs=650 < excludedAt=700) must refuse.
  exclusion.views["node-2"] = MembershipView{650, {MembershipLease{1, 600}}, false};
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "stale membership check predating exclusion must refuse");

  // Zero expiresAtMs lease must fail closed instead of appearing expired.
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

  // Attempt 1: persist record then lose create reply -> exclusion stays active, no cleanup yet.
  store.loseCreateReplyAfterWrite = true;
  uint32_t readsBefore = exclusion.membershipReads;
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "lost create reply must fail attempt 1");
  check(exclusion.membershipReads == readsBefore + 1, "attempt 1 read current membership");
  check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{700},
      "exclusion must stay active after lost reply");
  check(!exclusion.durableNotified.contains("node-2"), "noteRetirementDurable must not fire on lost reply");
  check(!store.membershipKeys["node-2"].empty() && store.durableUsageNodes.contains("node-2"),
      "cleanup must not run on uncertain create reply");

  // Attempt 2: interrupt removeMembership -> throws, exclusion still active, durable-usage & hourly usage kept (Item 17).
  exclusion.views["node-2"] = MembershipView{1650, {MembershipLease{1, 1600}}, false};
  store.failRemoveMembership = true;
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "retry-1", "ops-b", 1650}, OperatorConfirmation{true, true}).wait(ws);
  }, "interrupted removeMembership must fail attempt 2");
  check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{700} &&
      !exclusion.durableNotified.contains("node-2") &&
      store.durableUsageNodes.contains("node-2") && store.hourlyUsageFiles["node-2"].size() == 2,
      "interrupted membership cleanup keeps exclusion and remaining state");

  // Attempt 3: interrupt removeDurableUsage -> membership removed, throws before durable notification (Item 17).
  exclusion.views["node-2"] = MembershipView{1680, {MembershipLease{1, 1600}}, false};
  store.failRemoveDurableUsage = true;
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "retry-2", "ops-c", 1680}, OperatorConfirmation{true, true}).wait(ws);
  }, "interrupted removeDurableUsage must fail attempt 3");
  check(!store.membershipKeys.contains("node-2") && store.durableUsageNodes.contains("node-2") &&
      !exclusion.durableNotified.contains("node-2") && store.hourlyUsageFiles["node-2"].size() == 2,
      "interrupted durable-usage cleanup leaves hourly usage intact and keeps exclusion");

  // Attempt 4: fail retired lookup during post-cleanup verification -> fails closed (Item 17).
  store.failRetiredRead = true;
  expectKjFailure([&] { (void)mayRegister(store, "node-2").wait(ws); }, "failed retired lookup throws");
  expectKjFailure([&] {
    (void)filterActiveMembers(store, {Member{"node-2", 1}}).wait(ws);
  }, "failed retired lookup in filterActiveMembers throws");
  store.failRetiredRead = false;

  // Attempt 5: clean retry succeeds, returns original immutable record (unixMs=1600), removes durable-usage,
  // preserves hourly usage, and only now notifies noteRetirementDurable!
  exclusion.views["node-2"] = MembershipView{1700, {MembershipLease{1, 1600}}, false};
  auto recorded = retireUnreachableNode(store, exclusion,
      Retirement{"node-2", "retry-final", "operator-bob", 1700}, OperatorConfirmation{true, true}).wait(ws);
  check(exclusion.membershipReads == readsBefore + 4, "every retry rechecked current membership");
  check(recorded == req, "retry must return original immutable retirement record");
  check(store.retiredRecords.size() == 1, "exactly one retirement record exists");
  check(!store.membershipKeys.contains("node-2") && !store.durableUsageNodes.contains("node-2") &&
      store.hourlyUsageFiles["node-2"].size() == 2 && !store.deletedBeforeRetirement &&
      exclusion.durableNotified.contains("node-2"),
      "cleanup completed after retirement with hourly usage preserved");

  auto decisionText = formatRetirementDecision(recorded);
  check(decisionText.find("node-2") != std::string::npos &&
      decisionText.find("operator-alice") != std::string::npos &&
      decisionText.find("permanent host failure") != std::string::npos &&
      decisionText.find("1600") != std::string::npos,
      "decision text must display recorded decision");
}

// ---------------------------------------------------------------------------
// 6. Delayed create dispatched FIRST across restart + atomic activation check
//    (Review Items 3 and 11)
// ---------------------------------------------------------------------------
void testDelayedRetirementAcrossRestartAndAtomicActivation(kj::WaitScope& ws) {
  const Shard shard{NS1, 3};
  const auto prev = makeTerm(shard, 1, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2

  // Case A (Item 11): Dispatch retirement FIRST, suspend createOnce in flight, attempt
  // restart with epoch 2 (both under exclusion and racing pre-registration), let createOnce
  // land after timeout and lose its reply, and verify exclusion, post-registration check,
  // and shard refusal at EVERY step!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeNodeDirectory dir(store);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    ShardWaitTracker successor("node-3");
    successor.observeTakeover(prev, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"node-2", "node-3"}});

    // Step 1: Dispatch retirement FIRST and suspend createOnce before it lands in the bucket!
    auto createGate = kj::newPromiseAndFulfiller<void>();
    auto createEntered = kj::newPromiseAndFulfiller<void>();
    store.suspendNextCreate = kj::mv(createGate.promise);
    store.onCreateSuspended = kj::mv(createEntered.fulfiller);
    store.loseCreateReplyAfterWrite = true;
    auto retireTask = retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "lost host", "ops", 1000}, OperatorConfirmation{true, true})
        .eagerlyEvaluate(nullptr);

    createEntered.promise.wait(ws);
    check(!store.ops.empty() && store.ops.back() == "createOnce:node-2",
        "retirement createOnce was dispatched first");
    check(!store.retiredRecords.contains("node-2"), "createOnce is still suspended in flight");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500},
        "exclusion active while createOnce suspended");
    check(!successor.applyVerifiedRetirement(store, "node-2").wait(ws) &&
        successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR &&
        !successor.checkRequest(shard).writesAllowed,
        "successor refuses writes while retirement is not yet durable");

    // Step 2a: Restart attempt respecting exclusion is refused immediately during exclusion!
    NodeRegistrationGate excludedGate("node-2", "inst-2a", store, dir, &exclusion);
    bool publishedExcluded = false;
    bool excludedOk = excludedGate.registerAndActivateEpoch(2, [&](uint64_t) -> kj::Promise<void> {
      publishedExcluded = true;
      co_return;
    }).wait(ws);
    check(!excludedOk && !publishedExcluded && !excludedGate.activeEpoch().has_value(),
        "excluded node cannot register or serve epoch 2");

    // Step 2b: Restart attempt (without direct exclusion handle) passes pre-registration check
    // while createOnce is STILL suspended, publishes epoch 2 membership, and pauses right
    // before its post-registration check!
    NodeRegistrationGate racingGate("node-2", "inst-2b", store, dir, nullptr);
    auto postRegPause = kj::newPromiseAndFulfiller<void>();
    auto publishObserved = kj::newPromiseAndFulfiller<void>();
    auto restartTask = racingGate.registerAndActivateEpoch(2, [&](uint64_t ep) -> kj::Promise<void> {
      store.membershipKeys["node-2"].insert(
          state::key(state::MemberKey{"node-2", ep, state::MemberKey::REGISTRATION}));
      dir.bucketNewest = state::NodeRegistration{"node-2", "inst-2b", ep};
      publishObserved.fulfiller->fulfill();
      co_await kj::mv(postRegPause.promise);
    }).eagerlyEvaluate(nullptr);

    publishObserved.promise.wait(ws);
    check(!racingGate.activeEpoch().has_value(), "epoch 2 must not be active before post-registration check");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500},
        "exclusion still active across restart attempt");
    check(!successor.applyVerifiedRetirement(store, "node-2").wait(ws) &&
        successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR,
        "successor still refuses writes before createOnce lands");

    // Step 3: Let the suspended createOnce land in the bucket AND lose its reply (timeout)!
    createGate.fulfiller->fulfill();
    expectKjFailure([&] { (void)retireTask.wait(ws); }, "first retirement attempt lost its reply");
    check(store.retiredRecords.contains("node-2"), "retirement record landed in bucket");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500},
        "exclusion MUST stay active after timeout/lost reply");
    check(!exclusion.durableNotified.contains("node-2"),
        "noteRetirementDurable must not fire on timeout");
    check(!store.membershipKeys["node-2"].empty() && store.durableUsageNodes.contains("node-2"),
        "cleanup did not run on lost reply");

    // Step 4: Resume the restart attempt's post-registration check -> MUST reject epoch 2 & stop for good!
    postRegPause.fulfiller->fulfill();
    bool epoch2Activated = restartTask.wait(ws);
    check(!epoch2Activated && !racingGate.activeEpoch().has_value() && racingGate.stoppedForGood(),
        "post-registration check must reject epoch 2 and stop node-2 for good");

    // Even with epoch 2 membership listed in bucket, filterActiveMembers omits node-2 & mayRegister is false!
    auto activeMembers = filterActiveMembers(store, store.listedMembers()).wait(ws);
    check(activeMembers.empty(), "retired node-2 ignored despite epoch 2 membership entry");
    check(!mayRegister(store, "node-2").wait(ws), "retired id cannot register again");

    // Step 5: Operator retries retirement -> confirms single record, cleans epoch 2 membership, keeps hourly usage.
    exclusion.views["node-2"] = MembershipView{1100, {MembershipLease{1, 900}, MembershipLease{2, 1050}}, false};
    auto rec = retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "retry", "ops", 1100}, OperatorConfirmation{true, true}).wait(ws);
    check(rec.unixMs == 1000 && !store.membershipKeys.contains("node-2") &&
        store.hourlyUsageFiles["node-2"].size() == 2 && exclusion.durableNotified.contains("node-2"),
        "retry confirmed single record, cleaned epoch 2 membership and kept hourly usage");
  }

  // Case B (Item 3): Delay delivery of a NEGATIVE post-registration lookup for epoch 2 while
  // the node is suspended; exclude it, let its leases expire, retire it and release exclusion;
  // then resume the negative lookup. Atomic activateIfCurrent MUST reject activating the retired id!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeNodeDirectory dir(store);
    FakeExclusion exclusion;

    NodeRegistrationGate gate("node-2", "inst-2", store, dir, &exclusion);
    auto delayedLookupGate = kj::newPromiseAndFulfiller<void>();
    auto lookupEntered = kj::newPromiseAndFulfiller<void>();

    auto regTask = gate.registerAndActivateEpoch(2, [&](uint64_t ep) -> kj::Promise<void> {
      store.membershipKeys["node-2"].insert(
          state::key(state::MemberKey{"node-2", ep, state::MemberKey::REGISTRATION}));
      dir.bucketNewest = state::NodeRegistration{"node-2", "inst-2", ep};
      // Arm suspension for the post-registration store.retired("node-2") call right after publish!
      store.suspendNextRetiredResult = kj::mv(delayedLookupGate.promise);
      store.onRetiredResultSuspended = kj::mv(lookupEntered.fulfiller);
      co_return;
    }).eagerlyEvaluate(nullptr);

    // Wait until store.retired("node-2") has captured `result = false` and suspended delivery!
    lookupEntered.promise.wait(ws);
    check(!gate.activeEpoch().has_value(), "epoch 2 not yet active while lookup is suspended");

    // Node is now suspended: exclude it (fencing its exclusive directory ownership),
    // let its leases expire, retire it, AND release exclusion!
    exclusion.excludedAt["node-2"] = 1000;
    dir.fenced = true;
    exclusion.views["node-2"] = MembershipView{2000, {MembershipLease{1, 1500}, MembershipLease{2, 1900}}, false};
    auto rec = retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "suspended-and-retired", "ops", 2000}, OperatorConfirmation{true, true}).wait(ws);
    check(rec.nodeId == "node-2" && !exclusion.excludedSinceMs("node-2").has_value(),
        "retirement is durable and exclusion has been released");

    // Resume the delayed negative (`false`) post-registration lookup!
    // activateIfCurrent MUST atomically reject activating the retired id!
    delayedLookupGate.fulfiller->fulfill();
    bool activated = regTask.wait(ws);
    check(!activated && !gate.activeEpoch().has_value() && gate.stoppedForGood(),
        "atomic activateIfCurrent must prevent activating retired id after delayed negative lookup");
  }

  // Case C: Create fails BEFORE writing to bucket -> exclusion stays active & successor keeps waiting.
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    store.failCreateBeforeWrite = true;
    FakeNodeDirectory dir(store);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    expectKjFailure([&] {
      retireUnreachableNode(store, exclusion,
          Retirement{"node-2", "lost", "ops", 1000}, OperatorConfirmation{true, true}).wait(ws);
    }, "timeout before write fails");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500},
        "exclusion must stay active when create fails before write");

    NodeRegistrationGate gate("node-2", "inst-c", store, dir, &exclusion);
    check(!gate.registerAndActivateEpoch(2, [&](uint64_t) -> kj::Promise<void> { co_return; }).wait(ws),
        "new epoch must not serve during exclusion even before retirement lands");

    ShardWaitTracker tracker("node-3");
    tracker.observeTakeover(prev, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"node-2", "node-3"}});
    check(!tracker.applyVerifiedRetirement(store, "node-2").wait(ws) && tracker.waitingFor(shard).has_value(),
        "successor keeps waiting without durable record");
  }
}

// ---------------------------------------------------------------------------
// 7. Voluntary departure with deleted facet/namespace settlement & restarts
//    (Review Item 4)
// ---------------------------------------------------------------------------
void testVoluntaryRetirementAndDeletedSettlement(kj::WaitScope& ws) {
  FakeRetirementStore store;
  store.seedNode("node-5", 1);
  FakeNodeDirectory dir(store);

  // Planned restart / temporary absence does not retire node-5; epoch 2 activates cleanly.
  NodeRegistrationGate gate("node-5", "inst-a", store, dir);
  check(gate.registerAndActivateEpoch(2, [&](uint64_t ep) -> kj::Promise<void> {
    dir.bucketNewest = state::NodeRegistration{"node-5", "inst-a", ep};
    co_return;
  }).wait(ws), "planned restart allows new epoch under same node id");
  check(gate.activeEpoch() == std::optional<uint64_t>{2} && gate.verifyStillActive().wait(ws),
      "node-5 active after planned restart");

  // Missing ANY of the 5 voluntary preconditions must refuse!
  const Retirement req{"node-5", "decommission", "node-5", 2000};
  for (int omit = 0; omit < 5; ++omit) {
    VoluntaryDeparturePreconditions pre{
        omit != 0, omit != 1, omit != 2, omit != 3, omit != 4};
    expectKjFailure([&] {
      retireVoluntaryNode(store, req, pre).wait(ws);
    }, "missing voluntary precondition must refuse");
  }
  check(store.retiredRecords.empty() && !store.membershipKeys["node-5"].empty(),
      "refused voluntary retirement modified nothing");

  // Exact scenario from Review Item 4:
  // Partner uploaded all live data, then a namespace was deleted while its retained database list
  // still awaits durable local reclamation (both before and after a process restart!).
  VoluntaryDeparturePreconditions awaitingReclamation{
      /*partnerAppendsClosedDurably=*/true,
      /*admittedAppendsSettled=*/true,
      /*liveRecordsUploaded=*/true,
      /*deletedSettlementComplete=*/false,
      /*liveOwnedShardsReleased=*/true,
  };
  expectKjFailure([&] {
    retireVoluntaryNode(store, req, awaitingReclamation).wait(ws);
  }, "must refuse retirement while deleted namespace reclamation is incomplete");

  // Simulate process restart while reclamation is still unfinished (partner append closure remains
  // durable across restarts; deleted namespace registration and mark may even be gone from bucket).
  expectKjFailure([&] {
    retireVoluntaryNode(store, req, awaitingReclamation).wait(ws);
  }, "must still refuse retirement after restart until durable reclamation completes");
  check(store.retiredRecords.empty(), "no retirement record before reclamation completes");

  // Now durable settlement/local reclamation completes for deleted facets and namespaces — WITHOUT
  // uploading deleted data (`liveRecordsUploaded` holds because zero live records remain to upload).
  VoluntaryDeparturePreconditions settled{true, true, true, true, true};
  auto rec = retireVoluntaryNode(store, req, settled).wait(ws);
  check(rec == req && !store.deletedBeforeRetirement &&
      !store.membershipKeys.contains("node-5") && !store.durableUsageNodes.contains("node-5") &&
      store.hourlyUsageFiles["node-5"].size() == 2,
      "voluntary retirement succeeded after durable deleted-data settlement and cleaned up in order");

  // Node seeing its own retirement stops for good.
  check(!gate.verifyStillActive().wait(ws) && gate.stoppedForGood() && !gate.activeEpoch().has_value(),
      "retired node stops for good when it reads its own record");
  check(!mayRegister(store, "node-5").wait(ws), "retired id cannot be reused");
}

// ---------------------------------------------------------------------------
// 8. Tracker rules: first-term OPEN, P=3/C=2, stale markReplaced, NAMESPACE_GONE,
//    reclamation across 1,024 namespaces & 1,024 shards (Items 2, 5, 6, 8, 16)
// ---------------------------------------------------------------------------
void testTrackerRulesAndLifecycle(kj::WaitScope& ws) {
  // Item 6: First owner opening without a previous term (candidate 1, lastOpen 0).
  {
    const Shard firstShard{NS1, 0};
    ShardWaitTracker t("node-1");
    TermRecord noPrev{};
    noPrev.shard = firstShard;
    noPrev.number = 0;
    auto w = t.observeTakeover(noPrev, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}});
    check(!w.has_value(), "first-term OPEN has no wait");
    auto dec = t.checkRequest(firstShard);
    check(dec.action == ShardRequestAction::SERVE && dec.writesAllowed,
        "first-term OPEN (candidate 1, lastOpen 0) serves shard via observeTakeover");

    const Shard firstShard2{NS1, 1};
    t.observeFirstTerm(firstShard2, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}});
    check(t.checkRequest(firstShard2).action == ShardRequestAction::SERVE &&
        t.checkRequest(firstShard2).writesAllowed,
        "first-term OPEN serves shard via observeFirstTerm");
  }

  // Item 16 + core rules: P=3, C=2 quorum (required = 2), local partner upload gate,
  // repeated WAITING updates, sole-holder retirement, late answer for replaced candidate, self-stop.
  {
    const Shard shard4{NS1, 5};
    const auto prev4 = makeTerm(shard4, 4, "node-1", 1, {"node-2", "node-3", "node-4"}, 2);  // req = 3-2+1 = 2
    ShardWaitTracker tracker("node-3");

    auto w = tracker.observeTakeover(prev4, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-2", "node-3", "node-4"}});
    check(w.has_value() && w->required == 2 && w->received == 0 && w->missing.size() == 3,
        "4-node P=3 C=2 initial wait requires 2 answers");

    // Unrelated partner is ignored.
    check(!tracker.recordPartnerAnswer(shard4, 5, "node-9", true), "unrelated partner ignored");
    check(tracker.waitingFor(shard4)->received == 0, "unrelated partner did not increment received");

    // Local partner BEFORE its own upload completes is ignored; AFTER upload counts ONCE!
    check(!tracker.recordPartnerAnswer(shard4, 5, "node-3", false), "local partner before upload ignored");
    check(tracker.recordPartnerAnswer(shard4, 5, "node-3", true), "local partner after upload counted");
    check(!tracker.recordPartnerAnswer(shard4, 5, "node-3", true), "local partner duplicate ignored");
    check(tracker.waitingFor(shard4)->received == 1 && !tracker.readyToOpen(shard4, 5),
        "1 of 2 answers still waiting");

    // Stale repeated WAITING update with fewer answers preserves monotonic progress!
    auto wMonotonic = tracker.observeTakeover(prev4,
        Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-2", "node-3", "node-4"}});
    check(wMonotonic.has_value() && wMonotonic->received == 1 &&
        (wMonotonic->missing == std::vector<std::string>{"node-2", "node-4"}),
        "repeated WAITING update preserves already-recorded local answer");

    // Timeout / membership expiry alone NEVER waives remaining partner!
    tracker.notePeerTimeoutOrLeaseExpiry(shard4, "node-2");
    check(!tracker.readyToOpen(shard4, 5) && !tracker.markOpened(shard4, 5),
        "timeout/expiry must not waive missing partner");

    // Second answer arrives -> readyToOpen becomes true even while node-4 stays in missing!
    check(tracker.recordPartnerAnswer(shard4, 5, "node-2", true), "second partner answer counted");
    check(tracker.readyToOpen(shard4, 5) && !tracker.checkRequest(shard4).writesAllowed,
        "readyToOpen with 2/3 partners, writes still closed before markOpened");
    check(tracker.markOpened(shard4, 5) && tracker.checkRequest(shard4).writesAllowed,
        "shard4 opens after 2 of 3 partners answer");

    // Item 5: Delayed markReplaced(shard, 6) for BOTH waiting term 7 AND opened term 7!
    const Shard s7{NS1, 7};
    const auto prev6 = makeTerm(s7, 6, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2
    tracker.observeTakeover(prev6, Takeover{Takeover::WAITING, 7, 6, 2, 0, {"node-2", "node-3"}});
    tracker.markReplaced(s7, 6);  // Delayed lower-term replacement!
    check(tracker.checkRequest(s7).action == ShardRequestAction::WAIT_ERROR &&
        tracker.waitingFor(s7).has_value() && tracker.waitingFor(s7)->candidate == 7,
        "delayed markReplaced(6) must not clear waiting term 7");
    // Valid update and completion for term 7 STILL work!
    auto wUp = tracker.observeTakeover(prev6, Takeover{Takeover::WAITING, 7, 6, 2, 1, {"node-3"}});
    check(wUp.has_value() && wUp->received == 1, "valid update for term 7 still accepted after markReplaced(6)");
    check(tracker.recordPartnerAnswer(s7, 7, "node-3", true) && tracker.markOpened(s7, 7),
        "term 7 opens cleanly after delayed markReplaced(6)");
    tracker.markReplaced(s7, 6);  // Delayed lower-term replacement while OPEN at term 7!
    check(tracker.checkRequest(s7).action == ShardRequestAction::SERVE &&
        tracker.checkRequest(s7).writesAllowed,
        "delayed markReplaced(6) must not close opened term 7");

    // Late answer for a replaced candidate is ignored!
    const Shard sRep{NS1, 9};
    const auto prev8 = makeTerm(sRep, 8, "node-1", 1, {"node-2", "node-3"}, 1);
    tracker.observeTakeover(prev8, Takeover{Takeover::WAITING, 9, 8, 2, 0, {"node-2", "node-3"}});
    tracker.markReplaced(sRep, 9);
    check(!tracker.recordPartnerAnswer(sRep, 9, "node-2", true) &&
        tracker.checkRequest(sRep).action == ShardRequestAction::NOT_HELD,
        "late answer for replaced candidate is ignored");

    // Sole-holder release AND sole-holder retirement!
    const Shard soleShard1{NS2, 1};
    const auto solePrev1 = makeTerm(soleShard1, 2, "solo-1", 1, {}, 0);
    tracker.observeTakeover(solePrev1, Takeover{Takeover::WAITING, 3, 2, 1, 0, {"solo-1"}});
    check(!tracker.recordPartnerAnswer(soleShard1, 3, "solo-1", true),
        "partner answer API does not apply to sole-holder term");
    check(!tracker.recordSoleHolderRelease(soleShard1, 3, "other"), "wrong sole holder ignored");
    check(tracker.recordSoleHolderRelease(soleShard1, 3, "solo-1") && tracker.markOpened(soleShard1, 3),
        "sole holder release opens shard");

    const Shard soleShard2{NS2, 2};
    const auto solePrev2 = makeTerm(soleShard2, 2, "solo-2", 1, {}, 0);
    tracker.observeTakeover(solePrev2, Takeover{Takeover::WAITING, 3, 2, 1, 0, {"solo-2"}});
    FakeRetirementStore soleStore;
    soleStore.seedNode("solo-2", 1);
    FakeExclusion soleExcl;
    soleExcl.excludedAt["solo-2"] = 100;
    soleExcl.views["solo-2"] = MembershipView{500, {MembershipLease{1, 400}}, false};
    (void)retireUnreachableNode(soleStore, soleExcl,
        Retirement{"solo-2", "lost sole holder", "ops", 500}, OperatorConfirmation{true, true}).wait(ws);
    check(tracker.applyVerifiedRetirement(soleStore, "solo-2").wait(ws) &&
        tracker.readyToOpen(soleShard2, 3) && tracker.markOpened(soleShard2, 3),
        "sole-holder retirement unblocks and opens waiting shard");

    // Self-retirement stops tracker for good and clears all waits/opened shards.
    FakeRetirementStore selfStore;
    selfStore.seedNode("node-3", 1);
    FakeExclusion selfExcl;
    selfExcl.excludedAt["node-3"] = 100;
    selfExcl.views["node-3"] = MembershipView{500, {MembershipLease{1, 400}}, false};
    (void)retireUnreachableNode(selfStore, selfExcl,
        Retirement{"node-3", "self retired", "ops", 500}, OperatorConfirmation{true, true}).wait(ws);
    check(tracker.applyVerifiedRetirement(selfStore, "node-3").wait(ws) &&
        tracker.selfRetired() && tracker.allWaiting().empty() &&
        !tracker.checkRequest(soleShard1).writesAllowed,
        "self-retired node stops and clears all shard authority");
  }

  // Item 2: NAMESPACE_GONE immediately cancels ALL shards of that namespace regardless of term number!
  {
    const Shard shardA{NS1, 1};
    const Shard shardB{NS1, 2};
    const Shard otherNsShard{NS2, 1};
    ShardWaitTracker tracker("node-1");

    // Open shard A (term 5) and NS2 shard (term 2), and have shard B waiting at term 4.
    tracker.observeTakeover(makeTerm(shardA, 4, "n0", 1, {"n2"}, 1),
        Takeover{Takeover::OPEN, 5, 4, 1, 1, {}});
    tracker.observeTakeover(makeTerm(shardB, 3, "n0", 1, {"n2"}, 1),
        Takeover{Takeover::WAITING, 4, 3, 1, 0, {"n2"}});
    tracker.observeFirstTerm(otherNsShard, Takeover{Takeover::OPEN, 2, 0, 0, 0, {}});
    check(tracker.checkRequest(shardA).writesAllowed && tracker.checkRequest(otherNsShard).writesAllowed,
        "shardA and NS2 initially serving");

    // Observe NAMESPACE_GONE on shard B with a LOWER candidate term (term 1 < 4 and < 5)!
    TermRecord lowPrev{};
    lowPrev.shard = shardB;
    lowPrev.number = 0;
    tracker.observeTakeover(lowPrev, Takeover{Takeover::NAMESPACE_GONE, 1, 0, 0, 0, {}});
    check(tracker.checkRequest(shardA).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(shardA).writesAllowed,
        "NAMESPACE_GONE on shard B immediately closes already-open shard A");
    check(tracker.checkRequest(shardB).action == ShardRequestAction::NOT_HELD &&
        !tracker.waitingFor(shardB).has_value(),
        "NAMESPACE_GONE cancels shard B wait");

    // Deliver an earlier successful OPEN for shard B with a HIGHER candidate term (term 10)!
    tracker.observeTakeover(makeTerm(shardB, 9, "n0", 1, {"n2"}, 1),
        Takeover{Takeover::OPEN, 10, 9, 1, 1, {}});
    check(tracker.checkRequest(shardA).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(shardA).writesAllowed &&
        tracker.checkRequest(shardB).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(shardB).writesAllowed,
        "both shard A and shard B stay closed after higher-term delayed OPEN");
    check(tracker.checkRequest(otherNsShard).action == ShardRequestAction::SERVE &&
        tracker.checkRequest(otherNsShard).writesAllowed,
        "unrelated namespace NS2 stays serving");
  }

  // Item 8: Reclamation of per-shard watermarks and deleted-namespace tombstones so
  // creating and deleting many namespaces/shards cannot exhaust memory!
  {
    ShardWaitTracker tracker("node-1");

    // One namespace with all 1,024 shards opened, then deleted -> NAMESPACE_GONE immediately
    // drops all 1,024 per-shard watermark entries, keeping only 1 deleted-namespace tombstone!
    const auto bigNs = hexNamespace(9999);
    for (uint32_t s = 0; s < 1024; ++s) {
      tracker.observeFirstTerm(Shard{bigNs, s}, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}});
    }
    check(tracker.retainedShardHistoryCount() == 1024, "1024 active shard watermarks tracked");
    tracker.observeNamespaceDeleted(bigNs);
    check(tracker.retainedShardHistoryCount() == 0 && tracker.retainedDeletedNamespaceCount() == 1,
        "NAMESPACE_GONE immediately reclaims all 1024 per-shard entries");
    tracker.reclaimNamespace(bigNs);
    check(tracker.retainedShardHistoryCount() == 0 && tracker.retainedDeletedNamespaceCount() == 0,
        "reclaimNamespace releases tombstone once outstanding notifications settle");

    // 1,024 successive namespaces used, replaced/deleted, and reclaimed -> zero retained state!
    for (uint64_t n = 1; n <= 1024; ++n) {
      auto ns = hexNamespace(n);
      Shard s0{ns, 0};
      Shard s1{ns, 1};
      tracker.observeFirstTerm(s0, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}});
      tracker.observeTakeover(makeTerm(s1, 1, "n0", 1, {"n2"}, 1),
          Takeover{Takeover::WAITING, 2, 1, 1, 0, {"n2"}});
      tracker.markReplaced(s1, 3);
      tracker.reclaimShard(s1);
      tracker.observeNamespaceDeleted(ns);
      tracker.reclaimNamespace(ns);
    }
    check(tracker.retainedShardHistoryCount() == 0 && tracker.retainedDeletedNamespaceCount() == 0,
        "1024 successive deleted namespaces leave zero retained memory");

    // reclaimShard must NOT erase a still-live shard's watermark!
    Shard liveShard{NS2, 77};
    tracker.observeFirstTerm(liveShard, Takeover{Takeover::OPEN, 4, 0, 0, 0, {}});
    tracker.reclaimShard(liveShard);
    check(tracker.checkRequest(liveShard).writesAllowed && tracker.retainedShardHistoryCount() == 1,
        "reclaimShard preserves active shard state");
  }
}

// ---------------------------------------------------------------------------
// 9. Exhaustive causal schedules with separated dispatch / persist+lost-reply /
//    removeMembership / removeDurableUsage, derived membership, and step-by-step
//    statusJson + request verification (Review Item 12)
// ---------------------------------------------------------------------------
void verifyTrackerStatusMatches(const ShardWaitTracker& tracker,
    const std::vector<WaitingShard>& expectedWaits) {
  capnp::MallocMessageBuilder msg;
  auto arr = parseJson(msg, tracker.statusJson()).getArray();
  check(arr.size() == expectedWaits.size(), "statusJson entry count mismatch");
  for (size_t i = 0; i < expectedWaits.size(); ++i) {
    auto obj = arr[static_cast<unsigned>(i)];
    const auto& exp = expectedWaits[i];
    check(json::text(obj, "namespaceId") == exp.shard.namespaceId, "statusJson namespaceId");
    check(static_cast<uint32_t>(json::field(obj, "shard").getNumber()) == exp.shard.number, "statusJson shard");
    check(json::integer(obj, "candidateTerm") == exp.candidate, "statusJson candidateTerm");
    check(json::integer(obj, "lastOpenTerm") == exp.lastOpen, "statusJson lastOpenTerm");
    check(static_cast<uint32_t>(json::field(obj, "requiredAnswers").getNumber()) == exp.required,
        "statusJson requiredAnswers");
    check(static_cast<uint32_t>(json::field(obj, "receivedAnswers").getNumber()) == exp.received,
        "statusJson receivedAnswers");
    auto missingArr = json::field(obj, "missingPartners").getArray();
    check(missingArr.size() == exp.missing.size(), "statusJson missingPartners size");
    for (size_t j = 0; j < exp.missing.size(); ++j) {
      check(std::string(missingArr[static_cast<unsigned>(j)].getString().cStr()) == exp.missing[j],
          "statusJson missingPartners element");
    }
  }
}

void testExhaustiveSchedules(kj::WaitScope& ws) {
  const Shard shardA{NS1, 1};
  const Shard shardB{NS1, 2};
  const auto prevA = makeTerm(shardA, 2, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2
  const auto prevB = makeTerm(shardB, 4, "node-1", 1, {"node-3", "node-4"}, 1);  // req=2

  // Sweep 1: Enumerate ALL legal causal schedules (8! / 4! = 1,680) of:
  //   Causal retirement chain (0 < 1 < 2 < 3):
  //     0: dispatch first retireUnreachableNode (createOnce suspended in flight)
  //     1: first createOnce persists record in bucket, then loses its reply (exclusion still held!)
  //     2: retry retireUnreachableNode confirms single record and finishes removeMembership (paused before removeDurableUsage)
  //     3: removeDurableUsage completes and noteRetirementDurable fires
  //   Concurrent events (any order):
  //     4: partner node-2 returns and finishes upload on shardA
  //     5: successor replacement on shardB (term 6)
  //     6: late membership create for node-3 (epoch 9)
  //     7: late membership delete for node-3 (epoch 1 heartbeat removed)
  std::array<int, 8> seq{0, 1, 2, 3, 4, 5, 6, 7};
  uint32_t schedules1 = 0;

  // Use next_permutation over a multiset representation for the 4 chain slots vs 4 independent events
  // by generating combinations of positions for {0,1,2,3} and permutations of {4,5,6,7} -> exact 1,680 schedules!
  std::array<int, 8> mask{0, 0, 0, 0, 1, 1, 1, 1};  // 70 ways to place the 4 ordered chain steps
  do {
    std::array<int, 4> indep{4, 5, 6, 7};          // 24 permutations of the 4 independent events
    do {
      int chainIdx = 0;
      int indepIdx = 0;
      for (int i = 0; i < 8; ++i) {
        seq[static_cast<size_t>(i)] = (mask[static_cast<size_t>(i)] == 0)
            ? chainIdx++
            : indep[static_cast<size_t>(indepIdx++)];
      }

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
      bool n3CleanupFinished = false;
      bool shardBReplaced = false;
      bool shardAOpened = false;

      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> createFulfiller;
      kj::Maybe<kj::Promise<Retirement>> attempt1Task;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> durableUsageFulfiller;
      kj::Maybe<kj::Promise<Retirement>> retryTask;

      for (int ev : seq) {
        switch (ev) {
          case 0: {  // Dispatch first createOnce, suspended in flight.
            auto paf = kj::newPromiseAndFulfiller<void>();
            auto entered = kj::newPromiseAndFulfiller<void>();
            store.suspendNextCreate = kj::mv(paf.promise);
            store.onCreateSuspended = kj::mv(entered.fulfiller);
            store.loseCreateReplyAfterWrite = true;
            createFulfiller = kj::mv(paf.fulfiller);
            attempt1Task = retireUnreachableNode(store, exclusion,
                Retirement{"node-3", "lost", "ops-1", 500}, OperatorConfirmation{true, true})
                .eagerlyEvaluate(nullptr);
            entered.promise.wait(ws);
            check(!store.retiredRecords.contains("node-3"), "dispatch alone did not persist record");
            break;
          }
          case 1: {  // Persist record in bucket, then lose reply!
            KJ_ASSERT_NONNULL(createFulfiller)->fulfill();
            createFulfiller = kj::none;
            expectKjFailure([&] { (void)KJ_ASSERT_NONNULL(attempt1Task).wait(ws); },
                "first attempt must fail on lost reply");
            attempt1Task = kj::none;
            n3RetiredDurable = true;
            check(exclusion.excludedSinceMs("node-3").has_value(),
                "exclusion stays active after lost reply");
            check(store.durableUsageNodes.contains("node-3"),
                "durable-usage not deleted on lost reply");
            break;
          }
          case 2: {  // Operator retry confirms immutable record & removes membership, pauses before removeDurableUsage.
            auto paf = kj::newPromiseAndFulfiller<void>();
            auto entered = kj::newPromiseAndFulfiller<void>();
            store.suspendNextRemoveDurableUsage = kj::mv(paf.promise);
            store.onRemoveDurableUsageSuspended = kj::mv(entered.fulfiller);
            durableUsageFulfiller = kj::mv(paf.fulfiller);
            exclusion.views["node-3"] = MembershipView{600, {MembershipLease{1, 400}}, false};
            retryTask = retireUnreachableNode(store, exclusion,
                Retirement{"node-3", "lost-retry", "ops-2", 600}, OperatorConfirmation{true, true})
                .eagerlyEvaluate(nullptr);
            entered.promise.wait(ws);
            check(!store.membershipKeys.contains("node-3") && store.durableUsageNodes.contains("node-3"),
                "retry removed membership and paused before durable-usage");
            check(exclusion.excludedSinceMs("node-3").has_value(),
                "exclusion still active before cleanup finishes");
            break;
          }
          case 3: {  // Complete removeDurableUsage and noteRetirementDurable.
            KJ_ASSERT_NONNULL(durableUsageFulfiller)->fulfill();
            durableUsageFulfiller = kj::none;
            auto rec = KJ_ASSERT_NONNULL(retryTask).wait(ws);
            retryTask = kj::none;
            check(rec.unixMs == 500 && rec.requestedBy == "ops-1",
                "retry returned original immutable retirement record");
            n3CleanupFinished = true;
            check(!store.durableUsageNodes.contains("node-3") &&
                exclusion.durableNotified.contains("node-3"),
                "durable-usage removed and durable notified");
            break;
          }
          case 4:  // Partner node-2 returns and finishes upload on shardA.
            check(tracker.recordPartnerAnswer(shardA, 3, "node-2", true), "n2 answer accepted");
            n2Returned = true;
            break;
          case 5:  // Successor replacement on shardB.
            tracker.markReplaced(shardB, 6);
            shardBReplaced = true;
            tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}});
            break;
          case 6:  // Late membership create for node-3 (epoch 9).
            store.membershipKeys["node-3"].insert(
                state::key(state::MemberKey{"node-3", 9, state::MemberKey::REGISTRATION}));
            break;
          case 7:  // Late membership delete for node-3 (epoch 1 heartbeat).
            if (auto it = store.membershipKeys.find("node-3"); it != store.membershipKeys.end()) {
              it->second.erase(state::key(state::MemberKey{"node-3", 1, state::MemberKey::HEARTBEAT}));
              if (it->second.empty()) store.membershipKeys.erase(it);
            }
            break;
        }

        // Successor polls retirement state for node-3 after every step.
        bool sawRetired = tracker.applyVerifiedRetirement(store, "node-3").wait(ws);
        check(sawRetired == n3RetiredDurable, "successor observes retirement iff durable");

        if (!shardAOpened && tracker.readyToOpen(shardA, 3)) {
          check(n2Returned && n3RetiredDurable, "shardA readyToOpen iff both n2 and retired n3");
          check(tracker.markOpened(shardA, 3), "shardA opens");
          shardAOpened = true;
        }

        // Build exact expected waiting status list and verify BOTH statusJson() AND checkRequest() at EVERY step!
        std::vector<WaitingShard> expectedWaits;
        auto decA = tracker.checkRequest(shardA);
        if (shardAOpened) {
          check(decA.action == ShardRequestAction::SERVE && decA.writesAllowed, "opened shardA serves");
        } else {
          std::vector<std::string> missA;
          if (!n2Returned) missA.push_back("node-2");
          if (!n3RetiredDurable) missA.push_back("node-3");
          WaitingShard expA{shardA, 3, 2, 2, (n2Returned ? 1u : 0u) + (n3RetiredDurable ? 1u : 0u), missA};
          check(decA.action == ShardRequestAction::WAIT_ERROR && decA.httpStatus == 503 &&
              !decA.writesAllowed && decA.wait == expA, "shardA exact wait request decision");
          expectedWaits.push_back(expA);
        }

        auto decB = tracker.checkRequest(shardB);
        if (shardBReplaced) {
          check(decB.action == ShardRequestAction::NOT_HELD && !decB.writesAllowed, "replaced shardB cleared");
        } else {
          std::vector<std::string> missB;
          if (!n3RetiredDurable) missB.push_back("node-3");
          missB.push_back("node-4");
          WaitingShard expB{shardB, 5, 4, 2, n3RetiredDurable ? 1u : 0u, missB};
          check(decB.action == ShardRequestAction::WAIT_ERROR && decB.httpStatus == 503 &&
              !decB.writesAllowed && decB.wait == expB, "shardB exact wait request decision");
          check(!tracker.readyToOpen(shardB, 5), "retiring n3 never waives n4");
          expectedWaits.push_back(expB);
        }
        verifyTrackerStatusMatches(tracker, expectedWaits);

        // Derive membership directly from the fake store!
        auto listed = store.listedMembers();
        bool n3Listed = std::any_of(listed.begin(), listed.end(),
            [](const Member& m) { return m.nodeId == "node-3"; });
        auto filtered = filterActiveMembers(store, listed).wait(ws);
        bool n3Active = std::any_of(filtered.begin(), filtered.end(),
            [](const Member& m) { return m.nodeId == "node-3"; });
        check(n3Active == (n3Listed && !n3RetiredDurable),
            "derived membership filters out node-3 whenever retired even after late create");
        check(mayRegister(store, "node-3").wait(ws) == !n3RetiredDurable, "mayRegister matches durability");
        check(store.durableUsageNodes.contains("node-3") == !n3CleanupFinished,
            "durable-usage removed only at step 3");
        check(!store.deletedBeforeRetirement, "cleanup never precedes retirement");
        check(store.hourlyUsageFiles["node-3"].size() == 2 &&
            store.hourlyUsageFiles["node-2"].size() == 2 &&
            store.hourlyUsageFiles["node-4"].size() == 2,
            "hourly usage survives every step");
      }

      ++schedules1;
    } while (std::next_permutation(indep.begin(), indep.end()));
  } while (std::next_permutation(mask.begin(), mask.end()));
  check(schedules1 == 1680, "expected all 1,680 causal schedules in sweep 1");

  // Sweep 2: Without replacing shardB, exhaust all 7!/4! = 210 causal schedules of (R1<R2<R3<R4)
  // interleaved with {partner n2 return, timeout/expiry on n4, unrelated partner n9}, checking
  // statusJson() and requests after EVERY step!
  std::array<int, 7> mask2{0, 0, 0, 0, 1, 1, 1};  // 35 placements
  uint32_t schedules2 = 0;
  do {
    std::array<int, 3> indep2{4, 5, 6};           // 6 permutations
    do {
      std::array<int, 7> seq2{};
      int c = 0, ind = 0;
      for (int i = 0; i < 7; ++i) {
        seq2[static_cast<size_t>(i)] = (mask2[static_cast<size_t>(i)] == 0)
            ? c++
            : indep2[static_cast<size_t>(ind++)];
      }
      FakeRetirementStore store;
      store.seedNode("node-3", 1);
      FakeExclusion exclusion;
      exclusion.excludedAt["node-3"] = 100;
      exclusion.views["node-3"] = MembershipView{500, {MembershipLease{1, 400}}, false};
      ShardWaitTracker tracker("node-5");
      tracker.observeTakeover(prevA, Takeover{Takeover::WAITING, 3, 2, 2, 0, {"node-2", "node-3"}});
      tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}});

      bool n2Returned = false;
      bool n3Durable = false;
      bool shardAOpened = false;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> createFulfiller;
      kj::Maybe<kj::Promise<Retirement>> attempt1Task;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> duFulfiller;
      kj::Maybe<kj::Promise<Retirement>> retryTask;

      for (int ev : seq2) {
        if (ev == 0) {
          auto paf = kj::newPromiseAndFulfiller<void>();
          auto entered = kj::newPromiseAndFulfiller<void>();
          store.suspendNextCreate = kj::mv(paf.promise);
          store.onCreateSuspended = kj::mv(entered.fulfiller);
          store.loseCreateReplyAfterWrite = true;
          createFulfiller = kj::mv(paf.fulfiller);
          attempt1Task = retireUnreachableNode(store, exclusion,
              Retirement{"node-3", "lost", "ops", 500}, OperatorConfirmation{true, true})
              .eagerlyEvaluate(nullptr);
          entered.promise.wait(ws);
        } else if (ev == 1) {
          KJ_ASSERT_NONNULL(createFulfiller)->fulfill();
          createFulfiller = kj::none;
          expectKjFailure([&] { (void)KJ_ASSERT_NONNULL(attempt1Task).wait(ws); }, "lost reply");
          attempt1Task = kj::none;
          n3Durable = true;
        } else if (ev == 2) {
          auto paf = kj::newPromiseAndFulfiller<void>();
          auto entered = kj::newPromiseAndFulfiller<void>();
          store.suspendNextRemoveDurableUsage = kj::mv(paf.promise);
          store.onRemoveDurableUsageSuspended = kj::mv(entered.fulfiller);
          duFulfiller = kj::mv(paf.fulfiller);
          exclusion.views["node-3"] = MembershipView{600, {MembershipLease{1, 400}}, false};
          retryTask = retireUnreachableNode(store, exclusion,
              Retirement{"node-3", "retry", "ops", 600}, OperatorConfirmation{true, true})
              .eagerlyEvaluate(nullptr);
          entered.promise.wait(ws);
        } else if (ev == 3) {
          KJ_ASSERT_NONNULL(duFulfiller)->fulfill();
          duFulfiller = kj::none;
          (void)KJ_ASSERT_NONNULL(retryTask).wait(ws);
          retryTask = kj::none;
        } else if (ev == 4) {
          tracker.recordPartnerAnswer(shardA, 3, "node-2", true);
          n2Returned = true;
        } else if (ev == 5) {
          tracker.notePeerTimeoutOrLeaseExpiry(shardB, "node-4");
        } else if (ev == 6) {
          check(!tracker.recordPartnerAnswer(shardB, 5, "unrelated-9", true), "unrelated ignored");
        }

        (void)tracker.applyVerifiedRetirement(store, "node-3").wait(ws);
        if (!shardAOpened && tracker.readyToOpen(shardA, 3)) {
          tracker.markOpened(shardA, 3);
          shardAOpened = true;
        }
        std::vector<WaitingShard> expectedWaits;
        if (!shardAOpened) {
          std::vector<std::string> missA;
          if (!n2Returned) missA.push_back("node-2");
          if (!n3Durable) missA.push_back("node-3");
          expectedWaits.push_back(WaitingShard{shardA, 3, 2, 2, (n2Returned ? 1u : 0u) + (n3Durable ? 1u : 0u), missA});
        }
        std::vector<std::string> missB;
        if (!n3Durable) missB.push_back("node-3");
        missB.push_back("node-4");
        WaitingShard expB{shardB, 5, 4, 2, n3Durable ? 1u : 0u, missB};
        expectedWaits.push_back(expB);
        verifyTrackerStatusMatches(tracker, expectedWaits);
        auto decB = tracker.checkRequest(shardB);
        check(decB.action == ShardRequestAction::WAIT_ERROR && decB.wait == expB,
            "shardB keeps waiting strictly for node-4 at every step");
      }
      ++schedules2;
    } while (std::next_permutation(indep2.begin(), indep2.end()));
  } while (std::next_permutation(mask2.begin(), mask2.end()));
  check(schedules2 == 210, "expected all 210 causal schedules in sweep 2");
}

// ---------------------------------------------------------------------------
// 10. End-to-end loopback HTTP S3 integration test (Items 7, 9, 14, 15, 18)
// ---------------------------------------------------------------------------
class MiniS3Service final : public kj::HttpService {
public:
  std::map<std::string, std::string> objects;
  std::vector<std::string> log;
  bool loseNextCreateReplyAfterWrite = false;
  bool return409OnNextCreate = false;
  bool repeatContinuationToken = false;
  bool noSuchBucketMode = false;
  bool bare404OnGetAndDelete = false;
  bool failNextGet500 = false;
  uint32_t listCalls = 0;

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

    auto sendError404 = [&](const char* code) -> kj::Promise<void> {
      if (bare404OnGetAndDelete && !noSuchBucketMode) {
        auto out = response.send(404, "Not Found", respHeaders, uint64_t{0});
        co_return;
      }
      std::string xml = std::string("<Error><Code>") + code + "</Code></Error>";
      auto out = response.send(404, "Not Found", respHeaders, static_cast<uint64_t>(xml.size()));
      co_await out->write(kj::StringPtr(xml.data(), xml.size()).asBytes());
    };

    if (method == kj::HttpMethod::GET && query.find("list-type=2") != std::string::npos) {
      ++listCalls;
      if (noSuchBucketMode) {
        co_await sendError404("NoSuchBucket");
        co_return;
      }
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
      uint32_t maxKeys = 1000;
      if (auto mk = param("max-keys"); !mk.empty()) {
        maxKeys = static_cast<uint32_t>(std::stoul(mk));
      }
      std::vector<std::string> matched;
      for (const auto& [k, v] : objects) {
        if (k.starts_with(prefix) && (token.empty() || repeatContinuationToken || k > token)) {
          matched.push_back(k);
        }
      }
      size_t count = std::min<size_t>(matched.size(), maxKeys);
      bool truncated = repeatContinuationToken ? true : (count < matched.size());
      std::string nextToken;
      if (repeatContinuationToken) {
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

    if (noSuchBucketMode) {
      co_await sendError404("NoSuchBucket");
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

    if (method == kj::HttpMethod::GET) {
      log.push_back("GET:" + key);
      if (failNextGet500) {
        auto out = response.send(500, "Internal Server Error", respHeaders, uint64_t{0});
        co_return;
      }
      if (auto it = objects.find(key); it != objects.end()) {
        auto out = response.send(200, "OK", respHeaders, static_cast<uint64_t>(it->second.size()));
        co_await out->write(kj::StringPtr(it->second.data(), it->second.size()).asBytes());
        co_return;
      }
      co_await sendError404("NoSuchKey");
      co_return;
    }

    if (method == kj::HttpMethod::DELETE) {
      log.push_back("DELETE:" + key);
      if (!objects.erase(key)) {
        co_await sendError404("NoSuchKey");
        co_return;
      }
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

  const std::string target = "node-lost";
  const std::string sibling = "node-lost-2";
  const auto m1 = state::key(state::MemberKey{target, 1, state::MemberKey::REGISTRATION});
  const auto m2 = state::key(state::MemberKey{target, 1, state::MemberKey::HEARTBEAT});
  const auto m3 = state::key(state::MemberKey{target, 1, state::MemberKey::SUMMARY});
  const auto m4 = state::key(state::MemberKey{target, 1, state::MemberKey::DRAINING});
  const auto m5 = state::key(state::MemberKey{target, 1, state::MemberKey::SUSPECTS});
  // Probe and unknown extension beside valid heartbeat (Review Item 15).
  const auto probeKey = state::key(state::ProbeKey{target, state::ProbeKey::MEMBER, "abcdef012345-1"});
  const auto unknownExt = state::memberPrefix(target) + "future-extension";
  const auto du = state::key(state::DurableUsageKey{target});
  const auto hu1 = state::key(state::HourlyUsageKey{target, "2026-12-14T04"});
  const auto hu2 = state::key(state::HourlyUsageKey{target, "2026-12-14T05"});
  const auto sibM = state::key(state::MemberKey{sibling, 1, state::MemberKey::HEARTBEAT});
  const auto sibDu = state::key(state::DurableUsageKey{sibling});
  const auto retKey = state::key(state::RetiredNodeKey{target});

  for (const auto& k : {m1, m2, m3, m4, m5, probeKey, unknownExt, du, hu1, hu2, sibM, sibDu}) {
    s3.objects[k] = "{}";
  }

  ObjectStore store(cfg, network, timer);

  // Format 0 round-trip over S3 (Review Item 9)!
  {
    auto storeFmt0 = makeRetirementStore(store, 0);
    const std::string zeroNode = "node-fmt0";
    const Retirement r0{zeroNode, "format zero check", "ops", 100};
    auto res0 = retireVoluntaryNode(*storeFmt0, r0, VoluntaryDeparturePreconditions{true, true, true, true, true}).wait(ws);
    check(res0 == r0 && readRetirement(store, zeroNode, 0).wait(ws) == r0 && !mayRegister(*storeFmt0, zeroNode).wait(ws),
        "format 0 bucket round-trip over S3");
  }

  auto retStore = makeRetirementStore(store, 7, 2);  // pageSize=2 to exercise pagination on target
  check(mayRegister(*retStore, target).wait(ws), "unretired node may register");
  check(!readRetirement(store, target, 7).wait(ws).has_value(), "no retirement record yet");

  // Bare 404 (empty body) confirms absence via exact-prefix listPage!
  s3.bare404OnGetAndDelete = true;
  uint32_t listsBeforeBare = s3.listCalls;
  check(mayRegister(*retStore, target).wait(ws), "bare 404 confirmed absent via listPage");
  check(s3.listCalls == listsBeforeBare + 1, "bare 404 triggered exact-prefix listPage confirmation");
  s3.bare404OnGetAndDelete = false;

  // Authorized retirement via UnreachableProof: uncertain single-attempt createOnce -> ZERO deletes!
  s3.log.clear();
  FakeExclusion exclusion;
  exclusion.excludedAt[target] = 100;
  exclusion.views[target] = MembershipView{500, {MembershipLease{1, 400}}, false};
  s3.loseNextCreateReplyAfterWrite = true;
  const Retirement firstReq{target, "rack power loss", "ops-1", 1765692000000ULL};
  expectKjFailure([&] {
    retireUnreachableNode(*retStore, exclusion, firstReq, OperatorConfirmation{true, true}).wait(ws);
  }, "uncertain single-attempt create reply fails first attempt");

  for (const auto& entry : s3.log) {
    check(!entry.starts_with("DELETE:"), "no DELETE may run on uncertain create reply");
  }
  check(s3.objects.contains(retKey) && exclusion.excludedSinceMs(target).has_value(),
      "record persisted in S3 and exclusion stays active");
  check(!mayRegister(*retStore, target).wait(ws), "persisted record immediately blocks registration");

  // Retry returns original immutable record, deletes ONLY MemberKeys (across multiple pages) and
  // durable-usage, leaving probeKey, unknownExt, hourly usage and sibling untouched!
  const Retirement retryReq{target, "retry", "ops-2", 1765692099000ULL};
  auto recorded = retireUnreachableNode(*retStore, exclusion, retryReq, OperatorConfirmation{true, true}).wait(ws);
  check(recorded == firstReq && readRetirement(store, target, 7).wait(ws) == firstReq,
      "S3 retry returned original immutable record");

  for (const auto& removed : {m1, m2, m3, m4, m5, du}) {
    check(!s3.objects.contains(removed), "expected removed key: " + removed);
  }
  for (const auto& kept : {retKey, probeKey, unknownExt, hu1, hu2, sibM, sibDu}) {
    check(s3.objects.contains(kept), "expected preserved key (including probe/unknown/hourly/sibling): " + kept);
  }

  // Review Item 18: Real multi-page cleanup crossing the default 1,000-key page boundary (1,005 keys -> 2 pages)!
  {
    auto defaultStore = makeRetirementStore(store, 7);
    const std::string manyNode = "node-many-epochs";
    for (uint64_t ep = 1; ep <= 201; ++ep) {
      s3.objects[state::key(state::MemberKey{manyNode, ep, state::MemberKey::REGISTRATION})] = "{}";
      s3.objects[state::key(state::MemberKey{manyNode, ep, state::MemberKey::HEARTBEAT})] = "{}";
      s3.objects[state::key(state::MemberKey{manyNode, ep, state::MemberKey::DRAINING})] = "{}";
      s3.objects[state::key(state::MemberKey{manyNode, ep, state::MemberKey::SUSPECTS})] = "{}";
      s3.objects[state::key(state::MemberKey{manyNode, ep, state::MemberKey::SUMMARY})] = "{}";
    }  // 201 * 5 = 1,005 member keys
    const auto manyKeep = state::key(state::HourlyUsageKey{manyNode, "2026-12-14T07"});
    s3.objects[manyKeep] = "{}";
    uint32_t listsBefore = s3.listCalls;
    (void)retireVoluntaryNode(*defaultStore, Retirement{manyNode, "retire-many", "ops", 9000},
        VoluntaryDeparturePreconditions{true, true, true, true, true}).wait(ws);
    check(s3.listCalls - listsBefore == 2, "1,005 member keys crossed default 1,000-key page boundary in 2 pages");
    for (uint64_t ep = 1; ep <= 201; ++ep) {
      check(!s3.objects.contains(state::key(state::MemberKey{manyNode, ep, state::MemberKey::HEARTBEAT})),
          "all 1,005 member keys removed across page boundary");
    }
    check(s3.objects.contains(manyKeep), "hourly usage preserved across 1,005-key cleanup");
  }

  // Competing 409 where the key is not yet readable (404) must fail closed without cleanup!
  s3.return409OnNextCreate = true;
  expectKjFailure([&] {
    retireVoluntaryNode(*retStore, Retirement{sibling, "race", "ops-3", 1765692100000ULL},
        VoluntaryDeparturePreconditions{true, true, true, true, true}).wait(ws);
  }, "409 with absent read-back must fail closed");
  check(s3.objects.contains(sibM) && s3.objects.contains(sibDu),
      "failed 409 retirement did not delete sibling membership or durable usage");

  // Review Item 14: Corrupt/mismatched retirement record (wrong nodeId OR wrong format) MUST NOT be counted!
  {
    const std::string badNode = "node-mismatched";
    const auto badKey = state::key(state::RetiredNodeKey{badNode});
    const Shard badShard{NS1, 11};
    ShardWaitTracker tracker("node-1");
    tracker.observeTakeover(makeTerm(badShard, 1, "n0", 1, {badNode}, 1),
        Takeover{Takeover::WAITING, 2, 1, 1, 0, {badNode}});

    // Record naming wrong nodeId:
    s3.objects[badKey] = encodeRetirement(Retirement{"wrong-node", "lost", "ops", 1}, 7);
    expectKjFailure([&] { (void)mayRegister(*retStore, badNode).wait(ws); },
        "wrong-nodeId retirement record must fail closed");
    expectKjFailure([&] { (void)tracker.applyVerifiedRetirement(*retStore, badNode).wait(ws); },
        "wrong-nodeId record must not be counted by successor");
    check(tracker.waitingFor(badShard).has_value() && !tracker.readyToOpen(badShard, 2),
        "shard keeps waiting on wrong-nodeId record");

    // Record with wrong format number:
    s3.objects[badKey] = encodeRetirement(Retirement{badNode, "lost", "ops", 1}, 99);
    expectKjFailure([&] { (void)mayRegister(*retStore, badNode).wait(ws); },
        "wrong-format retirement record must fail closed");
    expectKjFailure([&] { (void)tracker.applyVerifiedRetirement(*retStore, badNode).wait(ws); },
        "wrong-format record must not be counted by successor");
    check(tracker.waitingFor(badShard).has_value() && !tracker.readyToOpen(badShard, 2),
        "shard keeps waiting on wrong-format record");
    s3.objects.erase(badKey);
  }

  // Review Item 7: 404 NoSuchBucket on retired()/mayRegister, readRetirement, AND DELETE cleanup MUST all fail!
  s3.noSuchBucketMode = true;
  expectKjFailure([&] { (void)mayRegister(*retStore, target).wait(ws); },
      "404 NoSuchBucket on mayRegister/retired must fail with storage error");
  expectKjFailure([&] { (void)readRetirement(store, target, 7).wait(ws); },
      "404 NoSuchBucket on readRetirement must fail with storage error");
  expectKjFailure([&] { retStore->removeDurableUsage(target).wait(ws); },
      "404 NoSuchBucket on DELETE removeDurableUsage must fail with storage error");
  expectKjFailure([&] { retStore->removeMembership(target).wait(ws); },
      "404 NoSuchBucket on removeMembership must fail with storage error");
  s3.noSuchBucketMode = false;

  // HTTP 500 on retired() must fail closed.
  s3.failNextGet500 = true;
  expectKjFailure([&] { (void)mayRegister(*retStore, target).wait(ws); }, "GET 500 must fail closed");
  s3.failNextGet500 = false;

  // Repeated continuation token (A -> B -> A) during membership removal must throw storage error!
  s3.objects[m1] = "{}";
  s3.repeatContinuationToken = true;
  expectKjFailure([&] {
    retStore->removeMembership(target).wait(ws);
  }, "A -> B -> A repeated continuation token must fail with storage error");
}

}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  auto& ws = io.waitScope;

  testPlacement();
  testWaitingAndFormatting();
  testRetirementCodec();
  testNoBypassOnPublicRetireNode(ws);
  testOperatorConfirmationLeaseExpiryAndCleanupRetry(ws);
  testDelayedRetirementAcrossRestartAndAtomicActivation(ws);
  testVoluntaryRetirementAndDeletedSettlement(ws);
  testTrackerRulesAndLifecycle(ws);
  testExhaustiveSchedules(ws);
  testObjectStoreIntegration(io);

  std::cout << "shard-state tests passed\n";
  return 0;
}
