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
#include <type_traits>
#include <utility>
#include <vector>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

// Compile-time interface enforcement (Review Items 1, 5, 24):
// - No public unchecked mutation method on RetirementStore.
// - WriteToken cannot be constructed, copied or moved by external callers.
// - markReplaced requires an explicit term number (no default 0).
// - makeRetirementStore uses the fixed 1,000-key membership listing page size.
template <typename S>
concept HasUncheckedCreateOnce = requires(S& s, Retirement r) { s.createOnce(r); };
template <typename S>
concept HasUncheckedRemoveMembership = requires(S& s, std::string id) { s.removeMembership(id); };
template <typename S>
concept HasUncheckedRemoveDurableUsage = requires(S& s, std::string id) { s.removeDurableUsage(id); };
template <typename S, typename T>
concept HasPublicTokenCreateOnce = requires(S& s, const T& tok, Retirement r) { s.createOnce(tok, r); };
template <typename T>
concept HasUnnumberedMarkReplaced = requires(T& t, Shard s) { t.markReplaced(s); };
template <typename S>
concept HasCustomPageSizeStore = requires(S& s, uint64_t fmt, uint32_t ps) { makeRetirementStore(s, fmt, ps); };

static_assert(!HasUncheckedCreateOnce<RetirementStore>);
static_assert(!HasUncheckedRemoveMembership<RetirementStore>);
static_assert(!HasUncheckedRemoveDurableUsage<RetirementStore>);
static_assert(!HasPublicTokenCreateOnce<RetirementStore, RetirementStore::WriteToken>);
static_assert(!std::is_default_constructible_v<RetirementStore::WriteToken>);
static_assert(!std::is_copy_constructible_v<RetirementStore::WriteToken>);
static_assert(!std::is_move_constructible_v<RetirementStore::WriteToken>);
static_assert(!HasUnnumberedMarkReplaced<ShardWaitTracker>);
static_assert(!HasCustomPageSizeStore<ObjectStore>);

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

template <typename F>
void expectStorageFailure(F&& fn, const std::string& message) {
  try {
    fn();
  } catch (const kj::Exception& e) {
    check(isStorageFailure(e), "EXPECTED isStorageFailure: " + message +
        " (got: " + std::string(e.getDescription().cStr()) + ")");
    return;
  }
  throw std::runtime_error("EXPECTED storage kj::Exception: " + message);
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
// Controllable in-memory fakes for RetirementStore, VoluntaryDepartureStore,
// NodeDirectory, EpochPublisher, and NodeExclusion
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
  bool timeoutCreateBeforePersist = false;
  bool failRetiredRead = false;
  bool failNextRetiredReadOnce = false;
  bool failRemoveMembership = false;
  bool failRemoveDurableUsage = false;

  // Pending delayed write that survived a caller timeout before persistence (Item 11 / 12)
  std::optional<Retirement> delayedInFlightCreate;

  // Optional async suspension gates (single-use per gate)
  kj::Maybe<kj::Promise<void>> suspendNextCreate;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onCreateSuspended;
  kj::Maybe<kj::Promise<void>> suspendCreateReplyAfterWrite;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onCreateReplySuspended;
  kj::Maybe<kj::Promise<void>> suspendNextRemoveDurableUsage;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onRemoveDurableUsageSuspended;
  kj::Maybe<kj::Promise<void>> suspendNextRetiredResult;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onRetiredResultSuspended;

  ~FakeRetirementStore() noexcept override {
    try {
      suspendNextCreate = kj::none;
      onCreateSuspended = kj::none;
      suspendCreateReplyAfterWrite = kj::none;
      onCreateReplySuspended = kj::none;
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

  // Lands a previously timed-out in-flight createOnce into the bucket (Item 11 / 12).
  void commitDelayedCreate() {
    check(delayedInFlightCreate.has_value(), "no delayed in-flight create to commit");
    auto req = std::move(*delayedInFlightCreate);
    delayedInFlightCreate.reset();
    retiredRecords.emplace(req.nodeId, std::move(req));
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

  std::set<uint64_t> listedEpochs(const std::string& nodeId) const {
    std::set<uint64_t> epochs;
    auto it = membershipKeys.find(nodeId);
    if (it == membershipKeys.end()) return epochs;
    for (const auto& k : it->second) {
      auto parsed = state::parseKey(k);
      if (!parsed || !std::holds_alternative<state::MemberKey>(*parsed)) continue;
      const auto& mk = std::get<state::MemberKey>(*parsed);
      if (mk.nodeId == nodeId) epochs.insert(mk.epoch);
    }
    return epochs;
  }

  kj::Promise<bool> retired(std::string nodeId) override {
    if (failNextRetiredReadOnce) {
      failNextRetiredReadOnce = false;
      failStorage("simulated one-shot retirement lookup error for " + nodeId);
    }
    if (failRetiredRead) failStorage("simulated retirement lookup error for " + nodeId);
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

protected:
  kj::Promise<Retirement> createOnce(const WriteToken&, Retirement request) override {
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
    if (timeoutCreateBeforePersist) {
      timeoutCreateBeforePersist = false;
      delayedInFlightCreate = request;
      auto err = storageFailure(kj::Exception::Type::FAILED,
          kj::str("simulated caller timeout before create persistence for ", request.nodeId.c_str()));
      markWriteOutcomeUnknown(err);
      kj::throwFatalException(kj::mv(err));
    }
    if (failCreateBeforeWrite) {
      failCreateBeforeWrite = false;
      failStorage("simulated store failure before persisting retirement for " + request.nodeId);
    }
    auto [it, inserted] = retiredRecords.emplace(request.nodeId, request);
    (void)inserted;
    KJ_IF_SOME(replyGate, suspendCreateReplyAfterWrite) {
      auto p = kj::mv(replyGate);
      suspendCreateReplyAfterWrite = kj::none;
      KJ_IF_SOME(sig, onCreateReplySuspended) {
        auto f = kj::mv(sig);
        onCreateReplySuspended = kj::none;
        f->fulfill();
      }
      co_await kj::mv(p);
    }
    if (loseCreateReplyAfterWrite) {
      loseCreateReplyAfterWrite = false;
      auto err = storageFailure(kj::Exception::Type::FAILED,
          kj::str("simulated lost reply after persisting retirement for ", request.nodeId.c_str()));
      markWriteOutcomeUnknown(err);
      kj::throwFatalException(kj::mv(err));
    }
    co_return it->second;
  }

  kj::Promise<void> removeMembership(const WriteToken&, std::string nodeId) override {
    ops.push_back("removeMembership:" + nodeId);
    if (!retiredRecords.contains(nodeId)) deletedBeforeRetirement = true;
    if (failRemoveMembership) {
      failRemoveMembership = false;
      failStorage("simulated membership delete error for " + nodeId);
    }
    membershipKeys.erase(nodeId);
    co_return;
  }

  kj::Promise<void> removeDurableUsage(const WriteToken&, std::string nodeId) override {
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
      failStorage("simulated durable-usage delete error for " + nodeId);
    }
    durableUsageNodes.erase(nodeId);
    co_return;
  }
};

class FakeVoluntaryDepartureStore final : public VoluntaryDepartureStore {
public:
  std::map<std::string, VoluntaryDepartureState> persisted;
  bool failNextSave = false;
  uint32_t saveCount = 0;
  uint32_t loadCount = 0;

  kj::Promise<std::optional<VoluntaryDepartureState>> load(std::string nodeId) override {
    ++loadCount;
    if (auto it = persisted.find(nodeId); it != persisted.end()) co_return it->second;
    co_return std::nullopt;
  }

  kj::Promise<void> save(std::string nodeId, VoluntaryDepartureState state) override {
    if (failNextSave) {
      failNextSave = false;
      failStorage("simulated local disk flush failure for " + nodeId);
    }
    ++saveCount;
    persisted[std::move(nodeId)] = std::move(state);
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
  uint32_t activateCalls = 0;
  bool fenced = false;
  bool directoryRetiredOverride = false;
  bool useDirectoryRetiredOverride = false;

  std::optional<std::string> boundNodeId() const override { return bound; }
  bool recorded(const state::NodeRegistration& reg) const override {
    return std::find(localHistory.begin(), localHistory.end(), reg) != localHistory.end();
  }
  kj::Promise<std::optional<state::NodeRegistration>> newest(std::string nodeId) override {
    if (bucketNewest && bucketNewest->nodeId == nodeId) co_return bucketNewest;
    co_return std::nullopt;
  }
  kj::Promise<bool> retired(std::string nodeId) override {
    if (useDirectoryRetiredOverride) co_return directoryRetiredOverride;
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
    ++activateCalls;
    if (fenced || !bound || *bound != reg.nodeId || !recorded(reg)) return false;
    if (bucketNewest && bucketNewest->nodeId == reg.nodeId && *bucketNewest != reg) return false;
    activated = reg;
    return true;
  }

private:
  FakeRetirementStore& store;
};

class FakeEpochPublisher final : public EpochPublisher {
public:
  FakeEpochPublisher(FakeRetirementStore& store, FakeNodeDirectory& dir)
      : store(store), dir(dir) {}

  uint32_t publishAttempts = 0;
  uint32_t publishCount = 0;
  bool extraFenceBroken = false;
  std::function<kj::Promise<void>(const state::NodeRegistration&)> afterPublishHook;

  bool fenceHeld(const state::NodeRegistration& reg) const override {
    return !dir.fenced && !extraFenceBroken &&
        (!dir.bound || *dir.bound == reg.nodeId);
  }

  kj::Promise<bool> publishIfFenced(const state::NodeRegistration& reg) override {
    ++publishAttempts;
    if (!fenceHeld(reg)) co_return false;
    ++publishCount;
    store.membershipKeys[reg.nodeId].insert(
        state::key(state::MemberKey{reg.nodeId, reg.epoch, state::MemberKey::REGISTRATION}));
    dir.bucketNewest = reg;
    if (afterPublishHook) {
      auto hook = afterPublishHook;
      co_await hook(reg);
    }
    co_return true;
  }

private:
  FakeRetirementStore& store;
  FakeNodeDirectory& dir;
};

class FakeExclusion final : public NodeExclusion {
public:
  std::map<std::string, uint64_t> excludedAt;
  std::map<std::string, MembershipView> views;
  // Optional dynamic derivation from FakeRetirementStore::membershipKeys (Item 12).
  FakeRetirementStore* dynamicStore = nullptr;
  std::map<uint64_t, uint64_t> epochExpiryMs;
  uint64_t dynamicNowMs = 0;

  std::set<std::string> durableNotified;
  std::set<uint64_t> lastObservedEpochs;
  uint32_t membershipReads = 0;

  std::optional<uint64_t> excludedSinceMs(const std::string& nodeId) const override {
    if (auto it = excludedAt.find(nodeId); it != excludedAt.end()) return it->second;
    return std::nullopt;
  }

  kj::Promise<MembershipView> currentMembership(std::string nodeId) override {
    ++membershipReads;
    if (dynamicStore != nullptr) {
      MembershipView view{};
      view.observedAtMs = dynamicNowMs;
      view.peerReachable = false;
      lastObservedEpochs = dynamicStore->listedEpochs(nodeId);
      for (uint64_t ep : lastObservedEpochs) {
        auto expIt = epochExpiryMs.find(ep);
        uint64_t exp = expIt != epochExpiryMs.end() ? expIt->second : 0;
        view.leases.push_back(MembershipLease{ep, exp});
      }
      co_return view;
    }
    if (auto it = views.find(nodeId); it != views.end()) co_return it->second;
    co_return MembershipView{};
  }

  void noteRetirementDurable(const std::string& nodeId) override {
    durableNotified.insert(nodeId);
    excludedAt.erase(nodeId);
  }
};

// Helper to prepare a fully drained persisted voluntary departure state for tests
// that are focusing on storage/pagination behavior rather than the drain flow itself.
void seedDrainedVoluntaryState(FakeVoluntaryDepartureStore& depStore, const std::string& nodeId) {
  VoluntaryDepartureState st{};
  st.departureIntentPersisted = true;
  st.partnerAppendsClosed = true;
  st.ownerAdmissionClosed = true;
  depStore.persisted[nodeId] = st;
}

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

  const auto solePrev = makeTerm(shard, 10, "sole-owner", 3, {}, 0);
  auto wSole1 = waiting(solePrev, Takeover{Takeover::WAITING, 11, 10, 1, 0, {"sole-owner"}});
  check(wSole1.has_value() && wSole1->required == 1 && wSole1->received == 0 &&
      wSole1->missing == std::vector<std::string>{"sole-owner"}, "sole holder explicit waitingFor");
  auto wSole2 = waiting(solePrev, Takeover{Takeover::WAITING, 11, 10, 1, 0, {}});
  check(wSole2.has_value() && wSole2->required == 1 && wSole2->received == 0 &&
      wSole2->missing == std::vector<std::string>{"sole-owner"}, "sole holder empty waitingFor still names owner");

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

  auto encodedZero = encodeRetirement(r, 0);
  check(decodeRetirement(encodedZero, 0) == r, "format 0 round-trip");
  check(!decodeRetirement(encodedZero, 1).has_value(), "wrong format 1 vs 0 must return nullopt");

  Retirement edges{"n1", "lost", "op", 0};
  check(decodeRetirement(encodeRetirement(edges, UINT64_MAX), UINT64_MAX) == edges, "max format and zero unixMs");
  edges.unixMs = UINT64_MAX;
  check(decodeRetirement(encodeRetirement(edges, 42), 42) == edges, "max unixMs");

  Retirement utf8Rec{"n1", std::string("disk failed \x01 \xE6\x95\x85\xE9\x9A\x9C"), "ops-\xE4\xB8\xAD", 77};
  check(decodeRetirement(encodeRetirement(utf8Rec, 1), 1) == utf8Rec, "control+utf8 round-trip");

  // Independent literal 1,024- and 1,025-byte inputs.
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

  auto withExtra = [&](const std::string& extraField) {
    return "{" + extraField + "," + encoded.substr(1);
  };
  check(decodeRetirement(withExtra(R"("extra":{"nested":[true,false,null,-1.5e+2,"ok"]})"), 1) == r,
      "unknown valid extension field ignored");
  check(decodeRetirement(withExtra(R"("ext":1,"ext":2)"), 1) == r,
      "repeated top-level unknown field must be ignored");
  check(decodeRetirement(withExtra(R"("ext":{"a":1,"a":2})"), 1) == r,
      "repeated nested unknown field must be ignored");
  check(decodeRetirement(withExtra("\"d\":" + std::string(63, '[') + "0" + std::string(63, ']')), 1) == r,
      "depth 64 accepted");
  check(!decodeRetirement(withExtra("\"d\":" + std::string(64, '[') + "0" + std::string(64, ']')), 1).has_value(),
      "depth 65 rejected");

  check(!decodeRetirement(withExtra(R"("reason":"dup")"), 1).has_value(), "duplicate reason rejected");
  check(!decodeRetirement(withExtra(R"("format":1)"), 1).has_value(), "duplicate format rejected");
  check(!decodeRetirement(withExtra(R"("nodeId":"node-7.az1")"), 1).has_value(), "duplicate nodeId rejected");
  check(!decodeRetirement(withExtra(R"("unixMs":"1")"), 1).has_value(), "duplicate unixMs rejected");
  check(!decodeRetirement(withExtra(R"("requestedBy":"op2")"), 1).has_value(), "duplicate requestedBy rejected");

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
  FakeVoluntaryDepartureStore depStore;

  ShardWaitTracker successor("node-c");
  successor.observeTakeover(prev, Takeover{Takeover::WAITING, 4, 3, 1, 0, {"node-b"}});

  const Retirement req{"node-b", "premature", "ops", 500};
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
    retireNode(store, req, VoluntaryDepartureProof{nullptr}).wait(ws);
  }, "null voluntary departure store must fail");
  expectKjFailure([&] {
    retireNode(store, req, VoluntaryDepartureProof{&depStore}).wait(ws);
  }, "voluntary retirement without persisted departure intent must fail");

  // Even with departure intent persisted, unfinished deleted-database reclamation still refuses.
  VoluntaryDepartureState incomplete{};
  incomplete.departureIntentPersisted = true;
  incomplete.partnerAppendsClosed = true;
  incomplete.ownerAdmissionClosed = true;
  incomplete.retainedDeletedDatabases.insert("del-db-1");
  depStore.persisted["node-b"] = incomplete;
  expectKjFailure([&] {
    retireNode(store, req, VoluntaryDepartureProof{&depStore}).wait(ws);
  }, "voluntary retirement with pending deleted-database reclamation must fail");

  check(store.retiredRecords.empty(), "no retirement record was created");
  check(!successor.applyVerifiedRetirement(store, "node-b").wait(ws),
      "successor cannot waive B without prerequisites satisfied");
  check(!successor.readyToOpen(shard, 4) &&
      successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR,
      "successor keeps waiting for B");
}

// ---------------------------------------------------------------------------
// 5. Operator prompt, confirmation, lease refresh, retry & cleanup failures
//    (including failing the post-cleanup lookup inside retireUnreachableNode: Item 17)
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

  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "unreachable peer with active renewed lease must refuse");
  check(store.retiredRecords.empty() && !store.membershipKeys["node-2"].empty() &&
      store.durableUsageNodes.contains("node-2"),
      "refused active-lease attempt changed nothing");

  exclusion.views["node-2"] = MembershipView{650, {MembershipLease{1, 600}}, false};
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "stale membership check predating exclusion must refuse");

  exclusion.views["node-2"] = MembershipView{1600, {MembershipLease{1, 0}}, false};
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "zero expiresAtMs lease must fail closed");

  // Renewed lease expires at t=1600.
  exclusion.views["node-2"] = MembershipView{1600, {MembershipLease{1, 1600}}, false};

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
  expectStorageFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "lost create reply must fail attempt 1");
  check(exclusion.membershipReads == readsBefore + 1, "attempt 1 read current membership");
  check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{700},
      "exclusion must stay active after lost reply");
  check(!exclusion.durableNotified.contains("node-2"), "noteRetirementDurable must not fire on lost reply");
  check(!store.membershipKeys["node-2"].empty() && store.durableUsageNodes.contains("node-2"),
      "cleanup must not run on uncertain create reply");

  // Attempt 2: interrupt removeMembership -> throws, exclusion stays active, durable-usage & hourly usage kept.
  exclusion.views["node-2"] = MembershipView{1650, {MembershipLease{1, 1600}}, false};
  store.failRemoveMembership = true;
  expectStorageFailure([&] {
    retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "retry-1", "ops-b", 1650}, OperatorConfirmation{true, true}).wait(ws);
  }, "interrupted removeMembership must fail attempt 2");
  check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{700} &&
      !exclusion.durableNotified.contains("node-2") &&
      store.durableUsageNodes.contains("node-2") && store.hourlyUsageFiles["node-2"].size() == 2,
      "interrupted membership cleanup keeps exclusion and remaining state");

  // Attempt 3: interrupt removeDurableUsage -> membership removed, throws before durable notification.
  exclusion.views["node-2"] = MembershipView{1680, {MembershipLease{1, 1600}}, false};
  store.failRemoveDurableUsage = true;
  expectStorageFailure([&] {
    retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "retry-2", "ops-c", 1680}, OperatorConfirmation{true, true}).wait(ws);
  }, "interrupted removeDurableUsage must fail attempt 3");
  check(!store.membershipKeys.contains("node-2") && store.durableUsageNodes.contains("node-2") &&
      !exclusion.durableNotified.contains("node-2") && store.hourlyUsageFiles["node-2"].size() == 2,
      "interrupted durable-usage cleanup leaves hourly usage intact and keeps exclusion");

  // Attempt 4 (Item 17): fail the post-cleanup mayRegister/retired lookup INSIDE retireUnreachableNode!
  // Cleanup (removeMembership + removeDurableUsage) completes, then the post-cleanup visibility
  // lookup fails -> exclusion MUST survive until a retry verifies startup rejects the id!
  exclusion.views["node-2"] = MembershipView{1690, {MembershipLease{1, 1600}}, false};
  store.failNextRetiredReadOnce = true;
  expectStorageFailure([&] {
    retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "retry-3", "ops-d", 1690}, OperatorConfirmation{true, true}).wait(ws);
  }, "failed post-cleanup lookup inside retireUnreachableNode must fail attempt 4");
  check(!store.membershipKeys.contains("node-2") && !store.durableUsageNodes.contains("node-2") &&
      store.hourlyUsageFiles["node-2"].size() == 2,
      "cleanup finished before post-cleanup lookup failed, keeping hourly usage");
  check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{700} &&
      !exclusion.durableNotified.contains("node-2"),
      "exclusion MUST survive post-cleanup retirement lookup failure before retry");

  // Standalone readers also fail closed with storage error when retired() fails.
  store.failRetiredRead = true;
  expectStorageFailure([&] { (void)mayRegister(store, "node-2").wait(ws); }, "failed retired lookup throws");
  expectStorageFailure([&] {
    (void)filterActiveMembers(store, {Member{"node-2", 1}}).wait(ws);
  }, "failed retired lookup in filterActiveMembers throws");
  store.failRetiredRead = false;

  // Attempt 5: clean retry succeeds, returns original immutable record (unixMs=1600),
  // verifies mayRegister == false, preserves hourly usage, and only now releases exclusion!
  exclusion.views["node-2"] = MembershipView{1700, {MembershipLease{1, 1600}}, false};
  auto recorded = retireUnreachableNode(store, exclusion,
      Retirement{"node-2", "retry-final", "operator-bob", 1700}, OperatorConfirmation{true, true}).wait(ws);
  check(exclusion.membershipReads == readsBefore + 5, "every retry rechecked current membership");
  check(recorded == req, "retry must return original immutable retirement record");
  check(store.retiredRecords.size() == 1, "exactly one retirement record exists");
  check(!store.membershipKeys.contains("node-2") && !store.durableUsageNodes.contains("node-2") &&
      store.hourlyUsageFiles["node-2"].size() == 2 && !store.deletedBeforeRetirement &&
      exclusion.durableNotified.contains("node-2") && !exclusion.excludedSinceMs("node-2").has_value(),
      "cleanup completed after retirement with hourly usage preserved and exclusion released");

  auto decisionText = formatRetirementDecision(recorded);
  check(decisionText.find("node-2") != std::string::npos &&
      decisionText.find("operator-alice") != std::string::npos &&
      decisionText.find("permanent host failure") != std::string::npos &&
      decisionText.find("1600") != std::string::npos,
      "decision text must display recorded decision");
}

// ---------------------------------------------------------------------------
// 6. Delayed retirement (timeout separated from persistence), fenced
//    publication, atomic activation, and epoch-scoped verification
//    (Review Items 3, 11, 19, 20)
// ---------------------------------------------------------------------------
void testDelayedRetirementFencedPublicationAndActivation(kj::WaitScope& ws) {
  const Shard shard{NS1, 3};
  const auto prev = makeTerm(shard, 1, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2

  // Case A1 (Item 11): True timeout BEFORE persistence under continuous exclusion,
  // checking exclusion, no publication, and shard refusal at EVERY transition
  // (in-flight -> after timeout / before persistence -> after delayed persistence -> after retry)!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    ShardWaitTracker successor("node-3");
    successor.observeTakeover(prev, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"node-2", "node-3"}});
    ShardWaitTracker ownTracker("node-2");
    const Shard ownedByTwo{NS2, 8};
    ownTracker.observeFirstTerm(ownedByTwo, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}});

    // Step 1: Dispatch retirement FIRST with createOnce suspended in flight.
    auto createGate = kj::newPromiseAndFulfiller<void>();
    auto createEntered = kj::newPromiseAndFulfiller<void>();
    store.suspendNextCreate = kj::mv(createGate.promise);
    store.onCreateSuspended = kj::mv(createEntered.fulfiller);
    store.timeoutCreateBeforePersist = true;
    auto retireTask = retireNode(store, Retirement{"node-2", "lost host", "ops", 1000},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}})
        .eagerlyEvaluate(nullptr);

    createEntered.promise.wait(ws);
    check(!store.ops.empty() && store.ops.back() == "createOnce:node-2",
        "retirement createOnce was dispatched first");
    check(!store.retiredRecords.contains("node-2"), "createOnce not yet persisted while suspended");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500},
        "exclusion active while createOnce in flight");
    check(!successor.applyVerifiedRetirement(store, "node-2").wait(ws) &&
        successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR &&
        !successor.checkRequest(shard).writesAllowed,
        "successor refuses writes while createOnce is suspended");

    // Step 2: Caller timeout fires BEFORE persistence!
    createGate.fulfiller->fulfill();
    expectStorageFailure([&] { (void)retireTask.wait(ws); },
        "caller timeout fires before in-flight create persists");
    check(!store.retiredRecords.contains("node-2") && store.delayedInFlightCreate.has_value(),
        "record is STILL absent after timeout because delayed store write has not landed yet");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500} &&
        !exclusion.durableNotified.contains("node-2"),
        "exclusion remains continuously active after timeout before persistence");
    check(!store.membershipKeys["node-2"].empty() && store.durableUsageNodes.contains("node-2"),
        "no cleanup ran on timeout");

    // During continuous exclusion, node-2 CANNOT publish epoch 2 or activate!
    NodeRegistrationGate excludedGate("node-2", "inst-2a", store, dir, &exclusion);
    check(!excludedGate.registerAndActivateEpoch(2, pub).wait(ws) &&
        pub.publishCount == 0 && !excludedGate.activeEpoch().has_value() &&
        !store.listedEpochs("node-2").contains(2),
        "excluded node cannot publish or activate epoch 2 after timeout");
    check(!successor.applyVerifiedRetirement(store, "node-2").wait(ws) &&
        successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR &&
        !successor.checkRequest(shard).writesAllowed,
        "successor STILL refuses writes after timeout before persistence");

    // Step 3: Delayed in-flight createOnce FINALLY lands in bucket AFTER timeout!
    store.commitDelayedCreate();
    check(store.retiredRecords.contains("node-2"), "delayed createOnce persisted after timeout");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500} &&
        !exclusion.durableNotified.contains("node-2"),
        "exclusion STILL stays active after delayed persistence until operator retry confirms");
    check(!excludedGate.registerAndActivateEpoch(2, pub).wait(ws) && pub.publishCount == 0,
        "node-2 still cannot register after delayed persistence");
    // Successor checks shard refusal BEFORE and AFTER observing the newly durable record:
    check(successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR &&
        !successor.checkRequest(shard).writesAllowed,
        "successor still refuses writes before polling retirement");
    check(successor.applyVerifiedRetirement(store, "node-2").wait(ws),
        "successor now verifies the delayed durable retirement record");
    auto waitAfterPersist = successor.waitingFor(shard);
    check(waitAfterPersist.has_value() && waitAfterPersist->received == 1 &&
        waitAfterPersist->missing == std::vector<std::string>{"node-3"} &&
        !successor.readyToOpen(shard, 2) &&
        successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR &&
        !successor.checkRequest(shard).writesAllowed,
        "after persistence successor counts node-2 once and STILL refuses writes until node-3 answers");
    // Node-2 itself observing the delayed durable record stops serving permanently:
    check(ownTracker.applyVerifiedRetirement(store, "node-2").wait(ws) &&
        ownTracker.selfRetired() &&
        ownTracker.checkRequest(ownedByTwo).action == ShardRequestAction::NOT_HELD &&
        !ownTracker.checkRequest(ownedByTwo).writesAllowed,
        "node-2 stops serving permanently once it sees the delayed durable record");

    // Step 4: Operator retries -> confirms single original record, cleans membership & durable usage,
    // keeps hourly usage, verifies mayRegister == false, and releases exclusion.
    exclusion.views["node-2"] = MembershipView{1100, {MembershipLease{1, 900}}, false};
    auto rec = retireNode(store, Retirement{"node-2", "retry", "ops", 1100},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    check(rec.unixMs == 1000 && !store.membershipKeys.contains("node-2") &&
        !store.durableUsageNodes.contains("node-2") && store.hourlyUsageFiles["node-2"].size() == 2 &&
        exclusion.durableNotified.contains("node-2") && !exclusion.excludedSinceMs("node-2").has_value(),
        "retry confirmed single record, cleaned up, kept hourly usage and released exclusion");

    // Even after exclusion is released, a restart attempt for epoch 2 is rejected by startup check!
    NodeRegistrationGate postReleaseGate("node-2", "inst-2b", store, dir, &exclusion);
    check(!postReleaseGate.registerAndActivateEpoch(2, pub).wait(ws) &&
        pub.publishCount == 0 && !postReleaseGate.activeEpoch().has_value() &&
        postReleaseGate.stoppedForGood(),
        "retired id cannot publish or register after exclusion release");
    check(!mayRegister(store, "node-2").wait(ws), "mayRegister stays false");
  }

  // Case A2: Defense-in-depth post-registration check when a concurrent publish
  // races with a retirement record landing between publish and activation (§12).
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    NodeRegistrationGate gate("node-2", "inst-race", store, dir, nullptr);
    auto postRegPause = kj::newPromiseAndFulfiller<void>();
    auto publishObserved = kj::newPromiseAndFulfiller<void>();
    pub.afterPublishHook = [&](const state::NodeRegistration&) -> kj::Promise<void> {
      publishObserved.fulfiller->fulfill();
      co_await kj::mv(postRegPause.promise);
    };
    auto restartTask = gate.registerAndActivateEpoch(2, pub).eagerlyEvaluate(nullptr);
    publishObserved.promise.wait(ws);
    check(!gate.activeEpoch().has_value(), "epoch 2 inactive before post-registration check");

    // Retirement lands while restartTask is paused right after publish!
    auto rec = retireNode(store, Retirement{"node-2", "lost", "ops", 1000},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    check(rec.unixMs == 1000, "retirement succeeded");

    postRegPause.fulfiller->fulfill();
    check(!restartTask.wait(ws) && !gate.activeEpoch().has_value() && gate.stoppedForGood(),
        "post-registration check must reject epoch 2 and stop node-2 for good");
    // Even if a late epoch-2 entry remains, filterActiveMembers omits node-2.
    store.membershipKeys["node-2"].insert(
        state::key(state::MemberKey{"node-2", 2, state::MemberKey::REGISTRATION}));
    check(filterActiveMembers(store, store.listedMembers()).wait(ws).empty(),
        "retired node ignored despite late epoch 2 membership entry");
  }

  // Case B (Item 3): Delay delivery of a NEGATIVE post-registration lookup for epoch 2 while
  // the node is suspended; exclude it, let its leases expire, retire it and release exclusion;
  // then resume the negative lookup. Atomic activateIfCurrent MUST reject activating the retired id!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;

    NodeRegistrationGate gate("node-2", "inst-2", store, dir, &exclusion);
    auto delayedLookupGate = kj::newPromiseAndFulfiller<void>();
    auto lookupEntered = kj::newPromiseAndFulfiller<void>();
    // Ensure directory.retired returns false here so we isolate the delayed
    // store.retired("node-2") lookup racing into atomic directory.activateIfCurrent!
    dir.useDirectoryRetiredOverride = true;
    dir.directoryRetiredOverride = false;

    pub.afterPublishHook = [&](const state::NodeRegistration&) -> kj::Promise<void> {
      store.suspendNextRetiredResult = kj::mv(delayedLookupGate.promise);
      store.onRetiredResultSuspended = kj::mv(lookupEntered.fulfiller);
      co_return;
    };
    auto regTask = gate.registerAndActivateEpoch(2, pub).eagerlyEvaluate(nullptr);

    lookupEntered.promise.wait(ws);
    check(!gate.activeEpoch().has_value(), "epoch 2 not yet active while lookup is suspended");

    exclusion.excludedAt["node-2"] = 1000;
    dir.fenced = true;
    exclusion.views["node-2"] = MembershipView{2000, {MembershipLease{1, 1500}, MembershipLease{2, 1900}}, false};
    auto rec = retireNode(store, Retirement{"node-2", "suspended-and-retired", "ops", 2000},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    check(rec.nodeId == "node-2" && !exclusion.excludedSinceMs("node-2").has_value(),
        "retirement is durable and exclusion has been released");

    delayedLookupGate.fulfiller->fulfill();
    bool activated = regTask.wait(ws);
    check(!activated && !gate.activeEpoch().has_value() && gate.stoppedForGood(),
        "atomic activateIfCurrent must prevent activating retired id after delayed negative lookup");
  }

  // Case C (Item 19): Delay delivery of the NEGATIVE PRE-publication lookup; suspend/fence
  // the node, exclude and retire it, finish cleanup, release exclusion, then resume!
  // Fenced publication MUST reject publishing any fresh membership record!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;

    NodeRegistrationGate gate("node-2", "inst-prepub", store, dir, &exclusion);
    auto delayedPrePubGate = kj::newPromiseAndFulfiller<void>();
    auto prePubEntered = kj::newPromiseAndFulfiller<void>();
    // Arm suspension on the pre-publication mayRegister(store, "node-2") lookup!
    store.suspendNextRetiredResult = kj::mv(delayedPrePubGate.promise);
    store.onRetiredResultSuspended = kj::mv(prePubEntered.fulfiller);

    auto regTask = gate.registerAndActivateEpoch(2, pub).eagerlyEvaluate(nullptr);
    prePubEntered.promise.wait(ws);
    check(pub.publishCount == 0 && !gate.activeEpoch().has_value(),
        "suspended before publication with zero publishes so far");

    // Suspend/fence node, exclude, wait out leases, retire, finish cleanup, AND release exclusion!
    dir.fenced = true;
    exclusion.excludedAt["node-2"] = 1000;
    exclusion.views["node-2"] = MembershipView{2000, {MembershipLease{1, 1500}}, false};
    auto rec = retireNode(store, Retirement{"node-2", "retired-during-prepub", "ops", 2000},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    check(rec.nodeId == "node-2" && !store.membershipKeys.contains("node-2") &&
        !store.durableUsageNodes.contains("node-2") && !exclusion.excludedSinceMs("node-2").has_value(),
        "retirement and cleanup completed and exclusion released before resuming");

    // Resume the delayed negative (`false`) pre-publication lookup!
    delayedPrePubGate.fulfiller->fulfill();
    bool activated = regTask.wait(ws);
    check(!activated && pub.publishAttempts == 0 && pub.publishCount == 0 &&
        !store.membershipKeys.contains("node-2") &&
        !gate.activeEpoch().has_value() && gate.stoppedForGood(),
        "fenced publication must prevent even dispatching publish after retirement & cleanup");
  }

  // Case D (Item 20): Publish epoch 2 while epoch 1 remains active; a background
  // verifyStillActive rejects epoch 1 and pauses on its second lookup; activate
  // epoch 2, then resume verification -> MUST NOT erase active epoch 2!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    NodeRegistrationGate gate("node-2", "inst-2", store, dir);

    // Activate epoch 1 first.
    check(gate.registerAndActivateEpoch(1, pub).wait(ws) &&
        gate.activeEpoch() == std::optional<uint64_t>{1}, "epoch 1 activated");

    // Start registering epoch 2: publish epoch 2 (updating dir.bucketNewest to 2)
    // and pause right after publication while gate.activeEpoch() is STILL 1!
    auto ep2Resume = kj::newPromiseAndFulfiller<void>();
    auto ep2Published = kj::newPromiseAndFulfiller<void>();
    pub.afterPublishHook = [&](const state::NodeRegistration&) -> kj::Promise<void> {
      ep2Published.fulfiller->fulfill();
      co_await kj::mv(ep2Resume.promise);
    };
    auto ep2Task = gate.registerAndActivateEpoch(2, pub).eagerlyEvaluate(nullptr);
    ep2Published.promise.wait(ws);
    pub.afterPublishHook = nullptr;
    check(gate.activeEpoch() == std::optional<uint64_t>{1} &&
        dir.bucketNewest == state::NodeRegistration{"node-2", "inst-2", 2},
        "epoch 2 published in bucket while epoch 1 still active");

    // Background verifyStillActive checks epoch 1: first store.retired returns false,
    // activateIfCurrent(epoch 1) returns false, and the second store.retired lookup PAUSES!
    // Arm suspension on the SECOND store.retired call by letting the first call finish first:
    // Wait: first call runs synchronously in FakeRetirementStore until we suspend the second!
    // We can trigger suspension cleanly by hooking activateIfCurrent? No, we have direct control:
    // suspend the FIRST retired call, resume it while arming the SECOND!
    auto firstRetGate = kj::newPromiseAndFulfiller<void>();
    auto firstRetEntered = kj::newPromiseAndFulfiller<void>();
    store.suspendNextRetiredResult = kj::mv(firstRetGate.promise);
    store.onRetiredResultSuspended = kj::mv(firstRetEntered.fulfiller);
    auto verifyTask = gate.verifyStillActive().eagerlyEvaluate(nullptr);
    firstRetEntered.promise.wait(ws);

    auto secondRetGate = kj::newPromiseAndFulfiller<void>();
    auto secondRetEntered = kj::newPromiseAndFulfiller<void>();
    store.suspendNextRetiredResult = kj::mv(secondRetGate.promise);
    store.onRetiredResultSuspended = kj::mv(secondRetEntered.fulfiller);
    firstRetGate.fulfiller->fulfill();
    // Now verifyTask rejected epoch 1 at activateIfCurrent and paused on its SECOND store.retired lookup!
    secondRetEntered.promise.wait(ws);
    check(!gate.activeEpoch().has_value(), "rejected epoch 1 was cleared immediately");

    // Activate epoch 2 while verifyTask is paused on its second lookup!
    ep2Resume.fulfiller->fulfill();
    check(ep2Task.wait(ws) && gate.activeEpoch() == std::optional<uint64_t>{2},
        "epoch 2 activated while background epoch-1 verification is paused");

    // Resume the paused background epoch-1 verification -> MUST NOT clear epoch 2!
    secondRetGate.fulfiller->fulfill();
    check(!verifyTask.wait(ws), "stale epoch-1 verification returns false");
    check(gate.activeEpoch() == std::optional<uint64_t>{2} && !gate.stoppedForGood(),
        "resuming stale epoch-1 verification must preserve active epoch 2");
    check(gate.verifyStillActive().wait(ws) && gate.activeEpoch() == std::optional<uint64_t>{2},
        "fresh verifyStillActive succeeds for active epoch 2");

    // Also test pausing on the FIRST lookup while epoch 2 is active and epoch 3 activates!
    auto ep3FirstGate = kj::newPromiseAndFulfiller<void>();
    auto ep3FirstEntered = kj::newPromiseAndFulfiller<void>();
    store.suspendNextRetiredResult = kj::mv(ep3FirstGate.promise);
    store.onRetiredResultSuspended = kj::mv(ep3FirstEntered.fulfiller);
    auto verify2Task = gate.verifyStillActive().eagerlyEvaluate(nullptr);
    ep3FirstEntered.promise.wait(ws);

    check(gate.registerAndActivateEpoch(3, pub).wait(ws) &&
        gate.activeEpoch() == std::optional<uint64_t>{3}, "epoch 3 activated");
    uint32_t activateCallsAfterEp3 = dir.activateCalls;
    ep3FirstGate.fulfiller->fulfill();
    check(!verify2Task.wait(ws) && gate.activeEpoch() == std::optional<uint64_t>{3} &&
        dir.activateCalls == activateCallsAfterEp3,
        "stale first-lookup verification for epoch 2 must short-circuit without checking stale epoch");
  }

  // Case E: Create fails BEFORE writing to bucket -> exclusion stays active & successor keeps waiting.
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    store.failCreateBeforeWrite = true;
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    expectStorageFailure([&] {
      retireUnreachableNode(store, exclusion,
          Retirement{"node-2", "lost", "ops", 1000}, OperatorConfirmation{true, true}).wait(ws);
    }, "failure before write fails");
    check(exclusion.excludedSinceMs("node-2") == std::optional<uint64_t>{500},
        "exclusion must stay active when create fails before write");

    NodeRegistrationGate gate("node-2", "inst-c", store, dir, &exclusion);
    check(!gate.registerAndActivateEpoch(2, pub).wait(ws) && pub.publishCount == 0,
        "new epoch must not publish or serve during exclusion even before retirement lands");

    ShardWaitTracker tracker("node-3");
    tracker.observeTakeover(prev, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"node-2", "node-3"}});
    check(!tracker.applyVerifiedRetirement(store, "node-2").wait(ws) && tracker.waitingFor(shard).has_value(),
        "successor keeps waiting without durable record");
  }
}

// ---------------------------------------------------------------------------
// 7. Voluntary departure: durable deleted-database settlement recovery across
//    restarts (Item 4) AND persisted departure intent preventing renewed
//    partnerless shard ownership after crash before bucket persistence (Item 21)
// ---------------------------------------------------------------------------
void testVoluntaryRetirementRestartAndDeletedSettlement(kj::WaitScope& ws) {
  // Planned restart / temporary absence keeps node id usable (epoch 2 activates cleanly).
  {
    FakeRetirementStore store;
    store.seedNode("node-5", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeVoluntaryDepartureStore depStore;

    NodeRegistrationGate gate("node-5", "inst-a", store, dir, nullptr, &depStore);
    check(gate.registerAndActivateEpoch(2, pub).wait(ws) &&
        gate.activeEpoch() == std::optional<uint64_t>{2} && gate.verifyStillActive().wait(ws),
        "planned restart without departure intent keeps node id usable");
  }

  // Scenario A (Item 4): Real persisted incomplete deleted-namespace settlement,
  // reloading durable state across MULTIPLE restarts and reclaiming a retained
  // database list locally WITHOUT uploading deleted data!
  {
    FakeRetirementStore store;
    store.seedNode("node-5", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeVoluntaryDepartureStore depStore;
    const Retirement req{"node-5", "decommission", "node-5", 2000};
    const Shard liveShard{NS1, 4};

    // Track everything actually uploaded to the bucket (deleted databases must NEVER appear here!).
    std::set<std::string> uploadedRecords;

    // Activate epoch 2 before voluntary departure begins.
    NodeRegistrationGate gate("node-5", "inst-a", store, dir, nullptr, &depStore);
    check(gate.registerAndActivateEpoch(2, pub).wait(ws), "initial epoch 2 active");

    // Process #1: start voluntary departure with 1 unsettled append, 1 live record,
    // 1 live owned shard, and 2 retained databases belonging to a deleted namespace.
    {
      VoluntaryDepartureController ctrl("node-5", depStore);
      check(!ctrl.recovered() && !ctrl.mayAcceptPartnerAppend() &&
          !ctrl.mayOpenOrOwnShard() && !ctrl.mayConfirmLocalWrite(),
          "controller must fail closed until recover() reloads durable local state");
      ctrl.recover().wait(ws);
      check(ctrl.recovered() && ctrl.mayAcceptPartnerAppend() &&
          ctrl.mayOpenOrOwnShard() && ctrl.mayConfirmLocalWrite(),
          "normal operation permitted before departure intent");

      ctrl.beginDeparture(/*unsettledAdmittedAppends=*/1,
          /*pendingLiveUploads=*/{"live-db-1"},
          /*retainedDeletedDatabases=*/{"del-ns-db-1"},
          /*liveOwnedShards=*/{liveShard}).wait(ws);
      check(!ctrl.mayAcceptPartnerAppend() && !ctrl.mayOpenOrOwnShard() && !ctrl.mayConfirmLocalWrite(),
          "beginDeparture closes partner appends, shard ownership and local writes");

      // Settle appends, upload ALL live data, and release ALL live owned shards.
      ctrl.settleAdmittedAppends(0).wait(ws);
      uploadedRecords.insert("live-db-1");
      ctrl.markLiveUploadComplete("live-db-1").wait(ws);
      ctrl.markOwnedShardReleased(liveShard).wait(ws);

      // Now a namespace is deleted AFTER all live uploads finished, adding a retained
      // database awaiting local reclamation (Review Item 4 exact order)!
      ctrl.recordRetainedDeletedDatabase("del-ns-db-2").wait(ws);

      // All live data is uploaded and released, but retainedDeletedDatabases is non-empty -> MUST REFUSE!
      expectKjFailure([&] {
        (void)ctrl.retire(store, req).wait(ws);
      }, "must refuse retirement while retained deleted-namespace databases await reclamation");
      check(store.retiredRecords.empty(), "no retirement record before deleted settlement completes");
    }  // Process #1 exits (all in-memory state destroyed!).

    // Process #2 (REAL RESTART): reconstruct fresh controller & tracker from persisted depStore!
    {
      VoluntaryDepartureController ctrl2("node-5", depStore);
      ctrl2.recover().wait(ws);
      // Calling beginDeparture() again after restart must NOT clobber persisted retainedDeletedDatabases!
      ctrl2.beginDeparture().wait(ws);
      check(ctrl2.state().departureIntentPersisted &&
          ctrl2.state().partnerAppendsClosed && ctrl2.state().ownerAdmissionClosed &&
          ctrl2.state().pendingLiveUploads.empty() && ctrl2.state().liveOwnedShards.empty() &&
          ctrl2.state().retainedDeletedDatabases == std::set<std::string>{"del-ns-db-1", "del-ns-db-2"},
          "restarted process reloaded durable departure state and retained deleted database list");
      check(!ctrl2.mayAcceptPartnerAppend() && !ctrl2.mayOpenOrOwnShard() && !ctrl2.mayConfirmLocalWrite(),
          "restarted process keeps partner appends and owner admission closed");

      ShardWaitTracker tracker2("node-5");
      check(tracker2.syncDepartureState(depStore).wait(ws) && tracker2.departureInProgress(),
          "restarted tracker loads persisted departure intent");
      tracker2.observeFirstTerm(Shard{NS2, 1}, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}});
      check(tracker2.checkRequest(Shard{NS2, 1}).action == ShardRequestAction::NOT_HELD &&
          !tracker2.checkRequest(Shard{NS2, 1}).writesAllowed,
          "restarted departing node cannot open new shards");

      // Still refuses retirement after restart while retained deleted databases remain!
      expectKjFailure([&] {
        (void)retireNode(store, req, VoluntaryDepartureProof{&depStore}).wait(ws);
      }, "must still refuse retirement after restart before reclamation completes");

      // Reclaim first deleted database locally (NO upload!).
      ctrl2.reclaimDeletedDatabase("del-ns-db-1").wait(ws);
      expectKjFailure([&] {
        (void)ctrl2.retire(store, req).wait(ws);
      }, "must still refuse retirement while second deleted database remains");
    }  // Process #2 crashes/exits after partial reclamation!

    // Process #3 (SECOND RESTART): reloads partial reclamation progress, reclaims final
    // deleted database locally (WITHOUT uploading deleted data), and retires cleanly!
    {
      VoluntaryDepartureController ctrl3("node-5", depStore);
      ctrl3.recover().wait(ws);
      check(ctrl3.state().retainedDeletedDatabases == std::set<std::string>{"del-ns-db-2"},
          "second restart preserved partial deleted-database reclamation progress");
      expectKjFailure([&] { (void)ctrl3.retire(store, req).wait(ws); },
          "still refuses while del-ns-db-2 remains");

      ctrl3.reclaimDeletedDatabase("del-ns-db-2").wait(ws);
      check(uploadedRecords == std::set<std::string>{"live-db-1"},
          "deleted databases were settled locally without uploading deleted data");

      auto rec = ctrl3.retire(store, req).wait(ws);
      check(rec == req && !store.deletedBeforeRetirement &&
          !store.membershipKeys.contains("node-5") && !store.durableUsageNodes.contains("node-5") &&
          store.hourlyUsageFiles["node-5"].size() == 2 && ctrl3.state().retirementDispatched,
          "voluntary retirement succeeded after durable deleted-data reclamation and cleaned up in order");
    }

    // Node seeing its own retirement stops for good and id cannot be reused.
    check(!gate.verifyStillActive().wait(ws) && gate.stoppedForGood() && !gate.activeEpoch().has_value(),
        "retired node stops for good when it reads its own record");
    check(!mayRegister(store, "node-5").wait(ws), "retired id cannot be reused");
  }

  // Scenario B (Item 21): A drains, persists departure intent, dispatches voluntary
  // retirement and CRASHES before bucket persistence; A restarts against an ABSENT
  // retirement record -> MUST NOT open a partnerless shard, confirm a local write,
  // or publish a new epoch before the in-flight retirement lands!
  {
    FakeRetirementStore store;
    store.seedNode("node-a", 1);
    FakeVoluntaryDepartureStore depStore;
    const Retirement reqA{"node-a", "voluntary-exit", "node-a", 3000};
    const Shard partnerlessShard{NS1, 19};

    // Process #1: drain cleanly.
    {
      VoluntaryDepartureController ctrlA("node-a", depStore);
      ctrlA.recover().wait(ws);
      ctrlA.beginDeparture().wait(ws);

      // If persisting retirementDispatched fails before dispatch, createOnce MUST NOT be sent!
      depStore.failNextSave = true;
      expectStorageFailure([&] {
        (void)retireNode(store, reqA, VoluntaryDepartureProof{&depStore}).wait(ws);
      }, "disk flush failure before dispatch must abort before createOnce");
      check(store.ops.empty() && !store.retiredRecords.contains("node-a"),
          "createOnce was never dispatched when retirementDispatched flush failed");
    }

    // Dispatch voluntary retirement with createOnce suspended in flight (NOT yet in bucket!).
    auto createGate = kj::newPromiseAndFulfiller<void>();
    auto createEntered = kj::newPromiseAndFulfiller<void>();
    store.suspendNextCreate = kj::mv(createGate.promise);
    store.onCreateSuspended = kj::mv(createEntered.fulfiller);
    auto retireTask = retireNode(store, reqA, VoluntaryDepartureProof{&depStore})
        .eagerlyEvaluate(nullptr);
    createEntered.promise.wait(ws);

    // Verify departure intent & retirementDispatched are durable BEFORE bucket persistence,
    // while cluster/retired-nodes/node-a is STILL ABSENT from the bucket!
    check(depStore.persisted["node-a"].departureIntentPersisted &&
        depStore.persisted["node-a"].ownerAdmissionClosed &&
        depStore.persisted["node-a"].retirementDispatched,
        "departure intent and retirementDispatched persisted before bucket createOnce");
    check(!store.retiredRecords.contains("node-a") && mayRegister(store, "node-a").wait(ws),
        "retirement record is still absent in bucket while createOnce is in flight");

    // Process #2 (CRASH & RESTART against ABSENT bucket record!):
    {
      VoluntaryDepartureController restartedCtrl("node-a", depStore);
      restartedCtrl.recover().wait(ws);
      check(!restartedCtrl.mayAcceptPartnerAppend() &&
          !restartedCtrl.mayOpenOrOwnShard() &&
          !restartedCtrl.mayConfirmLocalWrite(),
          "restarted node refuses partner appends, shard ownership and local writes against absent record");

      ShardWaitTracker restartedTracker("node-a");
      check(restartedTracker.syncDepartureState(depStore).wait(ws) &&
          restartedTracker.departureInProgress(),
          "restarted tracker loads persisted departure intent");

      // Attempt to open a partnerless shard (both first-term and takeover) -> MUST BE REFUSED!
      restartedTracker.observeFirstTerm(partnerlessShard, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}});
      check(restartedTracker.checkRequest(partnerlessShard).action == ShardRequestAction::NOT_HELD &&
          !restartedTracker.checkRequest(partnerlessShard).writesAllowed &&
          restartedTracker.retainedShardHistoryCount() == 0,
          "restarted departing node cannot open or record a partnerless first-term shard");
      auto solePrev = makeTerm(partnerlessShard, 1, "node-a", 1, {}, 0);
      auto waitAttempt = restartedTracker.observeTakeover(solePrev,
          Takeover{Takeover::WAITING, 2, 1, 1, 0, {"node-a"}});
      restartedTracker.observeTakeover(solePrev, Takeover{Takeover::OPEN, 2, 1, 0, 0, {}});
      check(!waitAttempt.has_value() && restartedTracker.allWaiting().empty() &&
          restartedTracker.retainedShardHistoryCount() == 0 &&
          restartedTracker.checkRequest(partnerlessShard).action == ShardRequestAction::NOT_HELD &&
          !restartedTracker.checkRequest(partnerlessShard).writesAllowed,
          "restarted departing node cannot reopen a partnerless shard or confirm local writes");

      // NodeRegistrationGate with departureStore also refuses registering a new epoch
      // once retirementDispatched is persisted, even while bucket record is absent!
      FakeNodeDirectory dirA(store);
      FakeEpochPublisher pubA(store, dirA);
      NodeRegistrationGate restartedGate("node-a", "inst-restart", store, dirA, nullptr, &depStore);
      check(!restartedGate.registerAndActivateEpoch(2, pubA).wait(ws) &&
          pubA.publishAttempts == 0 && pubA.publishCount == 0 && dirA.localHistory.empty() &&
          !restartedGate.activeEpoch().has_value() && restartedGate.stoppedForGood(),
          "restarted node with persisted retirementDispatched cannot prepare or publish a new epoch");
    }

    // Now the in-flight retirement lands in the bucket!
    createGate.fulfiller->fulfill();
    auto recorded = retireTask.wait(ws);
    check(recorded == reqA && store.retiredRecords.contains("node-a") &&
        !store.membershipKeys.contains("node-a"), "in-flight voluntary retirement landed cleanly");

    // Successor B safely counts retired sole holder A because A never opened or wrote after restart!
    ShardWaitTracker successorB("node-b");
    auto prevSoleA = makeTerm(partnerlessShard, 1, "node-a", 1, {}, 0);
    successorB.observeTakeover(prevSoleA, Takeover{Takeover::WAITING, 2, 1, 1, 0, {"node-a"}});
    check(successorB.applyVerifiedRetirement(store, "node-a").wait(ws) &&
        successorB.readyToOpen(partnerlessShard, 2) &&
        successorB.markOpened(partnerlessShard, 2),
        "successor B safely opens after retired sole holder A without lost writes");
  }

  // Every individual voluntary precondition field must be enforced on persisted state.
  {
    FakeRetirementStore store;
    FakeVoluntaryDepartureStore depStore;
    const Retirement req{"node-v", "check-fields", "node-v", 4000};
    for (int omit = 0; omit < 7; ++omit) {
      VoluntaryDepartureState st{};
      st.departureIntentPersisted = (omit != 0);
      st.partnerAppendsClosed = (omit != 1);
      st.ownerAdmissionClosed = (omit != 2);
      st.unsettledAdmittedAppends = (omit == 3) ? 1 : 0;
      if (omit == 4) st.pendingLiveUploads.insert("live-1");
      if (omit == 5) st.retainedDeletedDatabases.insert("del-1");
      if (omit == 6) st.liveOwnedShards.insert(Shard{NS1, 0});
      depStore.persisted["node-v"] = st;
      expectKjFailure([&] {
        (void)retireVoluntaryNode(store, depStore, req).wait(ws);
      }, "missing persisted voluntary precondition #" + std::to_string(omit));
    }
    check(store.retiredRecords.empty(), "none of the incomplete states created a retirement record");
  }
}

// ---------------------------------------------------------------------------
// 8. Tracker rules: first-term OPEN, P=3/C=2, term-required markReplaced/SUPERSEDED,
//    self-retirement with LIVE pending wait (Item 22), NAMESPACE_GONE, reclamation
//    (Items 2, 5, 6, 8, 16, 22)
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

  // Items 5, 16, 22: P=3/C=2 quorum, local partner upload gate, repeated WAITING updates,
  // zero/lower-term markReplaced & SUPERSEDED, sole-holder retirement, self-retirement with live wait!
  {
    const Shard shard4{NS1, 5};
    const auto prev4 = makeTerm(shard4, 4, "node-1", 1, {"node-2", "node-3", "node-4"}, 2);  // req = 2
    ShardWaitTracker tracker("node-3");

    auto w = tracker.observeTakeover(prev4, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-2", "node-3", "node-4"}});
    check(w.has_value() && w->required == 2 && w->received == 0 && w->missing.size() == 3,
        "4-node P=3 C=2 initial wait requires 2 answers");

    check(!tracker.recordPartnerAnswer(shard4, 5, "node-9", true), "unrelated partner ignored");
    check(tracker.waitingFor(shard4)->received == 0, "unrelated partner did not increment received");

    check(!tracker.recordPartnerAnswer(shard4, 5, "node-3", false), "local partner before upload ignored");
    check(tracker.recordPartnerAnswer(shard4, 5, "node-3", true), "local partner after upload counted");
    check(!tracker.recordPartnerAnswer(shard4, 5, "node-3", true), "local partner duplicate ignored");
    check(tracker.waitingFor(shard4)->received == 1 && !tracker.readyToOpen(shard4, 5),
        "1 of 2 answers still waiting");

    auto wMonotonic = tracker.observeTakeover(prev4,
        Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-2", "node-3", "node-4"}});
    check(wMonotonic.has_value() && wMonotonic->received == 1 &&
        (wMonotonic->missing == std::vector<std::string>{"node-2", "node-4"}),
        "repeated WAITING update preserves already-recorded local answer");

    tracker.notePeerTimeoutOrLeaseExpiry(shard4, "node-2");
    check(!tracker.readyToOpen(shard4, 5) && !tracker.markOpened(shard4, 5),
        "timeout/expiry must not waive missing partner");

    check(tracker.recordPartnerAnswer(shard4, 5, "node-2", true), "second partner answer counted");
    check(tracker.readyToOpen(shard4, 5) && !tracker.checkRequest(shard4).writesAllowed,
        "readyToOpen with 2/3 partners, writes still closed before markOpened");
    check(tracker.markOpened(shard4, 5) && tracker.checkRequest(shard4).writesAllowed,
        "shard4 opens after 2 of 3 partners answer");

    // Item 5: Unnumbered (term 0) AND delayed lower-term (term 6) replacement notifications
    // must be rejected / ignored for BOTH waiting term 7 AND opened term 7!
    const Shard s7{NS1, 7};
    const auto prev6 = makeTerm(s7, 6, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2
    tracker.observeTakeover(prev6, Takeover{Takeover::WAITING, 7, 6, 2, 0, {"node-2", "node-3"}});
    expectInvalidArg([&] { tracker.markReplaced(s7, 0); },
        "unnumbered markReplaced(0) must be rejected on waiting term 7");
    expectInvalidArg([&] {
      (void)tracker.observeTakeover(prev6, Takeover{Takeover::SUPERSEDED, 0, 6, 0, 0, {}});
    }, "unnumbered SUPERSEDED(0) must be rejected on waiting term 7");
    tracker.markReplaced(s7, 6);
    (void)tracker.observeTakeover(prev6, Takeover{Takeover::SUPERSEDED, 6, 6, 0, 0, {}});
    check(tracker.checkRequest(s7).action == ShardRequestAction::WAIT_ERROR &&
        tracker.waitingFor(s7).has_value() && tracker.waitingFor(s7)->candidate == 7,
        "unnumbered and delayed lower-term replacements must not clear waiting term 7");

    auto wUp = tracker.observeTakeover(prev6, Takeover{Takeover::WAITING, 7, 6, 2, 1, {"node-3"}});
    check(wUp.has_value() && wUp->received == 1, "valid update for term 7 still accepted");
    check(tracker.recordPartnerAnswer(s7, 7, "node-3", true) && tracker.markOpened(s7, 7),
        "term 7 opens cleanly after delayed replacements");
    expectInvalidArg([&] { tracker.markReplaced(s7, 0); },
        "unnumbered markReplaced(0) must be rejected on opened term 7");
    expectInvalidArg([&] {
      (void)tracker.observeTakeover(prev6, Takeover{Takeover::SUPERSEDED, 0, 6, 0, 0, {}});
    }, "unnumbered SUPERSEDED(0) must be rejected on opened term 7");
    tracker.markReplaced(s7, 6);
    (void)tracker.observeTakeover(prev6, Takeover{Takeover::SUPERSEDED, 6, 6, 0, 0, {}});
    check(tracker.checkRequest(s7).action == ShardRequestAction::SERVE &&
        tracker.checkRequest(s7).writesAllowed,
        "unnumbered and delayed lower-term replacements must not close opened term 7");

    // Late answer for a replaced candidate is ignored.
    const Shard sRep{NS1, 9};
    const auto prev8 = makeTerm(sRep, 8, "node-1", 1, {"node-2", "node-3"}, 1);
    tracker.observeTakeover(prev8, Takeover{Takeover::WAITING, 9, 8, 2, 0, {"node-2", "node-3"}});
    tracker.markReplaced(sRep, 9);
    check(!tracker.recordPartnerAnswer(sRep, 9, "node-2", true) &&
        tracker.checkRequest(sRep).action == ShardRequestAction::NOT_HELD,
        "late answer for replaced candidate is ignored");

    // Sole-holder release AND sole-holder retirement.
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
    (void)retireNode(soleStore, Retirement{"solo-2", "lost sole holder", "ops", 500},
        UnreachableProof{&soleExcl, OperatorConfirmation{true, true}}).wait(ws);
    check(tracker.applyVerifiedRetirement(soleStore, "solo-2").wait(ws) &&
        tracker.readyToOpen(soleShard2, 3) && tracker.markOpened(soleShard2, 3),
        "sole-holder retirement unblocks and opens waiting shard");

    // Item 22: Leave a LIVE pending wait active before self-retiring "node-3" so
    // self-retirement genuinely proves BOTH pending waits AND opened shards are cleared!
    const Shard pendingWaitBeforeSelfRetire{NS2, 9};
    const auto prevPending = makeTerm(pendingWaitBeforeSelfRetire, 1, "node-1", 1, {"node-2"}, 1);
    tracker.observeTakeover(prevPending, Takeover{Takeover::WAITING, 2, 1, 1, 0, {"node-2"}});
    check(tracker.allWaiting().size() == 1 &&
        tracker.waitingFor(pendingWaitBeforeSelfRetire).has_value() &&
        tracker.checkRequest(pendingWaitBeforeSelfRetire).action == ShardRequestAction::WAIT_ERROR &&
        tracker.checkRequest(soleShard1).action == ShardRequestAction::SERVE,
        "must have BOTH an active pending wait and an opened shard before self-retirement");

    FakeRetirementStore selfStore;
    selfStore.seedNode("node-3", 1);
    FakeExclusion selfExcl;
    selfExcl.excludedAt["node-3"] = 100;
    selfExcl.views["node-3"] = MembershipView{500, {MembershipLease{1, 400}}, false};
    (void)retireNode(selfStore, Retirement{"node-3", "self retired", "ops", 500},
        UnreachableProof{&selfExcl, OperatorConfirmation{true, true}}).wait(ws);
    check(tracker.applyVerifiedRetirement(selfStore, "node-3").wait(ws) &&
        tracker.selfRetired() && tracker.allWaiting().empty() &&
        !tracker.waitingFor(pendingWaitBeforeSelfRetire).has_value() &&
        tracker.checkRequest(pendingWaitBeforeSelfRetire).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(pendingWaitBeforeSelfRetire).writesAllowed &&
        tracker.checkRequest(soleShard1).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(soleShard1).writesAllowed,
        "self-retired node stops and clears both active pending waits and opened shards");

    // New takeovers after self-retirement must also be rejected.
    tracker.observeTakeover(prevPending, Takeover{Takeover::WAITING, 3, 1, 1, 0, {"node-2"}});
    tracker.observeFirstTerm(Shard{NS2, 10}, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}});
    check(tracker.allWaiting().empty() &&
        tracker.checkRequest(Shard{NS2, 10}).action == ShardRequestAction::NOT_HELD,
        "self-retired node refuses future waits and opens");
  }

  // Item 2: NAMESPACE_GONE immediately cancels ALL shards of that namespace regardless of term number!
  {
    const Shard shardA{NS1, 1};
    const Shard shardB{NS1, 2};
    const Shard otherNsShard{NS2, 1};
    ShardWaitTracker tracker("node-1");

    tracker.observeTakeover(makeTerm(shardA, 4, "n0", 1, {"n2"}, 1),
        Takeover{Takeover::OPEN, 5, 4, 1, 1, {}});
    tracker.observeTakeover(makeTerm(shardB, 3, "n0", 1, {"n2"}, 1),
        Takeover{Takeover::WAITING, 4, 3, 1, 0, {"n2"}});
    tracker.observeFirstTerm(otherNsShard, Takeover{Takeover::OPEN, 2, 0, 0, 0, {}});
    check(tracker.checkRequest(shardA).writesAllowed && tracker.checkRequest(otherNsShard).writesAllowed,
        "shardA and NS2 initially serving");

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

  // Item 8: Reclamation of per-shard watermarks and deleted-namespace tombstones.
  {
    ShardWaitTracker tracker("node-1");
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

    Shard liveShard{NS2, 77};
    tracker.observeFirstTerm(liveShard, Takeover{Takeover::OPEN, 4, 0, 0, 0, {}});
    tracker.reclaimShard(liveShard);
    check(tracker.checkRequest(liveShard).writesAllowed && tracker.retainedShardHistoryCount() == 1,
        "reclaimShard preserves active shard state");
  }
}

// ---------------------------------------------------------------------------
// 9. Exhaustive causal schedules separating dispatch, persistence, reply-loss/
//    timeout, removeMembership, and removeDurableUsage, deriving membership
//    (including epoch 9!) from store keys, deriving expected shard A opening
//    independently of readyToOpen, and checking BOTH shardA and shardB requests
//    and parsed statusJson() after EVERY event (Review Item 12)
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

  // Sweep 1: Enumerate ALL 9! / 5! = 3,024 legal causal schedules of:
  //   5-step causal retirement chain (0 < 1 < 2 < 3 < 4), separating persistence from reply loss:
  //     0: dispatch first retireNode (createOnce suspended BEFORE persisting)
  //     1: createOnce PERSISTS record in bucket (reply still suspended — NOT lost yet!)
  //     2: attempt 1 reply is LOST (throws storage failure; exclusion stays active; no cleanup!)
  //     3: operator retry confirms single record, rechecks derived membership (including epoch 9 if listed!),
  //        and completes removeMembership (paused before removeDurableUsage)
  //     4: removeDurableUsage completes and noteRetirementDurable fires
  //   4 concurrent events (any order):
  //     5: partner node-2 returns and finishes upload on shardA
  //     6: successor replacement on shardB (term 6) + stale WAITING(5)
  //     7: late membership create for node-3 (epoch 9, expired at 450)
  //     8: late membership delete for node-3 (epoch 1 heartbeat removed)
  std::array<int, 9> mask1{0, 0, 0, 0, 0, 1, 1, 1, 1};  // C(9,5) = 126 placements
  uint32_t schedules1 = 0;
  uint32_t schedulesSeeingEpoch9 = 0;
  do {
    std::array<int, 4> indep1{5, 6, 7, 8};              // 4! = 24 permutations
    do {
      std::array<int, 9> seq{};
      int chainIdx = 0, indepIdx = 0;
      for (int i = 0; i < 9; ++i) {
        seq[static_cast<size_t>(i)] = (mask1[static_cast<size_t>(i)] == 0)
            ? chainIdx++
            : indep1[static_cast<size_t>(indepIdx++)];
      }

      FakeRetirementStore store;
      store.seedNode("node-2", 1);
      store.seedNode("node-3", 1);
      store.seedNode("node-4", 1);

      FakeExclusion exclusion;
      exclusion.excludedAt["node-3"] = 100;
      exclusion.dynamicStore = &store;
      exclusion.epochExpiryMs[1] = 400;
      exclusion.epochExpiryMs[9] = 450;  // Expired before observedAtMs (500/600) so retry sees epoch 9!
      exclusion.dynamicNowMs = 500;

      ShardWaitTracker tracker("node-5");
      tracker.observeTakeover(prevA, Takeover{Takeover::WAITING, 3, 2, 2, 0, {"node-2", "node-3"}});
      tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}});

      bool n2Returned = false;
      bool n3RetiredDurable = false;
      bool n3CleanupFinished = false;
      bool shardBReplaced = false;
      bool shardAOpened = false;

      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> createFulfiller;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> replyLossFulfiller;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> replyEnteredFulfiller;
      kj::Maybe<kj::Promise<void>> replyEnteredPromise;
      kj::Maybe<kj::Promise<Retirement>> attempt1Task;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> durableUsageFulfiller;
      kj::Maybe<kj::Promise<Retirement>> retryTask;

      for (int ev : seq) {
        switch (ev) {
          case 0: {  // Dispatch attempt 1, suspended before persistence.
            auto preWrite = kj::newPromiseAndFulfiller<void>();
            auto preEntered = kj::newPromiseAndFulfiller<void>();
            auto postWrite = kj::newPromiseAndFulfiller<void>();
            auto postEntered = kj::newPromiseAndFulfiller<void>();
            store.suspendNextCreate = kj::mv(preWrite.promise);
            store.onCreateSuspended = kj::mv(preEntered.fulfiller);
            store.suspendCreateReplyAfterWrite = kj::mv(postWrite.promise);
            store.onCreateReplySuspended = kj::mv(postEntered.fulfiller);
            store.loseCreateReplyAfterWrite = true;
            createFulfiller = kj::mv(preWrite.fulfiller);
            replyLossFulfiller = kj::mv(postWrite.fulfiller);
            replyEnteredPromise = kj::mv(postEntered.promise);
            attempt1Task = retireNode(store, Retirement{"node-3", "lost", "ops-1", 500},
                UnreachableProof{&exclusion, OperatorConfirmation{true, true}})
                .eagerlyEvaluate(nullptr);
            preEntered.promise.wait(ws);
            check(!store.retiredRecords.contains("node-3"), "dispatch alone did not persist record");
            break;
          }
          case 1: {  // Record PERSISTS in bucket, reply STILL suspended (NOT lost yet!).
            KJ_ASSERT_NONNULL(createFulfiller)->fulfill();
            createFulfiller = kj::none;
            KJ_ASSERT_NONNULL(replyEnteredPromise).wait(ws);
            replyEnteredPromise = kj::none;
            n3RetiredDurable = true;
            check(store.retiredRecords.contains("node-3"), "record persisted at step 1");
            check(exclusion.excludedSinceMs("node-3").has_value() &&
                store.durableUsageNodes.contains("node-3"),
                "exclusion active and no cleanup while reply is still in flight");
            break;
          }
          case 2: {  // Reply is LOST (separate from persistence!).
            KJ_ASSERT_NONNULL(replyLossFulfiller)->fulfill();
            replyLossFulfiller = kj::none;
            expectStorageFailure([&] { (void)KJ_ASSERT_NONNULL(attempt1Task).wait(ws); },
                "first attempt fails when reply is lost");
            attempt1Task = kj::none;
            check(exclusion.excludedSinceMs("node-3").has_value() &&
                store.durableUsageNodes.contains("node-3"),
                "exclusion stays active and durable-usage untouched after lost reply");
            break;
          }
          case 3: {  // Operator retry confirms immutable record & removes membership, pauses before removeDurableUsage.
            auto paf = kj::newPromiseAndFulfiller<void>();
            auto entered = kj::newPromiseAndFulfiller<void>();
            store.suspendNextRemoveDurableUsage = kj::mv(paf.promise);
            store.onRemoveDurableUsageSuspended = kj::mv(entered.fulfiller);
            durableUsageFulfiller = kj::mv(paf.fulfiller);
            exclusion.dynamicNowMs = 600;
            retryTask = retireNode(store, Retirement{"node-3", "lost-retry", "ops-2", 600},
                UnreachableProof{&exclusion, OperatorConfirmation{true, true}})
                .eagerlyEvaluate(nullptr);
            entered.promise.wait(ws);
            check(!store.membershipKeys.contains("node-3") && store.durableUsageNodes.contains("node-3"),
                "retry removed all membership keys (including epoch 9 if present) and paused before durable-usage");
            check(exclusion.excludedSinceMs("node-3").has_value(),
                "exclusion still active before cleanup finishes");
            break;
          }
          case 4: {  // Complete removeDurableUsage and noteRetirementDurable.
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
          case 5:  // Partner node-2 returns and finishes upload on shardA.
            check(tracker.recordPartnerAnswer(shardA, 3, "node-2", true), "n2 answer accepted");
            n2Returned = true;
            break;
          case 6:  // Successor replacement on shardB.
            tracker.markReplaced(shardB, 6);
            shardBReplaced = true;
            tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}});
            break;
          case 7:  // Late membership create for node-3 (epoch 9).
            store.membershipKeys["node-3"].insert(
                state::key(state::MemberKey{"node-3", 9, state::MemberKey::REGISTRATION}));
            break;
          case 8:  // Late membership delete for node-3 (epoch 1 heartbeat).
            if (auto it = store.membershipKeys.find("node-3"); it != store.membershipKeys.end()) {
              it->second.erase(state::key(state::MemberKey{"node-3", 1, state::MemberKey::HEARTBEAT}));
              if (it->second.empty()) store.membershipKeys.erase(it);
            }
            break;
        }

        // Successor polls retirement state for node-3 after every step.
        bool sawRetired = tracker.applyVerifiedRetirement(store, "node-3").wait(ws);
        check(sawRetired == n3RetiredDurable, "successor observes retirement iff durable");

        // Independent opening model (NEVER derived from tracker.readyToOpen!):
        const bool expectedReadyA = (n2Returned && n3RetiredDurable);
        if (!shardAOpened) {
          check(tracker.readyToOpen(shardA, 3) == expectedReadyA,
              "readyToOpen(shardA) must match independent model (n2Returned && n3RetiredDurable)");
          if (expectedReadyA) {
            check(tracker.markOpened(shardA, 3), "shardA must open once independent model is ready");
            shardAOpened = true;
          }
        }

        // Verify BOTH shardA and shardB checkRequest() AND parsed statusJson() at EVERY step!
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

        auto listed = store.listedMembers();
        bool n3Listed = std::any_of(listed.begin(), listed.end(),
            [](const Member& m) { return m.nodeId == "node-3"; });
        auto filtered = filterActiveMembers(store, listed).wait(ws);
        bool n3Active = std::any_of(filtered.begin(), filtered.end(),
            [](const Member& m) { return m.nodeId == "node-3"; });
        check(n3Active == (n3Listed && !n3RetiredDurable),
            "derived membership filters out node-3 whenever retired even after late epoch 9 create");
        check(mayRegister(store, "node-3").wait(ws) == !n3RetiredDurable, "mayRegister matches durability");
        check(store.durableUsageNodes.contains("node-3") == !n3CleanupFinished,
            "durable-usage removed only at step 4");
        check(!store.deletedBeforeRetirement, "cleanup never precedes retirement");
        check(store.hourlyUsageFiles["node-3"].size() == 2 &&
            store.hourlyUsageFiles["node-2"].size() == 2 &&
            store.hourlyUsageFiles["node-4"].size() == 2,
            "hourly usage survives every step");
      }
      check(shardAOpened, "shardA must open by the end of every sweep-1 schedule");
      if (exclusion.lastObservedEpochs.contains(9)) ++schedulesSeeingEpoch9;
      ++schedules1;
    } while (std::next_permutation(indep1.begin(), indep1.end()));
  } while (std::next_permutation(mask1.begin(), mask1.end()));
  check(schedules1 == 3024, "expected all 3,024 causal schedules in sweep 1");
  check(schedulesSeeingEpoch9 > 0, "derived membership checks observed late epoch 9");

  // Also verify that if late epoch 9 has a STILL-ACTIVE lease, retry refuses even though epoch 1 expired!
  {
    FakeRetirementStore store;
    store.seedNode("node-3", 1);
    store.membershipKeys["node-3"].insert(
        state::key(state::MemberKey{"node-3", 9, state::MemberKey::REGISTRATION}));
    FakeExclusion exclusion;
    exclusion.excludedAt["node-3"] = 100;
    exclusion.dynamicStore = &store;
    exclusion.epochExpiryMs[1] = 400;
    exclusion.epochExpiryMs[9] = 900;  // Active at t=600!
    exclusion.dynamicNowMs = 600;
    expectKjFailure([&] {
      (void)retireNode(store, Retirement{"node-3", "live-ep9", "ops", 600},
          UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    }, "derived membership with live epoch 9 lease must refuse retirement");
    check(exclusion.lastObservedEpochs.contains(9) && store.retiredRecords.empty(),
        "live epoch 9 prevented retirement");
  }

  // Sweep 2: Without replacing shardB, exhaust ALL 8! / 5! = 336 causal schedules of
  // the opposite failure order — timeout BEFORE persistence followed by delayed persistence:
  //   0: dispatch attempt 1 (createOnce suspended)
  //   1: attempt 1 TIMES OUT BEFORE PERSISTENCE (record still absent; exclusion held!)
  //   2: delayed createOnce PERSISTS in bucket after timeout
  //   3: operator retry removes membership and pauses before removeDurableUsage
  //   4: removeDurableUsage finishes and noteRetirementDurable fires
  // interleaved with {5: partner n2 return, 6: timeout/expiry on n4, 7: unrelated partner n9},
  // deriving shardA opening independently and checking BOTH shardA and shardB requests at EVERY step!
  std::array<int, 8> mask2{0, 0, 0, 0, 0, 1, 1, 1};  // C(8,5) = 56 placements
  uint32_t schedules2 = 0;
  do {
    std::array<int, 3> indep2{5, 6, 7};              // 3! = 6 permutations
    do {
      std::array<int, 8> seq2{};
      int c = 0, ind = 0;
      for (int i = 0; i < 8; ++i) {
        seq2[static_cast<size_t>(i)] = (mask2[static_cast<size_t>(i)] == 0)
            ? c++
            : indep2[static_cast<size_t>(ind++)];
      }
      FakeRetirementStore store;
      store.seedNode("node-3", 1);
      FakeExclusion exclusion;
      exclusion.excludedAt["node-3"] = 100;
      exclusion.dynamicStore = &store;
      exclusion.epochExpiryMs[1] = 400;
      exclusion.dynamicNowMs = 500;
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
          store.timeoutCreateBeforePersist = true;
          createFulfiller = kj::mv(paf.fulfiller);
          attempt1Task = retireNode(store, Retirement{"node-3", "lost", "ops", 500},
              UnreachableProof{&exclusion, OperatorConfirmation{true, true}})
              .eagerlyEvaluate(nullptr);
          entered.promise.wait(ws);
        } else if (ev == 1) {
          KJ_ASSERT_NONNULL(createFulfiller)->fulfill();
          createFulfiller = kj::none;
          expectStorageFailure([&] { (void)KJ_ASSERT_NONNULL(attempt1Task).wait(ws); },
              "timeout before persistence");
          attempt1Task = kj::none;
          check(!store.retiredRecords.contains("node-3") && exclusion.excludedSinceMs("node-3").has_value(),
              "record still absent and exclusion held after timeout before persistence");
        } else if (ev == 2) {
          store.commitDelayedCreate();
          n3Durable = true;
          check(store.retiredRecords.contains("node-3") && exclusion.excludedSinceMs("node-3").has_value(),
              "delayed create landed while exclusion stays active");
        } else if (ev == 3) {
          auto paf = kj::newPromiseAndFulfiller<void>();
          auto entered = kj::newPromiseAndFulfiller<void>();
          store.suspendNextRemoveDurableUsage = kj::mv(paf.promise);
          store.onRemoveDurableUsageSuspended = kj::mv(entered.fulfiller);
          duFulfiller = kj::mv(paf.fulfiller);
          exclusion.dynamicNowMs = 600;
          retryTask = retireNode(store, Retirement{"node-3", "retry", "ops", 600},
              UnreachableProof{&exclusion, OperatorConfirmation{true, true}})
              .eagerlyEvaluate(nullptr);
          entered.promise.wait(ws);
        } else if (ev == 4) {
          KJ_ASSERT_NONNULL(duFulfiller)->fulfill();
          duFulfiller = kj::none;
          (void)KJ_ASSERT_NONNULL(retryTask).wait(ws);
          retryTask = kj::none;
        } else if (ev == 5) {
          check(tracker.recordPartnerAnswer(shardA, 3, "node-2", true), "n2 answer accepted");
          n2Returned = true;
        } else if (ev == 6) {
          tracker.notePeerTimeoutOrLeaseExpiry(shardB, "node-4");
        } else if (ev == 7) {
          check(!tracker.recordPartnerAnswer(shardB, 5, "unrelated-9", true), "unrelated ignored");
        }

        check(tracker.applyVerifiedRetirement(store, "node-3").wait(ws) == n3Durable,
            "sweep-2 retirement visibility matches durability");

        // Independent opening model for shardA!
        const bool expectedReadyA = (n2Returned && n3Durable);
        if (!shardAOpened) {
          check(tracker.readyToOpen(shardA, 3) == expectedReadyA,
              "sweep-2 readyToOpen(shardA) must match independent model");
          if (expectedReadyA) {
            check(tracker.markOpened(shardA, 3), "sweep-2 shardA opens once ready");
            shardAOpened = true;
          }
        }

        // Check BOTH shardA AND shardB requests AND statusJson() after EVERY event!
        std::vector<WaitingShard> expectedWaits;
        auto decA = tracker.checkRequest(shardA);
        if (shardAOpened) {
          check(decA.action == ShardRequestAction::SERVE && decA.writesAllowed,
              "sweep-2 opened shardA serves");
        } else {
          std::vector<std::string> missA;
          if (!n2Returned) missA.push_back("node-2");
          if (!n3Durable) missA.push_back("node-3");
          WaitingShard expA{shardA, 3, 2, 2, (n2Returned ? 1u : 0u) + (n3Durable ? 1u : 0u), missA};
          check(decA.action == ShardRequestAction::WAIT_ERROR && decA.httpStatus == 503 &&
              !decA.writesAllowed && decA.wait == expA,
              "sweep-2 shardA exact wait request decision");
          expectedWaits.push_back(expA);
        }

        std::vector<std::string> missB;
        if (!n3Durable) missB.push_back("node-3");
        missB.push_back("node-4");
        WaitingShard expB{shardB, 5, 4, 2, n3Durable ? 1u : 0u, missB};
        expectedWaits.push_back(expB);
        verifyTrackerStatusMatches(tracker, expectedWaits);
        auto decB = tracker.checkRequest(shardB);
        check(decB.action == ShardRequestAction::WAIT_ERROR && decB.httpStatus == 503 &&
            !decB.writesAllowed && decB.wait == expB,
            "sweep-2 shardB keeps waiting strictly for node-4 at every step");
      }
      check(shardAOpened, "shardA must open by the end of every sweep-2 schedule");
      ++schedules2;
    } while (std::next_permutation(indep2.begin(), indep2.end()));
  } while (std::next_permutation(mask2.begin(), mask2.end()));
  check(schedules2 == 336, "expected all 336 causal schedules in sweep 2");
}

// ---------------------------------------------------------------------------
// 10. End-to-end loopback HTTP S3 integration test
//     (Items 1, 7, 9, 14, 15, 18, 23, 24)
// ---------------------------------------------------------------------------
class MiniS3Service final : public kj::HttpService {
public:
  std::map<std::string, std::string> objects;
  std::vector<std::string> log;
  bool loseNextCreateReplyAfterWrite = false;
  bool return409OnNextCreate = false;
  bool repeatContinuationToken = false;
  bool noSuchBucketMode = false;
  bool noSuchBucketOnList = false;
  std::string noSuchBucketDeleteKey;
  bool bare404OnGetAndDelete = false;
  bool nested404XmlOnNextGet = false;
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
      if (noSuchBucketMode || noSuchBucketOnList) {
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
      if (nested404XmlOnNextGet) {
        nested404XmlOnNextGet = false;
        std::string xml = "<Error><Nested><Code>NoSuchKey</Code></Nested></Error>";
        auto out = response.send(404, "Not Found", respHeaders, static_cast<uint64_t>(xml.size()));
        co_await out->write(kj::StringPtr(xml.data(), xml.size()).asBytes());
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
      if (!noSuchBucketDeleteKey.empty() && key == noSuchBucketDeleteKey) {
        std::string xml = "<Error><Code>NoSuchBucket</Code></Error>";
        auto out = response.send(404, "Not Found", respHeaders, static_cast<uint64_t>(xml.size()));
        co_await out->write(kj::StringPtr(xml.data(), xml.size()).asBytes());
        co_return;
      }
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

  // Format 0 round-trip over S3 via retireNode(..., VoluntaryDepartureProof{...}) (Item 9).
  {
    auto storeFmt0 = makeRetirementStore(store, 0);
    FakeVoluntaryDepartureStore dep0;
    const std::string zeroNode = "node-fmt0";
    seedDrainedVoluntaryState(dep0, zeroNode);
    const Retirement r0{zeroNode, "format zero check", "ops", 100};
    auto res0 = retireNode(*storeFmt0, r0, VoluntaryDepartureProof{&dep0}).wait(ws);
    check(res0 == r0 && readRetirement(store, zeroNode, 0).wait(ws) == r0 && !mayRegister(*storeFmt0, zeroNode).wait(ws),
        "format 0 bucket round-trip over S3");
  }

  auto retStore = makeRetirementStore(store, 7);
  check(mayRegister(*retStore, target).wait(ws), "unretired node may register");
  check(!readRetirement(store, target, 7).wait(ws).has_value(), "no retirement record yet");

  // Bare 404 (empty body) confirms absence via exact-prefix listPage.
  s3.bare404OnGetAndDelete = true;
  uint32_t listsBeforeBare = s3.listCalls;
  check(mayRegister(*retStore, target).wait(ws), "bare 404 confirmed absent via listPage");
  check(s3.listCalls == listsBeforeBare + 1, "bare 404 triggered exact-prefix listPage confirmation");
  s3.bare404OnGetAndDelete = false;

  // Item 23: Nested XML <Error><Nested><Code>NoSuchKey</Code></Nested></Error> MUST NOT be
  // trusted as NoSuchKey by objectErrorCode; when the key actually exists, exact-prefix
  // confirmation detects it and fails with isStorageFailure!
  {
    const std::string presentNode = "node-nested-404";
    const auto presentKey = state::key(state::RetiredNodeKey{presentNode});
    s3.objects[presentKey] = encodeRetirement(Retirement{presentNode, "present", "ops", 1}, 7);
    s3.nested404XmlOnNextGet = true;
    uint32_t listsBeforeNested = s3.listCalls;
    expectStorageFailure([&] { (void)mayRegister(*retStore, presentNode).wait(ws); },
        "nested NoSuchKey XML must not mask an existing retirement record");
    check(s3.listCalls == listsBeforeNested + 1,
        "objectErrorCode rejected nested Code and triggered exact-prefix listPage check");
    s3.objects.erase(presentKey);
  }

  // Item 1: Exercise retireNode with UnreachableProof directly on ObjectStoreRetirementStore!
  s3.log.clear();
  FakeExclusion exclusion;
  exclusion.excludedAt[target] = 100;
  exclusion.views[target] = MembershipView{500, {MembershipLease{1, 400}}, false};
  s3.loseNextCreateReplyAfterWrite = true;
  const Retirement firstReq{target, "rack power loss", "ops-1", 1765692000000ULL};
  expectStorageFailure([&] {
    (void)retireNode(*retStore, firstReq,
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
  }, "uncertain single-attempt create reply fails first attempt via retireNode(UnreachableProof)");

  for (const auto& entry : s3.log) {
    check(!entry.starts_with("DELETE:"), "no DELETE may run on uncertain create reply");
  }
  check(s3.objects.contains(retKey) && exclusion.excludedSinceMs(target).has_value(),
      "record persisted in S3 and exclusion stays active");
  check(!mayRegister(*retStore, target).wait(ws), "persisted record immediately blocks registration");

  // Retry via retireNode(UnreachableProof) returns original immutable record, deletes ONLY
  // MemberKeys and durable-usage, leaving probeKey, unknownExt, hourly usage and sibling untouched!
  const Retirement retryReq{target, "retry", "ops-2", 1765692099000ULL};
  auto recorded = retireNode(*retStore, retryReq,
      UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
  check(recorded == firstReq && readRetirement(store, target, 7).wait(ws) == firstReq,
      "S3 retry returned original immutable record");

  for (const auto& removed : {m1, m2, m3, m4, m5, du}) {
    check(!s3.objects.contains(removed), "expected removed key: " + removed);
  }
  for (const auto& kept : {retKey, probeKey, unknownExt, hu1, hu2, sibM, sibDu}) {
    check(s3.objects.contains(kept), "expected preserved key (including probe/unknown/hourly/sibling): " + kept);
  }

  // Review Item 18: Real multi-page cleanup crossing the default 1,000-key page boundary
  // (1,005 member keys -> 2 pages), verifying EVERY SINGLE ONE of all 1,005 keys
  // (including registrations and summaries on page 2!) was removed!
  {
    auto defaultStore = makeRetirementStore(store, 7);
    FakeVoluntaryDepartureStore depMany;
    const std::string manyNode = "node-many-epochs";
    seedDrainedVoluntaryState(depMany, manyNode);
    std::vector<std::string> insertedMemberKeys;
    insertedMemberKeys.reserve(1005);
    for (uint64_t ep = 1; ep <= 201; ++ep) {
      for (auto kind : {state::MemberKey::REGISTRATION, state::MemberKey::HEARTBEAT,
                        state::MemberKey::DRAINING, state::MemberKey::SUSPECTS,
                        state::MemberKey::SUMMARY}) {
        auto k = state::key(state::MemberKey{manyNode, ep, kind});
        s3.objects[k] = "{}";
        insertedMemberKeys.push_back(std::move(k));
      }
    }
    check(insertedMemberKeys.size() == 1005, "seeded exact 1,005 member keys");
    const auto manyProbe = state::key(state::ProbeKey{manyNode, state::ProbeKey::MEMBER, "abcdef012345-9"});
    const auto manyKeep = state::key(state::HourlyUsageKey{manyNode, "2026-12-14T07"});
    s3.objects[manyProbe] = "{}";
    s3.objects[manyKeep] = "{}";

    uint32_t listsBefore = s3.listCalls;
    (void)retireNode(*defaultStore, Retirement{manyNode, "retire-many", "ops", 9000},
        VoluntaryDepartureProof{&depMany}).wait(ws);
    check(s3.listCalls - listsBefore == 2,
        "1,005 member keys + 1 probe crossed default 1,000-key page boundary in 2 pages");
    for (const auto& k : insertedMemberKeys) {
      check(!s3.objects.contains(k), "expected every one of 1,005 member keys removed across pages: " + k);
    }
    check(s3.objects.contains(manyProbe) && s3.objects.contains(manyKeep),
        "probe and hourly usage preserved across 1,005-key multi-page cleanup");
  }

  // Competing 409 where the key is not yet readable (404) must fail closed with storage error!
  {
    FakeVoluntaryDepartureStore depSib;
    seedDrainedVoluntaryState(depSib, sibling);
    s3.return409OnNextCreate = true;
    expectStorageFailure([&] {
      (void)retireNode(*retStore, Retirement{sibling, "race", "ops-3", 1765692100000ULL},
          VoluntaryDepartureProof{&depSib}).wait(ws);
    }, "409 with absent read-back must fail closed with storage error");
    check(s3.objects.contains(sibM) && s3.objects.contains(sibDu),
        "failed 409 retirement did not delete sibling membership or durable usage");
  }

  // Review Item 14: Corrupt/mismatched retirement record (wrong nodeId OR wrong format)
  // MUST fail closed with isStorageFailure and NOT be counted!
  {
    const std::string badNode = "node-mismatched";
    const auto badKey = state::key(state::RetiredNodeKey{badNode});
    const Shard badShard{NS1, 11};
    ShardWaitTracker tracker("node-1");
    tracker.observeTakeover(makeTerm(badShard, 1, "n0", 1, {badNode}, 1),
        Takeover{Takeover::WAITING, 2, 1, 1, 0, {badNode}});

    s3.objects[badKey] = encodeRetirement(Retirement{"wrong-node", "lost", "ops", 1}, 7);
    expectStorageFailure([&] { (void)mayRegister(*retStore, badNode).wait(ws); },
        "wrong-nodeId retirement record must fail closed with isStorageFailure");
    expectStorageFailure([&] { (void)tracker.applyVerifiedRetirement(*retStore, badNode).wait(ws); },
        "wrong-nodeId record must not be counted by successor");
    check(tracker.waitingFor(badShard).has_value() && !tracker.readyToOpen(badShard, 2),
        "shard keeps waiting on wrong-nodeId record");

    s3.objects[badKey] = encodeRetirement(Retirement{badNode, "lost", "ops", 1}, 99);
    expectStorageFailure([&] { (void)mayRegister(*retStore, badNode).wait(ws); },
        "wrong-format retirement record must fail closed with isStorageFailure");
    expectStorageFailure([&] { (void)tracker.applyVerifiedRetirement(*retStore, badNode).wait(ws); },
        "wrong-format record must not be counted by successor");
    check(tracker.waitingFor(badShard).has_value() && !tracker.readyToOpen(badShard, 2),
        "shard keeps waiting on wrong-format record");
    s3.objects.erase(badKey);
  }

  // Review Item 7: 404 NoSuchBucket on mayRegister/retired, readRetirement, removeMembership,
  // and DELETE removeDurableUsage MUST ALL throw isStorageFailure!
  {
    s3.noSuchBucketMode = true;
    expectStorageFailure([&] { (void)mayRegister(*retStore, target).wait(ws); },
        "404 NoSuchBucket on mayRegister/retired must fail with isStorageFailure");
    expectStorageFailure([&] { (void)readRetirement(store, target, 7).wait(ws); },
        "404 NoSuchBucket on readRetirement must fail with isStorageFailure");
    s3.noSuchBucketMode = false;

    // Trigger 404 NoSuchBucket specifically on DELETE durable-usage through authorized retireNode!
    FakeVoluntaryDepartureStore depDu;
    seedDrainedVoluntaryState(depDu, target);
    s3.noSuchBucketDeleteKey = du;
    expectStorageFailure([&] {
      (void)retireNode(*retStore, firstReq, VoluntaryDepartureProof{&depDu}).wait(ws);
    }, "404 NoSuchBucket on DELETE removeDurableUsage must fail with isStorageFailure");
    s3.noSuchBucketDeleteKey.clear();

    // Trigger 404 NoSuchBucket on listPage inside removeMembership!
    s3.noSuchBucketOnList = true;
    expectStorageFailure([&] {
      (void)retireNode(*retStore, firstReq, VoluntaryDepartureProof{&depDu}).wait(ws);
    }, "404 NoSuchBucket on listPage inside removeMembership must fail with isStorageFailure");
    s3.noSuchBucketOnList = false;

    // Trigger 404 NoSuchBucket specifically on DELETE a member key during removeMembership!
    s3.objects[m1] = "{}";
    s3.noSuchBucketDeleteKey = m1;
    expectStorageFailure([&] {
      (void)retireNode(*retStore, firstReq, VoluntaryDepartureProof{&depDu}).wait(ws);
    }, "404 NoSuchBucket on DELETE removeMembership must fail with isStorageFailure");
    s3.noSuchBucketDeleteKey.clear();
  }

  // HTTP 500 on retired() must fail closed with isStorageFailure.
  s3.failNextGet500 = true;
  expectStorageFailure([&] { (void)mayRegister(*retStore, target).wait(ws); },
      "GET 500 must fail closed with isStorageFailure");
  s3.failNextGet500 = false;

  // Repeated continuation token (A -> B -> A) during authorized membership cleanup must throw isStorageFailure!
  {
    FakeVoluntaryDepartureStore depLoop;
    seedDrainedVoluntaryState(depLoop, target);
    s3.objects[m1] = "{}";
    s3.repeatContinuationToken = true;
    expectStorageFailure([&] {
      (void)retireNode(*retStore, firstReq, VoluntaryDepartureProof{&depLoop}).wait(ws);
    }, "A -> B -> A repeated continuation token must fail with isStorageFailure");
    s3.repeatContinuationToken = false;
  }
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
  testDelayedRetirementFencedPublicationAndActivation(ws);
  testVoluntaryRetirementRestartAndDeletedSettlement(ws);
  testTrackerRulesAndLifecycle(ws);
  testExhaustiveSchedules(ws);
  testObjectStoreIntegration(io);

  std::cout << "shard-state tests passed\n";
  return 0;
}
