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
#include <deque>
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

// Compile-time interface enforcement (Review Items 1, 5, 21, 24):
// - No public unchecked mutation method on RetirementStore.
// - WriteToken cannot be constructed, copied or moved by external callers.
// - markReplaced requires an explicit term number (no default 0).
// - makeRetirementStore uses the fixed 1,000-key membership listing page size.
// - NodeRegistrationGate and ShardWaitTracker require VoluntaryDepartureStore&.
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
static_assert(!std::is_constructible_v<NodeRegistrationGate,
    std::string, std::string, RetirementStore&, state::NodeDirectory&>);
static_assert(!std::is_default_constructible_v<ShardWaitTracker>);
static_assert(!std::is_constructible_v<ShardWaitTracker, std::string>);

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
// VoluntaryDepartureIO, NodeDirectory, EpochPublisher, and NodeExclusion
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
  uint32_t retiredCalls = 0;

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
    ++retiredCalls;
    if (failNextRetiredReadOnce) {
      failNextRetiredReadOnce = false;
      failStorage("simulated one-shot retirement lookup error for " + nodeId);
    }
    if (failRetiredRead) failStorage("simulated retirement lookup error for " + nodeId);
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

// Serialized per-node in-memory VoluntaryDepartureStore with fault injection and
// suspension hooks for testing Items 4, 21, 25, 26, 27, 28.
class FakeVoluntaryDepartureStore final : public VoluntaryDepartureStore {
public:
  std::map<std::string, VoluntaryDepartureState> persisted;
  bool failNextUpdate = false;
  uint32_t saveCount = 0;
  uint32_t loadCount = 0;

  kj::Maybe<kj::Promise<void>> suspendNextLoad;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onLoadSuspended;
  kj::Maybe<kj::Promise<void>> suspendNextUpdate;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onUpdateSuspended;

  ~FakeVoluntaryDepartureStore() noexcept override {
    try {
      suspendNextLoad = kj::none;
      onLoadSuspended = kj::none;
      suspendNextUpdate = kj::none;
      onUpdateSuspended = kj::none;
      nodeLocks.clear();
    } catch (...) {}
  }

  kj::Promise<std::optional<VoluntaryDepartureState>> load(std::string nodeId) override {
    ++loadCount;
    std::optional<VoluntaryDepartureState> snapshot;
    if (auto it = persisted.find(nodeId); it != persisted.end()) snapshot = it->second;
    KJ_IF_SOME(gate, suspendNextLoad) {
      auto p = kj::mv(gate);
      suspendNextLoad = kj::none;
      KJ_IF_SOME(sig, onLoadSuspended) {
        auto f = kj::mv(sig);
        onLoadSuspended = kj::none;
        f->fulfill();
      }
      co_await kj::mv(p);
    }
    co_return snapshot;
  }

  kj::Promise<VoluntaryDepartureState> update(
      std::string nodeId, std::function<void(VoluntaryDepartureState&)> transform) override {
    auto& lock = nodeLocks[nodeId];
    while (lock.locked) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      lock.waiters.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    lock.locked = true;
    struct Unlocker {
      NodeLock* lock;
      ~Unlocker() {
        lock->locked = false;
        while (!lock->waiters.empty()) {
          auto next = kj::mv(lock->waiters.front());
          lock->waiters.pop_front();
          if (next->isWaiting()) {
            next->fulfill();
            return;
          }
        }
      }
    } unlockGuard{&lock};

    VoluntaryDepartureState before;
    if (auto it = persisted.find(nodeId); it != persisted.end()) before = it->second;
    VoluntaryDepartureState next = before;
    transform(next);

    // Enforce monotonic flags on persisted voluntary departure state.
    if (before.departureIntentPersisted) next.departureIntentPersisted = true;
    if (before.partnerAppendsClosed) next.partnerAppendsClosed = true;
    if (before.ownerAdmissionClosed) next.ownerAdmissionClosed = true;
    if (before.retirementDispatched) next.retirementDispatched = true;

    KJ_IF_SOME(gate, suspendNextUpdate) {
      auto p = kj::mv(gate);
      suspendNextUpdate = kj::none;
      KJ_IF_SOME(sig, onUpdateSuspended) {
        auto f = kj::mv(sig);
        onUpdateSuspended = kj::none;
        f->fulfill();
      }
      co_await kj::mv(p);
    }
    if (failNextUpdate) {
      failNextUpdate = false;
      failStorage("simulated local disk flush failure for " + nodeId);
    }
    ++saveCount;
    persisted[nodeId] = next;
    co_return next;
  }

private:
  struct NodeLock {
    bool locked = false;
    std::deque<kj::Own<kj::PromiseFulfiller<void>>> waiters;
  };
  std::map<std::string, NodeLock> nodeLocks;
};

// Real VoluntaryDepartureIO sink observing ACTUAL upload, local reclamation and
// release attempts (Item 4, Item 26, Item 27).
class FakeVoluntaryDepartureIO final : public VoluntaryDepartureIO {
public:
  std::vector<std::string> uploaded;
  std::vector<std::string> reclaimed;
  std::vector<Shard> released;
  std::string failReclaimFor;
  kj::Maybe<kj::Promise<void>> suspendNextUpload;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> onUploadSuspended;

  ~FakeVoluntaryDepartureIO() noexcept override {
    try {
      suspendNextUpload = kj::none;
      onUploadSuspended = kj::none;
    } catch (...) {}
  }

  kj::Promise<void> uploadLiveRecord(std::string recordId) override {
    uploaded.push_back(recordId);
    KJ_IF_SOME(gate, suspendNextUpload) {
      auto p = kj::mv(gate);
      suspendNextUpload = kj::none;
      KJ_IF_SOME(sig, onUploadSuspended) {
        auto f = kj::mv(sig);
        onUploadSuspended = kj::none;
        f->fulfill();
      }
      co_await kj::mv(p);
    }
    co_return;
  }

  kj::Promise<void> reclaimDeletedDatabase(std::string databaseId) override {
    if (!failReclaimFor.empty() && databaseId == failReclaimFor) {
      failStorage("simulated crash during local deleted-database reclamation of " + databaseId);
    }
    reclaimed.push_back(std::move(databaseId));
    co_return;
  }

  kj::Promise<void> releaseOwnedShard(Shard shard) override {
    released.push_back(std::move(shard));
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

void seedDrainedVoluntaryState(FakeVoluntaryDepartureStore& depStore, const std::string& nodeId) {
  VoluntaryDepartureState st{};
  st.departureIntentPersisted = true;
  st.partnerAppendsClosed = true;
  st.ownerAdmissionClosed = true;
  depStore.persisted[nodeId] = st;
}

ShardWaitTracker makeRecoveredTracker(
    const std::string& nodeId, VoluntaryDepartureStore& depStore, kj::WaitScope& ws) {
  ShardWaitTracker tracker(nodeId, depStore, 1);
  tracker.recoverAdmissionState().wait(ws);
  return tracker;
}

// ---------------------------------------------------------------------------
// 1. Placement tests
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

  for (auto st : {Takeover::OPEN, Takeover::SUPERSEDED, Takeover::INELIGIBLE, Takeover::NAMESPACE_GONE,
           Takeover::UNCHANGED}) {
    Takeover t{st, 8, 7, 2, 2, {}, 1};
    check(!waiting(prev3, t).has_value(), "non-WAITING status must return nullopt");
  }

  Takeover waitOne{Takeover::WAITING, 8, 7, 2, 1, {"node-c"}, 1};
  auto w1 = waiting(prev3, waitOne);
  check(w1.has_value(), "expected waiting shard");
  check(w1->shard == shard && w1->candidate == 8 && w1->lastOpen == 7 &&
      w1->required == 2 && w1->received == 1 && w1->missing == std::vector<std::string>{"node-c"},
      "waiting shard fields mismatch");

  Takeover withUnrelated{Takeover::WAITING, 8, 7, 2, 1, {"node-c", "node-b", "unrelated-9"}, 1};
  auto wUnrel = waiting(prev3, withUnrelated);
  check(wUnrel.has_value(), "expected waiting shard with unrelated stripped");
  check(wUnrel->received == 0, "unrelated partner answer must not be counted");
  check((wUnrel->missing == std::vector<std::string>{"node-b", "node-c"}),
      "missing list must preserve recorded partner order and drop unrelated ids");

  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 7, 2, 0, {"node-c"}, 1});
  }, "inconsistent waitingFor omitting unanswered partner");
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 7, 2, 2, {"unrelated-9"}, 1});
  }, "WAITING with zero recorded partners missing");
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 6, 2, 1, {"node-c"}, 1});
  }, "mismatched lastOpen");
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 7, 7, 2, 1, {"node-c"}, 1});
  }, "candidate <= lastOpen");
  expectInvalidArg([&] {
    (void)waiting(prev3, Takeover{Takeover::WAITING, 8, 7, 1, 0, {"node-b", "node-c"}, 1});
  }, "required count disagreeing with previous term");

  const auto solePrev = makeTerm(shard, 10, "sole-owner", 3, {}, 0);
  auto wSole1 = waiting(solePrev, Takeover{Takeover::WAITING, 11, 10, 1, 0, {"sole-owner"}, 1});
  check(wSole1.has_value() && wSole1->required == 1 && wSole1->received == 0 &&
      wSole1->missing == std::vector<std::string>{"sole-owner"}, "sole holder explicit waitingFor");
  auto wSole2 = waiting(solePrev, Takeover{Takeover::WAITING, 11, 10, 1, 0, {}, 1});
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
// 3. Retirement JSON codec tests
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
  const auto prev = makeTerm(shard, 3, "node-a", 1, {"node-b"}, 1);
  FakeRetirementStore store;
  store.seedNode("node-b", 1);
  FakeExclusion exclusion;
  exclusion.views["node-b"] = MembershipView{500, {MembershipLease{1, 1000}}, false};
  FakeVoluntaryDepartureStore depStore;

  auto successor = makeRecoveredTracker("node-c", depStore, ws);
  {
    using Chain = ShardWaitTracker::Chain;
    const Shard other{NS2, 1};
    successor.observeChain(shard, Chain::DAMAGED);
    successor.observeChain(other, Chain::EXHAUSTED);
    check(successor.affected(Chain::DAMAGED) == std::vector{shard}, "lost damage report");
    successor.observeChain(shard, Chain::HEALTHY);
    check(successor.affected(Chain::DAMAGED).empty() &&
        successor.affected(Chain::EXHAUSTED) == std::vector{other}, "recheck crossed namespaces");
    successor.observeNamespaceDeleted(NS2);
    successor.observeChain(other, Chain::DAMAGED);
    check(successor.affected(Chain::DAMAGED).empty() &&
        successor.affected(Chain::EXHAUSTED).empty(), "reported a deleted namespace");
  }
  successor.observeTakeover(prev, Takeover{Takeover::WAITING, 4, 3, 1, 0, {"node-b"}, 1});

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

  exclusion.views["node-2"] = MembershipView{500, {MembershipLease{1, 1000}}, false};
  expectKjFailure([&] {
    retireUnreachableNode(store, exclusion, req, OperatorConfirmation{true, true}).wait(ws);
  }, "peer silence without exclusion must refuse");
  check(store.retiredRecords.empty(), "refused without exclusion wrote no record");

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

  // Attempt 1: lost create reply after write.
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

  // Attempt 2: interrupt removeMembership.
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

  // Attempt 3: interrupt removeDurableUsage.
  exclusion.views["node-2"] = MembershipView{1680, {MembershipLease{1, 1600}}, false};
  store.failRemoveDurableUsage = true;
  expectStorageFailure([&] {
    retireUnreachableNode(store, exclusion,
        Retirement{"node-2", "retry-2", "ops-c", 1680}, OperatorConfirmation{true, true}).wait(ws);
  }, "interrupted removeDurableUsage must fail attempt 3");
  check(!store.membershipKeys.contains("node-2") && store.durableUsageNodes.contains("node-2") &&
      !exclusion.durableNotified.contains("node-2") && store.hourlyUsageFiles["node-2"].size() == 2,
      "interrupted durable-usage cleanup leaves hourly usage intact and keeps exclusion");

  // Attempt 4 (Item 17): fail post-cleanup mayRegister/retired lookup inside retireUnreachableNode.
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

  store.failRetiredRead = true;
  expectStorageFailure([&] { (void)mayRegister(store, "node-2").wait(ws); }, "failed retired lookup throws");
  expectStorageFailure([&] {
    (void)filterActiveMembers(store, {Member{"node-2", 1}}).wait(ws);
  }, "failed retired lookup in filterActiveMembers throws");
  store.failRetiredRead = false;

  // Attempt 5: clean retry returns original immutable record and releases exclusion.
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
//    publication, atomic activation, epoch-scoped verification, and Item 30
//    (Review Items 3, 11, 19, 20, 30)
// ---------------------------------------------------------------------------
void testDelayedRetirementFencedPublicationAndActivation(kj::WaitScope& ws) {
  const Shard shard{NS1, 3};
  const auto prev = makeTerm(shard, 1, "node-1", 1, {"node-2", "node-3"}, 1);  // req=2

  // Case A1 (Item 11): True timeout BEFORE persistence under continuous exclusion,
  // checking exclusion, no publication, and successor refusal at EVERY transition
  // (in-flight -> after timeout -> after delayed persistence -> AFTER RETRY -> partner answer)!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeVoluntaryDepartureStore depStore;
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-2"] = 500;
    exclusion.views["node-2"] = MembershipView{1000, {MembershipLease{1, 900}}, false};

    auto successor = makeRecoveredTracker("node-3", depStore, ws);
    successor.observeTakeover(prev, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"node-2", "node-3"}, 1});
    auto ownTracker = makeRecoveredTracker("node-2", depStore, ws);
    const Shard ownedByTwo{NS2, 8};
    ownTracker.observeFirstTerm(ownedByTwo, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});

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

    NodeRegistrationGate excludedGate("node-2", "inst-2a", store, dir, depStore, &exclusion);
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
    check(successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR &&
        !successor.checkRequest(shard).writesAllowed,
        "successor still refuses writes before polling retirement");
    check(successor.applyVerifiedRetirement(store, "node-2").wait(ws),
        "successor now verifies the delayed durable retirement record");
    auto waitAfterPersist = successor.waitingFor(shard);
    check(waitAfterPersist.has_value() && waitAfterPersist->required == 1 && waitAfterPersist->received == 0 &&
        waitAfterPersist->missing == std::vector<std::string>{"node-3"} &&
        !successor.readyToOpen(shard, 2) &&
        successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR &&
        !successor.checkRequest(shard).writesAllowed,
        "after persistence successor excludes node-2 and STILL refuses writes until node-3 answers");
    check(ownTracker.applyVerifiedRetirement(store, "node-2").wait(ws) &&
        ownTracker.selfRetired() &&
        ownTracker.checkRequest(ownedByTwo).action == ShardRequestAction::NOT_HELD &&
        !ownTracker.checkRequest(ownedByTwo).writesAllowed,
        "node-2 stops serving permanently once it sees the delayed durable record");

    // Step 4: Operator retries -> confirms single original record, cleans up, releases exclusion.
    exclusion.views["node-2"] = MembershipView{1100, {MembershipLease{1, 900}}, false};
    auto rec = retireNode(store, Retirement{"node-2", "retry", "ops", 1100},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    check(rec.unixMs == 1000 && !store.membershipKeys.contains("node-2") &&
        !store.durableUsageNodes.contains("node-2") && store.hourlyUsageFiles["node-2"].size() == 2 &&
        exclusion.durableNotified.contains("node-2") && !exclusion.excludedSinceMs("node-2").has_value(),
        "retry confirmed single record, cleaned up, kept hourly usage and released exclusion");

    // Check successor refusal AFTER retry too (Item 11): retirement retry does not
    // double-count node-2 or waive missing partner node-3!
    check(successor.applyVerifiedRetirement(store, "node-2").wait(ws),
        "re-polling verified retirement after retry succeeds idempotently");
    auto waitAfterRetry = successor.waitingFor(shard);
    check(waitAfterRetry.has_value() && waitAfterRetry->required == 1 && waitAfterRetry->received == 0 &&
        waitAfterRetry->missing == std::vector<std::string>{"node-3"} &&
        !successor.readyToOpen(shard, 2) &&
        successor.checkRequest(shard).action == ShardRequestAction::WAIT_ERROR &&
        !successor.checkRequest(shard).writesAllowed,
        "after retry successor STILL refuses writes until node-3 answers");
    // Only once node-3 answers does the shard become ready and open!
    check(successor.recordPartnerAnswer(shard, 2, "node-3", true, 1) &&
        successor.readyToOpen(shard, 2) && successor.markOpened(shard, 2, 1) &&
        successor.checkRequest(shard).action == ShardRequestAction::SERVE &&
        successor.checkRequest(shard).writesAllowed,
        "successor opens shard only after both retired node-2 and answering node-3");

    NodeRegistrationGate postReleaseGate("node-2", "inst-2b", store, dir, depStore, &exclusion);
    check(!postReleaseGate.registerAndActivateEpoch(2, pub).wait(ws) &&
        pub.publishCount == 0 && !postReleaseGate.activeEpoch().has_value() &&
        postReleaseGate.stoppedForGood(),
        "retired id cannot publish or register after exclusion release");
    check(!mayRegister(store, "node-2").wait(ws), "mayRegister stays false");
  }

  // Case A2 (Item 11): Publish epoch 2 BEFORE exclusion, pause before post-registration
  // check, then engage exclusion, verify live epoch 2 refuses retirement, expire BOTH
  // epoch 1 and epoch 2 leases, retire, and resume post-registration check -> MUST reject!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeVoluntaryDepartureStore depStore;
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;
    exclusion.dynamicStore = &store;
    exclusion.epochExpiryMs[1] = 900;
    exclusion.epochExpiryMs[2] = 1050;

    // Step 1: BEFORE exclusion, node-2 publishes epoch 2 and pauses before post-registration check!
    NodeRegistrationGate gate("node-2", "inst-race", store, dir, depStore, &exclusion);
    auto postRegPause = kj::newPromiseAndFulfiller<void>();
    auto publishObserved = kj::newPromiseAndFulfiller<void>();
    pub.afterPublishHook = [&](const state::NodeRegistration&) -> kj::Promise<void> {
      publishObserved.fulfiller->fulfill();
      co_await kj::mv(postRegPause.promise);
    };
    auto restartTask = gate.registerAndActivateEpoch(2, pub).eagerlyEvaluate(nullptr);
    publishObserved.promise.wait(ws);
    check(!gate.activeEpoch().has_value() &&
        store.listedEpochs("node-2") == std::set<uint64_t>{1, 2},
        "epoch 2 published before exclusion while still inactive");

    // Step 2: Engage exclusion AFTER epoch 2 was published!
    exclusion.excludedAt["node-2"] = 500;
    // At t=1000, epoch 1 expired (900) but epoch 2 is STILL LIVE (1050) -> MUST REFUSE!
    exclusion.dynamicNowMs = 1000;
    expectKjFailure([&] {
      (void)retireNode(store, Retirement{"node-2", "too-early", "ops", 1000},
          UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    }, "retirement must refuse while epoch 2 lease is still live");
    check(exclusion.lastObservedEpochs == std::set<uint64_t>{1, 2} && store.retiredRecords.empty(),
        "currentMembership reported both epoch 1 and epoch 2 and refused live epoch 2");

    // Step 3: Expire BOTH leases (t=1100 >= 1050) -> retirement succeeds!
    exclusion.dynamicNowMs = 1100;
    auto rec = retireNode(store, Retirement{"node-2", "lost", "ops", 1100},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    check(rec.unixMs == 1100 && exclusion.lastObservedEpochs == std::set<uint64_t>{1, 2} &&
        !store.membershipKeys.contains("node-2"),
        "retirement succeeded after both epoch 1 and epoch 2 leases expired");

    // Step 4: Resume post-registration check -> MUST reject epoch 2 and stop for good!
    postRegPause.fulfiller->fulfill();
    check(!restartTask.wait(ws) && !gate.activeEpoch().has_value() && gate.stoppedForGood(),
        "post-registration check must reject epoch 2 and stop node-2 for good");
    store.membershipKeys["node-2"].insert(
        state::key(state::MemberKey{"node-2", 2, state::MemberKey::REGISTRATION}));
    check(filterActiveMembers(store, store.listedMembers()).wait(ws).empty(),
        "retired node ignored despite late epoch 2 membership entry");
  }

  // Case B (Item 3): Delayed negative post-registration lookup -> atomic activateIfCurrent rejects!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeVoluntaryDepartureStore depStore;
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;

    NodeRegistrationGate gate("node-2", "inst-2", store, dir, depStore, &exclusion);
    auto delayedLookupGate = kj::newPromiseAndFulfiller<void>();
    auto lookupEntered = kj::newPromiseAndFulfiller<void>();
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

  // Case C (Item 19): Delayed negative PRE-publication lookup -> fenced publication prevents publish!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeVoluntaryDepartureStore depStore;
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeExclusion exclusion;

    NodeRegistrationGate gate("node-2", "inst-prepub", store, dir, depStore, &exclusion);
    auto delayedPrePubGate = kj::newPromiseAndFulfiller<void>();
    auto prePubEntered = kj::newPromiseAndFulfiller<void>();
    store.suspendNextRetiredResult = kj::mv(delayedPrePubGate.promise);
    store.onRetiredResultSuspended = kj::mv(prePubEntered.fulfiller);

    auto regTask = gate.registerAndActivateEpoch(2, pub).eagerlyEvaluate(nullptr);
    prePubEntered.promise.wait(ws);
    check(pub.publishCount == 0 && !gate.activeEpoch().has_value(),
        "suspended before publication with zero publishes so far");

    dir.fenced = true;
    exclusion.excludedAt["node-2"] = 1000;
    exclusion.views["node-2"] = MembershipView{2000, {MembershipLease{1, 1500}}, false};
    auto rec = retireNode(store, Retirement{"node-2", "retired-during-prepub", "ops", 2000},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    check(rec.nodeId == "node-2" && !store.membershipKeys.contains("node-2") &&
        !store.durableUsageNodes.contains("node-2") && !exclusion.excludedSinceMs("node-2").has_value(),
        "retirement and cleanup completed and exclusion released before resuming");

    delayedPrePubGate.fulfiller->fulfill();
    bool activated = regTask.wait(ws);
    check(!activated && pub.publishAttempts == 0 && pub.publishCount == 0 &&
        !store.membershipKeys.contains("node-2") &&
        !gate.activeEpoch().has_value() && gate.stoppedForGood(),
        "fenced publication must prevent even dispatching publish after retirement & cleanup");
  }

  // Case D (Item 20): Background verifyStillActive rejecting epoch 1 must not erase newer active epoch 2!
  {
    FakeRetirementStore store;
    store.seedNode("node-2", 1);
    FakeVoluntaryDepartureStore depStore;
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    NodeRegistrationGate gate("node-2", "inst-2", store, dir, depStore);

    check(gate.registerAndActivateEpoch(1, pub).wait(ws) &&
        gate.activeEpoch() == std::optional<uint64_t>{1}, "epoch 1 activated");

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
    secondRetEntered.promise.wait(ws);
    check(!gate.activeEpoch().has_value(), "rejected epoch 1 was cleared immediately");

    ep2Resume.fulfiller->fulfill();
    check(ep2Task.wait(ws) && gate.activeEpoch() == std::optional<uint64_t>{2},
        "epoch 2 activated while background epoch-1 verification is paused");

    secondRetGate.fulfiller->fulfill();
    check(!verifyTask.wait(ws), "stale epoch-1 verification returns false");
    check(gate.activeEpoch() == std::optional<uint64_t>{2} && !gate.stoppedForGood(),
        "resuming stale epoch-1 verification must preserve active epoch 2");
    check(gate.verifyStillActive().wait(ws) && gate.activeEpoch() == std::optional<uint64_t>{2},
        "fresh verifyStillActive succeeds for active epoch 2");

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
    FakeVoluntaryDepartureStore depStore;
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

    NodeRegistrationGate gate("node-2", "inst-c", store, dir, depStore, &exclusion);
    check(!gate.registerAndActivateEpoch(2, pub).wait(ws) && pub.publishCount == 0,
        "new epoch must not publish or serve during exclusion even before retirement lands");

    auto tracker = makeRecoveredTracker("node-3", depStore, ws);
    tracker.observeTakeover(prev, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"node-2", "node-3"}, 1});
    check(!tracker.applyVerifiedRetirement(store, "node-2").wait(ws) && tracker.waitingFor(shard).has_value(),
        "successor keeps waiting without durable record");
  }

  // Case F (Item 30): verifyStillActive skips verification without an active epoch;
  // newest registration mismatch and directory.retired reject activation after publish.
  {
    FakeRetirementStore store;
    FakeVoluntaryDepartureStore depStore;
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    NodeRegistrationGate gate("node-9", "inst-9", store, dir, depStore);

    uint32_t retiredBefore = store.retiredCalls;
    uint32_t activateBefore = dir.activateCalls;
    check(!gate.verifyStillActive().wait(ws) &&
        store.retiredCalls == retiredBefore && dir.activateCalls == activateBefore,
        "verifyStillActive skips store/directory checks when no epoch is active");

    // Competing newest registration observed after publish refuses activation before activateIfCurrent.
    pub.afterPublishHook = [&](const state::NodeRegistration&) -> kj::Promise<void> {
      dir.bucketNewest = state::NodeRegistration{"node-9", "other-inst", 2};
      co_return;
    };
    check(!gate.registerAndActivateEpoch(1, pub).wait(ws) &&
        !gate.activeEpoch().has_value() && !gate.stoppedForGood() &&
        dir.activateCalls == activateBefore,
        "competing newest registration after publish rejects before activateIfCurrent");

    // Directory reporting retirement after publish stops the node for good.
    FakeNodeDirectory dir2(store);
    FakeEpochPublisher pub2(store, dir2);
    NodeRegistrationGate gate2("node-9", "inst-9b", store, dir2, depStore);
    pub2.afterPublishHook = [&](const state::NodeRegistration&) -> kj::Promise<void> {
      dir2.useDirectoryRetiredOverride = true;
      dir2.directoryRetiredOverride = true;
      co_return;
    };
    check(!gate2.registerAndActivateEpoch(1, pub2).wait(ws) &&
        !gate2.activeEpoch().has_value() && gate2.stoppedForGood(),
        "directory retirement after publish stops node for good");
  }
}

// ---------------------------------------------------------------------------
// 7. Voluntary departure: real VoluntaryDepartureIO upload/reclaim observation
//    across restarts (Item 4), required admission recovery (Item 21), serialized
//    recovery/departure (Item 25), serialized concurrent updates/retirement
//    (Item 26), atomic append-settlement-to-upload recording (Item 27), and
//    monotonic retirementDispatched across timeouts & later saves (Item 28)
// ---------------------------------------------------------------------------
void testVoluntaryRetirementRestartAndDeletedSettlement(kj::WaitScope& ws) {
  // Planned restart / temporary absence keeps node id usable.
  {
    FakeRetirementStore store;
    store.seedNode("node-5", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeVoluntaryDepartureStore depStore;

    NodeRegistrationGate gate("node-5", "inst-a", store, dir, depStore);
    check(gate.registerAndActivateEpoch(2, pub).wait(ws) &&
        gate.activeEpoch() == std::optional<uint64_t>{2} && gate.verifyStillActive().wait(ws),
        "planned restart without departure intent keeps node id usable");
  }

  // Scenario A (Item 4): Observe ACTUAL upload/reclaim/release attempts through
  // VoluntaryDepartureIO across multiple restarts, verifying deleted databases
  // are reclaimed locally and NEVER uploaded!
  {
    FakeRetirementStore store;
    store.seedNode("node-5", 1);
    FakeNodeDirectory dir(store);
    FakeEpochPublisher pub(store, dir);
    FakeVoluntaryDepartureStore depStore;
    FakeVoluntaryDepartureIO io;
    const Retirement req{"node-5", "decommission", "node-5", 2000};
    const Shard liveShard{NS1, 4};

    NodeRegistrationGate gate("node-5", "inst-a", store, dir, depStore);
    check(gate.registerAndActivateEpoch(2, pub).wait(ws), "initial epoch 2 active");

    // Process #1: begin departure with 1 admitted append, 1 live record, 1 live shard,
    // and 1 deleted database; settle append, upload live record, release live shard,
    // then observe a second deleted namespace database!
    {
      VoluntaryDepartureController ctrl("node-5", depStore);
      check(!ctrl.recovered() && !ctrl.mayAcceptPartnerAppend() &&
          !ctrl.mayOpenOrOwnShard() && !ctrl.mayConfirmLocalWrite(),
          "controller must fail closed until recover() reloads durable local state");
      ctrl.recover().wait(ws);
      check(ctrl.recovered() && ctrl.mayAcceptPartnerAppend() &&
          ctrl.mayOpenOrOwnShard() && ctrl.mayConfirmLocalWrite(),
          "normal operation permitted before departure intent");

      ctrl.beginDeparture(/*unsettledAdmittedAppends=*/{"app-live-0"},
          /*pendingLiveUploads=*/{"live-db-1"},
          /*retainedDeletedDatabases=*/{"del-ns-db-1"},
          /*liveOwnedShards=*/{liveShard}).wait(ws);
      check(!ctrl.mayAcceptPartnerAppend() && !ctrl.mayOpenOrOwnShard() && !ctrl.mayConfirmLocalWrite(),
          "beginDeparture closes partner appends, shard ownership and local writes");

      ctrl.settleAdmittedAppend(SettledAppend{"app-live-0",
          SettledAppend::Outcome::FLUSHED_LIVE_RECORD, "live-db-from-append"}).wait(ws);
      ctrl.uploadPendingLiveRecord(io, "live-db-1").wait(ws);
      ctrl.uploadPendingLiveRecord(io, "live-db-from-append").wait(ws);
      ctrl.releaseOwnedShard(io, liveShard).wait(ws);

      // Namespace deleted AFTER all live uploads/releases finished!
      ctrl.recordRetainedDeletedDatabase("del-ns-db-2").wait(ws);

      expectKjFailure([&] {
        (void)ctrl.retire(store, req).wait(ws);
      }, "must refuse retirement while retained deleted-namespace databases await reclamation");
      check(store.retiredRecords.empty(), "no retirement record before deleted settlement completes");
    }  // Process #1 exits!

    // Process #2 (REAL RESTART #1): drive drain(io) with a crash on del-ns-db-2!
    {
      VoluntaryDepartureController ctrl2("node-5", depStore);
      ctrl2.recover().wait(ws);
      ctrl2.beginDeparture().wait(ws);  // Idempotent: must NOT clobber persisted deleted list!
      check(ctrl2.state().departureIntentPersisted &&
          ctrl2.state().partnerAppendsClosed && ctrl2.state().ownerAdmissionClosed &&
          ctrl2.state().pendingLiveUploads.empty() && ctrl2.state().liveOwnedShards.empty() &&
          ctrl2.state().retainedDeletedDatabases == std::set<std::string>{"del-ns-db-1", "del-ns-db-2"},
          "restarted process reloaded durable departure state and retained deleted database list");

      auto tracker2 = makeRecoveredTracker("node-5", depStore, ws);
      check(tracker2.departureInProgress(), "restarted tracker loads persisted departure intent");
      tracker2.observeFirstTerm(Shard{NS2, 1}, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
      check(tracker2.checkRequest(Shard{NS2, 1}).action == ShardRequestAction::NOT_HELD &&
          !tracker2.checkRequest(Shard{NS2, 1}).writesAllowed,
          "restarted departing node cannot open new shards");

      expectKjFailure([&] {
        (void)retireNode(store, req, VoluntaryDepartureProof{&depStore}).wait(ws);
      }, "must still refuse retirement after restart before reclamation completes");

      // Drain reclaims del-ns-db-1 locally, then simulates a crash on del-ns-db-2!
      io.failReclaimFor = "del-ns-db-2";
      expectStorageFailure([&] { ctrl2.drain(io).wait(ws); },
          "crash during second deleted-database reclamation aborts drain");
      io.failReclaimFor.clear();
      expectKjFailure([&] { (void)ctrl2.retire(store, req).wait(ws); },
          "must still refuse retirement while del-ns-db-2 remains");
    }  // Process #2 crashes/exits!

    // Process #3 (REAL RESTART #2): reloads partial reclamation, finishes drain(io), retires!
    {
      VoluntaryDepartureController ctrl3("node-5", depStore);
      ctrl3.recover().wait(ws);
      check(ctrl3.state().retainedDeletedDatabases == std::set<std::string>{"del-ns-db-2"},
          "second restart preserved partial deleted-database reclamation progress");
      expectKjFailure([&] { (void)ctrl3.retire(store, req).wait(ws); },
          "still refuses while del-ns-db-2 remains");

      ctrl3.drain(io).wait(ws);
      // Verify ACTUAL observed VoluntaryDepartureIO calls: deleted databases were
      // reclaimed locally and NEVER passed to uploadLiveRecord!
      check((io.uploaded == std::vector<std::string>{"live-db-1", "live-db-from-append"}),
          "VoluntaryDepartureIO must observe uploads ONLY for live records, NEVER deleted databases");
      check((io.reclaimed == std::vector<std::string>{"del-ns-db-1", "del-ns-db-2"}),
          "VoluntaryDepartureIO observed local reclamation of both deleted databases");
      check((io.released == std::vector<Shard>{liveShard}),
          "VoluntaryDepartureIO observed release of live shard");

      auto rec = ctrl3.retire(store, req).wait(ws);
      check(rec == req && !store.deletedBeforeRetirement &&
          !store.membershipKeys.contains("node-5") && !store.durableUsageNodes.contains("node-5") &&
          store.hourlyUsageFiles["node-5"].size() == 2 && ctrl3.state().retirementDispatched,
          "voluntary retirement succeeded after durable deleted-data reclamation and cleaned up in order");
    }

    check(!gate.verifyStillActive().wait(ws) && gate.stoppedForGood() && !gate.activeEpoch().has_value(),
        "retired node stops for good when it reads its own record");
    check(!mayRegister(store, "node-5").wait(ws), "retired id cannot be reused");
  }

  // Scenario B (Item 21): A drains, persists dispatch, CRASHES before bucket persistence,
  // restarts against an ABSENT record -> fresh tracker BEFORE recoverAdmissionState() AND
  // AFTER recoverAdmissionState() refuses OPEN on partnerless shard, and NodeRegistrationGate
  // (which requires VoluntaryDepartureStore&) refuses registering a new epoch!
  {
    FakeRetirementStore store;
    store.seedNode("node-a", 1);
    FakeVoluntaryDepartureStore depStore;
    const Retirement reqA{"node-a", "voluntary-exit", "node-a", 3000};
    const Shard partnerlessShard{NS1, 19};

    {
      VoluntaryDepartureController ctrlA("node-a", depStore);
      ctrlA.recover().wait(ws);
      ctrlA.beginDeparture().wait(ws);

      depStore.failNextUpdate = true;
      expectStorageFailure([&] {
        (void)retireNode(store, reqA, VoluntaryDepartureProof{&depStore}).wait(ws);
      }, "disk flush failure before dispatch must abort before createOnce");
      check(store.ops.empty() && !store.retiredRecords.contains("node-a"),
          "createOnce was never dispatched when retirementDispatched flush failed");
    }

    auto createGate = kj::newPromiseAndFulfiller<void>();
    auto createEntered = kj::newPromiseAndFulfiller<void>();
    store.suspendNextCreate = kj::mv(createGate.promise);
    store.onCreateSuspended = kj::mv(createEntered.fulfiller);
    auto retireTask = retireNode(store, reqA, VoluntaryDepartureProof{&depStore})
        .eagerlyEvaluate(nullptr);
    createEntered.promise.wait(ws);

    check(depStore.persisted["node-a"].departureIntentPersisted &&
        depStore.persisted["node-a"].ownerAdmissionClosed &&
        depStore.persisted["node-a"].retirementDispatched,
        "departure intent and retirementDispatched persisted before bucket createOnce");
    check(!store.retiredRecords.contains("node-a") && mayRegister(store, "node-a").wait(ws),
        "retirement record is still absent in bucket while createOnce is in flight");

    // Process #2 (CRASH & RESTART against ABSENT bucket record):
    {
      // 1. Fresh ShardWaitTracker BEFORE calling recoverAdmissionState() MUST refuse OPEN!
      ShardWaitTracker freshTracker("node-a", depStore, 1);
      check(!freshTracker.admissionRecovered(), "fresh tracker starts unrecovered");
      freshTracker.observeFirstTerm(partnerlessShard, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
      check(freshTracker.checkRequest(partnerlessShard).action == ShardRequestAction::NOT_HELD &&
          !freshTracker.checkRequest(partnerlessShard).writesAllowed &&
          freshTracker.retainedShardHistoryCount() == 0,
          "unrecovered fresh tracker MUST refuse OPEN on partnerless shard before synchronization");

      // 2. AFTER calling recoverAdmissionState(), persisted departure intent keeps it closed!
      freshTracker.recoverAdmissionState().wait(ws);
      check(freshTracker.admissionRecovered() && freshTracker.departureInProgress(),
          "recovered tracker loaded persisted departure intent");
      freshTracker.observeFirstTerm(partnerlessShard, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
      auto solePrev = makeTerm(partnerlessShard, 1, "node-a", 1, {}, 0);
      auto waitAttempt = freshTracker.observeTakeover(solePrev,
          Takeover{Takeover::WAITING, 2, 1, 1, 0, {"node-a"}, 1});
      freshTracker.observeTakeover(solePrev, Takeover{Takeover::OPEN, 2, 1, 0, 0, {}, 1});
      check(!waitAttempt.has_value() && freshTracker.allWaiting().empty() &&
          freshTracker.retainedShardHistoryCount() == 0 &&
          freshTracker.checkRequest(partnerlessShard).action == ShardRequestAction::NOT_HELD &&
          !freshTracker.checkRequest(partnerlessShard).writesAllowed,
          "recovered departing tracker refuses partnerless OPEN and WAITING against absent record");

      // 3. NodeRegistrationGate requires VoluntaryDepartureStore& and refuses registering!
      FakeNodeDirectory dirA(store);
      FakeEpochPublisher pubA(store, dirA);
      NodeRegistrationGate restartedGate("node-a", "inst-restart", store, dirA, depStore);
      check(!restartedGate.registerAndActivateEpoch(2, pubA).wait(ws) &&
          pubA.publishAttempts == 0 && pubA.publishCount == 0 && dirA.localHistory.empty() &&
          !restartedGate.activeEpoch().has_value() && restartedGate.stoppedForGood(),
          "restarted gate with persisted retirementDispatched refuses preparation and publication");
    }

    createGate.fulfiller->fulfill();
    auto recorded = retireTask.wait(ws);
    check(recorded == reqA && store.retiredRecords.contains("node-a") &&
        !store.membershipKeys.contains("node-a"), "in-flight voluntary retirement landed cleanly");

    auto successorB = makeRecoveredTracker("node-b", depStore, ws);
    auto prevSoleA = makeTerm(partnerlessShard, 1, "node-a", 1, {}, 0);
    successorB.observeTakeover(prevSoleA, Takeover{Takeover::WAITING, 2, 1, 1, 0, {"node-a"}, 1});
    check(successorB.applyVerifiedRetirement(store, "node-a").wait(ws) &&
        successorB.readyToOpen(partnerlessShard, 2) &&
        successorB.markOpened(partnerlessShard, 2, 1),
        "successor B safely opens after retired sole holder A without lost writes");
  }

  // Scenario C (Item 25): Delayed recover() reading absent state MUST NOT undo
  // concurrent beginDeparture() closure!
  {
    FakeVoluntaryDepartureStore depStore;
    VoluntaryDepartureController ctrl("node-b", depStore);

    // Order 1: recover() starts, reads nullopt and pauses; beginDeparture() runs concurrently!
    auto loadGate = kj::newPromiseAndFulfiller<void>();
    auto loadEntered = kj::newPromiseAndFulfiller<void>();
    depStore.suspendNextLoad = kj::mv(loadGate.promise);
    depStore.onLoadSuspended = kj::mv(loadEntered.fulfiller);
    auto recTask = ctrl.recover().eagerlyEvaluate(nullptr);
    loadEntered.promise.wait(ws);

    auto depTask = ctrl.beginDeparture({"app-1"}).eagerlyEvaluate(nullptr);
    // Even BEFORE recover() resumes, admission is already irrevocably closed!
    check(!ctrl.mayAcceptPartnerAppend() && !ctrl.mayOpenOrOwnShard() && !ctrl.mayConfirmLocalWrite(),
        "beginDeparture immediately closes admission while recover() is suspended");

    loadGate.fulfiller->fulfill();
    recTask.wait(ws);
    // Right after delayed recover() finishes (and before/after depTask), admission MUST stay closed!
    check(!ctrl.mayAcceptPartnerAppend() && !ctrl.mayOpenOrOwnShard() && !ctrl.mayConfirmLocalWrite(),
        "delayed recover() reading absent state must NOT reopen admission");
    depTask.wait(ws);
    check(ctrl.state().departureIntentPersisted && ctrl.state().partnerAppendsClosed &&
        ctrl.state().ownerAdmissionClosed &&
        ctrl.state().unsettledAdmittedAppends == std::set<std::string>{"app-1"} &&
        !ctrl.mayAcceptPartnerAppend() && !ctrl.mayOpenOrOwnShard() && !ctrl.mayConfirmLocalWrite(),
        "serialized recover() + beginDeparture() keeps admission closed and inventory intact");

    // Order 2: beginDeparture() starts and pauses on flush; concurrent recover() queues behind it!
    VoluntaryDepartureController ctrl2("node-b2", depStore);
    auto updGate = kj::newPromiseAndFulfiller<void>();
    auto updEntered = kj::newPromiseAndFulfiller<void>();
    depStore.suspendNextUpdate = kj::mv(updGate.promise);
    depStore.onUpdateSuspended = kj::mv(updEntered.fulfiller);
    auto dep2 = ctrl2.beginDeparture().eagerlyEvaluate(nullptr);
    updEntered.promise.wait(ws);
    auto rec2 = ctrl2.recover().eagerlyEvaluate(nullptr);
    updGate.fulfiller->fulfill();
    dep2.wait(ws);
    rec2.wait(ws);
    check(ctrl2.state().departureIntentPersisted &&
        !ctrl2.mayAcceptPartnerAppend() && !ctrl2.mayOpenOrOwnShard() && !ctrl2.mayConfirmLocalWrite(),
        "recover() queued behind beginDeparture() observes persisted departure intent");
  }

  // Scenario D (Item 26): Concurrent upload completion, deletion callback, and
  // retirement are serialized per node and NEVER overwrite whole snapshots!
  {
    FakeRetirementStore store;
    store.seedNode("node-d", 1);
    FakeVoluntaryDepartureStore depStore;
    FakeVoluntaryDepartureIO io;
    VoluntaryDepartureController ctrl("node-d", depStore);
    ctrl.recover().wait(ws);
    ctrl.beginDeparture({}, {"live-1"}, {}, {}).wait(ws);

    // 1. Upload "live-1" suspends in flight while a deletion callback saves "del-1"!
    auto upGate = kj::newPromiseAndFulfiller<void>();
    auto upEntered = kj::newPromiseAndFulfiller<void>();
    io.suspendNextUpload = kj::mv(upGate.promise);
    io.onUploadSuspended = kj::mv(upEntered.fulfiller);
    auto upTask = ctrl.uploadPendingLiveRecord(io, "live-1").eagerlyEvaluate(nullptr);
    upEntered.promise.wait(ws);

    ctrl.recordRetainedDeletedDatabase("del-1").wait(ws);
    check(depStore.persisted["node-d"].retainedDeletedDatabases == std::set<std::string>{"del-1"},
        "deletion callback persisted del-1 while live-1 upload was in flight");

    upGate.fulfiller->fulfill();
    upTask.wait(ws);
    check(depStore.persisted["node-d"].pendingLiveUploads.empty() &&
        depStore.persisted["node-d"].retainedDeletedDatabases == std::set<std::string>{"del-1"},
        "completing live-1 upload MUST NOT overwrite concurrently saved del-1");

    // Retirement MUST refuse because del-1 survived!
    const Retirement reqD{"node-d", "concurrent-check", "node-d", 5000};
    expectKjFailure([&] { (void)ctrl.retire(store, reqD).wait(ws); },
        "retirement must refuse because del-1 was preserved across upload completion");

    // Reclaim del-1, then race a deletion callback update for del-2 against direct retireNode!
    ctrl.settleAndReclaimDeletedDatabase(io, "del-1").wait(ws);
    auto updGate = kj::newPromiseAndFulfiller<void>();
    auto updEntered = kj::newPromiseAndFulfiller<void>();
    depStore.suspendNextUpdate = kj::mv(updGate.promise);
    depStore.onUpdateSuspended = kj::mv(updEntered.fulfiller);
    auto delTask = ctrl.recordRetainedDeletedDatabase("del-2").eagerlyEvaluate(nullptr);
    updEntered.promise.wait(ws);

    auto retTask = retireNode(store, reqD, VoluntaryDepartureProof{&depStore}).eagerlyEvaluate(nullptr);
    updGate.fulfiller->fulfill();
    delTask.wait(ws);
    expectKjFailure([&] { (void)retTask.wait(ws); },
        "serialized retireNode queued behind deletion callback must see del-2 and refuse");
    check(store.retiredRecords.empty() && !depStore.persisted["node-d"].retirementDispatched,
        "serialized deletion prevented premature dispatch");

    ctrl.settleAndReclaimDeletedDatabase(io, "del-2").wait(ws);

    // 3. Exact Item #26 race via ctrl.retire(): on an already-recovered drained
    //    controller, another recover() pauses holding the controller lock, a
    //    deletion callback queues behind it, and retirement starts. Retirement
    //    MUST NOT bypass the lock or start bucket createOnce; it must prevent
    //    new deletion callbacks, drain the queued callback, see del-queued-1,
    //    and refuse!
    {
      auto loadGate = kj::newPromiseAndFulfiller<void>();
      auto loadEntered = kj::newPromiseAndFulfiller<void>();
      depStore.suspendNextLoad = kj::mv(loadGate.promise);
      depStore.onLoadSuspended = kj::mv(loadEntered.fulfiller);
      auto recTask = ctrl.recover().eagerlyEvaluate(nullptr);
      loadEntered.promise.wait(ws);

      auto queuedDel = ctrl.recordRetainedDeletedDatabase("del-queued-1").eagerlyEvaluate(nullptr);
      auto retTask2 = ctrl.retire(store, reqD).eagerlyEvaluate(nullptr);
      check(store.ops.empty() && store.retiredRecords.empty() &&
          !depStore.persisted["node-d"].retirementDispatched,
          "ctrl.retire must wait for paused recover() and queued deletion callback before createOnce");

      // Any NEW deletion callback after retirement dispatch fencing begins must be rejected!
      expectKjFailure([&] {
        ctrl.recordRetainedDeletedDatabase("del-rejected-while-fenced").wait(ws);
      }, "new deletion callback must be refused while retirement dispatch is fenced");

      loadGate.fulfiller->fulfill();
      recTask.wait(ws);
      queuedDel.wait(ws);
      expectKjFailure([&] { (void)retTask2.wait(ws); },
          "ctrl.retire must see queued deletion callback del-queued-1 and refuse");
      check(depStore.persisted["node-d"].retainedDeletedDatabases == std::set<std::string>{"del-queued-1"} &&
          ctrl.state().retainedDeletedDatabases == std::set<std::string>{"del-queued-1"} &&
          !depStore.persisted["node-d"].retirementDispatched &&
          store.ops.empty() && store.retiredRecords.empty(),
          "queued deletion callback prevented bucket createOnce before reclamation");

      ctrl.settleAndReclaimDeletedDatabase(io, "del-queued-1").wait(ws);
    }

    // 4. Same Item #26 race via direct retireNode() AND with a second live controller!
    {
      VoluntaryDepartureController ctrl2("node-d", depStore);
      ctrl2.recover().wait(ws);

      auto loadGate = kj::newPromiseAndFulfiller<void>();
      auto loadEntered = kj::newPromiseAndFulfiller<void>();
      depStore.suspendNextLoad = kj::mv(loadGate.promise);
      depStore.onLoadSuspended = kj::mv(loadEntered.fulfiller);
      auto recTask = ctrl.recover().eagerlyEvaluate(nullptr);
      loadEntered.promise.wait(ws);

      auto queuedDel = ctrl.recordRetainedDeletedDatabase("del-queued-2").eagerlyEvaluate(nullptr);
      auto retTask3 = retireNode(store, reqD, VoluntaryDepartureProof{&depStore})
          .eagerlyEvaluate(nullptr);
      check(store.ops.empty() && store.retiredRecords.empty() &&
          !depStore.persisted["node-d"].retirementDispatched,
          "direct retireNode must wait for queued deletion callback before createOnce");

      // New deletion callbacks on BOTH controllers must be refused while fenced!
      expectKjFailure([&] {
        ctrl.recordRetainedDeletedDatabase("del-new-ctrl1").wait(ws);
      }, "new deletion callback on ctrl1 refused while direct retireNode is fenced");
      expectKjFailure([&] {
        ctrl2.recordRetainedDeletedDatabase("del-new-ctrl2").wait(ws);
      }, "new deletion callback on ctrl2 refused while direct retireNode is fenced");

      loadGate.fulfiller->fulfill();
      recTask.wait(ws);
      queuedDel.wait(ws);
      expectKjFailure([&] { (void)retTask3.wait(ws); },
          "direct retireNode must drain del-queued-2 and refuse before createOnce");
      check(depStore.persisted["node-d"].retainedDeletedDatabases == std::set<std::string>{"del-queued-2"} &&
          !depStore.persisted["node-d"].retirementDispatched &&
          store.ops.empty() && store.retiredRecords.empty(),
          "direct retireNode did not start bucket createOnce before del-queued-2 reclamation");

      ctrl.settleAndReclaimDeletedDatabase(io, "del-queued-2").wait(ws);
    }

    // 5. If a queued deletion callback fails to persist while retirement is waiting to
    //    drain it, retirement MUST refuse instead of retiring over an unpersisted deletion!
    {
      auto loadGate = kj::newPromiseAndFulfiller<void>();
      auto loadEntered = kj::newPromiseAndFulfiller<void>();
      depStore.suspendNextLoad = kj::mv(loadGate.promise);
      depStore.onLoadSuspended = kj::mv(loadEntered.fulfiller);
      auto recTask = ctrl.recover().eagerlyEvaluate(nullptr);
      loadEntered.promise.wait(ws);

      auto queuedDel = ctrl.recordRetainedDeletedDatabase("del-fail-flush").eagerlyEvaluate(nullptr);
      depStore.failNextUpdate = true;
      auto retTaskFail = ctrl.retire(store, reqD).eagerlyEvaluate(nullptr);

      loadGate.fulfiller->fulfill();
      recTask.wait(ws);
      expectStorageFailure([&] { queuedDel.wait(ws); },
          "queued deletion callback fails when local disk flush fails");
      expectKjFailure([&] { (void)retTaskFail.wait(ws); },
          "retirement must refuse when a pending deletion callback failed to persist");
      check(store.ops.empty() && store.retiredRecords.empty() &&
          !depStore.persisted["node-d"].retirementDispatched,
          "failed deletion callback prevented premature retirement dispatch");
    }

    // 6. Paused recover() with NO queued deletion callback: retirement waits for
    //    recover() to release the controller lock (so stale recover() cannot
    //    overwrite retirementDispatched), fences new deletion callbacks immediately,
    //    and continues refusing new deletion/work callbacks while createOnce is in flight!
    {
      auto loadGate = kj::newPromiseAndFulfiller<void>();
      auto loadEntered = kj::newPromiseAndFulfiller<void>();
      depStore.suspendNextLoad = kj::mv(loadGate.promise);
      depStore.onLoadSuspended = kj::mv(loadEntered.fulfiller);
      auto recTask = ctrl.recover().eagerlyEvaluate(nullptr);
      loadEntered.promise.wait(ws);

      auto createGate = kj::newPromiseAndFulfiller<void>();
      auto createEntered = kj::newPromiseAndFulfiller<void>();
      store.suspendNextCreate = kj::mv(createGate.promise);
      store.onCreateSuspended = kj::mv(createEntered.fulfiller);
      auto retTaskFinal = ctrl.retire(store, reqD).eagerlyEvaluate(nullptr);
      check(store.ops.empty() && !depStore.persisted["node-d"].retirementDispatched,
          "retirement waits for paused recover() to release controller lock before dispatch");

      expectKjFailure([&] {
        ctrl.recordRetainedDeletedDatabase("del-while-waiting-for-recover").wait(ws);
      }, "new deletion callback refused while retirement waits for recover()");

      loadGate.fulfiller->fulfill();
      recTask.wait(ws);
      createEntered.promise.wait(ws);
      check(ctrl.state().retirementDispatched && depStore.persisted["node-d"].retirementDispatched,
          "retirementDispatched persisted and cached before createOnce completes");

      expectKjFailure([&] {
        ctrl.recordRetainedDeletedDatabase("del-during-create").wait(ws);
      }, "new deletion callback refused while bucket createOnce is in flight");
      expectKjFailure([&] {
        ctrl.beginDeparture({}, {}, {"del-via-begin"}, {}).wait(ws);
      }, "adding new departure work refused while bucket createOnce is in flight");

      createGate.fulfiller->fulfill();
      auto rec = retTaskFinal.wait(ws);
      check(rec == reqD && io.uploaded == std::vector<std::string>{"live-1"} &&
          (io.reclaimed == std::vector<std::string>{"del-1", "del-2", "del-queued-1", "del-queued-2"}),
          "retirement succeeded only after all retained deleted databases were locally reclaimed");
    }
  }

  // Scenario E (Item 27): Settling an admitted append MUST atomically record its
  // resulting live upload (or deleted database) so restart cannot retire without uploading it!
  {
    FakeRetirementStore store;
    store.seedNode("node-e", 1);
    FakeVoluntaryDepartureStore depStore;
    FakeVoluntaryDepartureIO io;
    const Retirement reqE{"node-e", "partner-exit", "node-e", 6000};

    // Process #1: Partner B begins with 1 unfinished append and ZERO flushed records.
    {
      VoluntaryDepartureController ctrlB("node-e", depStore);
      ctrlB.recover().wait(ws);
      ctrlB.beginDeparture(/*unsettledAdmittedAppends=*/{"app-1", "app-del", "app-rej"},
          /*pendingLiveUploads=*/{}, {}, {}).wait(ws);

      // Invalid settlements rejected:
      expectKjFailure([&] {
        ctrlB.settleAdmittedAppend(SettledAppend{"app-1",
            SettledAppend::Outcome::FLUSHED_LIVE_RECORD, ""}).wait(ws);
      }, "FLUSHED_LIVE_RECORD without resulting record id must be rejected");
      expectKjFailure([&] {
        ctrlB.settleAdmittedAppend(SettledAppend{"unknown-app",
            SettledAppend::Outcome::REJECTED_BEFORE_FLUSH, ""}).wait(ws);
      }, "unknown append id must be rejected");
      expectKjFailure([&] {
        ctrlB.settleAdmittedAppend(SettledAppend{"app-rej",
            SettledAppend::Outcome::REJECTED_BEFORE_FLUSH, "unexpected"}).wait(ws);
      }, "REJECTED_BEFORE_FLUSH with non-empty resulting id must be rejected");

      // B flushes app-1 and answers owner (owner confirms and crashes!):
      ctrlB.settleAdmittedAppend(SettledAppend{"app-1",
          SettledAppend::Outcome::FLUSHED_LIVE_RECORD, "log-app-1"}).wait(ws);
      // B settles app-del for a deleted namespace (must be reclaimed locally, never uploaded):
      ctrlB.settleAdmittedAppend(SettledAppend{"app-del",
          SettledAppend::Outcome::FLUSHED_DELETED_DATABASE, "del-db-from-app"}).wait(ws);
      // B rejects app-rej before reaching disk:
      ctrlB.settleAdmittedAppend(SettledAppend{"app-rej",
          SettledAppend::Outcome::REJECTED_BEFORE_FLUSH, ""}).wait(ws);

      check(ctrlB.state().unsettledAdmittedAppends.empty() &&
          ctrlB.state().pendingLiveUploads == std::set<std::string>{"log-app-1"} &&
          ctrlB.state().retainedDeletedDatabases == std::set<std::string>{"del-db-from-app"},
          "settling admitted appends atomically recorded resulting upload and deleted reclamation");
    }  // Process #1 crashes/restarts!

    // Process #2: After restart, B CANNOT retire until log-app-1 is uploaded and del-db-from-app reclaimed!
    {
      VoluntaryDepartureController ctrlB2("node-e", depStore);
      ctrlB2.recover().wait(ws);
      expectKjFailure([&] { (void)ctrlB2.retire(store, reqE).wait(ws); },
          "restarted partner cannot retire before uploading record flushed from settled append");
      check(store.retiredRecords.empty(), "no retirement record before flushed append record uploaded");

      ctrlB2.drain(io).wait(ws);
      check(io.uploaded == std::vector<std::string>{"log-app-1"} &&
          io.reclaimed == std::vector<std::string>{"del-db-from-app"},
          "drain uploaded flushed append record and locally reclaimed deleted-namespace append");

      auto rec = ctrlB2.retire(store, reqE).wait(ws);
      check(rec == reqE, "partner retired cleanly after uploading settled append record");
    }
  }

  // Scenario F (Item 28): Create timeout leaves retirementDispatched == true in BOTH
  // durable store AND controller cache so a subsequent settlement save NEVER clears it
  // and restart STILL blocks registration while original retirement remains in flight!
  {
    FakeRetirementStore store;
    store.seedNode("node-f", 1);
    FakeVoluntaryDepartureStore depStore;
    FakeVoluntaryDepartureIO io;
    const Retirement reqF{"node-f", "timeout-retire", "node-f", 7000};

    VoluntaryDepartureController ctrlF("node-f", depStore);
    ctrlF.recover().wait(ws);
    ctrlF.beginDeparture().wait(ws);

    store.timeoutCreateBeforePersist = true;
    expectStorageFailure([&] { (void)ctrlF.retire(store, reqF).wait(ws); },
        "voluntary createOnce times out before bucket persistence");
    check(!store.retiredRecords.contains("node-f") && store.delayedInFlightCreate.has_value(),
        "original retirement remains in flight after timeout");
    check(ctrlF.state().retirementDispatched && depStore.persisted["node-f"].retirementDispatched,
        "retirementDispatched stays true in BOTH controller cache and durable store after timeout");

    // New deletion callbacks after retirement dispatch MUST be refused (Item 26),
    // and any subsequent allowed/idempotent saves on the SAME controller MUST
    // preserve retirementDispatched == true (Item 28)!
    expectKjFailure([&] {
      ctrlF.recordRetainedDeletedDatabase("late-del-f").wait(ws);
    }, "new deletion callback must be refused after retirement dispatch timeout");
    ctrlF.settleAndReclaimDeletedDatabase(io, "late-del-f").wait(ws);
    ctrlF.beginDeparture().wait(ws);
    check(ctrlF.state().retainedDeletedDatabases.empty() &&
        ctrlF.state().retirementDispatched && depStore.persisted["node-f"].retirementDispatched,
        "subsequent saves preserve durable retirementDispatched == true and reject late deletions");

    // Restart against the STILL-ABSENT bucket record -> NodeRegistrationGate MUST refuse!
    FakeNodeDirectory dirF(store);
    FakeEpochPublisher pubF(store, dirF);
    NodeRegistrationGate gateF("node-f", "inst-after-timeout", store, dirF, depStore);
    check(!gateF.registerAndActivateEpoch(2, pubF).wait(ws) &&
        pubF.publishAttempts == 0 && dirF.localHistory.empty() && gateF.stoppedForGood(),
        "restart refuses registration while original timed-out retirement remains in flight");

    // Original delayed retirement lands in bucket cleanly.
    store.commitDelayedCreate();
    check(store.retiredRecords.contains("node-f") && !mayRegister(store, "node-f").wait(ws),
        "delayed voluntary retirement landed and permanently blocks id");
  }

  // Every individual persisted voluntary precondition field must be enforced.
  {
    FakeRetirementStore store;
    FakeVoluntaryDepartureStore depStore;
    const Retirement req{"node-v", "check-fields", "node-v", 4000};
    for (int omit = 0; omit < 7; ++omit) {
      VoluntaryDepartureState st{};
      st.departureIntentPersisted = (omit != 0);
      st.partnerAppendsClosed = (omit != 1);
      st.ownerAdmissionClosed = (omit != 2);
      if (omit == 3) st.unsettledAdmittedAppends.insert("app-1");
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
//    self-retirement with LIVE pending wait, NAMESPACE_GONE, reclamation
// ---------------------------------------------------------------------------
void testTrackerRulesAndLifecycle(kj::WaitScope& ws) {
  FakeVoluntaryDepartureStore cleanDep;

  // Item 6: First owner opening without a previous term (candidate 1, lastOpen 0).
  {
    const Shard firstShard{NS1, 0};
    auto t = makeRecoveredTracker("node-1", cleanDep, ws);
    TermRecord noPrev{};
    noPrev.shard = firstShard;
    noPrev.number = 0;
    auto w = t.observeTakeover(noPrev, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
    check(!w.has_value(), "first-term OPEN has no wait");
    auto dec = t.checkRequest(firstShard);
    check(dec.action == ShardRequestAction::SERVE && dec.writesAllowed,
        "first-term OPEN (candidate 1, lastOpen 0) serves shard via observeTakeover");

    const Shard firstShard2{NS1, 1};
    t.observeFirstTerm(firstShard2, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
    check(t.checkRequest(firstShard2).action == ShardRequestAction::SERVE &&
        t.checkRequest(firstShard2).writesAllowed,
        "first-term OPEN serves shard via observeFirstTerm");
  }

  // Partner changes that wrote nothing (terms.h, changePartners).
  {
    // A delayed result of an older attempt keeps a newer wait and its answers.
    const Shard waiting{NS1, 11};
    auto tracker = makeRecoveredTracker("node-1", cleanDep, ws);
    const auto term7 = makeTerm(waiting, 7, "node-1", 1, {"node-2", "node-3"}, 1);
    auto term8 = makeTerm(waiting, 8, "node-1", 1, {"node-2", "node-3"}, 1);
    term8.previousOwner = term7.owner;
    (void)tracker.observeTakeover(term8, Takeover{Takeover::WAITING, 9, 8, 2, 0, {"node-2", "node-3"}, 1});
    check(tracker.recordPartnerAnswer(waiting, 9, "node-2", true, 1), "first answer for candidate 9");
    for (auto status : {Takeover::UNCHANGED, Takeover::DRAINING}) {
      auto wait = tracker.observeTakeover(term7, Takeover{status, 8, 7, 0, 0, {}, 1});
      check(wait && wait->candidate == 9 && wait->received == 1 &&
          wait->missing == std::vector<std::string>{"node-3"} &&
          tracker.checkRequest(waiting).action == ShardRequestAction::WAIT_ERROR,
          "delayed partner change result dropped a newer wait");
    }

    // DRAINING closes writes on the opened term until the same candidate
    // opens. A result delayed past that opening changes nothing.
    const Shard draining{NS1, 12};
    const auto term1 = makeTerm(draining, 1, "node-1", 1, {"node-2"}, 1);
    tracker.observeFirstTerm(draining, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
    check(tracker.checkRequest(draining).writesAllowed, "first term did not open");
    check(!tracker.observeTakeover(term1, Takeover{Takeover::DRAINING, 2, 1, 0, 0, {}, 1}) &&
        tracker.checkRequest(draining).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(draining).writesAllowed, "fenced term kept serving writes");
    // A second attempt's OPEN of term 1, delayed past the drain.
    tracker.observeFirstTerm(draining, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
    check(tracker.checkRequest(draining).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(draining).writesAllowed, "a delayed OPEN reopened the fenced term");
    check(!tracker.observeTakeover(term1, Takeover{Takeover::OPEN, 2, 1, 0, 0, {}, 1}) &&
        tracker.checkRequest(draining).writesAllowed, "replacement at the same candidate did not open");
    check(!tracker.observeTakeover(term1, Takeover{Takeover::DRAINING, 2, 1, 0, 0, {}, 1}) &&
        tracker.checkRequest(draining).action == ShardRequestAction::SERVE, "delayed DRAINING closed term 2");

    // The wait for term 4 is still recorded when the drain of term 4
    // arrives, because both OPEN results for it are delayed. The drain
    // clears that wait, and the delayed OPEN cannot serve term 4.
    const Shard missed{NS1, 13};
    const auto term3 = makeTerm(missed, 3, "node-1", 1, {"node-2", "node-3"}, 1);
    auto term4 = makeTerm(missed, 4, "node-1", 1, {"node-2", "node-3"}, 1);
    term4.previousOwner = term3.owner;
    check(tracker.observeTakeover(term3, Takeover{Takeover::WAITING, 4, 3, 2, 0, {"node-2", "node-3"}, 1}) &&
        tracker.checkRequest(missed).action == ShardRequestAction::WAIT_ERROR, "no wait for term 4");
    check(!tracker.observeTakeover(term4, Takeover{Takeover::DRAINING, 5, 4, 0, 0, {}, 1}) &&
        tracker.checkRequest(missed).action == ShardRequestAction::NOT_HELD, "the drain kept the wait for term 4");
    check(!tracker.observeTakeover(term3, Takeover{Takeover::OPEN, 4, 3, 0, 0, {}, 1}) &&
        tracker.checkRequest(missed).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(missed).writesAllowed, "a delayed OPEN served the drained term");
    check(!tracker.observeTakeover(term4, Takeover{Takeover::OPEN, 5, 4, 0, 0, {}, 1}) &&
        tracker.checkRequest(missed).writesAllowed, "the replacement of term 4 did not open");
  }

  // Items 5, 16, 22
  {
    const Shard shard4{NS1, 5};
    const auto prev4 = makeTerm(shard4, 4, "node-1", 1, {"node-2", "node-3", "node-4"}, 2);
    auto tracker = makeRecoveredTracker("node-3", cleanDep, ws);

    auto w = tracker.observeTakeover(prev4, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-2", "node-3", "node-4"}, 1});
    check(w.has_value() && w->required == 2 && w->received == 0 && w->missing.size() == 3,
        "4-node P=3 C=2 initial wait requires 2 answers");

    check(!tracker.recordPartnerAnswer(shard4, 5, "node-9", true, 1), "unrelated partner ignored");
    check(tracker.waitingFor(shard4)->received == 0, "unrelated partner did not increment received");

    check(!tracker.recordPartnerAnswer(shard4, 5, "node-3", false, 1), "local partner before upload ignored");
    check(tracker.recordPartnerAnswer(shard4, 5, "node-3", true, 1), "local partner after upload counted");
    check(!tracker.recordPartnerAnswer(shard4, 5, "node-3", true, 1), "local partner duplicate ignored");
    check(tracker.waitingFor(shard4)->received == 1 && !tracker.readyToOpen(shard4, 5),
        "1 of 2 answers still waiting");

    auto wMonotonic = tracker.observeTakeover(prev4,
        Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-2", "node-3", "node-4"}, 1});
    check(wMonotonic.has_value() && wMonotonic->received == 1 &&
        (wMonotonic->missing == std::vector<std::string>{"node-2", "node-4"}),
        "repeated WAITING update preserves already-recorded local answer");

    tracker.notePeerTimeoutOrLeaseExpiry(shard4, "node-2");
    check(!tracker.readyToOpen(shard4, 5) && !tracker.markOpened(shard4, 5, 1),
        "timeout/expiry must not waive missing partner");

    check(tracker.recordPartnerAnswer(shard4, 5, "node-2", true, 1), "second partner answer counted");
    check(tracker.readyToOpen(shard4, 5) && !tracker.checkRequest(shard4).writesAllowed,
        "readyToOpen with 2/3 partners, writes still closed before markOpened");
    check(tracker.markOpened(shard4, 5, 1) && tracker.checkRequest(shard4).writesAllowed,
        "shard4 opens after 2 of 3 partners answer");

    const Shard s7{NS1, 7};
    const auto prev6 = makeTerm(s7, 6, "node-1", 1, {"node-2", "node-3"}, 1);
    tracker.observeTakeover(prev6, Takeover{Takeover::WAITING, 7, 6, 2, 0, {"node-2", "node-3"}, 1});
    expectInvalidArg([&] { tracker.markReplaced(s7, 0); },
        "unnumbered markReplaced(0) must be rejected on waiting term 7");
    expectInvalidArg([&] {
      (void)tracker.observeTakeover(prev6, Takeover{Takeover::SUPERSEDED, 0, 6, 0, 0, {}, 1});
    }, "unnumbered SUPERSEDED(0) must be rejected on waiting term 7");
    tracker.markReplaced(s7, 6);
    (void)tracker.observeTakeover(prev6, Takeover{Takeover::SUPERSEDED, 6, 6, 0, 0, {}, 1});
    check(tracker.checkRequest(s7).action == ShardRequestAction::WAIT_ERROR &&
        tracker.waitingFor(s7).has_value() && tracker.waitingFor(s7)->candidate == 7,
        "unnumbered and delayed lower-term replacements must not clear waiting term 7");

    auto wUp = tracker.observeTakeover(prev6, Takeover{Takeover::WAITING, 7, 6, 2, 1, {"node-3"}, 1});
    check(wUp.has_value() && wUp->received == 1, "valid update for term 7 still accepted");
    check(tracker.recordPartnerAnswer(s7, 7, "node-3", true, 1) && tracker.markOpened(s7, 7, 1),
        "term 7 opens cleanly after delayed replacements");
    expectInvalidArg([&] { tracker.markReplaced(s7, 0); },
        "unnumbered markReplaced(0) must be rejected on opened term 7");
    expectInvalidArg([&] {
      (void)tracker.observeTakeover(prev6, Takeover{Takeover::SUPERSEDED, 0, 6, 0, 0, {}, 1});
    }, "unnumbered SUPERSEDED(0) must be rejected on opened term 7");
    tracker.markReplaced(s7, 6);
    (void)tracker.observeTakeover(prev6, Takeover{Takeover::SUPERSEDED, 6, 6, 0, 0, {}, 1});
    check(tracker.checkRequest(s7).action == ShardRequestAction::SERVE &&
        tracker.checkRequest(s7).writesAllowed,
        "unnumbered and delayed lower-term replacements must not close opened term 7");
    // A partner change that is no longer needed keeps term 7 serving.
    const auto term7 = makeTerm(s7, 7, "node-1", 1, {"node-2", "node-3"}, 1);
    check(!tracker.observeTakeover(term7, Takeover{Takeover::UNCHANGED, 8, 7, 0, 0, {}, 1}) &&
        tracker.checkRequest(s7).action == ShardRequestAction::SERVE && tracker.checkRequest(s7).writesAllowed,
        "an unneeded partner change closed opened term 7");
    // Term 7 itself kept serving, not the uncreated term 8: replacing 7 closes it.
    tracker.markReplaced(s7, 7);
    check(tracker.checkRequest(s7).action == ShardRequestAction::NOT_HELD, "UNCHANGED served as term 8");

    const Shard sRep{NS1, 9};
    const auto prev8 = makeTerm(sRep, 8, "node-1", 1, {"node-2", "node-3"}, 1);
    tracker.observeTakeover(prev8, Takeover{Takeover::WAITING, 9, 8, 2, 0, {"node-2", "node-3"}, 1});
    tracker.markReplaced(sRep, 9);
    check(!tracker.recordPartnerAnswer(sRep, 9, "node-2", true, 1) &&
        tracker.checkRequest(sRep).action == ShardRequestAction::NOT_HELD,
        "late answer for replaced candidate is ignored");

    const Shard soleShard1{NS2, 1};
    const auto solePrev1 = makeTerm(soleShard1, 2, "solo-1", 1, {}, 0);
    tracker.observeTakeover(solePrev1, Takeover{Takeover::WAITING, 3, 2, 1, 0, {"solo-1"}, 1});
    check(!tracker.recordPartnerAnswer(soleShard1, 3, "solo-1", true, 1),
        "partner answer API does not apply to sole-holder term");
    check(!tracker.recordSoleHolderRelease(soleShard1, 3, "other", 1), "wrong sole holder ignored");
    check(tracker.recordSoleHolderRelease(soleShard1, 3, "solo-1", 1) && tracker.markOpened(soleShard1, 3, 1),
        "sole holder release opens shard");

    const Shard soleShard2{NS2, 2};
    const auto solePrev2 = makeTerm(soleShard2, 2, "solo-2", 1, {}, 0);
    tracker.observeTakeover(solePrev2, Takeover{Takeover::WAITING, 3, 2, 1, 0, {"solo-2"}, 1});
    FakeRetirementStore soleStore;
    soleStore.seedNode("solo-2", 1);
    FakeExclusion soleExcl;
    soleExcl.excludedAt["solo-2"] = 100;
    soleExcl.views["solo-2"] = MembershipView{500, {MembershipLease{1, 400}}, false};
    (void)retireNode(soleStore, Retirement{"solo-2", "lost sole holder", "ops", 500},
        UnreachableProof{&soleExcl, OperatorConfirmation{true, true}}).wait(ws);
    check(tracker.applyVerifiedRetirement(soleStore, "solo-2").wait(ws) &&
        tracker.readyToOpen(soleShard2, 3) && tracker.markOpened(soleShard2, 3, 1),
        "sole-holder retirement unblocks and opens waiting shard");

    const Shard pendingWaitBeforeSelfRetire{NS2, 9};
    const auto prevPending = makeTerm(pendingWaitBeforeSelfRetire, 1, "node-1", 1, {"node-2"}, 1);
    tracker.observeTakeover(prevPending, Takeover{Takeover::WAITING, 2, 1, 1, 0, {"node-2"}, 1});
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

    tracker.observeTakeover(prevPending, Takeover{Takeover::WAITING, 3, 1, 1, 0, {"node-2"}, 1});
    tracker.observeFirstTerm(Shard{NS2, 10}, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
    check(tracker.allWaiting().empty() &&
        tracker.checkRequest(Shard{NS2, 10}).action == ShardRequestAction::NOT_HELD,
        "self-retired node refuses future waits and opens");
  }

  // Item 2: NAMESPACE_GONE
  {
    const Shard shardA{NS1, 1};
    const Shard shardB{NS1, 2};
    const Shard otherNsShard{NS2, 1};
    auto tracker = makeRecoveredTracker("node-1", cleanDep, ws);

    tracker.observeTakeover(makeTerm(shardA, 4, "n0", 1, {"n2"}, 1),
        Takeover{Takeover::OPEN, 5, 4, 1, 1, {}, 1});
    tracker.observeTakeover(makeTerm(shardB, 3, "n0", 1, {"n2"}, 1),
        Takeover{Takeover::WAITING, 4, 3, 1, 0, {"n2"}, 1});
    tracker.observeFirstTerm(otherNsShard, Takeover{Takeover::OPEN, 2, 0, 0, 0, {}, 1});
    check(tracker.checkRequest(shardA).writesAllowed && tracker.checkRequest(otherNsShard).writesAllowed,
        "shardA and NS2 initially serving");

    TermRecord lowPrev{};
    lowPrev.shard = shardB;
    lowPrev.number = 0;
    tracker.observeTakeover(lowPrev, Takeover{Takeover::NAMESPACE_GONE, 1, 0, 0, 0, {}, 1});
    check(tracker.checkRequest(shardA).action == ShardRequestAction::NOT_HELD &&
        !tracker.checkRequest(shardA).writesAllowed,
        "NAMESPACE_GONE on shard B immediately closes already-open shard A");
    check(tracker.checkRequest(shardB).action == ShardRequestAction::NOT_HELD &&
        !tracker.waitingFor(shardB).has_value(),
        "NAMESPACE_GONE cancels shard B wait");

    tracker.observeTakeover(makeTerm(shardB, 9, "n0", 1, {"n2"}, 1),
        Takeover{Takeover::OPEN, 10, 9, 1, 1, {}, 1});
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
    auto tracker = makeRecoveredTracker("node-1", cleanDep, ws);
    const auto bigNs = hexNamespace(9999);
    for (uint32_t s = 0; s < 1024; ++s) {
      tracker.observeFirstTerm(Shard{bigNs, s}, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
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
      tracker.observeFirstTerm(s0, Takeover{Takeover::OPEN, 1, 0, 0, 0, {}, 1});
      tracker.observeTakeover(makeTerm(s1, 1, "n0", 1, {"n2"}, 1),
          Takeover{Takeover::WAITING, 2, 1, 1, 0, {"n2"}, 1});
      tracker.markReplaced(s1, 3);
      tracker.reclaimShard(s1);
      tracker.observeNamespaceDeleted(ns);
      tracker.reclaimNamespace(ns);
    }
    check(tracker.retainedShardHistoryCount() == 0 && tracker.retainedDeletedNamespaceCount() == 0,
        "1024 successive deleted namespaces leave zero retained memory");

    Shard liveShard{NS2, 77};
    tracker.observeFirstTerm(liveShard, Takeover{Takeover::OPEN, 4, 0, 0, 0, {}, 1});
    tracker.reclaimShard(liveShard);
    check(tracker.checkRequest(liveShard).writesAllowed && tracker.retainedShardHistoryCount() == 1,
        "reclaimShard preserves active shard state");
  }
}

// ---------------------------------------------------------------------------
// 9. Exhaustive causal schedules + live epoch 9 introduced BETWEEN attempts
//    (Review Items 12 and 29)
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

void testRetiredPartnerWait(kj::WaitScope& ws) {
  const Shard shard{NS1, 7};
  auto old = makeTerm(shard, 1, "lost", 1, {"a", "b", "c"}, 2);
  FakeVoluntaryDepartureStore cleanDep;
  FakeRetirementStore store;
  for (std::string id : {"a", "b", "c"}) {
    store.retiredRecords.emplace(id, Retirement{id, "lost", "ops", 500});
  }
  Takeover initial{Takeover::WAITING, 2, 1, 2, 0, {"a", "b", "c"}, 1};
  Takeover retired{Takeover::WAITING, 2, 1, 1, 0, {"a"}, 1, 0, {"b", "c"}};
  expectInvalidArg([&] {
    (void)waiting(old, Takeover{Takeover::WAITING, 2, 1, 2, 0, {"a", "b", "c"}, 1, 0, {"other"}});
  }, "unrelated retirement cannot change the previous term");
  {
    auto tracker = makeRecoveredTracker("successor", cleanDep, ws);
    const Shard other{NS1, 8};
    auto y = makeTerm(other, 1, "lost", 1, {"a", "b", "c"}, 2);
    tracker.observeTakeover(old, initial);
    tracker.observeTakeover(y, initial);
    check(tracker.recordPartnerAnswer(other, 2, "a", true, 1), "missing answer on Y");
    tracker.observeTakeover(old, {Takeover::WAITING, 2, 1, 2, 0, {"b", "c"}, 1, 0, {"a"}});
    check(tracker.waitingFor(other) == WaitingShard{other, 2, 1, 2, 0, {"b", "c"}},
        "retired A still counted on Y");
    tracker.observeTakeover(y, initial);
    check(!tracker.recordPartnerAnswer(other, 2, "a", true, 1) &&
        tracker.recordPartnerAnswer(other, 2, "b", true, 1) && !tracker.readyToOpen(other, 2),
        "B opened Y without C");
    verifyTrackerStatusMatches(tracker, {{shard, 2, 1, 2, 0, {"b", "c"}}, {other, 2, 1, 2, 1, {"c"}}});
  }
  {
    auto tracker = makeRecoveredTracker("successor", cleanDep, ws);
    tracker.observeTakeover(old, initial);
    check(tracker.recordPartnerAnswer(shard, 2, "a", true, 1) &&
        tracker.recordPartnerAnswer(shard, 2, "b", true, 1) && tracker.readyToOpen(shard, 2),
        "A and B should reach quorum");
    check(tracker.applyVerifiedRetirement(store, "a").wait(ws) && !tracker.readyToOpen(shard, 2) &&
        !tracker.recordPartnerAnswer(shard, 2, "a", true, 1) && !tracker.markOpened(shard, 2, 1),
        "retiring A failed to revoke readiness");
    verifyTrackerStatusMatches(tracker, {{shard, 2, 1, 2, 1, {"c"}}});
    check(tracker.recordPartnerAnswer(shard, 2, "c", true, 1) && tracker.readyToOpen(shard, 2),
        "C did not restore readiness");
  }
  {
    auto tracker = makeRecoveredTracker("successor", cleanDep, ws);
    tracker.observeTakeover(old, {Takeover::WAITING, 2, 1, 0, 0, {}, 1, 0, {"a", "b", "c"}});
    auto held = tracker.checkRequest(shard);
    check(tracker.readyToOpen(shard, 2) && held.httpStatus == 503 && !held.writesAllowed &&
        held.wait == WaitingShard{shard, 2, 1, 0, 0, {}}, "zero-of-zero wait bypassed OPEN");
  }
  for (bool fromRecovery : {false, true}) {
    auto tracker = makeRecoveredTracker("successor", cleanDep, ws);
    tracker.observeTakeover(old, initial);
    check(tracker.recordPartnerAnswer(shard, 2, "b", true, 1), "B answered before retirement");
    if (fromRecovery) {
      tracker.observeTakeover(old, retired);
    } else {
      for (auto id : {"b", "c", "b"}) {
        check(tracker.applyVerifiedRetirement(store, id).wait(ws), "missing retirement");
      }
    }
    tracker.observeTakeover(old, initial);
    tracker.notePeerTimeoutOrLeaseExpiry(shard, "a");
    check(!tracker.recordPartnerAnswer(shard, 2, "c", true, 1) && !tracker.readyToOpen(shard, 2),
        "timeout or late answer replaced A");
    WaitingShard expected{shard, 2, 1, 1, 0, {"a"}};
    verifyTrackerStatusMatches(tracker, {expected});
    auto decision = tracker.checkRequest(shard);
    check(decision.action == ShardRequestAction::WAIT_ERROR && decision.httpStatus == 503 &&
        !decision.writesAllowed && decision.wait == expected, "A must still be required");
    capnp::MallocMessageBuilder message;
    auto error = parseJson(message, decision.errorJson);
    auto missing = json::field(error, "missingPartners").getArray();
    check(json::field(error, "requiredAnswers").getNumber() == 1 &&
        json::field(error, "receivedAnswers").getNumber() == 0 && missing.size() == 1 &&
        std::string(missing[0].getString().cStr()) == "a",
        "request must report only A missing, zero of one received");

    check(tracker.applyVerifiedRetirement(store, "a").wait(ws) && tracker.readyToOpen(shard, 2) &&
        !tracker.checkRequest(shard).writesAllowed, "last retirement bypassed OPEN");
    verifyTrackerStatusMatches(tracker, {{shard, 2, 1, 0, 0, {}}});
    check(tracker.markOpened(shard, 2, 1), "all retired still waiting");
  }
}

void testExhaustiveSchedules(kj::WaitScope& ws) {
  const Shard shardA{NS1, 1};
  const Shard shardB{NS1, 2};
  const auto prevA = makeTerm(shardA, 2, "node-1", 1, {"node-2", "node-3"}, 1);
  const auto prevB = makeTerm(shardB, 4, "node-1", 1, {"node-3", "node-4"}, 1);
  FakeVoluntaryDepartureStore cleanDep;

  // Sweep 1: All 9! / 5! = 3,024 legal causal schedules (dispatch < persist < reply-loss < retry < removeDurableUsage).
  std::array<int, 9> mask1{0, 0, 0, 0, 0, 1, 1, 1, 1};
  uint32_t schedules1 = 0;
  uint32_t schedulesSeeingEpoch9 = 0;
  do {
    std::array<int, 4> indep1{5, 6, 7, 8};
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
      exclusion.epochExpiryMs[9] = 450;
      exclusion.dynamicNowMs = 500;

      auto tracker = makeRecoveredTracker("node-5", cleanDep, ws);
      tracker.observeTakeover(prevA, Takeover{Takeover::WAITING, 3, 2, 2, 0, {"node-2", "node-3"}, 1});
      tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}, 1});

      bool n2Returned = false;
      bool n3RetiredDurable = false;
      bool n3CleanupFinished = false;
      bool shardBReplaced = false;
      bool shardAOpened = false;

      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> createFulfiller;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> replyLossFulfiller;
      kj::Maybe<kj::Promise<void>> replyEnteredPromise;
      kj::Maybe<kj::Promise<Retirement>> attempt1Task;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> durableUsageFulfiller;
      kj::Maybe<kj::Promise<Retirement>> retryTask;

      for (int ev : seq) {
        switch (ev) {
          case 0: {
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
          case 1: {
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
          case 2: {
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
          case 3: {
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
          case 4: {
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
          case 5:
            check(tracker.recordPartnerAnswer(shardA, 3, "node-2", true, 1), "n2 answer accepted");
            n2Returned = true;
            break;
          case 6:
            tracker.markReplaced(shardB, 6);
            shardBReplaced = true;
            tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}, 1});
            break;
          case 7:
            store.membershipKeys["node-3"].insert(
                state::key(state::MemberKey{"node-3", 9, state::MemberKey::REGISTRATION}));
            break;
          case 8:
            if (auto it = store.membershipKeys.find("node-3"); it != store.membershipKeys.end()) {
              it->second.erase(state::key(state::MemberKey{"node-3", 1, state::MemberKey::HEARTBEAT}));
              if (it->second.empty()) store.membershipKeys.erase(it);
            }
            break;
        }

        bool sawRetired = tracker.applyVerifiedRetirement(store, "node-3").wait(ws);
        check(sawRetired == n3RetiredDurable, "successor observes retirement iff durable");

        const bool expectedReadyA = (n2Returned && n3RetiredDurable);
        if (!shardAOpened) {
          check(tracker.readyToOpen(shardA, 3) == expectedReadyA,
              "readyToOpen(shardA) must match independent model (n2Returned && n3RetiredDurable)");
          if (expectedReadyA) {
            check(tracker.markOpened(shardA, 3, 1), "shardA must open once independent model is ready");
            shardAOpened = true;
          }
        }

        std::vector<WaitingShard> expectedWaits;
        auto decA = tracker.checkRequest(shardA);
        if (shardAOpened) {
          check(decA.action == ShardRequestAction::SERVE && decA.writesAllowed, "opened shardA serves");
        } else {
          std::vector<std::string> missA;
          if (!n2Returned) missA.push_back("node-2");
          if (!n3RetiredDurable) missA.push_back("node-3");
          WaitingShard expA{shardA, 3, 2, n3RetiredDurable ? 1u : 2u, n2Returned ? 1u : 0u, missA};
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
          WaitingShard expB{shardB, 5, 4, n3RetiredDurable ? 1u : 2u, 0, missB};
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

  // Item 29: Introduce live epoch 9 BETWEEN retirement attempts and verify retry rechecks and refuses!
  {
    FakeRetirementStore store;
    store.seedNode("node-3", 1);
    FakeExclusion exclusion;
    exclusion.excludedAt["node-3"] = 100;
    exclusion.dynamicStore = &store;
    exclusion.epochExpiryMs[1] = 400;
    exclusion.epochExpiryMs[9] = 900;
    exclusion.dynamicNowMs = 500;

    // Attempt 1: only epoch 1 exists (expired at 400 <= 500), create fails before write.
    store.failCreateBeforeWrite = true;
    expectStorageFailure([&] {
      (void)retireNode(store, Retirement{"node-3", "attempt-1", "ops", 500},
          UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    }, "attempt 1 fails before write");
    check(exclusion.lastObservedEpochs == std::set<uint64_t>{1} &&
        exclusion.membershipReads == 1 && store.retiredRecords.empty() &&
        exclusion.excludedSinceMs("node-3") == std::optional<uint64_t>{100},
        "attempt 1 saw only epoch 1 and kept exclusion active");

    // Introduce live epoch 9 BETWEEN attempts!
    store.membershipKeys["node-3"].insert(
        state::key(state::MemberKey{"node-3", 9, state::MemberKey::REGISTRATION}));
    exclusion.dynamicNowMs = 600;  // epoch 9 expires at 900 -> still active!

    // Attempt 2 (retry): MUST recheck current membership, observe epoch 9, and refuse!
    expectKjFailure([&] {
      (void)retireNode(store, Retirement{"node-3", "retry-live-ep9", "ops", 600},
          UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    }, "retry must recheck membership and refuse live epoch 9 introduced between attempts");
    check(exclusion.membershipReads == 2 &&
        exclusion.lastObservedEpochs == std::set<uint64_t>{1, 9} &&
        store.retiredRecords.empty() &&
        exclusion.excludedSinceMs("node-3") == std::optional<uint64_t>{100},
        "retry rechecked membership, saw live epoch 9, wrote no record and kept exclusion");

    // Attempt 3 (retry after epoch 9 expires at t=900): succeeds and deletes both epoch 1 and epoch 9!
    exclusion.dynamicNowMs = 900;
    auto rec = retireNode(store, Retirement{"node-3", "retry-after-ep9-expired", "ops", 900},
        UnreachableProof{&exclusion, OperatorConfirmation{true, true}}).wait(ws);
    check(rec.unixMs == 900 && exclusion.membershipReads == 3 &&
        exclusion.lastObservedEpochs == std::set<uint64_t>{1, 9} &&
        !store.membershipKeys.contains("node-3") &&
        exclusion.durableNotified.contains("node-3"),
        "retry after epoch 9 expired succeeded and removed both epochs");
  }

  // Sweep 2: All 8! / 5! = 336 legal causal schedules with timeout BEFORE persistence.
  std::array<int, 8> mask2{0, 0, 0, 0, 0, 1, 1, 1};
  uint32_t schedules2 = 0;
  do {
    std::array<int, 3> indep2{5, 6, 7};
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
      auto tracker = makeRecoveredTracker("node-5", cleanDep, ws);
      tracker.observeTakeover(prevA, Takeover{Takeover::WAITING, 3, 2, 2, 0, {"node-2", "node-3"}, 1});
      tracker.observeTakeover(prevB, Takeover{Takeover::WAITING, 5, 4, 2, 0, {"node-3", "node-4"}, 1});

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
          check(tracker.recordPartnerAnswer(shardA, 3, "node-2", true, 1), "n2 answer accepted");
          n2Returned = true;
        } else if (ev == 6) {
          tracker.notePeerTimeoutOrLeaseExpiry(shardB, "node-4");
        } else if (ev == 7) {
          check(!tracker.recordPartnerAnswer(shardB, 5, "unrelated-9", true, 1), "unrelated ignored");
        }

        check(tracker.applyVerifiedRetirement(store, "node-3").wait(ws) == n3Durable,
            "sweep-2 retirement visibility matches durability");

        const bool expectedReadyA = (n2Returned && n3Durable);
        if (!shardAOpened) {
          check(tracker.readyToOpen(shardA, 3) == expectedReadyA,
              "sweep-2 readyToOpen(shardA) must match independent model");
          if (expectedReadyA) {
            check(tracker.markOpened(shardA, 3, 1), "sweep-2 shardA opens once ready");
            shardAOpened = true;
          }
        }

        std::vector<WaitingShard> expectedWaits;
        auto decA = tracker.checkRequest(shardA);
        if (shardAOpened) {
          check(decA.action == ShardRequestAction::SERVE && decA.writesAllowed,
              "sweep-2 opened shardA serves");
        } else {
          std::vector<std::string> missA;
          if (!n2Returned) missA.push_back("node-2");
          if (!n3Durable) missA.push_back("node-3");
          WaitingShard expA{shardA, 3, 2, n3Durable ? 1u : 2u, n2Returned ? 1u : 0u, missA};
          check(decA.action == ShardRequestAction::WAIT_ERROR && decA.httpStatus == 503 &&
              !decA.writesAllowed && decA.wait == expA,
              "sweep-2 shardA exact wait request decision");
          expectedWaits.push_back(expA);
        }

        std::vector<std::string> missB;
        if (!n3Durable) missB.push_back("node-3");
        missB.push_back("node-4");
        WaitingShard expB{shardB, 5, 4, n3Durable ? 1u : 2u, 0, missB};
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

  s3.bare404OnGetAndDelete = true;
  uint32_t listsBeforeBare = s3.listCalls;
  check(mayRegister(*retStore, target).wait(ws), "bare 404 confirmed absent via listPage");
  check(s3.listCalls == listsBeforeBare + 1, "bare 404 triggered exact-prefix listPage confirmation");
  s3.bare404OnGetAndDelete = false;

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

  // Review Item 18: 201 epochs × 5 kinds = 1,005 member keys (+ 1 probe):
  // 804 heartbeat/draining/suspects/summary keys and the first 196 epochs/... registration keys
  // sort onto page 1; the trailing 5 epochs/... registration keys (epochs 197-201) and the probe
  // sort onto page 2. Verify EVERY SINGLE ONE of all 1,005 member keys is removed across both pages!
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
        "page-2 probe and hourly usage preserved across 1,005-key multi-page cleanup");
  }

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

  {
    FakeVoluntaryDepartureStore cleanDep;
    const std::string badNode = "node-mismatched";
    const auto badKey = state::key(state::RetiredNodeKey{badNode});
    const Shard badShard{NS1, 11};
    auto tracker = makeRecoveredTracker("node-1", cleanDep, ws);
    tracker.observeTakeover(makeTerm(badShard, 1, "n0", 1, {badNode}, 1),
        Takeover{Takeover::WAITING, 2, 1, 1, 0, {badNode}, 1});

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

  {
    s3.noSuchBucketMode = true;
    expectStorageFailure([&] { (void)mayRegister(*retStore, target).wait(ws); },
        "404 NoSuchBucket on mayRegister/retired must fail with isStorageFailure");
    expectStorageFailure([&] { (void)readRetirement(store, target, 7).wait(ws); },
        "404 NoSuchBucket on readRetirement must fail with isStorageFailure");
    s3.noSuchBucketMode = false;

    FakeVoluntaryDepartureStore depDu;
    seedDrainedVoluntaryState(depDu, target);
    s3.noSuchBucketDeleteKey = du;
    expectStorageFailure([&] {
      (void)retireNode(*retStore, firstReq, VoluntaryDepartureProof{&depDu}).wait(ws);
    }, "404 NoSuchBucket on DELETE removeDurableUsage must fail with isStorageFailure");
    s3.noSuchBucketDeleteKey.clear();

    s3.noSuchBucketOnList = true;
    expectStorageFailure([&] {
      (void)retireNode(*retStore, firstReq, VoluntaryDepartureProof{&depDu}).wait(ws);
    }, "404 NoSuchBucket on listPage inside removeMembership must fail with isStorageFailure");
    s3.noSuchBucketOnList = false;

    s3.objects[m1] = "{}";
    s3.noSuchBucketDeleteKey = m1;
    expectStorageFailure([&] {
      (void)retireNode(*retStore, firstReq, VoluntaryDepartureProof{&depDu}).wait(ws);
    }, "404 NoSuchBucket on DELETE removeMembership must fail with isStorageFailure");
    s3.noSuchBucketDeleteKey.clear();
  }

  s3.failNextGet500 = true;
  expectStorageFailure([&] { (void)mayRegister(*retStore, target).wait(ws); },
      "GET 500 must fail closed with isStorageFailure");
  s3.failNextGet500 = false;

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

  // The object store counts its connection timeout from this loop's clock,
  // which stands still while a test computes without waiting. Run the one
  // test that opens connections before the CPU-only schedules, so their
  // seconds are not charged to its first connection.
  testObjectStoreIntegration(io);

  testPlacement();
  testWaitingAndFormatting();
  testRetirementCodec();
  testNoBypassOnPublicRetireNode(ws);
  testOperatorConfirmationLeaseExpiryAndCleanupRetry(ws);
  testDelayedRetirementFencedPublicationAndActivation(ws);
  testVoluntaryRetirementRestartAndDeletedSettlement(ws);
  testTrackerRulesAndLifecycle(ws);
  testRetiredPartnerWait(ws);
  testExhaustiveSchedules(ws);

  std::cout << "shard-state tests passed\n";
  return 0;
}
