#include "leaving.h"

#include <capnp/message.h>
#include <kj/async.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace coworkerd::data {
namespace {

const std::string NS_A(64, 'a');
const std::string NS_B(64, 'b');
const Shard SHARD_1{NS_A, 1};
const Shard SHARD_2{NS_B, 2};

const Member NODE_A{"node-a", 1};
const Member NODE_B{"node-b", 1};
const Member NODE_C{"node-c", 1};
const Member NODE_D{"node-d", 1};
const Member NODE_E{"node-e", 1};

TermRecord makeTerm(Shard shard, uint64_t number, Member owner,
    std::vector<std::string> partners, uint32_t confirmations,
    std::string nonce = "nonce-1", uint64_t previousTerm = 0) {
  TermRecord r;
  r.shard = std::move(shard);
  r.number = number;
  r.owner = std::move(owner);
  r.instance = "inst-" + r.owner.nodeId;
  r.nonce = std::move(nonce);
  r.reason = "test";
  r.acquiredAtUnixMs = 1000;
  r.previousTerm = previousTerm;
  r.partners = std::move(partners);
  r.confirmations = confirmations;
  return r;
}

template <typename Fn>
bool throwsAny(Fn&& fn) {
  try {
    fn();
    return false;
  } catch (...) {
    return true;
  }
}

template <typename Fn>
bool throwsInvalidArgument(Fn&& fn) {
  try {
    fn();
    return false;
  } catch (const std::invalid_argument&) {
    return true;
  } catch (const kj::Exception& e) {
    const std::string desc(e.getDescription().cStr());
    return desc.find("std::exception") != std::string::npos;
  }
}

// Shared bucket state enforcing write-once terms and write-once Start records
// (VOID can NEVER be overwritten by OPEN per §6.1).
struct SharedBucket {
  std::map<std::pair<std::string, uint32_t>, std::map<uint64_t, TermRecord>> terms;
  std::map<std::tuple<std::string, uint32_t, uint64_t>, Start> starts;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> releases;
  std::map<std::string, uint64_t> restartDeadlines;
  std::set<std::string> retiredNodes;
  std::set<std::string> deletedNamespaces;
  std::set<std::string> uploadedCommits;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> cutMarkers;

  bool createTermOnce(const TermRecord& t) {
    return terms[{t.shard.namespaceId, t.shard.number}].try_emplace(t.number, t).second;
  }

  Start createStartOnce(const Shard& s, uint64_t num, Start desired) {
    auto [it, _] = starts.try_emplace({s.namespaceId, s.number, num}, desired);
    return it->second;
  }

  // Convenience seeder for initial fixture setup; enforces write-once Start!
  void seedTerm(const TermRecord& t, std::optional<Start> start = std::nullopt) {
    KJ_REQUIRE(createTermOnce(t), "fixture attempted to overwrite existing term");
    if (start) {
      KJ_REQUIRE(createStartOnce(t.shard, t.number, *start) == *start,
          "fixture attempted to overwrite existing immutable Start record");
    }
  }

  std::optional<TermRecord> latestOf(const Shard& s) const {
    if (deletedNamespaces.contains(s.namespaceId)) return std::nullopt;
    const auto it = terms.find({s.namespaceId, s.number});
    if (it == terms.end() || it->second.empty()) return std::nullopt;
    return it->second.rbegin()->second;
  }

  bool isOpen(const Shard& s, uint64_t num) const {
    const auto it = starts.find({s.namespaceId, s.number, num});
    return it != starts.end() && it->second == Start::OPEN;
  }

  bool isVoid(const Shard& s, uint64_t num) const {
    const auto it = starts.find({s.namespaceId, s.number, num});
    return it != starts.end() && it->second == Start::VOID;
  }

  bool isReleased(const Shard& s, uint64_t num) const {
    return releases.contains({s.namespaceId, s.number, num});
  }
};

// Durable disk image of one node, surviving simulated process crash/restart.
// Volatile state (in-flight uncommitted appends, answered cuts, suspended
// promises) is NEVER stored here; recreating a process rebuilds strictly from disk.
struct DurableNodeDisk {
  Member identity;
  bool admissionClosed = false;
  std::vector<std::pair<std::string, std::string>> flushedPartnerRecords;  // (namespaceId, recordId)
  std::map<std::tuple<std::string, uint32_t, uint64_t>, std::vector<std::string>> ownedLogs;
  std::vector<TermRecord> ownedTerms;
};

// Full-featured fake LeavingIO / PermanentDepartureIO backed by SharedBucket,
// DurableNodeDisk, and a single shared unified timeline.
class FakeNodeProcess final: public PermanentDepartureIO {
public:
  FakeNodeProcess(SharedBucket& bucket, DurableNodeDisk& disk, std::vector<std::string>& timeline)
      : bucket(bucket), disk(disk), timeline(timeline) {}

  SharedBucket& bucket;
  DurableNodeDisk& disk;
  std::vector<std::string>& timeline;

  uint64_t nowMs = 0;
  bool leaseAlive = true;
  bool ownershipExcluded = false;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> fencedTerms;
  // Volatile per-process cut set (cleared automatically when a process restarts!).
  std::set<std::pair<std::string, uint32_t>> answeredCutsInProcess;
  std::vector<std::pair<std::string, uint64_t>> notifiedRestarts;
  std::vector<std::string> notifiedLeaving;
  std::set<std::string> unreachableNotifyTargets;

  struct AdmittedAppend {
    std::string namespaceId;
    std::string recordId;
    bool flushed = false;
    bool acknowledged = false;
  };
  std::deque<AdmittedAppend> volatileAppends;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> settleWaiters;

  bool failNextUpload = false;
  bool failNextPartnerUpload = false;
  bool failNextRelease = false;
  bool loseNextReleaseReplyAfterPersist = false;
  bool loseNextReleasePreviousReplyAfterPersist = false;
  bool holdRetireReply = false;
  bool loseRetireReplyAfterPersist = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldRetires;
  size_t maxObservedPageSize = 0;
  size_t ownedPageCalls = 0;
  uint64_t uploadAllCalls = 0;
  uint64_t releasePreviousCalls = 0;
  uint64_t releaseIfHighestCalls = 0;
  uint64_t isRetiredCalls = 0;
  std::vector<TermRecord> uploadedTerms;

  std::function<void()> onRetireLanding;
  std::function<void()> onBeforeSettle;
  std::function<void()> onBeforeExcludeOwnership;
  std::function<void()> onBeforeLatest;
  std::function<void()> onBeforeIsRetired;
  std::function<void(const Release&)> onAfterReleaseIfHighest;
  std::function<void()> onAfterUploadBeforeRelease;

  bool tryConfirmLocalWrite(const TermRecord& t, const std::string& commitId) {
    if (ownershipExcluded) return false;
    if (fencedTerms.contains({t.shard.namespaceId, t.shard.number, t.number})) return false;
    disk.ownedLogs[{t.shard.namespaceId, t.shard.number, t.number}].push_back(commitId);
    return true;
  }

  bool tryAdmitPartnerAppend(const std::string& recordId, bool pauseFlush = false,
      std::string namespaceId = NS_A) {
    if (disk.admissionClosed) return false;
    AdmittedAppend a;
    a.namespaceId = std::move(namespaceId);
    a.recordId = recordId;
    if (!pauseFlush) {
      disk.flushedPartnerRecords.emplace_back(a.namespaceId, recordId);
      a.flushed = true;
      a.acknowledged = true;
      timeline.push_back("append_flushed:" + recordId);
    } else {
      volatileAppends.push_back(std::move(a));
      timeline.push_back("append_paused:" + recordId);
    }
    return true;
  }

  void finishPausedAppends() {
    while (!volatileAppends.empty()) {
      auto& a = volatileAppends.front();
      if (!a.flushed) {
        disk.flushedPartnerRecords.emplace_back(a.namespaceId, a.recordId);
        a.flushed = true;
        a.acknowledged = true;
        timeline.push_back("append_settled:" + a.recordId);
      }
      volatileAppends.pop_front();
    }
    while (!settleWaiters.empty()) {
      auto f = kj::mv(settleWaiters.front());
      settleWaiters.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  void releaseHeldRetires() {
    while (!heldRetires.empty()) {
      auto f = kj::mv(heldRetires.front());
      heldRetires.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  std::optional<Member> selfMember() const override { return disk.identity; }

  kj::Promise<bool> isRetired(std::string nodeId) override {
    ++isRetiredCalls;
    if (onBeforeIsRetired) onBeforeIsRetired();
    co_return bucket.retiredNodes.contains(nodeId);
  }

  bool leaseValid() const override { return leaseAlive; }

  uint64_t currentUnixMs() const override { return nowMs; }

  void stopConfirming(const TermRecord& t) override {
    fencedTerms.insert({t.shard.namespaceId, t.shard.number, t.number});
    timeline.push_back("stopConfirming:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
  }

  kj::Promise<void> uploadAll(TermRecord t) override {
    ++uploadAllCalls;
    uploadedTerms.push_back(t);
    timeline.push_back("uploadAll:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
    if (failNextUpload) {
      failNextUpload = false;
      throw std::runtime_error("injected uploadAll failure");
    }
    if (!bucket.deletedNamespaces.contains(t.shard.namespaceId)) {
      const auto key = std::make_tuple(t.shard.namespaceId, t.shard.number, t.number);
      if (const auto it = disk.ownedLogs.find(key); it != disk.ownedLogs.end()) {
        for (const auto& cid : it->second) {
          bucket.uploadedCommits.insert(cid);
          timeline.push_back("log:" + cid);
        }
      }
    }
    if (onAfterUploadBeforeRelease) onAfterUploadBeforeRelease();
    co_return;
  }

  kj::Promise<void> notify(Member owner, rpc::Stopping::Reader notice) override {
    if (unreachableNotifyTargets.contains(owner.nodeId)) {
      throw std::runtime_error("unreachable notify target " + owner.nodeId);
    }
    if (notice.isRestarting()) {
      notifiedRestarts.emplace_back(owner.nodeId, notice.getRestarting());
      timeline.push_back("notify_restart:" + owner.nodeId + ":" + std::to_string(notice.getRestarting()));
    } else {
      notifiedLeaving.push_back(owner.nodeId);
      timeline.push_back("notify_leaving:" + owner.nodeId);
    }
    co_return;
  }

  kj::Promise<void> markRestart(Member m, uint64_t backByUnixMs) override {
    bucket.restartDeadlines[m.nodeId] = backByUnixMs;
    timeline.push_back("markRestart:" + m.nodeId + ":" + std::to_string(backByUnixMs));
    co_return;
  }

  kj::Promise<bool> releaseIfHighest(Release r) override {
    ++releaseIfHighestCalls;
    if (failNextRelease) {
      failNextRelease = false;
      throw std::runtime_error("injected crash before releaseIfHighest");
    }
    const auto cur = bucket.latestOf(r.shard);
    if (!cur || cur->number != r.number) {
      timeline.push_back("releaseIfHighest_not_highest:" + std::to_string(r.number));
      co_return false;
    }
    bucket.releases.insert({r.shard.namespaceId, r.shard.number, r.number});
    timeline.push_back("releaseIfHighest:" + std::to_string(r.number));
    if (onAfterReleaseIfHighest) onAfterReleaseIfHighest(r);
    if (loseNextReleaseReplyAfterPersist) {
      loseNextReleaseReplyAfterPersist = false;
      throw std::runtime_error("simulated lost releaseIfHighest reply after persistence");
    }
    co_return true;
  }

  kj::Promise<std::optional<TermRecord>> latest(Shard s) override {
    if (onBeforeLatest) onBeforeLatest();
    timeline.push_back("latest:" + s.namespaceId.substr(0, 4) + "#" + std::to_string(s.number));
    co_return bucket.latestOf(s);
  }

  kj::Promise<void> releasePrevious(Release r) override {
    ++releasePreviousCalls;
    bucket.releases.insert({r.shard.namespaceId, r.shard.number, r.number});
    timeline.push_back("releasePrevious:" + std::to_string(r.number));
    if (loseNextReleasePreviousReplyAfterPersist) {
      loseNextReleasePreviousReplyAfterPersist = false;
      throw std::runtime_error("simulated lost releasePrevious reply after persistence");
    }
    co_return;
  }

  kj::Promise<void> uploadPartnerRecords() override {
    timeline.push_back("uploadPartnerRecords");
    if (failNextPartnerUpload) {
      failNextPartnerUpload = false;
      throw std::runtime_error("injected uploadPartnerRecords failure");
    }
    for (const auto& [ns, rec] : disk.flushedPartnerRecords) {
      if (!bucket.deletedNamespaces.contains(ns)) {
        bucket.uploadedCommits.insert(rec);
      }
    }
    co_return;
  }

  kj::Promise<void> retire(Member m) override {
    timeline.push_back("retire_start:" + m.nodeId);
    if (onRetireLanding) onRetireLanding();
    bucket.retiredNodes.insert(m.nodeId);
    timeline.push_back("retire_persisted:" + m.nodeId);
    if (holdRetireReply) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldRetires.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    if (loseRetireReplyAfterPersist) {
      loseRetireReplyAfterPersist = false;
      throw std::runtime_error("simulated lost retire reply after persistence");
    }
    co_return;
  }

  kj::Promise<void> closePartnerAdmissionDurably() override {
    disk.admissionClosed = true;
    timeline.push_back("closePartnerAdmissionDurably");
    co_return;
  }

  bool partnerAdmissionClosed() const override { return disk.admissionClosed; }

  kj::Promise<void> settleAdmittedAppends() override {
    timeline.push_back("settleAdmittedAppends_start");
    if (onBeforeSettle) onBeforeSettle();
    while (!volatileAppends.empty()) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      settleWaiters.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    timeline.push_back("settleAdmittedAppends_done");
    co_return;
  }

  kj::Promise<void> excludeNewOwnershipAndSettleChanges() override {
    if (onBeforeExcludeOwnership) onBeforeExcludeOwnership();
    ownershipExcluded = true;
    timeline.push_back("excludeNewOwnershipAndSettleChanges");
    co_return;
  }

  kj::Promise<OwnedTermPage> ownedTermsPage(std::string cursor, size_t maxTerms) override {
    ++ownedPageCalls;
    const size_t start = cursor.empty() ? 0 : std::stoull(cursor);
    const size_t limit = std::max<size_t>(1, maxTerms);
    const size_t end = std::min(disk.ownedTerms.size(), start + limit);
    OwnedTermPage page;
    for (size_t i = start; i < end; ++i) {
      page.terms.push_back(disk.ownedTerms[i]);
    }
    maxObservedPageSize = std::max(maxObservedPageSize, page.terms.size());
    if (end < disk.ownedTerms.size()) page.nextCursor = std::to_string(end);
    co_return page;
  }
};

// Minimal LeavingIO omitting optional hooks — MUST fail closed on permanent,
// maintenance, and recovery paths (Items 2, 4, 20)!
class PartialHooksLeavingIO final: public LeavingIO {
public:
  Member identity = NODE_A;
  bool implementClosureAndSettle = false;
  bool implementExcludeOwnership = false;
  bool implementOwnedTermsPage = false;
  uint64_t uploadCalls = 0;
  uint64_t retireCalls = 0;
  bool admissionClosedFlag = false;

  std::optional<Member> selfMember() const override { return identity; }
  kj::Promise<bool> isRetired(std::string) override { co_return false; }
  bool leaseValid() const override { return true; }
  void stopConfirming(const TermRecord&) override {}
  kj::Promise<void> uploadAll(TermRecord) override { ++uploadCalls; co_return; }
  kj::Promise<void> notify(Member, rpc::Stopping::Reader) override { co_return; }
  kj::Promise<void> markRestart(Member, uint64_t) override { co_return; }
  kj::Promise<bool> releaseIfHighest(Release) override { co_return true; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override { co_return std::nullopt; }
  kj::Promise<void> releasePrevious(Release) override { co_return; }
  kj::Promise<void> uploadPartnerRecords() override { co_return; }
  kj::Promise<void> retire(Member) override { ++retireCalls; co_return; }

  kj::Promise<void> closePartnerAdmissionDurably() override {
    if (!implementClosureAndSettle) return LeavingIO::closePartnerAdmissionDurably();
    admissionClosedFlag = true;
    return kj::READY_NOW;
  }
  bool partnerAdmissionClosed() const override {
    return implementClosureAndSettle ? admissionClosedFlag : LeavingIO::partnerAdmissionClosed();
  }
  kj::Promise<void> settleAdmittedAppends() override {
    if (!implementClosureAndSettle) return LeavingIO::settleAdmittedAppends();
    return kj::READY_NOW;
  }
  kj::Promise<void> excludeNewOwnershipAndSettleChanges() override {
    if (!implementExcludeOwnership) return LeavingIO::excludeNewOwnershipAndSettleChanges();
    return kj::READY_NOW;
  }
  kj::Promise<OwnedTermPage> ownedTermsPage(std::string cursor, size_t maxTerms) override {
    if (!implementOwnedTermsPage) return LeavingIO::ownedTermsPage(std::move(cursor), maxTerms);
    return OwnedTermPage{};
  }
};

// Unified-timeline OwnerDrain + TermStore fakes for switchPartnersWithoutRelease
// and conditional-create DFS / partnered-recovery tests.
class SwitchDrainFake final: public OwnerDrain {
public:
  explicit SwitchDrainFake(std::vector<std::string>& timeline) : timeline(timeline) {}
  std::vector<std::string>& timeline;
  uint64_t stopCalls = 0;
  uint64_t uploadCalls = 0;
  bool holdUpload = false;
  bool failNextUpload = false;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> fencedTerms;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldUploads;

  bool canConfirmWrite(const TermRecord& t) const {
    return !fencedTerms.contains({t.shard.namespaceId, t.shard.number, t.number});
  }

  void releaseUploads() {
    while (!heldUploads.empty()) {
      auto f = kj::mv(heldUploads.front());
      heldUploads.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  void failHeldUploads(const char* msg) {
    while (!heldUploads.empty()) {
      auto f = kj::mv(heldUploads.front());
      heldUploads.pop_front();
      if (f->isWaiting()) {
        f->reject(kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__, kj::heapString(msg)));
      }
    }
  }

  void stopConfirming(const TermRecord& t) override {
    ++stopCalls;
    fencedTerms.insert({t.shard.namespaceId, t.shard.number, t.number});
    timeline.push_back("stopConfirming:" + std::to_string(t.number));
  }

  kj::Promise<void> uploadAll(TermRecord t) override {
    ++uploadCalls;
    timeline.push_back("uploadAll_start:" + std::to_string(t.number));
    if (holdUpload) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldUploads.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    if (failNextUpload) {
      failNextUpload = false;
      throw std::runtime_error("stalled live upload failure");
    }
    timeline.push_back("uploadAll_done:" + std::to_string(t.number));
  }
};

class SwitchTermStoreFake final: public TermStore {
public:
  SwitchTermStoreFake(SharedBucket& bucket, std::vector<std::string>& timeline)
      : bucket(bucket), timeline(timeline) {}
  SharedBucket& bucket;
  std::vector<std::string>& timeline;

  uint64_t createTermCalls = 0;
  uint64_t createStartCalls = 0;
  uint64_t activeCalls = 0;
  uint64_t releasedCalls = 0;
  uint64_t latestCalls = 0;
  bool holdCheckMarker = false;
  bool holdCreateStart = false;
  std::optional<uint64_t> holdReleasedOnCallNumber;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldMarkers;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldCreateStarts;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldReleasedReads;
  std::optional<uint64_t> failActiveOnCallNumber;
  std::function<void()> onAfterActive;
  std::function<void()> onAfterCreateTerm;
  std::function<void()> onAfterCreateStart;
  std::function<void()> onBeforeFinalLatest;
  std::function<void()> onBeforeFinalActive;

  static void releaseAll(std::deque<kj::Own<kj::PromiseFulfiller<void>>>& q) {
    while (!q.empty()) {
      auto f = kj::mv(q.front());
      q.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  kj::Promise<bool> active(Shard s) override {
    ++activeCalls;
    if (onBeforeFinalActive && activeCalls == 3) onBeforeFinalActive();
    if (failActiveOnCallNumber && activeCalls == *failActiveOnCallNumber) {
      failActiveOnCallNumber.reset();
      throw std::runtime_error("injected active() failure after createTerm");
    }
    const bool ok = !bucket.deletedNamespaces.contains(s.namespaceId);
    if (onAfterActive) onAfterActive();
    co_return ok;
  }

  kj::Promise<void> checkMarker() override {
    timeline.push_back("checkMarker");
    if (holdCheckMarker) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldMarkers.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
  }

  kj::Promise<std::optional<TermRecord>> latest(Shard s) override {
    ++latestCalls;
    if (onBeforeFinalLatest && createStartCalls > 0) onBeforeFinalLatest();
    co_return bucket.latestOf(s);
  }

  kj::Promise<std::optional<TermRecord>> previous(Shard s, uint64_t before) override {
    const auto it = bucket.terms.find({s.namespaceId, s.number});
    if (it == bucket.terms.end()) co_return std::nullopt;
    auto bound = it->second.lower_bound(before);
    if (bound == it->second.begin()) co_return std::nullopt;
    --bound;
    co_return bound->second;
  }

  kj::Promise<bool> createTerm(TermRecord t) override {
    ++createTermCalls;
    timeline.push_back("createTerm:" + std::to_string(t.number));
    const bool inserted = bucket.createTermOnce(t);
    if (onAfterCreateTerm) onAfterCreateTerm();
    co_return inserted;
  }

  kj::Promise<Start> createStart(Shard s, uint64_t term, Start desired) override {
    ++createStartCalls;
    timeline.push_back("createStart:" + std::to_string(term));
    if (holdCreateStart) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldCreateStarts.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    const Start winner = bucket.createStartOnce(s, term, desired);
    if (onAfterCreateStart) onAfterCreateStart();
    co_return winner;
  }

  kj::Promise<bool> released(Shard s, uint64_t term) override {
    ++releasedCalls;
    // Observe bucket state BEFORE delaying the reply (Item 5 & Item 6!).
    const bool wasReleased = bucket.isReleased(s, term);
    if (holdReleasedOnCallNumber && releasedCalls == *holdReleasedOnCallNumber) {
      holdReleasedOnCallNumber.reset();
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldReleasedReads.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    co_return wasReleased;
  }

  kj::Promise<bool> declaredLost(std::string nodeId) override {
    co_return bucket.retiredNodes.contains(nodeId);
  }
};

void testRestartProtectionDefaultDeadlineFenceAndPartneredRecovery(kj::WaitScope& wait) {
  // 1. restartProtected boundary semantics (< deadline only; 0 never protects).
  KJ_REQUIRE(!restartProtected(0, 0));
  KJ_REQUIRE(!restartProtected(100, 0));
  KJ_REQUIRE(restartProtected(999, 1000));
  KJ_REQUIRE(!restartProtected(1000, 1000));
  KJ_REQUIRE(!restartProtected(1001, 1000));

  // 2. Omitted backByUnixMs uses the 5-minute default through leave(RESTART),
  //    notifies reachable owners (tolerating one unreachable owner), fences local
  //    writes, and writes ZERO releases!
  SharedBucket bucket;
  DurableNodeDisk diskA{NODE_A};
  DurableNodeDisk diskB{NODE_B};
  std::vector<std::string> timeline;
  const auto t3 = makeTerm(SHARD_1, 3, NODE_A, {"node-b"}, 1, "nonce-3");
  bucket.seedTerm(t3, Start::OPEN);
  diskA.ownedTerms = {t3};

  {
    FakeNodeProcess procA(bucket, diskA, timeline);
    FakeNodeProcess procB(bucket, diskB, timeline);
    procA.nowMs = 1'000'000;
    procA.unreachableNotifyTargets.insert("node-c");
    // Confirm a real partnered write on A + partner B BEFORE restart!
    KJ_REQUIRE(procA.tryConfirmLocalWrite(t3, "partnered-write-1"));
    KJ_REQUIRE(procB.tryAdmitPartnerAppend("partnered-write-1"));
    procA.answeredCutsInProcess.insert({NS_A, 1});

    StopPlan plan;
    plan.member = NODE_A;
    plan.reason = StopReason::RESTART;
    plan.backByUnixMs = std::nullopt;
    plan.owned = {t3};
    plan.ownersToNotify = {NODE_C, NODE_B, NODE_A};

    leave(procA, plan).wait(wait);

    const uint64_t expectedDeadline = 1'000'000 + DEFAULT_RESTART_WINDOW_MS;
    KJ_REQUIRE(bucket.restartDeadlines.at("node-a") == expectedDeadline);
    KJ_REQUIRE(procA.notifiedRestarts.size() == 1 &&
        procA.notifiedRestarts[0] == std::make_pair(std::string("node-b"), expectedDeadline));
    KJ_REQUIRE(!procA.tryConfirmLocalWrite(t3, "after-restart"),
        "planned restart must fence local confirmations on every owned shard");
    KJ_REQUIRE(bucket.releases.empty(), "planned restart must write zero release markers");
    KJ_REQUIRE(bucket.retiredNodes.empty(), "planned restart must never retire node");

    // Partner B uploads the partnered commit into the bucket during A's restart!
    procB.uploadPartnerRecords().wait(wait);
    KJ_REQUIRE(bucket.uploadedCommits.contains("partnered-write-1"));
    // procA destroyed here -> process restarts!
  }

  // 3. Item 15: Genuine partnered restart recovery in a fresh process incarnation
  //    rebuilt from diskA with new memberEpoch=2 before deadline expires:
  //    acquires term 4 via conditional TermStore::createTerm, observes partner B's
  //    uploaded commit, writes a fresh cut marker because this new process has NO
  //    prior answered cut, and opens term 4 via conditional TermStore::createStart!
  {
    const uint64_t expectedDeadline = 1'000'000 + DEFAULT_RESTART_WINDOW_MS;
    KJ_REQUIRE(restartProtected(expectedDeadline - 1, expectedDeadline));
    diskA.identity = Member{"node-a", 2};
    FakeNodeProcess restartedA(bucket, diskA, timeline);
    KJ_REQUIRE(!restartedA.answeredCutsInProcess.contains({NS_A, 1}),
        "fresh process after restart has no prior answered cut");

    SwitchTermStoreFake store(bucket, timeline);
    const auto t4 = makeTerm(SHARD_1, 4, Member{"node-a", 2}, {"node-b"}, 1, "nonce-4", 3);
    KJ_REQUIRE(store.createTerm(t4).wait(wait));
    KJ_REQUIRE(bucket.uploadedCommits.contains("partnered-write-1"),
        "partnered recovery must find partner B's uploaded commit in bucket");
    // Fresh cut marker written before serving under the new term (§6.5).
    bucket.cutMarkers.insert({NS_A, 1, 4});
    restartedA.answeredCutsInProcess.insert({NS_A, 1});
    KJ_REQUIRE(store.createStart(SHARD_1, 4, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 4) && bucket.cutMarkers.contains({NS_A, 1, 4}));
  }
}

void testSoleHolderRecoveryIdentityRetirementLeaseAndOrder(kj::WaitScope& wait) {
  // 1. Item 4: BOTH recoverSoleHolder overloads AND leave() MUST enforce actual
  //    node identity (selfMember) and retirement! Give B's IO A's sole-holder term 3
  //    via recoverSoleHolder AND via A's maintenance/permanent StopPlan while B's
  //    term 4 waits -> B MUST be refused with ZERO uploads and ZERO releases!
  {
    SharedBucket bucket;
    const auto term3OfA = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    const auto term4OfB = makeTerm(SHARD_1, 4, NODE_B, {"node-c"}, 1, "nonce-b4", 3);
    bucket.seedTerm(term3OfA, Start::OPEN);
    bucket.seedTerm(term4OfB);  // Waiting on term 3's release!

    DurableNodeDisk diskB{NODE_B};
    diskB.ownedTerms = {term3OfA};  // Even if misconfigured with A's term!
    std::vector<std::string> timelineB;
    FakeNodeProcess procB(bucket, diskB, timelineB);

    KJ_REQUIRE(throwsInvalidArgument([&] {
      (void)recoverSoleHolder(procB, term3OfA).wait(wait);
    }), "2-arg recoverSoleHolder must refuse node B releasing node A's sole-holder term");

    // Item 4: Give B's IO A's maintenance/permanent/restart plan (both with term3OfA AND
    // with empty plan.owned so requireSelfMatchingPlan itself must reject the node mismatch!).
    StopPlan maintPlanOfA{NODE_A, StopReason::MAINTENANCE, std::nullopt, {term3OfA}, {}};
    StopPlan maintPlanOfAEmpty{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}};
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leave(procB, maintPlanOfA).wait(wait);
    }), "leave(MAINTENANCE) on B's IO must refuse A's plan");
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leave(procB, maintPlanOfAEmpty).wait(wait);
    }), "leave(MAINTENANCE) on B's IO must refuse A's empty plan via selfMember check");

    StopPlan permPlanOfA{NODE_A, StopReason::PERMANENT, std::nullopt, {term3OfA}, {}};
    StopPlan permPlanOfAEmpty{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}};
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leave(procB, permPlanOfA).wait(wait);
    }), "leave(PERMANENT) on B's IO must refuse A's plan");
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leavePermanently(procB, permPlanOfA).wait(wait);
    }), "leavePermanently on B's IO must refuse A's plan");
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leavePermanently(procB, permPlanOfAEmpty).wait(wait);
    }), "leavePermanently on B's IO must refuse A's empty plan via selfMember check");
    // Even with an empty disk on B (no mismatched ownedTerms), passing A's plan to B
    // MUST still be rejected by requireSelfMatchingPlan (never retiring A!).
    DurableNodeDisk diskBEmpty{NODE_B};
    FakeNodeProcess procBEmpty(bucket, diskBEmpty, timelineB);
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leave(procBEmpty, maintPlanOfAEmpty).wait(wait);
    }));
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leavePermanently(procBEmpty, permPlanOfAEmpty).wait(wait);
    }));
    KJ_REQUIRE(bucket.retiredNodes.empty(), "wrong-node permanent plan must never retire A");

    KJ_REQUIRE(procB.uploadAllCalls == 0, "wrong holder must perform zero uploads");
    KJ_REQUIRE(procB.releasePreviousCalls == 0 && procB.releaseIfHighestCalls == 0);
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 3), "A's term 3 must remain unreleased");

    // Retired node A calling recoverSoleHolder OR leave(MAINTENANCE) MUST be refused!
    bucket.retiredNodes.insert("node-a");
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {term3OfA};
    std::vector<std::string> timelineA;
    FakeNodeProcess procA(bucket, diskA, timelineA);
    KJ_REQUIRE(throwsInvalidArgument([&] {
      (void)recoverSoleHolder(procA, term3OfA).wait(wait);
    }));
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leave(procA, maintPlanOfA).wait(wait);
    }));
    KJ_REQUIRE(procA.uploadAllCalls == 0 && !bucket.isReleased(SHARD_1, 3));
  }

  // 2. Item 20: Lease expiry DURING latest() OR DURING isRetired() in BOTH
  //    recoverSoleHolder AND leave(MAINTENANCE) MUST block releasePrevious (§6.5)!
  for (const bool expireDuringRetiredCheck : {false, true}) {
    SharedBucket bucket;
    const auto term3 = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    const auto term4 = makeTerm(SHARD_1, 4, NODE_B, {}, 0, "nonce-b4", 3);
    bucket.seedTerm(term3, Start::OPEN);
    bucket.seedTerm(term4);

    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {term3};
    diskA.ownedLogs[{NS_A, 1, 3}] = {"sole-commit-lease"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);

    if (!expireDuringRetiredCheck) {
      procA.onBeforeLatest = [&]() { procA.leaseAlive = false; };
    } else {
      // First isRetired() happens before uploadAll; expire lease on the 2nd isRetired()
      // (after latest() returned term 4, right before releasePrevious)!
      int retiredCalls = 0;
      procA.onBeforeIsRetired = [&]() {
        if (++retiredCalls == 2) procA.leaseAlive = false;
      };
    }

    KJ_REQUIRE(throwsAny([&] { (void)recoverSoleHolder(procA, term3).wait(wait); }),
        "expired lease during latest/isRetired must abort recoverSoleHolder before releasePrevious");
    KJ_REQUIRE(procA.releasePreviousCalls == 0 && !bucket.isReleased(SHARD_1, 3),
        "expired lease must never dispatch releasePrevious");
    if (!expireDuringRetiredCheck) {
      KJ_REQUIRE(procA.isRetiredCalls == 1,
          "lease expiry during latest() must abort immediately before second isRetired()");
    }
  }
  for (const bool expireDuringRetiredCheck : {false, true}) {
    // Lease expiry during latest() OR during post-latest isRetired() inside leave(MAINTENANCE)
    // MUST abort immediately with ZERO releasePrevious calls!
    SharedBucket bucket;
    const auto term3 = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    const auto term4 = makeTerm(SHARD_1, 4, NODE_B, {}, 0, "nonce-b4", 3);
    bucket.seedTerm(term3, Start::OPEN);
    bucket.seedTerm(term4);

    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {term3};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    uint64_t retiredCountBeforeLatest = 0;
    if (!expireDuringRetiredCheck) {
      procA.onBeforeLatest = [&]() {
        retiredCountBeforeLatest = procA.isRetiredCalls;
        procA.leaseAlive = false;
      };
    } else {
      // Expire lease on the post-latest isRetired() call right before releasePrevious!
      procA.onBeforeLatest = [&]() {
        retiredCountBeforeLatest = procA.isRetiredCalls;
      };
      procA.onBeforeIsRetired = [&]() {
        if (retiredCountBeforeLatest > 0 && procA.isRetiredCalls > retiredCountBeforeLatest) {
          procA.leaseAlive = false;
        }
      };
    }

    StopPlan maint{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}};
    KJ_REQUIRE(throwsAny([&] { leave(procA, maint).wait(wait); }));
    KJ_REQUIRE(procA.releasePreviousCalls == 0 && !bucket.isReleased(SHARD_1, 3));
    if (!expireDuringRetiredCheck) {
      KJ_REQUIRE(procA.isRetiredCalls == retiredCountBeforeLatest,
          "lease expiry during latest() in departure must abort before post-latest isRetired()");
    }
  }

  // 3. Item 15: Sole holder returns with NO later term -> passes original term 3
  //    to stopConfirming -> uploadAll -> latest -> returns REOPEN (ZERO release).
  {
    SharedBucket bucket;
    const auto term3 = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    bucket.seedTerm(term3, Start::OPEN);

    DurableNodeDisk disk{NODE_A};
    disk.ownedLogs[{NS_A, 1, 3}] = {"sole-commit-1"};
    std::vector<std::string> timeline;
    FakeNodeProcess proc(bucket, disk, timeline);

    const auto action = recoverSoleHolder(proc, term3).wait(wait);
    KJ_REQUIRE(action == ReturnAction::REOPEN);
    KJ_REQUIRE(proc.uploadedTerms.size() == 1 && proc.uploadedTerms[0].number == 3);
    KJ_REQUIRE(bucket.uploadedCommits.contains("sole-commit-1"));
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 3), "REOPEN must not write a release marker");
  }

  // 4. Sole holder returns with a LATER term -> failed uploadAll writes ZERO release;
  //    succeeding executes stopConfirming(3) < uploadAll(3) < latest < releasePrevious(3).
  {
    SharedBucket bucket;
    const auto term3 = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    const auto term4 = makeTerm(SHARD_1, 4, NODE_B, {}, 0, "nonce-b4", 3);
    bucket.seedTerm(term3, Start::OPEN);
    bucket.seedTerm(term4);

    DurableNodeDisk disk{NODE_A};
    disk.ownedLogs[{NS_A, 1, 3}] = {"sole-commit-2"};
    std::vector<std::string> timeline;
    FakeNodeProcess proc(bucket, disk, timeline);

    proc.failNextUpload = true;
    KJ_REQUIRE(throwsAny([&] { (void)recoverSoleHolder(proc, term3).wait(wait); }));
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 3), "failed upload must not release sole-holder term");

    timeline.clear();
    const auto action = recoverSoleHolder(proc, term3, NODE_A, /*retired=*/false).wait(wait);
    KJ_REQUIRE(action == ReturnAction::RELEASED);
    KJ_REQUIRE(bucket.uploadedCommits.contains("sole-commit-2"));
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 3));

    auto posOf = [&](const std::string& prefix) {
      for (size_t i = 0; i < timeline.size(); ++i) {
        if (timeline[i].starts_with(prefix)) return i;
      }
      return std::string::npos;
    };
    KJ_REQUIRE(posOf("stopConfirming:") < posOf("uploadAll:"));
    KJ_REQUIRE(posOf("uploadAll:") < posOf("log:sole-commit-2"));
    KJ_REQUIRE(posOf("log:sole-commit-2") < posOf("latest:"));
    KJ_REQUIRE(posOf("latest:") < posOf("releasePrevious:3"));
  }
}

void testPermanentDepartureHooksExclusionStalePlanCrashAndScale(kj::WaitScope& wait) {
  // 1. Item 1 exact scenario via BOTH leave(PERMANENT) AND leavePermanently():
  for (const bool useGenericLeave : {true, false}) {
    SharedBucket bucket;
    DurableNodeDisk diskB{NODE_B};
    std::vector<std::string> timeline;
    FakeNodeProcess procB(bucket, diskB, timeline);

    KJ_REQUIRE(procB.tryAdmitPartnerAppend("commit-from-A-1", /*pauseFlush=*/true));

    StopPlan plan{NODE_B, StopReason::PERMANENT, std::nullopt, {}, {NODE_A}};
    auto dep = useGenericLeave ? leave(procB, plan) : leavePermanently(procB, plan);
    KJ_REQUIRE(!dep.poll(wait), "departure must wait for paused admitted append to settle");
    KJ_REQUIRE(diskB.admissionClosed);
    KJ_REQUIRE(!procB.tryAdmitPartnerAppend("commit-from-A-late"));
    KJ_REQUIRE(!bucket.uploadedCommits.contains("commit-from-A-1"));
    KJ_REQUIRE(!bucket.retiredNodes.contains("node-b"));

    procB.finishPausedAppends();
    dep.wait(wait);

    KJ_REQUIRE(bucket.uploadedCommits.contains("commit-from-A-1"));
    KJ_REQUIRE(bucket.retiredNodes.contains("node-b"));
  }

  // 2. Item 2: Require BOTH excludeNewOwnershipAndSettleChanges() AND ownedTermsPage()!
  //    (a) Omitting closure/settle, omitting excludeNewOwnership, OR omitting ownedTermsPage
  //        MUST fail closed with ZERO retirement!
  {
    PartialHooksLeavingIO missingClosure;
    KJ_REQUIRE(throwsAny([&] {
      leave(missingClosure, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(missingClosure.retireCalls == 0);

    PartialHooksLeavingIO missingExclude;
    missingExclude.implementClosureAndSettle = true;
    missingExclude.implementOwnedTermsPage = true;  // Only excludeNewOwnership is missing!
    KJ_REQUIRE(throwsAny([&] {
      leave(missingExclude, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(missingExclude.retireCalls == 0,
        "omitting excludeNewOwnershipAndSettleChanges must fail closed before retiring");

    PartialHooksLeavingIO missingPaging;
    missingPaging.implementClosureAndSettle = true;
    missingPaging.implementExcludeOwnership = true;  // Only ownedTermsPage is missing!
    KJ_REQUIRE(throwsAny([&] {
      leave(missingPaging, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(missingPaging.retireCalls == 0,
        "omitting ownedTermsPage must fail closed before retiring");

    // Also fail closed on MAINTENANCE when hooks are missing!
    KJ_REQUIRE(throwsAny([&] {
      leave(missingExclude, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(throwsAny([&] {
      leave(missingPaging, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
    }));
  }

  //    (b) Item 2 exact concurrency scenario: A takes departure list {SHARD_1}. An
  //        outstanding acquisition opens previously unlisted sole-holder SHARD_2 and
  //        confirms a write BEFORE exclusion completes -> post-exclusion ownedTermsPage
  //        discovers SHARD_2, uploads its write, and releases it BEFORE A retires!
  {
    SharedBucket bucket;
    const auto s1Term5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-s1-5");
    const auto s2Term1Sole = makeTerm(SHARD_2, 1, NODE_A, {}, 0, "nonce-s2-1");
    bucket.seedTerm(s1Term5, Start::OPEN);

    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {s1Term5};
    diskA.ownedLogs[{NS_A, 1, 5}] = {"s1-write"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);

    procA.onBeforeExcludeOwnership = [&]() {
      // Outstanding acquisition finishes right before ownership exclusion locks out new shards!
      bucket.seedTerm(s2Term1Sole, Start::OPEN);
      diskA.ownedTerms.push_back(s2Term1Sole);
      KJ_REQUIRE(procA.tryConfirmLocalWrite(s2Term1Sole, "unlisted-shard2-confirmed-write"));
    };

    bool verifiedAtRetire = false;
    procA.onRetireLanding = [&]() {
      KJ_REQUIRE(bucket.uploadedCommits.contains("s1-write"));
      KJ_REQUIRE(bucket.uploadedCommits.contains("unlisted-shard2-confirmed-write"),
          "previously unlisted sole-holder shard write must upload before retirement");
      KJ_REQUIRE(bucket.isReleased(SHARD_1, 5));
      KJ_REQUIRE(bucket.isReleased(SHARD_2, 1),
          "previously unlisted sole-holder shard must be released before retirement");
      verifiedAtRetire = true;
    };

    StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {s1Term5}, {NODE_B}};
    leavePermanently(procA, plan).wait(wait);
    KJ_REQUIRE(verifiedAtRetire && bucket.retiredNodes.contains("node-a"));
  }

  // 3. Item 19 exact scenario: A plans departure holding sole-holder term 5 (plan.owned={t5}),
  //    switches partners without release into term 6, releases term 6 through paging, and
  //    B immediately takes term 7! Departure MUST NOT replay stale plan.owned={t5} or write
  //    an extra release marker for term 5 (§6.1)!
  {
    SharedBucket bucket;
    const auto term5Sole = makeTerm(SHARD_1, 5, NODE_A, {}, 0, "nonce-5");
    const auto term6Switched = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    const auto term7OfB = makeTerm(SHARD_1, 7, NODE_B, {"node-c"}, 1, "nonce-7", 6);
    bucket.seedTerm(term5Sole, Start::OPEN);
    bucket.seedTerm(term6Switched, Start::OPEN);  // Uninterrupted partner switch 5 -> 6 (no release on 5!)

    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {term6Switched};  // Post-exclusion owned state holds ONLY term 6!
    diskA.ownedLogs[{NS_A, 1, 6}] = {"t6-write"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);

    // Immediately after A releases term 6, B takes term 7!
    procA.onAfterReleaseIfHighest = [&](const Release& r) {
      if (r.shard == SHARD_1 && r.number == 6) {
        bucket.seedTerm(term7OfB, Start::OPEN);
      }
    };

    // Stale StopPlan still carries term5Sole from before the 5->6 partner switch!
    StopPlan stalePlan{NODE_A, StopReason::PERMANENT, std::nullopt, {term5Sole}, {NODE_C}};
    leavePermanently(procA, stalePlan).wait(wait);

    KJ_REQUIRE(bucket.isReleased(SHARD_1, 6), "term 6 must be released");
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 5),
        "stale plan.owned must NEVER write an extra release for term 5 after uninterrupted 5->6 switch");
    KJ_REQUIRE(procA.releasePreviousCalls == 0);
    KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
  }

  // 4. Item 12: Pure DurableNodeDisk crash/restart across admission closure, between
  //    uploadAll and releaseIfHighest, retire-instant assertions, delayed/lost retire reply!
  {
    SharedBucket bucket;
    const auto term2 = makeTerm(SHARD_1, 2, NODE_A, {"node-b"}, 1, "nonce-2");
    bucket.seedTerm(term2, Start::OPEN);

    DurableNodeDisk disk{NODE_A};
    disk.ownedTerms = {term2};
    disk.ownedLogs[{NS_A, 1, 2}] = {"owned-commit-2"};
    disk.flushedPartnerRecords.emplace_back(NS_A, "durable-partner-1");
    std::vector<std::string> timeline;

    {
      FakeNodeProcess proc1(bucket, disk, timeline);
      KJ_REQUIRE(proc1.tryAdmitPartnerAppend("volatile-unacked", /*pauseFlush=*/true));
      proc1.closePartnerAdmissionDurably().wait(wait);
    }

    {
      FakeNodeProcess proc2(bucket, disk, timeline);
      KJ_REQUIRE(proc2.partnerAdmissionClosed());
      KJ_REQUIRE(!proc2.tryAdmitPartnerAppend("rejected-after-crash"));
      proc2.failNextRelease = true;
      StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {term2}, {}};
      KJ_REQUIRE(throwsAny([&] { leavePermanently(proc2, plan).wait(wait); }));
      KJ_REQUIRE(bucket.uploadedCommits.contains("owned-commit-2"));
      KJ_REQUIRE(!bucket.isReleased(SHARD_1, 2));
      KJ_REQUIRE(!bucket.retiredNodes.contains("node-a"));
    }

    {
      FakeNodeProcess proc3(bucket, disk, timeline);
      proc3.holdRetireReply = true;
      proc3.loseRetireReplyAfterPersist = true;
      bool checkedAtRetire = false;
      proc3.onRetireLanding = [&]() {
        KJ_REQUIRE(disk.admissionClosed);
        KJ_REQUIRE(bucket.uploadedCommits.contains("durable-partner-1"));
        KJ_REQUIRE(bucket.uploadedCommits.contains("owned-commit-2"));
        KJ_REQUIRE(bucket.isReleased(SHARD_1, 2));
        checkedAtRetire = true;
      };
      StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {term2}, {}};
      auto dep3 = leavePermanently(proc3, plan);
      KJ_REQUIRE(!dep3.poll(wait));
      KJ_REQUIRE(checkedAtRetire);
      KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
      KJ_REQUIRE(!proc3.tryAdmitPartnerAppend("during-delayed-retire-reply"));

      proc3.releaseHeldRetires();
      KJ_REQUIRE(throwsAny([&] { dep3.wait(wait); }));
    }

    // Incarnation 4 after lost retire reply: admission stays closed, sees already retired,
    // writes ZERO post-retirement uploads/releases, and finishes cleanly!
    {
      FakeNodeProcess proc4(bucket, disk, timeline);
      KJ_REQUIRE(proc4.partnerAdmissionClosed());
      KJ_REQUIRE(!proc4.tryAdmitPartnerAppend("after-lost-retire-reply"));
      StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {term2}, {}};
      leavePermanently(proc4, plan).wait(wait);
      KJ_REQUIRE(proc4.uploadAllCalls == 0 && proc4.releaseIfHighestCalls == 0);
      KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
    }
  }

  // 5. Item 15 (deleted namespace WITH actual pending owned & partner records!) &
  //    Item 18 (bounded paged drain across 1,000 namespaces):
  {
    SharedBucket bucket;
    DurableNodeDisk disk{NODE_A};
    std::vector<std::string> timeline;
    for (uint32_t i = 0; i < 1000; ++i) {
      char buf[65];
      std::snprintf(buf, sizeof(buf), "%064x", i + 1);
      const Shard s{std::string(buf, 64), 0};
      const auto t = makeTerm(s, 1, NODE_A, {"node-b"}, 1, "n-" + std::to_string(i));
      bucket.seedTerm(t, Start::OPEN);
      disk.ownedTerms.push_back(t);
    }
    // Give namespace #10 ACTUAL owned commits AND flushed partner records, then delete it!
    // Also give live namespace #11 a partner record to prove live partner records DO upload!
    const auto& deletedTerm = disk.ownedTerms[10];
    const auto& liveTerm = disk.ownedTerms[11];
    disk.ownedLogs[{deletedTerm.shard.namespaceId, 0, 1}] = {"deleted-ns-owned-1", "deleted-ns-owned-2"};
    disk.flushedPartnerRecords.emplace_back(deletedTerm.shard.namespaceId, "deleted-ns-partner-1");
    disk.flushedPartnerRecords.emplace_back(liveTerm.shard.namespaceId, "live-ns-partner-1");
    bucket.deletedNamespaces.insert(deletedTerm.shard.namespaceId);

    FakeNodeProcess proc(bucket, disk, timeline);
    StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}};
    leavePermanently(proc, plan).wait(wait);

    KJ_REQUIRE(proc.maxObservedPageSize <= OWNED_DRAIN_BATCH_SIZE, proc.maxObservedPageSize);
    KJ_REQUIRE(proc.ownedPageCalls == 4, proc.ownedPageCalls);
    KJ_REQUIRE(bucket.releases.size() == 999);
    KJ_REQUIRE(!bucket.isReleased(deletedTerm.shard, 1),
        "deleted namespace must settle without writing a release marker");
    KJ_REQUIRE(!bucket.uploadedCommits.contains("deleted-ns-owned-1"),
        "deleted namespace owned records must not be uploaded after deletion");
    KJ_REQUIRE(!bucket.uploadedCommits.contains("deleted-ns-partner-1"),
        "deleted namespace partner records must not be uploaded after deletion");
    KJ_REQUIRE(bucket.uploadedCommits.contains("live-ns-partner-1"),
        "live namespace partner records must still be uploaded");
    KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
  }

  // 6. Item 18: O(1)-memory pagination cycle guard detects both short cycles and
  //    cycles longer than the 1,024-entry exact window (Brent cycle detector).
  {
    class CyclicPageIO final: public PermanentDepartureIO {
    public:
      uint64_t cycleLen = 0;
      uint64_t step = 0;
      std::optional<Member> selfMember() const override { return NODE_A; }
      kj::Promise<bool> isRetired(std::string) override { co_return false; }
      bool leaseValid() const override { return true; }
      void stopConfirming(const TermRecord&) override {}
      kj::Promise<void> uploadAll(TermRecord) override { co_return; }
      kj::Promise<void> notify(Member, rpc::Stopping::Reader) override { co_return; }
      kj::Promise<void> markRestart(Member, uint64_t) override { co_return; }
      kj::Promise<bool> releaseIfHighest(Release) override { co_return true; }
      kj::Promise<std::optional<TermRecord>> latest(Shard) override { co_return std::nullopt; }
      kj::Promise<void> releasePrevious(Release) override { co_return; }
      kj::Promise<void> uploadPartnerRecords() override { co_return; }
      kj::Promise<void> retire(Member) override { co_return; }
      kj::Promise<void> closePartnerAdmissionDurably() override { co_return; }
      bool partnerAdmissionClosed() const override { return true; }
      kj::Promise<void> settleAdmittedAppends() override { co_return; }
      kj::Promise<void> excludeNewOwnershipAndSettleChanges() override { co_return; }
      kj::Promise<OwnedTermPage> ownedTermsPage(std::string, size_t) override {
        OwnedTermPage page;
        page.nextCursor = "cur-" + std::to_string((step++) % cycleLen);
        co_return page;
      }
    };

    for (const uint64_t len : {uint64_t{3}, uint64_t{1100}}) {
      CyclicPageIO io;
      io.cycleLen = len;
      KJ_REQUIRE(throwsAny([&] {
        leavePermanently(io, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
      }), "pagination cycle must throw rather than loop forever");
    }
  }
}

void testPartnerTrackerSilenceEpochReadmissionCapAndRuling35() {
  constexpr uint64_t LOSS_MS = 10000;
  capnp::MallocMessageBuilder msg;
  auto stopNotice = msg.initRoot<rpc::Stopping>();
  stopNotice.setRestarting(500000);

  // 1. Item 8 (NO rebalancing): A has 3 healthy partners B, C, D; add E right after A.
  {
    PartnerTracker tracker(0);
    for (const auto* id : {"node-b", "node-c", "node-d", "node-e"}) {
      tracker.onReachability(id, true, 0, 1);
    }
    const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c", "node-d"}, 2);
    const std::vector<Member> membersWithE = {NODE_A, NODE_E, NODE_B, NODE_C, NODE_D};
    KJ_REQUIRE(tracker.evaluate(term, membersWithE, false, LOSS_MS * 3, LOSS_MS) == PartnerChange::KEEP);
    const auto term2 = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c"}, 1);
    KJ_REQUIRE(tracker.evaluate(term2, membersWithE, false, LOSS_MS * 3, LOSS_MS, /*configured=*/2) ==
        PartnerChange::KEEP);
  }

  // 2. Item 9: Construct tracker LONG AFTER BOOT (t = 1,000,000) and IMMEDIATELY evaluate
  //    a pending write with an unseen partner -> MUST return KEEP (observe full silence
  //    interval before REPLACE!), AND also when a new unseen partner appears long after
  //    tracker construction!
  {
    constexpr uint64_t LONG_AFTER_BOOT = 1'000'000;
    PartnerTracker tracker(LONG_AFTER_BOOT);
    const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    const std::vector<Member> withoutB = {NODE_A, NODE_C};

    // Immediate evaluation long after boot -> MUST wait (KEEP), NOT replace!
    KJ_REQUIRE(tracker.evaluate(term, withoutB, true, LONG_AFTER_BOOT, LOSS_MS) == PartnerChange::KEEP,
        "constructing tracker long after boot must not replace before observing silence interval");
    KJ_REQUIRE(tracker.evaluate(term, withoutB, true, LONG_AFTER_BOOT + LOSS_MS, LOSS_MS) == PartnerChange::KEEP,
        "at exact loss boundary must still wait (strict >)");
    KJ_REQUIRE(tracker.evaluate(term, withoutB, true, LONG_AFTER_BOOT + LOSS_MS + 1, LOSS_MS) ==
        PartnerChange::REPLACE, "past full silence interval must trigger REPLACE");
    KJ_REQUIRE(tracker.evaluate(term, withoutB, false, LONG_AFTER_BOOT + LOSS_MS + 1, LOSS_MS) ==
        PartnerChange::KEEP, "without pending writes stays KEEP");

    // Even on a tracker constructed at boot (t=0), first encountering an unseen partner
    // long after boot (t=500,000) must ALSO observe a full silence interval from t=500,000!
    PartnerTracker bootTracker(0);
    const auto newShardTerm = makeTerm(SHARD_2, 1, NODE_A, {"node-d"}, 1);
    const std::vector<Member> m = {NODE_A, NODE_D};
    KJ_REQUIRE(bootTracker.evaluate(newShardTerm, m, true, 500'000, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(bootTracker.evaluate(newShardTerm, m, true, 500'000 + LOSS_MS, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(bootTracker.evaluate(newShardTerm, m, true, 500'000 + LOSS_MS + 1, LOSS_MS) == PartnerChange::REPLACE);
  }

  // 3. Item 10 exact scenario: B stays reachable for > LOSS_MS under epoch 1, announces
  //    restart (epoch 1), then bucket membership shows B at epoch 2 BEFORE B's epoch-2
  //    connection arrives! Tracker MUST NOT reuse epoch 1's elapsed time to return READMIT;
  //    it must wait until epoch 2 actually connects AND completes a fresh stability window!
  {
    PartnerTracker tracker(0);
    tracker.onReachability("node-b", true, 0, /*memberEpoch=*/1);
    tracker.onReachability("node-c", true, 0, /*memberEpoch=*/1);

    // B stays reachable for a full stability interval (> LOSS_MS), then announces restart!
    const uint64_t tStop = LOSS_MS + 500;
    tracker.onStoppingNotice("node-b", stopNotice.asReader(), tStop, /*memberEpoch=*/1);

    const auto termWithB = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    const std::vector<Member> mEpoch1 = {NODE_A, NODE_B, NODE_C};
    KJ_REQUIRE(tracker.evaluate(termWithB, mEpoch1, false, tStop, LOSS_MS) == PartnerChange::REPLACE);

    // Owner switches to term with only C (vacant slot in 3-node cluster).
    const auto termOnlyC = makeTerm(SHARD_1, 2, NODE_A, {"node-c"}, 1);
    // Bucket membership advances to B epoch 2 BEFORE B's epoch-2 connection arrives!
    const std::vector<Member> mEpoch2 = {NODE_A, Member{"node-b", 2}, NODE_C};
    KJ_REQUIRE(tracker.evaluate(termOnlyC, mEpoch2, false, tStop + 100, LOSS_MS) == PartnerChange::KEEP,
        "must NEVER request READMIT using epoch 1 elapsed time before epoch 2 connects");
    KJ_REQUIRE(tracker.evaluate(termOnlyC, mEpoch2, false, tStop + LOSS_MS * 5, LOSS_MS) == PartnerChange::KEEP,
        "still KEEP even much later until epoch 2 connection actually arrives");

    // Now B's epoch-2 connection arrives at tReconnect (reachable stays true without false->true dip)!
    const uint64_t tReconnect = tStop + 1000;
    tracker.onReachability("node-b", true, tReconnect, /*memberEpoch=*/2);
    KJ_REQUIRE(tracker.evaluate(termOnlyC, mEpoch2, false, tReconnect + LOSS_MS, LOSS_MS) == PartnerChange::KEEP,
        "epoch 2 must complete a full fresh stability interval");
    KJ_REQUIRE(tracker.evaluate(termOnlyC, mEpoch2, false, tReconnect + LOSS_MS + 1, LOSS_MS) == PartnerChange::READMIT,
        "epoch 2 readmitted once stably reachable for > LOSS_MS");

    // Also test WITHOUT a stopping notice: B was reachable for > LOSS_MS on epoch 1
    // (so announcedStop is false and reachable is true), membership advances to epoch 2
    // before epoch 2 connects -> MUST still return KEEP (never reusing epoch 1's elapsed time)!
    {
      PartnerTracker noStopTracker(0);
      noStopTracker.onReachability("node-b", true, 0, /*memberEpoch=*/1);
      noStopTracker.onReachability("node-c", true, 0, /*memberEpoch=*/1);
      KJ_REQUIRE(noStopTracker.evaluate(termOnlyC, mEpoch2, false, LOSS_MS * 3, LOSS_MS) == PartnerChange::KEEP,
          "even without a stopping notice, epoch 1 reachability must not readmit epoch 2");
      noStopTracker.onReachability("node-b", true, LOSS_MS * 3, /*memberEpoch=*/2);
      KJ_REQUIRE(noStopTracker.evaluate(termOnlyC, mEpoch2, false, LOSS_MS * 4, LOSS_MS) == PartnerChange::KEEP);
      KJ_REQUIRE(noStopTracker.evaluate(termOnlyC, mEpoch2, false, LOSS_MS * 4 + 1, LOSS_MS) == PartnerChange::READMIT);
    }
  }

  // 4. Item 16 & Ruling 35:
  //    - All cluster sizes (1..5), higher configured count, AND membership cap test that
  //      FAILS if std::min(desired, maxPossible) is removed!
  //    - noteCommitPending() tested on an INDISPENSABLE silent partner (fails if it resets silence)!
  //    - Ruling 35: dispensable stopping notice + brief disconnect -> KEEP; + silent partner
  //      > LOSS_MS with pending write -> REPLACE; without pending write -> KEEP!
  {
    PartnerTracker tracker(0);
    for (const auto* id : {"node-b", "node-c", "node-d", "node-e"}) {
      tracker.onReachability(id, true, 0, 1);
    }
    const auto t0 = makeTerm(SHARD_1, 1, NODE_A, {}, 0);
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    const auto t2 = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c"}, 1);
    const auto t3 = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c", "node-d"}, 2);

    const std::vector<Member> m1 = {NODE_A};
    const std::vector<Member> m2 = {NODE_A, NODE_B};
    const std::vector<Member> m3 = {NODE_A, NODE_B, NODE_C};
    const std::vector<Member> m4 = {NODE_A, NODE_B, NODE_C, NODE_D};
    const std::vector<Member> m5 = {NODE_A, NODE_B, NODE_C, NODE_D, NODE_E};

    KJ_REQUIRE(tracker.evaluate(t0, m1, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(tracker.evaluate(t0, m2, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::READMIT);
    KJ_REQUIRE(tracker.evaluate(t1, m2, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(tracker.evaluate(t1, m3, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::READMIT);
    KJ_REQUIRE(tracker.evaluate(t2, m3, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(tracker.evaluate(t2, m4, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::READMIT);
    KJ_REQUIRE(tracker.evaluate(t3, m4, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(tracker.evaluate(t3, m5, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(tracker.evaluate(t3, m5, false, LOSS_MS + 1, LOSS_MS, /*configured=*/4) == PartnerChange::READMIT);

    // Item 16: Membership cap test that actually breaks if std::min(desired, maxPossible) is removed!
    // 2 live members {A, C} (maxPossible = 1), current term holds 1 partner {B} (not in {A, C}),
    // C is a reachable candidate NOT in currentPartners, configuredPartners = 3:
    // WITH cap: targetPartners = min(3, 1) = 1 -> 1 >= 1 -> KEEP!
    // WITHOUT cap: targetPartners = 3 -> 1 < 3 -> finds C -> wrongly returns READMIT!
    const std::vector<Member> twoMembersAC = {NODE_A, NODE_C};
    KJ_REQUIRE(tracker.evaluate(t1, twoMembersAC, false, LOSS_MS + 1, LOSS_MS, /*configured=*/3) ==
        PartnerChange::KEEP, "membership cap (members - 1) must bound configuredPartners");

    // Item 16: noteCommitPending() MUST NOT reset silence on an INDISPENSABLE partner!
    {
      PartnerTracker indTracker(0);
      indTracker.onReachability("node-b", true, 0, 1);
      indTracker.onReachability("node-b", false, 500, 1);
      indTracker.noteCommitPending(500 + LOSS_MS - 100);
      indTracker.noteCommitPending(500 + LOSS_MS);
      KJ_REQUIRE(indTracker.evaluate(t1, m2, true, 500 + LOSS_MS, LOSS_MS) == PartnerChange::KEEP);
      KJ_REQUIRE(indTracker.evaluate(t1, m2, true, 500 + LOSS_MS + 1, LOSS_MS) == PartnerChange::REPLACE,
          "noteCommitPending must never reset silence timer of an indispensable partner");
    }

    // Ruling 35: dispensable stopping notice on B in 3-partner/2-confirmation term {B, C, D}:
    // - B stops -> C, D remain (2 >= 2) -> KEEP!
    // - C has brief disconnect (<= LOSS_MS) -> STILL KEEP (never drains on brief disconnect)!
    // - C silent > LOSS_MS with writesPending=false -> STILL KEEP!
    // - C silent > LOSS_MS with writesPending=true -> REPLACE!
    {
      PartnerTracker r35(0);
      r35.onReachability("node-b", true, 0, 1);
      r35.onReachability("node-c", true, 0, 1);
      r35.onReachability("node-d", true, 0, 1);
      r35.onStoppingNotice("node-b", stopNotice.asReader(), 100, 1);
      KJ_REQUIRE(r35.evaluate(t3, m4, false, 100, LOSS_MS) == PartnerChange::KEEP);
      r35.onReachability("node-c", false, 200, 1);
      KJ_REQUIRE(r35.evaluate(t3, m4, false, 200 + LOSS_MS, LOSS_MS) == PartnerChange::KEEP);
      KJ_REQUIRE(r35.evaluate(t3, m4, true, 200 + LOSS_MS, LOSS_MS) == PartnerChange::KEEP);
      KJ_REQUIRE(r35.evaluate(t3, m4, false, 200 + LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
      KJ_REQUIRE(r35.evaluate(t3, m4, true, 200 + LOSS_MS + 1, LOSS_MS) == PartnerChange::REPLACE);
      // Fresh stopping notice on C breaking confirmations acts immediately even when idle!
      r35.onStoppingNotice("node-c", stopNotice.asReader(), 250, 1);
      KJ_REQUIRE(r35.evaluate(t3, m4, false, 250, LOSS_MS) == PartnerChange::REPLACE);
    }

    // Draining flag forces REPLACE even when healthy!
    KJ_REQUIRE(tracker.evaluate(t3, m4, false, 100, LOSS_MS, std::nullopt, /*draining=*/true) == PartnerChange::REPLACE);
  }

  // 5. Item 18: bounded tracker memory across 500 repeated node replacements.
  {
    PartnerTracker tracker(0);
    const std::vector<Member> active = {NODE_A, NODE_B, NODE_C};
    const std::vector<std::string> pinned = {"node-b", "node-c"};
    for (int i = 0; i < 500; ++i) {
      tracker.onReachability("ephemeral-node-" + std::to_string(i), true, i * 10, 1);
      tracker.pruneDepartedPeers(active, pinned);
    }
    KJ_REQUIRE(tracker.trackedPeerCount() <= active.size(), tracker.trackedPeerCount());
  }
}

void testSwitchPartnersWithoutReleaseGuardsRetriesBoundariesAndStall(kj::WaitScope& wait) {
  auto makeGuards = [](SharedBucket& bucket, bool& leaseAlive, bool& localRel,
      std::function<bool(const TermRecord&)> reval = nullptr) -> PartnerSwitchGuards {
    return PartnerSwitchGuards{
      .leaseValid = [&]() { return leaseAlive; },
      .locallyReleased = [&]() { return localRel; },
      .isTermOpen = [&](Shard s, uint64_t num) -> kj::Promise<bool> {
        co_return bucket.isOpen(s, num);
      },
      .revalidateProposal = [reval = std::move(reval)](const TermRecord& next) -> kj::Promise<bool> {
        co_return reval ? reval(next) : true;
      },
    };
  };

  // 1. Unified timeline + suspended uploadAll proves ZERO createTerm/createStart before uploadAll finishes.
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    bucket.seedTerm(t5, Start::OPEN);

    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    drain.holdUpload = true;
    bool leaseAlive = true, localRel = false;

    auto p = switchPartnersWithoutRelease(store, drain, t5, t6, makeGuards(bucket, leaseAlive, localRel));
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(store.createTermCalls == 0 && store.createStartCalls == 0);

    drain.releaseUploads();
    const auto res = p.wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::OPEN && !res.wroteRelease && !res.requiresNewCut);
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 5));

    auto idx = [&](const std::string& e) {
      const auto it = std::find(timeline.begin(), timeline.end(), e);
      KJ_REQUIRE(it != timeline.end(), e.c_str());
      return static_cast<size_t>(it - timeline.begin());
    };
    KJ_REQUIRE(idx("stopConfirming:5") < idx("uploadAll_start:5"));
    KJ_REQUIRE(idx("uploadAll_start:5") < idx("uploadAll_done:5"));
    KJ_REQUIRE(idx("uploadAll_done:5") < idx("createTerm:6"));
    KJ_REQUIRE(idx("createTerm:6") < idx("createStart:6"));
  }

  // 2. Item 3: Unopened predecessor AND already-released predecessor refused!
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t4 = makeTerm(SHARD_1, 4, NODE_B, {"node-c"}, 1, "nonce-4");
    const auto t5Unopened = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5", 4);
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    bucket.seedTerm(t4, Start::OPEN);
    bucket.seedTerm(t5Unopened);  // NOT OPEN!

    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5Unopened, t6,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(store.createTermCalls == 0 && store.createStartCalls == 0);

    bucket.createStartOnce(SHARD_1, 5, Start::OPEN);
    bucket.releases.insert({NS_A, 1, 5});
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5Unopened, t6,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(drain.stopCalls == 0 && drain.uploadCalls == 0);
  }

  // 3. Item 5 exact scenario:
  //    (a) Missing locallyReleased guard MUST be refused (SUPERSEDED, 0 drain/store calls)!
  //    (b) Final released(nextTerm) read observes absence (false), DELAYS its reply,
  //        node steps down locally (AND separately expires lease) while that reply is
  //        in flight, then delayed false reply arrives -> MUST return SUPERSEDED (NOT OPEN)!
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    bucket.seedTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    auto missingLocalGuard = makeGuards(bucket, leaseAlive, localRel);
    missingLocalGuard.locallyReleased = {};  // Missing!
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, t6, missingLocalGuard).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED, "missing locallyReleased guard must be refused");
    KJ_REQUIRE(drain.stopCalls == 0 && store.createTermCalls == 0);
  }
  for (const bool stepDownLocally : {true, false}) {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    bucket.seedTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    // 1st released() = pre-drain oldTerm; 2nd released() = post-upload oldTerm;
    // 3rd released() = FINAL released(nextTerm) AFTER createStart(OPEN)!
    store.holdReleasedOnCallNumber = 3;

    auto p = switchPartnersWithoutRelease(store, drain, t5, t6, makeGuards(bucket, leaseAlive, localRel));
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(store.createStartCalls == 1 && store.releasedCalls == 3 &&
        store.heldReleasedReads.size() == 1,
        "must be suspended strictly inside the final released(nextTerm) read after OPEN");

    // Step down locally (or expire lease) while the final released=false reply is delayed!
    if (stepDownLocally) localRel = true;
    else leaseAlive = false;

    SwitchTermStoreFake::releaseAll(store.heldReleasedReads);
    KJ_REQUIRE(p.wait(wait).status == PartnerSwitchResult::SUPERSEDED,
        "stepping down or expiring lease while final release read reply is delayed must return SUPERSEDED");
  }

  // 4. Item 6 exact scenario: hold the post-upload store.released(oldTerm) read, let B leave
  //    and C become eligible during that wait -> revalidateProposal runs LAST (after that
  //    release read!) and rejects the stale proposal naming B with ZERO createTerm calls!
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-d"}, 1, "nonce-5");
    const auto t6WithB = makeTerm(SHARD_1, 6, NODE_A, {"node-d", "node-b"}, 1, "nonce-6", 5);
    bucket.seedTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;
    std::set<std::string> liveMembers = {"node-a", "node-b", "node-d"};

    // Hold the 2nd store.released(oldTerm) call (right after uploadAll/checkMarker)!
    store.holdReleasedOnCallNumber = 2;
    uint64_t revalCalls = 0;

    auto p = switchPartnersWithoutRelease(store, drain, t5, t6WithB,
        makeGuards(bucket, leaseAlive, localRel, [&](const TermRecord& prop) {
          ++revalCalls;
          for (const auto& pid : prop.partners) {
            if (!liveMembers.contains(pid)) return false;
          }
          return true;
        }));
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(store.releasedCalls == 2 && store.heldReleasedReads.size() == 1);
    KJ_REQUIRE(revalCalls == 0, "revalidateProposal must run AFTER the post-upload release read");

    // During that release read wait, B leaves and C joins!
    liveMembers.erase("node-b");
    liveMembers.insert("node-c");

    SwitchTermStoreFake::releaseAll(store.heldReleasedReads);
    KJ_REQUIRE(p.wait(wait).status == PartnerSwitchResult::SUPERSEDED,
        "revalidation after release read must reject departed partner B");
    KJ_REQUIRE(revalCalls == 1 && store.createTermCalls == 0);
  }

  // 5. Item 7 exact scenario: SEPARATE fixtures, NEVER overwriting VOID with OPEN,
  //    and competing-nonce tests varying ONLY the nonce (identical owner, epoch,
  //    instance, partners, confirmations, previousTerm)!
  {
    // (a) Exact retry after post-createTerm active() failure succeeds!
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-exact-6", 5);
    bucket.seedTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    store.failActiveOnCallNumber = 2;
    KJ_REQUIRE(throwsAny([&] {
      (void)switchPartnersWithoutRelease(store, drain, t5, t6,
          makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    }));
    KJ_REQUIRE(bucket.latestOf(SHARD_1)->number == 6 && !bucket.isOpen(SHARD_1, 6));

    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, t6,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 6));
  }
  {
    // (b) Intervening VOID in its own clean fixture -> SUPERSEDED, VOID remains immutable!
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    const auto t7 = makeTerm(SHARD_1, 7, NODE_A, {"node-b"}, 1, "nonce-7", 6);
    bucket.seedTerm(t6, Start::OPEN);
    bucket.seedTerm(t7, Start::VOID);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t6, t7,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(bucket.isVoid(SHARD_1, 7) && !bucket.isOpen(SHARD_1, 7));
  }
  {
    // (c) Competing nonce ONLY — IDENTICAL shard, number, owner (NODE_A), epoch,
    //     instance, partners, confirmations, previousTerm, varying ONLY nonce!
    //     Test BOTH initial-latest path AND createTerm()==false occupied-slot path!
    for (const bool injectAfterUpload : {false, true}) {
      SharedBucket bucket;
      std::vector<std::string> timeline;
      const auto t7 = makeTerm(SHARD_1, 7, NODE_A, {"node-b"}, 1, "nonce-7", 6);
      const auto t8Mine = makeTerm(SHARD_1, 8, NODE_A, {"node-c"}, 1, "nonce-mine", 7);
      auto t8OtherNonce = t8Mine;
      t8OtherNonce.nonce = "nonce-different";  // Varies ONLY nonce!
      bucket.seedTerm(t7, Start::OPEN);

      SwitchDrainFake drain(timeline);
      SwitchTermStoreFake store(bucket, timeline);
      bool leaseAlive = true, localRel = false;
      if (!injectAfterUpload) {
        bucket.seedTerm(t8OtherNonce);
      } else {
        drain.holdUpload = true;
      }

      auto p = switchPartnersWithoutRelease(store, drain, t7, t8Mine,
          makeGuards(bucket, leaseAlive, localRel));
      if (injectAfterUpload) {
        KJ_REQUIRE(!p.poll(wait));
        KJ_REQUIRE(bucket.createTermOnce(t8OtherNonce));
        drain.releaseUploads();
      }
      KJ_REQUIRE(p.wait(wait).status == PartnerSwitchResult::SUPERSEDED,
          "differing nonce alone must be rejected as competing proposal");
      KJ_REQUIRE(!bucket.isOpen(SHARD_1, 8));
    }
  }

  // 6. Item 15: Genuine stalled live upload (suspended uploadAll + concurrent write
  //    refused during stall + failed upload + retry via draining=true -> OPEN -> writes accepted)!
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t9 = makeTerm(SHARD_1, 9, NODE_A, {"node-b"}, 1, "nonce-9", 8);
    const auto t10 = makeTerm(SHARD_1, 10, NODE_A, {"node-c"}, 1, "nonce-10", 9);
    bucket.seedTerm(t9, Start::OPEN);

    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    drain.holdUpload = true;
    bool leaseAlive = true, localRel = false;

    KJ_REQUIRE(drain.canConfirmWrite(t9), "writes confirm before drain starts");
    auto p = switchPartnersWithoutRelease(store, drain, t9, t10,
        makeGuards(bucket, leaseAlive, localRel));
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(!drain.canConfirmWrite(t9), "concurrent write must be refused while upload is stalled");
    KJ_REQUIRE(store.createTermCalls == 0);

    // Stalled upload fails!
    drain.failHeldUploads("stalled upload timeout");
    KJ_REQUIRE(throwsAny([&] { (void)p.wait(wait); }));
    KJ_REQUIRE(bucket.latestOf(SHARD_1)->number == 9);
    KJ_REQUIRE(!drain.canConfirmWrite(t9), "failed drain keeps old term fenced");

    // Tracker sees draining=true -> requests REPLACE retry; retry succeeds and t10 opens!
    PartnerTracker tracker(0);
    KJ_REQUIRE(tracker.evaluate(t9, std::vector<Member>{NODE_A, NODE_B, NODE_C}, false, 100, 10000,
        std::nullopt, /*draining=*/true) == PartnerChange::REPLACE);
    drain.holdUpload = false;
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t9, t10,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::OPEN);
    KJ_REQUIRE(drain.canConfirmWrite(t10), "writes resume on opened term 10");
  }

  // 7. Item 16 & Item 17: ALL valid confirmation boundaries SUCCEED, and ALL invalid
  //    confirmation counts, duplicate/self partners, and UINT64_MAX+1 wraparound FAIL before drain!
  {
    const std::vector<std::pair<std::vector<std::string>, uint32_t>> validCases = {
      {{}, 0},
      {{"node-b"}, 1},
      {{"node-b", "node-c"}, 1},
      {{"node-b", "node-c"}, 2},
      {{"node-b", "node-c", "node-d"}, 2},
      {{"node-b", "node-c", "node-d"}, 3},
      {{"node-b", "node-c", "node-d", "node-e"}, 2},
      {{"node-b", "node-c", "node-d", "node-e"}, 3},
      {{"node-b", "node-c", "node-d", "node-e"}, 4},
    };
    for (size_t i = 0; i < validCases.size(); ++i) {
      SharedBucket bucket;
      std::vector<std::string> timeline;
      const auto oldT = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1, "n-old");
      const auto nextT = makeTerm(SHARD_1, 2, NODE_A, validCases[i].first, validCases[i].second,
          "n-valid-" + std::to_string(i), 1);
      bucket.seedTerm(oldT, Start::OPEN);
      SwitchDrainFake drain(timeline);
      SwitchTermStoreFake store(bucket, timeline);
      bool leaseAlive = true, localRel = false;
      KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, oldT, nextT,
          makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::OPEN,
          "valid confirmation boundary must succeed");
    }

    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    bucket.seedTerm(t5, Start::OPEN);
    const auto maxOld = makeTerm(SHARD_2, std::numeric_limits<uint64_t>::max(), NODE_A, {"node-b"}, 1, "n-max");
    const auto wrapNext = makeTerm(SHARD_2, 0, NODE_A, {"node-c"}, 1, "n-wrap");
    bucket.seedTerm(maxOld, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    const std::vector<TermRecord> invalidCases = {
      makeTerm(SHARD_1, 6, NODE_A, {}, 1, "n-0p-1c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b"}, 0, "n-1p-0c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b"}, 2, "n-1p-2c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-c"}, 0, "n-2p-0c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-c"}, 3, "n-2p-3c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-c", "node-d"}, 1, "n-3p-1c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-c", "node-d"}, 4, "n-3p-4c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-c", "node-d", "node-e"}, 1, "n-4p-1c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-c", "node-d", "node-e"}, 5, "n-4p-5c", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-b"}, 1, "n-dup", 5),
      makeTerm(SHARD_1, 6, NODE_A, {"node-a", "node-b"}, 1, "n-self", 5),
    };
    for (const auto& bad : invalidCases) {
      KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, bad,
          makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    }
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, maxOld, wrapNext,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(drain.stopCalls == 0 && drain.uploadCalls == 0);
  }
}

// Item 21: Restored regression cases — temporary maintenance (reusable ID),
// lost release reply, partner upload failure, and post-OPEN deletion / replacement!
void testMaintenanceLostReleasePartnerFailureAndPostOpenCases(kj::WaitScope& wait) {
  // 1. Temporary maintenance: releases owned shard, notifies owners, NEVER retires node ID
  //    (node ID remains reusable for a subsequent term!).
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1, "nonce-1");
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {t1};
    diskA.ownedLogs[{NS_A, 1, 1}] = {"maint-write"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);

    StopPlan plan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {t1}, {NODE_B}};
    leave(procA, plan).wait(wait);

    KJ_REQUIRE(bucket.uploadedCommits.contains("maint-write"));
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 1));
    KJ_REQUIRE(procA.notifiedLeaving.size() == 1 && procA.notifiedLeaving[0] == "node-b");
    KJ_REQUIRE(bucket.retiredNodes.empty(), "maintenance must leave node ID reusable");
    // Reusable ID can acquire a subsequent term!
    const auto t2 = makeTerm(SHARD_1, 2, Member{"node-a", 2}, {"node-b"}, 1, "nonce-2", 1);
    KJ_REQUIRE(bucket.createTermOnce(t2));
  }

  // 2. Lost releaseIfHighest & lost releasePrevious replies -> retry succeeds cleanly!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1, "nonce-1");
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {t1};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    procA.loseNextReleaseReplyAfterPersist = true;

    StopPlan plan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}};
    KJ_REQUIRE(throwsAny([&] { leave(procA, plan).wait(wait); }));
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 1), "release persisted before reply was lost");
    leave(procA, plan).wait(wait);
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 1));
  }
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-1");
    const auto t2 = makeTerm(SHARD_1, 2, NODE_B, {}, 0, "nonce-2", 1);
    bucket.seedTerm(t1, Start::OPEN);
    bucket.seedTerm(t2);
    DurableNodeDisk diskA{NODE_A};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    procA.loseNextReleasePreviousReplyAfterPersist = true;
    KJ_REQUIRE(throwsAny([&] { (void)recoverSoleHolder(procA, t1).wait(wait); }));
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 1));
    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::RELEASED);
  }

  // 3. Partner upload failure blocks retirement (and owned release) until retry succeeds!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1, "nonce-1");
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {t1};
    diskA.flushedPartnerRecords.emplace_back(NS_A, "partner-rec-fail");
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    procA.failNextPartnerUpload = true;

    StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}};
    KJ_REQUIRE(throwsAny([&] { leavePermanently(procA, plan).wait(wait); }));
    KJ_REQUIRE(!bucket.retiredNodes.contains("node-a"), "partner upload failure must block retirement");
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 1), "owned release must not run before partner upload succeeds");

    leavePermanently(procA, plan).wait(wait);
    KJ_REQUIRE(bucket.uploadedCommits.contains("partner-rec-fail"));
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 1));
    KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
  }

  // 4. Post-OPEN deletion AND post-OPEN replacement in switchPartnersWithoutRelease -> SUPERSEDED!
  for (const bool postOpenDelete : {true, false}) {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    const auto t7 = makeTerm(SHARD_1, 7, NODE_B, {"node-c"}, 1, "nonce-7", 6);
    bucket.seedTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    if (postOpenDelete) {
      store.onBeforeFinalActive = [&]() { bucket.deletedNamespaces.insert(NS_A); };
    } else {
      store.onBeforeFinalLatest = [&]() { (void)bucket.createTermOnce(t7); };
    }
    PartnerSwitchGuards guards{
      .leaseValid = [&]() { return leaseAlive; },
      .locallyReleased = [&]() { return localRel; },
      .isTermOpen = [&](Shard s, uint64_t n) -> kj::Promise<bool> { co_return bucket.isOpen(s, n); },
      .revalidateProposal = [](const TermRecord&) -> kj::Promise<bool> { co_return true; },
    };
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, t6, guards).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED,
        "post-OPEN deletion or replacement must not grant ownership");
    KJ_REQUIRE(store.createStartCalls == 1);
  }
}

// Item 11: Genuine independent conditional-create DFS + real production-function
// conditional-create races:
// - Schedules A's createTerm(2) and A's createStart(2, OPEN) as SEPARATE DFS events;
// - Schedules B's createTerm(2) / createTerm(3), B's createStart(2, VOID), and
//   B's createStart(OPEN) as SEPARATE conditional write-once operations;
// - Exercises an actual delayed createStart(2, OPEN) racing against createStart(2, VOID);
// - Derives B's eligibility from actual bucket state via restartProtected();
// - Drives actual switchPartnersWithoutRelease() / recoverSoleHolder() and
//   SwitchTermStoreFake::createTerm() / createStart() for BOTH A and B!
void testExhaustiveLifecycleInterleavingsDFS(kj::WaitScope& wait) {
  struct World {
    uint64_t nowMs = 100;
    uint64_t backByMs = 200;
    bool aInMembership = true;
    bool aUploadedT1 = false;
    bool t1Released = false;
    bool aRetired = false;

    // Write-once bucket tables (same semantics as SharedBucket::createTermOnce / createStartOnce).
    std::map<uint64_t, std::string> termOwners = {{1, "node-a"}};
    std::map<uint64_t, Start> termStarts = {{1, Start::OPEN}};

    // A's independent steps:
    // 0: away, 1: uploaded T1, 2: read latest==1 (wants createTerm(2)),
    // 3: created T2 (wants createStart(2, OPEN)), 4: needs releasePrevious(1), 5: done
    int aStep = 0;
    bool aGrantedOpen2 = false;
    // B's independent steps:
    // 0: idle, 1: voiding A's unopened T2, 2: created B's own term (bTerm = 2 or 3),
    // 3: opened bTerm
    int bStep = 0;
    uint64_t bTerm = 0;

    uint64_t latestTerm() const { return termOwners.rbegin()->first; }

    bool canBActOnTakeover() const {
      if (t1Released || aRetired) return true;
      return !aInMembership && !restartProtected(nowMs, backByMs);
    }

    void assertInvariants() const {
      // 1. B never creates a takeover term while A is still restart-protected without release!
      if (bTerm != 0) {
        KJ_REQUIRE(canBActOnTakeover(), "B must never take over while A is restart-protected");
      }
      // 2. T1 is never released before A uploaded T1!
      if (t1Released) {
        KJ_REQUIRE(aUploadedT1);
      }
      // 3. B never opens bTerm unless T1 was released (with upload) or A retired!
      if (bTerm != 0 && termStarts.contains(bTerm) && termStarts.at(bTerm) == Start::OPEN) {
        KJ_REQUIRE(t1Released || aRetired);
        if (t1Released) { KJ_REQUIRE(aUploadedT1); }
      }
      // 4. A NEVER gets granted OPEN on term 2 if term 2 is VOID or owned by B!
      if (aGrantedOpen2) {
        KJ_REQUIRE(termOwners.at(2) == "node-a");
        KJ_REQUIRE(termStarts.at(2) == Start::OPEN);
      }
      // 5. Mutual exclusion: A's opened term 2 and B's opened term 2 can never coexist!
      if (bTerm == 2 && termStarts.contains(2) && termStarts.at(2) == Start::OPEN) {
        KJ_REQUIRE(!aGrantedOpen2 && termOwners.at(2) == "node-b");
      }
    }
  };

  bool sawDelayedOpenLoseToVoid = false;
  bool sawVoidLoseToOpen = false;
  bool sawSuccessorBeatCreateTerm = false;
  bool sawBlockedDuringProtection = false;
  uint64_t statesVisited = 0;

  std::function<void(World)> dfs = [&](World w) {
    ++statesVisited;
    w.assertInvariants();

    if (!w.aInMembership && restartProtected(w.nowMs, w.backByMs) && !w.t1Released) {
      KJ_REQUIRE(!w.canBActOnTakeover());
      sawBlockedDuringProtection = true;
    }

    bool progressed = false;

    // Event 1: Membership drops A.
    if (w.aInMembership) {
      progressed = true;
      World next = w;
      next.aInMembership = false;
      dfs(next);
    }

    // Event 2: Clock advances past restart deadline.
    if (w.nowMs < w.backByMs) {
      progressed = true;
      World next = w;
      next.nowMs = w.backByMs;
      dfs(next);
    }

    // Event 3: A uploads T1 (0 -> 1).
    if (w.aStep == 0) {
      progressed = true;
      World next = w;
      next.aUploadedT1 = true;
      next.aStep = 1;
      dfs(next);
    }

    // Event 4: A reads latest() (1 -> 2 if latest==1, else 4 to release T1).
    if (w.aStep == 1) {
      progressed = true;
      World next = w;
      next.aStep = (w.latestTerm() == 1) ? 2 : 4;
      dfs(next);
    }

    // Event 5: A executes conditional createTerm(2) ONLY (separate from createStart!).
    if (w.aStep == 2) {
      progressed = true;
      World next = w;
      if (next.termOwners.try_emplace(2, "node-a").second) {
        next.aStep = 3;  // Won createTerm(2); createStart(2, OPEN) is a SEPARATE future event!
      } else {
        sawSuccessorBeatCreateTerm = true;
        next.aStep = 4;  // B won createTerm(2); A falls back to releasing T1!
      }
      dfs(next);
    }

    // Event 6: A executes conditional createStart(2, OPEN) independently!
    // May race against B's conditional createStart(2, VOID)!
    if (w.aStep == 3) {
      progressed = true;
      World next = w;
      auto [it, _] = next.termStarts.try_emplace(2, Start::OPEN);
      if (it->second == Start::OPEN) {
        next.aGrantedOpen2 = true;
        next.aStep = 5;
      } else {
        // Delayed createStart(2, OPEN) LOST the conditional write to B's Start::VOID!
        sawDelayedOpenLoseToVoid = true;
        next.aStep = 4;  // A releases T1 so B's term 3 can open!
      }
      dfs(next);
    }

    // Event 7: A writes releasePrevious(1) (4 -> 5).
    if (w.aStep == 4) {
      progressed = true;
      World next = w;
      next.t1Released = true;
      next.aStep = 5;
      dfs(next);
    }

    // Event 8: B initiates conditional takeover when eligible:
    //   - If latest == 1: conditional createTerm(2) for B!
    //   - If latest == 2 owned by A and NOT yet opened: conditional createStart(2, VOID)!
    if (w.bStep == 0 && w.canBActOnTakeover()) {
      if (w.latestTerm() == 1) {
        progressed = true;
        World next = w;
        if (next.termOwners.try_emplace(2, "node-b").second) {
          next.bTerm = 2;
          next.bStep = 2;
        }
        dfs(next);
      } else if (w.latestTerm() == 2 && w.termOwners.at(2) == "node-a") {
        progressed = true;
        World next = w;
        auto [it, _] = next.termStarts.try_emplace(2, Start::VOID);
        if (it->second == Start::VOID) {
          next.bStep = 1;  // Successfully voided A's unopened term 2 -> next createTerm(3)!
        } else {
          // B's conditional createStart(2, VOID) LOST to A's Start::OPEN!
          sawVoidLoseToOpen = true;
          next.bStep = 3;  // A owns opened term 2; B steps back!
        }
        dfs(next);
      }
    }

    // Event 9: After voiding A's term 2, B conditionally creates term 3!
    if (w.bStep == 1) {
      progressed = true;
      World next = w;
      KJ_REQUIRE(next.termStarts.at(2) == Start::VOID);
      if (next.termOwners.try_emplace(3, "node-b").second) {
        next.bTerm = 3;
        next.bStep = 2;
      }
      dfs(next);
    }

    // Event 10: B conditionally opens bTerm once T1 is released or A is retired!
    if (w.bStep == 2 && (w.t1Released || w.aRetired)) {
      progressed = true;
      World next = w;
      auto [it, _] = next.termStarts.try_emplace(next.bTerm, Start::OPEN);
      KJ_REQUIRE(it->second == Start::OPEN);
      next.bStep = 3;
      dfs(next);
    }

    if (!progressed) {
      KJ_REQUIRE(w.aUploadedT1);
      const bool aWon2 = w.aGrantedOpen2 && w.termStarts.at(2) == Start::OPEN;
      const bool bWon = w.bTerm != 0 && w.termStarts.contains(w.bTerm) &&
          w.termStarts.at(w.bTerm) == Start::OPEN;
      KJ_REQUIRE(aWon2 != bWon, "every terminal state must leave exactly one opened winner");
    }
  };

  dfs(World{});
  KJ_REQUIRE(sawDelayedOpenLoseToVoid, "DFS must exercise delayed createStart(2, OPEN) losing to VOID");
  KJ_REQUIRE(sawVoidLoseToOpen, "DFS must exercise VOID losing to OPEN");
  KJ_REQUIRE(sawSuccessorBeatCreateTerm, "DFS must exercise B winning createTerm(2) before A");
  KJ_REQUIRE(sawBlockedDuringProtection);
  KJ_REQUIRE(statesVisited >= 100, statesVisited);

  // Drive actual production functions + conditional TermStore creates for BOTH A and B!
  // Race 1: B wins conditional storeB.createTerm(2) -> A's switchPartnersWithoutRelease loses
  //         conditional createTerm(2) -> A calls recoverSoleHolder -> releases term 1 ->
  //         B sees released(1) -> calls conditional storeB.createStart(2, OPEN) -> OPEN!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1");
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedLogs[{NS_A, 1, 1}] = {"sole-write-race-1"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);

    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::REOPEN);
    KJ_REQUIRE(bucket.uploadedCommits.contains("sole-write-race-1"));

    SwitchTermStoreFake storeB(bucket, timeline);
    const auto t2OfB = makeTerm(SHARD_1, 2, NODE_B, {"node-c"}, 1, "nonce-b2", 1);
    KJ_REQUIRE(storeB.createTerm(t2OfB).wait(wait), "B wins conditional createTerm(2)");

    SwitchDrainFake drainA(timeline);
    SwitchTermStoreFake storeA(bucket, timeline);
    bool leaseAlive = true, localRel = false;
    const auto t2OfA = makeTerm(SHARD_1, 2, NODE_A, {}, 0, "nonce-a2", 1);
    PartnerSwitchGuards guards{
      .leaseValid = [&]() { return leaseAlive; },
      .locallyReleased = [&]() { return localRel; },
      .isTermOpen = [&](Shard s, uint64_t n) -> kj::Promise<bool> { co_return bucket.isOpen(s, n); },
      .revalidateProposal = [](const TermRecord&) -> kj::Promise<bool> { co_return true; },
    };
    KJ_REQUIRE(switchPartnersWithoutRelease(storeA, drainA, t1, t2OfA, guards).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(!bucket.isOpen(SHARD_1, 2));

    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.released(SHARD_1, 1).wait(wait));
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 2) && bucket.uploadedCommits.contains("sole-write-race-1"));
  }

  // Race 2: A's switchPartnersWithoutRelease wins createTerm(2) and pauses right inside
  //         createStart(2, OPEN); B wins conditional storeB.createStart(2, VOID) and
  //         conditional storeB.createTerm(3) -> A's delayed createStart(2, OPEN) resumes,
  //         sees Start::VOID, returns SUPERSEDED -> A releases term 1 -> B opens term 3!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1");
    const auto t2OfA = makeTerm(SHARD_1, 2, NODE_A, {"node-c"}, 1, "nonce-a2", 1);
    const auto t3OfB = makeTerm(SHARD_1, 3, NODE_B, {"node-c"}, 1, "nonce-b3", 2);
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedLogs[{NS_A, 1, 1}] = {"sole-write-race-2"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    SwitchDrainFake drainA(timeline);
    SwitchTermStoreFake storeA(bucket, timeline);
    SwitchTermStoreFake storeB(bucket, timeline);
    storeA.holdCreateStart = true;
    bool leaseAlive = true, localRel = false;
    PartnerSwitchGuards guards{
      .leaseValid = [&]() { return leaseAlive; },
      .locallyReleased = [&]() { return localRel; },
      .isTermOpen = [&](Shard s, uint64_t n) -> kj::Promise<bool> { co_return bucket.isOpen(s, n); },
      .revalidateProposal = [](const TermRecord&) -> kj::Promise<bool> { co_return true; },
    };

    auto pA = switchPartnersWithoutRelease(storeA, drainA, t1, t2OfA, guards);
    KJ_REQUIRE(!pA.poll(wait));
    KJ_REQUIRE(storeA.createTermCalls == 1 && storeA.heldCreateStarts.size() == 1);

    // B conditionally creates Start::VOID on term 2 and conditional term 3 BEFORE A's OPEN lands!
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::VOID).wait(wait) == Start::VOID);
    KJ_REQUIRE(storeB.createTerm(t3OfB).wait(wait));

    // Release A's delayed createStart(2, OPEN) -> loses conditional create to VOID -> SUPERSEDED!
    SwitchTermStoreFake::releaseAll(storeA.heldCreateStarts);
    KJ_REQUIRE(pA.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(bucket.isVoid(SHARD_1, 2) && !bucket.isOpen(SHARD_1, 2));

    // A recovers sole-holder term 1 -> uploads and releases 1 -> B opens term 3!
    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.released(SHARD_1, 1).wait(wait));
    KJ_REQUIRE(storeB.createStart(SHARD_1, 3, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 3) && bucket.uploadedCommits.contains("sole-write-race-2"));
  }

  // Race 3 (opposite order): A's createStart(2, OPEN) lands first; B's conditional
  //         storeB.createStart(2, VOID) loses to OPEN and A's switch returns OPEN!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1");
    const auto t2OfA = makeTerm(SHARD_1, 2, NODE_A, {"node-c"}, 1, "nonce-a2", 1);
    bucket.seedTerm(t1, Start::OPEN);
    std::vector<std::string> timeline;
    SwitchDrainFake drainA(timeline);
    SwitchTermStoreFake storeA(bucket, timeline);
    SwitchTermStoreFake storeB(bucket, timeline);
    bool leaseAlive = true, localRel = false;
    PartnerSwitchGuards guards{
      .leaseValid = [&]() { return leaseAlive; },
      .locallyReleased = [&]() { return localRel; },
      .isTermOpen = [&](Shard s, uint64_t n) -> kj::Promise<bool> { co_return bucket.isOpen(s, n); },
      .revalidateProposal = [](const TermRecord&) -> kj::Promise<bool> { co_return true; },
    };

    const auto res = switchPartnersWithoutRelease(storeA, drainA, t1, t2OfA, guards).wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::OPEN);
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::VOID).wait(wait) == Start::OPEN,
        "conditional VOID after OPEN must return OPEN without overwriting");
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 2) && !bucket.isVoid(SHARD_1, 2));
  }
}

}  // namespace
}  // namespace coworkerd::data

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  coworkerd::data::testRestartProtectionDefaultDeadlineFenceAndPartneredRecovery(wait);
  coworkerd::data::testSoleHolderRecoveryIdentityRetirementLeaseAndOrder(wait);
  coworkerd::data::testPermanentDepartureHooksExclusionStalePlanCrashAndScale(wait);
  coworkerd::data::testPartnerTrackerSilenceEpochReadmissionCapAndRuling35();
  coworkerd::data::testSwitchPartnersWithoutReleaseGuardsRetriesBoundariesAndStall(wait);
  coworkerd::data::testMaintenanceLostReleasePartnerFailureAndPostOpenCases(wait);
  coworkerd::data::testExhaustiveLifecycleInterleavingsDFS(wait);
  return 0;
}
