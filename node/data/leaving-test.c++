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
  std::set<std::tuple<std::string, uint32_t, uint64_t>> publishedHints;
  std::set<std::tuple<std::string, uint32_t, uint32_t, uint64_t>> dbCutMarkers;  // (ns, shard, dbNum, term)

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
  bool ownershipExcluded = false;  // Item 23: persisted across crash/restart & uncertain retirement!
  std::vector<std::pair<std::string, std::string>> flushedPartnerRecords;  // (namespaceId, recordId)
  std::map<std::tuple<std::string, uint32_t, uint64_t>, std::vector<std::string>> ownedLogs;
  std::vector<TermRecord> ownedTerms;
  std::vector<TermRecord> retainedOwnerLogTerms;  // Item 22: retained unuploaded logs from prior crashed terms!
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
  bool omitSelfMember = false;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> fencedTerms;
  // Volatile per-process per-database answered cut set (cleared on process restart!).
  std::set<std::tuple<std::string, uint32_t, uint32_t, uint64_t>> answeredDbCuts;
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

  bool failNextHintPublish = false;
  bool failNextUpload = false;
  bool failNextPartnerUpload = false;
  bool failNextRelease = false;
  bool loseNextReleaseReplyAfterPersist = false;
  bool loseNextReleasePreviousReplyAfterPersist = false;
  bool holdRetireBeforePersist = false;
  bool holdRetireReply = false;
  bool loseRetireReplyAfterPersist = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldRetireBeforePersist;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldRetires;
  size_t maxObservedPageSize = 0;
  size_t ownedPageCalls = 0;
  size_t retainedPageCalls = 0;
  uint64_t hintPublishCalls = 0;
  uint64_t uploadAllCalls = 0;
  uint64_t releasePreviousCalls = 0;
  uint64_t releaseIfHighestCalls = 0;
  uint64_t isRetiredCalls = 0;
  uint64_t reclaimDeletedCalls = 0;
  std::vector<TermRecord> uploadedTerms;

  std::function<void()> onRetireLanding;
  std::function<void()> onBeforeSettle;
  std::function<void()> onBeforeExcludeOwnership;
  std::function<void()> onBeforeLatest;
  std::function<void()> onBeforeIsRetired;
  std::function<void(const Release&)> onAfterReleaseIfHighest;
  std::function<void()> onAfterUploadBeforeRelease;

  bool canServeDatabase(const Shard& s, uint32_t dbNum, uint64_t termNum) const {
    return bucket.isOpen(s, termNum) &&
        answeredDbCuts.contains({s.namespaceId, s.number, dbNum, termNum});
  }

  bool writeDatabaseCut(const Shard& s, uint32_t dbNum, uint64_t termNum) {
    if (!bucket.isOpen(s, termNum) || !leaseAlive) return false;
    bucket.dbCutMarkers.insert({s.namespaceId, s.number, dbNum, termNum});
    answeredDbCuts.insert({s.namespaceId, s.number, dbNum, termNum});
    timeline.push_back("db_cut:" + std::to_string(dbNum) + "@" + std::to_string(termNum));
    return true;
  }

  bool tryConfirmLocalWrite(const TermRecord& t, const std::string& commitId) {
    if (disk.ownershipExcluded) return false;
    if (fencedTerms.contains({t.shard.namespaceId, t.shard.number, t.number})) return false;
    disk.ownedLogs[{t.shard.namespaceId, t.shard.number, t.number}].push_back(commitId);
    return true;
  }

  bool tryAcquireNewSoleShard(const TermRecord& t) {
    if (disk.ownershipExcluded) return false;
    if (!bucket.createTermOnce(t)) return false;
    if (bucket.createStartOnce(t.shard, t.number, Start::OPEN) != Start::OPEN) return false;
    disk.ownedTerms.push_back(t);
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

  void releaseHeldRetireBeforePersist() {
    while (!heldRetireBeforePersist.empty()) {
      auto f = kj::mv(heldRetireBeforePersist.front());
      heldRetireBeforePersist.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  std::optional<Member> selfMember() const override {
    if (omitSelfMember) return std::nullopt;
    return disk.identity;
  }

  kj::Promise<bool> isRetired(std::string nodeId) override {
    ++isRetiredCalls;
    if (onBeforeIsRetired) onBeforeIsRetired();
    co_return bucket.retiredNodes.contains(nodeId);
  }

  bool leaseValid() const override { return leaseAlive; }

  uint64_t currentUnixMs() const override { return nowMs; }

  kj::Promise<bool> namespaceActive(std::string namespaceId) override {
    co_return !bucket.deletedNamespaces.contains(namespaceId);
  }

  kj::Promise<void> reclaimDeletedNamespace(std::string namespaceId) override {
    ++reclaimDeletedCalls;
    timeline.push_back("reclaimDeleted:" + namespaceId.substr(0, 4));
    for (auto it = disk.ownedLogs.begin(); it != disk.ownedLogs.end(); ) {
      if (std::get<0>(it->first) == namespaceId) it = disk.ownedLogs.erase(it);
      else ++it;
    }
    std::erase_if(disk.flushedPartnerRecords,
        [&](const auto& p) { return p.first == namespaceId; });
    co_return;
  }

  kj::Promise<void> publishHintsBeforeUpload(TermRecord t) override {
    KJ_REQUIRE(!bucket.deletedNamespaces.contains(t.shard.namespaceId),
        "leaving.c++ must filter deleted namespaces before publishHintsBeforeUpload");
    ++hintPublishCalls;
    timeline.push_back("hints:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
    if (failNextHintPublish) {
      failNextHintPublish = false;
      throw std::runtime_error("injected publishHintsBeforeUpload failure");
    }
    bucket.publishedHints.insert({t.shard.namespaceId, t.shard.number, t.number});
    co_return;
  }

  void stopConfirming(const TermRecord& t) override {
    fencedTerms.insert({t.shard.namespaceId, t.shard.number, t.number});
    timeline.push_back("stopConfirming:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
  }

  kj::Promise<void> uploadAll(TermRecord t) override {
    KJ_REQUIRE(!bucket.deletedNamespaces.contains(t.shard.namespaceId),
        "leaving.c++ must filter deleted namespaces before uploadAll");
    ++uploadAllCalls;
    uploadedTerms.push_back(t);
    timeline.push_back("uploadAll:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
    if (failNextUpload) {
      failNextUpload = false;
      throw std::runtime_error("injected uploadAll failure");
    }
    const auto key = std::make_tuple(t.shard.namespaceId, t.shard.number, t.number);
    if (const auto it = disk.ownedLogs.find(key); it != disk.ownedLogs.end()) {
      for (const auto& cid : it->second) {
        bucket.uploadedCommits.insert(cid);
        timeline.push_back("log:" + cid);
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
    if (holdRetireBeforePersist) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldRetireBeforePersist.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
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
    disk.ownershipExcluded = true;
    timeline.push_back("excludeNewOwnershipAndSettleChanges");
    co_return;
  }

  bool ownershipExcludedDurably() const override { return disk.ownershipExcluded; }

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

  kj::Promise<OwnedTermPage> retainedOwnerLogsPage(std::string cursor, size_t maxTerms) override {
    ++retainedPageCalls;
    const size_t start = cursor.empty() ? 0 : std::stoull(cursor);
    const size_t limit = std::max<size_t>(1, maxTerms);
    const size_t end = std::min(disk.retainedOwnerLogTerms.size(), start + limit);
    OwnedTermPage page;
    for (size_t i = start; i < end; ++i) {
      page.terms.push_back(disk.retainedOwnerLogTerms[i]);
    }
    if (end < disk.retainedOwnerLogTerms.size()) page.nextCursor = std::to_string(end);
    co_return page;
  }
};

// Minimal LeavingIO omitting individual hooks — MUST fail closed on permanent,
// maintenance, restart, and recovery paths (Items 2, 4, 20, 22, 23, 24)!
class PartialHooksLeavingIO final: public LeavingIO {
public:
  Member identity = NODE_A;
  bool implementIsRetired = true;
  bool implementClosureAndSettle = false;
  bool implementExcludeOwnership = false;
  bool implementDurableExclusion = true;
  bool implementOwnedTermsPage = false;
  bool implementRetainedOwnerLogsPage = false;
  uint64_t uploadCalls = 0;
  uint64_t uploadPartnerCalls = 0;
  uint64_t retireCalls = 0;
  bool admissionClosedFlag = false;
  bool ownershipExcludedFlag = false;

  std::optional<Member> selfMember() const override { return identity; }
  kj::Promise<bool> isRetired(std::string id) override {
    if (!implementIsRetired) return LeavingIO::isRetired(std::move(id));
    return false;
  }
  bool leaseValid() const override { return true; }
  kj::Promise<bool> namespaceActive(std::string) override { co_return true; }
  kj::Promise<void> reclaimDeletedNamespace(std::string) override { co_return; }
  kj::Promise<void> publishHintsBeforeUpload(TermRecord) override { co_return; }
  void stopConfirming(const TermRecord&) override {}
  kj::Promise<void> uploadAll(TermRecord) override { ++uploadCalls; co_return; }
  kj::Promise<void> notify(Member, rpc::Stopping::Reader) override { co_return; }
  kj::Promise<void> markRestart(Member, uint64_t) override { co_return; }
  kj::Promise<bool> releaseIfHighest(Release) override { co_return true; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override { co_return std::nullopt; }
  kj::Promise<void> releasePrevious(Release) override { co_return; }
  kj::Promise<void> uploadPartnerRecords() override { ++uploadPartnerCalls; co_return; }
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
    ownershipExcludedFlag = true;
    return kj::READY_NOW;
  }
  bool ownershipExcludedDurably() const override {
    return (implementExcludeOwnership && implementDurableExclusion)
        ? ownershipExcludedFlag
        : LeavingIO::ownershipExcludedDurably();
  }
  kj::Promise<OwnedTermPage> ownedTermsPage(std::string cursor, size_t maxTerms) override {
    if (!implementOwnedTermsPage) return LeavingIO::ownedTermsPage(std::move(cursor), maxTerms);
    return OwnedTermPage{};
  }
  kj::Promise<OwnedTermPage> retainedOwnerLogsPage(std::string cursor, size_t maxTerms) override {
    if (!implementRetainedOwnerLogsPage) return LeavingIO::retainedOwnerLogsPage(std::move(cursor), maxTerms);
    return OwnedTermPage{};
  }
};

// Unified-timeline OwnerDrain + TermStore fakes for switchPartnersWithoutRelease
// and conditional-create DFS / partnered-recovery tests.
class SwitchDrainFake final: public OwnerDrain {
public:
  SwitchDrainFake(std::vector<std::string>& timeline, const SharedBucket* bucket = nullptr)
      : timeline(timeline), bucket(bucket) {}
  std::vector<std::string>& timeline;
  const SharedBucket* bucket = nullptr;
  uint64_t stopCalls = 0;
  uint64_t uploadCalls = 0;
  bool holdUpload = false;
  bool failNextUpload = false;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> fencedTerms;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldUploads;

  bool canConfirmWrite(const TermRecord& t) const {
    if (bucket && !bucket->isOpen(t.shard, t.number)) return false;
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
    // Item 15: Partner B durably flushes & acknowledges BEFORE owner A confirms the write!
    KJ_REQUIRE(procB.tryAdmitPartnerAppend("partnered-write-1"));
    KJ_REQUIRE(!diskB.flushedPartnerRecords.empty(), "partner must flush before owner confirms");
    KJ_REQUIRE(procA.tryConfirmLocalWrite(t3, "partnered-write-1"));
    KJ_REQUIRE(procA.writeDatabaseCut(SHARD_1, /*dbNum=*/0, /*termNum=*/3));
    KJ_REQUIRE(procA.canServeDatabase(SHARD_1, 0, 3));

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
    // procA destroyed here -> process restarts!
  }

  // 3. Item 15 & Item 26: Genuine partnered restart recovery in a fresh process incarnation
  //    rebuilt from diskA with new memberEpoch=2 before deadline expires:
  //    - Item 26: Epoch-1 restart plan on epoch-2 node MUST be rejected (zero markRestart)!
  //    - Item 15: Acquire term 4 via conditional createTerm -> partner B completes takeover
  //      upload into bucket -> open term 4 via conditional createStart(OPEN) -> database 0
  //      cannot serve until its per-database cut marker is answered AFTER OPEN (and sibling
  //      database 1 stays unserved until its own cut is answered, §§6.3–6.5)!
  {
    const uint64_t expectedDeadline = 1'000'000 + DEFAULT_RESTART_WINDOW_MS;
    KJ_REQUIRE(restartProtected(expectedDeadline - 1, expectedDeadline));
    diskA.identity = Member{"node-a", 2};
    FakeNodeProcess restartedA(bucket, diskA, timeline);
    FakeNodeProcess partnerB(bucket, diskB, timeline);
    restartedA.nowMs = 1'000'500;

    // Item 26: A registered epoch 2 -> stale epoch-1 restart plan MUST throw std::invalid_argument!
    StopPlan staleEpoch1Restart{Member{"node-a", 1}, StopReason::RESTART, std::nullopt, {}, {}};
    const uint64_t prevDeadline = bucket.restartDeadlines.at("node-a");
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leave(restartedA, staleEpoch1Restart).wait(wait);
    }), "epoch-2 node must reject stale epoch-1 restart plan");
    KJ_REQUIRE(bucket.restartDeadlines.at("node-a") == prevDeadline,
        "rejected stale-epoch restart plan must not overwrite restart deadline");

    SwitchTermStoreFake store(bucket, timeline);
    const auto t4 = makeTerm(SHARD_1, 4, Member{"node-a", 2}, {"node-b"}, 1, "nonce-4", 3);
    KJ_REQUIRE(store.createTerm(t4).wait(wait));

    // Partner completion: B fences term 3 and uploads its held partnered commit BEFORE OPEN!
    partnerB.stopConfirming(t3);
    partnerB.uploadPartnerRecords().wait(wait);
    KJ_REQUIRE(bucket.uploadedCommits.contains("partnered-write-1"),
        "partnered recovery must find partner B's uploaded commit in bucket");
    KJ_REQUIRE(!restartedA.writeDatabaseCut(SHARD_1, 0, 4),
        "per-database cut must NOT be written before term 4 is OPEN");

    // OPEN term 4 first (§6.3 step 6), THEN answer per-database cut (§6.5)!
    KJ_REQUIRE(store.createStart(SHARD_1, 4, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 4));
    KJ_REQUIRE(!restartedA.canServeDatabase(SHARD_1, 0, 4),
        "fresh process must NOT serve database 0 before database 0 cut is answered");
    KJ_REQUIRE(restartedA.writeDatabaseCut(SHARD_1, 0, 4));
    KJ_REQUIRE(restartedA.canServeDatabase(SHARD_1, 0, 4),
        "database 0 serves once its cut marker is answered after OPEN");
    KJ_REQUIRE(!restartedA.canServeDatabase(SHARD_1, 1, 4),
        "sibling database 1 remains unserved until its own cut is answered");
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

    // Item 27: Missing selfMember() (std::nullopt) MUST fail closed on recoverSoleHolder & leave!
    bucket.retiredNodes.clear();
    procA.omitSelfMember = true;
    KJ_REQUIRE(throwsInvalidArgument([&] {
      (void)recoverSoleHolder(procA, term3OfA).wait(wait);
    }));
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leave(procA, maintPlanOfA).wait(wait);
    }));
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leavePermanently(procA, permPlanOfA).wait(wait);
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
      // Uses procA.isRetiredCalls directly (no dangling local capture!).
      procA.onBeforeIsRetired = [&]() {
        if (procA.isRetiredCalls == 2) procA.leaseAlive = false;
      };
    }

    KJ_REQUIRE(throwsAny([&] { (void)recoverSoleHolder(procA, term3).wait(wait); }),
        "expired lease during latest/isRetired must abort recoverSoleHolder before releasePrevious");
    KJ_REQUIRE(procA.releasePreviousCalls == 0 && !bucket.isReleased(SHARD_1, 3),
        "expired lease must never dispatch releasePrevious");
    if (!expireDuringRetiredCheck) {
      KJ_REQUIRE(procA.isRetiredCalls == 1,
          "lease expiry during latest() must abort immediately before second isRetired()");
    } else {
      KJ_REQUIRE(procA.isRetiredCalls == 2,
          "second post-latest isRetired() check must actually run before lease expiry");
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

    // 4. Item 15: Sole holder returns with a LATER term -> failed publishHintsBeforeUpload
    //    blocks uploadAll and release; failed uploadAll blocks release; succeeding enforces
    //    leaving.c++-driven order: stopConfirming < hints < uploadAll < log < latest < releasePrevious!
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

    proc.failNextHintPublish = true;
    KJ_REQUIRE(throwsAny([&] { (void)recoverSoleHolder(proc, term3).wait(wait); }));
    KJ_REQUIRE(proc.uploadAllCalls == 0 && !bucket.isReleased(SHARD_1, 3),
        "failed pre-upload hint publication must prevent log upload and release");

    proc.failNextUpload = true;
    KJ_REQUIRE(throwsAny([&] { (void)recoverSoleHolder(proc, term3).wait(wait); }));
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 3), "failed upload must not release sole-holder term");

    timeline.clear();
    const auto action = recoverSoleHolder(proc, term3, NODE_A, /*retired=*/false).wait(wait);
    KJ_REQUIRE(action == ReturnAction::RELEASED);
    KJ_REQUIRE(bucket.publishedHints.contains({NS_A, 1, 3}));
    KJ_REQUIRE(bucket.uploadedCommits.contains("sole-commit-2"));
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 3));

    auto posOf = [&](const std::string& prefix) {
      for (size_t i = 0; i < timeline.size(); ++i) {
        if (timeline[i].starts_with(prefix)) return i;
      }
      return std::string::npos;
    };
    KJ_REQUIRE(posOf("stopConfirming:") < posOf("hints:"));
    KJ_REQUIRE(posOf("hints:") < posOf("uploadAll:"));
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
    missingExclude.implementOwnedTermsPage = true;
    missingExclude.implementRetainedOwnerLogsPage = true;  // Only excludeNewOwnership is missing!
    KJ_REQUIRE(throwsAny([&] {
      leave(missingExclude, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(missingExclude.retireCalls == 0,
        "omitting excludeNewOwnershipAndSettleChanges must fail closed before retiring");

    // Item 23: Non-durable ownership exclusion (ownershipExcludedDurably == false) must fail closed!
    PartialHooksLeavingIO nonDurableExclude;
    nonDurableExclude.implementClosureAndSettle = true;
    nonDurableExclude.implementExcludeOwnership = true;
    nonDurableExclude.implementDurableExclusion = false;
    nonDurableExclude.implementOwnedTermsPage = true;
    nonDurableExclude.implementRetainedOwnerLogsPage = true;
    KJ_REQUIRE(throwsAny([&] {
      leave(nonDurableExclude, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(nonDurableExclude.uploadPartnerCalls == 0 && nonDurableExclude.retireCalls == 0,
        "non-durable ownership exclusion must fail immediately before uploads or retirement");

    PartialHooksLeavingIO missingPaging;
    missingPaging.implementClosureAndSettle = true;
    missingPaging.implementExcludeOwnership = true;
    missingPaging.implementRetainedOwnerLogsPage = true;  // Only ownedTermsPage is missing!
    KJ_REQUIRE(throwsAny([&] {
      leave(missingPaging, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(missingPaging.retireCalls == 0,
        "omitting ownedTermsPage must fail closed before retiring");

    // Item 22: Omitting retainedOwnerLogsPage MUST fail closed before retiring!
    PartialHooksLeavingIO missingRetainedPaging;
    missingRetainedPaging.implementClosureAndSettle = true;
    missingRetainedPaging.implementExcludeOwnership = true;
    missingRetainedPaging.implementOwnedTermsPage = true;  // Only retainedOwnerLogsPage is missing!
    KJ_REQUIRE(throwsAny([&] {
      leave(missingRetainedPaging, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(missingRetainedPaging.retireCalls == 0,
        "omitting retainedOwnerLogsPage must fail closed before retiring");

    // Item 24: Unimplemented isRetired() MUST throw (NOT report success as already retired)!
    PartialHooksLeavingIO missingIsRetired;
    missingIsRetired.implementIsRetired = false;
    missingIsRetired.implementClosureAndSettle = true;
    missingIsRetired.implementExcludeOwnership = true;
    missingIsRetired.implementOwnedTermsPage = true;
    missingIsRetired.implementRetainedOwnerLogsPage = true;
    KJ_REQUIRE(throwsAny([&] {
      leave(missingIsRetired, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }), "unimplemented isRetired() must fail closed on PERMANENT departure (never silently succeed)");
    KJ_REQUIRE(throwsAny([&] {
      leave(missingIsRetired, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(throwsAny([&] {
      leave(missingIsRetired, StopPlan{NODE_A, StopReason::RESTART, 5000, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(throwsAny([&] {
      (void)recoverSoleHolder(missingIsRetired, makeTerm(SHARD_1, 1, NODE_A, {}, 0)).wait(wait);
    }));
    KJ_REQUIRE(missingIsRetired.retireCalls == 0);

    // Also fail closed on MAINTENANCE when hooks are missing!
    KJ_REQUIRE(throwsAny([&] {
      leave(missingExclude, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(throwsAny([&] {
      leave(missingPaging, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(throwsAny([&] {
      leave(missingRetainedPaging, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
    }));
  }

  //    (b2) Item 22 exact scenario: A confirms a sole-holder write under term 3 and crashes!
  //         B creates term 4 and waits. A returns to retire with its old log on disk but
  //         NO current ownership (`ownedTerms` is EMPTY!). Departure MUST enumerate
  //         retainedOwnerLogsPage(), publish hints, upload `"crashed-sole-write"`, and
  //         write releasePrevious(3) BEFORE retiring so B opens WITH that write!
  {
    SharedBucket bucket;
    const auto term3OfA = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    const auto term4OfB = makeTerm(SHARD_1, 4, NODE_B, {"node-c"}, 1, "nonce-b4", 3);
    bucket.seedTerm(term3OfA, Start::OPEN);

    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {term3OfA};
    {
      std::vector<std::string> tl;
      FakeNodeProcess preCrashA(bucket, diskA, tl);
      KJ_REQUIRE(preCrashA.tryConfirmLocalWrite(term3OfA, "crashed-sole-write"));
      // Crash A: process loses current ownership, retains unuploaded owner log on disk!
      diskA.ownedTerms.clear();
      diskA.retainedOwnerLogTerms = {term3OfA};
    }

    // B creates term 4 and waits on term 3's release/retirement!
    bucket.seedTerm(term4OfB);

    std::vector<std::string> timeline;
    FakeNodeProcess retiringA(bucket, diskA, timeline);
    bool checkedBeforeRetire = false;
    retiringA.onRetireLanding = [&]() {
      KJ_REQUIRE(bucket.publishedHints.contains({NS_A, 1, 3}));
      KJ_REQUIRE(bucket.uploadedCommits.contains("crashed-sole-write"),
          "retained sole-holder log must be uploaded before retirement even with empty ownedTerms");
      KJ_REQUIRE(bucket.isReleased(SHARD_1, 3),
          "retained sole-holder term must be released before retirement");
      checkedBeforeRetire = true;
    };

    leavePermanently(retiringA, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    KJ_REQUIRE(checkedBeforeRetire && bucket.retiredNodes.contains("node-a"));
    KJ_REQUIRE(retiringA.retainedPageCalls >= 1);
  }

  //    (b3) Item 23 exact scenario: Delay A's retirement create BEFORE it persists in the
  //         bucket, crash A, restart A before retirement lands -> durable ownership exclusion
  //         MUST survive restart and REFUSE any new sole-holder acquisition or write while
  //         the delayed retirement is still in flight; then retirement lands cleanly!
  {
    SharedBucket bucket;
    DurableNodeDisk diskA{NODE_A};
    std::vector<std::string> timeline;
    auto dep1 = [&]() -> kj::Promise<void> { co_return; }();
    std::unique_ptr<FakeNodeProcess> proc1 = std::make_unique<FakeNodeProcess>(bucket, diskA, timeline);
    proc1->holdRetireBeforePersist = true;

    StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}};
    dep1 = leavePermanently(*proc1, plan);
    KJ_REQUIRE(!dep1.poll(wait), "retire create must be delayed before landing in bucket");
    KJ_REQUIRE(proc1->heldRetireBeforePersist.size() == 1);
    KJ_REQUIRE(!bucket.retiredNodes.contains("node-a"), "retirement has not landed yet");
    KJ_REQUIRE(diskA.admissionClosed && diskA.ownershipExcluded,
        "both admission closure and ownership exclusion must be durable BEFORE retire create");

    // Simulate A crashing and restarting BEFORE the delayed retirement lands!
    {
      FakeNodeProcess restartedA(bucket, diskA, timeline);
      KJ_REQUIRE(restartedA.ownershipExcludedDurably());
      const auto newSole = makeTerm(SHARD_2, 1, NODE_A, {}, 0, "nonce-new-sole");
      KJ_REQUIRE(!restartedA.tryAcquireNewSoleShard(newSole),
          "restarted node with durable ownership exclusion must refuse new sole-holder ownership");
      KJ_REQUIRE(!restartedA.tryConfirmLocalWrite(newSole, "forbidden-write-before-delayed-retire"),
          "restarted node must refuse confirming new sole-holder writes while retire is in flight");
    }

    // Delayed retirement from incarnation 1 now lands cleanly with zero unuploaded writes!
    proc1->releaseHeldRetireBeforePersist();
    dep1.wait(wait);
    KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
    KJ_REQUIRE(!bucket.uploadedCommits.contains("forbidden-write-before-delayed-retire"));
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
    KJ_REQUIRE(proc.reclaimDeletedCalls >= 1,
        "leaving.c++ itself must detect deleted namespace and invoke local reclamation");
    KJ_REQUIRE(disk.ownedLogs.find({deletedTerm.shard.namespaceId, 0, 1}) == disk.ownedLogs.end(),
        "deleted namespace local owned logs must be reclaimed locally");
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
      kj::Promise<bool> namespaceActive(std::string) override { co_return true; }
      kj::Promise<void> reclaimDeletedNamespace(std::string) override { co_return; }
      kj::Promise<void> publishHintsBeforeUpload(TermRecord) override { co_return; }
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
      bool ownershipExcludedDurably() const override { return true; }
      kj::Promise<OwnedTermPage> ownedTermsPage(std::string, size_t) override {
        OwnedTermPage page;
        page.nextCursor = "cur-" + std::to_string((step++) % cycleLen);
        co_return page;
      }
      kj::Promise<OwnedTermPage> retainedOwnerLogsPage(std::string, size_t) override {
        co_return OwnedTermPage{};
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

    // Item 9 exact scenario: observe missing B at 0, then receive the FIRST explicit
    // unreachable observation at LOSS_MS -> MUST preserve uninterrupted silence from 0
    // so 1 ms later (LOSS_MS + 1) a pending write immediately gets REPLACE (NOT KEEP)!
    PartnerTracker explicitUnreachTracker(0);
    const std::vector<Member> mAB = {NODE_A, NODE_B};
    KJ_REQUIRE(explicitUnreachTracker.evaluate(term, mAB, true, 0, LOSS_MS) == PartnerChange::KEEP);
    explicitUnreachTracker.onReachability("node-b", false, LOSS_MS, /*memberEpoch=*/1);
    KJ_REQUIRE(explicitUnreachTracker.evaluate(term, mAB, true, LOSS_MS, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(explicitUnreachTracker.evaluate(term, mAB, true, LOSS_MS + 1, LOSS_MS) == PartnerChange::REPLACE,
        "explicit unreachable observation at loss boundary must NOT reset uninterrupted silence timer");
  }

  // 3. Item 10 exact scenario: memberEpoch > 0 is required on onReachability / onStoppingNotice
  //    (no silent =0 default that breaks readmission!), AND epoch-1 reachability must never
  //    readmit epoch 2 before epoch 2 connects and completes a fresh stability window!
  {
    PartnerTracker tracker(0);
    KJ_REQUIRE(throwsInvalidArgument([&] { tracker.onReachability("node-b", true, 0, 0); }));
    KJ_REQUIRE(throwsInvalidArgument([&] { tracker.onStoppingNotice("node-b", stopNotice.asReader(), 0, 0); }));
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

    // Ruling 35 & Item 25:
    // (a) Dispensable stopping notice on B in 3-partner/2-confirmation term {B, C, D}:
    //     - B stops at t=100 while C, D reachable -> KEEP!
    //     - C disconnects at t=200 (brief disconnect <= LOSS_MS) -> STILL KEEP!
    //     - Duplicate notice from B at t=210 cannot retroactively trigger an idle change!
    //     - C silent > LOSS_MS with writesPending=false -> STILL KEEP!
    //     - C silent > LOSS_MS with writesPending=true -> REPLACE!
    //     - Fresh stopping notice on C breaking confirmations acts immediately even when idle!
    {
      PartnerTracker r35(0);
      r35.onReachability("node-b", true, 0, 1);
      r35.onReachability("node-c", true, 0, 1);
      r35.onReachability("node-d", true, 0, 1);
      r35.onStoppingNotice("node-b", stopNotice.asReader(), 100, 1);
      KJ_REQUIRE(r35.evaluate(t3, m4, false, 100, LOSS_MS) == PartnerChange::KEEP);
      r35.onReachability("node-c", false, 200, 1);
      r35.onStoppingNotice("node-b", stopNotice.asReader(), 210, 1);  // Duplicate notice!
      KJ_REQUIRE(r35.evaluate(t3, m4, false, 200 + LOSS_MS, LOSS_MS) == PartnerChange::KEEP);
      KJ_REQUIRE(r35.evaluate(t3, m4, true, 200 + LOSS_MS, LOSS_MS) == PartnerChange::KEEP);
      KJ_REQUIRE(r35.evaluate(t3, m4, false, 200 + LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
      KJ_REQUIRE(r35.evaluate(t3, m4, true, 200 + LOSS_MS + 1, LOSS_MS) == PartnerChange::REPLACE);
      // Fresh stopping notice on C breaking confirmations acts immediately even when idle!
      r35.onStoppingNotice("node-c", stopNotice.asReader(), 250, 1);
      KJ_REQUIRE(r35.evaluate(t3, m4, false, 250, LOSS_MS) == PartnerChange::REPLACE);
    }
    // (b) Item 25 exact scenario: A needs 2 of {B, C, D}. C is ALREADY silent beyond
    //     membershipLossMs. B announces departure while shard is IDLE (writesPending=false).
    //     Only D remains reachable -> §6.4 requires IMMEDIATE REPLACE even while idle,
    //     and retries keep returning REPLACE while the decisive stop & shortage persist!
    {
      PartnerTracker item25(0);
      item25.onReachability("node-b", true, 0, 1);
      item25.onReachability("node-c", true, 0, 1);
      item25.onReachability("node-d", true, 0, 1);
      item25.onReachability("node-c", false, 100, 1);  // C goes silent first!
      const uint64_t afterLoss = 100 + LOSS_MS + 50;
      KJ_REQUIRE(item25.evaluate(t3, m4, false, afterLoss, LOSS_MS) == PartnerChange::KEEP,
          "while B and D remain reachable, C's silence alone keeps quorum");
      // Now B announces departure while shard is IDLE -> only D remains reachable (< 2)!
      item25.onStoppingNotice("node-b", stopNotice.asReader(), afterLoss, 1);
      KJ_REQUIRE(item25.evaluate(t3, m4, false, afterLoss, LOSS_MS) == PartnerChange::REPLACE,
          "fresh stop notice leaving < confirmations reachable must trigger REPLACE immediately even while idle");
      // Persists across retry without needing a second notice!
      KJ_REQUIRE(item25.evaluate(t3, m4, false, afterLoss + 500, LOSS_MS) == PartnerChange::REPLACE,
          "decisive stop decision must persist while shortage remains");
      // Once C reconnects and restores quorum (2 >= 2), shortage clears -> KEEP!
      item25.onReachability("node-c", true, afterLoss + 600, 1);
      KJ_REQUIRE(item25.evaluate(t3, m4, false, afterLoss + 600, LOSS_MS) == PartnerChange::KEEP);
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
    // Item 27: Lease expiry DURING checkMarker() AND right AFTER createTerm() -> SUPERSEDED!
    for (const bool expireAfterCreateTerm : {false, true}) {
      SharedBucket bucket;
      std::vector<std::string> timeline;
      const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
      const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
      bucket.seedTerm(t5, Start::OPEN);
      SwitchDrainFake drain(timeline, &bucket);
      SwitchTermStoreFake store(bucket, timeline);
      bool leaseAlive = true, localRel = false;
      if (!expireAfterCreateTerm) {
        store.holdCheckMarker = true;
        auto p = switchPartnersWithoutRelease(store, drain, t5, t6, makeGuards(bucket, leaseAlive, localRel));
        KJ_REQUIRE(!p.poll(wait) && store.heldMarkers.size() == 1);
        leaseAlive = false;
        SwitchTermStoreFake::releaseAll(store.heldMarkers);
        KJ_REQUIRE(p.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
        KJ_REQUIRE(store.createTermCalls == 0 && store.createStartCalls == 0);
      } else {
        store.onAfterCreateTerm = [&]() { leaseAlive = false; };
        KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, t6,
            makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED);
        KJ_REQUIRE(store.createTermCalls == 1 && store.createStartCalls == 0);
      }
    }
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
  //    refused during stall + failed upload + retry via draining=true -> OPEN -> writes accepted;
  //    term 10 CANNOT confirm writes before term 10 actually exists and is OPEN!).
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t9 = makeTerm(SHARD_1, 9, NODE_A, {"node-b"}, 1, "nonce-9", 8);
    const auto t10 = makeTerm(SHARD_1, 10, NODE_A, {"node-c"}, 1, "nonce-10", 9);
    bucket.seedTerm(t9, Start::OPEN);

    SwitchDrainFake drain(timeline, &bucket);
    SwitchTermStoreFake store(bucket, timeline);
    drain.holdUpload = true;
    bool leaseAlive = true, localRel = false;

    KJ_REQUIRE(drain.canConfirmWrite(t9), "writes confirm on OPEN term 9 before drain starts");
    KJ_REQUIRE(!drain.canConfirmWrite(t10), "term 10 must NOT confirm writes before it exists and is OPEN");
    auto p = switchPartnersWithoutRelease(store, drain, t9, t10,
        makeGuards(bucket, leaseAlive, localRel));
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(!drain.canConfirmWrite(t9), "concurrent write must be refused while upload is stalled");
    KJ_REQUIRE(!drain.canConfirmWrite(t10), "term 10 still cannot confirm while drain is stalled");
    KJ_REQUIRE(store.createTermCalls == 0);

    // Stalled upload fails!
    drain.failHeldUploads("stalled upload timeout");
    KJ_REQUIRE(throwsAny([&] { (void)p.wait(wait); }));
    KJ_REQUIRE(bucket.latestOf(SHARD_1)->number == 9);
    KJ_REQUIRE(!drain.canConfirmWrite(t9), "failed drain keeps old term fenced");
    KJ_REQUIRE(!drain.canConfirmWrite(t10), "term 10 still does not exist after failed drain");

    // Tracker sees draining=true -> requests REPLACE retry; retry succeeds and t10 opens!
    PartnerTracker tracker(0);
    KJ_REQUIRE(tracker.evaluate(t9, std::vector<Member>{NODE_A, NODE_B, NODE_C}, false, 100, 10000,
        std::nullopt, /*draining=*/true) == PartnerChange::REPLACE);
    drain.holdUpload = false;
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t9, t10,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 10) && drain.canConfirmWrite(t10),
        "writes resume only once term 10 is actually created and OPEN");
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

// Item 11: Exact §6.3 conditional-create DFS + live production-function races:
// - Schedules A's createTerm(2) and createStart(2, OPEN) as SEPARATE events;
// - Follows §6.3 steps 1–2 faithfully: B creates term 3 BEFORE attempting
//   createStart(2, VOID); if OPEN beats VOID on term 2, B stops walk-back at
//   term 2, recovers term 2 (A uploads & releases superseded term 2), and B
//   opens term 3!
// - Race 1 pauses A inside uploadAll(t1) AFTER A read latest==1 so A genuinely
//   executes competing storeA.createTerm(2) and loses to B!
// - Race 2 & Race 3 follow §6.3 order (B creates term 3 first, then races
//   createStart(2, VOID) against A's createStart(2, OPEN) in BOTH orders)!
void testExhaustiveLifecycleInterleavingsDFS(kj::WaitScope& wait) {
  struct World {
    uint64_t nowMs = 100;
    uint64_t backByMs = 200;
    bool aInMembership = true;
    bool aUploadedT1 = false;
    bool t1Released = false;
    bool t2Uploaded = false;
    bool t2Released = false;
    bool aRetired = false;

    std::map<uint64_t, std::string> termOwners = {{1, "node-a"}};
    std::map<uint64_t, Start> termStarts = {{1, Start::OPEN}};

    // A's independent steps:
    // 0: away, 1: uploaded T1, 2: read latest==1 (wants createTerm(2)),
    // 3: created T2 (wants createStart(2, OPEN)),
    // 4: needs releasePrevious(1),
    // 5: A opened T2 (and if T3 later supersedes T2, transitions to step 6 to release T2),
    // 6: needs upload+releasePrevious(2) because B created T3 over A's OPEN T2,
    // 7: A finished (released T1 or T2 or retained uncontested OPEN T2)
    int aStep = 0;
    bool aOwnsLiveT2 = false;

    // B's independent steps (§6.3 steps 1–6):
    // 0: idle,
    // 1: B created term 3 FIRST (§6.3 step 1) -> next attempts createStart(2, VOID) (§6.3 step 2),
    // 2: B waiting for lastOpenTerm (bLastOpenTerm == 1 or 2) release/retirement,
    // 3: B opened bTerm!
    int bStep = 0;
    uint64_t bTerm = 0;
    uint64_t bLastOpenTerm = 0;

    uint64_t latestTerm() const { return termOwners.rbegin()->first; }

    bool canBActOnTakeover() const {
      if (t1Released || aRetired) return true;
      return !aInMembership && !restartProtected(nowMs, backByMs);
    }

    void assertInvariants() const {
      if (bTerm != 0) {
        KJ_REQUIRE(canBActOnTakeover(), "B must never take over while A is restart-protected");
      }
      if (termStarts.contains(2) && termStarts.at(2) == Start::VOID) {
        KJ_REQUIRE(termOwners.contains(3) && termOwners.at(3) == "node-b",
            "§6.3 step 1->2: B must create term 3 BEFORE creating Start::VOID on term 2");
      }
      if (t1Released) { KJ_REQUIRE(aUploadedT1); }
      if (t2Released) { KJ_REQUIRE(t2Uploaded); }
      if (bTerm != 0 && termStarts.contains(bTerm) && termStarts.at(bTerm) == Start::OPEN) {
        if (bLastOpenTerm == 1) {
          KJ_REQUIRE(t1Released || aRetired);
          if (t1Released) { KJ_REQUIRE(aUploadedT1); }
        } else {
          KJ_REQUIRE(bLastOpenTerm == 2);
          KJ_REQUIRE(termStarts.at(2) == Start::OPEN);
          KJ_REQUIRE(t2Released || aRetired);
        }
        KJ_REQUIRE(!aOwnsLiveT2, "A and B must never simultaneously hold live ownership");
      }
      if (aOwnsLiveT2) {
        KJ_REQUIRE(termOwners.at(2) == "node-a" && termStarts.at(2) == Start::OPEN);
        KJ_REQUIRE(!(bTerm != 0 && termStarts.contains(bTerm) && termStarts.at(bTerm) == Start::OPEN));
      }
    }
  };

  bool sawDelayedOpenLoseToVoid = false;
  bool sawVoidLoseToOpenAndBRecoverT2 = false;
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
        next.aStep = 3;
      } else {
        sawSuccessorBeatCreateTerm = true;
        next.aStep = 4;
      }
      dfs(next);
    }

    // Event 6: A executes conditional createStart(2, OPEN) independently!
    if (w.aStep == 3) {
      progressed = true;
      World next = w;
      auto [it, _] = next.termStarts.try_emplace(2, Start::OPEN);
      if (it->second == Start::OPEN) {
        if (next.latestTerm() == 2) {
          // A opened T2 with no superseding T3 yet.
          next.aOwnsLiveT2 = true;
          next.aStep = 5;
        } else {
          // B already created T3 before A's post-OPEN latest() check: A steps back and
          // must upload+release its opened T2 so B can recover T2 and open T3!
          next.aOwnsLiveT2 = false;
          next.aStep = 6;
        }
      } else {
        sawDelayedOpenLoseToVoid = true;
        next.aStep = 4;
      }
      dfs(next);
    }

    // Event 7: A writes releasePrevious(1) (4 -> 7).
    if (w.aStep == 4) {
      progressed = true;
      World next = w;
      next.t1Released = true;
      next.aStep = 7;
      dfs(next);
    }

    // Event 7b: If A held live T2 and B subsequently created T3, A sees T3 and releases T2!
    if (w.aStep == 5 && w.latestTerm() >= 3) {
      progressed = true;
      World next = w;
      next.aOwnsLiveT2 = false;
      next.aStep = 6;
      dfs(next);
    }

    // Event 7c: A uploads and writes releasePrevious(2) (6 -> 7).
    if (w.aStep == 6) {
      progressed = true;
      World next = w;
      next.t2Uploaded = true;
      next.t2Released = true;
      next.aStep = 7;
      dfs(next);
    }

    // Event 8 (§6.3 step 1): B creates its takeover term FIRST!
    //   - If latest == 1: conditional createTerm(2) -> waits on lastOpenTerm=1!
    //   - If latest == 2 (owned by A): conditional createTerm(3) FIRST, BEFORE attempting VOID on 2!
    if (w.bStep == 0 && w.canBActOnTakeover()) {
      if (w.latestTerm() == 1) {
        progressed = true;
        World next = w;
        if (next.termOwners.try_emplace(2, "node-b").second) {
          next.bTerm = 2;
          next.bLastOpenTerm = 1;
          next.bStep = 2;
        }
        dfs(next);
      } else if (w.latestTerm() == 2 && w.termOwners.at(2) == "node-a") {
        progressed = true;
        World next = w;
        if (next.termOwners.try_emplace(3, "node-b").second) {
          next.bTerm = 3;
          next.bStep = 1;  // §6.3 step 2 (conditional VOID on term 2) runs NEXT!
        }
        dfs(next);
      }
    }

    // Event 9 (§6.3 step 2): AFTER creating term 3, B attempts conditional createStart(2, VOID)!
    //   - If VOID wins: term 2 is void, walk back to lastOpenTerm=1!
    //   - If OPEN wins: stop at term 2, recover term 2 (lastOpenTerm=2) and open term 3!
    if (w.bStep == 1) {
      progressed = true;
      World next = w;
      KJ_REQUIRE(next.termOwners.at(3) == "node-b");
      auto [it, _] = next.termStarts.try_emplace(2, Start::VOID);
      if (it->second == Start::VOID) {
        next.bLastOpenTerm = 1;
        next.bStep = 2;
      } else {
        sawVoidLoseToOpenAndBRecoverT2 = true;
        next.bLastOpenTerm = 2;  // Recover term 2 instead of withdrawing!
        next.bStep = 2;
      }
      dfs(next);
    }

    // Event 10 (§6.3 step 6): B opens bTerm once bLastOpenTerm is released (or A retired)!
    if (w.bStep == 2) {
      const bool ready = (w.bLastOpenTerm == 1 && (w.t1Released || w.aRetired)) ||
          (w.bLastOpenTerm == 2 && (w.t2Released || w.aRetired));
      if (ready) {
        progressed = true;
        World next = w;
        auto [it, _] = next.termStarts.try_emplace(next.bTerm, Start::OPEN);
        KJ_REQUIRE(it->second == Start::OPEN);
        next.bStep = 3;
        dfs(next);
      }
    }

    if (!progressed) {
      KJ_REQUIRE(w.aUploadedT1);
      const bool bWon = w.bTerm != 0 && w.termStarts.contains(w.bTerm) &&
          w.termStarts.at(w.bTerm) == Start::OPEN;
      KJ_REQUIRE(w.aOwnsLiveT2 != bWon, "every terminal state must leave exactly one live opened owner");
    }
  };

  dfs(World{});
  KJ_REQUIRE(sawDelayedOpenLoseToVoid, "DFS must exercise delayed createStart(2, OPEN) losing to VOID");
  KJ_REQUIRE(sawVoidLoseToOpenAndBRecoverT2,
      "DFS must exercise VOID losing to OPEN followed by B recovering term 2 and opening term 3");
  KJ_REQUIRE(sawSuccessorBeatCreateTerm, "DFS must exercise B winning createTerm(2) before A");
  KJ_REQUIRE(sawBlockedDuringProtection);
  KJ_REQUIRE(statesVisited >= 100, statesVisited);

  // Live production-function races:
  // Race 1: A reads latest==1 and pauses inside uploadAll(t1); B wins conditional
  //         storeB.createTerm(2); A resumes and ACTUALLY executes competing storeA.createTerm(2)
  //         (createTermCalls == 1) -> loses conditional create -> SUPERSEDED -> A releases T1 -> B opens T2!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1");
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedLogs[{NS_A, 1, 1}] = {"sole-write-race-1"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);

    SwitchDrainFake drainA(timeline, &bucket);
    drainA.holdUpload = true;
    SwitchTermStoreFake storeA(bucket, timeline);
    SwitchTermStoreFake storeB(bucket, timeline);
    bool leaseAlive = true, localRel = false;
    const auto t2OfA = makeTerm(SHARD_1, 2, NODE_A, {}, 0, "nonce-a2", 1);
    const auto t2OfB = makeTerm(SHARD_1, 2, NODE_B, {"node-c"}, 1, "nonce-b2", 1);
    PartnerSwitchGuards guards{
      .leaseValid = [&]() { return leaseAlive; },
      .locallyReleased = [&]() { return localRel; },
      .isTermOpen = [&](Shard s, uint64_t n) -> kj::Promise<bool> { co_return bucket.isOpen(s, n); },
      .revalidateProposal = [](const TermRecord&) -> kj::Promise<bool> { co_return true; },
    };

    // Start A's switch: reads latest==1 and pauses inside uploadAll(1)!
    auto pA = switchPartnersWithoutRelease(storeA, drainA, t1, t2OfA, guards);
    KJ_REQUIRE(!pA.poll(wait) && drainA.heldUploads.size() == 1);

    // B wins conditional storeB.createTerm(2) while A is mid-upload!
    KJ_REQUIRE(storeB.createTerm(t2OfB).wait(wait), "B wins conditional createTerm(2)");

    // Release A's upload -> A genuinely dispatches competing storeA.createTerm(2) and LOSES!
    drainA.releaseUploads();
    KJ_REQUIRE(pA.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(storeA.createTermCalls == 1, "A must actually attempt competing createTerm(2)");
    KJ_REQUIRE(!bucket.isOpen(SHARD_1, 2));

    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.released(SHARD_1, 1).wait(wait));
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 2) && bucket.uploadedCommits.contains("sole-write-race-1"));
  }

  // Race 2 (§6.3 order, VOID beats delayed OPEN):
  // A wins createTerm(2) and pauses inside createStart(2, OPEN);
  // B creates term 3 FIRST (§6.3 step 1), THEN wins createStart(2, VOID) (§6.3 step 2);
  // A's delayed createStart(2, OPEN) resumes -> sees VOID -> SUPERSEDED -> A releases T1 -> B opens T3!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1");
    const auto t2OfA = makeTerm(SHARD_1, 2, NODE_A, {}, 0, "nonce-a2", 1);
    const auto t3OfB = makeTerm(SHARD_1, 3, NODE_B, {"node-c"}, 1, "nonce-b3", 2);
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedLogs[{NS_A, 1, 1}] = {"sole-write-race-2"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    SwitchDrainFake drainA(timeline, &bucket);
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

    // §6.3 step 1 FIRST (createTerm 3), THEN step 2 (createStart 2 VOID)!
    KJ_REQUIRE(storeB.createTerm(t3OfB).wait(wait));
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::VOID).wait(wait) == Start::VOID);

    SwitchTermStoreFake::releaseAll(storeA.heldCreateStarts);
    KJ_REQUIRE(pA.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(bucket.isVoid(SHARD_1, 2) && !bucket.isOpen(SHARD_1, 2));

    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.released(SHARD_1, 1).wait(wait));
    KJ_REQUIRE(storeB.createStart(SHARD_1, 3, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 3) && bucket.uploadedCommits.contains("sole-write-race-2"));
  }

  // Race 3 (§6.3 order, OPEN beats VOID -> B recovers term 2 and opens term 3!):
  // A wins createTerm(2) and pauses inside createStart(2, OPEN);
  // B creates term 3 FIRST (§6.3 step 1);
  // A's createStart(2, OPEN) resumes FIRST and writes Start::OPEN (then post-OPEN latest() sees T3 -> SUPERSEDED);
  // B attempts createStart(2, VOID) (§6.3 step 2) -> gets Start::OPEN -> B recovers term 2
  // (A calls recoverSoleHolder(t2) -> uploads & releases T2) -> B opens term 3!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1");
    const auto t2OfA = makeTerm(SHARD_1, 2, NODE_A, {}, 0, "nonce-a2", 1);
    const auto t3OfB = makeTerm(SHARD_1, 3, NODE_B, {"node-c"}, 1, "nonce-b3", 2);
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedLogs[{NS_A, 1, 2}] = {"sole-write-race-3-t2"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    SwitchDrainFake drainA(timeline, &bucket);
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
    KJ_REQUIRE(!pA.poll(wait) && storeA.heldCreateStarts.size() == 1);

    // §6.3 step 1: B creates term 3 FIRST!
    KJ_REQUIRE(storeB.createTerm(t3OfB).wait(wait));

    // A's createStart(2, OPEN) lands FIRST (wins Start::OPEN in bucket!), then sees T3 -> SUPERSEDED!
    SwitchTermStoreFake::releaseAll(storeA.heldCreateStarts);
    KJ_REQUIRE(pA.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 2));

    // §6.3 step 2: B attempts createStart(2, VOID) -> sees Start::OPEN -> recovers term 2 -> opens term 3!
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::VOID).wait(wait) == Start::OPEN);
    KJ_REQUIRE(recoverSoleHolder(procA, t2OfA).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.released(SHARD_1, 2).wait(wait));
    KJ_REQUIRE(storeB.createStart(SHARD_1, 3, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 3) && bucket.uploadedCommits.contains("sole-write-race-3-t2"));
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
