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

// A record that passes the term file's own checks (§6.1): a 32-digit hex
// nonce, and the owner of the predecessor when there is one.
TermRecord validTerm(TermRecord t, Member previousOwner) {
  t.nonce = std::string(32, static_cast<char>('0' + t.number % 10));
  if (t.previousTerm != 0) t.previousOwner = std::move(previousOwner);
  (void)encodeTerm(t, 1);  // throws on an invalid record
  return t;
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
  std::set<std::string> retiredNodes, seenRetirements;
  std::set<std::string> deletedNamespaces;
  std::set<std::string> uploadedCommits;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> publishedHints;
  std::set<std::tuple<std::string, uint32_t, uint64_t, std::string>> publishedPartnerHints;    // (ns, shard, term, objectId)
  std::set<std::tuple<std::string, uint32_t, uint64_t, std::string>> publishedSuccessorHints;  // (ns, shard, term, objectId)
  std::set<std::tuple<std::string, uint32_t, std::string, uint32_t, uint64_t>> dbCutMarkers;   // (ns, shard, objectId, dbNum, term)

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
// Volatile state (in-flight uncommitted appends, answered cuts, volatile
// maintenance exclusion, suspended promises) is NEVER stored here; recreating
// a process rebuilds strictly from disk.
struct PartnerRecord {
  TermRecord term;
  std::string objectId = "obj-default";
  uint32_t dbNum = 0;
  std::string recordId;
  bool hasAlarm = false;
};

struct DurableNodeDisk {
  Member identity;
  bool admissionClosed = false;
  bool permanentOwnershipExcluded = false;  // Items 21 & 23: persisted ONLY for PERMANENT departure!
  std::set<std::tuple<std::string, uint32_t, uint64_t>> fencedPartnerTerms;  // Item 15: durable partner fence!
  std::vector<PartnerRecord> flushedPartnerRecords;
  std::map<std::tuple<std::string, uint32_t, uint64_t>, std::vector<std::string>> ownedLogs;
  std::vector<TermRecord> ownedTerms;
  std::vector<TermRecord> retainedOwnerLogTerms;  // Item 22: retained logs OR unsettled release obligations!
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
  bool volatileOwnershipExcluded = false;  // Item 21: temporary maintenance exclusion (cleared on restart!).
  std::set<std::tuple<std::string, uint32_t, uint64_t>> fencedTerms;
  // Volatile per-process per-object per-database answered cut set (cleared on process restart!, Item 29).
  std::set<std::tuple<std::string, uint32_t, std::string, uint32_t, uint64_t>> answeredDbCuts;
  std::vector<std::pair<std::string, uint64_t>> notifiedRestarts;
  std::vector<std::string> notifiedLeaving;
  std::set<std::string> unreachableNotifyTargets;

  struct AdmittedAppend {
    PartnerRecord rec;
    bool flushed = false;
    bool acknowledged = false;
  };
  std::deque<AdmittedAppend> volatileAppends;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> settleWaiters;

  bool failNextHintPublish = false;
  bool failNextPartnerHintPublish = false;
  bool failNextUpload = false;
  bool failNextPartnerUpload = false;
  bool failNextRelease = false;
  bool loseNextReleaseReplyAfterPersist = false;
  bool loseNextReleasePreviousReplyAfterPersist = false;
  bool holdNotifyReply = false;
  bool holdPartnerUpload = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldNotifyReplies;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldPartnerUploads;
  bool holdRetireBeforePersist = false;
  bool holdRetireReply = false;
  bool loseRetireReplyAfterPersist = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldRetireBeforePersist;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldRetires;
  size_t maxObservedPageSize = 0;
  size_t ownedPageCalls = 0;
  size_t retainedPageCalls = 0;
  size_t partnerPageCalls = 0;
  uint64_t hintPublishCalls = 0;
  uint64_t partnerHintPublishCalls = 0;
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
  std::function<void(const Release&)> onBeforeReleaseIfHighest;
  std::function<void(const Release&)> onAfterReleaseIfHighest;
  std::function<void()> onAfterUploadBeforeRelease;

  bool canServeDatabase(const Shard& s, const std::string& objectId,
      uint32_t dbNum, uint64_t termNum) const {
    return bucket.isOpen(s, termNum) &&
        answeredDbCuts.contains({s.namespaceId, s.number, objectId, dbNum, termNum});
  }

  bool writeDatabaseCut(const Shard& s, const std::string& objectId,
      uint32_t dbNum, uint64_t termNum) {
    if (!bucket.isOpen(s, termNum) || !leaseAlive) return false;
    bucket.dbCutMarkers.insert({s.namespaceId, s.number, objectId, dbNum, termNum});
    answeredDbCuts.insert({s.namespaceId, s.number, objectId, dbNum, termNum});
    timeline.push_back("db_cut:" + objectId + ":" + std::to_string(dbNum) + "@" + std::to_string(termNum));
    return true;
  }

  // §4.1: Owner writes commit to its own local disk FIRST (before sending to partner).
  bool writeLocalUnconfirmed(const TermRecord& t, const std::string& commitId) {
    if (disk.permanentOwnershipExcluded || volatileOwnershipExcluded) return false;
    if (fencedTerms.contains({t.shard.namespaceId, t.shard.number, t.number})) return false;
    disk.ownedLogs[{t.shard.namespaceId, t.shard.number, t.number}].push_back(commitId);
    timeline.push_back("local_write:" + commitId);
    return true;
  }

  // §4.1: Owner confirms write ONLY AFTER partner flush acknowledgement (and cut answered).
  bool confirmPartneredWrite(const TermRecord& t, const std::string& objectId, uint32_t dbNum,
      const std::string& commitId) {
    if (disk.permanentOwnershipExcluded || volatileOwnershipExcluded) return false;
    if (fencedTerms.contains({t.shard.namespaceId, t.shard.number, t.number})) return false;
    if (!canServeDatabase(t.shard, objectId, dbNum, t.number)) return false;
    timeline.push_back("confirmed:" + commitId);
    return true;
  }

  bool tryConfirmLocalWrite(const TermRecord& t, const std::string& commitId) {
    if (disk.permanentOwnershipExcluded || volatileOwnershipExcluded) return false;
    if (fencedTerms.contains({t.shard.namespaceId, t.shard.number, t.number})) return false;
    disk.ownedLogs[{t.shard.namespaceId, t.shard.number, t.number}].push_back(commitId);
    return true;
  }

  bool tryAcquireNewSoleShard(const TermRecord& t) {
    if (disk.permanentOwnershipExcluded || volatileOwnershipExcluded) return false;
    if (!bucket.createTermOnce(t)) return false;
    if (bucket.createStartOnce(t.shard, t.number, Start::OPEN) != Start::OPEN) return false;
    disk.ownedTerms.push_back(t);
    return true;
  }

  bool tryAdmitPartnerAppend(const std::string& recordId, bool pauseFlush = false,
      TermRecord term = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1, "partner-default"),
      std::string objectId = "obj-default", uint32_t dbNum = 0, bool hasAlarm = false) {
    if (disk.admissionClosed) return false;
    if (disk.fencedPartnerTerms.contains({term.shard.namespaceId, term.shard.number, term.number})) {
      return false;
    }
    AdmittedAppend a;
    a.rec = PartnerRecord{std::move(term), std::move(objectId), dbNum, recordId, hasAlarm};
    if (!pauseFlush) {
      disk.flushedPartnerRecords.push_back(a.rec);
      a.flushed = true;
      a.acknowledged = true;
      timeline.push_back("append_flushed:" + recordId);
    } else {
      volatileAppends.push_back(std::move(a));
      timeline.push_back("append_paused:" + recordId);
    }
    return true;
  }

  // §6.3 steps 3-4 & §11: Partner durably fences `oldTerm` on disk (rejecting any
  // subsequent old-term appends even after partner crash/restart), publishes partner
  // due-now hints, uploads its held commits, and answers with the affected databases!
  std::vector<std::pair<std::string, uint32_t>> answerTakeoverAndUpload(const TermRecord& oldTerm) {
    const auto termKey = std::make_tuple(oldTerm.shard.namespaceId, oldTerm.shard.number, oldTerm.number);
    disk.fencedPartnerTerms.insert(termKey);
    timeline.push_back("partner_fence_durable:" + std::to_string(oldTerm.number));

    std::vector<std::pair<std::string, uint32_t>> affectedDbs;
    std::set<std::pair<std::string, uint32_t>> seen;
    for (const auto& r : disk.flushedPartnerRecords) {
      if (r.term.shard == oldTerm.shard && r.term.number == oldTerm.number) {
        if (r.dbNum == 0) {
          bucket.publishedPartnerHints.insert(
              {oldTerm.shard.namespaceId, oldTerm.shard.number, oldTerm.number, r.objectId});
          timeline.push_back("partner_hints:" + std::to_string(oldTerm.number));
        }
        bucket.uploadedCommits.insert(r.recordId);
        timeline.push_back("partner_upload:" + r.recordId);
        if (seen.insert({r.objectId, r.dbNum}).second) {
          affectedDbs.emplace_back(r.objectId, r.dbNum);
        }
      }
    }
    return affectedDbs;
  }

  // §6.3 step 5 & §11: Successor writes due-now hints strictly BEFORE OPEN.
  void publishSuccessorHintBeforeOpen(const Shard& s, const std::string& objectId, uint64_t termNum) {
    KJ_REQUIRE(!bucket.isOpen(s, termNum), "successor hints must be written strictly BEFORE OPEN");
    bucket.publishedSuccessorHints.insert({s.namespaceId, s.number, termNum, objectId});
    timeline.push_back("successor_hint:" + objectId + "@" + std::to_string(termNum));
  }

  void finishPausedAppends() {
    while (!volatileAppends.empty()) {
      auto& a = volatileAppends.front();
      if (!a.flushed) {
        disk.flushedPartnerRecords.push_back(a.rec);
        a.flushed = true;
        a.acknowledged = true;
        timeline.push_back("append_settled:" + a.rec.recordId);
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
        [&](const PartnerRecord& r) { return r.term.shard.namespaceId == namespaceId; });
    std::erase_if(disk.retainedOwnerLogTerms,
        [&](const TermRecord& t) { return t.shard.namespaceId == namespaceId; });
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
      // Once uploaded, local unuploaded logs for this term can be dropped, while
      // any durable release obligation in `disk.retainedOwnerLogTerms` MUST persist
      // until release is confirmed (Item 22)!
      disk.ownedLogs.erase(it);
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
    if (holdNotifyReply) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldNotifyReplies.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
      timeline.push_back("notify_reply:" + owner.nodeId);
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
    if (onBeforeReleaseIfHighest) onBeforeReleaseIfHighest(r);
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
    std::erase_if(disk.retainedOwnerLogTerms, [&](const TermRecord& t) {
      return t.shard == r.shard && t.number == r.number;
    });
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
    std::erase_if(disk.retainedOwnerLogTerms, [&](const TermRecord& t) {
      return t.shard == r.shard && t.number == r.number;
    });
    co_return;
  }

  static std::string termCursorKey(const TermRecord& t) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), ":%010u:%020llu", t.shard.number,
        static_cast<unsigned long long>(t.number));
    return t.shard.namespaceId + buf;
  }

  kj::Promise<OwnedTermPage> partnerTermsPage(std::string cursor, size_t maxTerms) override {
    ++partnerPageCalls;
    std::map<std::string, TermRecord> sorted;
    for (const auto& r : disk.flushedPartnerRecords) {
      sorted.try_emplace(termCursorKey(r.term), r.term);
    }
    const size_t limit = std::max<size_t>(1, maxTerms);
    OwnedTermPage page;
    auto it = cursor.empty() ? sorted.begin() : sorted.upper_bound(cursor);
    for (; it != sorted.end() && page.terms.size() < limit; ++it) {
      page.terms.push_back(it->second);
    }
    if (it != sorted.end() && !page.terms.empty()) {
      page.nextCursor = termCursorKey(page.terms.back());
    }
    co_return page;
  }

  kj::Promise<void> publishPartnerHintsBeforeUpload(TermRecord t) override {
    KJ_REQUIRE(!bucket.deletedNamespaces.contains(t.shard.namespaceId),
        "leaving.c++ must filter deleted namespaces before publishPartnerHintsBeforeUpload");
    ++partnerHintPublishCalls;
    timeline.push_back("partner_hints_depart:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
    if (failNextPartnerHintPublish) {
      failNextPartnerHintPublish = false;
      throw std::runtime_error("injected publishPartnerHintsBeforeUpload failure");
    }
    for (const auto& r : disk.flushedPartnerRecords) {
      if (r.term.shard == t.shard && r.term.number == t.number && r.dbNum == 0) {
        bucket.publishedPartnerHints.insert(
            {t.shard.namespaceId, t.shard.number, t.number, r.objectId});
      }
    }
    co_return;
  }

  kj::Promise<void> uploadPartnerTermRecords(TermRecord t) override {
    KJ_REQUIRE(!bucket.deletedNamespaces.contains(t.shard.namespaceId),
        "leaving.c++ must filter deleted namespaces before uploadPartnerTermRecords");
    timeline.push_back("partner_upload_depart:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
    if (holdPartnerUpload) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldPartnerUploads.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    if (failNextPartnerUpload) {
      failNextPartnerUpload = false;
      throw std::runtime_error("injected uploadPartnerTermRecords failure");
    }
    for (const auto& r : disk.flushedPartnerRecords) {
      if (r.term.shard == t.shard && r.term.number == t.number) {
        if (r.dbNum == 0) {
          KJ_REQUIRE(bucket.publishedPartnerHints.contains(
              {t.shard.namespaceId, t.shard.number, t.number, r.objectId}),
              "partner alarm hints must be published strictly BEFORE uploading partner records");
        }
        bucket.uploadedCommits.insert(r.recordId);
      }
    }
    co_return;
  }

  kj::Promise<void> uploadPartnerRecords() override {
    timeline.push_back("uploadPartnerRecords");
    if (failNextPartnerUpload) {
      failNextPartnerUpload = false;
      throw std::runtime_error("injected uploadPartnerRecords failure");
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

  // Item 21: Temporary maintenance excludes new ownership ONLY in this process
  // incarnation (NOT persisted on disk), leaving the node ID reusable after restart!
  kj::Promise<void> excludeNewOwnershipAndSettleChanges() override {
    if (onBeforeExcludeOwnership) onBeforeExcludeOwnership();
    volatileOwnershipExcluded = true;
    timeline.push_back("excludeNewOwnershipAndSettleChanges");
    co_return;
  }

  // Items 21 & 23: Permanent departure persists ownership exclusion durably across
  // crashes and uncertain retirement replies!
  kj::Promise<void> excludeNewOwnershipDurablyAndSettleChanges() override {
    if (onBeforeExcludeOwnership) onBeforeExcludeOwnership();
    volatileOwnershipExcluded = true;
    disk.permanentOwnershipExcluded = true;
    timeline.push_back("excludeNewOwnershipDurablyAndSettleChanges");
    co_return;
  }

  bool ownershipExcludedDurably() const override { return disk.permanentOwnershipExcluded; }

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
    std::map<std::string, TermRecord> sorted;
    for (const auto& t : disk.retainedOwnerLogTerms) {
      sorted.try_emplace(termCursorKey(t), t);
    }
    const size_t limit = std::max<size_t>(1, maxTerms);
    OwnedTermPage page;
    auto it = cursor.empty() ? sorted.begin() : sorted.upper_bound(cursor);
    for (; it != sorted.end() && page.terms.size() < limit; ++it) {
      page.terms.push_back(it->second);
    }
    if (it != sorted.end() && !page.terms.empty()) {
      page.nextCursor = termCursorKey(page.terms.back());
    }
    co_return page;
  }
};

// Minimal LeavingIO omitting individual hooks — MUST fail closed on permanent,
// maintenance, restart, and recovery paths (Items 2, 4, 20, 22, 23, 24, 30)!
class PartialHooksLeavingIO final: public LeavingIO {
public:
  Member identity = NODE_A;
  bool implementIsRetired = true;
  bool implementClosureAndSettle = false;
  bool implementExcludeOwnership = false;
  bool implementDurableExclusion = true;
  bool implementOwnedTermsPage = false;
  bool implementRetainedOwnerLogsPage = false;
  bool implementPartnerTermDrain = true;
  uint64_t uploadCalls = 0;
  uint64_t uploadPartnerCalls = 0;
  uint64_t retireCalls = 0;
  uint64_t stopCalls = 0;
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
  void stopConfirming(const TermRecord&) override { ++stopCalls; }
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
  kj::Promise<void> excludeNewOwnershipDurablyAndSettleChanges() override {
    if (!implementExcludeOwnership) return LeavingIO::excludeNewOwnershipDurablyAndSettleChanges();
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
  kj::Promise<OwnedTermPage> partnerTermsPage(std::string cursor, size_t maxTerms) override {
    if (!implementPartnerTermDrain) return LeavingIO::partnerTermsPage(std::move(cursor), maxTerms);
    return OwnedTermPage{};
  }
  kj::Promise<void> publishPartnerHintsBeforeUpload(TermRecord t) override {
    if (!implementPartnerTermDrain) return LeavingIO::publishPartnerHintsBeforeUpload(std::move(t));
    return kj::READY_NOW;
  }
  kj::Promise<void> uploadPartnerTermRecords(TermRecord t) override {
    if (!implementPartnerTermDrain) return LeavingIO::uploadPartnerTermRecords(std::move(t));
    return kj::READY_NOW;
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

  std::map<std::tuple<std::string, uint32_t, uint64_t>, PartnerFence> fences;

  std::optional<PartnerFence> partnerFence(const TermRecord& t) const override {
    auto it = fences.find({t.shard.namespaceId, t.shard.number, t.number});
    if (it == fences.end()) return std::nullopt;
    return it->second;
  }

  void beginPartnerDrain(const TermRecord& t, PartnerFence fence) override {
    KJ_REQUIRE(fences.emplace(std::tuple{t.shard.namespaceId, t.shard.number, t.number}, std::move(fence)).second,
        "replaced an existing partner fence");
    stopConfirming(t);
  }

  PartnerView refreshPartners(const TermRecord&, const PartnerView& decision) const override {
    return decision;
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
  bool requeueCreate = false;
  std::function<kj::Promise<void>()> beforeAcceptance;
  std::function<kj::Promise<bool>(std::span<const Member>)> readMembership;
  bool holdCheckMarker = false;
  bool holdCreateStart = false;
  std::optional<uint64_t> holdReleasedOnCallNumber;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldMarkers;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldCreateStarts;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldReleasedReads;
  // When set, the release read with this call number returns the reply
  // the test fulfills through heldReleaseReplies.
  std::optional<uint64_t> replyReleasedOnCallNumber;
  std::deque<kj::Own<kj::PromiseFulfiller<std::optional<Release>>>> heldReleaseReplies;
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

  kj::Promise<bool> membershipCurrent(Shard, std::span<const Member> expected) override {
    if (readMembership) return readMembership(expected);
    return true;
  }

  kj::Promise<Creation> createTerm(TermRecord t, std::optional<std::span<const Member>> expected,
      CheckPartners checkPartners) override {
    // An immediate dispatch relies on the caller's check. Only requeueing
    // repeats the membership read and partner check in the store (§4.1).
    if (requeueCreate && expected) {
      if (!co_await membershipCurrent(t.shard, *expected)) co_return Creation::STALE_MEMBERSHIP;
      if (checkPartners && !checkPartners()) co_return Creation::STALE_PARTNERS;
    }
    ++createTermCalls;
    timeline.push_back("createTerm:" + std::to_string(t.number));
    if (!expected) {
      const auto it = bucket.terms.find({t.shard.namespaceId, t.shard.number});
      if (it != bucket.terms.end()) {
        if (const auto tit = it->second.find(t.number); tit != it->second.end() && tit->second == t) {
          co_return Creation::MATCH;
        }
      }
      co_return Creation::CONFLICT;
    }
    if (beforeAcceptance) co_await beforeAcceptance();
    const bool inserted = bucket.createTermOnce(t);
    if (onAfterCreateTerm) onAfterCreateTerm();
    co_return inserted ? Creation::MATCH : Creation::CONFLICT;
  }

  kj::Promise<std::optional<Start>> createStart(
      Shard s, uint64_t term, Start desired, CheckOpen checkOpen = {}) override {
    ++createStartCalls;
    timeline.push_back("createStart:" + std::to_string(term));
    if (holdCreateStart) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldCreateStarts.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    if (!bucket.starts.contains({s.namespaceId, s.number, term}) && checkOpen && !checkOpen()) {
      co_return std::nullopt;
    }
    const Start winner = bucket.createStartOnce(s, term, desired);
    if (onAfterCreateStart) onAfterCreateStart();
    co_return winner;
  }

  kj::Promise<std::optional<Start>> start(Shard s, uint64_t term) override {
    const auto it = bucket.starts.find({s.namespaceId, s.number, term});
    if (it == bucket.starts.end()) co_return std::nullopt;
    co_return it->second;
  }

  // A held reply is the promise itself, so the caller's await resolves
  // when the test fulfills it, with no step in between.
  kj::Promise<std::optional<Release>> release(Shard s, uint64_t term) override {
    ++releasedCalls;
    if (replyReleasedOnCallNumber && releasedCalls == *replyReleasedOnCallNumber) {
      replyReleasedOnCallNumber.reset();
      auto paf = kj::newPromiseAndFulfiller<std::optional<Release>>();
      heldReleaseReplies.push_back(kj::mv(paf.fulfiller));
      return kj::mv(paf.promise);
    }
    return readRelease(s, term);
  }

  kj::Promise<std::optional<Release>> readRelease(Shard s, uint64_t term) {
    // Observe bucket state BEFORE delaying the reply (Item 5 & Item 6!).
    const bool wasReleased = bucket.isReleased(s, term);
    if (holdReleasedOnCallNumber && releasedCalls == *holdReleasedOnCallNumber) {
      holdReleasedOnCallNumber.reset();
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldReleasedReads.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    if (!wasReleased) co_return std::nullopt;
    Member owner{};
    if (const auto it = bucket.terms.find({s.namespaceId, s.number}); it != bucket.terms.end()) {
      if (const auto tit = it->second.find(term); tit != it->second.end()) {
        owner = tit->second.owner;
      }
    }
    co_return Release{s, term, std::move(owner)};
  }

  // When set, fenced() reports the drain's stopped terms, as TermStore
  // requires after OwnerDrain::stopConfirming().
  const SwitchDrainFake* sharedFence = nullptr;

  bool fenced(const TermRecord& t) const override {
    return sharedFence && sharedFence->fencedTerms.contains({t.shard.namespaceId, t.shard.number, t.number});
  }

  kj::Promise<bool> declaredLost(std::string nodeId) override {
    if (!bucket.retiredNodes.contains(nodeId)) co_return false;
    bucket.seenRetirements.insert(nodeId);
    co_return true;
  }
  bool retirementSeen(const std::string& nodeId) const override {
    return bucket.seenRetirements.contains(nodeId);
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
    // Items 15 & 29: Per §§4.1 & 6.5, owner A answers database cut for ("obj-x", 0) FIRST,
    // writes commit to A's own local disk FIRST, partner B flushes & acknowledges, and
    // ONLY THEN does owner A confirm the partnered write!
    KJ_REQUIRE(!procA.canServeDatabase(SHARD_1, "obj-x", 0, 3));
    KJ_REQUIRE(procA.writeDatabaseCut(SHARD_1, "obj-x", 0, 3));
    KJ_REQUIRE(procA.canServeDatabase(SHARD_1, "obj-x", 0, 3));
    KJ_REQUIRE(!procA.canServeDatabase(SHARD_1, "obj-y", 0, 3),
        "cutting obj-x db 0 must NOT mark obj-y db 0 servable on the same shard");
    KJ_REQUIRE(procA.writeLocalUnconfirmed(t3, "partnered-write-1"));
    KJ_REQUIRE(procB.tryAdmitPartnerAppend("partnered-write-1", /*pauseFlush=*/false, t3, "obj-x", 0));
    KJ_REQUIRE(!diskB.flushedPartnerRecords.empty(), "partner must flush before owner confirms");
    KJ_REQUIRE(procA.confirmPartneredWrite(t3, "obj-x", 0, "partnered-write-1"));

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

  // 3. Items 15, 26 & 29: Genuine partnered restart recovery in a fresh process incarnation
  //    rebuilt from diskA with new memberEpoch=2 before deadline expires:
  //    - Item 26 (a): Epoch-2 node rejects stale epoch-1 restart plan immediately.
  //    - Item 26 (b): Epoch-1 node whose epoch advances to 2 DURING the isRetired() await
  //      MUST recheck identity immediately before markRestart and refuse with zero overwrite!
  //    - Item 15 & 29: Acquire term 4 -> partner B durably fences term 3 (rejecting late
  //      term-3 appends even after B restarts!), publishes partner hints, uploads commits,
  //      and returns database answers -> A writes successor hints BEFORE OPEN -> OPEN term 4 ->
  //      per-object per-database cut for ("obj-x", 0) leaves ("obj-y", 0) and ("obj-x", 1) unserved!
  {
    const uint64_t expectedDeadline = 1'000'000 + DEFAULT_RESTART_WINDOW_MS;
    KJ_REQUIRE(restartProtected(expectedDeadline - 1, expectedDeadline));
    const uint64_t prevDeadline = bucket.restartDeadlines.at("node-a");

    // Item 26 (b): Node starts on epoch 1, advances to epoch 2 DURING isRetired() await!
    {
      DurableNodeDisk raceDisk = diskA;
      raceDisk.identity = Member{"node-a", 1};
      std::vector<std::string> raceTl;
      FakeNodeProcess raceA(bucket, raceDisk, raceTl);
      raceA.nowMs = 1'000'400;
      raceA.onBeforeIsRetired = [&]() {
        raceDisk.identity = Member{"node-a", 2};  // Epoch 2 registered during isRetired() await!
      };
      StopPlan epoch1Plan{Member{"node-a", 1}, StopReason::RESTART, expectedDeadline + 9999, {}, {}};
      KJ_REQUIRE(throwsInvalidArgument([&] {
        leave(raceA, epoch1Plan).wait(wait);
      }), "epoch advance during isRetired() await must prevent marking obsolete epoch 1");
      KJ_REQUIRE(bucket.restartDeadlines.at("node-a") == prevDeadline,
          "recheck before markRestart must prevent overwriting restart mark with epoch 1");
    }

    diskA.identity = Member{"node-a", 2};
    FakeNodeProcess restartedA(bucket, diskA, timeline);
    FakeNodeProcess partnerB(bucket, diskB, timeline);
    restartedA.nowMs = 1'000'500;

    // Item 26 (a): A registered epoch 2 -> stale epoch-1 restart plan MUST throw std::invalid_argument!
    StopPlan staleEpoch1Restart{Member{"node-a", 1}, StopReason::RESTART, std::nullopt, {}, {}};
    KJ_REQUIRE(throwsInvalidArgument([&] {
      leave(restartedA, staleEpoch1Restart).wait(wait);
    }), "epoch-2 node must reject stale epoch-1 restart plan");
    KJ_REQUIRE(bucket.restartDeadlines.at("node-a") == prevDeadline,
        "rejected stale-epoch restart plan must not overwrite restart deadline");

    SwitchTermStoreFake store(bucket, timeline);
    const auto t4 = makeTerm(SHARD_1, 4, Member{"node-a", 2}, {"node-b"}, 1, "nonce-4", 3);
    KJ_REQUIRE(store.createTerm(t4, std::span<const Member>{}, {}).wait(wait) ==
        TermStore::Creation::MATCH);

    // §6.3 steps 3-4: Partner B durably fences term 3, publishes partner hints, uploads commits,
    // and answers with the affected (objectId, dbNum) databases BEFORE OPEN!
    const auto dbAnswers = partnerB.answerTakeoverAndUpload(t3);
    KJ_REQUIRE(dbAnswers.size() == 1 && dbAnswers[0] == std::make_pair(std::string("obj-x"), uint32_t{0}),
        "partner takeover answer must report the exact affected database");
    KJ_REQUIRE(bucket.publishedPartnerHints.contains({NS_A, 1, 3, "obj-x"}));
    KJ_REQUIRE(bucket.uploadedCommits.contains("partnered-write-1"),
        "partnered recovery must find partner B's uploaded commit in bucket");
    // Durable partner fence MUST reject late term-3 appends both now AND after partner B restarts!
    KJ_REQUIRE(!partnerB.tryAdmitPartnerAppend("late-t3-append-1", false, t3, "obj-x", 0),
        "partner must reject old-term appends after answering takeover");
    {
      FakeNodeProcess restartedB(bucket, diskB, timeline);
      KJ_REQUIRE(!restartedB.tryAdmitPartnerAppend("late-t3-append-after-restart", false, t3, "obj-x", 0),
          "durable partner fence must survive partner restart");
    }

    // §6.3 step 5 & §11: Successor writes due-now hints for answered databases strictly BEFORE OPEN!
    for (const auto& [objId, dbNum] : dbAnswers) {
      if (dbNum == 0) restartedA.publishSuccessorHintBeforeOpen(SHARD_1, objId, 4);
    }
    KJ_REQUIRE(bucket.publishedSuccessorHints.contains({NS_A, 1, 4, "obj-x"}));
    KJ_REQUIRE(!restartedA.writeDatabaseCut(SHARD_1, "obj-x", 0, 4),
        "per-database cut must NOT be written before term 4 is OPEN");

    // §6.3 step 6 & §6.5: OPEN term 4 first, THEN answer per-object per-database cut!
    KJ_REQUIRE(store.createStart(SHARD_1, 4, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 4));
    KJ_REQUIRE(!restartedA.canServeDatabase(SHARD_1, "obj-x", 0, 4),
        "fresh process must NOT serve obj-x db 0 before its cut is answered");
    KJ_REQUIRE(restartedA.writeDatabaseCut(SHARD_1, "obj-x", 0, 4));
    KJ_REQUIRE(restartedA.canServeDatabase(SHARD_1, "obj-x", 0, 4),
        "obj-x db 0 serves once its cut marker is answered after OPEN");
    // Item 29: Cutting ("obj-x", 0) MUST NOT open ("obj-y", 0) on the same shard!
    KJ_REQUIRE(!restartedA.canServeDatabase(SHARD_1, "obj-y", 0, 4),
        "different object obj-y db 0 on the same shard must remain unserved until its own cut");
    KJ_REQUIRE(!restartedA.canServeDatabase(SHARD_1, "obj-x", 1, 4),
        "sibling facet 1 of obj-x must remain unserved until its own cut is answered");

    // Verify end-to-end protocol ordering on the unified timeline!
    auto posOf = [&](const std::string& prefix) -> size_t {
      for (size_t i = 0; i < timeline.size(); ++i) {
        if (timeline[i].starts_with(prefix)) return i;
      }
      KJ_FAIL_REQUIRE("missing timeline event", prefix.c_str());
    };
    KJ_REQUIRE(posOf("db_cut:obj-x:0@3") < posOf("local_write:partnered-write-1"));
    KJ_REQUIRE(posOf("local_write:partnered-write-1") < posOf("append_flushed:partnered-write-1"));
    KJ_REQUIRE(posOf("append_flushed:partnered-write-1") < posOf("confirmed:partnered-write-1"));
    KJ_REQUIRE(posOf("partner_fence_durable:3") < posOf("partner_hints:3"));
    KJ_REQUIRE(posOf("partner_hints:3") < posOf("partner_upload:partnered-write-1"));
    KJ_REQUIRE(posOf("partner_upload:partnered-write-1") < posOf("successor_hint:obj-x@4"));
    KJ_REQUIRE(posOf("successor_hint:obj-x@4") < posOf("createStart:4"));
    KJ_REQUIRE(posOf("createStart:4") < posOf("db_cut:obj-x:0@4"));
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

    // Item 30: Omitting partnerTermsPage / partner hint hooks MUST fail closed before retiring!
    PartialHooksLeavingIO missingPartnerDrain;
    missingPartnerDrain.implementClosureAndSettle = true;
    missingPartnerDrain.implementExcludeOwnership = true;
    missingPartnerDrain.implementOwnedTermsPage = true;
    missingPartnerDrain.implementRetainedOwnerLogsPage = true;
    missingPartnerDrain.implementPartnerTermDrain = false;
    KJ_REQUIRE(throwsAny([&] {
      leave(missingPartnerDrain, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}}).wait(wait);
    }));
    KJ_REQUIRE(missingPartnerDrain.retireCalls == 0,
        "omitting partner term drain hooks must fail closed before retiring");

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

  //    (b2) Item 22 exact scenarios:
  //         (i) A confirms a sole-holder write under term 3 and crashes -> B creates term 4 ->
  //             A returns to retire with empty ownedTerms -> drains retainedOwnerLogsPage,
  //             publishes hints, uploads, and writes releasePrevious(3) BEFORE retiring.
  //         (ii) A returns for maintenance, uploads sole-holder term 3, reads 3 as highest,
  //              then B's delayed createTerm(4) lands right before releaseIfHighest(3) ->
  //              releaseIfHighest returns false -> leaving.c++ MUST re-read latest() = 4 and
  //              call releasePrevious(3) so B does NOT wait indefinitely!
  //         (iii) Crash A AFTER uploadAll(3) (clearing local unuploaded logs!) and BEFORE
  //               release -> restart A on disk -> retainedOwnerLogsPage STILL yields the
  //               unsettled release obligation for term 3 -> writes releasePrevious(3) -> B opens!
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
      diskA.ownedTerms.clear();
      diskA.retainedOwnerLogTerms = {term3OfA};
    }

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
  {
    // Item 22 (ii): releaseIfHighest returns false after B's delayed createTerm(4) lands!
    SharedBucket bucket;
    const auto term3OfA = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3-race");
    const auto term4OfB = makeTerm(SHARD_1, 4, NODE_B, {"node-c"}, 1, "nonce-b4-race", 3);
    bucket.seedTerm(term3OfA, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedLogs[{NS_A, 1, 3}] = {"maint-retained-sole-write"};
    diskA.retainedOwnerLogTerms = {term3OfA};  // ownedTerms empty!

    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    bool seededDelayedT4 = false;
    procA.onBeforeReleaseIfHighest = [&](const Release& r) {
      if (!seededDelayedT4 && r.number == 3) {
        seededDelayedT4 = true;
        bucket.seedTerm(term4OfB);  // B's delayed createTerm(4) lands between latest() and releaseIfHighest(3)!
      }
    };

    leave(procA, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
    KJ_REQUIRE(seededDelayedT4);
    KJ_REQUIRE(bucket.uploadedCommits.contains("maint-retained-sole-write"));
    KJ_REQUIRE(procA.releaseIfHighestCalls == 1 && procA.releasePreviousCalls == 1,
        "false releaseIfHighest on retained sole-holder term must fall through to releasePrevious(3)");
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 3), "B must NOT wait indefinitely on term 3");
    KJ_REQUIRE(bucket.createStartOnce(SHARD_1, 4, Start::OPEN) == Start::OPEN);
  }
  {
    // Item 22 (iii): Crash AFTER uploadAll(3) empties local logs, BEFORE release!
    SharedBucket bucket;
    const auto term3OfA = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3-crash");
    const auto term4OfB = makeTerm(SHARD_1, 4, NODE_B, {"node-c"}, 1, "nonce-b4-crash", 3);
    bucket.seedTerm(term3OfA, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedLogs[{NS_A, 1, 3}] = {"uploaded-before-crash-sole-write"};
    diskA.retainedOwnerLogTerms = {term3OfA};

    std::vector<std::string> timeline;
    {
      FakeNodeProcess proc1(bucket, diskA, timeline);
      proc1.failNextRelease = true;  // Crash right after uploadAll(3) and before releaseIfHighest(3)!
      KJ_REQUIRE(throwsAny([&] {
        leave(proc1, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
      }));
      KJ_REQUIRE(bucket.uploadedCommits.contains("uploaded-before-crash-sole-write"));
      KJ_REQUIRE(diskA.ownedLogs.empty(), "local unuploaded logs are now empty after uploadAll");
      KJ_REQUIRE(!bucket.isReleased(SHARD_1, 3));
      KJ_REQUIRE(!diskA.retainedOwnerLogTerms.empty(),
          "unsettled release obligation must remain durable on disk even after unuploaded logs empty");
    }

    // B creates term 4 and waits; A restarts on diskA and retries maintenance!
    bucket.seedTerm(term4OfB);
    {
      FakeNodeProcess proc2(bucket, diskA, timeline);
      leave(proc2, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {}, {}}).wait(wait);
      KJ_REQUIRE(bucket.isReleased(SHARD_1, 3),
          "retry after upload-then-crash must still release term 3 for waiting successor B");
      KJ_REQUIRE(diskA.retainedOwnerLogTerms.empty());
      KJ_REQUIRE(bucket.createStartOnce(SHARD_1, 4, Start::OPEN) == Start::OPEN);
    }
  }

  //    (b2b) Item 30 exact scenario: A confirms an alarm through partner B and crashes!
  //          B performs permanent departure: leaving.c++ MUST publish partner due-now hints
  //          BEFORE uploading partner logs (and fail retirement if partner hint publish fails!),
  //          then retire -> successor C sees retired B (no partners left), opens term 2 without
  //          writing a takeover hint, and STILL finds B's partner due-now hint to wake the cold object!
  {
    SharedBucket bucket;
    const auto term1OfA = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1, "nonce-a1-alarm");
    bucket.seedTerm(term1OfA, Start::OPEN);
    DurableNodeDisk diskB{NODE_B};
    std::vector<std::string> timeline;
    {
      FakeNodeProcess procB(bucket, diskB, timeline);
      KJ_REQUIRE(procB.tryAdmitPartnerAppend("alarm-commit-1", /*pauseFlush=*/false,
          term1OfA, "cold-alarm-obj", /*dbNum=*/0, /*hasAlarm=*/true));
      // Failing partner hint publish MUST block partner upload AND retirement!
      procB.failNextPartnerHintPublish = true;
      KJ_REQUIRE(throwsAny([&] {
        leavePermanently(procB, StopPlan{NODE_B, StopReason::PERMANENT, std::nullopt, {}, {NODE_A}}).wait(wait);
      }));
      KJ_REQUIRE(!bucket.uploadedCommits.contains("alarm-commit-1"),
          "failed partner hint must block uploading partner commit");
      KJ_REQUIRE(!bucket.retiredNodes.contains("node-b"),
          "failed partner hint must block retiring partner");

      // Retry succeeds: partner due-now hint published strictly BEFORE partner log upload & retire!
      leavePermanently(procB, StopPlan{NODE_B, StopReason::PERMANENT, std::nullopt, {}, {NODE_A}}).wait(wait);
      KJ_REQUIRE(procB.partnerPageCalls >= 1 && procB.partnerHintPublishCalls >= 1);
    }
    KJ_REQUIRE(bucket.retiredNodes.contains("node-b"));
    KJ_REQUIRE(bucket.uploadedCommits.contains("alarm-commit-1"));
    KJ_REQUIRE(bucket.publishedPartnerHints.contains({NS_A, 1, 1, "cold-alarm-obj"}),
        "retired partner B must have published partner due-now hint before uploading/retiring (§11)");

    // Successor C takes over: sees B retired (no partners left), opens term 2 with NO successor hint,
    // and wakes cold-alarm-obj strictly from B's partner due-now hint in bucket.publishedPartnerHints!
    const auto term2OfC = makeTerm(SHARD_1, 2, NODE_C, {}, 0, "nonce-c2", 1);
    KJ_REQUIRE(bucket.createTermOnce(term2OfC));
    KJ_REQUIRE(bucket.retiredNodes.contains("node-b"));
    KJ_REQUIRE(bucket.createStartOnce(SHARD_1, 2, Start::OPEN) == Start::OPEN);
    KJ_REQUIRE(bucket.publishedSuccessorHints.empty());
    KJ_REQUIRE(bucket.publishedPartnerHints.contains({NS_A, 1, 1, "cold-alarm-obj"}),
        "cold-alarm-obj must wake from partner B's due-now hint even after B retired");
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
    KJ_REQUIRE(diskA.admissionClosed && diskA.permanentOwnershipExcluded,
        "both admission closure and permanent ownership exclusion must be durable BEFORE retire create");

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
    const auto partnerTerm = makeTerm(SHARD_2, 1, NODE_B, {"node-a"}, 1, "nonce-partner-1");
    disk.flushedPartnerRecords.push_back(PartnerRecord{partnerTerm, "partner-obj-1", 0, "durable-partner-1", false});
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
    disk.flushedPartnerRecords.push_back(PartnerRecord{deletedTerm, "del-partner-obj", 0, "deleted-ns-partner-1", true});
    disk.flushedPartnerRecords.push_back(PartnerRecord{liveTerm, "live-partner-obj", 0, "live-ns-partner-1", true});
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
    KJ_REQUIRE(!bucket.publishedPartnerHints.contains(
        {deletedTerm.shard.namespaceId, 0, 1, "del-partner-obj"}),
        "deleted namespace must not get partner alarm hints");
    KJ_REQUIRE(bucket.publishedPartnerHints.contains(
        {liveTerm.shard.namespaceId, 0, 1, "live-partner-obj"}),
        "live namespace partner records must publish partner alarm hints before upload");
    KJ_REQUIRE(bucket.uploadedCommits.contains("live-ns-partner-1"),
        "live namespace partner records must still be uploaded");
    KJ_REQUIRE(proc.reclaimDeletedCalls >= 2,
        "leaving.c++ itself must detect deleted namespace on BOTH partner and owned drains");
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
      kj::Promise<void> excludeNewOwnershipDurablyAndSettleChanges() override { co_return; }
      bool ownershipExcludedDurably() const override { return true; }
      kj::Promise<OwnedTermPage> ownedTermsPage(std::string, size_t) override {
        OwnedTermPage page;
        page.nextCursor = "cur-" + std::to_string((step++) % cycleLen);
        co_return page;
      }
      kj::Promise<OwnedTermPage> retainedOwnerLogsPage(std::string, size_t) override {
        co_return OwnedTermPage{};
      }
      kj::Promise<OwnedTermPage> partnerTermsPage(std::string, size_t) override {
        co_return OwnedTermPage{};
      }
      kj::Promise<void> publishPartnerHintsBeforeUpload(TermRecord) override { co_return; }
      kj::Promise<void> uploadPartnerTermRecords(TermRecord) override { co_return; }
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

// A delayed notice reply must not hold up the partner drain, which may
// first read a missing predecessor page size (§§6.3, 6.4). Retirement
// still waits for both.
void testDepartureDrainStartsBeforeNoticeReply(kj::WaitScope& wait) {
  for (const bool replyFirst : {true, false}) {
    SharedBucket bucket;
    DurableNodeDisk diskB{NODE_B};
    std::vector<std::string> timeline;
    FakeNodeProcess procB(bucket, diskB, timeline);
    KJ_REQUIRE(procB.tryAdmitPartnerAppend("commit-from-A-1"));
    procB.holdNotifyReply = true;
    procB.holdPartnerUpload = true;

    StopPlan plan{NODE_B, StopReason::PERMANENT, std::nullopt, {}, {NODE_A}};
    auto dep = leavePermanently(procB, plan);
    KJ_REQUIRE(!dep.poll(wait));
    KJ_REQUIRE(procB.heldNotifyReplies.size() == 1 && procB.heldPartnerUploads.size() == 1,
        "the partner drain must start while the notice reply is pending");
    if (replyFirst) {
      // Release the reply while the upload is still held.
      procB.heldNotifyReplies.front()->fulfill();
      KJ_REQUIRE(!dep.poll(wait) && !bucket.retiredNodes.contains("node-b"));
      procB.heldPartnerUploads.front()->fulfill();
    } else {
      procB.heldPartnerUploads.front()->fulfill();
      KJ_REQUIRE(!dep.poll(wait) && bucket.uploadedCommits.contains("commit-from-A-1"));
      KJ_REQUIRE(!bucket.retiredNodes.contains("node-b"), "retirement must wait for every notice");
      procB.heldNotifyReplies.front()->fulfill();
    }
    dep.wait(wait);
    KJ_REQUIRE(bucket.uploadedCommits.contains("commit-from-A-1"));
    KJ_REQUIRE(bucket.retiredNodes.contains("node-b"));
    auto reply = std::find(timeline.begin(), timeline.end(), "notify_reply:node-a");
    auto retire = std::find(timeline.begin(), timeline.end(), "retire_start:node-b");
    KJ_REQUIRE(reply != timeline.end() && reply < retire);
  }
}

void testPartnerStopOrder() {
  const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c", "node-d"}, 2);
  capnp::MallocMessageBuilder msg;
  const auto notice = msg.initRoot<rpc::Stopping>().asReader();
  for (bool stopFirst : {false, true}) {
    PartnerTracker tracker(0);
    PartnerView view{{NODE_A, NODE_B, NODE_C, NODE_D},
        {{"node-b", true, false, 0}, {"node-c", true, false, 0}, {"node-d", true, false, 0}},
        false, 100};
    tracker.onMembership(term, view.members);
    for (const auto& id : term.partners) tracker.onReachability(id, true, 0, 1);

    // C's link stays up. Neither event needs to run evaluate() before the other.
    auto drop = [&] {
      view.members = {NODE_A, NODE_B, NODE_D};
      tracker.onMembership(term, view.members);
      view.rememberStops(term);
    };
    auto stop = [&] {
      tracker.onStoppingNotice("node-b", notice, 1, 1);
      view.links.front().announcedStop = true;
      view.rememberStops(term);
    };
    if (stopFirst) {
      stop();
      drop();
    } else {
      drop();
      stop();
    }
    for (bool pending : {false, true}) {
      view.writesPending = pending;
      const auto plan = planPartners(term, view);
      const bool replace = pending || !stopFirst;
      KJ_REQUIRE(plan.change == (replace ? PartnerChange::REPLACE : PartnerChange::KEEP));
      if (replace) {
        KJ_REQUIRE(plan.partners == std::vector<std::string>{"node-d"} && plan.confirmations == 1);
      }
      KJ_REQUIRE(tracker.evaluate(term, view.members, pending, 2, 100) == plan.change,
          "stop and membership drop in the wrong order", stopFirst, pending);
      PartnerView observed{view.members, tracker.snapshot(2), pending, 100};
      const auto actual = planPartners(term, observed);
      const auto expected = stopFirst ? Connection::Notice::DISPENSABLE : Connection::Notice::REQUIRED;
      KJ_REQUIRE(observed.links.front().nodeId == "node-b" && observed.links.front().notice == expected,
          "the snapshot lost the stop classification", stopFirst, pending);
      KJ_REQUIRE(actual.change == plan.change && actual.partners == plan.partners &&
          actual.confirmations == plan.confirmations, "wrong plan from the snapshot", stopFirst, pending);
    }

    // Recovery between evaluations ends even a decisive stop.
    tracker.pruneDepartedPeers(std::vector<Member>{NODE_A, NODE_B, NODE_C, NODE_D}, term.partners);
    tracker.pruneDepartedPeers(view.members, term.partners);
    tracker.onStoppingNotice("node-b", notice, 3, 1);
    KJ_REQUIRE(tracker.evaluate(term, view.members, false, 3, 100) == PartnerChange::KEEP,
        "membership recovery or a duplicate revived a stop");
    KJ_REQUIRE(tracker.trackedPeerCount() == 3, "dropped C is still pinned by the open term");
    tracker.pruneDepartedPeers(view.members);
    KJ_REQUIRE(tracker.trackedPeerCount() == 2 && tracker.stopHistorySize() <= 2,
        "unpinning C retained its history");
  }
}

void testPartnerStopRetry(kj::WaitScope& wait) {
  const auto term = validTerm(makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c", "node-d"}, 2), NODE_A);
  const auto next = validTerm(makeTerm(SHARD_1, 2, NODE_A, {"node-d"}, 1, {}, 1), NODE_A);
  const std::vector<Member> all{NODE_A, NODE_B, NODE_C, NODE_D};
  capnp::MallocMessageBuilder msg;
  const auto notice = msg.initRoot<rpc::Stopping>().asReader();
  enum class Event { NEW_EPOCH, SENDER_BACK, EMPTY_VIEW, RECOVER_DURING_READ, MEMBERSHIP_FIRST, LINK_FIRST };
  for (auto event : {Event::NEW_EPOCH, Event::SENDER_BACK, Event::EMPTY_VIEW,
           Event::RECOVER_DURING_READ, Event::MEMBERSHIP_FIRST, Event::LINK_FIRST}) {
    PartnerTracker tracker(0);
    tracker.onMembership(term, all);
    for (const auto& id : term.partners) tracker.onReachability(id, true, 0, 1);
    std::vector<Member> members{NODE_A, NODE_B, NODE_D};
    auto check = [&](PartnerChange expected, uint64_t now, bool pending = false) {
      KJ_REQUIRE(tracker.evaluate(term, members, pending, now, 100) == expected,
          "wrong tracker decision on retry", static_cast<int>(event), now, pending);
      auto plan = planPartners(term, {members, tracker.snapshot(now), pending, 100});
      KJ_REQUIRE(plan.change == expected, "wrong snapshot on retry", static_cast<int>(event), now, pending);
    };
    check(PartnerChange::KEEP, 1);  // First sight of C's drop is in evaluate().
    tracker.onStoppingNotice("node-b", notice, 2, 1);
    check(PartnerChange::REPLACE, 2);

    SharedBucket bucket;
    bucket.seedTerm(term, Start::OPEN);
    std::vector<std::string> timeline;
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    store.sharedFence = &drain;
    store.replyReleasedOnCallNumber = 1;
    auto attempt = changePartners(store, drain, term, next, {members, tracker.snapshot(2), false, 100});
    KJ_REQUIRE(!attempt.poll(wait) && store.heldReleaseReplies.size() == 1);
    if (event == Event::RECOVER_DURING_READ) {
      tracker.onMembership(term, all);
      tracker.onMembership(term, members);
    }
    store.heldReleaseReplies.front()->reject(KJ_EXCEPTION(FAILED, "release read failed"));
    KJ_REQUIRE(throwsAny([&] { (void)attempt.wait(wait); }) && !drain.partnerFence(term));
    switch (event) {
      case Event::NEW_EPOCH:
        members = {NODE_A, NODE_B, Member{"node-c", 2}, NODE_D};
        tracker.onMembership(term, members);
        check(PartnerChange::REPLACE, 3);  // C's epoch-1 link cannot confirm.
        KJ_REQUIRE(!tracker.snapshot(3)[1].reachable, "stale link in snapshot");
        tracker.onReachability("node-c", false, 4, 2);
        check(PartnerChange::REPLACE, 4);
        tracker.onReachability("node-c", true, 5, 2);
        check(PartnerChange::KEEP, 5);
        break;
      case Event::SENDER_BACK:
        tracker.onReachability("node-d", false, 3, 1);
        tracker.onReachability("node-b", true, 4, 2);
        check(PartnerChange::KEEP, 4);
        members[1].nodeEpoch = 2;
        tracker.onMembership(term, members);
        check(PartnerChange::KEEP, 5);
        check(PartnerChange::KEEP, 103, true);
        check(PartnerChange::REPLACE, 104, true);
        break;
      case Event::MEMBERSHIP_FIRST:
      case Event::LINK_FIRST: {
        // A new epoch retires B's announcement. Only a real return or
        // restored quorum ends the decision before fencing (§6.4).
        tracker.onReachability("node-b", false, 3, 1);
        members[1].nodeEpoch = 2;
        if (event == Event::MEMBERSHIP_FIRST) tracker.onMembership(term, members);
        tracker.onReachability("node-b", false, 4, 2);
        if (event == Event::LINK_FIRST) tracker.onMembership(term, members);
        check(PartnerChange::REPLACE, 5);
        check(PartnerChange::REPLACE, 5, true);
        PartnerView retry{members, tracker.snapshot(5), false, 100};
        const auto& sender = retry.links.front();
        KJ_REQUIRE(sender.nodeId == "node-b" && !sender.reachable && !sender.announcedStop &&
            sender.notice == Connection::Notice::REQUIRED && sender.unchangedMs == 2);
        retry.rememberStops(term);
        const auto plan = planPartners(term, retry);
        KJ_REQUIRE(sender.notice == Connection::Notice::REQUIRED && plan.change == PartnerChange::REPLACE &&
            plan.partners == next.partners && plan.confirmations == next.confirmations,
            "refresh lost B's decision before it returned");
        // If membership advances again first, the same return is stale.
        auto delayed = tracker;
        auto advanced = members;
        advanced[1].nodeEpoch = 3;
        delayed.onMembership(term, advanced);
        delayed.onReachability("node-b", true, 6, 2);
        KJ_REQUIRE(delayed.evaluate(term, advanced, false, 6, 100) == PartnerChange::REPLACE,
            "a late epoch-2 link ended B's decision in epoch 3");
        PartnerView stale{advanced, delayed.snapshot(6), false, 100};
        KJ_REQUIRE(planPartners(term, stale).change == PartnerChange::REPLACE &&
            stale.links.front().notice == Connection::Notice::REQUIRED &&
            !stale.links.front().reachable && stale.links.front().unchangedMs == 3);
        delayed.onReachability("node-b", true, 7, 3);
        KJ_REQUIRE(delayed.evaluate(term, advanced, false, 7, 100) == PartnerChange::KEEP);

        tracker.onReachability("node-b", true, 6, 2);
        check(PartnerChange::KEEP, 6);
        break;
      }
      case Event::EMPTY_VIEW:
        (void)tracker.evaluate(term, {}, false, 3, 100);
        check(PartnerChange::REPLACE, 4);
        break;
      case Event::RECOVER_DURING_READ:
        check(PartnerChange::KEEP, 3);
        break;
    }
  }
}

void testPartnerEpochSilence() {
  const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
  const std::vector<Member> members{NODE_A, Member{"node-b", 2}};
  PartnerTracker tracker(0);
  tracker.onReachability("node-b", true, 0, 1);
  // The prior link's age cannot count as silence. Once observed, the
  // missing link's timer survives the first explicit unreachable report.
  KJ_REQUIRE(tracker.evaluate(term, members, true, 500, 100) == PartnerChange::KEEP);
  KJ_REQUIRE(tracker.evaluate(term, members, true, 600, 100) == PartnerChange::KEEP);
  const auto links = tracker.snapshot(600);
  KJ_REQUIRE(!links.front().reachable && links.front().unchangedMs == 100);
  tracker.onReachability("node-b", false, 600, 2);
  KJ_REQUIRE(tracker.evaluate(term, members, true, 601, 100) == PartnerChange::REPLACE,
      "new epoch reset the silence interval");
}

void testPartnerStopAdoption(kj::WaitScope& wait) {
  using Notice = Connection::Notice;
  capnp::MallocMessageBuilder msg;
  const auto notice = msg.initRoot<rpc::Stopping>().asReader();
  const std::vector<Member> members{NODE_A, NODE_B, NODE_C, NODE_D, NODE_E};
  const auto old = validTerm(makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c", "node-d"}, 2), NODE_A);
  const auto next = validTerm(makeTerm(SHARD_1, 2, NODE_A, old.partners, 3, {}, 1), NODE_A);
  PartnerTracker tracker(0);
  tracker.onMembership(old, members);
  for (auto id : {"node-b", "node-c", "node-d", "node-e"}) tracker.onReachability(id, true, 0, 1);

  // B stops after dispatch but before adoption. Its notice stays dispensable
  // under the old count. The next write needs all three confirmations.
  SharedBucket bucket;
  bucket.seedTerm(old, Start::OPEN);
  std::vector<std::string> timeline;
  SwitchDrainFake drain(timeline);
  SwitchTermStoreFake store(bucket, timeline);
  store.sharedFence = &drain;
  store.holdCreateStart = true;
  PartnerView view{members, tracker.snapshot(101), false, 100, {{}, 3}};
  auto change = changePartners(store, drain, old, next, view);
  KJ_REQUIRE(!change.poll(wait) && store.heldCreateStarts.size() == 1 && store.createTermCalls == 1);
  tracker.onStoppingNotice("node-b", notice, 102, 1);
  KJ_REQUIRE(tracker.snapshot(102).front().notice == Notice::DISPENSABLE);
  SwitchTermStoreFake::releaseAll(store.heldCreateStarts);
  KJ_REQUIRE(change.wait(wait).status == Takeover::OPEN);
  tracker.onMembership(next, members);
  for (bool pending : {false, true}) {
    view.writesPending = pending;
    view.links = tracker.snapshot(103);
    const auto plan = planPartners(next, view);
    KJ_REQUIRE(view.links.front().notice == Notice::DISPENSABLE);
    KJ_REQUIRE(plan.change == (pending ? PartnerChange::REPLACE : PartnerChange::KEEP));
    if (pending) {
      const std::vector<std::string> expected{"node-c", "node-d", "node-e"};
      KJ_REQUIRE(plan.partners == expected && plan.confirmations == 3);
    }
    KJ_REQUIRE(tracker.evaluate(next, members, pending, 103, 100) == plan.change,
        "adoption ignored the recorded confirmation count", pending);
  }

  // A newly selected partner can see OPEN before the owner adopts it.
  PartnerTracker joining(0);
  const auto solo = makeTerm(SHARD_1, 1, NODE_A, {}, 0);
  const auto pair = makeTerm(SHARD_1, 2, NODE_A, {"node-b"}, 1);
  const std::vector<Member> both{NODE_A, NODE_B};
  joining.onMembership(solo, both);
  joining.onStoppingNotice("node-b", notice, 1, 1);
  KJ_REQUIRE(joining.snapshot(1).front().notice == Notice::FRESH);
  joining.onMembership(pair, both);
  KJ_REQUIRE(joining.snapshot(2).front().notice == Notice::REQUIRED);
  KJ_REQUIRE(joining.evaluate(pair, both, false, 2, 100) == PartnerChange::REPLACE);
}

void testBoundedPartnerStops(kj::WaitScope& wait) {
  const auto term = validTerm(makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c"}, 1), NODE_A);
  const std::vector<Member> members{NODE_A, NODE_B, NODE_C};
  capnp::MallocMessageBuilder msg;
  const auto notice = msg.initRoot<rpc::Stopping>().asReader();
  PartnerTracker tracker(0);
  tracker.onMembership(term, members);
  tracker.onReachability("node-b", true, 0, 1);
  tracker.onReachability("node-c", true, 0, 1);
  tracker.onStoppingNotice("node-b", notice, 1, 1);
  uint64_t now = 1;
  for (int i = 0; i < 10000; ++i) {
    tracker.onReachability("node-c", false, ++now, 1);
    tracker.onReachability("node-c", true, ++now, 1);
  }
  tracker.onReachability("node-c", false, ++now, 1);
  KJ_REQUIRE(tracker.stopHistorySize() <= term.partners.size(),
      "stop history grew with link cycles", tracker.stopHistorySize());
  KJ_REQUIRE(tracker.evaluate(term, members, false, now, 100) == PartnerChange::KEEP,
      "link cycles revived the dispensable stop");
  tracker.onStoppingNotice("node-b", notice, now, 1);
  KJ_REQUIRE(tracker.stopHistorySize() <= term.partners.size() && tracker.trackedPeerCount() == 2,
      "duplicate notice grew the history", tracker.stopHistorySize());
  KJ_REQUIRE(tracker.evaluate(term, members, true, now + 100, 100) == PartnerChange::KEEP,
      "duplicate notice waived the silence interval");
  KJ_REQUIRE(tracker.evaluate(term, members, false, now + 101, 100) == PartnerChange::KEEP);
  KJ_REQUIRE(tracker.evaluate(term, members, true, now + 101, 100) == PartnerChange::REPLACE);

  // Reverse the order with a new stop. Fail the release read before fencing
  // and retry from the same tracker without another notice or a pending write.
  now += 102;
  tracker.onReachability("node-b", true, now, 2);
  auto returned = members;
  returned[1].nodeEpoch = 2;
  tracker.onMembership(term, returned);
  tracker.onStoppingNotice("node-b", notice, ++now, 2);
  KJ_REQUIRE(tracker.evaluate(term, returned, false, now, 100) == PartnerChange::REPLACE,
      "fresh stop after C went silent did not break quorum");
  SharedBucket bucket;
  bucket.seedTerm(term, Start::OPEN);
  std::vector<std::string> timeline;
  SwitchDrainFake drain(timeline);
  SwitchTermStoreFake store(bucket, timeline);
  store.sharedFence = &drain;
  store.replyReleasedOnCallNumber = 1;
  const auto next = validTerm(makeTerm(SHARD_1, 2, NODE_A, {}, 0, "next", 1), NODE_A);
  auto attempt = [&] {
    return changePartners(store, drain, term, next, {returned, tracker.snapshot(now), false, 100});
  };
  auto first = attempt();
  KJ_REQUIRE(!first.poll(wait) && store.heldReleaseReplies.size() == 1);
  store.heldReleaseReplies.front()->reject(KJ_EXCEPTION(FAILED, "release read failed"));
  KJ_REQUIRE(throwsAny([&] { (void)first.wait(wait); }) && !drain.partnerFence(term));
  KJ_REQUIRE(tracker.evaluate(term, returned, false, ++now, 100) == PartnerChange::REPLACE,
      "failed attempt consumed the decisive stop");
  KJ_REQUIRE(attempt().wait(wait).status == Takeover::OPEN && drain.stopCalls == 1);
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
    const std::vector<Member> withB = {NODE_A, NODE_B, NODE_C};

    // Immediate evaluation long after boot -> MUST wait (KEEP), NOT replace!
    KJ_REQUIRE(tracker.evaluate(term, withB, true, LONG_AFTER_BOOT, LOSS_MS) == PartnerChange::KEEP,
        "constructing tracker long after boot must not replace before observing silence interval");
    KJ_REQUIRE(tracker.evaluate(term, withB, true, LONG_AFTER_BOOT + LOSS_MS, LOSS_MS) == PartnerChange::KEEP,
        "at exact loss boundary must still wait (strict >)");
    KJ_REQUIRE(tracker.evaluate(term, withB, true, LONG_AFTER_BOOT + LOSS_MS + 1, LOSS_MS) ==
        PartnerChange::REPLACE, "past full silence interval must trigger REPLACE");
    KJ_REQUIRE(tracker.evaluate(term, withB, false, LONG_AFTER_BOOT + LOSS_MS + 1, LOSS_MS) ==
        PartnerChange::KEEP, "without pending writes stays KEEP");

    // A partner the membership dropped is excluded at once, as in
    // planPartners(), even while its connection is still up (§6.4).
    PartnerTracker dropped(0);
    dropped.onReachability("node-b", true, 0, 1);
    const std::vector<Member> withoutB = {NODE_A, NODE_C};
    KJ_REQUIRE(dropped.evaluate(term, withB, true, 10, LOSS_MS) == PartnerChange::KEEP,
        "reachable member B must keep the term");
    KJ_REQUIRE(dropped.evaluate(term, withoutB, true, 10, LOSS_MS) == PartnerChange::REPLACE,
        "dropped partner with a live connection kept the term");
    KJ_REQUIRE(dropped.evaluate(term, withoutB, false, 10, LOSS_MS) == PartnerChange::KEEP,
        "membership drop changed an idle term");
    KJ_REQUIRE(tracker.evaluate(term, withoutB, true, LONG_AFTER_BOOT, LOSS_MS) == PartnerChange::REPLACE,
        "dropped, unseen partner waited for the silence interval");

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
    const auto termWithB = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    const std::vector<Member> mEpoch1 = {NODE_A, NODE_B, NODE_C};
    tracker.onMembership(termWithB, mEpoch1);
    tracker.onStoppingNotice("node-b", stopNotice.asReader(), tStop, /*memberEpoch=*/1);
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
      r35.onMembership(t3, m4);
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
      item25.onMembership(t3, m4);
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
      // Now if D disconnects AFTER confirmations recovered, it follows the silence rule -> KEEP while idle!
      item25.onReachability("node-d", false, afterLoss + 700, 1);
      KJ_REQUIRE(item25.evaluate(t3, m4, false, afterLoss + 700, LOSS_MS) == PartnerChange::KEEP,
          "disconnect AFTER confirmations recovered must follow silence rule while idle");
    }
    // (c) Item 25 churn scenario: C disconnects, B announces departure (decisive: only D left!),
    //     then D disconnects (0 left) and C returns (1 left) before draining starts ->
    //     A NEVER regained 2 partners, so retrying while idle MUST still return REPLACE!
    for (const bool evalBeforeChurn : {true, false}) {
      PartnerTracker churn(0);
      churn.onMembership(t3, m4);
      churn.onReachability("node-b", true, 0, 1);
      churn.onReachability("node-c", true, 0, 1);
      churn.onReachability("node-d", true, 0, 1);
      churn.onReachability("node-c", false, 100, 1);
      churn.onStoppingNotice("node-b", stopNotice.asReader(), 200, 1);  // Only D reachable (1 < 2)!
      if (evalBeforeChurn) {
        KJ_REQUIRE(churn.evaluate(t3, m4, false, 200, LOSS_MS) == PartnerChange::REPLACE);
      }
      churn.onReachability("node-d", false, 250, 1);  // 0 reachable
      churn.onReachability("node-c", true, 300, 1);   // 1 reachable (never regained 2!)
      KJ_REQUIRE(churn.evaluate(t3, m4, false, 300, LOSS_MS) == PartnerChange::REPLACE,
          "decisive stop must persist through D disconnect + C return while confirmations never recovered");
    }
    // (d) Item 31 exact scenario: B announces restart on epoch 1, disconnects for > LOSS_MS,
    //     then reports epoch 2 STILL unreachable -> uninterrupted silence MUST NOT reset,
    //     so a pending write immediately gets REPLACE (not KEEP)!
    {
      PartnerTracker item31(0);
      item31.onMembership(t1, m2);
      item31.onReachability("node-b", true, 0, 1);
      item31.onStoppingNotice("node-b", stopNotice.asReader(), 100, 1);  // Announces restart on epoch 1!
      item31.onReachability("node-b", false, 200, 1);                  // Disconnects at t=200!
      const uint64_t afterLoss = 200 + LOSS_MS + 10;
      item31.onReachability("node-b", false, afterLoss, 2);            // Epoch 2 still unreachable!
      const auto snap = item31.snapshot(afterLoss);
      KJ_REQUIRE(snap.size() == 1 && !snap[0].reachable && !snap[0].announcedStop &&
          snap[0].unchangedMs == LOSS_MS + 10,
          "epoch-2 unreachable report after announced restart must preserve uninterrupted silence duration");
      KJ_REQUIRE(item31.evaluate(t1, m2, true, afterLoss, LOSS_MS) == PartnerChange::REPLACE,
          "reporting epoch 2 still unreachable after announced restart + silence > LOSS_MS must not reset silence timer");
      KJ_REQUIRE(item31.evaluate(t1, m2, false, afterLoss, LOSS_MS) == PartnerChange::REPLACE,
          "also preserves decisive stop while idle because B never reconnected");

      // Dispensable-stop variant (directly exercises the silence path without decisiveStop):
      // B stops on epoch 1 while C & D are reachable (dispensable), then B and C both
      // disconnect at t=200; at afterLoss (> LOSS_MS), B reports epoch 2 still unreachable!
      // Without Item 31's fix, B's silence timer resets to 0, leaving only C long-silent
      // (3 - 1 = 2 >= confirmations), wrongly returning KEEP on a pending write!
      PartnerTracker item31Disp(0);
      item31Disp.onMembership(t3, m4);
      item31Disp.onReachability("node-b", true, 0, 1);
      item31Disp.onReachability("node-c", true, 0, 1);
      item31Disp.onReachability("node-d", true, 0, 1);
      item31Disp.onStoppingNotice("node-b", stopNotice.asReader(), 100, 1);  // Dispensable: C, D reachable!
      item31Disp.onReachability("node-b", false, 200, 1);                  // B disconnects at t=200!
      item31Disp.onReachability("node-c", false, 200, 1);                  // C disconnects at t=200!
      item31Disp.onReachability("node-b", false, afterLoss, 2);            // B epoch 2 still unreachable!
      KJ_REQUIRE(item31Disp.evaluate(t3, m4, false, afterLoss, LOSS_MS) == PartnerChange::KEEP,
          "dispensable stop + unannounced silence remains KEEP while idle");
      KJ_REQUIRE(item31Disp.evaluate(t3, m4, true, afterLoss, LOSS_MS) == PartnerChange::REPLACE,
          "dispensable restart stop + silence > LOSS_MS + epoch 2 still unreachable must REPLACE on pending write");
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
      std::function<bool(const TermRecord&)> reval = nullptr,
      std::function<bool(const TermRecord&)> needed = nullptr) -> PartnerSwitchGuards {
    return PartnerSwitchGuards{
      .leaseValid = [&]() { return leaseAlive; },
      .locallyReleased = [&]() { return localRel; },
      .isTermOpen = [&](Shard s, uint64_t num) -> kj::Promise<bool> {
        co_return bucket.isOpen(s, num);
      },
      .revalidateProposal = [reval = std::move(reval)](const TermRecord& next) -> kj::Promise<bool> {
        co_return reval ? reval(next) : true;
      },
      .proposalNeeded = [needed = std::move(needed)](const TermRecord& next) {
        return needed ? needed(next) : true;
      },
      .expectedMembers = {NODE_A, NODE_B, NODE_C, NODE_D, NODE_E},
      .checkPartners = [] { return true; },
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
    auto missingNeeded = makeGuards(bucket, leaseAlive, localRel);
    missingNeeded.proposalNeeded = {};
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, t6, missingNeeded).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED, "missing proposalNeeded guard must be refused");
    auto missingCheck = makeGuards(bucket, leaseAlive, localRel);
    missingCheck.checkPartners = {};
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, t6, missingCheck).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED, "missing dispatch guard must be refused");
    KJ_REQUIRE(drain.stopCalls == 0 && store.createTermCalls == 0 && !drain.partnerFence(t5));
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
  //    and C become eligible during that wait. Revalidation after the release read
  //    rejects the stale proposal naming B before the membership check.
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
    KJ_REQUIRE(revalCalls == 0, "the dispatch check ran before the post-upload release read");

    // During that release read wait, B leaves and C joins!
    liveMembers.erase("node-b");
    liveMembers.insert("node-c");

    SwitchTermStoreFake::releaseAll(store.heldReleasedReads);
    KJ_REQUIRE(p.wait(wait).status == PartnerSwitchResult::SUPERSEDED,
        "revalidation after release read must reject departed partner B");
    KJ_REQUIRE(revalCalls == 1 && store.createTermCalls == 0);
  }

  // A stale plan still names B when the bucket drops it during upload.
  // An absent snapshot cannot substitute for the membership comparison.
  for (bool empty : {true, false}) {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto old = validTerm(makeTerm(SHARD_1, 5, NODE_A, {}, 0, {}, 4), NODE_C);
    const auto next = validTerm(makeTerm(SHARD_1, 6, NODE_A, {"node-b"}, 1, {}, 5), NODE_A);
    bucket.seedTerm(old, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;
    const std::vector<Member> planned{NODE_A, NODE_B};
    auto current = planned;
    auto eligible = [&](const TermRecord& proposal) {
      PartnerView view{planned, {{"node-b", true, false, 100}}, false, 100};
      auto plan = planPartners(old, view, drain.partnerFence(old));
      return plan.partners == proposal.partners && plan.confirmations == proposal.confirmations;
    };
    auto guards = makeGuards(bucket, leaseAlive, localRel, eligible, eligible);
    guards.checkPartners = [&] { return eligible(next); };
    guards.expectedMembers = empty ? std::vector<Member>{} : planned;
    unsigned reads = 0;
    store.readMembership = [&](std::span<const Member> expected) -> kj::Promise<bool> {
      ++reads;
      co_return std::ranges::equal(expected, current);
    };
    drain.holdUpload = true;
    auto task = switchPartnersWithoutRelease(store, drain, old, next, guards);
    if (!task.poll(wait)) {
      KJ_REQUIRE(!drain.heldUploads.empty());
      current.pop_back();
      KJ_REQUIRE(eligible(next), "connection and plan must still agree");
      drain.releaseUploads();
    }
    KJ_REQUIRE(task.wait(wait).status == PartnerSwitchResult::SUPERSEDED && store.createTermCalls == 0 &&
        store.createStartCalls == 0, "sent without a matching complete membership", empty);
    if (empty) {
      KJ_REQUIRE(!drain.stopCalls, "missing snapshot started a fresh drain");
    } else {
      KJ_REQUIRE(reads == 1 && drain.partnerFence(old) && !drain.canConfirmWrite(old));
    }
  }

  // Hold the last membership read at immediate dispatch or on requeue.
  enum class DuringRead { DISCONNECT, RECONNECT, EXPIRE, EXPIRE_IN_PLAN, EPOCH, FAILED, STEP_DOWN, FENCE, COUNT };
  for (bool requeue : {false, true}) {
    for (auto event : {DuringRead::DISCONNECT, DuringRead::RECONNECT, DuringRead::EXPIRE,
             DuringRead::EXPIRE_IN_PLAN, DuringRead::EPOCH, DuringRead::FAILED,
             DuringRead::STEP_DOWN, DuringRead::FENCE, DuringRead::COUNT}) {
      SharedBucket bucket;
      std::vector<std::string> timeline;
      const auto old = validTerm(makeTerm(SHARD_1, 5, NODE_A, {}, 0, {}, 4), NODE_C);
      const bool count = event == DuringRead::COUNT;
      std::vector<std::string> partners{"node-b"};
      if (count) partners.push_back("node-c");
      const auto next = validTerm(makeTerm(SHARD_1, 6, NODE_A, partners, 1, {}, 5), NODE_A);
      bucket.seedTerm(old, Start::OPEN);
      SwitchDrainFake drain(timeline);
      SwitchTermStoreFake store(bucket, timeline);
      store.sharedFence = &drain;
      std::vector<Member> members{NODE_A, NODE_B};
      if (count) members.push_back(NODE_C);
      auto current = members;
      uint32_t confirmations = 1;
      PartnerTracker tracker(0);
      tracker.onReachability("node-b", true, 0, 1);
      if (count) tracker.onReachability("node-c", true, 0, 1);
      uint64_t now = 100;
      auto eligible = [&](const TermRecord& proposal) {
        PartnerView view{members, tracker.snapshot(now), false, 100};
        if (count) view.policy.confirmations = confirmations;
        auto plan = planPartners(old, view, drain.partnerFence(old));
        return plan.partners == proposal.partners && plan.confirmations == proposal.confirmations;
      };
      bool leaseAlive = true, localRel = false;
      auto guards = makeGuards(bucket, leaseAlive, localRel, eligible, eligible);
      guards.expectedMembers = members;
      bool expireDuringPlan = false;
      guards.checkPartners = [&] {
        bool same = eligible(next);
        if (expireDuringPlan) leaseAlive = false;
        return same;
      };
      auto read = kj::newPromiseAndFulfiller<void>();
      unsigned reads = 0;
      store.requeueCreate = requeue;
      store.readMembership = [&](std::span<const Member> expected) -> kj::Promise<bool> {
        if (++reads == (requeue ? 2u : 1u)) {
          co_await kj::mv(read.promise);
          KJ_REQUIRE(event != DuringRead::FAILED, "injected uncertain membership");
        }
        co_return std::ranges::equal(expected, current);
      };

      auto attempt = switchPartnersWithoutRelease(store, drain, old, next, guards);
      KJ_REQUIRE(!attempt.poll(wait) && read.fulfiller->isWaiting() && eligible(next));
      switch (event) {
        case DuringRead::EXPIRE: leaseAlive = false; break;
        case DuringRead::EXPIRE_IN_PLAN: expireDuringPlan = true; break;
        case DuringRead::EPOCH: ++current[1].nodeEpoch; break;
        case DuringRead::FAILED: break;
        case DuringRead::STEP_DOWN: localRel = true; break;
        case DuringRead::FENCE: drain.stopConfirming(next); break;
        case DuringRead::COUNT: confirmations = 2; break;
        case DuringRead::DISCONNECT:
        case DuringRead::RECONNECT:
          tracker.onReachability("node-b", false, ++now, 1);
          if (event == DuringRead::RECONNECT) tracker.onReachability("node-b", true, ++now, 1);
          break;
      }
      read.fulfiller->fulfill();
      if (event == DuringRead::FAILED) {
        KJ_REQUIRE(throwsAny([&] { attempt.wait(wait); }), "uncertain membership was ignored");
      } else {
        KJ_REQUIRE(attempt.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
      }
      KJ_REQUIRE(store.createTermCalls == 0 && store.createStartCalls == 0 && bucket.latestOf(SHARD_1) == old,
          "sent a stale partner proposal after membership read", requeue, static_cast<int>(event));
      KJ_REQUIRE(drain.partnerFence(old).has_value() && !drain.canConfirmWrite(old) && !bucket.isReleased(SHARD_1, 5),
          "stale proposal must keep the old term fenced for replanning");
      if (event != DuringRead::DISCONNECT && event != DuringRead::RECONNECT) continue;

      // Resume the same drain after a full stable interval. Losing B once
      // the create has gone out cannot change the winner, even on retry.
      if (event == DuringRead::DISCONNECT) tracker.onReachability("node-b", true, ++now, 1);
      now += 100;
      guards.proposalNeeded = [](const TermRecord&) { return false; };  // Already fenced.
      store.onAfterCreateTerm = [&] { tracker.onReachability("node-b", false, ++now, 1); };
      KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, old, next, guards).wait(wait).status ==
          PartnerSwitchResult::OPEN, "post-dispatch disconnect invalidated the winner");
      KJ_REQUIRE(!eligible(next) && bucket.latestOf(SHARD_1) == next);
      KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, old, next, guards).wait(wait).status ==
          PartnerSwitchResult::OPEN, "exact retry must not revalidate dispatched partners");
      KJ_REQUIRE(drain.stopCalls == 1 && store.createTermCalls == 1 && !bucket.isReleased(SHARD_1, 5));
    }
  }

  // Drop B between dispatch and acceptance. A lost reply must be
  // reconciled against the winning bytes even without a new plan check.
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto old = validTerm(makeTerm(SHARD_1, 5, NODE_A, {}, 0, {}, 4), NODE_C);
    const auto next = validTerm(makeTerm(SHARD_1, 6, NODE_A, {"node-b"}, 1, {}, 5), NODE_A);
    bucket.seedTerm(old, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false, connected = true;
    auto guards = makeGuards(bucket, leaseAlive, localRel);
    guards.expectedMembers = {NODE_A, NODE_B};
    guards.checkPartners = [&] { return connected; };
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.beforeAcceptance = [&] { return kj::mv(gate.promise); };
    store.onAfterCreateTerm = [] { KJ_FAIL_REQUIRE("lost create reply"); };
    auto attempt = switchPartnersWithoutRelease(store, drain, old, next, guards);
    KJ_REQUIRE(!attempt.poll(wait) && store.createTermCalls == 1 && bucket.latestOf(SHARD_1) == old);
    connected = false;
    gate.fulfiller->fulfill();
    KJ_REQUIRE(throwsAny([&] { attempt.wait(wait); }) && bucket.latestOf(SHARD_1) == next);
    guards.checkPartners = {};
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, old, next, guards).wait(wait).status ==
        PartnerSwitchResult::OPEN && store.createTermCalls == 1 && bucket.isOpen(SHARD_1, 6),
        "exact winner required a fresh dispatch guard");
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

  // A switch that stops confirming and then fails leaves the decision
  // behind: a later partner change on this term resumes the drain instead
  // of finding a stopped term without a fence.
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b", "node-c"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    bucket.seedTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;
    int checks = 0;
    auto refuseAtDispatch = [&](const TermRecord&) { ++checks; return false; };
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, t6,
        makeGuards(bucket, leaseAlive, localRel, refuseAtDispatch)).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED && checks == 1);
    KJ_REQUIRE(drain.partnerFence(t5) == PartnerFence{{"node-b"}} && !drain.canConfirmWrite(t5) &&
        store.createTermCalls == 0, "stopped the old term without recording the partner fence");
    // The retry keeps the recorded decision and opens the next term.
    const auto res = switchPartnersWithoutRelease(store, drain, t5, t6,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::OPEN && drain.stopCalls == 1 &&
        drain.partnerFence(t5) == PartnerFence{{"node-b"}}, "retry replaced the partner fence");
  }

  // Sole partner B silent past the interval with one pending write. The
  // first release read of the old term is the last wait before the fence.
  // The bucket confirms that write while the read is held, or after the
  // reply the switch awaits has resolved with the write still pending and
  // before the switch resumes. The pending write is
  // sampled after that wait, so B is neither recorded as vacated nor
  // fenced (§6.4). Coverage queued behind the reply comes after a sample
  // and fence that have no wait between them and the reply, so B is
  // fenced and the switch completes.
  enum class Coverage { DURING_READ, AFTER_REPLY, BEHIND_SWITCH };
  for (const auto coverage : {Coverage::DURING_READ, Coverage::AFTER_REPLY, Coverage::BEHIND_SWITCH}) {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = validTerm(makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, {}, 4), NODE_C);
    const auto t6 = validTerm(makeTerm(SHARD_1, 6, NODE_A, {}, 0, {}, 5), NODE_A);
    bucket.seedTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    store.replyReleasedOnCallNumber = 1;
    bool leaseAlive = true, localRel = false, writePending = true;
    int samples = 0;
    auto p = switchPartnersWithoutRelease(store, drain, t5, t6, makeGuards(bucket, leaseAlive, localRel,
        nullptr, [&](const TermRecord&) { ++samples; return writePending; }));
    KJ_REQUIRE(!p.poll(wait) && store.heldReleaseReplies.size() == 1 && samples == 0,
        "first release read was not held");
    auto reply = kj::mv(store.heldReleaseReplies.front());
    store.heldReleaseReplies.pop_front();
    if (coverage == Coverage::DURING_READ) writePending = false;
    reply->fulfill(std::optional<Release>{});
    if (coverage == Coverage::AFTER_REPLY) writePending = false;
    // Queued after the reply: the switch resumes ahead of it, and a wait
    // in the switch would let it run first.
    bool fencedBeforeCoverage = false;
    auto behind = (coverage == Coverage::BEHIND_SWITCH ? kj::evalLater([&] {
      fencedBeforeCoverage = drain.partnerFence(t5).has_value();
      writePending = false;
    }) : kj::Promise<void>(kj::READY_NOW)).eagerlyEvaluate(nullptr);
    const auto res = p.wait(wait);
    behind.wait(wait);
    KJ_REQUIRE(samples == 1, "pending writes were not sampled once", static_cast<int>(coverage));
    if (coverage == Coverage::BEHIND_SWITCH) {
      KJ_REQUIRE(res.status == PartnerSwitchResult::OPEN && fencedBeforeCoverage &&
          drain.partnerFence(t5) == PartnerFence{{"node-b"}} && drain.stopCalls == 1 &&
          store.createTermCalls == 1, "the check before the fence waited after the last read");
    } else {
      KJ_REQUIRE(res.status == PartnerSwitchResult::SUPERSEDED && !drain.partnerFence(t5) &&
          drain.stopCalls == 0 && drain.uploadCalls == 0 && drain.canConfirmWrite(t5) &&
          store.createTermCalls == 0, "coverage before the fence still fenced B", static_cast<int>(coverage));
    }
  }

  // Departure IO without shared drain state refuses a switch before it
  // stops confirming: the decision would otherwise be lost.
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = validTerm(makeTerm(SHARD_1, 5, NODE_A, {"node-b", "node-c"}, 1, {}, 4), NODE_D);
    const auto t6 = validTerm(makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, {}, 5), NODE_A);
    bucket.seedTerm(t5, Start::OPEN);
    PartialHooksLeavingIO io;
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;
    auto error = kj::runCatchingExceptions([&] {
      (void)switchPartnersWithoutRelease(store, io, t5, t6, makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    });
    KJ_IF_SOME(e, error) {
      KJ_REQUIRE(std::string_view(e.getDescription().cStr()).find("partner drains must be implemented") !=
          std::string_view::npos, "the refusal did not come from the inherited drain hook", e);
    } else {
      KJ_FAIL_REQUIRE("inherited hooks did not refuse the switch");
    }
    KJ_REQUIRE(io.stopCalls == 0 && io.uploadCalls == 0 && !io.partnerFence(t5) &&
        store.createTermCalls == 0, "inherited hooks stopped confirming without keeping the decision");
  }

  // A switch whose upload fails hands its drain to changePartners(). Both
  // share the fence: the retry keeps the decision, does not stop again and
  // opens the next term.
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    auto t1 = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c"}, 1, std::string(32, '1'));
    auto t2 = makeTerm(SHARD_1, 2, NODE_A, {"node-c"}, 1, std::string(32, '2'), 1);
    t2.previousOwner = NODE_A;
    bucket.seedTerm(t1, Start::OPEN);
    SwitchDrainFake drain(timeline, &bucket);
    SwitchTermStoreFake store(bucket, timeline);
    store.sharedFence = &drain;
    drain.failNextUpload = true;
    bool leaseAlive = true, localRel = false;
    auto error = kj::runCatchingExceptions([&] {
      (void)switchPartnersWithoutRelease(store, drain, t1, t2, makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    });
    KJ_REQUIRE(error != kj::none && drain.stopCalls == 1 && store.fenced(t1) &&
        drain.partnerFence(t1) == PartnerFence{{"node-b"}} && store.createTermCalls == 0,
        "failed switch did not leave its decision");
    // B is gone from the membership; C alone remains.
    PartnerView view{{NODE_A, NODE_C}, {}, false, 100};
    auto res = changePartners(store, drain, t1, t2, view).wait(wait);
    KJ_REQUIRE(res.status == Takeover::OPEN && drain.stopCalls == 1 && drain.uploadCalls == 2 &&
        drain.partnerFence(t1) == PartnerFence{{"node-b"}} && bucket.isOpen(SHARD_1, 2) &&
        bucket.latestOf(SHARD_1) == t2, "changePartners did not resume the switch's drain");
  }
}

// Item 21: Restored regression cases — temporary maintenance (reusable ID),
// lost release reply, partner upload failure, and post-OPEN deletion / replacement!
void testMaintenanceLostReleasePartnerFailureAndPostOpenCases(kj::WaitScope& wait) {
  // 1. Item 21: Temporary maintenance excludes ownership ONLY in the draining process
  //    (NOT persisted durably on disk), releases owned shard, notifies owners, NEVER retires
  //    node ID, and restarting A on the SAME disk acquires & confirms a new term through A!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1, "nonce-1");
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {t1};
    diskA.ownedLogs[{NS_A, 1, 1}] = {"maint-write"};
    std::vector<std::string> timeline;
    {
      FakeNodeProcess procA(bucket, diskA, timeline);
      StopPlan plan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {t1}, {NODE_B}};
      leave(procA, plan).wait(wait);

      KJ_REQUIRE(bucket.uploadedCommits.contains("maint-write"));
      KJ_REQUIRE(bucket.isReleased(SHARD_1, 1));
      KJ_REQUIRE(procA.notifiedLeaving.size() == 1 && procA.notifiedLeaving[0] == "node-b");
      KJ_REQUIRE(bucket.retiredNodes.empty(), "maintenance must leave node ID reusable");
      // While the draining incarnation is still alive, new ownership is excluded:
      const auto blockedInDraining = makeTerm(SHARD_2, 1, NODE_A, {}, 0, "nonce-blocked");
      KJ_REQUIRE(!procA.tryAcquireNewSoleShard(blockedInDraining));
      KJ_REQUIRE(!diskA.permanentOwnershipExcluded,
          "temporary maintenance must NOT persist permanent ownership exclusion on disk");
    }

    // Restart A on the SAME diskA with epoch 2: acquisition AND confirmation MUST succeed through A!
    diskA.identity = Member{"node-a", 2};
    diskA.ownedTerms.clear();
    {
      FakeNodeProcess restartedA(bucket, diskA, timeline);
      KJ_REQUIRE(!restartedA.ownershipExcludedDurably());
      const auto t2 = makeTerm(SHARD_1, 2, Member{"node-a", 2}, {}, 0, "nonce-2", 1);
      KJ_REQUIRE(restartedA.tryAcquireNewSoleShard(t2),
          "restarted node after temporary maintenance must be able to acquire a new term");
      KJ_REQUIRE(restartedA.writeDatabaseCut(SHARD_1, "obj-reused", 0, 2));
      KJ_REQUIRE(restartedA.tryConfirmLocalWrite(t2, "post-maint-write"),
          "restarted node after temporary maintenance must be able to confirm writes");
      KJ_REQUIRE(bucket.isOpen(SHARD_1, 2));
    }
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
    const auto partnerTermFail = makeTerm(SHARD_2, 1, NODE_B, {"node-a"}, 1, "nonce-partner-fail");
    diskA.flushedPartnerRecords.push_back(PartnerRecord{partnerTermFail, "obj-pf", 0, "partner-rec-fail", false});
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
      .proposalNeeded = [](const TermRecord&) { return true; },
      .expectedMembers = {NODE_A, NODE_C},
      .checkPartners = [] { return true; },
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
      .proposalNeeded = [](const TermRecord&) { return true; },
      .expectedMembers = {NODE_A},
      .checkPartners = [] { return true; },
    };

    // Start A's switch: reads latest==1 and pauses inside uploadAll(1)!
    auto pA = switchPartnersWithoutRelease(storeA, drainA, t1, t2OfA, guards);
    KJ_REQUIRE(!pA.poll(wait) && drainA.heldUploads.size() == 1);

    // B wins conditional storeB.createTerm(2) while A is mid-upload!
    KJ_REQUIRE(storeB.createTerm(t2OfB, std::span<const Member>{}, {}).wait(wait) ==
        TermStore::Creation::MATCH, "B wins conditional createTerm(2)");

    // Release A's upload -> A genuinely dispatches competing storeA.createTerm(2) and LOSES!
    drainA.releaseUploads();
    KJ_REQUIRE(pA.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(storeA.createTermCalls == 1, "A must actually attempt competing createTerm(2)");
    KJ_REQUIRE(!bucket.isOpen(SHARD_1, 2));

    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.release(SHARD_1, 1).wait(wait).has_value());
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
      .proposalNeeded = [](const TermRecord&) { return true; },
      .expectedMembers = {NODE_A},
      .checkPartners = [] { return true; },
    };

    auto pA = switchPartnersWithoutRelease(storeA, drainA, t1, t2OfA, guards);
    KJ_REQUIRE(!pA.poll(wait));
    KJ_REQUIRE(storeA.createTermCalls == 1 && storeA.heldCreateStarts.size() == 1);

    // §6.3 step 1 FIRST (createTerm 3), THEN step 2 (createStart 2 VOID)!
    KJ_REQUIRE(storeB.createTerm(t3OfB, std::span<const Member>{}, {}).wait(wait) ==
        TermStore::Creation::MATCH);
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::VOID).wait(wait) == Start::VOID);

    SwitchTermStoreFake::releaseAll(storeA.heldCreateStarts);
    KJ_REQUIRE(pA.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(bucket.isVoid(SHARD_1, 2) && !bucket.isOpen(SHARD_1, 2));

    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.release(SHARD_1, 1).wait(wait).has_value());
    KJ_REQUIRE(storeB.createStart(SHARD_1, 3, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 3) && bucket.uploadedCommits.contains("sole-write-race-2"));
  }

  // Race 3a (Item 28: REAL write AFTER A obtains OPEN on term 2, then superseded by B!):
  // A switches cleanly from term 1 to sole-holder term 2 -> returns PartnerSwitchResult::OPEN!
  // ONLY AFTER term 2 is OPEN (and cut is answered), A confirms "sole-write-after-open-t2".
  // Then A pauses/crashes and B supersedes term 2 (§6.3 step 1 createTerm 3, step 2 VOID -> OPEN),
  // A recovers term 2 via recoverSoleHolder(t2) (uploads & releases T2), and B opens term 3!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1-r3a");
    const auto t2OfA = makeTerm(SHARD_1, 2, NODE_A, {}, 0, "nonce-a2-r3a", 1);
    const auto t3OfB = makeTerm(SHARD_1, 3, NODE_B, {"node-c"}, 1, "nonce-b3-r3a", 2);
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);
    SwitchDrainFake drainA(timeline, &bucket);
    SwitchTermStoreFake storeA(bucket, timeline);
    SwitchTermStoreFake storeB(bucket, timeline);
    bool leaseAlive = true, localRel = false;
    PartnerSwitchGuards guards{
      .leaseValid = [&]() { return leaseAlive; },
      .locallyReleased = [&]() { return localRel; },
      .isTermOpen = [&](Shard s, uint64_t n) -> kj::Promise<bool> { co_return bucket.isOpen(s, n); },
      .revalidateProposal = [](const TermRecord&) -> kj::Promise<bool> { co_return true; },
      .proposalNeeded = [](const TermRecord&) { return true; },
      .expectedMembers = {NODE_A},
      .checkPartners = [] { return true; },
    };

    // Term 2 does NOT exist yet; A legitimately switches and obtains PartnerSwitchResult::OPEN!
    KJ_REQUIRE(!bucket.isOpen(SHARD_1, 2));
    KJ_REQUIRE(switchPartnersWithoutRelease(storeA, drainA, t1, t2OfA, guards).wait(wait).status ==
        PartnerSwitchResult::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 2));
    // Now that term 2 is genuinely OPEN, A answers cut and confirms a real sole-holder write!
    KJ_REQUIRE(procA.writeDatabaseCut(SHARD_1, "obj-r3a", 0, 2));
    KJ_REQUIRE(procA.canServeDatabase(SHARD_1, "obj-r3a", 0, 2));
    KJ_REQUIRE(procA.tryConfirmLocalWrite(t2OfA, "sole-write-after-open-t2"));

    // B supersedes term 2 in §6.3 order: createTerm(3) FIRST, then createStart(2, VOID) -> sees OPEN!
    KJ_REQUIRE(storeB.createTerm(t3OfB, std::span<const Member>{}, {}).wait(wait) ==
        TermStore::Creation::MATCH);
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::VOID).wait(wait) == Start::OPEN);

    // B recovers term 2 (A uploads "sole-write-after-open-t2" and releases term 2) -> B opens term 3!
    KJ_REQUIRE(recoverSoleHolder(procA, t2OfA).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.release(SHARD_1, 2).wait(wait).has_value());
    KJ_REQUIRE(storeB.createStart(SHARD_1, 3, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 3) && bucket.uploadedCommits.contains("sole-write-after-open-t2"));
  }

  // Race 3b (§6.3 order, in-flight createStart(2, OPEN) beats VOID with ZERO pre-seeded term-2 writes!):
  // A wins createTerm(2) and pauses inside createStart(2, OPEN);
  // B creates term 3 FIRST (§6.3 step 1);
  // A's createStart(2, OPEN) resumes FIRST and writes Start::OPEN (then post-OPEN latest() sees T3 -> SUPERSEDED);
  // B attempts createStart(2, VOID) (§6.3 step 2) -> gets Start::OPEN -> B recovers empty term 2 -> opens term 3!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1");
    const auto t2OfA = makeTerm(SHARD_1, 2, NODE_A, {}, 0, "nonce-a2", 1);
    const auto t3OfB = makeTerm(SHARD_1, 3, NODE_B, {"node-c"}, 1, "nonce-b3", 2);
    bucket.seedTerm(t1, Start::OPEN);
    DurableNodeDisk diskA{NODE_A};  // NO pre-seeded term-2 writes before OPEN!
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
      .proposalNeeded = [](const TermRecord&) { return true; },
      .expectedMembers = {NODE_A},
      .checkPartners = [] { return true; },
    };

    auto pA = switchPartnersWithoutRelease(storeA, drainA, t1, t2OfA, guards);
    KJ_REQUIRE(!pA.poll(wait) && storeA.heldCreateStarts.size() == 1);

    // §6.3 step 1: B creates term 3 FIRST!
    KJ_REQUIRE(storeB.createTerm(t3OfB, std::span<const Member>{}, {}).wait(wait) ==
        TermStore::Creation::MATCH);

    // A's createStart(2, OPEN) lands FIRST (wins Start::OPEN in bucket!), then sees T3 -> SUPERSEDED!
    SwitchTermStoreFake::releaseAll(storeA.heldCreateStarts);
    KJ_REQUIRE(pA.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 2));

    // §6.3 step 2: B attempts createStart(2, VOID) -> sees Start::OPEN -> recovers empty term 2 -> opens term 3!
    KJ_REQUIRE(storeB.createStart(SHARD_1, 2, Start::VOID).wait(wait) == Start::OPEN);
    KJ_REQUIRE(recoverSoleHolder(procA, t2OfA).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(storeB.release(SHARD_1, 2).wait(wait).has_value());
    KJ_REQUIRE(storeB.createStart(SHARD_1, 3, Start::OPEN).wait(wait) == Start::OPEN);
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 3) && bucket.uploadedCommits.empty());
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
  coworkerd::data::testDepartureDrainStartsBeforeNoticeReply(wait);
  coworkerd::data::testPartnerStopOrder();
  coworkerd::data::testPartnerStopRetry(wait);
  coworkerd::data::testPartnerEpochSilence();
  coworkerd::data::testPartnerStopAdoption(wait);
  coworkerd::data::testBoundedPartnerStops(wait);
  coworkerd::data::testPartnerTrackerSilenceEpochReadmissionCapAndRuling35();
  coworkerd::data::testSwitchPartnersWithoutReleaseGuardsRetriesBoundariesAndStall(wait);
  coworkerd::data::testMaintenanceLostReleasePartnerFailureAndPostOpenCases(wait);
  coworkerd::data::testExhaustiveLifecycleInterleavingsDFS(wait);
  return 0;
}
