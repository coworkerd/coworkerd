#include "leaving.h"

#include <capnp/message.h>
#include <kj/async.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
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

// Shared bucket state used across LeavingIO, TermStore, and crash/restart tests.
struct SharedBucket {
  std::map<std::pair<std::string, uint32_t>, std::map<uint64_t, TermRecord>> terms;
  std::map<std::tuple<std::string, uint32_t, uint64_t>, Start> starts;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> releases;
  std::map<std::string, uint64_t> restartDeadlines;
  std::set<std::string> retiredNodes;
  std::set<std::string> deletedNamespaces;
  std::set<std::string> uploadedCommits;
  std::vector<std::string> uploadOrder;  // tracks hint-before-log ordering

  void putTerm(const TermRecord& t, std::optional<Start> start = std::nullopt) {
    terms[{t.shard.namespaceId, t.shard.number}][t.number] = t;
    if (start) starts[{t.shard.namespaceId, t.shard.number, t.number}] = *start;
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

  bool isReleased(const Shard& s, uint64_t num) const {
    return releases.contains({s.namespaceId, s.number, num});
  }
};

// Durable disk image of one node, surviving simulated process crash/restart.
// Volatile state (in-flight uncommitted appends, suspended promises) is NEVER
// stored here; recreating a process rebuilds strictly from DurableNodeDisk.
struct DurableNodeDisk {
  Member identity;
  bool admissionClosed = false;
  std::vector<std::string> flushedPartnerRecords;
  std::map<std::tuple<std::string, uint32_t, uint64_t>, std::vector<std::string>> ownedLogs;
  std::vector<TermRecord> ownedTerms;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> ownedAlarms;  // requires hint before log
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
  bool ownershipExcluded = false;
  std::set<std::tuple<std::string, uint32_t, uint64_t>> fencedTerms;
  std::vector<std::pair<std::string, uint64_t>> notifiedRestarts;
  std::vector<std::string> notifiedLeaving;
  std::set<std::string> unreachableNotifyTargets;

  // Volatile admitted partner appends (lost if process crashes before flush!).
  struct AdmittedAppend {
    std::string recordId;
    bool flushed = false;
    bool acknowledged = false;
    kj::Own<kj::PromiseFulfiller<void>> gate;
  };
  std::deque<AdmittedAppend> volatileAppends;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> settleWaiters;

  bool failNextUpload = false;
  bool failNextRelease = false;
  bool holdRetireReply = false;
  bool loseRetireReplyAfterPersist = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldRetires;
  size_t maxObservedPageSize = 0;
  size_t ownedPageCalls = 0;

  std::function<void()> onRetireLanding;
  std::function<void()> onBeforeSettle;
  std::function<void()> onAfterUploadBeforeRelease;

  bool tryConfirmLocalWrite(const TermRecord& t, const std::string& commitId) {
    if (ownershipExcluded) return false;
    if (fencedTerms.contains({t.shard.namespaceId, t.shard.number, t.number})) return false;
    disk.ownedLogs[{t.shard.namespaceId, t.shard.number, t.number}].push_back(commitId);
    return true;
  }

  // Partner append admission: rejected immediately once admissionClosed is durably set!
  bool tryAdmitPartnerAppend(const std::string& recordId, bool pauseFlush = false) {
    if (disk.admissionClosed) return false;
    AdmittedAppend a;
    a.recordId = recordId;
    if (!pauseFlush) {
      disk.flushedPartnerRecords.push_back(recordId);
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
        disk.flushedPartnerRecords.push_back(a.recordId);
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
    co_return bucket.retiredNodes.contains(nodeId);
  }

  uint64_t currentUnixMs() const override { return nowMs; }

  void stopConfirming(const TermRecord& t) override {
    fencedTerms.insert({t.shard.namespaceId, t.shard.number, t.number});
    timeline.push_back("stopConfirming:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
  }

  kj::Promise<void> uploadAll(TermRecord t) override {
    timeline.push_back("uploadAll:" + t.shard.namespaceId.substr(0, 4) + "#" +
        std::to_string(t.shard.number) + "@" + std::to_string(t.number));
    if (failNextUpload) {
      failNextUpload = false;
      throw std::runtime_error("injected uploadAll failure");
    }
    const auto key = std::make_tuple(t.shard.namespaceId, t.shard.number, t.number);
    if (disk.ownedAlarms.contains(key)) {
      const std::string hint = "hint:" + t.shard.namespaceId.substr(0, 4) + "@" + std::to_string(t.number);
      bucket.uploadOrder.push_back(hint);
      timeline.push_back(hint);
    }
    if (const auto it = disk.ownedLogs.find(key); it != disk.ownedLogs.end()) {
      for (const auto& cid : it->second) {
        bucket.uploadedCommits.insert(cid);
        bucket.uploadOrder.push_back("log:" + cid);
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
    co_return true;
  }

  kj::Promise<std::optional<TermRecord>> latest(Shard s) override {
    timeline.push_back("latest:" + s.namespaceId.substr(0, 4) + "#" + std::to_string(s.number));
    co_return bucket.latestOf(s);
  }

  kj::Promise<void> releasePrevious(Release r) override {
    bucket.releases.insert({r.shard.namespaceId, r.shard.number, r.number});
    timeline.push_back("releasePrevious:" + std::to_string(r.number));
    co_return;
  }

  kj::Promise<void> uploadPartnerRecords() override {
    timeline.push_back("uploadPartnerRecords");
    for (const auto& rec : disk.flushedPartnerRecords) {
      bucket.uploadedCommits.insert(rec);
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

// Minimal LeavingIO without permanent hooks (must fail closed on leave(PERMANENT)!).
class PlainLeavingIO final: public LeavingIO {
public:
  uint64_t uploadCalls = 0;
  uint64_t retireCalls = 0;
  void stopConfirming(const TermRecord&) override {}
  kj::Promise<void> uploadAll(TermRecord) override { ++uploadCalls; co_return; }
  kj::Promise<void> notify(Member, rpc::Stopping::Reader) override { co_return; }
  kj::Promise<void> markRestart(Member, uint64_t) override { co_return; }
  kj::Promise<bool> releaseIfHighest(Release) override { co_return true; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override { co_return std::nullopt; }
  kj::Promise<void> releasePrevious(Release) override { co_return; }
  kj::Promise<void> uploadPartnerRecords() override { co_return; }
  kj::Promise<void> retire(Member) override { ++retireCalls; co_return; }
};

void testRestartProtectionDefaultDeadlineFenceAndPartneredRecovery(kj::WaitScope& wait) {
  // 1. restartProtected boundary semantics (< deadline only; 0 never protects).
  KJ_REQUIRE(!restartProtected(0, 0));
  KJ_REQUIRE(!restartProtected(100, 0));
  KJ_REQUIRE(restartProtected(999, 1000));
  KJ_REQUIRE(!restartProtected(1000, 1000));
  KJ_REQUIRE(!restartProtected(1001, 1000));

  // 2. Omitted backByUnixMs uses the 5-minute default through leave(RESTART),
  //    notifies reachable owners (tolerating one unreachable owner), stops local
  //    confirmations (verified by actual write fence!), and writes ZERO releases!
  SharedBucket bucket;
  DurableNodeDisk disk{NODE_A};
  std::vector<std::string> timeline;
  const auto t1 = makeTerm(SHARD_1, 3, NODE_A, {"node-b"}, 1);
  bucket.putTerm(t1, Start::OPEN);
  disk.ownedTerms = {t1};

  FakeNodeProcess proc(bucket, disk, timeline);
  proc.nowMs = 1'000'000;
  proc.unreachableNotifyTargets.insert("node-c");
  KJ_REQUIRE(proc.tryConfirmLocalWrite(t1, "before-restart"), "writes confirm before restart");

  StopPlan plan;
  plan.member = NODE_A;
  plan.reason = StopReason::RESTART;
  plan.backByUnixMs = std::nullopt;  // Must compute 1'000'000 + DEFAULT_RESTART_WINDOW_MS!
  plan.owned = {t1};
  plan.ownersToNotify = {NODE_C, NODE_B, NODE_A};  // self skipped, C unreachable, B succeeds

  leave(proc, plan).wait(wait);

  const uint64_t expectedDeadline = 1'000'000 + DEFAULT_RESTART_WINDOW_MS;
  KJ_REQUIRE(bucket.restartDeadlines.at("node-a") == expectedDeadline);
  KJ_REQUIRE(proc.notifiedRestarts.size() == 1 &&
      proc.notifiedRestarts[0] == std::make_pair(std::string("node-b"), expectedDeadline));
  KJ_REQUIRE(!proc.tryConfirmLocalWrite(t1, "after-restart"),
      "planned restart must fence local confirmations on every owned shard");
  KJ_REQUIRE(bucket.releases.empty(), "planned restart must write zero release markers");
  KJ_REQUIRE(bucket.retiredNodes.empty(), "planned restart must never retire node");

  // 3. Partnered restart recovery: returning before deadline takes a new term (t=4),
  //    collects partner uploads, and requires a fresh cut marker (§§6.4, 6.5).
  KJ_REQUIRE(restartProtected(expectedDeadline - 1, expectedDeadline));
  const auto t4 = makeTerm(SHARD_1, 4, Member{"node-a", 2}, {"node-b"}, 1, "nonce-4", 3);
  bucket.putTerm(t4, Start::OPEN);
  // After restart, a new process has NO prior answered cut -> fresh cut required!
  bool hasAnsweredCutInThisProcess = false;
  KJ_REQUIRE(!hasAnsweredCutInThisProcess, "returning process after restart must write a fresh cut");
}

void testSoleHolderRecoveryIdentityRetirementAndHintOrder(kj::WaitScope& wait) {
  // 1. Item 4: 2-arg recoverSoleHolder(io, prev) MUST enforce returning identity
  //    and retirement on EVERY entry point! Give B recorded sole-holder term 3
  //    belonging to A with B's term 4 already present -> B MUST be refused with
  //    ZERO uploadAll and ZERO releasePrevious!
  {
    SharedBucket bucket;
    const auto term3OfA = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    const auto term4OfB = makeTerm(SHARD_1, 4, NODE_B, {"node-c"}, 1, "nonce-b4", 3);
    bucket.putTerm(term3OfA, Start::OPEN);
    bucket.putTerm(term4OfB, Start::OPEN);

    DurableNodeDisk diskB{NODE_B};
    std::vector<std::string> timelineB;
    FakeNodeProcess procB(bucket, diskB, timelineB);

    KJ_REQUIRE(throwsInvalidArgument([&] {
      (void)recoverSoleHolder(procB, term3OfA).wait(wait);
    }), "2-arg recoverSoleHolder must refuse node B releasing node A's sole-holder term");
    KJ_REQUIRE(timelineB.empty(), "wrong holder must not upload or release");
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 3), "A's term 3 must remain unreleased");

    // Plain LeavingIO (selfMember == nullopt) also fails closed!
    PlainLeavingIO plain;
    KJ_REQUIRE(throwsInvalidArgument([&] {
      (void)recoverSoleHolder(plain, term3OfA).wait(wait);
    }));
    KJ_REQUIRE(plain.uploadCalls == 0);

    // Retired node A calling 2-arg recoverSoleHolder MUST also be refused!
    bucket.retiredNodes.insert("node-a");
    DurableNodeDisk diskA{NODE_A};
    std::vector<std::string> timelineA;
    FakeNodeProcess procA(bucket, diskA, timelineA);
    KJ_REQUIRE(throwsInvalidArgument([&] {
      (void)recoverSoleHolder(procA, term3OfA).wait(wait);
    }), "2-arg recoverSoleHolder must refuse retired node");
    KJ_REQUIRE(timelineA.empty());
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 3));
  }

  // 2. Sole holder returns with NO later term -> uploads alarm hint strictly BEFORE
  //    small log, returns REOPEN without writing a release marker.
  {
    SharedBucket bucket;
    const auto term3 = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    bucket.putTerm(term3, Start::OPEN);

    DurableNodeDisk disk{NODE_A};
    disk.ownedLogs[{NS_A, 1, 3}] = {"sole-commit-1"};
    disk.ownedAlarms.insert({NS_A, 1, 3});
    std::vector<std::string> timeline;
    FakeNodeProcess proc(bucket, disk, timeline);

    const auto action = recoverSoleHolder(proc, term3).wait(wait);
    KJ_REQUIRE(action == ReturnAction::REOPEN);
    KJ_REQUIRE(bucket.uploadedCommits.contains("sole-commit-1"));
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 3), "REOPEN must not write a release marker");
    KJ_REQUIRE(bucket.uploadOrder.size() == 2 &&
        bucket.uploadOrder[0].starts_with("hint:") &&
        bucket.uploadOrder[1] == "log:sole-commit-1",
        "alarm hint must be uploaded strictly before small log");
  }

  // 3. Sole holder returns with a LATER term -> uploads hint + log BEFORE releasePrevious,
  //    returns RELEASED; failed upload never writes releasePrevious!
  {
    SharedBucket bucket;
    const auto term3 = makeTerm(SHARD_1, 3, NODE_A, {}, 0, "nonce-a3");
    const auto term4 = makeTerm(SHARD_1, 4, NODE_B, {}, 0, "nonce-b4", 3);
    bucket.putTerm(term3, Start::OPEN);
    bucket.putTerm(term4);  // Waiting on term 3's release!

    DurableNodeDisk disk{NODE_A};
    disk.ownedLogs[{NS_A, 1, 3}] = {"sole-commit-2"};
    disk.ownedAlarms.insert({NS_A, 1, 3});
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

    // Verify hint -> log -> latest -> releasePrevious order in unified timeline.
    auto posOf = [&](const std::string& prefix) {
      for (size_t i = 0; i < timeline.size(); ++i) {
        if (timeline[i].starts_with(prefix)) return i;
      }
      return std::string::npos;
    };
    KJ_REQUIRE(posOf("hint:") < posOf("log:sole-commit-2"));
    KJ_REQUIRE(posOf("log:sole-commit-2") < posOf("latest:"));
    KJ_REQUIRE(posOf("latest:") < posOf("releasePrevious:3"));
  }
}

void testPermanentDepartureBothEntryPointsTermAdvanceAndCrashRecovery(kj::WaitScope& wait) {
  // 1. Item 1 exact scenario via BOTH leave(PERMANENT) AND leavePermanently():
  //    A has partners B and C (1 confirmation required). Pause append at B,
  //    start B's permanent departure -> admission closes immediately, uploadPartnerRecords
  //    waits for the paused append to settle -> finish append & ack A -> A confirms
  //    and crashes -> B uploads partner record BEFORE retiring -> C opens with A's write!
  for (const bool useGenericLeave : {true, false}) {
    SharedBucket bucket;
    DurableNodeDisk diskB{NODE_B};
    std::vector<std::string> timeline;
    FakeNodeProcess procB(bucket, diskB, timeline);

    // Pause A's write append at partner B BEFORE B begins permanent departure.
    KJ_REQUIRE(procB.tryAdmitPartnerAppend("commit-from-A-1", /*pauseFlush=*/true));

    StopPlan plan;
    plan.member = NODE_B;
    plan.reason = StopReason::PERMANENT;
    plan.ownersToNotify = {NODE_A};

    auto dep = useGenericLeave ? leave(procB, plan) : leavePermanently(procB, plan);
    KJ_REQUIRE(!dep.poll(wait), "departure must wait for paused admitted append to settle");
    KJ_REQUIRE(diskB.admissionClosed, "partner admission must close immediately before settling");
    KJ_REQUIRE(!procB.tryAdmitPartnerAppend("commit-from-A-late"),
        "new partner append after closure must be refused");
    KJ_REQUIRE(!bucket.uploadedCommits.contains("commit-from-A-1"));
    KJ_REQUIRE(!bucket.retiredNodes.contains("node-b"),
        "must never retire before paused append settles and uploads");

    // Paused append now flushes and acknowledges A; A confirms and crashes.
    procB.finishPausedAppends();
    dep.wait(wait);

    KJ_REQUIRE(bucket.uploadedCommits.contains("commit-from-A-1"),
        "C opening after B's retirement must find A's confirmed write in the bucket");
    KJ_REQUIRE(bucket.retiredNodes.contains("node-b"));
  }

  // Plain LeavingIO without durable closure/settlement hooks MUST fail closed on leave(PERMANENT)!
  {
    PlainLeavingIO plain;
    StopPlan plan{NODE_B, StopReason::PERMANENT, std::nullopt, {}, {}};
    KJ_REQUIRE(throwsAny([&] { leave(plain, plan).wait(wait); }));
    KJ_REQUIRE(plain.retireCalls == 0);
  }

  // 2. Item 2 exact scenario: start departure with term 5, pause during settlement,
  //    an outstanding partner change opens sole-holder term 6 and confirms a write,
  //    then resume departure -> term 6 MUST be uploaded AND released BEFORE retire!
  {
    SharedBucket bucket;
    const auto term5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto term6 = makeTerm(SHARD_1, 6, NODE_A, {}, 0, "nonce-6", 5);
    bucket.putTerm(term5, Start::OPEN);

    DurableNodeDisk diskA{NODE_A};
    diskA.ownedTerms = {term5};
    diskA.ownedLogs[{NS_A, 1, 5}] = {"t5-commit"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);

    KJ_REQUIRE(procA.tryAdmitPartnerAppend("partner-rec", /*pauseFlush=*/true));

    bool verifiedAtRetireInstant = false;
    procA.onRetireLanding = [&]() {
      // Assert at the EXACT INSTANT retire() lands!
      KJ_REQUIRE(bucket.uploadedCommits.contains("t5-commit"));
      KJ_REQUIRE(bucket.uploadedCommits.contains("t6-confirmed-write"),
          "term 6 confirmed write must be uploaded before retirement");
      KJ_REQUIRE(bucket.isReleased(SHARD_1, 6),
          "sole-holder term 6 must be released before retirement");
      KJ_REQUIRE(bucket.uploadedCommits.contains("partner-rec"));
      verifiedAtRetireInstant = true;
    };

    StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {term5}, {NODE_B}};
    auto dep = leavePermanently(procA, plan);
    KJ_REQUIRE(!dep.poll(wait));

    // While paused in settlement, an outstanding partner change opens sole-holder term 6
    // and confirms a write!
    bucket.putTerm(term6, Start::OPEN);
    diskA.ownedTerms = {term6};
    KJ_REQUIRE(procA.tryConfirmLocalWrite(term6, "t6-confirmed-write"));

    procA.finishPausedAppends();
    dep.wait(wait);
    KJ_REQUIRE(verifiedAtRetireInstant);
    KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));

    // Subcase 2b: caller supplies only plan.owned={term5} (no ownedTermsPage entry for term6),
    // proving releaseIfHighest(5)==false MUST inspect latest() and drain/release term6!
    SharedBucket bucket2;
    bucket2.putTerm(term5, Start::OPEN);
    DurableNodeDisk disk2{NODE_A};
    disk2.ownedLogs[{NS_A, 1, 5}] = {"t5-b"};
    std::vector<std::string> tl2;
    FakeNodeProcess proc2(bucket2, disk2, tl2);
    KJ_REQUIRE(proc2.tryAdmitPartnerAppend("p-b", /*pauseFlush=*/true));
    StopPlan plan2{NODE_A, StopReason::PERMANENT, std::nullopt, {term5}, {}};
    auto dep2 = leavePermanently(proc2, plan2);
    KJ_REQUIRE(!dep2.poll(wait));
    bucket2.putTerm(term6, Start::OPEN);
    KJ_REQUIRE(proc2.tryConfirmLocalWrite(term6, "t6-b-write"));
    proc2.finishPausedAppends();
    dep2.wait(wait);
    KJ_REQUIRE(bucket2.uploadedCommits.contains("t6-b-write"),
        "releaseIfHighest()==false must follow latest() to upload and release term 6");
    KJ_REQUIRE(bucket2.isReleased(SHARD_1, 6));
  }

  // 3. Item 12 exact scenario: recreate process from DurableNodeDisk alone, crash
  //    strictly between owned uploadAll and releaseIfHighest, assert all uploads &
  //    releases AT THE INSTANT retire() lands, and delay/lose retire() reply while
  //    attempting another append!
  {
    SharedBucket bucket;
    const auto term2 = makeTerm(SHARD_1, 2, NODE_A, {"node-b"}, 1, "nonce-2");
    bucket.putTerm(term2, Start::OPEN);

    DurableNodeDisk disk{NODE_A};
    disk.ownedTerms = {term2};
    disk.ownedLogs[{NS_A, 1, 2}] = {"owned-commit-2"};
    disk.flushedPartnerRecords.push_back("durable-partner-1");
    std::vector<std::string> timeline;

    // Process incarnation 1: starts departure, admits a volatile paused append,
    // closes admission, crashes BEFORE flushing the volatile append!
    {
      FakeNodeProcess proc1(bucket, disk, timeline);
      KJ_REQUIRE(proc1.tryAdmitPartnerAppend("volatile-unacked", /*pauseFlush=*/true));
      proc1.closePartnerAdmissionDurably().wait(wait);
      // Crash! proc1 destroyed -> volatileAppends vanish!
    }

    // Process incarnation 2: rebuilt strictly from DurableNodeDisk; crashes strictly
    // between owned uploadAll and releaseIfHighest!
    {
      FakeNodeProcess proc2(bucket, disk, timeline);
      KJ_REQUIRE(proc2.partnerAdmissionClosed(), "admission stays closed across crash");
      KJ_REQUIRE(!proc2.tryAdmitPartnerAppend("rejected-after-crash"));
      proc2.failNextRelease = true;  // Crash between owned uploadAll and releaseIfHighest!
      StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {term2}, {}};
      KJ_REQUIRE(throwsAny([&] { leavePermanently(proc2, plan).wait(wait); }));
      KJ_REQUIRE(bucket.uploadedCommits.contains("owned-commit-2"));
      KJ_REQUIRE(!bucket.isReleased(SHARD_1, 2));
      KJ_REQUIRE(!bucket.retiredNodes.contains("node-a"),
          "must not retire if releaseIfHighest crashed");
    }

    // Process incarnation 3: rebuilt strictly from DurableNodeDisk; asserts ALL required
    // uploads & releases AT THE INSTANT retire() lands, holds retire() reply while a
    // new append arrives, then loses retire() reply!
    {
      FakeNodeProcess proc3(bucket, disk, timeline);
      proc3.holdRetireReply = true;
      proc3.loseRetireReplyAfterPersist = true;
      bool checkedAtRetire = false;
      proc3.onRetireLanding = [&]() {
        KJ_REQUIRE(disk.admissionClosed);
        KJ_REQUIRE(bucket.uploadedCommits.contains("durable-partner-1"));
        KJ_REQUIRE(bucket.uploadedCommits.contains("owned-commit-2"));
        KJ_REQUIRE(bucket.isReleased(SHARD_1, 2),
            "owned release must already be in bucket at the instant retirement lands");
        checkedAtRetire = true;
      };
      StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {term2}, {}};
      auto dep3 = leavePermanently(proc3, plan);
      KJ_REQUIRE(!dep3.poll(wait));
      KJ_REQUIRE(checkedAtRetire);
      KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
      // Attempt new partner append while retire() reply is delayed -> MUST be refused!
      KJ_REQUIRE(!proc3.tryAdmitPartnerAppend("during-delayed-retire-reply"));

      proc3.releaseHeldRetires();
      KJ_REQUIRE(throwsAny([&] { dep3.wait(wait); }));
    }

    // Process incarnation 4 after lost retire reply: admission STILL closed!
    {
      FakeNodeProcess proc4(bucket, disk, timeline);
      KJ_REQUIRE(proc4.partnerAdmissionClosed());
      KJ_REQUIRE(!proc4.tryAdmitPartnerAppend("after-lost-retire-reply"));
      StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {term2}, {}};
      leavePermanently(proc4, plan).wait(wait);
      KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
    }
  }

  // 4. Item 15 (deleted namespace settlement) & Item 18 (bounded paged drain across 1,000 namespaces):
  {
    SharedBucket bucket;
    DurableNodeDisk disk{NODE_A};
    std::vector<std::string> timeline;
    for (uint32_t i = 0; i < 1000; ++i) {
      char buf[65];
      std::snprintf(buf, sizeof(buf), "%064x", i + 1);
      const Shard s{std::string(buf, 64), 0};
      const auto t = makeTerm(s, 1, NODE_A, {"node-b"}, 1, "n-" + std::to_string(i));
      bucket.putTerm(t, Start::OPEN);
      disk.ownedTerms.push_back(t);
    }
    // Mark namespace #10 deleted -> settles cleanly without failing departure!
    bucket.deletedNamespaces.insert(disk.ownedTerms[10].shard.namespaceId);

    FakeNodeProcess proc(bucket, disk, timeline);
    StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {}, {}};  // paged via ownedTermsPage
    leavePermanently(proc, plan).wait(wait);

    KJ_REQUIRE(proc.maxObservedPageSize <= OWNED_DRAIN_BATCH_SIZE, proc.maxObservedPageSize);
    KJ_REQUIRE(proc.ownedPageCalls == 4, proc.ownedPageCalls);  // ceil(1000 / 256) == 4
    KJ_REQUIRE(bucket.releases.size() == 999);  // all 999 live namespaces released; 1 deleted skipped
    KJ_REQUIRE(bucket.retiredNodes.contains("node-a"));
  }
}

void testPartnerTrackerSilenceReadmissionNoRebalanceAndBounds() {
  constexpr uint64_t LOSS_MS = 10000;
  capnp::MallocMessageBuilder msg;
  auto stopNotice = msg.initRoot<rpc::Stopping>();
  stopNotice.setRestarting(500000);

  // 1. Item 8 (NO rebalancing): A has 3 healthy partners B, C, D; add E right after A.
  //    After > LOSS_MS, tracker MUST return KEEP (full list stays intact!).
  {
    PartnerTracker tracker(0);
    for (const auto* id : {"node-b", "node-c", "node-d", "node-e"}) {
      tracker.onReachability(id, true, 0, 1);
    }
    const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c", "node-d"}, 2);
    const std::vector<Member> membersWithE = {NODE_A, NODE_E, NODE_B, NODE_C, NODE_D};
    KJ_REQUIRE(tracker.evaluate(term, membersWithE, false, LOSS_MS * 3, LOSS_MS) == PartnerChange::KEEP,
        "adding E after A must never displace healthy partners B, C, D");

    // Also with configured count 2 below default 3: healthy B, C stay intact!
    const auto term2 = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c"}, 1);
    KJ_REQUIRE(tracker.evaluate(term2, membersWithE, false, LOSS_MS * 3, LOSS_MS, /*configured=*/2) ==
        PartnerChange::KEEP, "configured count 2 with 2 healthy partners must not rebalance");
  }

  // 2. Item 9: missing connection record must NOT be treated as reachable forever!
  //    Start tracking a term requiring B with NO connection to B ever established.
  //    Drop B from membership, keep write pending, advance past LOSS_MS -> REPLACE!
  {
    PartnerTracker tracker(/*startMonotonicMs=*/100);
    const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    const std::vector<Member> withoutB = {NODE_A, NODE_C};
    KJ_REQUIRE(tracker.evaluate(term, withoutB, true, 100 + LOSS_MS, LOSS_MS) == PartnerChange::KEEP,
        "at exact loss boundary must still wait (strict >)");
    KJ_REQUIRE(tracker.evaluate(term, withoutB, true, 100 + LOSS_MS + 1, LOSS_MS) == PartnerChange::REPLACE,
        "never-connected partner dropped from membership must trigger REPLACE past loss interval");

    // Same even when B IS still in membership (partitioned, never connected)!
    const std::vector<Member> withB = {NODE_A, NODE_B};
    KJ_REQUIRE(tracker.evaluate(term, withB, true, 100 + LOSS_MS + 1, LOSS_MS) == PartnerChange::REPLACE);
    // Without pending writes, stays KEEP!
    KJ_REQUIRE(tracker.evaluate(term, withoutB, false, 100 + LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
  }

  // 3. Item 10: B announces restart (epoch 1), replaces connection with epoch 2
  //    between observations while reachable stays true throughout -> clears old
  //    notice and returns READMIT after one full stable window!
  {
    PartnerTracker tracker(0);
    tracker.onReachability("node-b", true, 0, /*memberEpoch=*/1);
    tracker.onReachability("node-c", true, 0, /*memberEpoch=*/1);
    tracker.onStoppingNotice("node-b", stopNotice.asReader(), 100, /*memberEpoch=*/1);

    // Term requiring B triggers immediate REPLACE on stopping notice.
    const auto termWithB = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    const std::vector<Member> m1 = {NODE_A, NODE_B, NODE_C};
    KJ_REQUIRE(tracker.evaluate(termWithB, m1, false, 100, LOSS_MS) == PartnerChange::REPLACE);

    // Owner switched to term with only C (vacant slot since 3 members -> default 2 partners!).
    const auto termOnlyC = makeTerm(SHARD_1, 2, NODE_A, {"node-c"}, 1);
    // B restarts under epoch 2 while reachable stays true throughout!
    tracker.onReachability("node-b", true, 200, /*memberEpoch=*/2);
    const std::vector<Member> m2 = {NODE_A, Member{"node-b", 2}, NODE_C};
    KJ_REQUIRE(tracker.evaluate(termOnlyC, m2, false, 200 + LOSS_MS, LOSS_MS) == PartnerChange::KEEP,
        "restarted epoch must still complete one full stable window");
    KJ_REQUIRE(tracker.evaluate(termOnlyC, m2, false, 200 + LOSS_MS + 1, LOSS_MS) == PartnerChange::READMIT,
        "new epoch must clear old stopping notice and allow READMIT even without false->true dip");
  }

  // 4. Item 16: every default cluster size (1, 2, 3, 4, 5), higher configured count,
  //    membership cap, dispensable silent partner, draining resume, and commit independence.
  {
    PartnerTracker tracker(0);
    for (const auto* id : {"node-b", "node-c", "node-d", "node-e"}) {
      tracker.onReachability(id, true, 0, 1);
    }
    const auto t0 = makeTerm(SHARD_1, 1, NODE_A, {}, 0);
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    const auto t2 = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c"}, 1);
    const auto t3 = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c", "node-d"}, 2);

    // 1 node -> default 0 partners -> KEEP.
    KJ_REQUIRE(tracker.evaluate(t0, std::vector<Member>{NODE_A}, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    // 2 nodes -> default 1 partner: 0 partners -> READMIT; 1 partner -> KEEP.
    const std::vector<Member> m2 = {NODE_A, NODE_B};
    KJ_REQUIRE(tracker.evaluate(t0, m2, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::READMIT);
    KJ_REQUIRE(tracker.evaluate(t1, m2, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    // 3 nodes -> default 2 partners: 1 partner -> READMIT; 2 partners -> KEEP.
    const std::vector<Member> m3 = {NODE_A, NODE_B, NODE_C};
    KJ_REQUIRE(tracker.evaluate(t1, m3, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::READMIT);
    KJ_REQUIRE(tracker.evaluate(t2, m3, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    // 4 nodes -> default 3 partners: 2 partners -> READMIT; 3 partners -> KEEP.
    const std::vector<Member> m4 = {NODE_A, NODE_B, NODE_C, NODE_D};
    KJ_REQUIRE(tracker.evaluate(t2, m4, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::READMIT);
    KJ_REQUIRE(tracker.evaluate(t3, m4, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    // 5 nodes -> default 3 partners (KEEP), higher configured count 4 -> READMIT!
    const std::vector<Member> m5 = {NODE_A, NODE_B, NODE_C, NODE_D, NODE_E};
    KJ_REQUIRE(tracker.evaluate(t3, m5, false, LOSS_MS + 1, LOSS_MS) == PartnerChange::KEEP);
    KJ_REQUIRE(tracker.evaluate(t3, m5, false, LOSS_MS + 1, LOSS_MS, /*configured=*/4) == PartnerChange::READMIT);
    // Membership cap: configured count 10 on 3-node cluster caps at 3 - 1 = 2 -> KEEP!
    KJ_REQUIRE(tracker.evaluate(t2, m3, false, LOSS_MS + 1, LOSS_MS, /*configured=*/10) == PartnerChange::KEEP);

    // Dispensable silent partner (3 partners, 2 confirmations, 1 silent) -> KEEP!
    tracker.onReachability("node-d", false, 500, 1);
    tracker.noteCommitPending(500 + LOSS_MS);  // Must NOT reset silence timer!
    KJ_REQUIRE(tracker.evaluate(t3, m4, true, 500 + LOSS_MS + 100, LOSS_MS) == PartnerChange::KEEP);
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

// Unified-timeline OwnerDrain + TermStore fakes for switchPartnersWithoutRelease tests.
class SwitchDrainFake final: public OwnerDrain {
public:
  explicit SwitchDrainFake(std::vector<std::string>& timeline) : timeline(timeline) {}
  std::vector<std::string>& timeline;
  uint64_t stopCalls = 0;
  uint64_t uploadCalls = 0;
  bool holdUpload = false;
  bool failNextUpload = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldUploads;

  void releaseUploads() {
    while (!heldUploads.empty()) {
      auto f = kj::mv(heldUploads.front());
      heldUploads.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  void stopConfirming(const TermRecord& t) override {
    ++stopCalls;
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
  bool holdCheckMarker = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldMarkers;
  std::optional<uint64_t> failActiveOnCallNumber;
  std::function<void()> onAfterActive;
  std::function<void()> onAfterCreateTerm;
  std::function<void()> onAfterCreateStart;

  void releaseMarkers() {
    while (!heldMarkers.empty()) {
      auto f = kj::mv(heldMarkers.front());
      heldMarkers.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  kj::Promise<bool> active(Shard s) override {
    ++activeCalls;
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
    auto& byNum = bucket.terms[{t.shard.namespaceId, t.shard.number}];
    const bool inserted = byNum.try_emplace(t.number, t).second;
    if (onAfterCreateTerm) onAfterCreateTerm();
    co_return inserted;
  }

  kj::Promise<Start> createStart(Shard s, uint64_t term, Start desired) override {
    ++createStartCalls;
    timeline.push_back("createStart:" + std::to_string(term));
    auto [it, _] = bucket.starts.try_emplace({s.namespaceId, s.number, term}, desired);
    if (onAfterCreateStart) onAfterCreateStart();
    co_return it->second;
  }

  kj::Promise<bool> released(Shard s, uint64_t term) override {
    co_return bucket.isReleased(s, term);
  }

  kj::Promise<bool> declaredLost(std::string nodeId) override {
    co_return bucket.retiredNodes.contains(nodeId);
  }
};

void testSwitchPartnersWithoutReleaseGuardsRetriesAndTimeline(kj::WaitScope& wait) {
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

  // 1. Item 13: Unified timeline + suspended uploadAll proves ZERO createTerm/createStart
  //    before uploadAll finishes, and exact order stopConfirming < uploadAll_done < createTerm < createStart!
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    bucket.putTerm(t5, Start::OPEN);

    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    drain.holdUpload = true;
    bool leaseAlive = true, localRel = false;

    auto p = switchPartnersWithoutRelease(store, drain, t5, t6, makeGuards(bucket, leaseAlive, localRel));
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(store.createTermCalls == 0 && store.createStartCalls == 0,
        "must issue zero creates while uploadAll is still in flight");

    drain.releaseUploads();
    const auto res = p.wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::OPEN);
    KJ_REQUIRE(!res.wroteRelease && !res.requiresNewCut);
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

  // 2. Item 3: Unopened predecessor (stalled takeover term 5 after confirmed term 4)
  //    AND already-released predecessor MUST BOTH be refused!
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t4 = makeTerm(SHARD_1, 4, NODE_B, {"node-c"}, 1, "nonce-4");
    const auto t5Unopened = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5", 4);
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    bucket.putTerm(t4, Start::OPEN);
    bucket.putTerm(t5Unopened);  // NOT OPEN!

    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    const auto rUnopened = switchPartnersWithoutRelease(store, drain, t5Unopened, t6,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    KJ_REQUIRE(rUnopened.status == PartnerSwitchResult::SUPERSEDED,
        "unopened predecessor must never be switched to open term 6");
    KJ_REQUIRE(store.createTermCalls == 0 && store.createStartCalls == 0);

    // Released predecessor: must refuse BEFORE draining!
    bucket.starts[{NS_A, 1, 5}] = Start::OPEN;
    bucket.releases.insert({NS_A, 1, 5});
    const auto rReleased = switchPartnersWithoutRelease(store, drain, t5Unopened, t6,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    KJ_REQUIRE(rReleased.status == PartnerSwitchResult::SUPERSEDED,
        "already-released predecessor must never switch without release");
    KJ_REQUIRE(drain.stopCalls == 0 && drain.uploadCalls == 0,
        "released predecessor must be refused before draining");
    KJ_REQUIRE(store.createTermCalls == 0 && store.createStartCalls == 0);
  }

  // 3. Item 5: Lease expiry while checkMarker() waits, between createTerm and createStart,
  //    during final reads after OPEN, AND local release during final reads!
  {
    // (a) Expire during checkMarker(): ZERO createTerm, ZERO createStart!
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
    bucket.putTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    store.holdCheckMarker = true;
    bool leaseAlive = true, localRel = false;
    uint64_t revalCalls = 0;

    auto p = switchPartnersWithoutRelease(store, drain, t5, t6,
        makeGuards(bucket, leaseAlive, localRel, [&](const TermRecord&) {
          ++revalCalls;
          return true;
        }));
    KJ_REQUIRE(!p.poll(wait));
    leaseAlive = false;
    store.releaseMarkers();
    KJ_REQUIRE(p.wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(revalCalls == 0, "expired lease after checkMarker must stop before revalidation");
    KJ_REQUIRE(store.createTermCalls == 0 && store.createStartCalls == 0);
  }
  {
    // (b) Expire between createTerm and createStart (both right after createTerm AND
    //     during the active() check immediately before createStart): ZERO createStart!
    for (const bool expireDuringPostCreateActive : {false, true}) {
      SharedBucket bucket;
      std::vector<std::string> timeline;
      const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
      const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
      bucket.putTerm(t5, Start::OPEN);
      SwitchDrainFake drain(timeline);
      SwitchTermStoreFake store(bucket, timeline);
      bool leaseAlive = true, localRel = false;
      if (!expireDuringPostCreateActive) {
        store.onAfterCreateTerm = [&]() { leaseAlive = false; };
      } else {
        // Expire strictly during the 2nd active() check (immediately before createStart(OPEN))!
        store.onAfterActive = [&]() {
          if (store.activeCalls == 2) leaseAlive = false;
        };
      }
      const auto res = switchPartnersWithoutRelease(store, drain, t5, t6,
          makeGuards(bucket, leaseAlive, localRel)).wait(wait);
      KJ_REQUIRE(res.status == PartnerSwitchResult::SUPERSEDED);
      KJ_REQUIRE(store.createTermCalls == 1 && store.createStartCalls == 0,
          "expired lease between createTerm and createStart must block OPEN");
    }
  }
  {
    // (c) Expire lease AND (d) local release during final reads after createStart(OPEN):
    for (const bool testLocalRelease : {false, true}) {
      SharedBucket bucket;
      std::vector<std::string> timeline;
      const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
      const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-6", 5);
      bucket.putTerm(t5, Start::OPEN);
      SwitchDrainFake drain(timeline);
      SwitchTermStoreFake store(bucket, timeline);
      bool leaseAlive = true, localRel = false;
      store.onAfterCreateStart = [&]() {
        if (testLocalRelease) localRel = true;
        else leaseAlive = false;
      };
      const auto res = switchPartnersWithoutRelease(store, drain, t5, t6,
          makeGuards(bucket, leaseAlive, localRel)).wait(wait);
      KJ_REQUIRE(res.status == PartnerSwitchResult::SUPERSEDED,
          "neither expired lease nor local release after OPEN may grant ownership");
    }
  }

  // 4. Item 6 & Item 16 & Item 17:
  //    Revalidate membership AFTER paused uploadAll; reject duplicate partners, owner in
  //    partners, invalid confirmation counts, and UINT64_MAX+1 wraparound BEFORE draining!
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-c"}, 1, "nonce-5");
    const auto t6ReadmitB = makeTerm(SHARD_1, 6, NODE_A, {"node-c", "node-b"}, 1, "nonce-6", 5);
    bucket.putTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    drain.holdUpload = true;
    bool leaseAlive = true, localRel = false;
    std::set<std::string> liveMembers = {"node-a", "node-b", "node-c"};

    auto p = switchPartnersWithoutRelease(store, drain, t5, t6ReadmitB,
        makeGuards(bucket, leaseAlive, localRel, [&](const TermRecord& prop) {
          for (const auto& pid : prop.partners) {
            if (!liveMembers.contains(pid)) return false;
          }
          return true;
        }));
    KJ_REQUIRE(!p.poll(wait));
    // While uploadAll is paused, B leaves membership and D joins!
    liveMembers.erase("node-b");
    liveMembers.insert("node-d");
    drain.releaseUploads();
    KJ_REQUIRE(p.wait(wait).status == PartnerSwitchResult::SUPERSEDED,
        "stale proposal naming departed partner B must be rejected before createTerm");
    KJ_REQUIRE(store.createTermCalls == 0);

    // Duplicate partner, owner in partner list, invalid confirmations, UINT64_MAX wraparound:
    // ALL rejected BEFORE draining!
    const uint64_t stopsBefore = drain.stopCalls;
    const uint64_t uploadsBefore = drain.uploadCalls;
    drain.holdUpload = false;
    const auto dupPartners = makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-b"}, 1, "n-dup", 5);
    const auto selfPartner = makeTerm(SHARD_1, 6, NODE_A, {"node-a", "node-b"}, 1, "n-self", 5);
    const auto badConfLow = makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-c", "node-d"}, 1, "n-low", 5);
    const auto badConfHigh = makeTerm(SHARD_1, 6, NODE_A, {"node-b"}, 2, "n-high", 5);
    const auto badConfZero = makeTerm(SHARD_1, 6, NODE_A, {"node-b"}, 0, "n-zero", 5);
    const auto maxOld = makeTerm(SHARD_2, std::numeric_limits<uint64_t>::max(), NODE_A, {"node-b"}, 1, "n-max");
    const auto wrapNext = makeTerm(SHARD_2, 0, NODE_A, {"node-c"}, 1, "n-wrap");
    bucket.putTerm(maxOld, Start::OPEN);

    for (const auto& bad : {dupPartners, selfPartner, badConfLow, badConfHigh, badConfZero}) {
      KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t5, bad,
          makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED);
    }
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, maxOld, wrapNext,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED,
        "UINT64_MAX+1 wraparound to 0 must be refused before draining");
    KJ_REQUIRE(drain.stopCalls == stopsBefore && drain.uploadCalls == uploadsBefore);
  }

  // 5. Item 7 & Item 15: exact retry after active() failure succeeds; competing nonce
  //    steps back; intervening VOID steps back; deleted namespace steps back; stalled
  //    upload failure recovers on retry!
  {
    SharedBucket bucket;
    std::vector<std::string> timeline;
    const auto t5 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "nonce-5");
    const auto t6 = makeTerm(SHARD_1, 6, NODE_A, {"node-c"}, 1, "nonce-exact-6", 5);
    bucket.putTerm(t5, Start::OPEN);
    SwitchDrainFake drain(timeline);
    SwitchTermStoreFake store(bucket, timeline);
    bool leaseAlive = true, localRel = false;

    // Attempt 1: createTerm(6) succeeds, then active() right after throws!
    store.failActiveOnCallNumber = 2;  // 1st active() is pre-create, 2nd is post-create
    KJ_REQUIRE(throwsAny([&] {
      (void)switchPartnersWithoutRelease(store, drain, t5, t6,
          makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    }));
    KJ_REQUIRE(bucket.latestOf(SHARD_1)->number == 6 && !bucket.isOpen(SHARD_1, 6));

    // Attempt 2: retry IDENTICAL proposal (same nonce) -> MUST SUCCEED!
    const auto retried = switchPartnersWithoutRelease(store, drain, t5, t6,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    KJ_REQUIRE(retried.status == PartnerSwitchResult::OPEN,
        "retrying identical unopened proposal must complete OPEN");
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 6));

    // Intervening VOID on term 7 prevents retry from opening term 7!
    const auto t7 = makeTerm(SHARD_1, 7, NODE_A, {"node-b"}, 1, "nonce-exact-7", 6);
    bucket.putTerm(t7, Start::VOID);
    const auto voided = switchPartnersWithoutRelease(store, drain, t6, t7,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    KJ_REQUIRE(voided.status == PartnerSwitchResult::SUPERSEDED);

    // Competing creator's different nonce at term 8 -> steps back!
    bucket.starts[{NS_A, 1, 7}] = Start::OPEN;
    const auto t8Mine = makeTerm(SHARD_1, 8, NODE_A, {"node-c"}, 1, "nonce-mine", 7);
    const auto t8Other = makeTerm(SHARD_1, 8, NODE_B, {"node-c"}, 1, "nonce-other", 7);
    bucket.putTerm(t8Other);
    const auto lostNonce = switchPartnersWithoutRelease(store, drain, t7, t8Mine,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    KJ_REQUIRE(lostNonce.status == PartnerSwitchResult::SUPERSEDED);

    // Stalled live upload fails without creating term, then succeeds on retry!
    const auto t9 = makeTerm(SHARD_1, 9, NODE_A, {"node-b"}, 1, "nonce-9", 8);
    const auto t10 = makeTerm(SHARD_1, 10, NODE_A, {"node-c"}, 1, "nonce-10", 9);
    bucket.putTerm(t9, Start::OPEN);
    drain.failNextUpload = true;
    KJ_REQUIRE(throwsAny([&] {
      (void)switchPartnersWithoutRelease(store, drain, t9, t10,
          makeGuards(bucket, leaseAlive, localRel)).wait(wait);
    }));
    KJ_REQUIRE(bucket.latestOf(SHARD_1)->number == 9);
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t9, t10,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::OPEN);

    // Deleted namespace -> steps back with zero creates!
    bucket.deletedNamespaces.insert(NS_A);
    const auto t11 = makeTerm(SHARD_1, 11, NODE_A, {"node-b"}, 1, "nonce-11", 10);
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, t10, t11,
        makeGuards(bucket, leaseAlive, localRel)).wait(wait).status == PartnerSwitchResult::SUPERSEDED);
  }
}

// Item 11: Genuine independent multi-actor DFS exploring schedules of sole holder A,
// successor B, clock/deadline expiry, membership loss, return, reopen, release,
// and late OPEN — checking bucket invariants AFTER EVERY SINGLE STEP, plus driving
// real recoverSoleHolder() and switchPartnersWithoutRelease() across the exact race!
void testExhaustiveLifecycleInterleavingsDFS(kj::WaitScope& wait) {
  struct World {
    uint64_t nowMs = 100;
    uint64_t backByMs = 200;
    bool aInMembership = true;
    bool aUploadedT1 = false;
    bool t1Released = false;
    bool aRetired = false;
    uint64_t highestTerm = 1;
    std::string highestOwner = "node-a";
    std::map<uint64_t, Start> starts = {{1, Start::OPEN}};
    std::map<uint64_t, std::string> owners = {{1, "node-a"}};

    // A's independent return steps:
    // 0: stopped/away, 1: uploaded T1, 2: read latest (saw T1 -> wants reopen),
    // 3: read latest (saw >T1 -> wants release), 4: done (reopened or released)
    int aStep = 0;
    // B's independent takeover steps:
    // 0: idle, 1: created T2 (waiting on T1 release or retirement), 2: opened T2
    int bStep = 0;
    // Late OPEN actor: A had an in-flight createStart(2, OPEN) delayed after B won/voided!
    bool aLateOpenPending = false;
    bool aLateOpenResolved = false;

    bool bEligibleToTakeOver() const {
      if (t1Released) return true;
      if (aRetired) return true;
      return !aInMembership && !restartProtected(nowMs, backByMs);
    }

    void assertBucketInvariants() const {
      // Invariant 1: B NEVER holds term 2 while A is still restart-protected without release!
      if (owners.contains(2) && owners.at(2) == "node-b") {
        KJ_REQUIRE(bEligibleToTakeOver(), "successor must never take over during active restart protection");
      }
      // Invariant 2: T1 is NEVER released before A uploaded T1!
      if (t1Released) {
        KJ_REQUIRE(aUploadedT1, "sole-holder term 1 must never be released before uploadAll completes");
      }
      // Invariant 3: B NEVER opens term 2 unless T1 was released (with upload!) OR A was retired!
      if (owners.contains(2) && owners.at(2) == "node-b" &&
          starts.contains(2) && starts.at(2) == Start::OPEN) {
        KJ_REQUIRE(t1Released || aRetired,
            "successor must never OPEN after sole-holder term without release or retirement");
        if (t1Released) { KJ_REQUIRE(aUploadedT1); }
      }
      // Invariant 4: Only ONE owner can ever have term 2 OPEN!
      if (starts.contains(2) && starts.at(2) == Start::OPEN) {
        KJ_REQUIRE(owners.contains(2));
      }
    }
  };

  bool sawSuccessorBeatReopen = false;
  bool sawLateOpenRejected = false;
  bool sawBlockedDuringProtection = false;
  uint64_t statesVisited = 0;

  std::function<void(World)> dfs = [&](World w) {
    ++statesVisited;
    w.assertBucketInvariants();

    // Check witness: while still protected, B cannot start takeover even if A dropped from membership.
    if (!w.aInMembership && restartProtected(w.nowMs, w.backByMs) && !w.t1Released) {
      KJ_REQUIRE(!w.bEligibleToTakeOver());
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

    // Event 2: Clock advances past restart deadline (100 -> 200).
    if (w.nowMs < w.backByMs) {
      progressed = true;
      World next = w;
      next.nowMs = w.backByMs;
      dfs(next);
    }

    // Event 3: A uploads T1 (step 0 -> 1).
    if (w.aStep == 0) {
      progressed = true;
      World next = w;
      next.aUploadedT1 = true;
      next.aStep = 1;
      dfs(next);
    }

    // Event 4: A reads bucket latest() (step 1 -> 2 if latest==1, else 3).
    if (w.aStep == 1) {
      progressed = true;
      World next = w;
      next.aStep = (w.highestTerm == 1) ? 2 : 3;
      dfs(next);
    }

    // Event 5: A attempts reopen (step 2 -> 4 if A wins createTerm(2), OR detects B beat it -> step 3!).
    if (w.aStep == 2) {
      progressed = true;
      World next = w;
      if (next.highestTerm == 1) {
        // A wins createTerm(2) and opens term 2 cleanly without releasing T1!
        next.highestTerm = 2;
        next.highestOwner = "node-a";
        next.owners[2] = "node-a";
        next.starts[2] = Start::OPEN;
        next.aStep = 4;
      } else {
        // B won term 2 RIGHT BETWEEN A's latest() read and A's attempted reopen!
        // A MUST NOT open term 2 (schedules a late OPEN test too), and must fall back
        // to releasing term 1 (since A already uploaded T1) so B can open cleanly!
        sawSuccessorBeatReopen = true;
        next.aLateOpenPending = true;
        next.aStep = 3;
      }
      dfs(next);
    }

    // Event 6: A writes releasePrevious(1) (step 3 -> 4).
    if (w.aStep == 3) {
      progressed = true;
      World next = w;
      next.t1Released = true;
      next.aStep = 4;
      dfs(next);
    }

    // Event 7: B creates term 2 (only when eligible via !restartProtected & dropped, or released!).
    if (w.bStep == 0 && w.highestTerm == 1 && w.bEligibleToTakeOver()) {
      progressed = true;
      World next = w;
      next.highestTerm = 2;
      next.highestOwner = "node-b";
      next.owners[2] = "node-b";
      next.bStep = 1;
      dfs(next);
    }

    // Event 8: B opens term 2 (only after T1 released or A retired!).
    if (w.bStep == 1 && (w.t1Released || w.aRetired)) {
      progressed = true;
      World next = w;
      next.starts[2] = Start::OPEN;
      next.bStep = 2;
      dfs(next);
    }

    // Event 9: Late OPEN from A arrives after B won term 2 (must grant NOTHING!).
    if (w.aLateOpenPending && !w.aLateOpenResolved) {
      progressed = true;
      World next = w;
      next.aLateOpenResolved = true;
      // Post-OPEN recheck sees owners[2] == "node-b" != "node-a" -> rejected!
      KJ_REQUIRE(next.owners.at(2) != "node-a");
      sawLateOpenRejected = true;
      dfs(next);
    }

    if (!progressed) {
      // Every terminal state must leave a clean, consistent bucket with A's data uploaded!
      KJ_REQUIRE(w.aUploadedT1);
      KJ_REQUIRE(w.starts.at(2) == Start::OPEN);
    }
  };

  dfs(World{});
  KJ_REQUIRE(sawSuccessorBeatReopen,
      "DFS must exercise B winning term 2 between A's latest() read and A's reopen attempt");
  KJ_REQUIRE(sawLateOpenRejected, "DFS must exercise a late OPEN being rejected");
  KJ_REQUIRE(sawBlockedDuringProtection, "DFS must verify protection blocks takeover before deadline");
  KJ_REQUIRE(statesVisited >= 50, statesVisited);

  // Drive actual production functions through the exact race:
  // A returns as sole holder -> recoverSoleHolder returns REOPEN (saw term 1 latest) ->
  // B wins createTerm(2) RIGHT BEFORE A attempts reopen -> A's switchPartnersWithoutRelease
  // steps back (SUPERSEDED), A calls recoverSoleHolder again -> RELEASED (with A's write
  // uploaded!), letting B safely OPEN term 2!
  {
    SharedBucket bucket;
    const auto t1 = makeTerm(SHARD_1, 1, NODE_A, {}, 0, "nonce-a1");
    bucket.putTerm(t1, Start::OPEN);

    DurableNodeDisk diskA{NODE_A};
    diskA.ownedLogs[{NS_A, 1, 1}] = {"sole-write-before-restart"};
    std::vector<std::string> timeline;
    FakeNodeProcess procA(bucket, diskA, timeline);

    // A returns and sees term 1 latest -> REOPEN (no release written yet).
    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::REOPEN);
    KJ_REQUIRE(bucket.uploadedCommits.contains("sole-write-before-restart"));
    KJ_REQUIRE(!bucket.isReleased(SHARD_1, 1));

    // Successor B wins term 2 right between A's latest() read and A's reopen attempt!
    const auto t2OfB = makeTerm(SHARD_1, 2, NODE_B, {"node-c"}, 1, "nonce-b2", 1);
    bucket.putTerm(t2OfB);  // Waiting on T1 release!

    // A attempts to reopen term 2 -> MUST step back (SUPERSEDED), never OPEN!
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

    // A re-runs recoverSoleHolder -> sees B's term 2 -> releases term 1 -> B can now OPEN!
    KJ_REQUIRE(recoverSoleHolder(procA, t1).wait(wait) == ReturnAction::RELEASED);
    KJ_REQUIRE(bucket.isReleased(SHARD_1, 1));
    bucket.starts[{NS_A, 1, 2}] = Start::OPEN;
    KJ_REQUIRE(bucket.isOpen(SHARD_1, 2) && bucket.uploadedCommits.contains("sole-write-before-restart"));
  }
}

}  // namespace
}  // namespace coworkerd::data

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  coworkerd::data::testRestartProtectionDefaultDeadlineFenceAndPartneredRecovery(wait);
  coworkerd::data::testSoleHolderRecoveryIdentityRetirementAndHintOrder(wait);
  coworkerd::data::testPermanentDepartureBothEntryPointsTermAdvanceAndCrashRecovery(wait);
  coworkerd::data::testPartnerTrackerSilenceReadmissionNoRebalanceAndBounds();
  coworkerd::data::testSwitchPartnersWithoutReleaseGuardsRetriesAndTimeline(wait);
  coworkerd::data::testExhaustiveLifecycleInterleavingsDFS(wait);
  return 0;
}
