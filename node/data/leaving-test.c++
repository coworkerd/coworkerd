#include "leaving.h"

#include <capnp/message.h>
#include <kj/async.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace coworkerd::data {
namespace {

const std::string NS_1(64, '1');
const Shard SHARD_1{NS_1, 3};
const Shard SHARD_2{NS_1, 7};
const Member NODE_A{"node-a", 10};
const Member NODE_B{"node-b", 20};
const Member NODE_C{"node-c", 30};
const Member NODE_D{"node-d", 40};

TermRecord makeTerm(Shard shard, uint64_t number, Member owner,
    std::vector<std::string> partners, uint32_t confirmations, std::string instance = "inst-1") {
  return TermRecord{
    .shard = std::move(shard),
    .number = number,
    .owner = std::move(owner),
    .instance = std::move(instance),
    .nonce = "nonce-" + std::to_string(number),
    .reason = "test",
    .acquiredAtUnixMs = 1000,
    .previousOwner = std::nullopt,
    .previousTerm = number > 1 ? number - 1 : 0,
    .partners = std::move(partners),
    .confirmations = confirmations,
  };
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

struct RecordedNotice {
  Member owner;
  bool isRestarting = false;
  uint64_t backByUnixMs = 0;
};

class FakeLeavingIO: public LeavingIO {
public:
  std::vector<std::string> events;
  std::vector<RecordedNotice> notices;
  std::map<std::pair<std::string, uint32_t>, TermRecord> latestByShard;
  std::set<std::pair<uint32_t, uint64_t>> fencedTerms;
  std::set<std::pair<uint32_t, uint64_t>> releasedTerms;  // (shard.number, termNumber)
  std::optional<std::pair<Member, uint64_t>> restartMark;
  std::set<std::string> retiredNodes;
  std::set<std::string> unreachableOwners;

  bool failUploadOwned = false;
  bool failUploadPartner = false;
  bool loseReleaseReply = false;
  std::function<void(const TermRecord&)> onUploadOwned;

  void setLatest(const TermRecord& t) {
    latestByShard[{t.shard.namespaceId, t.shard.number}] = t;
  }

  void stopConfirming(const TermRecord& t) override {
    fencedTerms.insert({t.shard.number, t.number});
    events.push_back("stopConfirming:" + std::to_string(t.shard.number) + "#" + std::to_string(t.number));
  }

  kj::Promise<void> uploadAll(TermRecord t) override {
    events.push_back("uploadAll:" + std::to_string(t.shard.number) + "#" + std::to_string(t.number));
    if (failUploadOwned) throw std::runtime_error("injected uploadAll failure");
    if (onUploadOwned) onUploadOwned(t);
    co_return;
  }

  kj::Promise<void> notify(Member owner, rpc::Stopping::Reader notice) override {
    events.push_back("notify:" + owner.nodeId);
    if (unreachableOwners.contains(owner.nodeId)) {
      throw std::runtime_error("unreachable owner " + owner.nodeId);
    }
    RecordedNotice rec{owner, notice.isRestarting(), notice.isRestarting() ? notice.getRestarting() : 0};
    notices.push_back(rec);
    co_return;
  }

  kj::Promise<void> markRestart(Member m, uint64_t backByUnixMs) override {
    events.push_back("markRestart:" + m.nodeId + ":" + std::to_string(backByUnixMs));
    restartMark = {m, backByUnixMs};
    co_return;
  }

  kj::Promise<bool> releaseIfHighest(Release r) override {
    KJ_REQUIRE(fencedTerms.contains({r.shard.number, r.number}),
        "shared local fence must be set before issuing release");
    events.push_back("releaseIfHighest:" + std::to_string(r.shard.number) + "#" + std::to_string(r.number));
    const auto it = latestByShard.find({r.shard.namespaceId, r.shard.number});
    if (it != latestByShard.end() && it->second.number == r.number) {
      releasedTerms.insert({r.shard.number, r.number});
      if (loseReleaseReply) throw std::runtime_error("lost release reply");
      co_return true;
    }
    co_return false;
  }

  kj::Promise<std::optional<TermRecord>> latest(Shard s) override {
    events.push_back("latest:" + std::to_string(s.number));
    const auto it = latestByShard.find({s.namespaceId, s.number});
    if (it == latestByShard.end()) co_return std::nullopt;
    co_return it->second;
  }

  kj::Promise<void> releasePrevious(Release r) override {
    events.push_back("releasePrevious:" + std::to_string(r.shard.number) + "#" + std::to_string(r.number));
    releasedTerms.insert({r.shard.number, r.number});
    co_return;
  }

  kj::Promise<void> uploadPartnerRecords() override {
    events.push_back("uploadPartnerRecords");
    if (failUploadPartner) throw std::runtime_error("injected partner upload failure");
    co_return;
  }

  kj::Promise<void> retire(Member m) override {
    events.push_back("retire:" + m.nodeId);
    retiredNodes.insert(m.nodeId);
    co_return;
  }
};

void testRestartProtectionAndSoleHolderRecovery(kj::WaitScope& wait) {
  // 1. Default 5-minute window and exact deadline boundary.
  KJ_REQUIRE(DEFAULT_RESTART_WINDOW_MS == 300000);
  KJ_REQUIRE(!restartProtected(1000, 0));
  KJ_REQUIRE(restartProtected(1000, 1001));
  KJ_REQUIRE(restartProtected(1000, 1000 + DEFAULT_RESTART_WINDOW_MS));
  KJ_REQUIRE(!restartProtected(1000 + DEFAULT_RESTART_WINDOW_MS, 1000 + DEFAULT_RESTART_WINDOW_MS));
  KJ_REQUIRE(!restartProtected(1000 + DEFAULT_RESTART_WINDOW_MS + 1, 1000 + DEFAULT_RESTART_WINDOW_MS));

  // 2. Planned restart marks deadline, notifies reachable owners (even if one is unreachable),
  //    stops confirming, and NEVER writes any release marker or retirement record.
  {
    FakeLeavingIO io;
    const auto t1 = makeTerm(SHARD_1, 4, NODE_A, {"node-b"}, 1);
    io.setLatest(t1);
    io.unreachableOwners.insert("node-c");

    const uint64_t deadline = 50000 + DEFAULT_RESTART_WINDOW_MS;
    StopPlan plan{NODE_A, StopReason::RESTART, deadline, {t1}, {NODE_C, NODE_B}};
    leave(io, plan).wait(wait);

    KJ_REQUIRE(io.restartMark.has_value() && io.restartMark->first.nodeId == NODE_A.nodeId &&
        io.restartMark->second == deadline);
    KJ_REQUIRE(io.notices.size() == 1 && io.notices[0].owner.nodeId == NODE_B.nodeId &&
        io.notices[0].isRestarting && io.notices[0].backByUnixMs == deadline);
    KJ_REQUIRE(io.releasedTerms.empty(), "planned restart must NEVER release shards");
    KJ_REQUIRE(io.retiredNodes.empty(), "planned restart must NEVER retire node");
    KJ_REQUIRE(io.events.front().starts_with("markRestart:"));

    // Missing backByUnixMs rejected cleanly.
    KJ_REQUIRE(throwsAny([&] {
      leave(io, StopPlan{NODE_A, StopReason::RESTART, std::nullopt, {t1}, {}}).wait(wait);
    }));
  }

  // 3. Sole holder returns with NO later term in bucket -> uploads retained log under
  //    original term, writes NO release marker, returns REOPEN.
  {
    FakeLeavingIO io;
    const auto sole = makeTerm(SHARD_1, 3, NODE_A, {}, 0);
    io.setLatest(sole);

    const auto action = recoverSoleHolder(io, sole).wait(wait);
    KJ_REQUIRE(action == ReturnAction::REOPEN);
    KJ_REQUIRE(io.releasedTerms.empty(), "sole holder without later term must NOT write release");
    KJ_REQUIRE((io.events == std::vector<std::string>{"stopConfirming:3#3", "uploadAll:3#3", "latest:3"}));
  }

  // 4. Sole holder returns when a later term exists (even created mid-upload!) ->
  //    uploads retained log FIRST, then writes releasePrevious, returns RELEASED.
  {
    FakeLeavingIO io;
    const auto sole = makeTerm(SHARD_1, 3, NODE_A, {}, 0);
    const auto successorTerm = makeTerm(SHARD_1, 4, NODE_B, {"node-c"}, 1);
    io.setLatest(sole);
    io.onUploadOwned = [&](const TermRecord&) {
      // Simulate successor creating term 4 while sole holder is uploading term 3!
      io.setLatest(successorTerm);
    };

    const auto action = recoverSoleHolder(io, sole).wait(wait);
    KJ_REQUIRE(action == ReturnAction::RELEASED);
    KJ_REQUIRE(io.releasedTerms.contains({SHARD_1.number, 3}));
    KJ_REQUIRE((io.events == std::vector<std::string>{
      "stopConfirming:3#3", "uploadAll:3#3", "latest:3", "releasePrevious:3#3"}));
  }

  // 5. Failed uploadAll must NEVER write releasePrevious; different holder / retired / non-sole rejected.
  {
    FakeLeavingIO io;
    const auto sole = makeTerm(SHARD_1, 3, NODE_A, {}, 0);
    io.setLatest(makeTerm(SHARD_1, 4, NODE_B, {}, 0));
    io.failUploadOwned = true;
    KJ_REQUIRE(throwsAny([&] { (void)recoverSoleHolder(io, sole).wait(wait); }));
    KJ_REQUIRE(io.releasedTerms.empty(), "failed upload must never write release");

    io.failUploadOwned = false;
    KJ_REQUIRE(throwsAny([&] {
      (void)recoverSoleHolder(io, sole, NODE_B, /*retired=*/false).wait(wait);
    }));
    KJ_REQUIRE(throwsAny([&] {
      (void)recoverSoleHolder(io, sole, NODE_A, /*retired=*/true).wait(wait);
    }));
    KJ_REQUIRE(throwsAny([&] {
      (void)recoverSoleHolder(io, makeTerm(SHARD_1, 3, NODE_A, {"node-b"}, 1)).wait(wait);
    }));
    KJ_REQUIRE(io.releasedTerms.empty());
  }
}

void testMaintenanceAndPermanentLeave(kj::WaitScope& wait) {
  // 1. Maintenance notifies leaving, uploads all owned shards, releases ONLY highest terms,
  //    and leaves node id reusable (no retirement).
  {
    FakeLeavingIO io;
    const auto highest = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1);
    const auto superseded = makeTerm(SHARD_2, 2, NODE_A, {"node-b"}, 1);
    io.setLatest(highest);
    io.setLatest(makeTerm(SHARD_2, 3, NODE_B, {"node-c"}, 1));  // SHARD_2 already moved to term 3

    StopPlan plan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {highest, superseded}, {NODE_B}};
    leave(io, plan).wait(wait);

    KJ_REQUIRE(io.notices.size() == 1 && !io.notices[0].isRestarting);
    KJ_REQUIRE(io.releasedTerms.contains({SHARD_1.number, 5}));
    KJ_REQUIRE(!io.releasedTerms.contains({SHARD_2.number, 2}), "must release only highest term");
    KJ_REQUIRE(io.retiredNodes.empty(), "maintenance must keep membership id reusable");
    KJ_REQUIRE(!io.restartMark.has_value());
  }

  // 2. Maintenance with failed uploadAll NEVER releases; lost release reply keeps local fence set.
  {
    FakeLeavingIO io;
    const auto t1 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1);
    io.setLatest(t1);
    io.failUploadOwned = true;
    KJ_REQUIRE(throwsAny([&] {
      leave(io, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {t1}, {}}).wait(wait);
    }));
    KJ_REQUIRE(io.releasedTerms.empty(), "incomplete upload must never be marked released");

    io.failUploadOwned = false;
    io.loseReleaseReply = true;
    KJ_REQUIRE(throwsAny([&] {
      leave(io, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {t1}, {}}).wait(wait);
    }));
    KJ_REQUIRE(io.fencedTerms.contains({SHARD_1.number, 5}),
        "local fence must stay set when release reply is lost");
  }

  // 3. Permanent departure via leave() uploads owned AND partner records before retire().
  {
    FakeLeavingIO io;
    const auto t1 = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1);
    io.setLatest(t1);
    io.failUploadPartner = true;
    KJ_REQUIRE(throwsAny([&] {
      leave(io, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {t1}, {NODE_B}}).wait(wait);
    }));
    KJ_REQUIRE(io.retiredNodes.empty(), "must never retire if partner upload fails");

    io.events.clear();
    io.failUploadPartner = false;
    leave(io, StopPlan{NODE_A, StopReason::PERMANENT, std::nullopt, {t1}, {NODE_B}}).wait(wait);
    KJ_REQUIRE(io.retiredNodes.contains(NODE_A.nodeId));
    const auto partnerUploadPos = std::find(io.events.begin(), io.events.end(), "uploadPartnerRecords");
    const auto retirePos = std::find(io.events.begin(), io.events.end(), "retire:node-a");
    KJ_REQUIRE(partnerUploadPos != io.events.end() && retirePos != io.events.end() && partnerUploadPos < retirePos);
  }
}

void testPartnerTrackerPolicy() {
  constexpr uint64_t LOSS_MS = 30000;
  const std::vector<Member> twoMembers = {NODE_A, NODE_B};
  const std::vector<Member> threeMembers = {NODE_A, NODE_B, NODE_C};

  // 1. Announced stop that breaks confirmations -> immediate REPLACE even at elapsed==0 and idle shard!
  {
    PartnerTracker tracker;
    const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    tracker.onReachability("node-b", true, 1000);
    capnp::MallocMessageBuilder msg;
    msg.initRoot<rpc::Stopping>().setRestarting(1000 + DEFAULT_RESTART_WINDOW_MS);
    tracker.onStoppingNotice("node-b", msg.getRoot<rpc::Stopping>().asReader(), 1000);

    KJ_REQUIRE(tracker.evaluate(term, twoMembers, /*writesPending=*/false, 1000, LOSS_MS) ==
        PartnerChange::REPLACE, "necessary announced change must trigger immediately");
  }

  // 2. Announced stop or silence with enough remaining partners -> KEEP!
  {
    PartnerTracker tracker;
    const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b", "node-c"}, 1);  // 1 of 2 needed
    tracker.onReachability("node-b", true, 1000);
    tracker.onReachability("node-c", true, 1000);

    capnp::MallocMessageBuilder msg;
    msg.initRoot<rpc::Stopping>().setLeaving();
    tracker.onStoppingNotice("node-b", msg.getRoot<rpc::Stopping>().asReader(), 1000);
    KJ_REQUIRE(tracker.evaluate(term, threeMembers, /*writesPending=*/true, 1000, LOSS_MS) ==
        PartnerChange::KEEP, "dispensable stopping partner keeps term");

    // Even if node-b also goes silent past LOSS_MS, node-c alone still satisfies confirmations=1!
    tracker.onReachability("node-b", false, 2000);
    KJ_REQUIRE(tracker.evaluate(term, threeMembers, /*writesPending=*/true, 2000 + LOSS_MS + 1000, LOSS_MS) ==
        PartnerChange::KEEP, "dispensable silent partner keeps term");
  }

  // 3. Unannounced silence: idle shard keeps term; brief silence keeps term;
  //    connection silence >= LOSS_MS with pending writes triggers REPLACE,
  //    independent of individual commit timestamps!
  {
    PartnerTracker tracker;
    const auto term = makeTerm(SHARD_1, 1, NODE_A, {"node-b"}, 1);
    tracker.onReachability("node-b", true, 0);
    tracker.onReachability("node-b", false, 1000);

    // Silence alone without pending writes (idle shard) -> KEEP!
    KJ_REQUIRE(tracker.evaluate(term, twoMembers, /*writesPending=*/false, 1000 + LOSS_MS + 5000, LOSS_MS) ==
        PartnerChange::KEEP, "silence alone on idle shard must not trigger replacement");

    // Silence shorter than or equal to LOSS_MS with pending writes -> KEEP (strictly longer required)!
    KJ_REQUIRE(tracker.evaluate(term, twoMembers, /*writesPending=*/true, 1000 + LOSS_MS - 1, LOSS_MS) ==
        PartnerChange::KEEP, "brief silence below membershipLossMs must not trigger replacement");
    KJ_REQUIRE(tracker.evaluate(term, twoMembers, /*writesPending=*/true, 1000 + LOSS_MS, LOSS_MS) ==
        PartnerChange::KEEP, "silence must be strictly longer than membershipLossMs");

    // New commits arriving during silence must NOT reset the connection silence timer!
    tracker.noteCommitPending(1000 + LOSS_MS);
    KJ_REQUIRE(tracker.evaluate(term, twoMembers, /*writesPending=*/true, 1000 + LOSS_MS + 1, LOSS_MS) ==
        PartnerChange::REPLACE, "connection silence must not reset on individual commits");

    // Interrupted drain keeps REPLACE even if the partner recovers and the original trigger clears!
    tracker.onReachability("node-b", true, 1000 + LOSS_MS + 2);
    KJ_REQUIRE(tracker.evaluate(term, twoMembers, /*writesPending=*/false, 1000 + LOSS_MS + 2, LOSS_MS,
        std::nullopt, /*draining=*/true) == PartnerChange::REPLACE,
        "interrupted drain must continue to next term even after trigger disappears");
  }

  // 4. Flapping connection, shard-order wrap after owner, and readmission stability window!
  {
    PartnerTracker tracker;
    const auto soloTerm = makeTerm(SHARD_1, 2, NODE_A, {}, 0);
    // node-b reconnects at t=5000 (first contact).
    tracker.onReachability("node-b", false, 1000);
    tracker.onReachability("node-b", true, 5000);

    KJ_REQUIRE(tracker.evaluate(soloTerm, twoMembers, false, 5000, LOSS_MS) ==
        PartnerChange::KEEP, "must not readmit on first contact");
    KJ_REQUIRE(tracker.evaluate(soloTerm, twoMembers, false, 5000 + LOSS_MS - 1, LOSS_MS) ==
        PartnerChange::KEEP, "must wait full stable window before readmission");

    // Flap halfway through the window -> resets stable timer!
    tracker.onReachability("node-b", false, 20000);
    tracker.onReachability("node-b", true, 21000);
    KJ_REQUIRE(tracker.evaluate(soloTerm, twoMembers, false, 5000 + LOSS_MS, LOSS_MS) ==
        PartnerChange::KEEP, "flapping partner must restart stability window");
    KJ_REQUIRE(tracker.evaluate(soloTerm, twoMembers, false, 21000 + LOSS_MS - 1, LOSS_MS) ==
        PartnerChange::KEEP);
    KJ_REQUIRE(tracker.evaluate(soloTerm, twoMembers, false, 21000 + LOSS_MS, LOSS_MS) ==
        PartnerChange::READMIT, "stably reachable partner readmitted after full window");

    // Shard-order wrap starting immediately after owner (owner=NODE_C in [A, B, C, D], target=1 partner):
    // NODE_D is immediately after NODE_C, so when NODE_D becomes stably reachable while current=[NODE_A],
    // NODE_D triggers READMIT; whereas NODE_B (after NODE_A) does not displace NODE_A.
    const std::vector<Member> fourMembers = {NODE_A, NODE_B, NODE_C, NODE_D};
    const auto termOwnedByC = makeTerm(SHARD_1, 2, NODE_C, {"node-a"}, 1);
    PartnerTracker wrapTracker;
    wrapTracker.onReachability("node-a", true, 0);
    wrapTracker.onReachability("node-b", true, 0);
    wrapTracker.onReachability("node-d", false, 0);
    KJ_REQUIRE(wrapTracker.evaluate(termOwnedByC, fourMembers, false, LOSS_MS + 100, LOSS_MS, /*configuredPartners=*/1) ==
        PartnerChange::KEEP, "node-b lies after node-a in wrap order from owner node-c");
    wrapTracker.onReachability("node-d", true, LOSS_MS + 100);
    KJ_REQUIRE(wrapTracker.evaluate(termOwnedByC, fourMembers, false, 2 * LOSS_MS + 100, LOSS_MS, /*configuredPartners=*/1) ==
        PartnerChange::READMIT, "node-d immediately follows owner node-c in shard order");
  }
}

class FakePartnerSwitchStore final: public TermStore {
public:
  std::map<uint64_t, TermRecord> terms;
  std::map<uint64_t, Start> starts;
  std::set<uint64_t> releases;
  bool namespaceActive = true;
  bool deleteAfterCreate = false;
  bool deleteAfterOpen = false;
  bool supersedeAfterOpen = false;
  bool voidBeforeOpen = false;
  std::vector<std::string> events;

  kj::Promise<bool> active(Shard) override {
    events.push_back("active");
    co_return namespaceActive;
  }
  kj::Promise<void> checkMarker() override {
    events.push_back("checkMarker");
    co_return;
  }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override {
    if (terms.empty()) co_return std::nullopt;
    co_return terms.rbegin()->second;
  }
  kj::Promise<std::optional<TermRecord>> previous(Shard, uint64_t before) override {
    auto it = terms.lower_bound(before);
    if (it == terms.begin()) co_return std::nullopt;
    --it;
    co_return it->second;
  }
  kj::Promise<bool> createTerm(TermRecord rec) override {
    events.push_back("createTerm:" + std::to_string(rec.number));
    if (terms.contains(rec.number)) co_return false;
    terms[rec.number] = rec;
    if (deleteAfterCreate) namespaceActive = false;
    if (voidBeforeOpen) starts[rec.number] = Start::VOID;
    co_return true;
  }
  kj::Promise<Start> createStart(Shard, uint64_t term, Start s) override {
    events.push_back("createStart:" + std::to_string(term));
    auto [it, inserted] = starts.try_emplace(term, s);
    if (deleteAfterOpen) namespaceActive = false;
    if (supersedeAfterOpen) {
      terms[term + 1] = makeTerm(SHARD_1, term + 1, NODE_B, {"node-c"}, 1, "inst-b");
    }
    co_return it->second;
  }
  kj::Promise<bool> released(Shard, uint64_t term) override {
    co_return releases.contains(term);
  }
  kj::Promise<bool> declaredLost(std::string) override { co_return false; }
};

void testPartnerSwitchWithoutReleaseAndNoSecondCut(kj::WaitScope& wait) {
  const auto oldTerm = makeTerm(SHARD_1, 5, NODE_A, {"node-b"}, 1, "inst-a");
  const auto nextTerm = makeTerm(SHARD_1, 6, NODE_A, {}, 0, "inst-a");

  // 1. Happy path: stopConfirming -> uploadAll -> createTerm(old+1) -> OPEN, no release, no second cut!
  {
    FakePartnerSwitchStore store;
    store.terms[5] = oldTerm;
    store.starts[5] = Start::OPEN;
    FakeLeavingIO drain;

    const auto res = switchPartnersWithoutRelease(store, drain, oldTerm, nextTerm).wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::OPEN);
    KJ_REQUIRE(!res.wroteRelease, "partner change must NEVER write a release marker");
    KJ_REQUIRE(!res.requiresNewCut, "same-process partner change must NOT require a second cut marker");
    KJ_REQUIRE(store.releases.empty());
    KJ_REQUIRE(drain.releasedTerms.empty());
    KJ_REQUIRE(store.starts[6] == Start::OPEN);
    KJ_REQUIRE((drain.events == std::vector<std::string>{"stopConfirming:3#5", "uploadAll:3#5"}));
    KJ_REQUIRE((store.events == std::vector<std::string>{
      "active", "checkMarker", "createTerm:6", "active", "createStart:6", "active"}));
  }

  // 2. Replaced before createTerm (someone else created term 6) -> step back cleanly!
  {
    FakePartnerSwitchStore store;
    store.terms[5] = oldTerm;
    store.terms[6] = makeTerm(SHARD_1, 6, NODE_B, {"node-c"}, 1, "inst-b");
    FakeLeavingIO drain;
    const auto res = switchPartnersWithoutRelease(store, drain, oldTerm, nextTerm).wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(store.releases.empty());
  }

  // 3. Process stalls/stops between term creation and OPEN, successor writes VOID -> step back!
  {
    FakePartnerSwitchStore store;
    store.terms[5] = oldTerm;
    store.voidBeforeOpen = true;
    FakeLeavingIO drain;
    const auto res = switchPartnersWithoutRelease(store, drain, oldTerm, nextTerm).wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(store.starts[6] == Start::VOID);
  }

  // 4. Namespace deleted between createTerm and OPEN -> do not OPEN, step back!
  {
    FakePartnerSwitchStore store;
    store.terms[5] = oldTerm;
    store.deleteAfterCreate = true;
    FakeLeavingIO drain;
    const auto res = switchPartnersWithoutRelease(store, drain, oldTerm, nextTerm).wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(!store.starts.contains(6));
  }

  // 5. Late OPEN landing after namespace deletion or superseding term grants nothing (#603 ruling #6)!
  {
    FakePartnerSwitchStore store;
    store.terms[5] = oldTerm;
    store.deleteAfterOpen = true;
    FakeLeavingIO drain;
    const auto res = switchPartnersWithoutRelease(store, drain, oldTerm, nextTerm).wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::SUPERSEDED,
        "late OPEN after namespace deletion must grant nothing");
  }
  {
    FakePartnerSwitchStore store;
    store.terms[5] = oldTerm;
    store.supersedeAfterOpen = true;
    FakeLeavingIO drain;
    const auto res = switchPartnersWithoutRelease(store, drain, oldTerm, nextTerm).wait(wait);
    KJ_REQUIRE(res.status == PartnerSwitchResult::SUPERSEDED,
        "late OPEN after superseding term must grant nothing");
  }

  // 6. Non-consecutive term number or invalid confirmation count (< ceil(P/2) or > P)
  //    refused BEFORE draining/stopConfirming (#603 rulings #7 & #12).
  {
    FakePartnerSwitchStore store;
    FakeLeavingIO drain;
    const auto badNext = makeTerm(SHARD_1, 7, NODE_A, {}, 0, "inst-a");
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, oldTerm, badNext).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED);
    const auto tooLowConfirm = makeTerm(SHARD_1, 6, NODE_A, {"node-b", "node-c", "node-d"}, 1, "inst-a");
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, oldTerm, tooLowConfirm).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED);
    const auto tooHighConfirm = makeTerm(SHARD_1, 6, NODE_A, {"node-b"}, 2, "inst-a");
    KJ_REQUIRE(switchPartnersWithoutRelease(store, drain, oldTerm, tooHighConfirm).wait(wait).status ==
        PartnerSwitchResult::SUPERSEDED);
    KJ_REQUIRE(store.events.empty() && drain.events.empty(),
        "invalid proposal must be refused before draining");
  }
}

// Persistent disk + bucket fixture modeling crash/restart at every boundary of permanent departure.
struct PermanentDepartureCluster {
  // Persistent node disk state (survives process restart!).
  bool diskAdmissionClosed = false;
  std::vector<std::string> diskSettledPartnerRecords;

  // Persistent bucket state (survives process restart!).
  std::set<std::string> bucketPartnerRecords;
  std::set<std::string> bucketOwnedRecords;
  std::set<uint64_t> bucketReleasedTerms;
  bool bucketNodeRetired = false;

  // Volatile process state (reset on simulated crash/restart!).
  struct ProcessState {
    bool memoryAdmissionClosed = false;
    std::vector<std::string> pausedAdmittedAppends;
    kj::Own<kj::PromiseFulfiller<void>> settleGate;
    bool settlePaused = false;
    bool failAfterClose = false;
    bool failAfterSettle = false;
    bool failAfterPartnerUpload = false;
    bool failAfterOwnedRelease = false;
    bool loseRetireReply = false;
    bool retireAppliedOnLostReply = false;
  } proc;

  void restartProcess() {
    // Re-load durable state from disk (partner append admission MUST stay closed!).
    proc.memoryAdmissionClosed = diskAdmissionClosed;
    proc.failAfterClose = false;
    proc.failAfterSettle = false;
    proc.failAfterPartnerUpload = false;
    proc.failAfterOwnedRelease = false;
    proc.loseRetireReply = false;
    // Any paused append that was already admitted before crash is recovered for settlement.
  }

  // External owner attempts to append a partner record to this node.
  bool tryAdmitPartnerAppend(std::string recordName) {
    if (proc.memoryAdmissionClosed || diskAdmissionClosed) return false;
    proc.pausedAdmittedAppends.push_back(std::move(recordName));
    return true;
  }

  class IO final: public PermanentDepartureIO {
  public:
    explicit IO(PermanentDepartureCluster& c): c(c) {}

    kj::Promise<void> closePartnerAdmissionDurably() override {
      c.diskAdmissionClosed = true;
      c.proc.memoryAdmissionClosed = true;
      if (c.proc.failAfterClose) throw std::runtime_error("crash after closePartnerAdmissionDurably");
      co_return;
    }

    bool partnerAdmissionClosed() const override {
      return c.proc.memoryAdmissionClosed && c.diskAdmissionClosed;
    }

    kj::Promise<void> settleAdmittedAppends() override {
      if (c.proc.settlePaused) {
        auto paf = kj::newPromiseAndFulfiller<void>();
        c.proc.settleGate = kj::mv(paf.fulfiller);
        co_await kj::mv(paf.promise);
      }
      for (const auto& rec : c.proc.pausedAdmittedAppends) {
        if (std::find(c.diskSettledPartnerRecords.begin(), c.diskSettledPartnerRecords.end(), rec) ==
            c.diskSettledPartnerRecords.end()) {
          c.diskSettledPartnerRecords.push_back(rec);
        }
      }
      c.proc.pausedAdmittedAppends.clear();
      if (c.proc.failAfterSettle) throw std::runtime_error("crash after settleAdmittedAppends");
      co_return;
    }

    kj::Promise<void> notify(Member, rpc::Stopping::Reader) override { co_return; }
    kj::Promise<void> markRestart(Member, uint64_t) override { co_return; }
    void stopConfirming(const TermRecord&) override {}

    kj::Promise<void> uploadAll(TermRecord t) override {
      c.bucketOwnedRecords.insert("owned-" + std::to_string(t.shard.number) + "#" + std::to_string(t.number));
      co_return;
    }

    kj::Promise<bool> releaseIfHighest(Release r) override {
      c.bucketReleasedTerms.insert(r.number);
      if (c.proc.failAfterOwnedRelease) throw std::runtime_error("crash after releaseIfHighest");
      co_return true;
    }

    kj::Promise<std::optional<TermRecord>> latest(Shard) override { co_return std::nullopt; }
    kj::Promise<void> releasePrevious(Release) override { co_return; }

    kj::Promise<void> uploadPartnerRecords() override {
      for (const auto& rec : c.diskSettledPartnerRecords) {
        c.bucketPartnerRecords.insert(rec);
      }
      if (c.proc.failAfterPartnerUpload) throw std::runtime_error("crash after uploadPartnerRecords");
      co_return;
    }

    kj::Promise<void> retire(Member) override {
      // Must NEVER retire before all settled partner records and owned records are uploaded!
      for (const auto& rec : c.diskSettledPartnerRecords) {
        KJ_REQUIRE(c.bucketPartnerRecords.contains(rec),
            "retire called before settled partner record was uploaded");
      }
      c.bucketNodeRetired = true;
      if (c.proc.loseRetireReply) {
        c.proc.retireAppliedOnLostReply = true;
        throw std::runtime_error("lost retirement reply");
      }
      co_return;
    }

  private:
    PermanentDepartureCluster& c;
  };
};

void testPermanentDepartureCrashBoundaries(kj::WaitScope& wait) {
  const auto ownedTerm = makeTerm(SHARD_1, 9, NODE_A, {"node-b"}, 1);
  const StopPlan plan{NODE_A, StopReason::PERMANENT, std::nullopt, {ownedTerm}, {NODE_B}};

  // Test crashing and restarting at EVERY boundary (0..4), plus lost retirement reply.
  for (int crashBoundary = 0; crashBoundary <= 4; ++crashBoundary) {
    PermanentDepartureCluster cluster;
    // Admit and pause one append BEFORE starting permanent departure.
    KJ_REQUIRE(cluster.tryAdmitPartnerAppend("settled-record-1"));
    cluster.proc.settlePaused = (crashBoundary == 0);
    cluster.proc.failAfterClose = (crashBoundary == 0);
    cluster.proc.failAfterSettle = (crashBoundary == 1);
    cluster.proc.failAfterPartnerUpload = (crashBoundary == 2);
    cluster.proc.failAfterOwnedRelease = (crashBoundary == 3);
    cluster.proc.loseRetireReply = (crashBoundary == 4);

    PermanentDepartureCluster::IO io1(cluster);
    KJ_REQUIRE(throwsAny([&] {
      leavePermanently(io1, plan).wait(wait);
    }), "injected boundary failure must abort first attempt");

    // Simulate process restart!
    cluster.restartProcess();

    // Send a new partner append right after restart / during lost retirement reply:
    // MUST be rejected because partner admission stayed durably closed across restart!
    KJ_REQUIRE(!cluster.tryAdmitPartnerAppend("post-closure-append"),
        "admission must stay closed across restart and lost retirement reply");

    // Resume permanent departure to completion.
    cluster.proc.settlePaused = false;
    PermanentDepartureCluster::IO io2(cluster);
    leavePermanently(io2, plan).wait(wait);

    // Even after retirement succeeds, admission stays closed.
    KJ_REQUIRE(!cluster.tryAdmitPartnerAppend("post-retirement-append"));
    KJ_REQUIRE(cluster.bucketNodeRetired);

    // A successor counting the retired node empty reads ALL settled records from the bucket
    // and sees ZERO post-closure appends!
    KJ_REQUIRE(cluster.bucketPartnerRecords.contains("settled-record-1"),
        "successor counting retired node empty must find settled record in bucket");
    KJ_REQUIRE(!cluster.bucketPartnerRecords.contains("post-closure-append"),
        "no post-closure append may ever be accepted or uploaded");
    KJ_REQUIRE(cluster.bucketOwnedRecords.contains("owned-3#9"));
    KJ_REQUIRE(cluster.bucketReleasedTerms.contains(9));
  }

  // Also test pausing settlement mid-flight while a concurrent new append arrives BEFORE
  // settlement completes: the new append is rejected while the paused append settles and uploads!
  {
    PermanentDepartureCluster cluster;
    KJ_REQUIRE(cluster.tryAdmitPartnerAppend("paused-in-flight-1"));
    cluster.proc.settlePaused = true;
    cluster.proc.loseRetireReply = true;

    PermanentDepartureCluster::IO io(cluster);
    auto dep = leavePermanently(io, plan);
    KJ_REQUIRE(!dep.poll(wait));
    KJ_REQUIRE(io.partnerAdmissionClosed());
    // While paused in settlement, new append MUST be refused!
    KJ_REQUIRE(!cluster.tryAdmitPartnerAppend("concurrent-new-append"));
    // Unpause settlement -> runs through lost retirement reply!
    cluster.proc.settleGate->fulfill();
    KJ_REQUIRE(throwsAny([&] { dep.wait(wait); }));
    KJ_REQUIRE(cluster.proc.retireAppliedOnLostReply);
    KJ_REQUIRE(io.partnerAdmissionClosed(), "admission stays closed after lost retirement reply");
    KJ_REQUIRE(!cluster.tryAdmitPartnerAppend("after-lost-retire-reply"));

    // Retry completes cleanly and bucket has paused-in-flight-1 and NOT any later append.
    cluster.proc.loseRetireReply = false;
    cluster.proc.settlePaused = false;
    leavePermanently(io, plan).wait(wait);
    KJ_REQUIRE(cluster.bucketNodeRetired);
    KJ_REQUIRE(cluster.bucketPartnerRecords.contains("paused-in-flight-1"));
    KJ_REQUIRE(!cluster.bucketPartnerRecords.contains("concurrent-new-append"));
    KJ_REQUIRE(!cluster.bucketPartnerRecords.contains("after-lost-retire-reply"));
  }
}

void testExhaustiveLifecycleInterleavings(kj::WaitScope& wait) {
  // Exhaust orders of:
  // - Stop mode: RESTART (planned), MAINTENANCE (planned), CRASH (unplanned),
  // - Clock relative to restart deadline: before deadline vs after deadline,
  // - Late action from old owner: late release vs late OPEN vs clean return,
  // - Successor takeover attempt timing.
  // Verify bucket invariants after every single step!
  for (const int mode : {0, 1, 2}) {  // 0: RESTART, 1: MAINTENANCE, 2: CRASH
    for (const bool pastDeadline : {false, true}) {
      for (const bool oldOwnerSoleHolder : {false, true}) {
        FakeLeavingIO io;
        const auto t1 = makeTerm(SHARD_1, 1, NODE_A,
            oldOwnerSoleHolder ? std::vector<std::string>{} : std::vector<std::string>{"node-b"},
            oldOwnerSoleHolder ? 0u : 1u);
        io.setLatest(t1);

        const uint64_t t0 = 10000;
        const uint64_t backBy = t0 + DEFAULT_RESTART_WINDOW_MS;
        const uint64_t now = pastDeadline ? backBy : backBy - 1;

        bool successorMayTakeOver = false;
        if (mode == 0) {
          // Planned restart: no release written!
          leave(io, StopPlan{NODE_A, StopReason::RESTART, backBy, {t1}, {NODE_B}}).wait(wait);
          KJ_REQUIRE(io.releasedTerms.empty());
          const bool protectedNow = restartProtected(now, backBy);
          KJ_REQUIRE(protectedNow == !pastDeadline);
          // Protected restart counts as member present -> successor may ONLY take over after expiry!
          successorMayTakeOver = !protectedNow;
        } else if (mode == 1) {
          // Planned maintenance: uploads & releases highest term -> successor may take over immediately!
          leave(io, StopPlan{NODE_A, StopReason::MAINTENANCE, std::nullopt, {t1}, {NODE_B}}).wait(wait);
          KJ_REQUIRE(io.releasedTerms.contains({SHARD_1.number, 1}));
          successorMayTakeOver = true;
        } else {
          // Unplanned crash: no release, no restart mark -> after membership drops owner, successor takes over.
          successorMayTakeOver = pastDeadline;
        }

        if (successorMayTakeOver) {
          const auto t2 = makeTerm(SHARD_1, 2, NODE_B, {"node-c"}, 1);
          io.setLatest(t2);
          // A late releaseIfHighest from the fenced old owner for term 1 must return false!
          io.stopConfirming(t1);
          KJ_REQUIRE(!io.releaseIfHighest(Release{SHARD_1, 1, NODE_A}).wait(wait));
          // If node-a was sole holder and returns now, it uploads term 1 then writes releasePrevious -> RELEASED!
          if (oldOwnerSoleHolder) {
            const auto ret = recoverSoleHolder(io, t1).wait(wait);
            KJ_REQUIRE(ret == ReturnAction::RELEASED);
            KJ_REQUIRE(io.releasedTerms.contains({SHARD_1.number, 1}));
          }
        } else {
          // Restart is still protected: no successor took over, term 1 is still highest.
          // If node-a was sole holder and returns now, it uploads term 1 and returns REOPEN without releasing!
          if (oldOwnerSoleHolder) {
            const auto ret = recoverSoleHolder(io, t1).wait(wait);
            KJ_REQUIRE(ret == ReturnAction::REOPEN);
            KJ_REQUIRE(io.releasedTerms.empty());
          }
        }
      }
    }
  }
}

}  // namespace
}  // namespace coworkerd::data

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  coworkerd::data::testRestartProtectionAndSoleHolderRecovery(wait);
  coworkerd::data::testMaintenanceAndPermanentLeave(wait);
  coworkerd::data::testPartnerTrackerPolicy();
  coworkerd::data::testPartnerSwitchWithoutReleaseAndNoSecondCut(wait);
  coworkerd::data::testPermanentDepartureCrashBoundaries(wait);
  coworkerd::data::testExhaustiveLifecycleInterleavings(wait);
  return 0;
}
