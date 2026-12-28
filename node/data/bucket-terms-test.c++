#include "node-grant.h"
#include "bucket-terms.h"
#include "term-listing.h"
#include "partner-switch.h"
#include "partner-links.h"
#include "bucket-members.h"
#include "append-transfer.h"
#include "data-peer.h"
#include "partner-round.h"
#include <sys/socket.h>
#include <sys/wait.h>

#include <capnp/message.h>
#include "departure.h"
#include "state/bucket-marker.h"
#include "test-listing-progress.h"

#include <array>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <stdexcept>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;
using coworkerd::data::Member;

const Shard shard{std::string(64, 'a'), 3}, other{std::string(64, 'b'), 3};
const Member self{"local", 19};
const std::vector<Member> original{self, {"peer", 26}};

using Creation = TermStore::Creation;

void expect(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}
template <typename T>
void rejected(kj::Promise<T> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("accepted uncertain or inconsistent evidence");
}

// I1, I3 and O1. Keep a single scan across unknown names and empty pages.
void chainListings(kj::WaitScope& wait) {
  struct Pages {
    std::vector<std::vector<std::string>> pages;
    std::string start;
    unsigned reads = 0;

    kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string token,
        std::string delimiter, std::string after) {
      KJ_REQUIRE(prefix == termsPrefix(shard) && delimiter.empty());
      KJ_REQUIRE(token == (reads ? std::to_string(reads) : "") && after == (reads ? "" : start));
      ObjectListingPage page;
      for (auto& name: pages.at(reads)) page.objects.push_back({prefix + name, 10, "etag-" + name});
      if (++reads < pages.size()) page.nextToken = std::to_string(reads);
      return page;
    }
  } store;
  auto scan = [&](uint64_t first = 1) {
    store.reads = 0;
    auto tip = listTerms(store, shard, first).wait(wait);
    expect(store.reads == store.pages.size(), "did not finish term listing");
    return tip;
  };
  store.pages = {{}};
  expect(!scan().number, "non-empty initial chain");
  store.pages = {{"00000001", "00000001.end"}, {}, {"00000002", "junk"}};
  auto tip = scan();
  expect(currentTerm(tip, 2, "etag-00000002") && !currentTerm(tip, 2, "changed"), "wrong validator");
  store.pages.front().pop_back();
  expect(scan().damaged, "accepted gap between terms");
  store.pages.front().push_back("00000001.end");
  expect(!scan().damaged, "damage survived complete listing");
  store.pages = {{"00000001.end"}};
  expect(scan().damaged, "accepted orphan end mark");
  store.pages = {{"00000002"}, {}, {"00000002.end"}};
  // A directory-style boundary can include the previous end on
  // SeaweedFS. Use the exact last recognized key before term 2.
  store.start = termsPrefix(shard) + "00000001.end";
  tip = scan(2);
  expect(!tip.damaged && tip.ended && !currentTerm(tip, 2, "etag-00000002"), "missed end on last page");
  store.pages.back() = {"00000002.unknown"};
  expect(currentTerm(scan(2), 2, "etag-00000002"), "unknown name revoked authority");
  store.pages.back() = {"00000003"};
  expect(scan(2).damaged, "accepted higher term without end");
  store.pages = {{"00000003"}};
  expect(!currentTerm(scan(2), 2, "etag-00000002"), "served absent term");
}

std::string name(uint64_t number, TermKey::Kind kind = TermKey::TERM) {
  return key(TermKey{shard, number, kind});
}

struct Store {
  enum Mode { NORMAL, LOST, IN_FLIGHT, FAILED } mode = NORMAL;
  bool live = true, active = true, expireOnRead = false, failListing = false;
  std::function<void()> duringCheck = [] {};
  unsigned cycle = 0, membershipReads = 0;
  std::string validator = "validator";
  std::function<kj::Promise<AlarmLocator>(AlarmLocator)> confirm =
      [](AlarmLocator locator) -> kj::Promise<AlarmLocator> { return locator; };
  bool incomplete = false, stopped = false, unavailable = false;
  std::string missing = "<Error><Code>NoSuchKey</Code></Error>";
  bool oldFenced = false;
  std::vector<Member> current = original;
  std::function<kj::Promise<void>()> queued = [] { return kj::READY_NOW; };
  std::function<void()> afterRead = [] {};
  std::function<void()> atRead = [] {};
  unsigned heads = 0;
  kj::Promise<std::optional<uint64_t>> headSize(std::string path) {
    ++heads;
    if (!bucket.contains(path)) return std::optional<uint64_t>{};
    return std::optional<uint64_t>{bucket.at(path).size()};
  }
  unsigned writes = 0, reads = 0, lists = 0, markers = 0, checks = 0;
  std::vector<std::pair<std::string, std::string>> attempts;
  std::map<std::string, std::string> bucket;
  std::function<kj::Promise<void>()> onWrite = [] { return kj::READY_NOW; };

  kj::Promise<CreateResult> createOnce(std::string path, std::string bytes) {
    ++writes;
    attempts.emplace_back(path, bytes);
    co_await onWrite();
    if (mode == IN_FLIGHT) co_return CreateResult{false, 409};
    if (mode == FAILED) failStorage("request failed before write");
    auto created = bucket.emplace(std::move(path), std::move(bytes)).second;
    if (mode == LOST) {
      auto error = KJ_EXCEPTION(DISCONNECTED, "lost reply");
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> get(std::string path) {
    ++reads;
    if (path == name(1)) atRead();
    if (expireOnRead) live = false;
    if (unavailable) return ObjectResponse{503, {}};
    if (!bucket.contains(path)) return ObjectResponse{404, missing};
    return ObjectResponse{200, bucket.at(path)};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor,
      std::string delimiter, std::string after) {
    ++lists;
    KJ_REQUIRE(cursor.empty() && delimiter.empty() && prefix == termsPrefix(shard));
    ObjectListingPage page;
    for (const auto& [path, bytes]: bucket) {
      if (path.starts_with(prefix) && path > after) page.objects.push_back({path, 10, validator});
    }
    return page;
  }
  bool present = false;
  unsigned presenceReads = 0;
  unsigned syncs = 0;
  std::optional<TermRecord> receipt;
  std::optional<TermRecord> replayedReceipt;
  bool failDiscard = false;
  std::optional<TermTip> observed;
  RetirementView retirements;
  std::function<kj::Promise<bool>(std::string)> retired =
      [](std::string id) -> kj::Promise<bool> { return id == "retired"; };
  std::function<kj::Promise<void>()> marker = [] { return kj::READY_NOW; };
  std::function<kj::Promise<void>(const TermRecord&)> afterCreate;
  std::function<kj::Promise<bool>(TermChecks::Attempt)> grant =
      [](TermChecks::Attempt write) { return write(); };
  template <class Codec = TermCodecs>
  auto terms(Codec codec = {}, Member owner = self, PartnerSwitch* switching = nullptr) {
    TermChecks hooks{
      [this] { return live; },
      [this]() -> kj::Promise<void> { ++markers; return marker(); },
      [this]() -> kj::Promise<bool> { ++checks; duringCheck(); return active; },
      [this](std::string id) { return retired(std::move(id)); },
      [this]() -> kj::Promise<std::vector<Member>> {
        ++membershipReads;
        if (incomplete) failStorage("unfinished member list");
        afterRead();
        return current;
      },
      [this](const TermRecord& term) {
        return term.instance != "instance" || (stopped && term.number == 9) ||
            (oldFenced && term.number == 1);
      },
      [this](AlarmLocator locator) { return confirm(std::move(locator)); },
      [this] { return queued(); }, grant, afterCreate
    };
    hooks.retirements = retirements;
    hooks.replayedReceipt = &replayedReceipt;
    hooks.receipt = [this](const TermRecord& term, bool install) -> kj::Promise<void> {
      ++syncs;
      KJ_REQUIRE((install ? !receipt : receipt == term));
      KJ_REQUIRE(install || !failDiscard, "receipt sync failed");
      if (install) receipt = term;
      else receipt.reset();
      return kj::READY_NOW;
    };
    hooks.present = [this](std::string) -> kj::Promise<bool> { ++presenceReads; return present; };
    hooks.observed = [this](const TermTip& tip) { observed = tip; };
    if (switching) hooks = switching->bind(std::move(hooks));
    return BucketTerms<Store, Codec, TestListingProgress>(*this, std::move(codec), shard, owner, std::move(hooks));
  }
};

void replayedReceipt(kj::WaitScope& wait) {
  Store store;
  TermCodecs codec{37};
  TermRecord old{shard, 1, {"local", 18}, "instance", std::string(32, 'a'), {}, 0};
  TermRecord next{shard, 2, self, "instance", std::string(32, 'b'), {}, 0};
  store.receipt = old;
  store.bucket[name(1)] = codec.encodeTerm(old);
  auto replay = store.terms(codec);
  expect(replay.replayReceipt(old).wait(wait) == Creation::MATCH, "lost old winner");
  auto returning = store.terms(codec);
  store.bucket[name(1, TermKey::END)] = codec.encodeEnd({shard, 1, self, EndMark::CONTINUED});
  expect(returning.tip(shard).wait(wait).end.has_value(), "missing continuation");
  store.bucket[name(2)] = codec.encodeTerm(next);
  store.unavailable = true;
  rejected(returning.tip(shard), wait);
  expect(store.receipt == old && !store.syncs, "discarded before reading a successor");
  store.unavailable = false;
  store.failDiscard = true;
  rejected(returning.tip(shard), wait);
  expect(store.syncs == 1, "ignored receipt sync failure");
  store.failDiscard = false;
  auto retry = store.terms(codec);
  expect(retry.tip(shard).wait(wait).term == next && !store.receipt && store.syncs == 2,
      "did not retry removal of the old receipt");
  store.receipt = next;
  expect(retry.tip(shard).wait(wait).term == next && store.receipt == next && store.syncs == 2,
      "repeated discard after success");
}

struct SwitchWorker final: LeavingIO {
  unsigned stops = 0, drains = 0;
  bool live = true, failStop = false;
  std::function<kj::Promise<void>()> upload = [] { return kj::READY_NOW; };

  bool leaseValid() const override { return live; }
  std::optional<Member> selfMember() const override { return self; }
  void stopConfirming(const TermRecord& t) override {
    expect(t.number == 1, "fenced the proposal");
    ++stops;
    KJ_REQUIRE(!failStop, "interrupted local stop");
  }
  kj::Promise<void> uploadAll(TermRecord t) override {
    expect(t.number == 1 && stops && !failStop, "upload before stop");
    ++drains;
    return upload();
  }
  kj::Promise<void> notify(Member, rpc::Stopping::Reader) override { KJ_UNREACHABLE; }
  kj::Promise<bool> releaseIfHighest(Release) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override { KJ_UNREACHABLE; }
  kj::Promise<void> uploadPartnerRecords() override { KJ_UNREACHABLE; }
  kj::Promise<void> retire(Member) override { KJ_UNREACHABLE; }
};

struct Switching {
  Store store;
  TermCodecs codec{37};
  SwitchWorker worker;
  TermRecord old{shard, 1, self, "instance", std::string(32, 'a'), {}, 0};
  PartnerView view{original, {{"peer", true, false, 100, true}}, false, 100};
  bool released = false;
  unsigned samples = 0;
  PartnerSwitch owner{worker, {old, 4, [&]() -> PartnerView& { ++samples; return view; },
      [](const auto&) {}}, [&] { return released; }, codec.format};

  Switching() {
    store.bucket[name(1)] = codec.encodeTerm(old);
  }
  auto terms() { return store.terms(codec, self, &owner); }
  auto proposal() { return owner.propose(std::string(32, 'b'), 11).value(); }
};

void bucketMembers() {
  using Directory = BucketMembers;
  using Candidates = std::vector<Directory::Candidate>;
  ObjectListing listing{{}, 20000, 2};
  auto add = [&](std::string key, uint64_t stamp, uint64_t date) {
    listing.objects.push_back({std::move(key), stamp, "", 0, date});
  };
  add(memberHeartbeatKey("local", 19), 20000, 20000);
  add(memberHeartbeatKey("peer", 26), 15000, 20500);
  add(memberHeartbeatKey("peer", 27), 14999, 20500);
  add(memberHeartbeatKey("held", 2), 8000, 20500);
  add(memberRegistrationKey("returning", 3), 12000, 20500);
  Directory::Recovery anchor{20001, {{"held", 2}, {"peer", 27}, {"absent", 4}}};
  auto pick = [&] { return Directory::select(listing, self, 5, 500, anchor); };
  auto initial = pick();
  expect(initial == Candidates{{{"held", 2}, true}, {self, true}, {{"peer", 26}, true}},
      "registration alone counted as presence");
  expect(initial.front().recordKey() == memberHeartbeatKey("held", 2), "wrong membership record");
  anchor.untilUnixMs = listing.dateUnixMs;
  expect(pick() == Candidates{{self, true}, {{"peer", 26}, true}}, "retained an expired anchor");
  auto invalid = [&](auto read) {
    try { read(); } catch (const kj::Exception&) { return; }
    throw std::runtime_error("accepted incomplete bucket membership");
  };
  listing.dateUnixMs = 0;
  invalid(pick);
  listing.dateUnixMs = 20000;
  listing.pages = 0;
  invalid(pick);
  listing.pages = 2;
  listing.objects.back().key = memberHeartbeatKey("peer", 28);
  listing.objects.back().lastModifiedUnixMs = 20200;
  expect(pick() == Candidates{{self, true}, {{"peer", 28}, true}}, "ignored newest live epoch");
  listing.objects.back().pageDateUnixMs = 0;
  invalid(pick);
  listing.objects.pop_back();
  listing.objects.front().key = memberHeartbeatKey("local", 20);
  invalid(pick);
  listing.objects.erase(listing.objects.begin());
  invalid(pick);

  MemberRecord record;
  record.nodeId = self.nodeId;
  record.epoch = self.nodeEpoch;
  record.instance = "registered";
  record.durableProcesses = 0;
  auto active = [&] { return Directory::participates(self, memberRecordJson(record)); };
  expect(!active(), "included a member without durable processes");
  record.durableProcesses = 1;
  expect(active(), "lost a durable member");
  ++record.epoch;
  invalid(active);
  --record.epoch;
  record.nodeId = "peer";
  invalid(active);
  invalid([&] { Directory::participates(self, "invalid"); });

  std::vector<Member> unordered{self, {"peer", 26}, {"held", 2}, {"returning", 3}};
  for (auto scope: {shard, other, Shard{shard.namespaceId, 4}}) {
    auto expected = rendezvousOrder(scope.namespaceId + "/" + std::to_string(scope.number),
        {"local", "held", "returning", "peer"});
    auto members = Directory::ordered(scope, unordered);
    expect(members.size() == expected.size(), "missing shard members");
    for (size_t i = 0; i < expected.size(); ++i) {
      expect(members[i].nodeId == expected[i] &&
          members[i].nodeEpoch == memberEpoch(unordered, expected[i]), "changed shard order or epoch");
    }
  }
  unordered.push_back(self);
  invalid([&] { Directory::ordered(shard, unordered); });
}

// S1-S3. Only the able subset can win. The larger presence set
// prevents a draining or temporarily unreachable owner being displaced.
void selection(kj::WaitScope& wait) {
  TermRecord old{shard, 1, self, "instance", std::string(32, 'a'), {"peer"}, 1};
  auto peer = original.back();
  Member spare{"spare", 8}, back{self.nodeId, self.nodeEpoch + 1};
  BucketMembers::Snapshot view;
  view.present = {self, peer, spare};
  view.able = BucketMembers::ordered(shard, view.present);
  TermTip tip;
  expect(selectOwner(tip, view) == view.able.front(), "first assignment ignored shard order");
  tip.term = old;
  expect(selectOwner(tip, view) == self, "displaced active owner");
  std::erase(view.able, self);
  expect(!selectOwner(tip, view), "displaced present owner");
  unsigned checks = 0;
  auto release = [&](unsigned) -> kj::Promise<void> {
    expect(!selectOwner(tip, view), "selected before maintenance release");
    if (++checks == 2) tip.end = EndMark{shard, 1, self, EndMark::RELEASED};
    co_return;
  };
  awaitRelease(tip, view, release).wait(wait);
  expect(!checks, "waited for an owner without a drain marker");
  view.draining = {back};
  awaitRelease(tip, view, release).wait(wait);
  expect(!checks, "waited for a different registration");
  view.draining = {self};
  awaitRelease(tip, view, release).wait(wait);
  expect(checks == 2 && selectOwner(tip, view).has_value(), "failed to wait for the release");
  tip.end.reset();
  unsigned waited = 0;
  awaitRelease(tip, view, [&](unsigned ms) -> kj::Promise<void> {
    waited += ms;
    co_return;
  }).wait(wait);
  expect(waited > 0 && waited <= 2000 && !selectOwner(tip, view), "drain timeout displaced an owner");
  view.draining.clear();
  std::erase(view.present, self);
  auto successor = selectOwner(tip, view);
  expect(successor && *successor != self, "missing able successor");
  auto writer = *successor == spare ? peer : spare;
  tip.end = EndMark{shard, 1, writer, EndMark::TAKEN};
  expect(selectOwner(tip, view) == writer, "taker lost first choice");
  std::erase(view.able, writer);
  expect(selectOwner(tip, view) == successor, "unavailable taker prevented fallback");
  view.present.push_back(back);
  view.able.push_back(back);
  tip.end = EndMark{shard, 1, self, EndMark::CONTINUED};
  expect(selectOwner(tip, view) == back, "continuation did not select current writer epoch");
  tip.end->kind = EndMark::RELEASED;
  expect(selectOwner(tip, view) == successor, "release did not put old owner last");
  view.able = {back};
  expect(selectOwner(tip, view) == back, "release failed to wrap");
  tip.end.reset();
  expect(selectOwner(tip, view) == back, "protected return lost its place");
  tip.damaged = true;
  expect(!selectOwner(tip, view), "damaged history selected an owner");
  tip.damaged = false;
  tip.term->number = UINT32_MAX;
  tip.end = EndMark{shard, UINT32_MAX, self, EndMark::RELEASED};
  expect(!selectOwner(tip, view), "exhausted shard selected another term");
}

void guardedSwitches(kj::WaitScope& wait) {
  for (bool direct: {false, true}) {
    {
      Switching f;
      auto terms = f.terms();
      auto proposal = f.proposal();
      f.store.oldFenced = true;
      if (direct) {
        expect(f.owner.change(terms, proposal).wait(wait).status == Takeover::SUPERSEDED,
            "adopted a foreign fence");
      } else {
        expect(f.owner.withoutRelease(terms, proposal).wait(wait).status == PartnerSwitchResult::SUPERSEDED,
            "adopted a foreign fence");
      }
      expect(!f.owner.fence() && !f.worker.stops && !f.worker.drains && !f.store.writes,
          "started a drain of a fenced term");
    }
    for (auto fault: {"none", "order", "epoch", "connection", "lost-lease", "released"}) {
      Switching f;
      auto terms = f.terms();
      auto proposed = f.proposal();
      auto gate = kj::newPromiseAndFulfiller<void>();
      f.store.queued = [&]() -> kj::Promise<void> {
        if (!f.store.writes) return kj::READY_NOW;
        return kj::mv(gate.promise);
      };
      auto run = [&]() -> kj::Promise<bool> {
        if (direct) {
          auto result = co_await f.owner.change(terms, proposed);
          co_return result.status == Takeover::OPEN;
        }
        auto result = co_await f.owner.withoutRelease(terms, proposed);
        co_return result.status == PartnerSwitchResult::OPEN && !result.wroteRelease && !result.requiresNewCut;
      };
      auto attempt = run();
      expect(!attempt.poll(wait) && f.store.writes == 1 && f.store.membershipReads == !direct &&
          f.worker.stops == 1 && f.worker.drains == 1 && f.owner.fence() == PartnerFence{} &&
          terms.fenced(f.old) && !terms.fenced(proposed.next), "missing guarded partner dispatch");
      auto kind = std::string_view(fault);
      if (kind == "order") std::swap(f.store.current[0], f.store.current[1]);
      if (kind == "epoch") ++f.store.current.back().nodeEpoch;
      if (kind == "connection") f.view.links.front().reachable = false;
      if (kind == "lost-lease") f.worker.live = false;
      if (kind == "released") f.released = true;
      gate.fulfiller->fulfill();
      bool opened = false;
      try {
        opened = attempt.wait(wait);
      } catch (const kj::Exception&) {
        if (kind != "lost-lease" && kind != "released") throw;
      }
      expect(opened == (kind == "none") &&
          f.store.writes == (opened ? 2 : 1) && f.store.bucket.contains(name(1, TermKey::END)),
          "stale partner create or premature release");
    }
  }
}

void liveDrain(kj::WaitScope& wait) {
  // Both switches see the same local size history. Completing the last
  // pending write can remove a silence trigger before the first fence.
  for (bool direct: {false, true}) {
    Store store;
    SwitchWorker worker;
    TermCodecs codecs{37};
    TermRecord old{shard, 1, self, "instance", std::string(32, 'a'), {"peer"}, 1};
    store.bucket[name(1)] = codecs.encodeTerm(old);
    PartnerView view{store.current, {{"peer", false, false, 101}}, false, 100};
    Database db{{shard.namespaceId, "0000000000000003" + std::string(48, 'b')}, 0};
    Term term{old.number};
    SizeHistory history({db, term, 1, 0, 4096, 0});
    PartnerSwitch owner(worker, {old, 4, [&]() -> PartnerView& { return view; },
        [&](const auto& visit) { visit(history); }}, [] { return false; }, codecs.format);
    auto terms = store.terms(codecs, self, &owner);
    auto run = [&](PartnerSwitch::Proposal proposal) -> kj::Promise<bool> {
      if (direct) co_return (co_await owner.change(terms, proposal)).status == Takeover::OPEN;
      co_return (co_await owner.withoutRelease(terms, proposal)).status == PartnerSwitchResult::OPEN;
    };
    auto nonce = std::string(32, 'c');
    expect(!owner.propose(nonce, 11), "idle silence caused a drain");
    SizeHistory::Change commit(history, 4096, 1);
    commit.commit();
    auto stale = owner.propose(nonce, 11).value();
    expect(stale.next.partners.empty(), "missing first silence decision");
    bool covered = false;
    store.atRead = [&] { covered |= history.confirmed(db, term, 1); };
    if (direct) {
      auto result = owner.change(terms, stale).wait(wait);
      expect(result.status == Takeover::UNCHANGED, "mistook coverage for displacement");
    } else {
      expect(!run(stale).wait(wait), "switched after coverage");
    }
    store.atRead = [] {};
    expect(covered && !owner.fence() && !terms.fenced(old) && !worker.stops && !store.writes,
        "used a stale write after coverage");
    view.links[0].announcedStop = true;
    owner.stopping();
    auto replace = owner.propose(std::string(32, 'd'), 12).value();
    worker.failStop = true;
    rejected(run(replace), wait);
    expect(worker.stops == 1 && !worker.drains && !store.writes && terms.fenced(old) &&
        owner.fence() == PartnerFence{{"peer"}}, "lost vacated partner on interrupted stop");
    // The stop has been withdrawn, but the old slot was relinquished.
    // A brief connection cannot silently reclaim that slot.
    view.links[0] = {"peer", true, false, 1};
    worker.failStop = false;
    expect(run(replace).wait(wait) && worker.stops == 2 && worker.drains == 1 &&
        owner.fence() == PartnerFence{{"peer"}} && store.writes == 2,
        "lost the original fence or stopped a different term");
  }
}

void linkNotices() {
  MemberTable timing{.grantedTtlSeconds = 1, .livenessGraceMs = 4, .listIntervalMs = 800};
  TermRecord open{shard, 1, self, "instance", std::string(32, 'a'), {"peer", "second"}, 1};
  uint64_t now = 50;
  auto peer = original[1];
  Member second{"second", 3};
  auto complete = original;
  complete.push_back(second);
  PartnerLinks links(open, timing, [&] { return now; }, [] {});
  auto view = links.bind(4, [](auto&) {});
  auto current = [&]() -> PartnerView& { return view.sample(); };
  // Both handshakes can precede the initial membership callback.
  std::array active{PeerEvent{self, peer, 1, true}, PeerEvent{self, second, 1, true}};
  links.membership(complete, active);
  links.stopping(peer, {});
  links.connection({self, second, 1, false});
  links.stopping(peer, 5);
  expect(!links.requiredStop() && current().links[0].notice == Connection::Notice::DISPENSABLE &&
      planPartners(open, current()).change == PartnerChange::KEEP, "reclassified an old stop");
  ++now;
  links.connection({self, second, 2, true});
  now += 1004;
  links.connection({self, second, 3, true});
  expect(current().links[1].unchangedMs == 0, "replacement inherited continuous reachability");
  links.stopping(second, 73);
  expect(links.requiredStop() && current().links[1].notice == Connection::Notice::REQUIRED &&
      planPartners(open, current()).change == PartnerChange::REPLACE, "failed to classify a fresh stop");
  bool rejected = false;
  auto stale = complete;
  --stale.back().nodeEpoch;
  try { links.membership(stale); } catch (const kj::Exception&) { rejected = true; }
  expect(rejected && current().members == complete, "a stale refresh replaced the active view");

  auto alone = open;
  alone.partners.clear();
  alone.confirmations = 0;
  PartnerLinks joining(alone, timing, [&] { return now; }, [] {});
  joining.membership(original);
  joining.stopping(peer, 97);
  expect(joining.bind(4, {}).sample().links.at(0).notice == Connection::Notice::FRESH,
      "premature decision on a future partner");
  auto next = open;
  ++next.number;
  next.partners.pop_back();
  joining.adopted(next);
  expect(joining.bind(4, {}).sample().links.at(0).notice == Connection::Notice::REQUIRED,
      "lost a new partner's stop before OPEN");

  PartnerLinks recovering(next, timing, [&] { return now; }, [] {});
  recovering.membership(original);
  now += 1004;
  recovering.membership(original);
  auto pending = recovering.bind(4, {}).sample();
  pending.writesPending = true;
  expect(planPartners(next, pending).change == PartnerChange::KEEP,
      "treated an unobserved partner as long silent");
  ++now;
  pending.links = recovering.bind(4, {}).sample().links;
  expect(planPartners(next, pending).change == PartnerChange::REPLACE,
      "forgot silence across membership reads");
  recovering.membership({self});
  recovering.membership(original);
  recovering.connection({self, peer, 8, true}, true);
  expect(!recovering.bind(4, {}).sample().links.at(0).newToShard,
      "treated a missing recorded partner as a newcomer");
  recovering.membership({self});
  auto dropped = recovering.bind(4, {}).sample();
  dropped.writesPending = true;
  expect(planPartners(next, dropped).change == PartnerChange::REPLACE,
      "waited for connection silence after a membership drop");
}

void controlEvents(kj::WaitScope& wait) {
  state::Bucket bucket{9, std::string(32, 'b')};
  bool held = true;
  unsigned reads = 0;
  std::function<kj::Promise<void>()> check = [] { return kj::READY_NOW; };
  expect(kj::runCatchingExceptions([&] {
    ControlPeers disabled(self.nodeId, {0, bucket.clusterId}, check, [](auto) { return true; });
  }) != kj::none, "enabled object data for format zero");
  ControlPeers control(self.nodeId, bucket, [&] { ++reads; return check(); },
      [&](uint64_t epoch) { return held && epoch == self.nodeEpoch; });
  control.rotate(self.nodeEpoch);
  auto first = control.prepare(self.nodeEpoch).wait(wait).value();
  expect(!control.ready(self) && first.expected == bucket, "active before log installation");
  ControlPeers otherControl(self.nodeId, bucket, check, [](auto) { return true; });
  otherControl.rotate(self.nodeEpoch);
  control.written(*otherControl.prepare(self.nodeEpoch).wait(wait));
  expect(!control.ready(self), "accepted another service's installation");
  control.written(first);
  expect(control.ready(self) && !control.rotate(self.nodeEpoch) && !control.rotate(1),
      "duplicate registration reset the service");
  control.check(self).wait(wait);
  control.check(self).wait(wait);
  expect(reads == 3, "reused a marker read");
  auto marker = kj::newPromiseAndFulfiller<void>();
  check = [&] { return kj::mv(marker.promise); };
  auto checking = control.check(self);
  expect(!checking.poll(wait), "skipped marker check");
  held = false;
  marker.fulfiller->fulfill();
  rejected(kj::mv(checking), wait);
  rejected(control.check(self), wait);
  held = true;

  MemberTable table{.grantedTtlSeconds = 1};
  table.members["local"] = {"local", "a", "19", 1, "active", 0, 0, 1, "left", 0, 2};
  table.members["peer"] = {"peer", "b", "26", 1, "active", 0, 0, 1, "right", 0, 2};
  PeerRegistrations registrations;
  auto pair = registrations.update(table).pair("local", "peer");
  auto peer = original[1];
  auto event = [&](uint64_t generation, bool up) {
    control.receive({{self, peer, generation, up}, pair});
  };
  control.receive({{{"local", 18}, peer, 15, true}, pair});
  event(0, true);
  expect(control.active(self).empty(), "accepted obsolete socket");
  event(1, true);
  uint64_t now = 700;
  TermRecord open{shard, 1, self, "one", std::string(32, 'd'), {"peer"}, 1};
  unsigned decisions = 0;
  PartnerLinks links(open, table, [&] { return now; }, [&] { ++decisions; });
  links.follow(control, original);
  auto current = [&] { return links.bind(4, {}).sample().links.at(0); };
  expect(current().reachable && !current().newToShard, "missed connection before OPEN");
  now += 1000;
  links.follow(control, original);
  expect(current().unchangedMs == 1000 && decisions == 2, "restarted connection timer");
  event(2, true);
  event(2, true);
  event(1, false);
  expect(current().reachable && !current().unchangedMs && decisions == 3 &&
      control.active(self).size() == 1, "crossed connection generations");
  event(2, false);
  event(2, true);
  expect(control.active(self).empty() && !current().reachable, "revived a dead socket");
  event(3, true);
  auto omitted = table;
  omitted.members.erase("peer");
  registrations.update(omitted);
  auto replacement = registrations.update(table).pair("local", "peer");
  expect(control.active(self).empty(), "replayed an expired socket");
  control.membersChanged();
  event(4, true);
  expect(!current().reachable && decisions == 6, "late connect after withdrawal");
  pair = replacement;
  event(5, true);
  expect(current().reachable && decisions == 7, "missed replacement registration");
  control.stopping(first, {peer.nodeId, peer.nodeEpoch - 1}, {});
  expect(!current().announcedStop && decisions == 7, "stale stop changed the shard");
  control.stopping(first, peer, 7000);
  control.stopping(first, peer, {});
  expect(current().announcedStop && decisions == 8, "dropped or repeated a stopping decision");

  auto gate = kj::newPromiseAndFulfiller<void>();
  check = [&] { return kj::mv(gate.promise); };
  auto delayed = control.prepare(self.nodeEpoch);
  expect(!delayed.poll(wait), "installed during a marker read");
  control.rotate(20);
  gate.fulfiller->fulfill();
  expect(!delayed.wait(wait) && !first.current(), "old check activated new registration");
  check = [] { return kj::READY_NOW; };
  auto next = control.prepare(20).wait(wait).value();
  control.written(next);
  control.ended(self.nodeEpoch);
  expect(next.current() && !control.ready(self), "late lease loss affected a replacement");
  control.receive({{{"local", 20}, peer, 6, true}, pair});
  expect(kj::runCatchingExceptions([&] { control.stopping(first, peer, {}); }) != kj::none,
      "old registration delivered a stop");
  expect(decisions == 8, "old subscription survived registration change");
  control.ended(20);
  expect(!next.current() && !control.rotate(20), "resurrected a closed registration");
}

void liveLinks(kj::WaitScope& wait) {
  MemberTable timing{.grantedTtlSeconds = 2, .livenessGraceMs = 7, .listIntervalMs = 800};
  auto peer = original[1];
  auto nonce = std::string(32, 'd');
  uint64_t now = 90;
  TermRecord old{shard, 1, self, "instance", std::string(32, 'a'), {"peer"}, 1};
  unsigned decisions = 0;
  PartnerLinks links(old, timing, [&] { return now; }, [&] { ++decisions; });
  links.membership(original);
  auto refresh = links.bind(4, [](auto&) {});
  auto current = [&] { return refresh.sample().links.at(0); };
  auto action = [&](bool pending) {
    auto view = refresh.sample();
    view.writesPending = pending;
    return planPartners(old, view).change;
  };
  links.connection({self, peer, 1, true});
  links.connection({self, peer, 1, false});
  now += 2007;
  links.membership(original);
  links.connection({self, peer, 1, true});
  links.connection({self, peer, 1, false});
  links.connection({{"local", 18}, peer, 2, true});
  links.connection({self, {"peer", 25}, 2, true});
  expect(decisions == 4 && !current().reachable && current().unchangedMs == 2007 &&
      action(true) == PartnerChange::KEEP, "reset silence or counted an obsolete session");
  ++now;
  expect(action(false) == PartnerChange::KEEP && action(true) == PartnerChange::REPLACE,
      "missed pending write or changed partners while idle");
  links.connection({self, peer, 2, true});
  links.stopping(peer, 5000);
  expect(action(false) == PartnerChange::REPLACE && current().notice == Connection::Notice::REQUIRED,
      "idle owner missed a required restart notice");
  auto later = original;
  ++later[1].nodeEpoch;
  links.membership(later);
  expect(!current().announcedStop && current().notice == Connection::Notice::REQUIRED &&
      action(false) == PartnerChange::REPLACE, "registration alone ended a required stop");
  links.stopping(peer, {});
  links.connection({self, later[1], 3, true}, true);
  links.connection({self, peer, 2, false});
  expect(!current().announcedStop && current().reachable && current().vacated &&
      !current().newToShard, "a stale stop crossed registration");
  now += 2006;
  PartnerFence vacated{{peer.nodeId}};
  expect(planPartners(old, refresh.sample(), vacated).partners.empty(), "restored slot too soon");
  ++now;
  expect(planPartners(old, refresh.sample(), vacated).partners == old.partners &&
      action(false) == PartnerChange::KEEP, "late stable readmission or unnecessary term");
  links.stopping(later[1], {});
  expect(action(false) == PartnerChange::REPLACE, "ignored a new epoch's stop");
  auto next = old;
  ++next.number;
  links.adopted(next);
  bool expired = false;
  try { refresh.sample(); } catch (const kj::Exception&) { expired = true; }
  expect(expired && links.bind(4, {}).sample().links[0].announcedStop, "reused an old OPEN");
  links.membership({self});
  expect(links.bind(4, {}).sample().links[0].vacated, "forgot removed member");

  // The other partner dropped from membership with its socket still
  // up. A stop on the remaining link now breaks quorum, even while idle.
  auto pair = next;
  pair.nonce = nonce;
  pair.partners.push_back("other");
  for (bool beforeAdoption: {false, true}) {
    auto members = later;
    Member other{"other", 71};
    members.push_back(other);
    PartnerLinks dropped(old, timing, [&] { return now; }, [] {});
    dropped.membership(members);
    dropped.connection({self, later[1], 1, true});
    dropped.connection({self, other, 1, true});
    if (beforeAdoption) dropped.membership({self, other});
    dropped.adopted(pair);
    auto held = dropped.bind(4, [](auto&) {});
    if (!beforeAdoption) dropped.membership({self, other});
    dropped.stopping(other, {});
    ++other.nodeEpoch;
    dropped.membership({self, other});
    expect(planPartners(pair, held.sample()).change == PartnerChange::REPLACE,
        "lost the last partner's stop across a membership change");
    dropped.connection({self, other, 2, true});
    expect(planPartners(pair, held.sample()).change == PartnerChange::KEEP,
        "a real connection did not restore quorum");
  }

  // The decision callback sees the new eligibility before returning to
  // the log. A queued proposal is rechecked against the same live input.
  for (bool first: {false, true}) {
    Switching f;
    std::function<void()> check;
    PartnerLinks sessions(f.old, timing, [&] { return now; }, [&] { check(); });
    PartnerSwitch owner(f.worker, sessions.bind(4, [](auto&) {}), [] { return false; }, f.codec.format);
    auto terms = f.store.terms(f.codec, self, &owner);
    check = [&] { owner.growth(terms); };
    sessions.membership(original);
    expect(!f.worker.stops, "missing session treated as reachable");
    PeerEvents events;
    auto watch = std::make_shared<PeerEvents::Observe>([&](PeerEvent e) { sessions.connection(e, first); });
    events.connected(watch, {self, peer, 1, true});
    if (!first) {
      now += 2006;
      sessions.changed();
      expect(!f.worker.stops, "unknown connection skipped the stability window");
      ++now;
      sessions.changed();
    }
    expect(!f.worker.stops && !terms.fenced(f.old), "an increase stopped the term before its change");
    auto proposal = owner.propose(nonce, 12).value();
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.store.queued = [&]() -> kj::Promise<void> {
        if (!f.store.writes) return kj::READY_NOW;
        return kj::mv(gate.promise);
      };
    auto attempt = owner.withoutRelease(terms, proposal);
    expect(!attempt.poll(wait) && f.store.writes == 1 && f.worker.drains == 1, "missed final dispatch wait");
    events.lost();
    events.connected(watch, {self, peer, 2, true});
    sessions.connection({self, peer, 1, false});
    gate.fulfiller->fulfill();
    bool won = false;
    try { won = attempt.wait(wait).status == PartnerSwitchResult::OPEN; } catch (const kj::Exception&) {}
    expect(!won && f.store.writes == 1, "reconnected partner passed the final check");
    now += 2007;
    f.store.queued = [] { return kj::READY_NOW; };
    auto retry = owner.withoutRelease(terms, proposal).wait(wait);
    expect(retry.status == PartnerSwitchResult::OPEN && f.store.writes == 2,
        "old disconnect or failed dispatch stopped a stable return");
  }
}

void membershipAtUpload(kj::WaitScope& wait) {
  for (bool changedLocally: {false, true}) {
    Switching f;
    auto terms = f.terms();
    auto proposal = f.proposal();
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.worker.upload = [&] { return kj::mv(gate.promise); };
    auto blocked = f.owner.withoutRelease(terms, proposal);
    expect(!blocked.poll(wait) && f.worker.stops == 1, "no held upload");
    if (changedLocally) ++f.view.members.back().nodeEpoch;
    else ++f.store.current.back().nodeEpoch;
    gate.fulfiller->fulfill();
    auto result = blocked.wait(wait);
    expect(result.status == PartnerSwitchResult::SUPERSEDED &&
        f.store.membershipReads == (changedLocally ? 0u : 1u) && f.store.writes == 1 &&
        f.owner.fence().has_value(), "dispatched with a replaced membership snapshot");
  }
}

// Only the store and the binding normally supplied by the node are
// substitutes. The bucket checks and the term adapter are the real ones.
struct FinishDisk final: PartnerIO {
  Database db{{shard.namespaceId, "0000000000000003" + std::string(48, 'b')}, 0};
  Term epoch{1};
  bool closed = false, pageSent = false, hint = false, uploaded = false;
  unsigned writes = 0, pages = 0;
  bool includeFacet = false;
  std::function<kj::Promise<void>()> awaitFence = [] { return kj::READY_NOW; };
  std::optional<Commit> held;
  PartnerPosition first{db, shard.number, epoch, 1};
  bool diskFull() const override { return false; }
  bool membershipValid() const override { return true; }
  PartnerNamespace namespaceState(std::string_view id) const override {
    KJ_REQUIRE(id == shard.namespaceId);
    return {PartnerNamespace::REGISTERED, 4};
  }
  bool acceptsRecord(rpc::Append::Reader) const override { return true; }
  kj::Promise<void> appendAndFlush(const Commit& commit, bool, uint64_t) override {
    ++writes;
    held = commit;
    return kj::READY_NOW;
  }
  kj::Promise<void> fenceAndFlush(Shard scope, Term t) override {
    KJ_REQUIRE(scope == shard && t == epoch);
    closed = true;
    return awaitFence();
  }
  bool fenced(const Shard& scope, Term t) const override { return scope == shard && t == epoch && closed; }
  bool admissionClosed() const override { return false; }
  std::optional<PartnerRecovery> lookup(const PartnerPosition&) const override {
    if (!held) return {};
    return PartnerRecovery{first, 0, 0, 1, 1};
  }
  RecoveryPage recover(const std::optional<PartnerScope>& scope, std::string, uint32_t) const override {
    if (scope) { KJ_REQUIRE(scope->first == shard && scope->second == epoch); }
    if (held) return {{{first, 0, 0, 1, 1}}, {}};
    return {};
  }
  Commit readCommit(const PartnerPosition& pos) const override {
    KJ_REQUIRE(held.has_value() && pos.database == db && pos.through == 1);
    return *held;
  }
  kj::Promise<void> ensureHint(AlarmHint) override {
    hint = true;
    return kj::READY_NOW;
  }
  kj::Promise<void> createSmallLog(FileKey file, std::string bytes) override {
    KJ_REQUIRE(closed && hint && file.database == db && file.file.term == epoch && !bytes.empty());
    uploaded = true;
    return kj::READY_NOW;
  }
  kj::Promise<PartnerRecovery> trim(PartnerPosition pos, bool notice, uint64_t) override {
    KJ_REQUIRE(uploaded && !notice && held.has_value() && pos.through == 1);
    auto sum = held->postChecksum;
    held.reset();
    PartnerRecovery saved{first, 1, 0, 0, 0, sum};
    saved.uploadedPageSize = 512;
    return saved;
  }
  kj::Promise<PartnerPage> uploadedFor(Shard scope, Term t, std::string cursor, uint32_t limit) override {
    KJ_REQUIRE(scope == shard && t == epoch && limit == 1 && uploaded && !held);
    pageSent = true;
    ++pages;
    std::string token("p\0q", 3);
    if (!cursor.empty()) {
      KJ_REQUIRE(includeFacet && cursor == token);
      return PartnerPage{self.nodeId, shard, epoch, {{db.object, 19}}, {}};
    }
    return PartnerPage{self.nodeId, shard, epoch, {db}, includeFacet ? token : std::string{}};
  }
  kj::Promise<bool> facetDeleted(Database facet) override {
    KJ_REQUIRE(includeFacet && facet.object == db.object && facet.number == 19);
    return false;
  }
  kj::Promise<void> closeDeleted(PartnerPosition) override { KJ_UNREACHABLE; }
  kj::Promise<void> settleDeleted(PartnerPosition) override { KJ_UNREACHABLE; }
  kj::Promise<PartnerListingPage> listDatabase(Database, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<PartnerImage>> verifyChain(PartnerPosition, std::vector<PartnerListedFile>) override {
    KJ_UNREACHABLE;
  }
  kj::Promise<void> discardDeleted(PartnerPosition) override { KJ_FAIL_REQUIRE("unexpected deletion"); }
  kj::Promise<void> settleFailedAppend(PartnerPosition) override { KJ_FAIL_REQUIRE("unexpected failure"); }
  kj::Promise<void> closeAdmissionAndFlush() override { KJ_FAIL_REQUIRE("unexpected departure"); }
};

// Two authenticated connections to the same partner, one from the
// previous owner and one from its successor. Only the registration
// snapshots and local I/O are supplied by the test.
struct Transfer {
  state::Bucket bucket{37, std::string(32, 'a')};
  TermCodecs codec{bucket.format};
  TermRecord old{shard, 1, {"previous", 8}, "prior", std::string(32, 'd'), {self.nodeId}, 1};
  TermRecord next{shard, 2, {"next", 10}, "instance", std::string(32, 'e'), {}, 0};
  Store store;

  Transfer() {
    store.current = {next.owner};
    store.bucket[name(1)] = codec.encodeTerm(old);
  }
  PeerIdentity identity(Member member) {
    return {{member.nodeId, bucket.clusterId, {}}, member.nodeEpoch};
  }
  void successor() {
    store.bucket[name(2)] = codec.encodeTerm(next);
  }
};

void finishAuthority(kj::WaitScope& wait) {
  for (std::string_view kind: {"none", "other-sender", "stranger", "missing-end", "inactive",
                              "oversized term", "retired", "later", "malformed-end", "withdrawn"}) {
    Transfer f;
    auto terms = f.store.terms(f.codec);
    auto end = key(TermKey{shard, 1, TermKey::END});
    f.store.bucket[end] = f.codec.encodeEnd({shard, 1, f.next.owner, EndMark::TAKEN});
    FinishRequest proof{shard, 1, f.next.owner, f.next.instance, self.nodeId};
    if (kind == "other-sender") {
      proof.sender = {"unrelated", 100};
      proof.instance = "other";
    }
    if (kind == "stranger") proof.partner = "foreign";
    if (kind == "missing-end") f.store.bucket.erase(end);
    if (kind == "malformed-end") f.store.bucket[end] = "invalid";
    if (kind == "inactive") f.store.active = false;
    if (kind == "oversized term") proof.previous = uint64_t{UINT32_MAX} + 1;
    if (kind == "retired") {
      f.store.retired = [](std::string) -> kj::Promise<bool> { return true; };
      rejected(proof.verify(terms), wait);
      expect(f.store.retirements.seen(self.nodeId), "local retirement did not fence the partner");
      continue;
    }
    if (kind == "later") f.store.bucket[key(TermKey{shard, 2, TermKey::TERM})] = f.codec.encodeTerm(f.next);
    if (kind == "withdrawn") f.store.duringCheck = [&] { f.store.active = f.store.checks == 1; };
    bool allowed = kind == "none" || kind == "other-sender" || kind == "later" || kind == "malformed-end";
    expect(proof.verify(terms).wait(wait) == allowed && !f.store.membershipReads, "wrong finish authority");
  }
}

void interruptedFinish(kj::WaitScope& wait) {
  for (auto fault: {"generation", "role", "destination", "shard", "refused", "before", "after", "none"}) {
    auto kind = std::string_view(fault);
    Transfer f;
    FinishDisk disk;
    // A previously published database with a retained hint, no WAL left.
    disk.uploaded = true;
    PartnerLog log(self.nodeId, disk, 30000, 68ull << 20, ltx::codec());
    auto pipe = kj::newTwoWayPipe();
    RpcMessageCounts messages;
    bool live = true, asked = false;
    auto gate = kj::newPromiseAndFulfiller<void>();
    DataConnection binding{f.bucket, self, f.identity(f.next.owner), f.next.instance, {2, 2}, 1,
      [&] { return live; }, [](const PartnerPosition&) { return false; }, [] { return 10; },
      [&](FinishRequest proof) -> kj::Promise<bool> {
        asked = true;
        KJ_REQUIRE(proof.sender == f.next.owner && proof.partner == self.nodeId &&
            proof.instance == f.next.instance && proof.shard == shard &&
            proof.previous == disk.epoch);
        co_await gate.promise;
        co_return kind != "refused";
      }, {}, {}};
    if (kind == "generation") binding.generations = {1, 1};
    if (kind == "role") binding.remote.registration.role = state::MemberFeatures::TOOL;
    auto serving = serveDataPeer(*pipe.ends[0], messages, log, std::move(binding));
    if (kind == "generation" || kind == "role") {
      expect(serving.poll(wait), "admitted incompatible connection");
      rejected(kj::mv(serving), wait);
      continue;
    }
    auto other = kj::newPromiseAndFulfiller<void>();
    if (kind == "after") disk.awaitFence = [&] { return kj::mv(other.promise); };
    CoarseTwoPartyClient client(*pipe.ends[1]);
    auto session = client.bootstrap().castAs<rpc::DataPeer>();
    auto call = session.finishTermRequest();
    auto from = call.initSender();
    from.setNodeId(f.next.owner.nodeId.c_str());
    from.setNodeEpoch(f.next.owner.nodeEpoch);
    from.setInstance(f.next.instance.c_str());
    from.setDestinationEpoch(self.nodeEpoch + (kind == "destination"));
    from.setClusterId(f.bucket.clusterId.c_str());
    auto request = call.initRequest();
    auto setScope = [&](rpc::ShardTerm::Builder output) {
      output.setNamespaceId(shard.namespaceId.c_str());
      output.setShard(shard.number);
    };
    setScope(request.initPrevious());
    request.getPrevious().setTerm(1);
    if (kind == "shard") request.getPrevious().setNamespaceId("malformed");
    auto reply = call.send().then([](auto response) { return response.getResult().isFinished(); });
    if (kind == "destination" || kind == "shard") {
      rejected(kj::mv(reply), wait);
      expect(!asked && !disk.closed, "authorized unrelated partner");
      continue;
    }
    expect(!reply.poll(wait) && asked && !disk.closed, "fenced before authorization");
    live = kind != "before";
    gate.fulfiller->fulfill();
    if (kind == "after") {
      expect(!reply.poll(wait) && disk.closed && !disk.pageSent, "answered before durable refusal");
      live = false;
      other.fulfiller->fulfill();
      rejected(kj::mv(reply), wait);
      expect(disk.pageSent, "dropped accepted finish after session loss");
    } else {
      expect(reply.wait(wait) == (kind == "none") && disk.closed == (kind == "none"),
          "ignored the final session or term check");
    }
  }
}

void partnerProcess(int owner, int candidate) {
  auto io = kj::setupAsyncIo();
  auto first = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(owner));
  auto second = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(candidate));
  Transfer f;
  f.store.bucket[key(TermKey{shard, 1, TermKey::END})] = f.codec.encodeEnd({shard, 1, f.next.owner, EndMark::TAKEN});
  auto terms = f.store.terms(f.codec);
  FinishDisk disk;
  disk.includeFacet = true;
  PartnerLog log(self.nodeId, disk, 30000, 68ull << 20, ltx::codec());
  RpcMessageCounts messages;
  unsigned notices = 0, pings = 0;
  auto connection = [&](const TermRecord& sender) -> DataConnection {
    return {f.bucket, self, f.identity(sender.owner), sender.instance, {2, 2}, 1,
      [] { return true; },
      [&, member = sender.owner](const PartnerPosition& pos) {
        return member == f.old.owner && pos.database == disk.db &&
            pos.shard == shard.number && pos.term == disk.epoch;
      }, [] { return 10; },
      [&](FinishRequest proof) -> kj::Promise<bool> { co_return co_await proof.verify(terms); },
      [&](Member from, std::optional<uint64_t> deadline) {
        ++notices;
        expect(from == f.old.owner && (notices == 1 ? deadline == 97 : !deadline), "misrouted stop");
      }, [&] { ++pings; }};
  };
  auto serving = kj::arr(serveDataPeer(*first, messages, log, connection(f.old)),
      serveDataPeer(*second, messages, log, connection(f.next)));
  kj::joinPromises(kj::mv(serving)).wait(io.waitScope);
  expect(notices == 2 && pings == 1 && messages.received && messages.sent &&
      disk.closed && disk.uploaded && disk.writes == 1 && disk.pages == 2, "missing partner operations");
}

void ownerProcess(int owner, int candidate) {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  auto first = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(owner));
  auto second = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(candidate));
  CoarseTwoPartyClient writer(*first), takeover(*second);
  auto append = writer.bootstrap().castAs<rpc::DataPeer>();
  auto finish = takeover.bootstrap().castAs<rpc::DataPeer>();
  Transfer f;
  append.keepAliveRequest().send().wait(wait);
  for (auto fault: {"owner", "epoch", "instance", "destination", "cluster", "zero", "restart", "leave"}) {
    auto request = append.partnerStoppingRequest();
    auto from = request.initPartner();
    auto kind = std::string_view(fault);
    from.setNodeId(kind == "owner" ? "another" : f.old.owner.nodeId.c_str());
    from.setNodeEpoch(f.old.owner.nodeEpoch + (kind == "epoch"));
    from.setInstance(kind == "instance" ? "other" : f.old.instance.c_str());
    from.setDestinationEpoch(self.nodeEpoch + (kind == "destination"));
    from.setClusterId(kind == "cluster" ? "elsewhere" : f.bucket.clusterId.c_str());
    if (kind == "leave") request.initNotice().setLeaving();
    else request.initNotice().setRestarting(kind == "zero" ? 0 : 97);
    auto promise = request.send().ignoreResult();
    if (kind == "restart" || kind == "leave") promise.wait(wait);
    else rejected(kj::mv(promise), wait);
  }
  FinishDisk disk;
  std::string bytes(24, 0);
  bytes[3] = bytes[7] = 1;
  bytes.append(512, 1);
  auto page = ltx::pageChecksum(1, std::string_view(bytes).substr(24));
  Commit commit{disk.db, shard.number, disk.epoch, 1, 0, ltx::databaseChecksum(512, {&page, 1}),
      {12, 512, bytes}};
  unsigned confirmed = 0;
  AppendSender sender(f.old, f.bucket, {
    [&](std::string) -> kj::Promise<AppendSender::Peer> {
      return AppendSender::Peer{f.identity(self), append, {2, 2}, [] { return true; }};
    },
    [&](const TermRecord& open, const Member& peer) { return open == f.old && peer == self; },
    [&](std::string id, rpc::Position::Reader ack) {
      expect(id == self.nodeId && ack.getCommit() == 1, "wrong partner ack");
      ++confirmed;
    }, [](auto, auto) { KJ_FAIL_REQUIRE("unexpected resume"); }
  });
  sender.send(self.nodeId, commit, true).wait(wait);
  expect(confirmed == 1, "missing partner receipt");

  auto terms = f.store.terms(f.codec, f.next.owner);
  PartnerRound round(f.next, f.bucket, 4, io.provider->getTimer(), 5 * kj::SECONDS, {
    [&](const TermRecord& pending) { return pending == f.next; },
    [](Shard, Term, Term, std::string) -> kj::Promise<PartnerPage> {
      KJ_FAIL_REQUIRE("the recorded partner must finish over the peer connection");
    },
    [&](std::string id) -> kj::Promise<FinishPeer> {
      expect(id == self.nodeId, "unknown partner");
      return FinishPeer{f.identity(self), finish, {2, 2}, [] { return true; }};
    }
  });
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto arrived = kj::newPromiseAndFulfiller<void>();
  unsigned pages = 0;
  auto pending = takeOver(terms, round, f.next, f.store.current,
      [&](Shard scope, Term term, std::vector<Database> dbs) -> kj::Promise<void> {
        expect(scope == shard && term == Term{2} && dbs.size() == 1 && dbs[0].object == disk.db.object &&
            dbs[0].number == (pages ? 19u : 0u), "unrelated partner hint");
        if (++pages == 2) {
          arrived.fulfiller->fulfill();
          return kj::mv(gate.promise);
        }
        return kj::READY_NOW;
      });
  io.provider->getTimer().timeoutAfter(10 * kj::SECONDS, kj::mv(arrived.promise)).wait(wait);
  expect(!pending.poll(wait) && !f.store.bucket.contains(name(2)) && f.store.bucket.contains(name(1, TermKey::END)), "early OPEN");
  commit.number = 2;
  commit.preChecksum = commit.postChecksum;
  sender.send(self.nodeId, commit, false).wait(wait);
  expect(confirmed == 1, "new acknowledgement after partner finish");
  gate.fulfiller->fulfill();
  auto result = pending.wait(wait);
  expect(result.status == Takeover::OPEN && result.received == 1 &&
      terms.latest(shard).wait(wait) == f.next, "missing remote finish");
}

// Fork before either event loop exists. The partner cannot share callbacks,
// cursors or log state with either of the clients.
void processTransport() {
  int owner[2], candidate[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, owner));
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, candidate));
  pid_t pid;
  KJ_SYSCALL(pid = fork());
  if (!pid) {
    close(owner[0]);
    close(candidate[0]);
    try {
      partnerProcess(owner[1], candidate[1]);
      _exit(0);
    } catch (...) {
      _exit(1);
    }
  }
  close(owner[1]);
  close(candidate[1]);
  int status;
  {
    KJ_DEFER(KJ_SYSCALL(waitpid(pid, &status, 0)));
    ownerProcess(owner[0], candidate[0]);
  }
  expect(WIFEXITED(status) && WEXITSTATUS(status) == 0, "partner process failed");
}

void finishBeforeOpen(kj::WaitScope& wait) {
  Store store;
  store.current = {self};
  TermRecord old{shard, 1, {"previous", 8}, "previous", std::string(32, 'd'), {self.nodeId}, 1};
  TermRecord next{shard, 2, self, "instance", std::string(32, 'e'), {}, 0};
  state::Bucket expected{37, std::string(32, 'a')};
  TermCodecs codec{expected.format};
  store.bucket[name(1)] = codec.encodeTerm(old);
  auto terms = store.terms(codec);
  FinishDisk disk;
  PartnerLog log(self.nodeId, disk, 30000, 68ull << 20, ltx::codec());
  TermLogPages pages(self.nodeId, log, 4, 1, {});
  auto receiver = AppendReceiver::bind(log, {expected, {{old.owner.nodeId, expected.clusterId, {}},
      old.owner.nodeEpoch}, [](rpc::Sender::Reader) { return true; },
      [&](const PartnerPosition& pos) { return pos.database == disk.db && pos.term == disk.epoch; },
      [] { return 1; }, {2, 2}});
  uint64_t previous = 0;
  auto append = [&](uint64_t n) {
    capnp::MallocMessageBuilder message;
    auto sender = message.initRoot<rpc::Sender>();
    sender.setNodeId(old.owner.nodeId.c_str());
    sender.setNodeEpoch(old.owner.nodeEpoch);
    sender.setClusterId(expected.clusterId.c_str());
    auto sink = receiver.open(sender);
    auto call = sink.appendRequest();
    auto part = call.initPart();
    auto pos = part.initPosition();
    auto scope = pos.initShard();
    scope.setNamespaceId(shard.namespaceId.c_str());
    scope.setTerm(disk.epoch);
    scope.setShard(shard.number);
    auto db = pos.initDatabase();
    db.setObjectId(disk.db.object.objectId.c_str());
    db.setNumber(disk.db.number);
    pos.setCommit(n);
    std::string frame(24, 0);
    frame[3] = frame[7] = 1;
    frame.append(512, char(n));
    auto sum = ltx::pageChecksum(1, std::string_view(frame).substr(24));
    part.setPageSize(512);
    part.setUnixMs(12);
    part.setPreChecksum(previous);
    previous = ltx::databaseChecksum(512, {&sum, 1});
    part.setPostChecksum(previous);
    part.setPrefixInBucket(true);
    part.setTotalBytes(frame.size());
    part.setFrames(kj::arrayPtr(frame.data(), frame.size()).asBytes());
    return call.send().wait(wait).getResult().which();
  };
  expect(append(1) == rpc::AppendResult::CONFIRMED && disk.writes == 1, "control write failed");
  auto gate = kj::newPromiseAndFulfiller<void>();
  bool atOpen = false, due = false;
  store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> {
    atOpen = true;
    co_await gate.promise;
    co_return clue;
  };
  auto takeover = takeOver(terms, pages, next, store.current,
      [&](Shard scope, Term t, std::vector<Database> dbs) -> kj::Promise<void> {
        due = disk.pageSent && scope == shard && t == next.number && dbs == std::vector{disk.db};
        return kj::READY_NOW;
      });
  expect(!takeover.poll(wait) && due && atOpen && store.bucket.contains(name(2)),
      "did not hold OPEN after the final page");
  expect(append(2) == rpc::AppendResult::REFUSED && disk.writes == 1 && disk.closed &&
      store.bucket.contains(name(2)), "old partner confirmed after finish");
  gate.fulfiller->fulfill();
  expect(takeover.wait(wait).status == Takeover::OPEN && terms.latest(shard).wait(wait) == next,
      "successor failed to open");
}


// The locator barrier is local. A rival may end the term during its
// publication, and a successful locator PUT cannot resurrect authority.
void locatorRaces(kj::WaitScope& wait) {
  for (std::string_view fault: {"none", "ended", "higher", "validator", "lease", "deleted", "unrelated"}) {
    Switching f;
    auto terms = f.terms();
    auto gate = kj::newPromiseAndFulfiller<void>();
    auto proposal = f.proposal();
    bool entered = false;
    f.store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> {
      entered = true;
      co_await gate.promise;
      co_return fault == "unrelated" ? termLocator(f.old) : clue;
    };
    auto pending = f.owner.change(terms, proposal);
    expect(!pending.poll(wait) && entered && f.store.writes == 2 &&
        f.store.bucket.at(name(2)) == f.codec.encodeTerm(proposal.next), "locator before term");
    if (fault == "ended" || fault == "higher") {
      f.store.bucket[name(2, TermKey::END)] = f.codec.encodeEnd({shard, 2, {"peer", 26}, EndMark::TAKEN});
      if (fault == "higher") {
        auto next = proposal.next;
        next.number = 3;
        f.store.bucket[name(3)] = f.codec.encodeTerm(next);
      }
    }
    if (fault == "validator") f.store.validator = "changed";
    if (fault == "lease") f.store.live = false;
    if (fault == "deleted") f.store.active = false;
    gate.fulfiller->fulfill();
    if (fault == "unrelated") rejected(kj::mv(pending), wait);
    else expect((pending.wait(wait).status == Takeover::OPEN) == (fault == "none"), "locator granted stale authority");
    expect(f.store.writes == 2, "additional writes after the locator");
  }
}

}  // namespace

int main() {
  processTransport();
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  chainListings(wait);
  replayedReceipt(wait);
  finishAuthority(wait);
  interruptedFinish(wait);
  finishBeforeOpen(wait);
  locatorRaces(wait);
  bucketMembers();
  selection(wait);
  guardedSwitches(wait);
  liveDrain(wait);
  linkNotices();
  liveLinks(wait);
  controlEvents(wait);
  membershipAtUpload(wait);
}
