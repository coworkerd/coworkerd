#include "node-grant.h"
#include "bucket-terms.h"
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

#include <algorithm>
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

TermRecord proposal() {
  return {shard, 9, self, "instance", std::string(32, 'e'), "restart", 12,
      Member{"previous", 8}, 8, {"peer"}, 1};
}

// For the byte identity tests this decoder deliberately
// ignores suffixes so a decoded identity alone cannot prove a create.
struct Records {
  std::string encodeTerm(const TermRecord& record) const { return "proposal-" + record.nonce; }
  std::optional<TermRecord> decodeTerm(std::string_view bytes) const {
    auto result = proposal();
    if (bytes.starts_with("proposal-")) return result;
    if (bytes == "other") result.shard = other;
    else if (bytes == "eight") result.number = 8;
    else return {};
    return result;
  }
  std::string encodeStart(Start start) const { return start == Start::OPEN ? "open" : "void"; }
  std::optional<Start> decodeStart(std::string_view bytes) const {
    if (bytes == "open") return Start::OPEN;
    if (bytes == "void") return Start::VOID;
    return {};
  }
  std::optional<Release> decodeRelease(std::string_view bytes) const {
    Release result{shard, 9, self};
    if (bytes == "foreign") result.shard = other;
    else if (bytes == "earlier") result.number = 8;
    else if (bytes == "owner") result.owner.nodeId = "another";
    else if (bytes == "epoch") result.owner.nodeEpoch++;
    else if (bytes != "released") return {};
    return result;
  }
};

std::string name(uint64_t number, EpochKey::Kind kind = EpochKey::TERM) {
  return key(EpochKey{shard, number, kind});
}

struct Store {
  enum Mode { NORMAL, LOST, IN_FLIGHT, FAILED } mode = NORMAL;
  bool live = true, active = true, expireOnRead = false, failListing = false;
  std::function<void()> duringCheck = [] {};
  unsigned cycle = 0, membershipReads = 0;
  uint64_t listed = 0;
  bool grouped = false;
  std::function<kj::Promise<AlarmLocator>(AlarmLocator)> confirm =
      [](AlarmLocator locator) -> kj::Promise<AlarmLocator> { return locator; };
  bool incomplete = false, stopped = false, unavailable = false;
  std::string missing = "<Error><Code>NoSuchKey</Code></Error>";
  bool oldFenced = false;
  std::vector<Member> current = original;
  std::function<kj::Promise<void>()> queued = [] { return kj::READY_NOW; };
  std::function<void()> afterRead = [] {};
  std::function<void()> atRelease = [] {};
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
    if (path == name(1, EpochKey::RELEASED)) atRelease();
    if (expireOnRead) live = false;
    if (unavailable) return ObjectResponse{503, {}};
    if (!bucket.contains(path)) return ObjectResponse{404, missing};
    return ObjectResponse{200, bucket.at(path)};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor) {
    ++lists;
    KJ_REQUIRE(prefix == epochsPrefix(shard));
    ObjectListingPage page;
    if (grouped) page.commonPrefixes.push_back(prefix);
    if (listed) {
      page.objects = {{name(listed)}};
    } else if (cycle) {
      if (cycle <= 3) page.nextToken = cycle == 2 ? "B" : "A";
      ++cycle;
    } else if (cursor.empty()) {
      page.objects = {{name(8)}, {name(8, EpochKey::START)}};
      page.nextToken = "second";
    } else {
      KJ_REQUIRE(cursor == "second");
      if (failListing) failStorage("listing interrupted");
      page.objects = {{name(9)}, {name(10, EpochKey::RELEASED)}, {prefix + "unknown"},
          {key(EpochKey{other, 12, EpochKey::TERM})}};
    }
    return page;
  }
  RetirementView retirements;
  std::function<kj::Promise<bool>(std::string)> retired =
      [](std::string id) -> kj::Promise<bool> { return id == "retired"; };
  std::function<kj::Promise<void>()> marker = [] { return kj::READY_NOW; };
  std::function<kj::Promise<void>(const TermRecord&)> afterCreate;
  std::function<kj::Promise<bool>(TermChecks::Attempt)> grant =
      [](TermChecks::Attempt write) { return write(); };
  template <class Codec = Records>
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
    if (switching) hooks = switching->bind(std::move(hooks));
    return BucketTerms<Store, Codec, TestListingProgress>(*this, std::move(codec), shard, owner, std::move(hooks));
  }
};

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
  kj::Promise<void> markRestart(Member, uint64_t) override { KJ_UNREACHABLE; }
  kj::Promise<bool> releaseIfHighest(Release) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override { KJ_UNREACHABLE; }
  kj::Promise<void> releasePrevious(Release) override { KJ_UNREACHABLE; }
  kj::Promise<void> uploadPartnerRecords() override { KJ_UNREACHABLE; }
  kj::Promise<void> retire(Member) override { KJ_UNREACHABLE; }
};

struct Switching {
  Store store;
  TermCodecs codec{37};
  SwitchWorker worker;
  TermRecord old{shard, 1, self, "instance", std::string(32, 'a'), "first", 10, {}, 0, {}, 0};
  PartnerView view{original, {{"peer", true, false, 100, true}}, false, 100};
  bool released = false;
  unsigned samples = 0;
  PartnerSwitch owner{worker, {old, 4, [&]() -> PartnerView& { ++samples; return view; },
      [](const auto&) {}}, [&] { return released; }, codec.format};

  Switching() {
    store.listed = old.number;
    store.bucket[name(1)] = codec.encodeTerm(old);
    store.bucket[name(1, EpochKey::START)] = codec.encodeStart(Start::OPEN);
    store.onWrite = [&]() -> kj::Promise<void> { store.listed = 2; return kj::READY_NOW; };
  }
  auto terms() { return store.terms(codec, self, &owner); }
  auto proposal() { return owner.propose(std::string(32, 'b'), 11).value(); }
};

void restartMarks(kj::WaitScope& wait) {
  Store store;
  auto live = [&](const Member& member) { return store.live && member == self; };
  auto put = [&](uint64_t deadline = 10001) { return writeRestartMark(store, self, deadline, live); };
  store.live = false;
  rejected(put(), wait);
  store.live = true;
  rejected(put(0), wait);
  expect(!store.writes, "sent an invalid restart mark");
  auto path = state::key(state::MemberKey{"local", 19, state::MemberKey::RESTARTING, 10001});
  store.mode = Store::IN_FLIGHT;
  rejected(put(), wait);
  store.mode = Store::LOST;
  put().wait(wait);
  expect(store.heads == 2 && store.bucket.at(path).empty(), "wrong restart probe or body");
  store.mode = Store::NORMAL;
  put().wait(wait);
  expect(store.heads == 2 && store.bucket.size() == 1, "retried another restart name");
  store.mode = Store::FAILED;
  rejected(put(), wait);
  store.mode = Store::NORMAL;
  store.onWrite = [&] { store.live = false; return kj::READY_NOW; };
  rejected(put(), wait);
  auto newer = state::key(state::MemberKey{"local", 20, state::MemberKey::RESTARTING, 11001});
  ObjectListing listing{{{memberHeartbeatKey("local", 19)}, {path}, {newer},
      {"members/control-plane-a.restarting-1"}, {"members/tool-x"}, {"members/a/other"}}, 10001, 2};
  auto marks = readRestartMarks(listing);
  expect(marks == std::vector<RestartMark>{{self, 10001, path}, {{"local", 20}, 11001, newer}} &&
      !store.reads && !store.lists, "wrong restart name, epoch or deadline");
  auto invalid = [&] {
    try { readRestartMarks(listing); } catch (const kj::Exception&) { return; }
    throw std::runtime_error("accepted uncertain restart listing");
  };
  listing.objects.push_back({"members/local/19.restarting-10001"});
  invalid();
  listing.objects.pop_back();
  listing.dateUnixMs = 0;
  invalid();
  listing.dateUnixMs = 10001;
  listing.pages = 0;
  invalid();
}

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
  std::vector<Directory::Restart> restarts{{{"returning", 3}, 20001}, {{"peer", 22}, 21000}};
  auto pick = [&] { return Directory::select(listing, self, 5, 500, anchor, restarts); };
  auto initial = pick();
  expect(initial == Candidates{{{"held", 2}, true}, {self, true}, {{"peer", 26}, true},
      {{"returning", 3}, false}}, "incorrect recovery or restart membership");
  expect(initial.front().recordKey() == memberHeartbeatKey("held", 2) &&
      initial.back().recordKey() == memberRegistrationKey("returning", 3),
      "wrong membership record on restart");
  anchor.untilUnixMs = restarts.front().backByUnixMs = listing.dateUnixMs;
  expect(pick() == Candidates{{self, true}, {{"peer", 26}, true}}, "retained an expired protection");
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
  restarts.push_back({{"unknown", 22}, 21000});
  invalid(pick);
  add(memberDrainKey("unknown", 22), 19900, 20500);
  invalid(pick);
  listing.objects.pop_back();
  restarts.pop_back();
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
      f.store.queued = [&] { return kj::mv(gate.promise); };
      auto run = [&]() -> kj::Promise<bool> {
        if (direct) {
          auto result = co_await f.owner.change(terms, proposed);
          co_return result.status == Takeover::OPEN;
        }
        auto result = co_await f.owner.withoutRelease(terms, proposed);
        co_return result.status == PartnerSwitchResult::OPEN && !result.wroteRelease && !result.requiresNewCut;
      };
      auto attempt = run();
      expect(!attempt.poll(wait) && f.store.writes == 0 && f.store.membershipReads == 1 &&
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
      expect(f.store.membershipReads == 2 && opened == (kind == "none") &&
          f.store.writes == (opened ? 2 : 0) && !f.store.bucket.contains(name(1, EpochKey::RELEASED)),
          "stale partner create or premature release");
    }
  }
}

void displacedSwitch(kj::WaitScope& wait) {
  for (std::string_view fault: {"earlier", "released", "foreign", "read-back", "void", "higher"}) {
    Switching f;
    auto request = f.proposal();
    auto terms = f.terms();
    unsigned losses = 0;
    PartnerDispatch dispatched;
    terms.observeChange({f.old, request.next, dispatched, [&] {
      ++losses;
      f.owner.displaced();
    }});
    if (fault == "earlier") {
      auto rival = request.next;
      rival.nonce = std::string(32, 'c');
      f.store.listed = 2;
      f.store.bucket[name(2)] = f.codec.encodeTerm(rival);
    } else if (fault == "released" || fault == "foreign") {
      auto member = self;
      if (fault == "foreign") ++member.nodeEpoch;
      f.store.bucket[name(1, EpochKey::RELEASED)] = encodeRelease({shard, 1, member}, f.codec.format);
    } else if (fault == "read-back") {
      f.store.listed = 2;
      auto bytes = f.codec.encodeTerm(request.next) + " ";
      expect(f.codec.decodeTerm(bytes) == request.next, "expected the same parsed term");
      f.store.bucket[name(2)] = std::move(bytes);
    } else if (fault == "void") {
      f.store.onWrite = [&]() -> kj::Promise<void> {
        f.store.listed = 2;
        if (f.store.writes == 2) f.store.bucket[name(2, EpochKey::START)] = f.codec.encodeStart(Start::VOID);
        co_return;
      };
    } else {
      f.store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> {
        f.store.listed = 3;
        co_return clue;
      };
    }
    auto result = f.owner.change(terms, request);
    if (fault == "foreign" || fault == "higher") {
      rejected(kj::mv(result), wait);
    } else {
      expect(result.wait(wait).status == Takeover::SUPERSEDED, "served after displacement");
    }
    bool lost = fault != "foreign";
    expect(losses == unsigned(lost) && f.worker.stops == unsigned(lost),
        "did not fence once on conclusive evidence");
    expect(f.store.writes == (fault == "void" ? 2u : fault == "higher" ? 1u : 0u),
        "sent after observing displacement");
  }
}

void uncertainSwitch(kj::WaitScope& wait) {
  for (bool cancel: {false, true}) {
    Switching f;
    auto request = f.proposal();
    PartnerDispatch dispatched;
    auto bind = [&] {
      auto terms = f.terms();
      terms.observeChange({f.old, request.next, dispatched, [] {
        throw std::runtime_error("mistook uncertainty for a competing term");
      }});
      return terms;
    };
    f.store.onWrite = [] { return kj::READY_NOW; };
    f.store.mode = Store::FAILED;
    auto first = bind();
    rejected(f.owner.change(first, request), wait);
    expect(!dispatched.sent && f.worker.stops == 1, "definite failure prevented dispatch");
    f.store.mode = Store::IN_FLIGHT;
    if (cancel) {
      auto gate = kj::newPromiseAndFulfiller<void>();
      f.store.onWrite = [&] { return kj::mv(gate.promise); };
      auto attempt = f.owner.change(first, request);
      expect(!attempt.poll(wait), "cancel missed in-flight term");
    } else {
      rejected(f.owner.change(first, request), wait);
    }
    expect(dispatched.sent && f.store.writes == 2, "forgot dispatched partner term");
    f.store.mode = Store::NORMAL;
    f.store.onWrite = [] { return kj::READY_NOW; };
    auto retry = bind();
    auto drains = f.worker.drains;
    rejected(f.owner.change(retry, request), wait);
    expect(f.store.writes == 2 && dispatched.sent && f.worker.drains == drains,
        "restarted a drain or recreated a term after an empty probe");
    f.store.bucket[name(2)] = f.codec.encodeTerm(request.next);
    f.store.listed = 2;
    f.view.members.push_back({"joined", 55});
    expect(f.owner.change(retry, request).wait(wait).status == Takeover::OPEN &&
        f.store.writes == 3 && f.worker.stops == 1 &&
        f.store.bucket.at(name(2, EpochKey::START)) == f.codec.encodeStart(Start::OPEN),
        "failed to resume the original term after a late reply");
  }
}

void replaySwitch(kj::WaitScope& wait) {
  for (std::string_view fault: {"none", "cancel", "visible", "conflict", "other", "lease",
          "namespace", "release", "handover", "changed", "absent", "definite"}) {
    Switching f;
    auto request = f.proposal();
    const auto expected = f.codec.encodeTerm(request.next);
    PartnerDispatch dispatch;
    unsigned losses = 0;
    auto bind = [&] {
      auto terms = f.terms();
      terms.observeChange({f.old, request.next, dispatch, [&] { ++losses; }});
      return terms;
    };
    auto first = bind();
    f.store.mode = Store::IN_FLIGHT;
    f.store.onWrite = [] { return kj::READY_NOW; };
    if (fault == "cancel") {
      auto pending = kj::newPromiseAndFulfiller<void>();
      f.store.onWrite = [&] { return kj::mv(pending.promise); };
      auto attempt = f.owner.change(first, request);
      expect(!attempt.poll(wait), "missed sent request");
    } else {
      rejected(f.owner.change(first, request), wait);
    }
    expect(dispatch.sent && dispatch.unresolved == expected && f.worker.stops == 1 &&
        f.store.writes == 1 && f.worker.drains == 1, "lost first dispatch or fence");

    // The old term is still latest. The former selection would now fail
    // both membership and partner eligibility at a fresh dispatch.
    f.store.current = {self, {"replacement", 52}};
    f.view.members = f.store.current;
    f.view.links.clear();
    const auto checks = f.store.membershipReads;
    f.store.mode = Store::NORMAL;
    f.store.onWrite = [&]() -> kj::Promise<void> {
      f.store.listed = 2;
      if (fault == "conflict") f.store.bucket[name(2)] = expected;
      if (fault == "other") f.store.bucket[name(2)] = expected + " ";
      co_return;
    };
    if (fault == "visible") {
      f.store.bucket[name(2)] = expected;
      f.store.listed = 2;
    }
    if (fault == "lease") f.store.queued = [&] { f.worker.live = false; return kj::READY_NOW; };
    if (fault == "namespace") f.store.active = false;
    if (fault == "release") {
      f.store.bucket[name(1, EpochKey::RELEASED)] = encodeRelease({shard, 1, self}, f.codec.format);
    }
    if (fault == "handover") {
      f.worker.upload = []() -> kj::Promise<void> { KJ_FAIL_REQUIRE("still draining"); };
    }
    if (fault == "changed") request.next.nonce.assign(32, 'z');
    if (fault == "absent") {
      f.store.listed = 0;
      f.store.grouped = true;
    }
    auto retry = bind();
    auto replay = [&] {
      return retry.replayChange([&] { return f.owner.recheckHandover(); });
    };
    if (fault == "definite") {
      f.store.mode = Store::FAILED;
      rejected(replay(), wait);
      expect(dispatch.sent && dispatch.unresolved == expected && f.store.writes == 2,
          "definite retry failure erased the still unresolved first request");
    } else if (fault == "other") {
      rejected(replay(), wait);
      expect(losses == 1 && f.store.writes == 2 && !f.store.bucket.contains(name(2, EpochKey::START)),
          "accepted a different byte winner");
    } else if (fault == "none" || fault == "cancel" || fault == "visible" || fault == "conflict") {
      replay().wait(wait);
      expect(f.store.writes == (fault == "visible" ? 1u : 2u) &&
          f.store.attempts.front() == std::pair{name(2), expected} &&
          f.store.attempts.back() == f.store.attempts.front() && f.store.bucket.at(name(2)) == expected,
          "wrong conditional replay or rewrote a visible winner");
      auto result = f.owner.change(retry, request).wait(wait);
      expect(result.status == Takeover::OPEN && f.store.membershipReads == checks &&
          f.worker.stops == 1 && f.worker.drains == (fault == "visible" ? 1u : 2u) &&
          !dispatch.unresolved && !losses, "replanned or lost the original winner");
      const auto writes = f.store.writes;
      replay().wait(wait);
      expect(f.store.writes == writes, "recreated a resolved term");
    } else {
      rejected(replay(), wait);
      expect(f.store.writes == 1 && dispatch.sent && f.worker.stops == 1,
          "replayed without authority or with different bytes");
    }
  }
}

void retainedSwitch(kj::WaitScope& wait) {
  Switching f;
  auto terms = f.terms();
  auto proposal = f.proposal();
  auto growth = f.owner.growth(terms);
  expect(growth.state == PartnerGrowth::DRAINING && f.worker.stops == 1 &&
      terms.fenced(f.old) && !terms.fenced(proposal.next), "growth did not fence immediately");
  auto upload = kj::newPromiseAndFulfiller<void>();
  f.worker.upload = [&] { return kj::mv(upload.promise); };
  {
    auto blocked = f.owner.change(terms, proposal);
    expect(!blocked.poll(wait) && f.worker.drains == 1, "no upload on growth");
  }
  expect(f.owner.fence() == PartnerFence{} && !f.store.writes, "cancel dropped the drain");
  f.worker.upload = [] { return kj::READY_NOW; };
  f.store.confirm = [](AlarmLocator) -> kj::Promise<AlarmLocator> { KJ_FAIL_REQUIRE("lost locator reply"); };
  rejected(f.owner.withoutRelease(terms, proposal), wait);
  expect(f.store.writes == 1 && f.worker.stops == 1 && f.owner.fence().has_value(),
      "repeated the stop or created OPEN without its locator");

  // An interrupted create may be resumed through a fresh bucket adapter.
  // Do not recalculate the winning bytes, even after a membership change.
  f.store.confirm = [](AlarmLocator locator) -> kj::Promise<AlarmLocator> { return locator; };
  f.store.incomplete = true;
  f.view.members.push_back({"joined", 55});
  auto replacement = f.terms();
  auto result = f.owner.withoutRelease(replacement, proposal).wait(wait);
  expect(result.status == PartnerSwitchResult::OPEN && f.worker.stops == 1 && f.store.writes == 2 &&
      f.store.bucket.at(name(2)) == f.codec.encodeTerm(proposal.next) &&
      f.store.bucket.at(name(2, EpochKey::START)) == f.codec.encodeStart(Start::OPEN),
      "failed to reuse the exact winner");
}

void liveDrain(kj::WaitScope& wait) {
  // Both switches see the same local size history. Completing the last
  // pending write can remove a silence trigger before the first fence.
  for (bool direct: {false, true}) {
    Store store;
    SwitchWorker worker;
    TermCodecs codecs{37};
    TermRecord old{shard, 1, self, "instance", std::string(32, 'a'), "first", 10,
        {}, 0, {"peer"}, 1};
    store.listed = 1;
    store.bucket[name(1)] = codecs.encodeTerm(old);
    store.bucket[name(1, EpochKey::START)] = codecs.encodeStart(Start::OPEN);
    store.onWrite = [&]() -> kj::Promise<void> { store.listed = 2; return kj::READY_NOW; };
    PartnerView view{store.current, {{"peer", false, false, 101}}, false, 100};
    Database db{{shard.namespaceId, "0000000000000003" + std::string(48, 'b')}, 0};
    Term term{WRITE_GENERATION, old.number};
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
    store.atRelease = [&] { covered = history.confirmed(db, term, 1); };
    if (direct) {
      auto result = owner.change(terms, stale).wait(wait);
      expect(result.status == Takeover::UNCHANGED, "mistook coverage for displacement");
    } else {
      expect(!run(stale).wait(wait), "switched after coverage");
    }
    store.atRelease = [] {};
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

constexpr uint64_t partitionWindow = 6500;  // 4 s TTL + 2500 ms grace.
enum PartitionEvent { COMMIT, TIMER, UPLOAD, RECONNECT, LATE };

// The owner sees the same two live registrations throughout. One reply can
// arrive late for the first commit sent before the disconnect. It cannot
// cover the second commit. An upload can cover only the prefix then present.
void partitionOrder(kj::WaitScope& wait, const MemberTable& timing, bool notice,
    uint64_t elapsed, std::span<const PartitionEvent> order, bool contested = false) {
  const auto cadence = timing.listIntervalMs;
  const auto peer = original.back();
  const Database db{{shard.namespaceId, "0000000000000003" + std::string(48, 'b')}, 0};
  const Term term{WRITE_GENERATION, 1};
  Store store;
  TermCodecs codec{37};
  SwitchWorker worker;
  TermRecord old{shard, 1, self, "instance", std::string(32, 'a'), "first", 10,
      {}, 0, {"peer"}, 1};
  store.listed = 1;
  store.bucket[name(1)] = codec.encodeTerm(old);
  store.bucket[name(1, EpochKey::START)] = codec.encodeStart(Start::OPEN);
  const auto initial = store.bucket;
  SizeHistory history({db, term, 1, 0, 4096, 0});
  uint64_t now = 0;
  PartnerLinks links(old, timing, [&] { return now; }, [] {});
  links.membership(original);
  links.connection({self, peer, 1, true});
  PartnerSwitch owner(worker, links.bind(4, [&](const auto& visit) { visit(history); }),
      [] { return false; }, codec.format);
  unsigned losses = 0;
  PartnerDispatch dispatch;
  std::optional<TermRecord> candidate;
  auto terms = store.terms(codec, self, &owner);
  auto drain = kj::newPromiseAndFulfiller<void>();
  worker.upload = [&] { return kj::mv(drain.promise); };
  store.onWrite = [&]() -> kj::Promise<void> { store.listed = 2; return kj::READY_NOW; };
  std::optional<kj::Promise<Takeover>> changing;
  uint64_t admitted = 0, covered = 0;
  auto commit = [&] {
    SizeHistory::Change write(history, 4096, 1);
    write.commit();
    ++admitted;
    links.changed();
  };
  if (!notice) commit();
  links.connection({self, peer, 1, false});
  for (auto tick = cadence; tick < partitionWindow - 1; tick += cadence) {
    now = tick;
    links.membership(original);
  }
  now = partitionWindow - 1;
  expect(links.nextCheckMs() == 2, "LIST changed the silence deadline");
  bool connected = false, stopping = false;
  uint64_t decision = 0;
  std::string trace;
  for (auto event: order) {
    trace += "CTURL"[event];
    switch (event) {
      case COMMIT:
        if (!changing) commit();
        break;
      case TIMER:
        now = elapsed;
        links.changed();
        break;
      case UPLOAD:
        covered = admitted;
        history.confirmed(db, term, admitted);
        links.changed();
        break;
      case RECONNECT:
        connected = true;
        links.connection({self, peer, 2, true});
        links.connection({self, peer, 1, false});
        break;
      case LATE:
        if (notice) {
          stopping = true;
          links.stopping(peer, now + 10000);
        } else {
          covered = std::max(covered, uint64_t{1});
          history.confirmed(db, term, 1);
          links.changed();
        }
        break;
    }
    if (!changing) {
      bool required = stopping || (!connected && now > partitionWindow && admitted > covered);
      auto p = owner.propose(std::string(32, 'b'), now);
      KJ_REQUIRE(bool(p) == required, "wrong partition decision", trace.c_str(), elapsed, cadence, notice);
      if (p) {
        decision = now;
        if (contested) {
          candidate = p->next;
          terms.observeChange({old, *candidate, dispatch, [&] {
            ++losses;
            owner.displaced();
          }});
        }
        changing.emplace(owner.change(terms, *p));
      }
    }
    if (changing) {
      expect(!changing->poll(wait) && worker.stops == 1 && worker.drains == 1 && terms.fenced(old),
          "lost old-term fence while uploading");
    }
    expect(store.bucket == initial && !store.writes, "changed term before drain");
  }
  if (contested) {
    // A different proposal won while this owner was flushing its tail.
    // The old fence must survive and this writer must not publish a start.
    expect(changing && candidate, "expected a partner change during the outage");
    auto winner = *candidate;
    winner.nonce = std::string(32, 'c');
    store.bucket[name(2)] = codec.encodeTerm(winner);
    store.listed = 2;
    const auto disputed = store.bucket;
    drain.fulfiller->fulfill();
    expect(changing->wait(wait).status == Takeover::SUPERSEDED && losses == 1 &&
        terms.fenced(old) && worker.stops == 1 && !store.writes && store.bucket == disputed,
        "published or resumed after a competing term won the partition");
  } else if (changing) {
    drain.fulfiller->fulfill();
    expect(changing->wait(wait).status == Takeover::OPEN, "partition did not open the next term");
    TermRecord next{shard, 2, self, old.instance, std::string(32, 'b'), "partners", decision,
        self, 1, {}, 0};
    auto expected = initial;
    expected[name(2)] = codec.encodeTerm(next);
    expected[name(2, EpochKey::START)] = codec.encodeStart(Start::OPEN);
    expect(store.bucket == expected && store.writes == 2 && terms.fenced(old) && !terms.fenced(next),
        "wrong owner, partners, start or release after partition");
  } else {
    expect(!terms.fenced(old) && !worker.stops, "stopped a serviceable term");
  }
}

void partitionRejoin(kj::WaitScope& wait, const MemberTable& timing) {
  const auto peer = original.back();
  Switching f;
  uint64_t now = 0;
  PartnerLinks links(f.old, timing, [&] { return now; }, [] {});
  PartnerSwitch owner(f.worker, links.bind(4, [](const auto&) {}), [] { return false; }, f.codec.format);
  auto terms = f.store.terms(f.codec, self, &owner);
  auto local = [&] {
    auto state = owner.growth(terms);
    expect(state.localOnly && state.recorded == 0 && state.defaultPartners == 1 && !f.worker.stops &&
        !f.store.writes, "lost local flush before a stable return");
  };
  links.membership(original);
  links.connection({self, peer, 1, true});
  now = partitionWindow - 1;
  local();
  links.connection({self, peer, 1, false});
  ++now;
  links.connection({self, peer, 2, true});
  expect(links.nextCheckMs() == partitionWindow, "reused a flapping connection");
  for (auto tick = partitionWindow + timing.listIntervalMs; tick < 2 * partitionWindow; tick += timing.listIntervalMs) {
    now = tick;
    links.membership(original);
    local();
  }
  now = 2 * partitionWindow - 1;
  links.connection({self, peer, 1, false});
  local();
  ++now;
  auto state = owner.growth(terms);
  expect(!state.localOnly && state.state == PartnerGrowth::DRAINING && terms.fenced(f.old),
      "did not fence at the stability boundary");
  auto next = owner.propose(std::string(32, 'b'), now).value();
  auto result = owner.change(terms, next).wait(wait);
  TermRecord restored{shard, 2, self, f.old.instance, std::string(32, 'b'), "partners", now,
      self, 1, {"peer"}, 1};
  expect(result.status == Takeover::OPEN && f.worker.drains == 1 && f.store.writes == 2 &&
      f.store.bucket.at(name(2)) == f.codec.encodeTerm(restored) &&
      f.store.bucket.at(name(2, EpochKey::START)) == f.codec.encodeStart(Start::OPEN),
      "return did not restore the partner in a new OPEN");
}

// With three partners the first silent socket still leaves two votes.
// Neither its clock nor a stop that left quorum starts the second clock.
void partitionQuorum(const MemberTable& timing) {
  const Member second{"second", 12}, third{"third", 8};
  const auto peer = original.back();
  const std::vector<Member> members{second, third, self, peer};
  const TermRecord open{shard, 1, self, "instance", std::string(32, 'a'), "first", 10,
      {}, 0, {"peer", "second", "third"}, 2};
  for (bool notice: {false, true}) {
    uint64_t now = 0;
    PartnerLinks links(open, timing, [&] { return now; }, [] {});
    links.membership(members);
    for (auto member: {peer, second, third}) links.connection({self, member, 1, true});
    auto refresh = links.bind(4, [](const auto&) {});
    auto plan = [&](bool pending) {
      auto view = refresh.sample();
      view.writesPending = pending;
      return planPartners(open, view);
    };
    if (notice) links.stopping(peer, 20000);
    links.connection({self, peer, 1, false});
    now = partitionWindow + 1;
    expect(plan(true).change == PartnerChange::KEEP, "replaced with enough votes");
    links.connection({self, second, 1, false});
    now += partitionWindow;
    expect(plan(true).change == PartnerChange::KEEP, "borrowed the first socket's timer");
    ++now;
    expect(plan(false).change == PartnerChange::KEEP, "changed an idle shard");
    auto replacement = plan(true);
    expect(replacement.change == PartnerChange::REPLACE &&
        replacement.partners == std::vector<std::string>{"third"} && replacement.confirmations == 1,
        "did not keep the remaining partner");
  }
}

void partitionOrders(kj::WaitScope& wait) {
  for (uint32_t cadence: {200u, 1000u}) {
    MemberTable timing{.grantedTtlSeconds = 4, .livenessGraceMs = 2500, .listIntervalMs = cadence};
    partitionQuorum(timing);
    partitionRejoin(wait, timing);
    const std::array race{COMMIT, TIMER, LATE, RECONNECT, UPLOAD};
    partitionOrder(wait, timing, false, partitionWindow + 1, race, true);
    for (bool notice: {false, true}) {
      for (auto elapsed: {partitionWindow - 1, partitionWindow, partitionWindow + 1}) {
        std::array order{COMMIT, TIMER, UPLOAD, RECONNECT, LATE};
        do {
          partitionOrder(wait, timing, notice, elapsed, order);
        } while (std::next_permutation(order.begin(), order.end()));
      }
    }
  }
}

void linkNotices() {
  MemberTable timing{.grantedTtlSeconds = 1, .livenessGraceMs = 4, .listIntervalMs = 800};
  TermRecord open{shard, 1, self, "instance", std::string(32, 'a'), "first", 10,
      {}, 0, {"peer", "second"}, 1};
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
  expect(current().links[0].notice == Connection::Notice::DISPENSABLE &&
      planPartners(open, current()).change == PartnerChange::KEEP, "reclassified an old stop");
  ++now;
  links.connection({self, second, 2, true});
  now += 1004;
  links.connection({self, second, 3, true});
  expect(current().links[1].unchangedMs == 0, "replacement inherited continuous reachability");
  links.stopping(second, 73);
  expect(current().links[1].notice == Connection::Notice::REQUIRED &&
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
  TermRecord open{shard, 1, self, "one", std::string(32, 'd'), "first", 1, {}, 0, {"peer"}, 1};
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
  TermRecord old{shard, 1, self, "instance", std::string(32, 'a'), "first", 10, {}, 0, {"peer"}, 1};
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
  pair.previousOwner = old.owner;
  pair.previousTerm = old.number;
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
    expect(f.worker.stops == 1 && terms.fenced(f.old), "idle owner did not fence synchronously");
    auto proposal = owner.propose(nonce, 12).value();
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.store.queued = [&] { return kj::mv(gate.promise); };
    auto attempt = owner.withoutRelease(terms, proposal);
    expect(!attempt.poll(wait) && !f.store.writes && f.worker.drains == 1, "missed final dispatch wait");
    events.lost();
    events.connected(watch, {self, peer, 2, true});
    sessions.connection({self, peer, 1, false});
    gate.fulfiller->fulfill();
    bool won = false;
    try { won = attempt.wait(wait).status == PartnerSwitchResult::OPEN; } catch (const kj::Exception&) {}
    expect(!won && !f.store.writes, "reconnected partner passed the final check");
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
        f.store.membershipReads == (changedLocally ? 0u : 1u) && !f.store.writes &&
        f.owner.fence().has_value(), "dispatched with a replaced membership snapshot");
  }
}

// Only the store and the binding normally supplied by the node are
// substitutes. The bucket checks and the term adapter are the real ones.
struct FinishDisk final: PartnerIO {
  Database db{{shard.namespaceId, "0000000000000003" + std::string(48, 'b')}, 0};
  Term epoch{WRITE_GENERATION, 1};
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
  TermRecord old{shard, 1, {"previous", 8}, "prior", std::string(32, 'd'), "first", 10,
      {}, 0, {self.nodeId}, 1};
  TermRecord next{shard, 2, {"next", 10}, "instance", std::string(32, 'e'), "takeover", 12,
      old.owner, 1, {}, 0};
  Store store;

  Transfer() {
    store.listed = 1;
    store.current = {next.owner};
    store.bucket[name(1)] = codec.encodeTerm(old);
    store.bucket[name(1, EpochKey::START)] = codec.encodeStart(Start::OPEN);
    store.onWrite = [&]() -> kj::Promise<void> { store.listed = 2; return kj::READY_NOW; };
  }
  PeerIdentity identity(Member member) {
    return {{member.nodeId, bucket.clusterId, {}}, member.nodeEpoch};
  }
  void successor() {
    store.bucket[name(2)] = codec.encodeTerm(next);
    store.listed = 2;
  }
};

void finishAuthority(kj::WaitScope& wait) {
  for (auto fault: {"none", "instance", "epoch", "stranger", "old-void", "released", "later",
                    "missing-start", "inactive", "generation", "skipped-open", "retired", "changed",
                    "void-candidate", "released-candidate"}) {
    Transfer f;
    f.successor();
    auto terms = f.store.terms(f.codec);
    auto kind = std::string_view(fault);
    FinishRequest proof{shard, {1, 1}, {1, 2}, f.next.owner, f.next.instance, self.nodeId};
    if (kind == "instance") proof.instance += 'x';
    if (kind == "epoch") ++proof.sender.nodeEpoch;
    if (kind == "stranger") proof.partner = "foreign";
    if (kind == "old-void") f.store.bucket[name(1, EpochKey::START)] = f.codec.encodeStart(Start::VOID);
    if (kind == "released") f.store.bucket[name(1, EpochKey::RELEASED)] =
        encodeRelease({shard, 1, f.old.owner}, f.bucket.format);
    if (kind == "void-candidate") f.store.bucket[name(2, EpochKey::START)] = f.codec.encodeStart(Start::VOID);
    if (kind == "released-candidate") f.store.bucket[name(2, EpochKey::RELEASED)] =
        encodeRelease({shard, 2, f.next.owner}, f.bucket.format);
    if (kind == "missing-start") f.store.bucket.erase(name(1, EpochKey::START));
    if (kind == "inactive") f.store.active = false;
    if (kind == "generation") ++proof.successor.generation;
    if (kind == "retired") {
      f.old.partners = {proof.partner = "retired"};
      f.store.bucket[name(1)] = f.codec.encodeTerm(f.old);
    }
    if (kind == "later" || kind == "skipped-open") {
      auto latest = f.next;
      latest.number = 3;
      latest.previousTerm = 2;
      latest.previousOwner = f.next.owner;
      f.store.bucket[name(3)] = f.codec.encodeTerm(latest);
      f.store.listed = 3;
      if (kind == "skipped-open") {
        proof.successor.number = 3;
        f.store.bucket[name(2, EpochKey::START)] = f.codec.encodeStart(Start::VOID);
        expect(proof.verify(terms).wait(wait), "failed to step across VOID");
        f.store.bucket[name(2, EpochKey::START)] = f.codec.encodeStart(Start::OPEN);
      }
    }
    if (kind == "changed") {
      f.store.duringCheck = [&] {
        if (f.store.checks == 2) {
          f.next.nonce.assign(32, 'f');
          f.successor();
        }
      };
    }
    expect(proof.verify(terms).wait(wait) == (kind == "none"), "wrong finish authority");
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
            proof.previous == disk.epoch && proof.successor.number == f.next.number);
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
      output.setGeneration(WRITE_GENERATION);
      output.setShard(shard.number);
    };
    setScope(request.initPrevious());
    setScope(request.initSuccessor());
    request.getPrevious().setTerm(1);
    request.getSuccessor().setTerm(2);
    if (kind == "shard") request.getSuccessor().setShard(4);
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
  f.successor();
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
    [&](const TermRecord& pending) { return pending == f.next; }, {},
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
        expect(scope == shard && term == Term{1, 2} && dbs.size() == 1 && dbs[0].object == disk.db.object &&
            dbs[0].number == (pages ? 19u : 0u), "unrelated partner hint");
        if (++pages == 2) {
          arrived.fulfiller->fulfill();
          return kj::mv(gate.promise);
        }
        return kj::READY_NOW;
      });
  io.provider->getTimer().timeoutAfter(10 * kj::SECONDS, kj::mv(arrived.promise)).wait(wait);
  expect(!pending.poll(wait) && !f.store.bucket.contains(name(2, EpochKey::START)), "early OPEN");
  commit.number = 2;
  commit.preChecksum = commit.postChecksum;
  sender.send(self.nodeId, commit, false).wait(wait);
  expect(confirmed == 1, "new acknowledgement after partner finish");
  gate.fulfiller->fulfill();
  auto result = pending.wait(wait);
  expect(result.status == Takeover::OPEN && result.received == 1 &&
      terms.start(shard, 2).wait(wait) == Start::OPEN, "missing remote finish");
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

// One successor, two attempts. The first has A and B. While the
// locator is pending another handle learns that A permanently retired.
// With three original partners and two confirmations B alone cannot open.
void retirementBeforeOpen(kj::WaitScope& wait) {
  struct Answers final: TermPartners {
    bool retry = false;
    kj::Promise<void> finish(TermRecord, TermRecord, DatabaseSink, Answer answer) override {
      answer("a", true);
      answer("b", true);
      if (retry) answer("c", true);
      return kj::READY_NOW;
    }
  };
  for (std::optional<Start> concurrent: std::array{std::optional<Start>{},
           std::optional{Start::OPEN}, std::optional{Start::VOID}}) {
    Store store;
    store.current = {self};
    store.listed = 1;
    TermRecord old{shard, 1, {"previous", 8}, "previous", std::string(32, 'd'), "first", 10,
        {}, 0, {"a", "b", "c"}, 2};
    TermRecord next{shard, 2, self, "instance", std::string(32, 'e'), "takeover", 12, old.owner, 1, {}, 0};
    TermCodecs codec{37};
    store.bucket[name(1)] = codec.encodeTerm(old);
    store.bucket[name(1, EpochKey::START)] = codec.encodeStart(Start::OPEN);
    store.onWrite = [&]() -> kj::Promise<void> { store.listed = 2; return kj::READY_NOW; };
    auto key = name(2, EpochKey::START);
    auto locator = kj::newPromiseAndFulfiller<void>();
    unsigned locators = 0;
    store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> {
      if (!locators++) co_await locator.promise;
      co_return clue;
    };
    auto terms = store.terms(codec);
    Answers answers;
    auto pending = takeOver(terms, answers, next, store.current, {});
    expect(!pending.poll(wait) && locators == 1 && !store.bucket.contains(key), "missed locator wait");

    auto late = kj::newPromiseAndFulfiller<void>();
    bool delayed = true;
    store.retired = [&](std::string id) -> kj::Promise<bool> {
      if (std::exchange(delayed, false)) {
        co_await late.promise;
        co_return false;
      }
      co_return id == "a";
    };
    auto stale = terms.declaredLost("a");
    expect(!stale.poll(wait), "missed late absence");
    auto other = store.terms(codec);
    expect(other.declaredLost("a").wait(wait) && terms.retirementSeen("a"), "retirement not shared");
    late.fulfiller->fulfill();
    expect(stale.wait(wait) && terms.retirementSeen("a"), "late absence undid retirement");
    if (concurrent) store.bucket[key] = codec.encodeStart(*concurrent);
    locator.fulfiller->fulfill();
    auto result = pending.wait(wait);
    auto openWrites = [&] {
      return std::ranges::count(store.attempts, std::pair{key, codec.encodeStart(Start::OPEN)});
    };
    expect(!openWrites(), "sent OPEN with a retired answer");
    if (concurrent) {
      expect(result.status == (*concurrent == Start::OPEN ? Takeover::OPEN : Takeover::SUPERSEDED),
          "ignored decided start at veto");
      continue;
    }
    expect(result.status == Takeover::WAITING && result.received == 1 && result.required == 2 &&
        result.retiredPartners.contains("a") && result.waitingFor == std::vector<std::string>{"c"} &&
        !store.bucket.contains(key), "incorrect wait after retirement");
    answers.retry = true;
    auto resumed = takeOver(other, answers, next, store.current, {}).wait(wait);
    expect(resumed.status == Takeover::OPEN && resumed.received == 2 && resumed.required == 2 &&
        openWrites() == 1 && store.bucket.at(key) == codec.encodeStart(Start::OPEN),
        "failed to open on B and C");
  }
}

void finishBeforeOpen(kj::WaitScope& wait) {
  Store store;
  store.current = {self};
  store.listed = 1;
  TermRecord old{shard, 1, {"previous", 8}, "previous", std::string(32, 'd'), "first", 10,
      {}, 0, {self.nodeId}, 1};
  TermRecord next{shard, 2, self, "instance", std::string(32, 'e'), "takeover", 12, old.owner, 1, {}, 0};
  state::Bucket expected{37, std::string(32, 'a')};
  TermCodecs codec{expected.format};
  store.bucket[name(1)] = codec.encodeTerm(old);
  store.bucket[name(1, EpochKey::START)] = codec.encodeStart(Start::OPEN);
  store.onWrite = [&]() -> kj::Promise<void> { store.listed = 2; return kj::READY_NOW; };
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
    scope.setGeneration(disk.epoch.generation);
    scope.setTerm(disk.epoch.number);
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
        due = disk.pageSent && scope == shard && t.number == next.number && dbs == std::vector{disk.db};
        return kj::READY_NOW;
      });
  expect(!takeover.poll(wait) && due && atOpen && !store.bucket.contains(name(2, EpochKey::START)),
      "did not hold OPEN after the final page");
  expect(append(2) == rpc::AppendResult::REFUSED && disk.writes == 1 && disk.closed &&
      !store.bucket.contains(name(2, EpochKey::START)), "old partner confirmed after finish");
  gate.fulfiller->fulfill();
  expect(takeover.wait(wait).status == Takeover::OPEN && terms.start(shard, 2).wait(wait) == Start::OPEN,
      "successor failed to open");
}

struct MarkerReader final: state::MarkerStore {
  const state::Bucket expected{37, std::string(32, 'a')};
  state::Bucket visible = expected;
  bool required = false, unavailable = false;
  unsigned scans = 0;
  std::function<kj::Promise<void>()> lastPage = [] { return kj::READY_NOW; };

  kj::Promise<std::optional<state::Bucket>> read() override {
    if (unavailable) failStorage("marker read failed");
    co_return visible;
  }
  kj::Promise<bool> exists(state::Marker) override { return false; }
  kj::Promise<void> visitFeatures(std::function<void(const state::Feature&)> visit) override {
    ++scans;
    visit({"annotation", state::Feature::MAY_IGNORE, expected.format});
    co_await lastPage();
    if (required) visit({"compression", state::Feature::MUST_UNDERSTAND, expected.format});
  }
  std::optional<std::string> localClusterId() override { return expected.clusterId; }
  void rememberClusterId(std::string) override { KJ_FAIL_REQUIRE("changed directory binding"); }
  kj::Promise<bool> clusterEmpty() override { KJ_FAIL_REQUIRE("unexpected setup"); }
  kj::Promise<bool> createOnce(state::Bucket) override { KJ_FAIL_REQUIRE("unexpected create"); }
  kj::Promise<std::optional<state::BucketError>> registerOnce(state::Bucket, state::Feature,
      std::vector<state::MemberFeatures>) override { KJ_FAIL_REQUIRE("unexpected registration"); }

  kj::Promise<void> check() {
    state::MemberFeatures local{self.nodeId, expected.clusterId, {}};
    auto error = co_await state::checkBucket(*this, expected.format, expected, state::Access::READ, local);
    KJ_REQUIRE(!error, "bucket rejected");
  }
};

void markerBeforeTerm(kj::WaitScope& wait) {
  MarkerReader reader;
  Store store;
  store.marker = [&] { return reader.check(); };
  auto terms = store.terms();
  terms.checkMarker().wait(wait);
  unsigned passed = 0;
  auto attempt = [&]() -> kj::Promise<void> {
    co_await terms.checkMarker();
    ++passed;
    auto result = co_await terms.createTerm(proposal(), original, {});
    KJ_REQUIRE(result == Creation::MATCH);
    co_await terms.createStart(shard, 9, Start::OPEN);
  };

  // A successful startup check is not evidence for a queued attempt.
  for (unsigned fault = 0; fault < 3; ++fault) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    reader.lastPage = [&] { return kj::mv(gate.promise); };
    auto pending = attempt();
    expect(!pending.poll(wait) && !store.writes && reader.scans == fault + 2,
        "term did not wait for the entire feature listing");
    if (fault == 0) reader.visible.clusterId[0] = 'b';
    if (fault == 1) reader.required = true;
    if (fault == 2) store.live = false;
    gate.fulfiller->fulfill();
    rejected(kj::mv(pending), wait);
    expect(!passed && !store.writes, "failed or stale marker check allowed a term");
    reader.visible = reader.expected;
    reader.required = false;
    store.live = true;
  }
  reader.lastPage = [] { return kj::READY_NOW; };
  reader.unavailable = true;
  rejected(attempt(), wait);
  reader.unavailable = false;
  store.live = false;
  rejected(attempt(), wait);
  expect(store.markers == 5 && !store.writes, "checked without a lease or ignored storage failure");
  store.live = true;
  attempt().wait(wait);
  expect(store.markers == 6 && reader.scans == 5 && passed == 1 && store.writes == 2 &&
      store.bucket.at(name(9, EpochKey::START)) == "open", "fresh retry did not check and open once");
}

void evidence(kj::WaitScope& wait) {
  Store store;
  auto terms = store.terms();
  terms.checkMarker().wait(wait);
  expect(store.markers == 1 && terms.active(shard).wait(wait), "skipped marker or namespace");
  store.active = false;
  expect(!terms.active(shard).wait(wait) && store.checks == 2, "cached live namespace");
  expect(!terms.declaredLost("absent").wait(wait) && terms.declaredLost("retired").wait(wait),
      "membership loss counted as retirement");
  rejected(terms.active(other), wait);

  store.bucket[name(9)] = Records{}.encodeTerm(proposal());
  store.bucket[name(8)] = "eight";
  auto previousCalls = TestListingProgress::calls;
  expect(terms.latest(shard).wait(wait)->number == 9 && store.lists == 2 && store.reads == 1,
      "latest skipped a page or read the wrong key");
  expect(TestListingProgress::calls == previousCalls + 2, "missed a term page");
  store.cycle = 1;
  rejected(terms.latest(shard), wait);
  expect(store.cycle == 4, "passed a repeated term cursor");
  store.cycle = 0;
  expect(terms.latest(shard).wait(wait)->number == 9, "failed to restart term listing");
  expect(terms.previous(shard, 9).wait(wait)->number == 8, "wrong predecessor");
  expect(!terms.previous(shard, 1).wait(wait), "invented term zero");
  store.failListing = true;
  rejected(terms.latest(shard), wait);
  store.bucket.erase(name(8));
  rejected(terms.previous(shard, 9), wait);
  for (auto bad : {"other", "eight", "invalid"}) {
    store.bucket[name(9)] = bad;
    rejected(terms.previous(shard, 10), wait);
  }
}

void locatorBeforeOpen(kj::WaitScope& wait) {
  for (bool first: {true, false}) {
    Store store;
    auto terms = store.terms();
    auto claim = proposal();
    if (first) {
      claim.number = 1;
      claim.previousTerm = 0;
      claim.previousOwner.reset();
      claim.reason = "first";
    } else {
      claim.previousOwner = self;
      claim.reason = "partners";
    }
    store.listed = claim.number;
    auto gate = kj::newPromiseAndFulfiller<void>();
    AlarmLocator wanted{self.nodeId, self.nodeEpoch, shard, claim.number, claim.nonce};
    unsigned proofs = 0;
    store.confirm = [&](AlarmLocator locator) -> kj::Promise<AlarmLocator> {
      expect(locator == wanted && key(locator) == key(wanted), "wrong locator for the matched proposal");
      ++proofs;
      co_await gate.promise;
      co_return locator;
    };
    expect(terms.createTerm(claim, original, {}).wait(wait) == Creation::MATCH, "term did not win");
    auto pending = terms.createStart(shard, claim.number, Start::OPEN);
    expect(!pending.poll(wait) && proofs == 1 && store.writes == 1 && store.bucket.size() == 1,
        "sent OPEN before the locator was confirmed");
    store.mode = Store::LOST;
    gate.fulfiller->fulfill();
    expect(pending.wait(wait) == Start::OPEN && store.writes == 2 &&
        store.bucket.at(name(claim.number, EpochKey::START)) == "open", "lost OPEN reply");
    expect(terms.createStart(shard, claim.number, Start::OPEN).wait(wait) == Start::OPEN &&
        proofs == 1 && store.writes == 2, "read-back republished a retired locator or start");
  }
}

kj::Promise<void> checkHolder(const kj::Directory& disk, const TermRecord& first,
    const Database& facet, Store& store) {
  Term term{WRITE_GENERATION, first.number};
  Handover local{4,
    [&](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
      // The drained index records two admissions independently of how far
      // this holder got persisting its terminal settlement.
      return std::optional{Handover::Page{1, {{facet, term, 2}}}};
    },
    [&](Database db, Term t) -> kj::Promise<OwnerEvidence> {
      return RecoveryJournal(disk, db, t).read();
    },
    [&](std::string path) -> kj::Promise<bool> {
      expect(path == key(FacetKey{facet, true}), "checked a different facet mark");
      auto result = co_await store.get(std::move(path));
      requireStorage(result.status == 200 || result.status == 404, "unknown facet mark");
      co_return result.status == 200;
    }};
  co_await local.verify(first);
}

// Both recorded partners must answer (two partners, one confirmation).
// The term and alarm services are fixtures. Reopen a separate real journal
// for each holder after draining and discarding all in-memory proofs.
void restartBeforeOpen(kj::WaitScope& wait, bool stale) {
  const TermRecord first{shard, 1, self, "instance", std::string(32, '1'), "first", 10,
      {}, 0, {"peer", "other"}, 1};
  const TermRecord next{shard, 2, original.back(), "instance", std::string(32, '2'), "takeover", 20,
      self, 1, {"other"}, 1};
  const Database facet{{shard.namespaceId, "0000000000000003" + std::string(48, 'a')}, 3};
  const Term term{WRITE_GENERATION, first.number};
  const auto oldClue = termLocator(first), newClue = termLocator(next);
  struct RestartRecords: Records {
    TermRecord first, next;
    std::optional<TermRecord> decodeTerm(std::string_view bytes) const {
      if (bytes == encodeTerm(first)) return first;
      if (bytes == encodeTerm(next)) return next;
      return {};
    }
  } records{{}, first, next};

  Store store;
  store.current.push_back({"other", 27});
  store.listed = first.number;
  store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> {
    store.bucket.emplace(key(clue), "");
    return clue;
  };
  {
    auto owner = store.terms(records, first.owner);
    expect(owner.createTerm(first, store.current, {}).wait(wait) == Creation::MATCH &&
        owner.createStart(shard, 1, Start::OPEN).wait(wait) == Start::OPEN &&
        store.bucket.contains(key(oldClue)), "first OPEN skipped its locator");
  }

  auto path = (std::filesystem::temp_directory_path() / "holder-restart-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(path.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(path, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto reopen = [&](const std::string& id) {
    return fs->getRoot().openSubdir(fs->getCurrentPath().evalNative((path + "/" + id).c_str()),
        kj::WriteMode::MODIFY);
  };
  for (const auto& id: first.partners) {
    std::filesystem::create_directory(path + "/" + id);
    auto disk = reopen(id);
    RecoveryJournal journal(*disk, facet, term);
    RecordBorrows borrows;
    auto held = borrows.borrow();
    journal.expose(1);
    auto drained = borrows.close();
    expect(!drained.poll(wait), "drained a borrowed record");
    if (!stale || id == first.partners.front()) journal.expose(2);
    held.reset();
    drained.wait(wait);
  }
  store.bucket.emplace(key(FacetKey{facet, false}), "binding");
  store.bucket.emplace(key(FacetKey{facet, true}), "");
  for (const auto& id: first.partners) {
    auto disk = reopen(id);
    RecoveryJournal journal(*disk, facet, term);
    bool uncertain = id == first.partners.back();
    if (!uncertain) journal.settle(2, DeletionBasis::FACET);
    else if (stale) journal.settle(1, DeletionBasis::FACET);
  }

  store.current.erase(store.current.begin());  // The first owner has left membership.
  auto successor = store.terms(records, next.owner);
  bool discovered = false;
  LocatorRecovery<decltype(successor)> discovery(successor, {
    [&](const Member& member) { return member.nodeId == self.nodeId; },
    [&](TermRecord current) -> kj::Promise<void> {
      discovered = current.number == first.number;
      return kj::READY_NOW;
    },
    [&](AlarmLocator clue) -> kj::Promise<bool> { return store.bucket.contains(key(clue)); }
  });
  auto prefix = alarmsPrefix(shard);
  auto hints = store.bucket.lower_bound(prefix);
  expect(hints == store.bucket.end() || !hints->first.starts_with(prefix), "expected idle shard");
  expect(!discovery.replacement(oldClue).wait(wait), "empty hints retired the only locator");
  for (const auto& item: store.bucket) {
    auto parsed = parseKey(item.first);
    if (!parsed) continue;
    if (auto clue = std::get_if<AlarmLocator>(&*parsed)) discovery.follow(*clue).wait(wait);
  }
  expect(discovered, "restart lost an idle shard");
  expect(successor.createTerm(next, store.current, {}).wait(wait) == Creation::MATCH, "lost successor");
  store.listed = next.number;

  auto gate = kj::newPromiseAndFulfiller<void>();
  store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> {
    expect(clue == newClue, "confirmed a different locator");
    store.bucket.emplace(key(clue), "");
    co_await gate.promise;
    co_return clue;
  };
  auto finish = [&]() -> kj::Promise<std::optional<Start>> {
    for (const auto& id: first.partners) {
      auto disk = reopen(id);
      co_await checkHolder(*disk, first, facet, store);
    }
    co_return co_await successor.createStart(shard, next.number, Start::OPEN);
  };
  auto blocked = finish();
  expect(blocked.poll(wait), "incomplete holder reached locator publication");
  rejected(kj::mv(blocked), wait);
  expect(!store.bucket.contains(key(newClue)) && !store.bucket.contains(name(2, EpochKey::START)) &&
      !discovery.replacement(oldClue).wait(wait), "incomplete holder advanced the successor");
  if (stale) return;
  {
    auto disk = reopen(first.partners.back());
    RecoveryJournal journal(*disk, facet, term);
    auto before = journal.read();
    expect(before.exposed == 2 && !before.published && !before.settled, "mark settled an uncertain holder");
    journal.settle(2, DeletionBasis::FACET);
  }
  for (const auto& id: first.partners) {
    auto disk = reopen(id);
    RecoveryJournal journal(*disk, facet, term);
    auto saved = journal.read();
    expect(saved.settled == 2 && saved.exposed == 2 && !saved.published, "lost exposure at restart");
    try {
      journal.expose(3);
      throw std::runtime_error("settled stream reopened");
    } catch (const kj::Exception&) {}
  }
  // The local decision must still be paired with the exact bucket mark.
  store.unavailable = true;
  {
    auto disk = reopen(first.partners.back());
    rejected(checkHolder(*disk, first, facet, store), wait);
  }
  store.unavailable = false;
  auto pending = finish();
  expect(!pending.poll(wait) && store.bucket.contains(key(oldClue)) && store.bucket.contains(key(newClue)) &&
      !store.bucket.contains(name(2, EpochKey::START)) && !discovery.replacement(oldClue).wait(wait),
      "pending successor retired a locator or opened early");
  gate.fulfiller->fulfill();
  expect(pending.wait(wait) == Start::OPEN && discovery.replacement(oldClue).wait(wait) == newClue,
      "missing proof for the replacement locator");
  store.bucket.erase(key(oldClue));
  expect(store.bucket.contains(key(newClue)) && !discovery.replacement(newClue).wait(wait),
      "lost current locator without hints");
}

void locatorRaces(kj::WaitScope& wait) {
  for (unsigned fault = 0; fault < 14; ++fault) {
    Store store;
    auto terms = store.terms();
    auto term = proposal();
    expect(terms.createTerm(term, original, {}).wait(wait) == Creation::MATCH, "missing claim");
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> {
      co_await gate.promise;
      switch (fault) {
        case 0: clue.nodeId = "other"; break;
        case 1: ++clue.memberEpoch; break;
        case 2: clue.shard.namespaceId = other.namespaceId; break;
        case 3: ++clue.shard.number; break;
        case 4: --clue.shardEpoch; break;
        case 5: clue.presence[0] = 'b'; break;
        case 6: failStorage("unproved locator after a lost reply");
      }
      co_return clue;
    };
    auto pending = terms.createStart(shard, 9, Start::OPEN);
    expect(!pending.poll(wait) && store.writes == 1, "start did not await proof");
    switch (fault) {
      case 7: store.stopped = true; break;
      case 8: store.live = false; break;
      case 9: store.active = false; break;
      case 10:
        store.listed = 10;
        store.bucket[name(10)] = store.bucket.at(name(9));
        break;
      case 11: store.bucket[name(9)] += "-other"; break;
      case 12: store.bucket[name(9, EpochKey::RELEASED)] = "released"; break;
      case 13: store.grouped = true; break;
    }
    gate.fulfiller->fulfill();
    rejected(kj::mv(pending), wait);
    expect(store.writes == 1 && !store.bucket.contains(name(9, EpochKey::START)),
        "published OPEN on stale or incomplete proof");
  }

  for (bool failed: {false, true}) {
    Store store;
    auto terms = store.terms();
    auto gate = kj::newPromiseAndFulfiller<void>();
    unsigned proofs = 0;
    store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> {
      ++proofs;
      co_await gate.promise;
      if (failed) failStorage("reply lost");
      co_return clue;
    };
    expect(terms.createTerm(proposal(), original, {}).wait(wait) == Creation::MATCH, "missing claim");
    unsigned checks = 0;
    auto pending = terms.createStart(shard, 9, Start::OPEN, [&] { ++checks; return false; });
    expect(!pending.poll(wait) && proofs == 1 && !checks, "no pending locator");
    expect(terms.createStart(shard, 9, Start::VOID).wait(wait) == Start::VOID && proofs == 1,
        "VOID waited for a locator");
    gate.fulfiller->fulfill();
    expect(pending.wait(wait) == Start::VOID && proofs == 1 && checks == (failed ? 0u : 1u) &&
        store.writes == 2, "lost competing VOID");
  }

  Store store;
  unsigned proofs = 0;
  store.confirm = [&](AlarmLocator clue) -> kj::Promise<AlarmLocator> { ++proofs; return clue; };
  auto terms = store.terms();
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  expect(terms.createTerm(proposal(), original, {}).wait(wait) == Creation::MATCH, "missing claim");
  rejected(terms.createStart(shard, 8, Start::OPEN), wait);
  store.active = false;
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  store.active = true;
  store.stopped = true;
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  store.stopped = false;
  store.listed = 10;
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  expect(!proofs && store.writes == 1, "published a locator without a live winning term");
}

void winners(kj::WaitScope& wait) {
  for (auto mode : {Store::NORMAL, Store::LOST}) {
    Store store;
    auto terms = store.terms();
    store.mode = mode;
    expect(terms.createTerm(proposal(), original, {}).wait(wait) == Creation::MATCH, "lost our own term");
    expect(store.bucket.at(name(9)) == Records{}.encodeTerm(proposal()), "wrong term key or body");
    expect(store.reads == (mode == Store::LOST ? 1 : 0), "unproved create");
    expect(terms.createTerm(proposal(), std::nullopt, {}).wait(wait) == Creation::MATCH, "same proposal did not resume");
    store.bucket[name(9)] += "-extra";
    expect(terms.createTerm(proposal(), original, {}).wait(wait) == Creation::CONFLICT, "accepted different bytes");
    store.bucket[name(9)] = Records{}.encodeTerm(proposal());
    auto another = proposal();
    another.nonce[0] = 'f';
    expect(terms.createTerm(another, std::nullopt, {}).wait(wait) == Creation::CONFLICT, "ignored the proposal nonce");
    expect(terms.createStart(shard, 9, Start::VOID).wait(wait) == Start::VOID, "lost a VOID");
    expect(terms.createStart(shard, 9, Start::OPEN).wait(wait) == Start::VOID, "overrode a VOID");
    store.bucket[name(9, EpochKey::START)] = "invalid";
    rejected(terms.createStart(shard, 9, Start::OPEN), wait);
    expect(store.writes == 3, "retried a conditional write");
  }
  Store store;
  auto terms = store.terms();
  store.mode = Store::IN_FLIGHT;
  rejected(terms.createTerm(proposal(), original, {}), wait);
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  expect(store.reads == 2 && store.writes == 1, "409 proved success or triggered a second PUT");
  store.mode = Store::FAILED;
  store.bucket[name(9)] = Records{}.encodeTerm(proposal());
  rejected(terms.createTerm(proposal(), original, {}), wait);
  expect(store.reads == 2, "definite failure became a successful retry");
  expect(terms.createTerm(proposal(), std::nullopt, {}).wait(wait) == Creation::MATCH, "lost term");
  store.mode = Store::IN_FLIGHT;
  auto writes = store.writes;
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  expect(store.writes == writes + 1 && !store.bucket.contains(name(9, EpochKey::START)),
      "unconfirmed OPEN was repeated or counted as success");
}

void queuedCreate(kj::WaitScope& wait) {
  for (auto changed: std::vector<std::vector<Member>>{
      {self}, {self, {"peer", 27}}, {self, {"new", 26}}, {{"peer", 26}, self},
      {self, {"peer", 26}, {"join", 1}}}) {
    Store store;
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.queued = [&] { return kj::mv(gate.promise); };
    auto terms = store.terms();
    expect(terms.membershipCurrent(shard, original).wait(wait), "rejected original membership");
    auto snapshot = original;
    unsigned checks = 0;
    auto pending = terms.createTerm(proposal(), snapshot, [&] { ++checks; return false; });
    expect(!pending.poll(wait) && !store.writes && store.membershipReads == 1, "checked before dequeue");
    snapshot = store.current = changed;
    gate.fulfiller->fulfill();
    expect(pending.wait(wait) == Creation::STALE_MEMBERSHIP && store.membershipReads == 2 &&
        !checks && !store.writes && store.bucket.empty(), "dispatched a stale queued proposal");
  }
  Store store;
  auto terms = store.terms();
  store.incomplete = true;
  rejected(terms.createTerm(proposal(), original, {}), wait);
  store.incomplete = false;
  for (auto invalid: std::vector<Member>{self, {"", 1}, {"..", 1}, {"join", 0}}) {
    store.current = original;
    store.current.push_back(invalid);
    rejected(terms.createTerm(proposal(), store.current, {}), wait);
  }
  store.current = {{"peer", 26}};
  expect(!terms.membershipCurrent(shard, store.current).wait(wait), "accepted a view without the owner");
  store.current = {{"local", self.nodeEpoch + 1}};
  expect(!terms.membershipCurrent(shard, store.current).wait(wait), "accepted the replacement owner");
  rejected(terms.membershipCurrent(other, original), wait);
  store.current = original;
  store.afterRead = [&] { store.stopped = true; };
  rejected(terms.createTerm(proposal(), original, {}), wait);
  auto next = proposal();
  ++next.number;
  expect(terms.fenced(proposal()) && !terms.fenced(next), "old fence did not distinguish a successor");
  store.stopped = false;
  store.afterRead = [&] { store.live = false; };
  rejected(terms.createTerm(proposal(), original, {}), wait);
  expect(!store.reads && !store.writes, "wrote or probed after an uncertain or fenced check");
}

void returningPartner(kj::WaitScope& wait) {
  // O3 has already selected the returning peer. Its id and epoch stay
  // fixed across a disconnect and reconnect. Only the stable interval resets.
  for (bool duringRead: {false, true}) {
    Store store;
    auto terms = store.terms();
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.queued = [&] { return kj::mv(gate.promise); };
    Connection link{"peer", true, false, 10};
    auto reconnect = [&] {
      link.reachable = false;
      link.unchangedMs = 0;
      link.reachable = true;
    };
    unsigned checks = 0;
    auto eligible = [&] { ++checks; return link.reachable && link.unchangedMs >= 10; };
    expect(terms.membershipCurrent(shard, original).wait(wait) && eligible(), "invalid starting decision");
    auto pending = terms.createTerm(proposal(), original, eligible);
    expect(!pending.poll(wait) && checks == 1, "checked the plan before the queue drained");
    if (duringRead) store.afterRead = reconnect;
    else reconnect();
    gate.fulfiller->fulfill();
    expect(pending.wait(wait) == Creation::STALE_PARTNERS && store.membershipReads == 2 && checks == 2 &&
        !store.writes && store.bucket.empty(), "sent a stale partner plan after reconnect");

    store.queued = [] { return kj::READY_NOW; };
    store.afterRead = [] {};
    link.unchangedMs = 10;
    expect(terms.createTerm(proposal(), original, eligible).wait(wait) == Creation::MATCH &&
        checks == 3 && store.writes == 1, "stable peer could not requalify");
  }

  Store store;
  auto terms = store.terms();
  rejected(terms.createTerm(proposal(), original, []() -> bool {
    throw KJ_EXCEPTION(FAILED, "connection state unknown");
  }), wait);
  rejected(terms.createTerm(proposal(), original, [&] {
    store.stopped = true;
    return true;
  }), wait);
  expect(!store.writes && !store.reads, "dispatched without current eligibility or authority");
}

void joinAfterDispatch(kj::WaitScope& wait) {
  Store store;
  store.mode = Store::LOST;
  auto terms = store.terms();
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.onWrite = [&] { return kj::mv(gate.promise); };
  unsigned checks = 0;
  auto eligible = [&] { ++checks; return store.writes == 0; };
  auto pending = terms.createTerm(proposal(), original, eligible);
  expect(!pending.poll(wait) && checks == 1 && store.writes == 1 && store.bucket.empty(),
      "missing dispatch after eligibility check");
  store.current.push_back({"late", 10});
  gate.fulfiller->fulfill();
  expect(pending.wait(wait) == Creation::MATCH && store.membershipReads == 1, "join invalidated the winner");
  store.incomplete = true;
  expect(terms.createTerm(proposal(), std::nullopt, eligible).wait(wait) == Creation::MATCH && checks == 1,
      "rechecked membership or eligibility on read-back");
  store.bucket.clear();
  rejected(terms.createTerm(proposal(), std::nullopt, {}), wait);
  expect(store.writes == 1 && store.reads == 3 && store.bucket.empty(), "recreated a purged proposal");
}

void releases(kj::WaitScope& wait) {
  Store store;
  auto terms = store.terms();
  store.unavailable = true;
  rejected(terms.start(shard, 9), wait);
  rejected(terms.release(shard, 9), wait);
  store.unavailable = false;
  for (auto body: {"", "<Error><Code>NoSuchBucket</Code></Error>", "<Error><Code>AccessDenied</Code></Error>"}) {
    store.missing = body;
    rejected(terms.start(shard, 9), wait);
    rejected(terms.release(shard, 9), wait);
    rejected(terms.createStart(shard, 9, Start::OPEN), wait);
    expect(!store.writes, "uncertain lookup created a start");
  }
  store.missing = "<Error><Code>NoSuchKey</Code></Error>";
  auto start = name(9, EpochKey::START);
  expect(!terms.start(shard, 9).wait(wait), "absent start counted");
  for (auto value: {Start::OPEN, Start::VOID}) {
    store.bucket[start] = Records{}.encodeStart(value);
    expect(terms.start(shard, 9).wait(wait) == value, "lost the actual start");
  }
  store.bucket[start] = "invalid";
  rejected(terms.start(shard, 9), wait);
  auto release = name(9, EpochKey::RELEASED);
  expect(!terms.release(shard, 9).wait(wait), "absent release counted");
  store.bucket[release] = "released";
  rejected(terms.release(shard, 9), wait);
  store.bucket[name(9)] = Records{}.encodeTerm(proposal());
  expect(terms.release(shard, 9).wait(wait)->owner.nodeEpoch == self.nodeEpoch, "ignored matching release");
  for (auto bad : {"invalid", "foreign", "earlier", "owner", "epoch"}) {
    store.bucket[release] = bad;
    rejected(terms.release(shard, 9), wait);
  }
}

void watchedCreate(kj::WaitScope& wait) {
  Store store;
  auto delayed = kj::newPromiseAndFulfiller<void>();
  store.grant = [&](TermChecks::Attempt send) -> kj::Promise<bool> {
    co_await kj::mv(delayed.promise);
    co_return co_await send();
  };
  auto queued = store.terms();
  auto pending = queued.createTerm(proposal(), original, {});
  expect(!pending.poll(wait) && !store.membershipReads && !store.writes, "dispatch outside grant");
  ++store.current.back().nodeEpoch;
  delayed.fulfiller->fulfill();
  expect(pending.wait(wait) == Creation::STALE_MEMBERSHIP && !store.writes,
      "used membership from before the namespace read");

  store.current = original;
  bool checked = false;
  auto hold = kj::newPromiseAndFulfiller<void>();
  store.afterCreate = [&](const TermRecord& claimed) {
    expect(claimed == proposal() && store.bucket.contains(name(9)), "unrelated create receipt");
    return kj::mv(hold.promise);
  };
  store.grant = [&](TermChecks::Attempt send) -> kj::Promise<bool> {
    KJ_REQUIRE(co_await send());
    checked = true;
    co_return false;  // deletion noticed during the post-create read
  };
  auto revoked = store.terms();
  auto landing = revoked.createTerm(proposal(), original, {});
  expect(!landing.poll(wait) && store.writes == 1 && !checked, "missed post-create hold");
  hold.fulfiller->fulfill();
  rejected(kj::mv(landing), wait);
  expect(checked, "missed post-create namespace check");
  rejected(revoked.createStart(shard, 9, Start::OPEN), wait);
  expect(store.writes == 1 && !store.bucket.contains(name(9, EpochKey::START)),
      "OPEN after revoked namespace");
}

void fenced(kj::WaitScope& wait) {
  {
    Store store;
    store.retired = [](std::string) -> kj::Promise<bool> { return true; };
    auto first = store.terms();
    auto second = store.terms();
    expect(first.declaredLost("peer").wait(wait) &&
        !second.membershipCurrent(shard, original).wait(wait), "retired partner in a fresh view");
    rejected(second.declaredLost(self.nodeId), wait);
    expect(first.fenced(proposal()) && store.terms().fenced(proposal()), "retired owner remained live");
  }
  Store store;
  auto terms = store.terms();
  auto record = proposal();
  record.instance = "restarted";
  rejected(terms.createTerm(record, original, {}), wait);
  record = proposal();
  ++record.owner.nodeEpoch;
  rejected(terms.createTerm(record, original, {}), wait);
  record.owner = {"other", self.nodeEpoch};
  rejected(terms.createTerm(record, original, {}), wait);
  store.live = false;
  expect(terms.fenced(proposal()), "expired lease left the term usable");
  rejected(terms.createTerm(proposal(), original, {}), wait);
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  expect(store.writes == 0, "fenced owner wrote to the store");

  for (bool expire: {true, false}) {
    Store slow;
    auto attempt = slow.terms();
    auto gate = kj::newPromiseAndFulfiller<void>();
    slow.onWrite = [&] { return kj::mv(gate.promise); };
    auto pending = attempt.createTerm(proposal(), original, {});
    expect(!pending.poll(wait), "claimed before response");
    slow.live = !expire;
    slow.stopped = !expire;
    gate.fulfiller->fulfill();
    rejected(kj::mv(pending), wait);
    expect(slow.writes == 1 && slow.bucket.contains(name(9)), "late term did not land");
  }
  store.live = true;
  store.bucket[name(9)] = Records{}.encodeTerm(proposal());
  store.expireOnRead = true;
  rejected(terms.previous(shard, 10), wait);
}
}  // namespace

int main() {
  processTransport();
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  evidence(wait);
  locatorBeforeOpen(wait);
  finishAuthority(wait);
  interruptedFinish(wait);
  finishBeforeOpen(wait);
  retirementBeforeOpen(wait);
  markerBeforeTerm(wait);
  locatorRaces(wait);
  restartBeforeOpen(wait, true);
  restartBeforeOpen(wait, false);
  winners(wait);
  queuedCreate(wait);
  returningPartner(wait);
  restartMarks(wait);
  bucketMembers();
  guardedSwitches(wait);
  displacedSwitch(wait);
  uncertainSwitch(wait);
  replaySwitch(wait);
  retainedSwitch(wait);
  liveDrain(wait);
  partitionOrders(wait);
  linkNotices();
  liveLinks(wait);
  controlEvents(wait);
  membershipAtUpload(wait);
  joinAfterDispatch(wait);
  releases(wait);
  watchedCreate(wait);
  fenced(wait);
}
