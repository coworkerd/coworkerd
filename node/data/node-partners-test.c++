#include "node-partners.h"
#include "node-finish.h"
#include "alarm-hints.h"
#include "shard-state.h"

#include <future>
#include <random>
#include <stdexcept>

namespace {
using namespace coworkerd::data;
using coworkerd::MemberTable;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

const Shard shard{std::string(64, 'a'), 3};
const Member local{"owner", 23}, peer{"peer", 41};
const TermRecord old{shard, 1, peer, "old", std::string(32, 'a'), {}, 0};
const TermRecord owned{shard, 2, local, "left", std::string(32, 'b'), {}, 0};

Takeover outcome(Takeover::Status status, uint64_t n) {
  Takeover result{};
  result.status = status;
  result.localEpoch = local.nodeEpoch;
  result.candidate = n;
  result.lastOpen = n - 1;
  return result;
}

struct Binding {
  bool live = true;
  unsigned reads = 0, plans = 0, changes = 0;
  std::function<kj::Promise<void>()> deliver;
  std::function<void()> selecting;
  std::function<kj::Promise<Takeover>()> send;
  std::optional<TermRecord> pending;
  bool active() const { return live; }
  kj::Promise<void> refresh() {
    ++reads;
    return deliver();
  }
  std::optional<TermRecord> propose(std::string nonce, uint64_t now) {
    ++plans;
    if (selecting) selecting();
    if (!send) return {};
    if (!pending) pending = TermRecord{shard, 3, local, "left", std::move(nonce), {"peer"}, 1};
    return pending;
  }
  kj::Promise<Takeover> change() {
    ++changes;
    return send();
  }
};

struct Driver {
  bool live = true;
  uint64_t fence = 0, time = 0;
  unsigned reads = 0, takes = 0, reports = 0, errors = 0, waits = 0, nonces = 0;
  std::optional<uint64_t> deadline;
  std::optional<IdleDispatch> dispatch = IdleDispatch{old, {}, {local}};
  kj::Own<kj::PromiseFulfiller<void>> timer;
  std::function<kj::Promise<void>()> lookup;
  std::function<kj::Promise<Takeover>()> take;
  std::function<void()> report;
  std::optional<TermRecord> predecessor;
  ShardWaitTracker* tracker = nullptr;
  PartnerSchedule<Binding> drive{shard, local, {
    [&] { return live; },
    [&](uint64_t candidate) {
      check(candidate != 0, "wrapped term number");
      return candidate <= fence;
    },
    [&](Shard scope) -> kj::Promise<std::optional<IdleDispatch>> {
      check(scope == shard, "lookup changed scope");
      ++reads;
      if (lookup) co_await lookup();
      co_return dispatch;
    },
    [&](IdleDispatch d) -> kj::Promise<IdleAcquisition> {
      ++takes;
      check(d.latest.shard == shard && d.members == dispatch->members, "reused the initial selection");
      auto result = take ? co_await take() : outcome(Takeover::OPEN, d.latest.number + 1);
      co_return IdleAcquisition{result, result.lastOpen ? std::optional(predecessor.value_or(d.latest)) : std::nullopt};
    },
    [&](std::optional<TermRecord> prior, Takeover result, uint64_t epoch) {
      if (tracker) {
        if (prior) tracker->observeTakeover(*prior, result);
        else tracker->observeFirstTerm(shard, result);
      }
      check((!prior || (prior->shard == shard && result.candidate > prior->number)) &&
          epoch == local.nodeEpoch && result.localEpoch == epoch, "wrong takeover registration");
      ++reports;
      if (report) report();
      if (dispatch && result.status == Takeover::OPEN) {
        dispatch->latest.owner = local;
        dispatch->latest.number = result.candidate;
        dispatch->end.reset();
        dispatch->localPending = false;
      }
    },
    [&](std::optional<uint64_t> delay) {
      ++waits;
      deadline = delay;
      auto pair = kj::newPromiseAndFulfiller<void>();
      timer = kj::mv(pair.fulfiller);
      return kj::mv(pair.promise);
    },
    [&] { return std::string(32, char('a' + ++nonces)); },
    [&] { return time; },
    [&](const kj::Exception&) { ++errors; }
  }};
};

void idle(kj::WaitScope& wait) {
  Driver d;
  auto run = d.drive.run();
  check(!run.poll(wait) && !d.reads, "unprompted lookup");
  d.drive.wake();
  check(!run.poll(wait) && d.reads == 2 && d.takes == 1 && d.reports == 1 &&
      !d.waits, "idle shard required a client or a locator");
}

void protectedReturn(kj::WaitScope& wait) {
  for (unsigned scenario = 0; scenario < 5; ++scenario) {
    Driver d;
    d.dispatch->members.push_back({"peer", peer.nodeEpoch + 1});
    if (scenario == 1) d.dispatch->end = EndMark{shard, 1, peer, EndMark::RELEASED};
    if (scenario == 2) d.dispatch->end = EndMark{shard, 1, local, EndMark::RELEASED};
    if (scenario == 3) d.dispatch->members = {{"owner", 24}};
    if (scenario == 4) d.dispatch->members = {local, local};
    auto run = d.drive.run();
    d.drive.consider(old).wait(wait);
    check(!run.poll(wait) && d.takes == (scenario == 1) && d.errors == (scenario == 2 || scenario == 4),
        "lost protected restart or accepted bad membership");
    if (scenario == 3) check(d.reads == 1, "retried under a different local epoch");
  }
  Driver d;
  for (unsigned n = 0; n < 100; ++n) {
    std::string id = "another" + std::to_string(n);
    std::vector<std::string> ids{peer.nodeId, local.nodeId, id};
    auto order = coworkerd::rendezvousOrder(shard.namespaceId + "/3", ids);
    std::vector<Member> members{local, {id, 1}};
    if (successor(order, peer.nodeId, members) != local) {
      d.dispatch->members = members;
      break;
    }
  }
  check(d.dispatch->members.size() == 2, "no alternate successor");
  d.drive.wake();
  auto run = d.drive.run();
  check(!run.poll(wait) && !d.takes, "unselected successor took a shard");
}

void released(kj::WaitScope& wait) {
  for (unsigned scenario = 0; scenario < 4; ++scenario) {
    Driver d;
    Member prior{local.nodeId, scenario == 0 ? 23u : 22u};
    d.dispatch->latest.owner = prior;
    if (scenario != 2) d.dispatch->end = EndMark{shard, 1, prior, EndMark::RELEASED};
    if (scenario == 3) d.dispatch->members.push_back(peer);
    d.drive.wake();
    auto run = d.drive.run();
    check(!run.poll(wait) && !d.errors && d.takes == (scenario <= 2), "unsafe released-owner wrap");
  }
  Driver d;
  d.dispatch->latest = owned;
  d.drive.wake();
  auto run = d.drive.run();
  check(!run.poll(wait) && !d.takes && !d.errors, "current owner displaced");
  d.dispatch->latest = old;
  d.drive.wake();
  check(!run.poll(wait) && d.errors == 1 && !d.takes, "regressed below complete dispatch");
}

void finalCheck(kj::WaitScope& wait) {
  for (unsigned scenario = 0; scenario < 7; ++scenario) {
    Driver d;
    auto gate = kj::newPromiseAndFulfiller<void>();
    d.lookup = [&]() -> kj::Promise<void> {
      if (d.reads == 2) co_await gate.promise;
    };
    auto run = d.drive.run();
    d.drive.wake();
    check(!run.poll(wait) && d.reads == 2 && !d.takes, "no dispatch recheck on loss");
    switch (scenario) {
      case 0: d.fence = 2; break;
      case 1: d.live = false; break;
      case 2: d.dispatch->members.push_back(peer); break;
      case 3: ++d.dispatch->latest.number; break;
      case 4: d.dispatch.reset(); break;
      case 5: d.drive.wake(); break;
      case 6: d.dispatch->members.push_back(peer); d.dispatch->end = EndMark{shard, 1, peer, EndMark::RELEASED}; break;
    }
    gate.fulfiller->fulfill();
    check(run.poll(wait) == !d.live, "drive outlived registration");
    check(d.takes == (scenario >= 5) && !d.errors, "stale dispatch after wait");
    if (scenario == 5) check(d.reads == 3, "membership wake lost during lookup");
  }
  Driver d;
  d.fence = 2;
  d.drive.wake();
  auto run = d.drive.run();
  check(!run.poll(wait) && d.reads == 1 && !d.takes, "retried through initial fence");
}

void lossRetry(kj::WaitScope& wait) {
  Driver d;
  auto run = d.drive.run();
  d.lookup = [&]() -> kj::Promise<void> {
    if (d.reads == 1) coworkerd::failStorage("incomplete listing");
    return kj::READY_NOW;
  };
  d.drive.wake();
  check(!run.poll(wait) && d.errors == 1 && d.waits == 1 && !d.takes, "failed read dispatched");
  d.take = [&]() -> kj::Promise<Takeover> { return outcome(Takeover::INELIGIBLE, 2); };
  d.timer->fulfill();
  check(!run.poll(wait) && d.reads == 3 && d.reports == 1 && d.waits == 2, "idle retry lost outcome");
  d.dispatch->members.push_back(peer);
  d.timer->fulfill();
  check(!run.poll(wait) && d.reads == 4 && d.takes == 1 && d.waits == 2, "retried stale authority");
  d.dispatch->members.pop_back();
  auto gate = kj::newPromiseAndFulfiller<void>();
  d.take = [&]() -> kj::Promise<Takeover> {
    co_await gate.promise;
    co_return outcome(Takeover::SUPERSEDED, 2);
  };
  d.drive.wake();
  check(!run.poll(wait) && d.takes == 2, "missing acquisition");
  d.drive.wake();
  d.drive.peerChanged();
  check(!run.poll(wait) && d.takes == 2 && d.reads == 6, "overlapping acquisition");
  d.live = false;
  gate.fulfiller->fulfill();
  run.wait(wait);
  check(d.reports == 2 && d.takes == 2, "late outcome lost original epoch");
}

// In-memory conditional writes, with the real term planner, predecessor
// walk, paged finish, and successor alarm hints.
struct Recovery final: TermStore, PagedTermPartners, AlarmSource {
  struct Hints final: HintStore {
    std::set<std::string> names;
    kj::Promise<void> createOnce(AlarmHint h) override {
      names.insert(key(h));
      return kj::READY_NOW;
    }
    kj::Promise<coworkerd::ObjectListingPage> list(Shard, std::string) override {
      coworkerd::ObjectListingPage page;
      for (auto& name: names) page.objects.push_back({name});
      return page;
    }
    kj::Promise<bool> latest(Shard scope, Term t) override { return scope == shard && t == 2; }
    kj::Promise<void> remove(AlarmHint) override { KJ_FAIL_REQUIRE("removed pending alarm"); }
  } hints;

  TermRecord before = old, next = owned;
  std::optional<TermRecord> winner;
  bool opened = false;
  std::optional<EndMark> mark;
  Database alarm{{shard.namespaceId, "0000000000000003" + std::string(48, 'a')}, 0};
  bool answering = false, loseOpen = false, stopped = false;
  unsigned attempts = 0, answers = 0, creates = 0;
  std::string original;

  // Exercise the alarm-hint scanner against the new OPEN. Preserve the
  // due-now hint while the database cut is still unanswered.
  AlarmState pending{12, 20, false};
  bool adopted = false;
  unsigned wakes = 0;
  bool stillOwner(const Shard& s, Term t) const override {
    return adopted && s == shard && t == Term{next.number} &&
        winner == next && opened && !stopped;
  }
  kj::Promise<AlarmState> readAlarm(Object object, Term t) override {
    check(stillOwner(shard, t) && object == alarm.object, "wake without verified OPEN");
    if (pending.dueUnixMs && *pending.dueUnixMs <= 20) ++wakes;
    return pending;
  }
  bool cutAnswered(const Object&, Term) const override { return false; }
  void noteAuthorityLost(const Shard&, Term, bool) override { stopped = true; }

  explicit Recovery(bool returning): PagedTermPartners([](const Object& o, const Shard& s) {
    return objectOnShard(o, s, 4);
  }) {
    if (returning) {
      before.owner = {local.nodeId, local.nodeEpoch - 1};
      before.instance = next.instance;
      next.partners = {peer.nodeId};
      next.confirmations = 1;
    }
    before.partners = {returning ? peer.nodeId : local.nodeId};
    before.confirmations = 1;
    original = encodeTerm(next, 9);
  }

  kj::Promise<bool> active(Shard scope) override { return scope == shard; }
  kj::Promise<void> checkMarker() override { return kj::READY_NOW; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override {
    return std::optional(winner.value_or(before));
  }
  kj::Promise<std::optional<TermRecord>> previous(Shard, uint64_t n) override {
    check(n == 2, "wrong history");
    return std::optional(before);
  }
  kj::Promise<bool> membershipCurrent(Shard, std::span<const Member> members) override {
    return includesOwner(members, local);
  }
  kj::Promise<Creation> createTerm(TermRecord t, std::optional<std::span<const Member>> members,
      CheckPartners) override {
    check(encodeTerm(t, 9) == original && members.has_value() == !winner &&
        (!winner || t == *winner), "changed retained proposal bytes");
    ++attempts;
    if (!winner) {
      check(mark && answers &&
          hints.names.contains(key(AlarmHint{shard, alarm.object.objectId, 2, 0, 0})),
          "created before finish and alarm");
      ++creates;
      winner = t;
      opened = true;
      if (loseOpen) return KJ_EXCEPTION(DISCONNECTED, "lost term reply");
    }
    return Creation::MATCH;
  }
  kj::Promise<TermTip> tip(Shard) override {
    TermTip t;
    t.term = winner.value_or(before);
    if (!winner) t.end = mark;
    return t;
  }
  kj::Promise<TermTip> end(TermRecord t, EndMark::Kind kind, bool) override {
    check(t == before && kind == EndMark::TAKEN && !winner, "bad end");
    mark = EndMark{shard, t.number, local, kind};
    return tip(shard);
  }
  kj::Promise<bool> ended(Shard, uint64_t n) override { return n == 1 && mark.has_value(); }
  kj::Promise<bool> confirm(TermRecord t) override { return winner == t; }
  bool dispatched(const TermRecord& t) const override { return winner == t; }
  kj::Promise<Creation> replayReceipt(TermRecord) override { KJ_UNREACHABLE; }
  bool fenced(const TermRecord& t) const override { return stopped && t == owned; }
  kj::Promise<bool> declaredLost(std::string) override { return false; }
  bool retirementSeen(const std::string&) const override { return false; }
  kj::Promise<std::optional<PartnerPage>> finishPage(std::string id, Shard scope, Term prior,
      Term successor, std::string cursor) override {
    check(id == before.partners.front() && scope == shard && prior == 1 &&
        successor == 2 && cursor.empty(), "wrong partner round");
    if (!answering) return std::optional<PartnerPage>{};
    ++answers;
    return std::optional(PartnerPage{id, scope, prior, {alarm}, {}});
  }
  kj::Promise<Takeover> acquire(Driver& d) {
    return takeOver(*this, *this, next, d.dispatch->members,
        [&](Shard s, Term term, std::vector<Database> page) {
      return markDue(hints, s, term, std::move(page), 4, [] { return true; });
    });
  }
};

void pendingAndReturn(kj::WaitScope& wait) {
  for (bool returning: {false, true}) {
    Recovery bucket(returning);
    Driver d;
    d.dispatch->latest = bucket.before;
    if (returning) d.dispatch->members.push_back(peer);
    d.predecessor = bucket.before;
    d.take = [&]() -> kj::Promise<Takeover> {
      d.dispatch->localPending = true;
      KJ_DEFER({
        if (bucket.winner) {
          d.dispatch->latest = *bucket.winner;
          d.dispatch->end.reset();
        }
      });
      co_return co_await bucket.acquire(d);
    };
    d.drive.wake();
    auto run = d.drive.run();
    check(!run.poll(wait) && d.takes == 1 && d.reports == 1 && bucket.attempts == 0 &&
        !bucket.opened && bucket.hints.names.empty() && d.timer.get() && d.timer->isWaiting(),
        "missing partner did not block checked takeover");
    bucket.answering = true;
    bucket.loseOpen = true;
    d.timer->fulfill();
    check(!run.poll(wait) && d.errors == 1 && bucket.opened && bucket.creates == 1 &&
        bucket.answers == 1 && d.dispatch->localPending && d.timer->isWaiting(), "lost OPEN not retained");
    Term successor{bucket.next.number};
    wakeDue(bucket.hints, bucket, shard, successor, 20, 4).wait(wait);
    check(!bucket.wakes, "used unverified OPEN");
    bucket.loseOpen = false;
    d.timer->fulfill();
    check(!run.poll(wait) && d.takes == 3 && bucket.attempts == 2 && bucket.creates == 1 &&
        d.reports == 2 && !d.dispatch->localPending && d.dispatch->latest == bucket.next &&
        bucket.answers == 1 && bucket.hints.names.size() == 1, "did not read back retained OPEN");
    bucket.adopted = bucket.opened && !d.dispatch->localPending;
    wakeDue(bucket.hints, bucket, shard, successor, 20, 4).wait(wait);
    check(bucket.wakes == 1 && bucket.hints.names.size() == 1, "stranded pending alarm");
    d.drive.wake();
    check(!run.poll(wait) && d.takes == 3, "rejoined a settled OPEN");
  }
  {
    // The create can land between a lagging lookup and joining the
    // retained attempt. The previous owner has since returned.
    Driver d;
    Recovery bucket(false);
    bucket.answering = true;
    d.dispatch->latest = bucket.before;
    d.dispatch->members.push_back(peer);
    d.dispatch->localPending = true;
    d.predecessor = bucket.before;
    d.take = [&] {
      bucket.winner = bucket.next;
      return bucket.acquire(d);
    };
    d.drive.wake();
    auto run = d.drive.run();
    check(!run.poll(wait) && bucket.winner == bucket.next && !bucket.answers,
        "lost retained proposal before key observation");
  }
  for (bool released: {false, true}) {
    Driver d;
    d.dispatch->latest = owned;
    d.dispatch->localPending = true;
    d.dispatch->members.push_back(peer);
    d.dispatch->localPending = false;
    d.dispatch->latest.partners = {peer.nodeId};
    d.dispatch->latest.confirmations = 1;
    d.dispatch->end = released ? EndMark{shard, owned.number, local, EndMark::RELEASED}
                               : EndMark{shard, owned.number, peer, EndMark::TAKEN};
    d.drive.wake();
    auto run = d.drive.run();
    check(!run.poll(wait) && !d.takes, "retried a closed proposal");
  }
}

void waitingTerm(kj::WaitScope& wait) {
  struct Local final: VoluntaryDepartureStore {
    kj::Promise<std::optional<VoluntaryDepartureState>> load(std::string) override {
      co_return std::nullopt;
    }
    kj::Promise<VoluntaryDepartureState> update(std::string,
        std::function<void(VoluntaryDepartureState&)>) override { KJ_UNREACHABLE; }
  } disk;
  ShardWaitTracker tracker(local.nodeId, disk, local.nodeEpoch);
  tracker.recoverAdmissionState().wait(wait);
  Driver d;
  d.tracker = &tracker;
  d.predecessor = old;
  d.dispatch->latest = old;
  d.take = [&]() -> kj::Promise<Takeover> {
    auto result = outcome(d.takes == 1 ? Takeover::WAITING : Takeover::OPEN, 2);
    result.lastOpen = 1;
    if (d.takes == 1) {
      result.required = 1;
      result.waitingFor = {peer.nodeId};
      d.dispatch->latest = old;
      d.dispatch->localPending = true;
    }
    return result;
  };
  d.drive.wake();
  auto run = d.drive.run();
  check(!run.poll(wait) && tracker.waitingFor(shard) && tracker.waitingFor(shard)->lastOpen == 1 &&
      tracker.waitingFor(shard)->candidate == 2, "wait lost actual last OPEN");
  d.timer->fulfill();
  check(!run.poll(wait) && tracker.checkRequest(shard).action == ShardRequestAction::SERVE &&
      !tracker.waitingFor(shard), "OPEN lost actual predecessor");
}

void continuous(kj::WaitScope& wait) {
  Driver d;
  d.lookup = [&]() -> kj::Promise<void> {
    co_await kj::evalLater([] {});
    d.time += 1200;
    if (d.reads <= 6) d.drive.wake();
  };
  uint64_t when = 0;
  d.report = [&] { when = d.time; };
  d.drive.wake();
  auto run = d.drive.run();
  check(!run.poll(wait) && when == 2400 && d.takes == 1, "continuous wakes starved acquisition");
  Driver end;
  end.dispatch->latest.number = UINT64_MAX;
  end.drive.wake();
  auto terminal = end.drive.run();
  check(!terminal.poll(wait) && !end.takes && !end.errors, "wrapped term number");
}

struct Discovery {
  kj::Promise<bool> ended(Shard shard, uint64_t term) {
    check(shard == old.shard && term == old.number, "unrelated locator end");
    return false;
  }
  kj::Promise<bool> active(Shard) { return true; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) { return std::optional{old}; }
};

void locator(kj::WaitScope& wait) {
  Driver d;
  Discovery terms;
  LocatorRecovery<Discovery> scan(terms, {
    [](const Member&) { return true; },
    [&](TermRecord hint) { return d.drive.consider(std::move(hint)); },
    [](AlarmLocator) -> kj::Promise<bool> { return true; }
  });
  scan.follow(termLocator(old)).wait(wait);
  d.dispatch->members.push_back(peer);
  auto run = d.drive.run();
  check(!run.poll(wait) && d.reads == 1 && !d.takes, "locator authorized takeover");
  d.dispatch->members.pop_back();
  d.drive.consider(owned).wait(wait);
  check(!run.poll(wait) && d.errors == 1 && !d.takes, "regressed below clue");
  auto foreign = old;
  ++foreign.shard.number;
  check(kj::runCatchingExceptions([&] { d.drive.consider(foreign).wait(wait); }) != kj::none,
      "accepted unrelated clue");
}

struct Service: Driver {
  MemberTable table;
  coworkerd::state::Bucket bucket{9, std::string(32, 'c')};
  ControlPeers control{"owner", bucket, []() -> kj::Promise<void> { return kj::READY_NOW; },
      [&](uint64_t epoch) { return live && epoch == 23; }};
  PeerRegistrations registrations;
  std::optional<SessionStart> start;
  std::unique_ptr<PartnerLinks> links;
  std::shared_ptr<Binding> binding = std::make_shared<Binding>();

  explicit Service(kj::WaitScope& wait, bool adopt = true) {
    dispatch = IdleDispatch{owned, {}, {local, peer}};
    table.grantedTtlSeconds = 1;
    table.livenessGraceMs = 10;
    table.members["owner"] = {"owner", "a", "23", 1, "active", 0, 0, 1, "left", 0, 2};
    table.members["peer"] = {"peer", "b", "41", 2, "active", 0, 0, 1, "right", 0, 2};
    registrations.update(table);
    control.rotate(23);
    start = control.prepare(23).wait(wait);
    control.written(*start);
    links = std::make_unique<PartnerLinks>(owned, table, [&] { return time; }, [&] { drive.peerChanged(); });
    binding->deliver = [&]() -> kj::Promise<void> {
      links->follow(control, {local, peer});
      return kj::READY_NOW;
    };
    if (adopt) drive.adopt(owned, *links, binding);
  }

  void connection(uint64_t generation, bool up) {
    control.receive({{local, peer, generation, up}, registrations.pair("owner", "peer")});
  }
};

void peers(kj::WaitScope& wait) {
  Service s(wait);
  s.connection(1, true);  // Present before adoption's first complete view.
  auto run = s.drive.run();
  check(!run.poll(wait) && s.binding->reads == 1 && s.binding->plans == 1 && s.deadline == 1010,
      "idle adoption missed connection");
  s.time = 600;
  s.connection(1, false);
  check(!run.poll(wait) && s.binding->plans == 2 && s.deadline == 1011, "wrong silence threshold");
  s.time = 900;
  s.connection(2, true);
  check(!run.poll(wait) && s.binding->plans == 3 && s.deadline == 1010, "flap kept stability");
  s.time = 1400;
  s.connection(1, false);
  check(!run.poll(wait) && s.binding->plans == 3 && s.links->nextCheckMs() == 510,
      "late disconnect or incorrect timer");
  s.time = 1910;
  s.timer->fulfill();
  check(!run.poll(wait) && s.binding->plans == 4 && !s.timer->isWaiting(), "stability required traffic");
  s.control.stopping(*s.start, peer, {});
  check(!run.poll(wait) && s.binding->plans == 5 && !s.timer->isWaiting(), "stop did not wake");
  s.control.stopping(*s.start, peer, {});
  check(!run.poll(wait) && s.binding->plans == 5, "duplicate stop restarted drive");
  s.drive.wake();
  check(!run.poll(wait) && s.binding->reads == 3 && s.binding->plans == 6, "missing complete refresh");
}

void suspendedRefresh(kj::WaitScope& wait) {
  Service s(wait);
  bool offered = false;
  auto view = s.links->bind(4, [](const auto&) {});
  PartnerCoverage coverage(shard, 4, local, [](const TermRecord&) { return false; },
      [&](const TermRecord& term) {
    offered = planPartners(term, view.sample()).partners.size() > term.partners.size();
    return offered ? PartnerBlocker::CHECKING : PartnerBlocker::ELIGIBILITY;
  });
  coverage.adopted(owned);
  s.links->monitor([&](auto members) { coverage.membership(members); });
  auto run = s.drive.run();
  check(!run.poll(wait), "owner stopped");
  s.connection(1, true);
  check(!run.poll(wait) && !offered && s.deadline == 1010, "a return qualified too early");
  auto gate = kj::newPromiseAndFulfiller<void>();
  s.binding->deliver = [&]() -> kj::Promise<void> {
    co_await gate.promise;
    s.links->follow(s.control, {local, peer});
  };
  s.time = 1000;
  s.drive.wake();
  check(!run.poll(wait) && !offered && s.deadline == 10 && s.timer->isWaiting(),
      "membership read cancelled peer deadline");
  s.time = 1010;
  s.timer->fulfill();
  check(!run.poll(wait) && offered && coverage.report(), "missed the deadline during a membership read");
  // The open term goes on until the change begins.
  check(coverage.report()->localFlushAlone, "stopped confirming before the change");
  s.time = 2000;
  gate.fulfiller->fulfill();
  check(!run.poll(wait) && !s.errors, "failed late membership");
}

void quietOwners(kj::WaitScope& wait) {
  unsigned reads = 0, timers = 0;
  for (unsigned i = 0; i < 1024; ++i) {
    Service s(wait);
    s.binding->deliver = [&]() -> kj::Promise<void> {
      s.links->membership({local});
      return kj::READY_NOW;
    };
    auto run = s.drive.run();
    check(!run.poll(wait) && !run.poll(wait) && !s.errors, "settled owner stopped");
    reads += s.binding->reads;
    timers += s.waits;
  }
  check(reads == 1024 && !timers, "settled shards scheduled recurring membership reads");
}

void secondLookup(kj::WaitScope& wait) {
  for (bool fail: {true, false}) {
    Driver d;
    d.lookup = [&]() -> kj::Promise<void> {
      if (d.reads == 2) {
        if (fail) coworkerd::failStorage("failed recheck");
        ++d.dispatch->latest.number;
      }
      return kj::READY_NOW;
    };
    d.drive.wake();
    auto run = d.drive.run();
    check(!run.poll(wait) && d.timer.get() && d.timer->isWaiting() && d.errors == fail && !d.takes,
        "failed recheck or changed head skipped retry");
    d.timer->fulfill();
    check(!run.poll(wait) && d.reads == 4 && d.takes == 1 &&
        d.dispatch->latest.number == (fail ? 2 : 3), "did not retry latest selection");
  }
  Driver d;
  Service adopted(wait);
  d.lookup = [&]() -> kj::Promise<void> {
    if (d.reads == 2) d.drive.adopt(owned, *adopted.links, adopted.binding);
    return kj::READY_NOW;
  };
  d.drive.wake();
  auto run = d.drive.run();
  check(!run.poll(wait) && !d.takes && !d.errors && adopted.binding->reads == 1,
      "idle lookup displaced adopted owner");
}

struct Growth final: OwnerDrain {
  Recovery store{false};
  PartnerLinks::Refresh view;
  bool offered = false;  // a partner can be added, and the open term goes on
  PartnerCoverage coverage;
  explicit Growth(Service& s): view(s.links->bind(4, [](const auto&) {})),
      coverage(shard, 4, local, [&](const TermRecord& t) { return store.fenced(t); },
          [&](const TermRecord& t) {
    offered = checkPartnerGrowth(store, *this, t, view.sample()).state == PartnerGrowth::READY;
    return offered ? PartnerBlocker::CHECKING : PartnerBlocker::ELIGIBILITY;
  }) {
    coverage.adopted(owned);
    s.links->monitor([this](auto members) { coverage.membership(members); });
  }
  std::optional<PartnerFence> partnerFence(const TermRecord&) const override { return {}; }
  void beginPartnerDrain(const TermRecord&, PartnerFence) override { check(false, "stopped before the change"); }
  PartnerView refreshPartners(const TermRecord& term, const PartnerView& decision) const override {
    return view.refreshPartners(term, decision);
  }
  void stopConfirming(const TermRecord&) override { check(false, "stopped before the change"); }
  kj::Promise<void> uploadAll(TermRecord) override { KJ_UNREACHABLE; }
  bool confirms() const { return coverage.report()->localFlushAlone; }
};

void adoptDuringLookup(kj::WaitScope& wait) {
  Service s(wait, false);
  auto gate = kj::newPromiseAndFulfiller<void>();
  s.lookup = [&]() -> kj::Promise<void> { co_await gate.promise; };
  s.drive.wake();
  auto run = s.drive.run();
  check(!run.poll(wait) && s.reads == 1 && !s.waits, "lookup did not suspend");
  s.links->follow(s.control, {local, peer});
  s.connection(1, true);
  Growth growth(s);
  // Consume the earlier connection notification before adoption.
  check(!run.poll(wait) && !s.waits, "deadline before adoption");
  s.time = 1000;
  s.drive.adopt(owned, *s.links, s.binding);
  check(!run.poll(wait) && s.deadline == 10 && growth.confirms(), "adoption did not start deadline");
  s.time = 1010;
  s.timer->fulfill();
  check(!run.poll(wait) && growth.offered && growth.confirms() && !s.binding->reads,
      "adoption missed the deadline or stopped the term");
  gate.fulfiller->fulfill();
  check(!run.poll(wait) && !s.takes && !s.errors, "late lookup replaced ownership");
}

void ownerWakes(kj::WaitScope& wait) {
  for (bool boundary: {false, true}) {
    Service s(wait);
    s.links->follow(s.control, {local, peer});
    s.connection(1, true);
    Growth growth(s);
    check(growth.confirms(), "early peer growth");
    s.binding->deliver = [&]() -> kj::Promise<void> {
      co_await kj::evalLater([] {});
      s.time = boundary ? 1009 : 1200;
      s.links->follow(s.control, {local, peer});
      if (s.binding->reads <= 6) s.drive.wake();
    };
    auto pending = kj::newPromiseAndFulfiller<void>();
    s.binding->selecting = [&] {
      if (boundary) {
        check(!growth.offered, "grew before the stable interval");
        s.time = 1010;
      }
      auto plan = planPartners(owned, growth.view.sample());
      if (plan.partners != std::vector<std::string>{peer.nodeId}) return;
      check(growth.offered && growth.confirms(), "sample consumed the deadline without a report");
      s.binding->send = [&]() -> kj::Promise<Takeover> {
        co_await pending.promise;
        s.binding->live = false;
        co_return outcome(Takeover::OPEN, 3);
      };
    };
    auto run = s.drive.run();
    check(!run.poll(wait) && s.binding->reads == 1 && s.binding->changes == 1 && !s.errors,
        "continuous wakes starved eligible growth");
    s.time += 100;
    pending.fulfiller->fulfill();
    check(!run.poll(wait) && !s.errors && s.reports == 1, "partner change failed");
  }
}

void replay(kj::WaitScope& wait) {
  Service s(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  std::optional<TermRecord> dispatched;
  s.binding->send = [&]() -> kj::Promise<Takeover> {
    if (s.binding->changes == 1) {
      dispatched = s.binding->pending;
      co_await gate.promise;
      coworkerd::failStorage("lost create reply");
    }
    check(dispatched == s.binding->pending, "replaced unanswered proposal");
    s.binding->live = false;
    co_return outcome(Takeover::OPEN, 3);
  };
  auto run = s.drive.run();
  check(!run.poll(wait) && s.binding->changes == 1 && !s.reports, "no partner dispatch");
  auto second = s.drive.run();
  check(kj::runCatchingExceptions([&] { second.wait(wait); }) != kj::none, "parallel drives");
  s.connection(1, true);
  s.drive.wake();
  check(!run.poll(wait) && s.binding->changes == 1 && s.binding->reads == 1, "parallel change");
  gate.fulfiller->fulfill();
  check(!run.poll(wait) && s.binding->changes == 2 && s.binding->reads == 2 && s.errors == 1 &&
      s.reports == 1 && dispatched->nonce == s.binding->pending->nonce, "lost fresh pass");
}

void cancelled(kj::WaitScope& wait) {
  Service s(wait);
  s.binding->send = [&]() -> kj::Promise<Takeover> {
    if (s.binding->changes == 1) return kj::NEVER_DONE;
    return outcome(Takeover::WAITING, 3);
  };
  {
    auto run = s.drive.run();
    check(!run.poll(wait) && s.binding->changes == 1, "no cancellable change");
  }
  auto pending = s.binding->pending;
  {
    auto retry = s.drive.run();
    check(!retry.poll(wait) && pending == s.binding->pending && s.reports == 1 &&
        s.binding->reads == 2 && s.timer->isWaiting(), "cancelled change lost binding");
  }
  check(!s.timer->isWaiting(), "retry wait survived cancellation");
}

void adoption(kj::WaitScope& wait) {
  Service s(wait);
  auto duplicate = std::make_shared<Binding>();
  auto unrelated = owned;
  ++unrelated.number;
  s.drive.adopt(owned, *s.links, s.binding);
  check(kj::runCatchingExceptions([&] { s.drive.adopt(owned, *s.links, duplicate); }) != kj::none,
      "replaced live binding");
  s.binding->live = false;
  check(kj::runCatchingExceptions([&] { s.drive.adopt(unrelated, *s.links, duplicate); }) != kj::none,
      "accepted unrelated links");
  s.fence = owned.number;
  check(kj::runCatchingExceptions([&] { s.drive.adopt(owned, *s.links, duplicate); }) != kj::none,
      "accepted fenced adoption");
  s.fence = 0;
  s.live = false;
  check(kj::runCatchingExceptions([&] { s.drive.adopt(owned, *s.links, duplicate); }) != kj::none,
      "accepted withdrawn registration");
}

void ownerGuards(kj::WaitScope& wait) {
  for (unsigned scenario = 0; scenario < 4; ++scenario) {
    Service s(wait);
    auto gate = kj::newPromiseAndFulfiller<void>();
    s.binding->deliver = [&]() -> kj::Promise<void> {
      if (s.binding->reads == 1) co_await gate.promise;
      s.links->follow(s.control, {local, peer});
    };
    s.binding->send = [&]() -> kj::Promise<Takeover> { return outcome(Takeover::WAITING, 3); };
    auto run = s.drive.run();
    check(!run.poll(wait) && !s.binding->plans, "planned before complete membership");
    if (scenario == 0) s.binding->live = false;
    if (scenario == 1) s.fence = 3;
    if (scenario == 2) s.binding->selecting = [&] { s.fence = 3; };
    if (scenario == 3) s.drive.wake();
    gate.fulfiller->fulfill();
    auto done = run.poll(wait);
    check(!done && s.binding->changes == (scenario == 3 ? 2 : 0) && !s.errors && !s.takes,
        "obsolete partner dispatch");
    check(s.binding->reads == (scenario == 3 ? 2 : 1) && s.binding->plans == (scenario == 3 ? 2 : scenario == 2),
        "obsolete or redundant selection");
  }
}

// Exercise the #610 PartnerBucket contract without requiring its branch.
// A page callback can change the working checksum before a failed read.
struct Chain {
  std::string changes, order, renewed;
  bool live = true, error = false, changeBehind = false, substitute = false;
  unsigned attempts = 0;
  std::function<void(PartnerListedFile&)> onList;
  PartnerPosition position{{{shard.namespaceId, std::string(64, 'b')}, 0}, 3, 8, 2};
  unsigned tags[2] = {1, 1};

  FileKey file(uint64_t n) const { return {position.database, {File::SMALL_LOG, n, n, position.term}}; }
  PartnerListedFile entry(uint64_t n) const {
    return {fileName(file(n).file), std::to_string(tags[n - 1]), 512};
  }
  struct Bucket {
    using Read = std::function<kj::Promise<std::optional<ltx::Metadata>>(
        FileKey, coworkerd::ListedObject, const ltx::Codec&, ltx::Page)>;
    Chain& chain;
    Read read;

    kj::Promise<std::optional<PartnerImage>> verifyChain(
        PartnerPosition position, std::vector<PartnerListedFile> files) {
      check(++chain.attempts <= 4 && files.size() == 2, "lost restart bound or listing");
      PartnerImage image{};
      for (uint64_t n = 1; n <= 2; ++n) {
        auto file = chain.file(n);
        auto& row = files.at(n - 1);
        check(row.name == fileName(file.file), "wrong listed file");
        if (chain.substitute && n == 1 && chain.attempts == 3) row.etag = "3";
        auto item = coworkerd::ListedObject{key(file), 0, row.etag, row.size};
        auto metadata = co_await read(file, item, ltx::codec(), [&](uint32_t, std::string_view bytes) {
          image.checksum = 10 * image.checksum + bytes.front() - '0';
        });
        coworkerd::requireStorage(metadata.has_value(), "changed partner file");
        image.through = n;
      }
      co_return image;
    }
  };

  auto verify() {
    return verifyFinishChain<Bucket>(*this,
        [this](FileKey file, coworkerd::ListedObject item, const ltx::Codec&, ltx::Page page)
            -> kj::Promise<SelectedRead> {
      auto n = file.file.start;
      char name = n == 1 ? 'X' : 'Y';
      order += name;
      // HEAD must match LIST. A replacement between pinned ranges
      // invalidates even pages already delivered from the first range.
      if (item.etag != entry(n).etag) co_return SelectedRead{};
      bool changed = !changes.empty() && changes.front() == name;
      page(1, changed ? "9" : (name == 'X' ? "1" : "2"));
      co_await kj::evalLater([] {});
      if (error && !changed) coworkerd::failStorage("failed range");
      if (changed) {
        changes.erase(0, 1);
        ++tags[n - 1];
        if (changeBehind && n == 2) ++tags[0];
        co_return SelectedRead{};
      }
      co_return SelectedRead{ltx::Metadata{}, {}};
    }, position, {entry(1), entry(2)}, [this] { return live; },
    [this](FileKey id) -> kj::Promise<std::optional<PartnerListedFile>> {
      check(id == file(id.file.start), "renewed another key");
      renewed += id.file.start == 1 ? 'X' : 'Y';
      co_await kj::evalLater([] {});
      auto row = entry(id.file.start);
      if (onList) onList(row);
      if (row.name.empty()) co_return std::nullopt;
      co_return row;
    });
  }
};

// Drive the real pinned reader and LTX codec. X changes between its
// first two ranges. LIST must refresh before HEAD and the read at zero.
void pinned(kj::WaitScope& wait) {
  for (int scenario: {0, 1, 2, 3}) {
    Chain chain;
    struct Store {
      std::string name, bytes;
      unsigned version = 1, heads = 0, firstRanges = 0;
      std::string tag() const {
        return version == 1 ? "\"one\"" : version == 2 ? "\"two\"" : "\"three\"";
      }
      kj::Promise<std::optional<coworkerd::ListedObject>> headObject(std::string path) {
        check(path == name, "wrong partner HEAD");
        ++heads;
        co_return coworkerd::ListedObject{path, 0, tag(), bytes.size()};
      }
      kj::Promise<coworkerd::ObjectResponse> getRange(std::string path, uint64_t at,
          uint64_t count, std::string pin) {
        check(path == name && pin == tag(), "unpinned partner range");
        if (!at) ++firstRanges;
        if (version == 1 && at) {
          ++version;
          co_return coworkerd::ObjectResponse{412, {}};
        }
        co_return coworkerd::ObjectResponse{206, bytes.substr(at, count), 100, 50, pin};
      }
    } store{key(chain.file(1))};
    constexpr uint32_t width = 4096, count = 20;
    std::string contents(width * count, '0');
    std::mt19937 random(97);
    for (auto& b: contents) b = char(random());
    auto pages = [&](const ltx::Page& visit) {
      for (uint32_t n = 1; n <= count; ++n)
        visit(n, std::string_view(contents).substr((n - 1) * width, width));
    };
    auto format = ltx::codec().outputFormat();
    auto sum = ltx::databaseChecksum(width, ltx::buildSidecar(width, count, pages).checksums);
    ltx::codec().write({format.version, format.flags, width, count, 1, 1, 0, 100},
        sum, pages, [&](auto part) { store.bytes.append(part); });
    auto x = chain.entry(1);
    x.etag = "one";
    x.size = store.bytes.size();
    unsigned delivered = 0;
    if (scenario) store.version = 2;  // LIST A, then HEAD B.
    auto attempt = verifyFinishChain<Chain::Bucket>(chain,
        [&](FileKey id, coworkerd::ListedObject item, const ltx::Codec& codec, ltx::Page page)
            -> kj::Promise<SelectedRead> {
      if (id == chain.file(2)) co_return SelectedRead{ltx::Metadata{}, {}};
      check(scenario < 2 || chain.attempts == 1, "accepted changed HEAD at relist");
      co_return std::async(std::launch::async, [&] {
        kj::EventLoop loop;
        kj::WaitScope recovery(loop);
        return readSelectedWithEvidence(store, id, item, codec, [&](uint32_t n, std::string_view bytes) {
          ++delivered;
          page(n, "1");
        }, recovery, [] {});
      }).get();
    }, chain.position, {x, chain.entry(2)}, [] { return true; },
        [&](FileKey file) -> kj::Promise<std::optional<PartnerListedFile>> {
      check(file == chain.file(1) && store.version == 2 && (scenario || delivered > 0), "wrong partner relist");
      auto row = x;
      if (scenario == 2) store.version = 3;
      row.etag = scenario == 2 ? "three" : "two";
      if (scenario == 3) ++row.size;
      co_return row;
    });
    if (scenario > 1) {
      check(kj::runCatchingExceptions([&] { attempt.wait(wait); }) != kj::none &&
          chain.attempts == 1 && store.heads == 1 && !store.firstRanges, "accepted changed HEAD at relist");
      continue;
    }
    auto image = attempt.wait(wait);
    check(image && store.heads == 2 && store.firstRanges == (scenario ? 1 : 2) &&
        chain.attempts == 2 && (scenario ? delivered == count : delivered > count),
        "did not restart the pinned read from zero");
  }
}

void validators(kj::WaitScope& wait) {
  for (auto order: {"XY", "YX"}) {
    Chain once{order};
    auto image = once.verify().wait(wait);
    check(image && image->through == 2 && image->checksum == 12 && once.order == (order == std::string_view("XY") ? "XXYXY" : "XYXXY") &&
        once.renewed == order, "mixed staged pages or shared file retry");
  }
  auto reject = [&](Chain& chain) {
    bool published = false;
    auto attempt = chain.verify().then([&](auto result) { published = result.has_value(); });
    check(kj::runCatchingExceptions([&] { attempt.wait(wait); }) != kj::none && !published,
        "invalidated chain produced an image");
  };
  for (auto changes: {"XX", "XYX", "YY", "YXY"}) {
    Chain twice{changes};
    reject(twice);
    check(twice.changes.empty() && twice.renewed.size() == std::string_view(changes).size() - 1,
        "second change lost per-key history");
    twice.changes = "X";
    twice.attempts = 0;
    check(twice.verify().wait(wait)->checksum == 12, "new verification inherited exhausted budget");
  }
  for (bool substitute: {false, true}) {
    Chain behind{"XY"};
    behind.changeBehind = true;
    behind.substitute = substitute;
    reject(behind);
    check(behind.renewed == "XY" && behind.attempts == 3, "renewed X twice");
  }
  for (int bad = 0; bad < 6; ++bad) {
    Chain c{"X"};
    c.onList = [&](auto& entry) {
      if (bad == 0) entry.name.clear();
      if (bad == 1) entry.name = c.entry(2).name;
      if (bad == 2) entry.etag.clear();
      if (bad == 3) entry.size = 0;
      if (bad == 4) { entry.etag = "1"; ++entry.size; }
      if (bad == 5) c.live = false;
    };
    reject(c);
    check(c.attempts == 1 && c.order == "X", "reused invalid LIST evidence");
  }
  for (auto changes: {"", "X"}) {
    Chain failed{changes};
    failed.error = true;
    reject(failed);
    check(failed.renewed == changes && failed.attempts == 1 + failed.renewed.size(),
        "retried an unrelated storage error");
  }
  Chain revoked;
  auto attempt = revoked.verify();
  revoked.live = false;
  check(kj::runCatchingExceptions([&] { attempt.wait(wait); }) != kj::none &&
      revoked.order == "X", "verification continued after withdrawal");
}
}  // namespace

// A few changes at a time, the shards used last in front.
void turns(kj::WaitScope& wait) {
  PartnerTurns queue;
  auto at = [](uint32_t n) { return PartnerTurns::Key{shard.namespaceId, n}; };
  std::vector<uint32_t> began;
  std::map<uint32_t, kj::Own<void>> places;
  std::map<uint32_t, kj::Promise<void>> asking;
  auto ask = [&](uint32_t n, uint64_t lastUsed) {
    asking.emplace(n, queue.next(at(n), lastUsed).then([&, n](kj::Own<void> place) {
      began.push_back(n);
      places.emplace(n, kj::mv(place));
    }).eagerlyEvaluate(nullptr));
  };
  auto settled = [&] {
    kj::Promise<void> never = kj::NEVER_DONE;
    never.poll(wait);  // runs the loop until nothing is left to do
  };
  // All ask in one moment. The order of asking does not matter.
  for (uint32_t n = 0; n < 40; ++n) ask(n, n == 33 ? 900 : n == 21 ? 800 : 1);
  settled();
  // Who gets a place in the same moment may start in any order.
  check(began.size() == PartnerTurns::PLACES && places.contains(33) && places.contains(21),
      "wrong first changes");
  // A write on a waiting shard moves it to the front. One that gave up takes no place.
  uint32_t next = 39;
  while (places.contains(next)) --next;
  queue.used(at(next), 950);
  uint32_t gone = next - 1;
  while (places.contains(gone)) --gone;
  asking.erase(gone);
  places.erase(33);
  settled();
  check(began.size() == PartnerTurns::PLACES + 1 && began.back() == next, "a shard with a write had to wait");
  while (!places.empty()) {
    places.erase(places.begin());
    settled();
    check(places.size() <= PartnerTurns::PLACES, "too many changes at once");
  }
  check(began.size() == 39 && std::ranges::count(began, gone) == 0, "lost a change");
  // The queue is as good as new.
  ask(100, 1);
  settled();
  check(began.back() == 100, "a place was lost");
}

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  quietOwners(wait);
  secondLookup(wait);
  pendingAndReturn(wait);
  waitingTerm(wait);
  continuous(wait);
  suspendedRefresh(wait);
  adoptDuringLookup(wait);
  ownerWakes(wait);
  pinned(wait);
  validators(wait);
  idle(wait);
  protectedReturn(wait);
  released(wait);
  finalCheck(wait);
  lossRetry(wait);
  locator(wait);
  peers(wait);
  replay(wait);
  cancelled(wait);
  adoption(wait);
  ownerGuards(wait);
  turns(wait);
}
