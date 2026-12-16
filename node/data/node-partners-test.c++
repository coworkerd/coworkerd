#include "node-partners.h"
#include "node-finish.h"

#include <stdexcept>

namespace {
using namespace coworkerd::data;
using coworkerd::MemberTable;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

const Shard shard{std::string(64, 'a'), 3};
const Member local{"owner", 23}, peer{"peer", 41};
const TermRecord old{shard, 1, peer, "old", std::string(32, 'a'), "first", 1, {}, 0, {}, 0};
const TermRecord owned{shard, 2, local, "left", std::string(32, 'b'), "timeout", 2,
    peer, 1, {}, 0};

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
    if (!pending) pending = TermRecord{shard, 3, local, "left", std::move(nonce), "partners",
        now, local, 2, {"peer"}, 1};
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
  PartnerSchedule<Binding> drive{shard, local, {
    [&] { return live; },
    [&](uint64_t candidate) { return candidate <= fence; },
    [&](Shard scope) -> kj::Promise<std::optional<IdleDispatch>> {
      check(scope == shard, "lookup changed scope");
      ++reads;
      if (lookup) co_await lookup();
      co_return dispatch;
    },
    [&](IdleDispatch d) -> kj::Promise<Takeover> {
      ++takes;
      check(d.latest.shard == shard && d.members == dispatch->members, "reused the initial selection");
      if (take) co_return co_await take();
      co_return outcome(Takeover::OPEN, d.latest.number + 1);
    },
    [&](TermRecord prior, Takeover result, uint64_t epoch) {
      check(prior.shard == shard && result.candidate == prior.number + 1 &&
          epoch == local.nodeEpoch && result.localEpoch == epoch, "wrong takeover registration");
      ++reports;
      if (report) report();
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
    if (scenario == 1) d.dispatch->release = Release{shard, 1, peer};
    if (scenario == 2) d.dispatch->release = Release{shard, 1, local};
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
    if (scenario != 2) d.dispatch->release = Release{shard, 1, prior};
    if (scenario == 3) d.dispatch->members.push_back(peer);
    d.drive.wake();
    auto run = d.drive.run();
    check(!run.poll(wait) && !d.errors && d.takes == (scenario == 1), "unsafe released-owner wrap");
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
      case 6: d.dispatch->members.push_back(peer); d.dispatch->release = Release{shard, 1, peer}; break;
    }
    gate.fulfiller->fulfill();
    check(run.poll(wait) == !d.live, "drive outlived registration");
    check(d.takes == (scenario >= 5) && !d.errors, "stale dispatch after wait");
    if (scenario == 5) check(d.reads == 4, "membership wake lost during lookup");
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
  d.take = [&]() -> kj::Promise<Takeover> { return outcome(Takeover::WAITING, 2); };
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

struct Discovery {
  kj::Promise<bool> active(Shard) { return true; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) { return std::optional{old}; }
  kj::Promise<std::optional<Release>> release(Shard, uint64_t) { return std::optional<Release>{}; }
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

  explicit Service(kj::WaitScope& wait) {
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
    drive.adopt(owned, *links, binding);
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
  check(!run.poll(wait) && s.binding->plans == 4 && !s.deadline, "stability required traffic");
  s.control.stopping(*s.start, peer, {});
  check(!run.poll(wait) && s.binding->plans == 5 && !s.deadline, "stop did not wake");
  s.control.stopping(*s.start, peer, {});
  check(!run.poll(wait) && s.binding->plans == 5, "duplicate stop restarted drive");
  s.drive.wake();
  check(!run.poll(wait) && s.binding->reads == 3 && s.binding->plans == 6, "missing complete refresh");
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
      s.reports == 1 && !s.waits && dispatched->nonce == s.binding->pending->nonce, "lost fresh pass");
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
    check(!done && s.binding->changes == (scenario == 3) && !s.errors && !s.takes,
        "obsolete partner dispatch");
    check(s.binding->reads == (scenario == 3 ? 2 : 1) && s.binding->plans == (scenario >= 2),
        "obsolete or redundant selection");
  }
}

// Exercise the #610 PartnerBucket contract without requiring its branch.
// A page callback can change the working checksum before a failed read.
struct Chain {
  std::string changes, order;
  bool live = true, error = false;
  unsigned attempts = 0;

  struct Bucket {
    using Read = std::function<kj::Promise<std::optional<ltx::Metadata>>(
        FileKey, coworkerd::ListedObject, const ltx::Codec&, ltx::Page)>;
    Chain& chain;
    Read read;

    kj::Promise<std::optional<PartnerImage>> verifyChain(
        PartnerPosition position, std::vector<PartnerListedFile> files) {
      check(++chain.attempts <= 4 && files.size() == 2 && files[0].name == "X" && files[1].name == "Y" &&
          files[0].etag == "first" && files[1].size == 512, "lost restart bound or listing");
      PartnerImage image{};
      for (uint64_t n = 1; n <= 2; ++n) {
        FileKey file{position.database, {File::SMALL_LOG, n, n, position.term}};
        auto item = coworkerd::ListedObject{key(file), 0, std::to_string(chain.attempts), 512};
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
    PartnerPosition position{{{shard.namespaceId, std::string(64, 'b')}, 0}, 3, {1, 8}, 2};
    return verifyFinishChain<Bucket>(*this,
        [this](FileKey file, coworkerd::ListedObject head, const ltx::Codec&, ltx::Page page)
            -> kj::Promise<std::optional<ltx::Metadata>> {
      char name = file.file.start == 1 ? 'X' : 'Y';
      order += name;
      check(head.etag == std::to_string(attempts), "stale HEAD in restarted file");
      bool changed = !changes.empty() && changes.front() == name;
      page(1, changed ? "9" : (name == 'X' ? "1" : "2"));
      co_await kj::evalLater([] {});
      if (error) coworkerd::failStorage("failed range");
      if (changed) {
        changes.erase(0, 1);
        co_return std::nullopt;
      }
      co_return ltx::Metadata{};
    }, position, std::vector<PartnerListedFile>{{"X", "first", 512}, {"Y", "second", 512}},
        [this] { return live; });
  }
};

void validators(kj::WaitScope& wait) {
  Chain once{"XY"};
  auto image = once.verify().wait(wait);
  check(image && image->through == 2 && image->checksum == 12 && once.order == "XXYXY",
      "mixed staged pages or shared file retry");
  for (auto changes: {"XX", "XYX"}) {
    Chain twice{changes};
    bool published = false;
    auto attempt = twice.verify().then([&](auto result) { published = result.has_value(); });
    check(kj::runCatchingExceptions([&] { attempt.wait(wait); }) != kj::none && !published &&
        twice.changes.empty() && twice.order == (changes == std::string_view("XX") ? "XX" : "XXYX"),
        "second change published or lost per-key history");
    twice.changes = "X";
    twice.attempts = 0;
    check(twice.verify().wait(wait)->checksum == 12, "new verification inherited exhausted budget");
  }
  Chain failed;
  failed.error = true;
  check(kj::runCatchingExceptions([&] { failed.verify().wait(wait); }) != kj::none &&
      failed.order == "X", "retried an unrelated storage error");
  Chain revoked;
  auto attempt = revoked.verify();
  revoked.live = false;
  check(kj::runCatchingExceptions([&] { attempt.wait(wait); }) != kj::none &&
      revoked.order == "X", "verification continued after withdrawal");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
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
}
