#include "locator-recovery.h"

#include <cstdio>
#include <iterator>
#include <set>
#include <stdexcept>

namespace {
using namespace coworkerd::data;

const Shard shard{std::string(64, 'a'), 3};
const TermRecord first{shard, 1, {"a", 10}, "one", std::string(32, '1'), "first", 10,
    {}, 0, {"p", "q"}, 2};
const TermRecord second{shard, 2, {"b", 11}, "two", std::string(32, '2'), "takeover", 20,
    first.owner, 1, {"p", "q"}, 2};
const Database root{{shard.namespaceId, "0000000000000003" + std::string(48, 'a')}, 0};

void expect(bool condition, const char* why) {
  if (!condition) throw std::runtime_error(why);
}

struct History {
  bool live = true, released = false, lost = true;
  std::optional<TermRecord> current = second;
  std::optional<Start> winner;
  unsigned reads = 0, attempts = 0;
  std::set<std::string> locators{key(termLocator(first))};
  std::function<kj::Promise<void>()> reply = [] { return kj::READY_NOW; };
  std::function<void(TermRecord)> takeover = [](TermRecord) {};

  kj::Promise<bool> active(Shard scope) {
    expect(scope == shard, "another namespace");
    return live;
  }
  kj::Promise<std::optional<TermRecord>> latest(Shard scope) {
    expect(scope == shard, "another shard");
    ++reads;
    return current;
  }
  kj::Promise<std::optional<Release>> release(Shard scope, uint64_t n) {
    expect(current && scope == shard && n == current->number, "checked release of the clue");
    co_await reply();
    if (released) co_return Release{scope, n, current->owner};
    co_return std::nullopt;
  }
  kj::Promise<std::optional<Start>> start(Shard scope, uint64_t n) {
    expect(current && scope == shard && n == current->number, "checked start of the clue");
    return winner;
  }

  LocatorRecovery<History> restart() {
    return {*this, {
      [this](const Member& owner) {
        expect(current && owner.nodeId == current->owner.nodeId && owner.nodeEpoch == current->owner.nodeEpoch,
            "used the stale clue as the current lease");
        return lost;
      },
      [this](TermRecord record) -> kj::Promise<void> {
        ++attempts;
        takeover(std::move(record));
        return kj::READY_NOW;
      },
      [this](AlarmLocator locator) -> kj::Promise<bool> {
        co_await reply();
        co_return locators.contains(key(locator));
      }
    }};
  }
};

// The first setter was confirmed by the recorded partners. Its owner
// stopped before publishing any hint. Lose the successor in each phase.
void coldRestart(kj::WaitScope& wait) {
  auto old = termLocator(first), next = termLocator(second);
  for (unsigned phase = 0; phase < 5; ++phase) {
    History h;
    std::set<std::string> partners{"p", "q"};
    std::optional<AlarmHint> due;
    if (phase == 0) h.current = first;
    if (phase >= 2) {
      // The partner page has been marked before it can count as an answer.
      due = AlarmHint{shard, root.object.objectId, {WRITE_GENERATION, second.number}, 0, 0};
      partners.clear();
    }
    if (phase >= 3) h.locators.insert(key(next));
    if (phase == 4) h.winner = Start::OPEN;

    auto proof = h.restart().replacement(old).wait(wait);
    expect(proof.has_value() == (phase == 4), "retired predecessor before replacement OPEN and locator");
    if (proof) expect(*proof == next, "wrong replacement");
    bool found = false;
    h.takeover = [&](TermRecord record) {
      expect(record.number == (phase ? 2 : 1), "trusted the locator instead of the latest term");
      if (due) found = due->objectId == root.object.objectId && due->dueUnixMs == 0;
      else for (auto& id: first.partners) found |= partners.contains(id);
    };
    // A restart keeps only bucket evidence. No request, timer or warm
    // object triggers the scan. Hold the old deletion until after restart.
    auto recovery = h.restart();
    if (proof) h.locators.erase(key(old));
    for (auto& name: h.locators) {
      auto parsed = parseKey(name);
      expect(parsed.has_value(), "invalid locator name");
      recovery.follow(std::get<AlarmLocator>(*parsed)).wait(wait);
    }
    expect(found && h.attempts, "cold discovery lost the only pending alarm");
    if (proof) expect(h.locators == std::set{key(next)}, "late delete erased the next locator");
  }
}

void evidence(kj::WaitScope& wait) {
  auto old = termLocator(first), next = termLocator(second);
  History h;
  auto recovery = h.restart();
  h.lost = false;
  recovery.follow(old).wait(wait);
  expect(!h.attempts, "attempted to replace a live owner");
  h.released = true;
  recovery.follow(old).wait(wait);
  expect(h.attempts == 1, "lost a released shard with a live member");

  auto wrong = next;
  ++wrong.memberEpoch;
  h.locators.insert(key(wrong));
  h.winner = Start::OPEN;
  expect(!recovery.replacement(old).wait(wait), "accepted another membership epoch");
  h.locators.insert(key(next));
  h.winner = Start::VOID;
  expect(!recovery.replacement(old).wait(wait), "a VOID retired its predecessor");
  h.winner = Start::OPEN;
  expect(!recovery.replacement(next).wait(wait), "retired the current locator");

  for (bool retire: {false, true}) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    h.reply = [&] { return kj::mv(gate.promise); };
    auto pending = retire ? recovery.replacement(old).then([](auto proof) {
      expect(!proof, "retired during namespace deletion");
    }) : recovery.follow(old);
    expect(!pending.poll(wait), "completed before evidence arrived");
    h.live = false;
    gate.fulfiller->fulfill();
    pending.wait(wait);
    expect(h.attempts == 1, "late release triggered takeover after deletion");
    h.live = true;
  }
  h.reply = [] { return kj::READY_NOW; };
  h.live = false;
  auto reads = h.reads;
  recovery.follow(old).wait(wait);
  expect(!recovery.replacement(old).wait(wait) && h.reads == reads, "read history after deletion");
  h.live = true;
  for (unsigned i = 0; i < 3; ++i) {
    h.current = i == 2 ? first : second;
    if (i == 0) h.current.reset();
    if (i == 1) ++h.current->shard.number;
    bool failed = false;
    try { recovery.follow(next).wait(wait); } catch (const kj::Exception&) { failed = true; }
    expect(failed, "accepted missing, unrelated or stale history");
  }
}
void afterSweep(kj::WaitScope& wait) {
  namespace state = coworkerd::state;
  struct Reader final: state::NamespaceReader {
    bool marked = false, gone = false, uncertain = false;
    unsigned reads = 0;
    kj::Promise<bool> deleted(std::string id) override {
      return marked && id == shard.namespaceId;
    }
    kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
      ++reads;
      expect(id == shard.namespaceId, "read an unrelated registration");
      if (uncertain) return KJ_EXCEPTION(DISCONNECTED, "inconclusive lookup");
      if (gone) return std::optional<state::NamespaceRegistration>{};
      return std::optional{state::NamespaceRegistration{id, "tenant", state::NamespaceRegistration::CLASS, 4, 1}};
    }
  } reader;
  bool known = false;
  auto check = [&](AlarmLocator clue) {
    return locatorNamespaceDeleted(reader, clue, [&](auto id) {
      return known && id == shard.namespaceId;
    }).wait(wait);
  };
  auto old = termLocator(first), late = termLocator(second);
  auto other = old;
  other.shard.namespaceId[0] = 'b';
  expect(!check(old) && !reader.reads, "unknown id counted as deleted");
  reader.marked = true;
  expect(check(old) && !check(other), "used an unrelated deletion mark");
  // Lose the entire original directory and the permanent marker. The
  // subsequent locator scan can still find a late PUT for this namespace.
  reader.marked = false;
  reader.gone = true;
  expect(!check(late), "no evidence of prior registration");
  known = true;
  reader.uncertain = true;
  bool failed = false;
  try { check(late); } catch (const kj::Exception&) { failed = true; }
  expect(failed, "failed read counted as deletion");
  reader.uncertain = false;
  expect(check(late) && !check(other), "late locator kept or neighboring namespace lost");
  reader.gone = false;
  expect(!check(old) && reader.reads == 3, "cached retirement proof");
}

using coworkerd::ObjectListingPage;
using Registration = coworkerd::state::NamespaceRegistration;
const Registration registration{shard.namespaceId, "blue", Registration::CLASS, 1024, 30};
const Term acquired{WRITE_GENERATION, second.number};
const Object sibling{shard.namespaceId, "0000000000000403" + std::string(48, 'b')};
const ColdWake wake{root.object, shard.number, acquired, "blue", 0};

struct ColdStore final: HintStore {
  std::shared_ptr<NamespaceRevocations> revoked = std::make_shared<NamespaceRevocations>();
  std::set<std::string> names;
  std::vector<std::string> requests;
  bool winner = true, deleted = false;
  unsigned probes = 0;
  std::function<kj::Promise<void>()> onList = [] { return kj::READY_NOW; };
  std::function<kj::Promise<void>()> onLatest = [] { return kj::READY_NOW; };

  std::shared_ptr<NamespaceRevocations> sharedRevocations() const override { return revoked; }
  bool namespaceDeleted(const std::string&) const override { return deleted; }

  kj::Promise<void> createOnce(AlarmHint hint) override {
    names.insert(key(hint));
    return kj::READY_NOW;
  }
  kj::Promise<void> remove(AlarmHint) override { KJ_FAIL_REQUIRE("deleted a hint on wake"); }

  kj::Promise<ObjectListingPage> list(Shard scope, std::string token) override {
    expect(scope == shard, "wrong hint prefix");
    requests.push_back(token);
    ObjectListingPage page;
    auto it = names.upper_bound(token);
    if (it != names.end()) {
      page.objects.push_back({*it});
      if (std::next(it) != names.end()) page.nextToken = *it;
    }
    co_await onList();
    co_return page;
  }

  kj::Promise<bool> latest(Shard scope, Term term) override {
    expect(scope == shard && term == acquired, "checked clue term");
    ++probes;
    co_await onLatest();
    co_return winner;
  }
};

// One per firing. A local setter may race the read and need not have
// advanced the last uploaded commit, even if it sets the same time.
struct ColdSource final: AlarmSource {
  explicit ColdSource(ColdStore& store): store(store) {}
  ColdStore& store;
  AlarmState sql{12, 20, false};
  bool owner = true, cut = true, lost = false, deletion = false;
  unsigned reads = 0, revision = 1, observed = 0;
  std::function<kj::Promise<void>()> onRead = [] { return kj::READY_NOW; };

  std::shared_ptr<NamespaceRevocations> sharedRevocations() const override { return store.revoked; }
  bool stillOwner(const Shard& scope, Term term) const override {
    return owner && scope == shard && term == acquired;
  }
  bool cutAnswered(const Object& object, Term term) const override {
    return cut && object == root.object && term == acquired;
  }
  void noteAuthorityLost(const Shard& scope, Term term, bool erased) override {
    expect(scope == shard && term == acquired, "revoked a different shard");
    lost = true;
    deletion = erased;
    owner = false;
  }
  kj::Promise<AlarmState> readAlarm(Object object, Term term) override {
    ++reads;
    expect(object == root.object && term == acquired, "opened wrong database");
    observed = revision;
    auto result = sql;
    co_await onRead();
    co_return result;
  }
};

struct ColdCase {
  ColdStore store;
  ColdSource source{store};
  ColdAlarms scanner{store, registration, shard, acquired};
  std::vector<ColdWake> scheduled;
  std::vector<ColdAlarms::Action> decisions;
  std::vector<uint64_t> fired;
  uint64_t now = 40;
  bool accept = true;
  unsigned offered = 0;

  ColdAlarms::Schedule scheduler() {
    return [this](const auto& ns, const auto& id, uint32_t index, uint64_t epoch,
        const auto& tenant, uint64_t at) {
      scheduled.push_back({{ns, id}, index, {WRITE_GENERATION, epoch}, tenant, at});
    };
  }

  kj::Promise<bool> attempt(ColdWake ticket = wake) {
    return scanner.fire(source, ticket, [this] { return now; },
        [this, ticket](const ColdWake& request, const AlarmState& sql, ColdAlarms::Action action) {
      ++offered;
      expect(request.object == ticket.object && request.shard == ticket.shard &&
          request.tenant == ticket.tenant && request.term == ticket.term &&
          request.dueUnixMs == ticket.dueUnixMs, "lost scheduled identity");
      if (!accept || source.revision != source.observed) return false;
      expect(sql.commit == source.sql.commit && sql.dueUnixMs == source.sql.dueUnixMs &&
          sql.unuploadedLocalCommits == source.sql.unuploadedLocalCommits, "changed SQL observation");
      decisions.push_back(action);
      if (action == ColdAlarms::Action::FIRE) fired.push_back(sql.dueUnixMs.value());
      return true;
    });
  }
};

template <typename Run>
void rejects(Run run, const char* why) {
  try { run(); } catch (const kj::Exception&) { return; }
  throw std::runtime_error(why);
}

void coldSchedule(kj::WaitScope& wait) {
  History h;
  h.current = first;
  bool selected = false;
  h.takeover = [&](TermRecord record) { selected = record == first; };
  // Rebuild from a locator without a client request or a warm database.
  auto recovery = h.restart();
  recovery.follow(termLocator(first)).wait(wait);
  expect(selected, "missed previous owner at restart");
  ColdStore bucket;
  auto older = AlarmHint{shard, root.object.objectId, {1, 1}, 7, 90};
  bucket.names.insert(key(older));
  markDue(bucket, shard, acquired, {root, {sibling, 1}}, registration.shards, [] { return true; }).wait(wait);
  h.current = second;
  h.winner = Start::OPEN;
  h.locators.insert(key(termLocator(second)));
  expect(recovery.replacement(termLocator(first)).wait(wait) == termLocator(second), "missing successor");

  ColdCase f;
  f.store.names = bucket.names;
  f.store.names.insert(key(AlarmHint{shard, sibling.objectId, {1, 1}, 9, 120}));
  f.store.names.insert(key(AlarmHint{shard, std::string(64, '0'), {1, 1}, 1, 0}));
  f.store.names.insert(alarmsPrefix(shard) + "unknown");
  const auto before = f.store.names;
  for (size_t i = 0; i < before.size(); ++i) {
    bool done = f.scanner.scan(f.source, f.scheduler()).wait(wait);
    expect(done == (i + 1 == before.size()) && f.store.requests.size() == i + 1, "ignored page budget");
    if (i < 3) expect(f.scheduled.empty(), "scheduled partial object");
  }
  expect(f.scheduled.size() == 2 && f.scheduled[0].object == root.object &&
      f.scheduled[0].dueUnixMs == 0 && f.scheduled[1].object == sibling &&
      f.scheduled[1].dueUnixMs == 120 && f.scheduled[1].term == acquired &&
      f.scheduled[1].tenant == "blue" && f.scheduled[1].shard == shard.number,
      "lost earliest wake, future timer or owner identity");
  expect(!f.source.reads && f.store.names == before, "opened or mutated on scan");
  expect(f.attempt(f.scheduled.front()).wait(wait) && f.fired == std::vector<uint64_t>{20},
      "did not dispatch cold SQL time");
  f.store.names.insert(key(AlarmHint{shard, sibling.objectId, acquired, 15, 15}));
  expect(f.scanner.scan(f.source, f.scheduler(), 12).wait(wait) && f.scheduled.size() == 4 &&
      f.scheduled.back().dueUnixMs == 15, "next pass missed late hint");
}

void scanInterruptions(kj::WaitScope& wait) {
  ColdCase f;
  f.store.names.insert(key(AlarmHint{shard, root.object.objectId, acquired, 1, 50}));
  f.store.names.insert(key(AlarmHint{shard, sibling.objectId, acquired, 1, 60}));
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.onList = [&] { return kj::mv(gate.promise); };
  {
    auto pending = f.scanner.scan(f.source, f.scheduler());
    expect(!pending.poll(wait), "scan did not wait for listing");
    rejects([&] { f.scanner.scan(f.source, f.scheduler()).wait(wait); }, "concurrent cursor use");
  }
  f.store.onList = [] { return kj::READY_NOW; };
  expect(!f.scanner.scan(f.source, f.scheduler()).wait(wait) && f.store.requests.back().empty(),
      "cancellation lost the first page");
  auto fail = [&](const auto& ns, const auto& id, auto index, auto epoch, const auto& tenant, auto due) {
    KJ_REQUIRE(id != root.object.objectId, "scheduler refused object");
    f.scheduler()(ns, id, index, epoch, tenant, due);
  };
  rejects([&] { f.scanner.scan(f.source, fail).wait(wait); }, "hid scheduler failure");
  expect(f.scheduled.size() == 1 && f.scheduled.front().object == sibling, "blocked later object");
  expect(f.scanner.scan(f.source, f.scheduler(), 2).wait(wait) && f.scheduled.size() == 3,
      "failed wake was never retried");
  f.store.onList = [&] {
    f.store.revoked->revokeTerm(shard, acquired);
    return kj::READY_NOW;
  };
  f.scanner.scan(f.source, f.scheduler(), 2).wait(wait);
  expect(f.scheduled.size() == 3, "adopted wake after revocation");
}

void coldBinding(kj::WaitScope& wait) {
  ColdCase f;
  for (unsigned i = 0; i < 6; ++i) {
    auto reg = registration;
    auto term = acquired;
    switch (i) {
      case 0: reg.kind = Registration::DATABASE; break;
      case 1: reg.namespaceId = std::string(64, 'b'); break;
      case 2: reg.tenantId.clear(); break;
      case 3: reg.shards = shard.number; break;
      case 4: ++term.generation; break;
      case 5: term.number = 0; break;
    }
    rejects([&] { ColdAlarms other(f.store, reg, shard, term); }, "accepted invalid OPEN");
  }
  for (unsigned i = 0; i < 7; ++i) {
    auto other = wake;
    switch (i) {
      case 0: ++other.shard; break;
      case 1: --other.term.number; break;
      case 2: ++other.term.generation; break;
      case 3: other.tenant = "red"; break;
      case 4: other.object.namespaceId = std::string(64, 'b'); break;
      case 5: other.object.objectId = std::string(64, '0'); break;
      case 6: other.dueUnixMs = f.now + 1; break;
    }
    expect(!f.attempt(other).wait(wait) && !f.source.reads, "opened for unrelated or early wake");
  }
  ColdStore other;
  ColdSource foreign(other);
  rejects([&] {
    f.scanner.fire(foreign, wake, [] { return 10; },
        [](auto&, auto&, auto) { return true; }).wait(wait);
  }, "mixed revocation registries");
  expect(!foreign.reads, "read through foreign source");
  f.store.revoked.reset();
  rejects([&] { f.attempt().wait(wait); }, "accepted missing revocation registry");
}

void coldSql(kj::WaitScope& wait) {
  ColdCase f;
  f.source.sql.dueUnixMs.reset();
  expect(f.attempt().wait(wait) && f.decisions.back() == ColdAlarms::Action::NOT_DUE,
      "fired cancelled SQL alarm");
  f.source.sql = {13, 60, true};
  expect(f.attempt().wait(wait) && f.decisions.back() == ColdAlarms::Action::NOT_DUE,
      "stale hint beat a future SQL time");
  f.now = 60;
  f.accept = false;
  expect(!f.attempt().wait(wait) && f.offered == 3 && f.fired.empty(), "decline consumed wake");
  f.accept = true;
  f.store.onLatest = [&] {
    ++f.source.revision;
    return kj::READY_NOW;
  };
  expect(!f.attempt().wait(wait) && f.offered == 4 && f.fired.empty(), "stale local SQL dispatch");
  f.store.onLatest = [] { return kj::READY_NOW; };
  expect(f.attempt().wait(wait) && f.fired == std::vector<uint64_t>{60} && f.source.reads == 5,
      "did not reread at the due boundary");
  f.source.sql = {14, 0, false};
  expect(f.attempt().wait(wait) && f.fired.size() == 2 && !f.fired.back(), "zero SQL due treated as unset");
  f.source.sql = {15, 55, false};
  f.store.onLatest = [&] { f.now = 50; return kj::READY_NOW; };
  expect(f.attempt().wait(wait) && f.decisions.back() == ColdAlarms::Action::NOT_DUE,
      "clock rollback during authority check");
}

void coldRaces(kj::WaitScope& wait) {
  for (bool duringRead: {false, true}) {
    for (unsigned i = 0; i < 5; ++i) {
      ColdCase f;
      auto gate = kj::newPromiseAndFulfiller<void>();
      (duringRead ? f.source.onRead : f.store.onLatest) = [&] { return kj::mv(gate.promise); };
      auto attempt = f.attempt();
      expect(!attempt.poll(wait), "skipped wake barrier");
      switch (i) {
        case 0: f.source.owner = false; break;
        case 1: f.source.cut = false; break;
        case 2: f.store.revoked->revokeTerm(shard, acquired); break;
        case 3: f.store.revoked->revokeNamespaceDeleted(shard.namespaceId); break;
        case 4: f.store.deleted = true; break;
      }
      gate.fulfiller->fulfill();
      expect(!attempt.wait(wait) && !f.offered, "offered obsolete alarm");
      expect(f.store.probes == (duringRead ? 0 : 1), "probed after revocation");
    }
  }
  for (bool deletion: {false, true}) {
    ColdCase f;
    f.store.onLatest = [&] {
      f.store.winner = false;
      f.store.deleted = deletion;
      return kj::READY_NOW;
    };
    expect(!f.attempt().wait(wait) && !f.offered && f.source.lost && f.source.deletion == deletion,
        "missing shared authority loss");
    expect(!f.attempt().wait(wait) && f.source.reads == 1, "reopened a revoked database");
  }
  for (bool duringRead: {false, true}) {
    ColdCase f;
    auto& hook = duringRead ? f.source.onRead : f.store.onLatest;
    hook = []() -> kj::Promise<void> { KJ_FAIL_REQUIRE("unavailable"); };
    rejects([&] { f.attempt().wait(wait); }, "converted failed read into cancellation");
    expect(!f.offered && !f.source.lost, "destroyed retry after failure");
    hook = [] { return kj::READY_NOW; };
    expect(f.attempt().wait(wait) && f.fired.size() == 1, "retry after failed read");
  }
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  coldRestart(wait);
  evidence(wait);
  afterSweep(wait);
  coldSchedule(wait);
  scanInterruptions(wait);
  coldBinding(wait);
  coldSql(wait);
  coldRaces(wait);
} catch (const kj::Exception& error) {
  std::fprintf(stderr, "%s\n", error.getDescription().cStr());
  return 1;
} catch (const std::exception& error) {
  std::fprintf(stderr, "%s\n", error.what());
  return 1;
}
