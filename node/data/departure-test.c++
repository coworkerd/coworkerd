#include "departure.h"
#include "departure-store.h"
#include "state/fresh-bucket.h"
#include "support.h"
#include "locator-recovery.h"

#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <sys/file.h>
#include <fstream>
#include <stdexcept>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

void expect(bool value, const char* reason) {
  if (!value) throw std::runtime_error(reason);
}

template <class Action>
void reject(Action action) {
  try { action(); } catch (const kj::Exception&) { return; }
  throw std::runtime_error("unsafe departure");
}

const TermRecord old{{std::string(64, 'a'), 2}, 7, {"holder", 1}, "original", "first",
    "restart", 1, {}, 0, {}, 0};

// Substitute for leaving's two permanent callers. In either case a plan
// made before the admission fence cannot be the list used to retire.
void leaving(kj::WaitScope& wait, bool resuming) {
  auto change = kj::newPromiseAndFulfiller<void>();
  bool closed = resuming, stopped = false, opened = false, retired = false;
  unsigned pages = 0;
  std::vector<uint64_t> released;
  auto next = old;
  ++next.number;
  next.nonce = "next";
  DepartureTerms terms{
    [&] {
      expect(closed, "partner admission open");
      stopped = true;
    },
    [&]() -> kj::Promise<void> {
      expect(stopped, "acquisitions not fenced");
      co_await kj::mv(change.promise);
      opened = true;
    },
    [&](std::optional<OwnedPosition> cursor) -> kj::Promise<OwnedPage> {
      ++pages;
      expect(opened, "used initial list");
      if (!cursor) return OwnedPage{{old}, true};
      expect(cursor->shard == old.shard && cursor->number == old.number, "wrong cursor");
      return OwnedPage{{next}, false};
    },
    [](auto) -> kj::Promise<OwnedPage> { return OwnedPage{{}, false}; },
    [&] { return stopped; }
  };
  auto resolve = [&](TermRecord t) -> kj::Promise<bool> {
    expect(opened && closed && stopped && !retired, "unsafe release");
    if (t.number == next.number) released.push_back(t.number);
    return true;  // old was drained during the change
  };
  auto permanent = [&]() -> kj::Promise<void> {
    closed = true;
    co_await terms.visit(old.owner.nodeId, resolve, resolve);
    retired = true;
  };
  auto leave = [&]() -> kj::Promise<void> {
    expect(!closed, "unexpected retry");
    co_await permanent();
  };
  auto pending = resuming ? permanent() : leave();
  expect(!pending.poll(wait) && stopped && !pages && !retired, "retired before change settled");
  change.fulfiller->fulfill();
  pending.wait(wait);
  expect(retired && pages == 2 && released == std::vector<uint64_t>{8}, "missed new sole holder");
}

void incomplete(kj::WaitScope& wait) {
  auto other = old;
  other.owner.nodeId = "another";
  for (auto batch: {OwnedPage{{old, old}, false}, OwnedPage{{other}, false}, OwnedPage{{}, true},
                     OwnedPage{{old}, false}}) {
    DepartureTerms terms{[] {}, [] { return kj::Promise<void>(kj::READY_NOW); },
        [&](auto) -> kj::Promise<OwnedPage> { return batch; },
        [](auto) -> kj::Promise<OwnedPage> { return OwnedPage{{}, false}; }, [] { return true; }};
    auto resolve = [&](TermRecord) -> kj::Promise<bool> {
      return batch.terms.size() != 1 || batch.terms.front().owner.nodeId != old.owner.nodeId;
    };
    reject([&] { terms.visit(old.owner.nodeId, resolve, resolve).wait(wait); });
  }
}

struct Directory final: state::NodeDirectory {
  state::NodeRegistration original{old.owner.nodeId, old.instance, old.owner.nodeEpoch};
  state::NodeRegistration current{old.owner.nodeId, "return", 2};
  state::NodeRegistration published = current;
  std::optional<std::string> bound = old.owner.nodeId;
  bool keepOriginal = true, gone = false, live = true, expire = false;

  std::optional<std::string> boundNodeId() const override { return bound; }
  bool recorded(const state::NodeRegistration& value) const override {
    return value == current || (keepOriginal && value == original);
  }
  kj::Promise<std::optional<state::NodeRegistration>> newest(std::string) override {
    return std::optional{published};
  }
  kj::Promise<bool> retired(std::string) override {
    if (expire) live = false;
    return gone;
  }
  kj::Promise<bool> bindAndFlush(state::NodeRegistration) override { return false; }
  bool activateIfCurrent(const state::NodeRegistration&) override { return false; }
};

struct Store {
  TermRecord highest = old, recorded = old;
  std::optional<Start> started = Start::OPEN;
  std::optional<Release> released;
  bool exists = true;
  std::function<kj::Promise<void>()> beforeRelease;
  kj::Promise<bool> active(Shard) { return exists; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) { return std::optional{highest}; }
  kj::Promise<std::optional<TermRecord>> previous(Shard shard, uint64_t before) {
    expect(shard == old.shard && before == old.number + 1, "read another predecessor");
    return std::optional{recorded};
  }
  kj::Promise<std::optional<Start>> start(Shard shard, uint64_t number) {
    expect(shard == old.shard && number == old.number, "read another start");
    return started;
  }
  kj::Promise<std::optional<Release>> release(Shard shard, uint64_t number) {
    expect(shard == old.shard && number == old.number, "read another release");
    if (beforeRelease) co_await beforeRelease();
    co_return released;
  }
};

void protectedReturn(kj::WaitScope& wait, VoluntaryDepartureController& admission) {
  Directory dir;
  Store store;
  store.highest.partners = {"other"};
  store.highest.confirmations = 1;
  std::vector<Member> members{old.owner, {"other", 3}};
  unsigned attempts = 0, proposals = 0;
  bool permitted = false;
  LocatorRecovery<Store> peer(store, {
    [&](const Member& owner) { return ownerLost(members, owner); },
    [&](TermRecord) -> kj::Promise<void> { ++attempts; return kj::READY_NOW; },
    {}});
  auto discover = [&] { peer.follow(termLocator(old)).wait(wait); };
  discover();
  auto next = old;
  ++next.number;
  next.owner = {dir.current.nodeId, dir.current.epoch};
  next.instance = dir.current.instance;
  next.nonce = "reopen";
  members.front() = next.owner;
  expect(!includesOwner(members, old.owner), "returned epoch authorized old writes");
  ProtectedReturn<Store> holder{dir, dir.current, store, [&] { return dir.live; }, admission};
  auto opening = kj::newPromiseAndFulfiller<void>();
  auto start = [&](TermRecord proposal) -> kj::Promise<void> {
    ++proposals;
    expect(permitted, "invalid proposal reached acquisition");
    expect(proposal.number == 8 && proposal.owner.nodeEpoch == 2, "reused old term");
    co_await opening.promise;
  };
  auto blocked = [&] { reject([&] { holder.propose(next, start).wait(wait); }); };
  dir.gone = true;
  blocked();
  dir.gone = false;
  dir.keepOriginal = false;
  blocked();
  dir.keepOriginal = true;
  dir.bound = "copy";
  blocked();
  dir.bound = old.owner.nodeId;
  ++dir.published.epoch;
  blocked();
  --dir.published.epoch;
  dir.expire = true;
  blocked();
  dir.expire = false;
  dir.live = true;
  store.released = Release{old.shard, old.number, old.owner};
  blocked();
  store.released.reset();
  store.highest.owner.nodeId = "winner";
  dir.original.nodeId = "winner";
  blocked();
  dir.original.nodeId = old.owner.nodeId;
  store.highest.owner = old.owner;
  store.exists = false;
  blocked();
  store.exists = true;
  --next.number;
  blocked();
  ++next.number;
  --next.owner.nodeEpoch;
  blocked();
  ++next.owner.nodeEpoch;
  expect(!proposals, "invalid proposal reached acquisition");
  permitted = true;
  auto pending = holder.propose(next, start);
  expect(!pending.poll(wait) && proposals == 1, "return required its own release");
  discover();
  expect(!attempts, "peer took over during protected return");
  opening.fulfiller->fulfill();
  pending.wait(wait);
  members.erase(members.begin());
  discover();
  expect(attempts == 1, "missed actual owner loss");
}

void retained(kj::WaitScope& wait) {
  bool excluded = false, confirmed = false;
  unsigned owned = 0, scans = 0, drains = 0;
  auto upload = kj::newPromiseAndFulfiller<void>();
  DepartureTerms terms{[] {}, []() -> kj::Promise<void> { return kj::READY_NOW; },
    [&](auto cursor) -> kj::Promise<OwnedPage> {
      expect(!cursor, "owned cursor leaked");
      ++owned;
      return OwnedPage{{}, false};  // A different node won before restart.
    },
    [&](auto cursor) -> kj::Promise<OwnedPage> {
      ++scans;
      expect(owned && !cursor, "missing restart scan");
      return OwnedPage{{old}, false};
    },
    [&] { return excluded; }};
  auto resume = [&] {
    return terms.visit(old.owner.nodeId,
        [](TermRecord) -> kj::Promise<bool> { throw std::runtime_error("released another owner"); },
        [&](TermRecord t) -> kj::Promise<bool> {
          expect(t.number == old.number && t.shard == old.shard, "wrong retained log");
          if (++drains == 1) co_await upload.promise;
          co_return confirmed;
        });
  };
  reject([&] { resume().wait(wait); });
  expect(!owned && !scans, "enumerated before durable exclusion");
  excluded = true;
  auto pending = resume();
  expect(!pending.poll(wait) && scans == 1 && drains == 1, "empty ownership discharged a retained log");
  excluded = false;
  confirmed = true;
  upload.fulfiller->fulfill();
  reject([&] { pending.wait(wait); });
  excluded = true;
  confirmed = false;
  reject([&] { resume().wait(wait); });
  confirmed = true;
  resume().wait(wait);
  expect(owned == 3 && scans == 3 && drains == 3, "retry lost retained work");
}

void wrongProof(kj::WaitScope& wait) {
  Database root{{old.shard.namespaceId, std::string(64, '2')}, 0};
  Term term{WRITE_GENERATION, old.number};
  OwnerEvidence response{root, term};
  response.published = 2;
  Handover handover{4,
    [&](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
      return std::optional{Handover::Page{1, {{root, term, 2}}}};
    },
    [&](Database, Term) -> kj::Promise<OwnerEvidence> { return response; },
    {}};
  handover.verify(old).wait(wait);
  ++response.database.number;
  reject([&] { handover.verify(old).wait(wait); });
  response.database = root;
  ++response.term.generation;
  reject([&] { handover.verify(old).wait(wait); });
}

void returning(kj::WaitScope& wait) {
  Directory dir;
  Store store;
  unsigned scans = 0;
  Handover empty{4, [&](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
    ++scans;
    return std::optional{Handover::Page{0, {}}};
  }, {}, {}};
  SoleHolder guard(dir, dir.current, store, [&] { return dir.live; }, std::move(empty));
  using Op = SoleHolder<Store>::Operation;
  unsigned sent = 0;
  auto send = [&](TermRecord term) -> kj::Promise<void> {
    ++sent;
    expect(term.number == old.number && term.nonce == old.nonce, "wrote under successor");
    return kj::READY_NOW;
  };
  auto blocked = [&](Op op) {
    auto prior = sent;
    reject([&] { guard.dispatch(old, op, send).wait(wait); });
    expect(sent == prior, "sent before verifying identity");
  };
  reject([&] { guard.uploadAll(old, {}).wait(wait); });
  blocked(Op::RELEASE);
  auto upload = kj::newPromiseAndFulfiller<void>();
  scans = 0;
  auto pending = guard.uploadAll(old, [&](TermRecord t) -> kj::Promise<void> {
    co_await send(std::move(t));
    co_await kj::mv(upload.promise);
  });
  expect(!pending.poll(wait) && sent == 1 && !scans, "checked before uploads settled");
  store.highest.number += 2;
  store.highest.owner.nodeId = "successor";
  upload.fulfiller->fulfill();
  pending.wait(wait);
  expect(scans == 1, "skipped verification with a racing successor");
  for (auto op: {Op::UPLOAD, Op::RELEASE}) {
    dir.bound = "other";
    blocked(op);
    dir.bound = old.owner.nodeId;
    dir.keepOriginal = false;
    blocked(op);
    dir.keepOriginal = true;
    dir.gone = true;
    blocked(op);
    dir.gone = false;
    dir.expire = true;
    blocked(op);
    dir.expire = false;
    dir.live = true;
    ++dir.published.epoch;
    blocked(op);
    --dir.published.epoch;
    store.exists = false;
    blocked(op);
    store.exists = true;
    store.recorded.nonce = "other";
    blocked(op);
    store.recorded = old;
    store.recorded.partners.push_back("peer");
    blocked(op);
    store.recorded = old;
    store.started.reset();
    blocked(op);
    store.started = Start::VOID;
    blocked(op);
    store.started = Start::OPEN;
    store.released = Release{old.shard, old.number, old.owner};
    blocked(op);
    store.released.reset();
  }
  guard.dispatch(old, Op::RELEASE, send).wait(wait);
  expect(sent == 2, "missing old release");
}
// Crash with both records still local. Reopen the original holder's
// directory each time, including after the facet has been settled.
void handover(kj::WaitScope& wait) {
  auto path = (std::filesystem::temp_directory_path() / "data-return-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(path.data()));
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(path, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto reopen = [&] {
    return fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(path.c_str()), kj::WriteMode::MODIFY);
  };
  Database root{{old.shard.namespaceId, std::string(64, '2')}, 0};
  Database facet{root.object, 3};
  Term term{WRITE_GENERATION, old.number};
  {
    auto disk = reopen();
    RecoveryJournal(*disk, root, term).expose(2);
    RecoveryJournal(*disk, facet, term).expose(1);
  }
  using Page = Handover::Page;
  using Op = SoleHolder<Store>::Operation;
  Store store;
  auto successor = old;
  ++successor.number;
  successor.owner.nodeId = "next";
  Directory dir;
  unsigned sent = 0, probes = 0;
  bool missing = false, stalled = false, marked = false, expire = false;
  bool changed = false, overrun = false, recreated = false, deletedAgain = false;
  Database replacement{root.object, 4};
  Handover::Stream first{facet, term, 1};
  Handover::Stream last{root, term, 2};
  auto attempt = [&](bool releasing) {
    store.highest = releasing ? successor : old;
    auto disk = reopen();
    Handover checks{4,
      [&](TermRecord claim, size_t offset) -> kj::Promise<std::optional<Page>> {
        expect(claim.nonce == old.nonce && (offset == 0 || offset == (recreated ? 2u : 1u)),
            "wrong frozen index");
        if (missing) return std::optional<Page>{};
        size_t total = recreated ? 3 : 2;
        if (offset) {
          if (stalled) return std::optional{Page{total, {}}};
          return std::optional{Page{total + changed, {last}}};
        }
        if (overrun) return std::optional{Page{1, {first, last}}};
        Page result{total, {}};
        if (recreated) result.streams.push_back({replacement, term, 1});
        result.streams.push_back(first);
        return std::optional{std::move(result)};
      },
      [&](Database db, Term t) -> kj::Promise<OwnerEvidence> {
        return RecoveryJournal(*disk, db, t).read();
      },
      [&](std::string name) -> kj::Promise<bool> {
        if (recreated && name == key(FacetKey{replacement, true})) return deletedAgain;
        ++probes;
        expect(name == key(FacetKey{facet, true}), "wrong permanent mark");
        if (expire) dir.live = false;
        return marked;
      }};
    SoleHolder guard(dir, dir.current, store, [&] { return dir.live; }, std::move(checks));
    if (releasing) {
      guard.dispatch(old, Op::RELEASE, [&](TermRecord) -> kj::Promise<void> {
        ++sent;
        return kj::READY_NOW;
      }).wait(wait);
    } else {
      guard.uploadAll(old, [](TermRecord) -> kj::Promise<void> { return kj::READY_NOW; }).wait(wait);
    }
  };
  auto release = [&] { attempt(true); };
  auto beforeReopen = [&] { attempt(false); };
  reject(release);
  marked = true;
  reject(release);
  expect(probes == 0, "consulted the mark instead of durable settlement");
  RecoveryJournal(*reopen(), facet, term).settle(1, DeletionBasis::FACET);
  marked = false;
  reject(release);
  expect(probes == 1, "did not recheck the mark");
  marked = true;
  reject(release);  // The facet can finish. The root still owes two commits.
  reject(beforeReopen);
  reject([&] {
    RecoveryJournal(*reopen(), root, term).published({root, {File::SMALL_LOG, 2, 2, term}});
  });
  RecoveryJournal(*reopen(), root, term).published({root, {File::SMALL_LOG, 1, 1, term}});
  reject(release);
  reject(beforeReopen);
  RecoveryJournal(*reopen(), root, term).published({root, {File::SMALL_LOG, 2, 2, term}});
  beforeReopen();
  marked = false;
  reject(beforeReopen);
  reject(release);  // The root's upload cannot prove the facet's mark.
  marked = true;
  ++first.database.number;
  reject(release);  // The old name now belongs to another number.
  --first.database.number;
  missing = true;
  reject(release);
  missing = false;
  stalled = true;
  reject(release);
  stalled = false;
  changed = true;
  reject(release);
  changed = false;
  overrun = true;
  auto prior = probes;
  reject(release);
  expect(probes == prior, "consulted the bucket beyond the frozen count");
  overrun = false;
  last = first;  // Repeating the settled facet cannot cover a missing root.
  reject(release);
  last = {root, term, 2};
  ++first.through;
  reject(release);
  --first.through;
  ++last.term.number;
  RecoveryJournal(*reopen(), root, last.term).published({root, {File::SMALL_LOG, 1, 2, last.term}});
  reject(release);
  --last.term.number;
  last.database.object.objectId.back() = '1';
  reject(release);  // Same shard, no evidence for the other root.
  last.database = root;
  last.database.object.objectId[15] = '1';
  RecoveryJournal(*reopen(), last.database, term).published({last.database, {File::SMALL_LOG, 1, 2, term}});
  reject(release);
  last.database = root;
  recreated = true;
  RecoveryJournal(*reopen(), replacement, term).expose(1);
  reject(beforeReopen);
  reject(release);
  RecoveryJournal(*reopen(), replacement, term).published({replacement, {File::SMALL_LOG, 1, 1, term}});
  beforeReopen();
  deletedAgain = true;
  reject(release);  // Publication cannot settle a subsequently deleted number.
  RecoveryJournal(*reopen(), replacement, term).settle(1, DeletionBasis::FACET);
  expire = true;
  reject(beforeReopen);
  dir.live = true;
  reject(release);
  expect(!sent, "early release");
  expire = false;
  dir.live = true;
  beforeReopen();
  release();
  expect(sent == 1, "missing release after independent proofs");
}

struct Released final: VoluntaryDepartureIO {
  std::set<std::string> uploaded, reclaimed;
  std::set<Shard, ShardLess> released;
  kj::Promise<void> uploadLiveRecord(std::string id) override {
    expect(uploaded.insert(id).second, "repeat live upload");
    return kj::READY_NOW;
  }
  kj::Promise<void> reclaimDeletedDatabase(std::string id) override {
    expect(reclaimed.insert(id).second, "repeat reclamation");
    return kj::READY_NOW;
  }
  kj::Promise<void> releaseOwnedShard(Shard shard) override {
    expect(released.insert(shard).second, "repeat owner release");
    return kj::READY_NOW;
  }
};

struct LostRetirement final: RetirementStore, EpochPublisher {
  VoluntaryDepartureStore* local = nullptr;
  unsigned sent = 0;
  bool fenceHeld(const state::NodeRegistration&) const override { return true; }
  kj::Promise<bool> publishIfFenced(const state::NodeRegistration&) override {
    throw std::runtime_error("new epoch after retirement dispatch");
  }
  kj::Promise<bool> retired(std::string) override { return false; }
  kj::Promise<Retirement> createOnce(const WriteToken&, Retirement request) override {
    auto state = co_await local->load(request.nodeId);
    expect(state && state->retirementDispatched && state->readyForRetirement(), "early retirement request");
    ++sent;
    KJ_FAIL_REQUIRE("lost retirement reply");
  }
  kj::Promise<void> removeMembership(const WriteToken&, std::string) override {
    throw std::runtime_error("unconfirmed membership cleanup");
  }
  kj::Promise<void> removeDurableUsage(const WriteToken&, std::string) override {
    throw std::runtime_error("unconfirmed usage cleanup");
  }
};

void persistedDeparture(kj::WaitScope& wait) {
  auto path = (std::filesystem::temp_directory_path() / "data-depart-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(path.data()));
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(path, ignored); });
  auto save = [&](const char* name, const std::string& value) {
    std::ofstream output(std::filesystem::path(path) / name, std::ios::binary | std::ios::trunc);
    output.exceptions(std::ios::failbit | std::ios::badbit);
    output << value;
    output.close();
  };
  const auto& id = old.owner.nodeId;
  state::Bucket expected{state::integration::FORMAT, std::string(32, 'a')};
  bool owns = true;
  auto openDirectory = [&] { return KJ_SYSCALL_FD(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)); };
  auto open = [&] { return makeDepartureStore(openDirectory(), expected, id, [&] { return owns; }); };
  reject([&] { open(); });
  save("cluster-id", std::string(32, 'b'));
  reject([&] { open(); });
  save("cluster-id", expected.clusterId);
  {
    auto registration = openDirectory();
    KJ_SYSCALL(::flock(registration, LOCK_EX | LOCK_NB));
    auto duplicate = [&] { return KJ_SYSCALL_FD(::fcntl(registration, F_DUPFD_CLOEXEC, 0)); };
    {
      auto disk = makeDepartureStore(duplicate(), expected, id, [&] { return owns; });
      VoluntaryDepartureController controller(id, *disk);
      controller.recover().wait(wait);
      expect(controller.mayOpenOrOwnShard(), "registration and departure did not share the directory");
    }
    reject([&] { open(); });
    reject([&] { makeDepartureStore(duplicate(), expected, id, [] { return false; }); });
  }
  const std::string record("a\n\0b", 4);
  const Shard other{std::string(64, 'b'), 3};
  VoluntaryDepartureState original{true, true, true, {"write"}, {record, "root"}, {"deleted"},
      {other, old.shard}, false};
  Retirement request{id, "permanent", "operator", 10};
  LostRetirement retirement;
  {
    auto disk = open();
    reject([&] { open(); });
    expect(!disk->load(id).wait(wait), "stale departure");
    reject([&] { disk->load("other").wait(wait); });
    reject([&] { disk->update("other", [](auto&) {}).wait(wait); });
    VoluntaryDepartureController controller(id, *disk);
    Directory directory;
    Store terms;
    auto leased = [&] { return directory.live; };
    ProtectedReturn<Store> holder{directory, directory.current, terms, leased, controller};
    auto proposal = old;
    ++proposal.number;
    proposal.owner.nodeEpoch = directory.current.epoch;
    proposal.instance = directory.current.instance;
    proposal.nonce = "next";
    unsigned proposals = 0, lookups = 0;
    auto acquire = [&](TermRecord) -> kj::Promise<void> {
      ++proposals;
      co_return;
    };
    auto release = kj::newPromiseAndFulfiller<void>();
    terms.beforeRelease = [&]() -> kj::Promise<void> {
      ++lookups;
      return kj::mv(release.promise);
    };
    reject([&] { holder.propose(proposal, acquire).wait(wait); });
    expect(!lookups && !proposals, "unrecovered store reached the term lookup");
    controller.recover().wait(wait);
    expect(controller.mayConfirmLocalWrite(), "unrelated departure closed local writes");
    protectedReturn(wait, controller);

    // Pause at the last bucket read. Neither the live lease nor the
    // recorded directory changes while departure closes new ownership.
    auto pending = holder.propose(proposal, acquire);
    expect(!pending.poll(wait) && lookups == 1, "did not reach the previous release");
    controller.beginDeparture({"write"}, {record, "root"}, {"deleted"}, {other, old.shard}).wait(wait);
    expect(disk->load(id).wait(wait) == original, "incomplete departure");
    terms.beforeRelease = {};
    release.fulfiller->fulfill();
    reject([&] { pending.wait(wait); });
    reject([&] { holder.propose(proposal, acquire).wait(wait); });
    expect(directory.live && !proposals, "departure reopened ownership");

    unsigned uploads = 0;
    SoleHolder<Store> draining(directory, directory.current, terms, leased, {});
    draining.dispatch(old, SoleHolder<Store>::Operation::UPLOAD, [&](TermRecord prior) -> kj::Promise<void> {
      expect(prior == old, "drained a different term");
      ++uploads;
      co_return;
    }).wait(wait);
    expect(uploads == 1, "departure blocked the previous term upload");
    for (auto flag: {&VoluntaryDepartureState::departureIntentPersisted,
             &VoluntaryDepartureState::partnerAppendsClosed, &VoluntaryDepartureState::ownerAdmissionClosed}) {
      reject([&] { disk->update(id, [flag](auto& s) { s.*flag = false; }).wait(wait); });
    }
    reject([&] { disk->update(id, [](auto& s) { s.retirementDispatched = true; }).wait(wait); });
    reject([&] { disk->update(id, [&](auto& s) { s.pendingLiveUploads.clear(); owns = false; }).wait(wait); });
    owns = true;
    reject([&] { disk->load(id).wait(wait); });
  }
  auto file = std::filesystem::path(path) / "node-departure";
  // Withdraw ownership as soon as the replacement is visible. No success
  // may escape, but the next process must see the extra obligation.
  {
    auto prior = readFile(file);
    auto disk = makeDepartureStore(openDirectory(), expected, id, [&] { return readFile(file) == prior; });
    reject([&] { disk->update(id, [](auto& state) { state.pendingLiveUploads.insert("uncertain"); }).wait(wait); });
    original.pendingLiveUploads.insert("uncertain");
  }
  Released applied;
  {
    auto disk = open();
    retirement.local = disk.get();
    VoluntaryDepartureController controller(id, *disk);
    controller.recover().wait(wait);
    expect(controller.state() == original && !controller.mayConfirmLocalWrite() &&
        !controller.mayOpenOrOwnShard() && !controller.mayAcceptPartnerAppend(), "reopened departure");
    reject([&] { controller.retire(retirement, request).wait(wait); });
    controller.settleAdmittedAppend({"write", SettledAppend::Outcome::FLUSHED_LIVE_RECORD, "late"}).wait(wait);
    controller.uploadPendingLiveRecord(applied, record).wait(wait);
    controller.recordRetainedDeletedDatabase("swept").wait(wait);
  }
  {
    auto disk = open();
    retirement.local = disk.get();
    VoluntaryDepartureController controller(id, *disk);
    controller.recover().wait(wait);
    expect(!controller.state().pendingLiveUploads.contains(record) &&
        controller.state().unsettledAdmittedAppends.empty(), "settled work restored");
    controller.drain(applied).wait(wait);
    expect(applied.uploaded == std::set<std::string>{record, "root", "late", "uncertain"} &&
        applied.reclaimed == std::set<std::string>{"deleted", "swept"} &&
        applied.released == original.liveOwnedShards && !retirement.sent, "lost departure work");
    reject([&] { controller.retire(retirement, request).wait(wait); });
    expect(retirement.sent == 1, "retirement never dispatched");
  }
  {
    auto disk = open();
    Directory directory;
    NodeRegistrationGate gate(id, "return", retirement, directory, *disk);
    expect(!gate.registerAndActivateEpoch(3, retirement).wait(wait) && gate.stoppedForGood(),
        "retirement did not stop registration");
    reject([&] { disk->update(id, [](auto& s) { s.retirementDispatched = false; }).wait(wait); });
    reject([&] { disk->update(id, [](auto& s) { s.pendingLiveUploads.insert("late"); }).wait(wait); });
  }
  auto valid = readFile(file);
  reject([&] { makeDepartureStore(openDirectory(), expected, "other", [] { return true; })->load("other").wait(wait); });
  auto otherBucket = expected;
  otherBucket.clusterId[0] = 'b';
  save("cluster-id", otherBucket.clusterId);
  reject([&] { makeDepartureStore(openDirectory(), otherBucket, id, [] { return true; })->load(id).wait(wait); });
  save("cluster-id", expected.clusterId);
  // Check the wire-independent private format even for a valid digest.
  auto header = "COWDEP01\n" + expected.clusterId + "\n" + id + "\n";
  auto expectedBody = header + "15\n0\n0\n0\n0\n";
  expect(valid == expectedBody + sha256Hex(expectedBody), "unexpected dispatch record");
  for (auto fields: {"31\n0\n0\n0\n0\n", "15\n00\n0\n0\n0\n", "8\n0\n0\n0\n0\n",
           "7\n1\n99\nabc", "7\n2\n1\na1\na0\n0\n0\n", "7\n0\n0\n0\n0\n0\n"}) {
    auto body = header + fields;
    save("node-departure", body + sha256Hex(body));
    reject([&] { open()->load(id).wait(wait); });
  }
  auto changed = valid;
  changed.back() ^= 1;
  save("node-departure", changed);
  reject([&] { open()->load(id).wait(wait); });
  save("node-departure", valid.substr(0, valid.size() - 1));
  reject([&] { open()->load(id).wait(wait); });
  save("node-departure", valid);
  auto disk = open();
  expect(disk->load(id).wait(wait)->retirementDispatched, "lost dispatch");
  std::filesystem::remove(file);
  reject([&] { disk->load(id).wait(wait); });
  std::filesystem::create_symlink("unreadable", file);
  disk.reset();
  reject([&] { open()->load(id).wait(wait); });
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  leaving(wait, false);
  leaving(wait, true);
  incomplete(wait);
  wrongProof(wait);
  retained(wait);
  returning(wait);
  handover(wait);
  persistedDeparture(wait);
  return 0;
} catch (const kj::Exception& error) {
  KJ_LOG(ERROR, error);
  return 1;
} catch (const std::exception& error) {
  KJ_LOG(ERROR, error.what());
  return 1;
}
