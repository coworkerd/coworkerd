#include "owner-recovery.h"
#include "owner-files.h"
#include "owner-handover.h"
#include "owner-receipt.h"
#include "test-owner-recovery.h"
#include "owner-log.h"

#include "bucket-history.h"

#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <variant>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

// As a file worker that has just started.
OwnerIndexReply runIndex(const std::filesystem::path& stack, const OwnerIndexJob& job) {
  OwnerReceiptNames names;
  return OwnerIndexReply::run(stack, job, names);
}

const Database facet{{std::string(64, 'a'), std::string(64, 'b')}, 3};
const Database root{facet.object, 0};
const Term term{7};

void expect(bool value, const char* reason) {
  if (!value) throw std::runtime_error(reason);
}

void readJournalFixtures() {
  // Literal format 2 bytes keep this check independent of the current writer
  // and of the enum's numeric values. The six lines include the file name.
  auto check = [](const char* suffix, const char* fields, OwnerEvidence expected) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    auto name = kj::str("do-", facet.object.namespaceId.c_str(), "-objects-",
        facet.object.objectId.c_str(), suffix);
    auto path = kj::Path::parse(name);
    auto bytes = kj::str(name, "\n", fields);
    dir->openFile(path, kj::WriteMode::CREATE)->writeAll(bytes.asBytes());
    auto actual = RecoveryJournal(*dir, expected.database, term).read();
    expect(actual == expected, "changed interpretation of a format 2 owner journal");
    expect(dir->openFile(path)->readAllText() == bytes, "reading rewrote a format 2 owner journal");
  };
  check("-00000000-00000007.recovery", "1\n9\n7\n0\n0\n",
      {root, term, true, 9, 7, 0, DeletionBasis::NONE});
  check("-00000003-00000007.recovery", "1\n9\n7\n9\n1\n",
      {facet, term, true, 9, 7, 9, DeletionBasis::FACET});
  check("-00000000-00000007.recovery", "0\n0\n7\n7\n2\n",
      {root, term, false, 0, 7, 7, DeletionBasis::NAMESPACE});
  check("-00000000-00000007.recovery", "1\n9\n7\n9\n3\n",
      {root, term, true, 9, 7, 9, DeletionBasis::REGISTRATION_GONE});
}

template <class Action>
void reject(Action action, unsigned line = __builtin_LINE()) {
  try { action(); } catch (const kj::Exception&) { return; }
  throw std::runtime_error("accepted uncertain recovery at line " + std::to_string(line));
}

using Stream = DeletedStream;
using Namespace = NamespaceDeletion;
using Proof = DeletionProof;
using Recovery = DeletionRecovery;
using Settlement = OwnerSettlement<Recovery, Stream, Proof, Namespace>;

struct Reader final: state::NamespaceReader {
  bool marked = false, missing = false, unavailable = false;
  unsigned reads = 0, probes = 0;
  state::NamespaceRegistration record{facet.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 64, 1};
  kj::Promise<bool> deleted(std::string id) override {
    expect(id == facet.object.namespaceId, "wrong mark");
    ++probes;
    return marked;
  }
  kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
    expect(id == facet.object.namespaceId, "wrong exact registration");
    ++reads;
    if (unavailable) return KJ_EXCEPTION(DISCONNECTED, "unknown registration");
    if (missing) return std::optional<state::NamespaceRegistration>{};
    return std::optional{record};
  }
};

struct Fixture {
  Reader reader;
  RecoveryJournal journal;
  Database db;
  bool stopped = false, deleted = false, lose = false, drop = false, failStop = false;
  unsigned saves = 0, facets = 0;
  std::optional<OwnerEvidence> redirected;
  std::function<kj::Promise<void>()> reply = [] { return kj::READY_NOW; };
  std::function<kj::Promise<void>()> lookup = [] { return kj::READY_NOW; };
  Fixture(const kj::Directory& dir, Database db): journal(dir, db, term), db(db) {}
  Settlement bind(RecordBorrows& borrows) {
    return {db, term, reader, borrows, {
      [&]() -> kj::Promise<void> {
        if (failStop) return KJ_EXCEPTION(DISCONNECTED, "stop incomplete");
        stopped = true;
        return kj::READY_NOW;
      },
      [&]() -> kj::Promise<OwnerEvidence> { return redirected ? *redirected : journal.read(); },
      [&](uint64_t upper, DeletionBasis basis) -> kj::Promise<void> {
        ++saves;
        if (!drop) journal.settle(upper, basis);
        co_await reply();
        KJ_REQUIRE(!lose, "lost settlement reply");
      },
      [&](std::string name) -> kj::Promise<bool> {
        ++facets;
        expect(db.number && name == key(FacetKey{db, true}), "wrong facet mark");
        co_await lookup();
        co_return deleted;
      },
      [&](FileKey file) -> kj::Promise<void> {
        journal.published(file);
        return kj::READY_NOW;
      }
    }};
  }
};

void settlement(const kj::Directory& dir, Database db, kj::WaitScope& wait) {
  Stream target{db, term, 2};
  {
    Fixture f(dir, db);
    f.journal.endsAt(1);
    RecordBorrows borrows;
    auto held = borrows.borrow();
    auto recovery = f.bind(borrows);
    reject([&] { recovery.prove(target).wait(wait); });
    Term other{term + 1};
    Database sibling{db.object, 6};
    reject([&] { recovery.fence(sibling, term).wait(wait); });
    reject([&] { recovery.fence(db, other).wait(wait); });
    expect(!borrows.closed() && !f.stopped, "wrong fence closed the stream");
    {
      auto cancelled = recovery.fence(db, term);
      expect(!cancelled.poll(wait) && f.stopped && !f.reader.probes && !f.saves,
          "did not wait for borrowed bytes");
      reject([&] { borrows.borrow(); });
      f.journal.endsAt(2);  // An admitted write finishes during the fence.
    }
    reject([&] { recovery.prove(target).wait(wait); });
    auto pending = recovery.fence(db, term);
    expect(!pending.poll(wait), "retry forgot outstanding borrow");
    held.reset();
    pending.wait(wait);
    reject([&] { recovery.prove({sibling, term, 2}).wait(wait); });
    reject([&] { recovery.prove({db, other, 2}).wait(wait); });
    reject([&] { recovery.prove({db, term, 1}).wait(wait); });
    expect(recovery.prove(target).wait(wait).index() == 0, "inferred deletion");
    f.deleted = db.number != 0;
    f.reader.marked = !db.number;
    auto proof = recovery.prove(target).wait(wait);
    expect(proof.index() == (db.number ? 1u : 2u) && !f.reader.reads, "missed permanent mark");
    reject([&] { recovery.prove({db, term, 3}).wait(wait); });
    reject([&] { recovery.persist({db, term, 1}, proof).wait(wait); });
    f.failStop = true;
    reject([&] { recovery.fence(db, term).wait(wait); });
    reject([&] { recovery.prove(target).wait(wait); });
    f.failStop = false;
    recovery.fence(db, term).wait(wait);
    reject([&] { recovery.persist(target, proof).wait(wait); });
    proof = recovery.prove(target).wait(wait);
    reject([&] { recovery.persist(target, FacetKey{{db.object, 4}, true}).wait(wait); });
    f.drop = true;
    reject([&] { recovery.persist(target, proof).wait(wait); });
    expect(!f.journal.read().settled, "settled before persistence");
    f.drop = false;
    f.lose = true;
    reject([&] { recovery.persist(target, proof).wait(wait); });
  }
  // Fresh local reader. Both remote names may already have been swept.
  Fixture reopened(dir, db);
  RecordBorrows borrows;
  auto recovery = reopened.bind(borrows);
  recovery.fence(db, term).wait(wait);
  reject([&] { recovery.prove({db, term, 3}).wait(wait); });
  auto proof = recovery.prove(target).wait(wait);
  recovery.persist(target, proof).wait(wait);
  auto state = reopened.journal.read();
  expect(!reopened.reader.probes && !reopened.facets && state.settled == 2 && state.exposed == 2 &&
      !state.published && state.deletion == (db.number ? DeletionBasis::FACET : DeletionBasis::NAMESPACE),
      "lost settlement, invented coverage or forgot possible exposure");
  reject([&] { reopened.journal.endsAt(3); });
  reject([&] { reopened.journal.settle(3, state.deletion); });
  reject([&] { reopened.journal.published({db, {File::SMALL_LOG, 1, 3, term}}); });
}

void offline(const kj::Directory& dir, kj::WaitScope& wait) {
  Database db{facet.object, 5};
  Fixture f(dir, db);
  RecordBorrows borrows;
  auto recovery = f.bind(borrows);
  Stream target{db, term, 2};
  recovery.fence(db, term).wait(wait);
  reject([&] { recovery.prove({db, term, 0}).wait(wait); });
  f.journal.published({db, {File::SMALL_LOG, 1, 2, term}});
  reject([&] { recovery.prove({db, term, 1}).wait(wait); });
  f.reader.missing = true;
  expect(recovery.prove(target).wait(wait).index() == 0 && !f.reader.reads, "unverified absence");
  auto wrong = f.reader.record;
  wrong.namespaceId[0] = 'f';
  reject([&] { f.journal.registered(wrong); });
  f.journal.registered(f.reader.record);
  f.reader.unavailable = true;
  reject([&] { recovery.prove(target).wait(wait); });
  f.reader.unavailable = f.reader.missing = false;
  expect(recovery.prove(target).wait(wait).index() == 0, "live registration treated as deleted");
  f.reader.missing = true;
  auto proof = recovery.prove(target).wait(wait);
  expect(std::get<Namespace>(proof).evidence == Namespace::KNOWN_REGISTRATION_ABSENT &&
      f.reader.reads == 3, "cached or missed named absence");
  recovery.persist(target, proof).wait(wait);
  expect(f.journal.read().deletion == DeletionBasis::REGISTRATION_GONE, "forgot exact absence");
}

void lateBorrow(kj::WaitScope& wait) {
  struct Publisher {
    kj::Promise<void> save;
    bool invoked = false;
    kj::Promise<bool> prepareExposure(uint64_t, Publisher&) {
      invoked = true;
      co_await kj::mv(save);
      co_return true;
    }
  };
  auto reply = kj::newPromiseAndFulfiller<void>();
  Publisher publisher{kj::mv(reply.promise)};
  RecordBorrows borrows;
  auto blocked = borrowRecovered(borrows, publisher, 2, publisher);
  expect(!blocked.poll(wait) && publisher.invoked, "lent before persistence");
  auto drained = borrows.close();
  expect(!drained.poll(wait), "did not hold through exposure check");
  reply.fulfiller->fulfill();
  reject([&] { blocked.wait(wait); });
  drained.wait(wait);
}

void records(const std::filesystem::path& stack, const kj::Directory& dir) {
  const auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  auto at = [](const Database& db, File cut) {
    std::vector<ListedObject> names{{key(FileKey{db, cut})}};
    return std::get<VerifiedHistory>(VerifiedHistory::resolve(db, names, {}));
  };
  Term epoch{20};
  File cut{File::CUT, 1, 1, epoch};
  OwnerFiles records(dir, root, epoch, shard);
  auto base = at(root, cut);
  Commit first{root, shard, epoch, 1, 0, 23, {-1, 512, std::string(536, 'a'), 0}};
  reject([&] { records.append(first); });
  auto other = space;
  other.namespaceId[0] = 'f';
  reject([&] { records.prepare(other, cut, base); });
  reject([&] { records.prepare(space, cut, at(facet, cut)); });
  reject([&] { OwnerFiles(dir, root, epoch, shard + 1).prepare(space, cut, base); });
  auto different = cut;
  --different.term;
  reject([&] { records.prepare(space, different, base); });
  reject([&] { OwnerFiles(dir, root, different.term, shard).prepare(space, cut, base); });
  records.prepare(space, cut, base);
  expect(records.evidence().registered && !records.read(1), "wrong empty owner journal");
  auto second = first;
  second.number = 2;
  second.preChecksum = first.postChecksum;
  second.postChecksum = 31;
  second.payload.unixMs = 123;
  second.payload.alarmDueUnixMs.reset();
  reject([&] { records.append(second); });
  for (int i = 0; i < 5; ++i) {
    auto bad = first;
    if (i == 0) bad.database = facet;
    if (i == 1) ++bad.term;
    if (i == 2) ++bad.shard;
    if (i == 3) bad.payload.frames.pop_back();
    if (i == 4) ++bad.preChecksum;
    reject([&] { records.append(bad); });
  }
  expect(!records.read(1) && !records.evidence().exposed, "bad record left exposure evidence");
  records.append(first);
  OwnerFiles restarted(dir, root, epoch, shard);
  restarted.append(first);
  auto changed = first;
  ++changed.payload.unixMs;
  reject([&] { restarted.append(changed); });
  changed = first;
  changed.payload.frames.back() = 'c';
  reject([&] { restarted.append(changed); });
  reject([&] { restarted.prepare(space, cut, base); });
  auto one = restarted.read(1);
  expect(one && one->payload.frames == first.payload.frames && one->payload.unixMs == -1 &&
      one->payload.alarmDueUnixMs == 0 && one->postChecksum == 23 && restarted.evidence().exposed == 1 &&
      !restarted.evidence().published, "changed durable owner record");
  auto findRecord = [&] {
    for (auto& name: dir.listNames()) {
      if (name.endsWith(".commit")) return kj::Path::parse(name);
    }
    KJ_FAIL_REQUIRE("missing owner record");
  };
  auto path = findRecord();
  auto file = dir.openFile(path, kj::WriteMode::MODIFY);
  auto original = file->readAllBytes();
  expect(original.size() == ownerRecordBytes(536) && original.size() == 773, "wrong journal reservation");
  reject([&] { (void)ownerRecordBytes(UINT64_MAX); });
  // A record counts as exposed as soon as it is there.
  auto lost = dir.openSubdir(kj::Path({"interrupted"}), kj::WriteMode::CREATE);
  OwnerFiles uncertain(*lost, root, epoch, shard);
  uncertain.prepare(space, cut, base);
  lost->openFile(path, kj::WriteMode::CREATE)->writeAll(original);
  reject([&] { uncertain.prepare(space, cut, base); });
  expect(uncertain.evidence().exposed == 1, "missed a record");
  uncertain.append(first);
  expect(uncertain.evidence().exposed == 1, "an exact retry moved the end");
  for (auto position: {0u, 136u, 161u, 204u, 205u, 772u}) {
    original[position] ^= 1;
    file->writeAll(original);
    reject([&] { restarted.read(1); });
    original[position] ^= 1;
    file->writeAll(original);
  }
  file = nullptr;
  dir.remove(path);
  file = dir.openFile(path, kj::WriteMode::CREATE);
  file->writeAll(original);
  file->truncate(original.size() - 1);
  reject([&] { restarted.read(1); });
  file->writeAll(original);
  reject([&] { OwnerFiles(dir, root, epoch, shard + 1).read(1); });
  restarted.append(second);
  auto two = restarted.read(2);
  expect(two && two->payload.unixMs == 123 && !two->payload.alarmDueUnixMs &&
      two->preChecksum == 23 && two->postChecksum == 31, "wrong second commit");
  FileKey log{root, {File::SMALL_LOG, 1, 1, epoch}};
  reject([&] { restarted.published({root, {File::MERGED_LOG, 1, 2, epoch}}, 1); });
  reject([&] { restarted.published({facet, log.file}, 0); });
  reject([&] { restarted.published({root, {File::SMALL_LOG, 2, 2, epoch}}, 0); });
  reject([&] { restarted.published(log, 1); });
  expect(restarted.read(1) && restarted.read(2), "trimmed without proof");
  // Uploads and repeated sends read the same files, beside the worker.
  auto reader = ownerRecordReader(stack, root, epoch, shard);
  std::thread([&] {
    auto one = reader(1), other = reader(2);
    KJ_REQUIRE(one->number == 1 && one->payload.frames == first.payload.frames && one->payload.alarmDueUnixMs == 0 &&
        one->postChecksum == 23 && other->number == 2 && other->payload.frames == second.payload.frames);
  }).join();
  restarted.published(log, 0);
  restarted.published(log, 0);
  expect(!reader(1) && reader(2), "the reader does not see that a file is gone");
  expect(!restarted.read(1) && restarted.read(2) && restarted.evidence().published == 1 &&
      restarted.evidence().exposed == 2, "publication crossed an endpoint");
  reject([&] { restarted.append(first); });
  // Coverage can precede the reply that retires the file. Emulate a
  // restart after the journal sync but before the removal.
  FileKey snapshot{root, {File::SNAPSHOT, 1, 2, epoch}};
  RecoveryJournal(dir, root, epoch).published(snapshot);
  expect(restarted.read(2).has_value(), "unexpected early trim");
  OwnerFiles(dir, root, epoch, shard).published(snapshot, 1);
  expect(!restarted.read(2) && restarted.evidence().published == 2, "retained published frames");
  reject([&] { restarted.prepare(space, cut, base); });
  RecoveryJournal(dir, root, epoch).settle(2, DeletionBasis::NAMESPACE);
  auto next = second;
  next.number = 3;
  reject([&] { restarted.append(next); });
}

void inspections(const kj::Directory& dir, kj::WaitScope& wait) {
  const auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  OwnerFiles disk(dir, root, term, shard);
  const uint64_t bytes = ownerRecordBytes(536);
  std::shared_ptr<NodeUploadBudget> budget = makeNodeUploadBudget(bytes);
  auto interrupt = [&] {
    auto hold = budget->reserve(root, term, bytes);
    expect(bool(hold), "missing owner hold");
    hold->commit(1, bytes);
    hold.reset();
    auto ticket = budget->interrupted(root, term, 1);
    expect(ticket && *ticket == UploadRecord{root, term, 1, bytes}, "lost interrupted ticket");
    return ticket;
  };
  auto check = interrupt();
  auto charged = [&] {
    expect(budget->interrupted(root, term, 1) == check && !budget->reserve(facet, term, 1),
        "lost the original interrupted charge");
  };
  auto inspect = [&](FlushCheck original) {
    auto size = disk.inspect(original);
    return OwnerFileReply{disk.evidence(), original, size};
  };
  reject([&] { inspect(check); });
  RecoveryJournal journal(dir, root, term);
  journal.registered(space);
  reject([&] { inspect({}); });
  for (auto record: {UploadRecord{facet, term, 1, bytes}, UploadRecord{root, 8, 1, bytes},
      UploadRecord{root, term, 0, bytes}, UploadRecord{root, term, 1, 1}}) {
    reject([&] { inspect(std::make_shared<const UploadRecord>(record)); });
  }
  auto absent = inspect(check);
  expect(!absent.bytes, "invented a disk record");
  OwnerFileJob job{{"owner", 1}, {}, space, root, term, shard, check};
  job.verify(absent);
  auto wrong = absent;
  wrong.checked = std::make_shared<const UploadRecord>(*check);
  reject([&] { job.verify(wrong); });
  wrong = absent;
  wrong.evidence.exposed = 1;
  reject([&] { job.verify(wrong); });
  wrong = absent;
  wrong.evidence.published = 1;
  reject([&] { job.verify(wrong); });
  wrong = absent;
  wrong.bytes = bytes + 1;
  reject([&] { job.verify(wrong); });

  probe::UnknownSuffix retirement;
  bool stopped = false;
  unsigned reads = 0;
  auto run = [&](SubmitOwnerFile query) {
    return reconcileOwnerFlush(budget, check, retirement, std::move(query), [&] { return stopped; });
  };
  auto read = [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
    ++reads;
    auto received = std::get<FlushCheck>(action);
    expect(received == check, "another ticket reached disk");
    return std::make_shared<const OwnerFileReply>(inspect(received));
  };
  reject([&] { run(read).wait(wait); });
  expect(!reads, "read before teardown");
  stopped = true;
  auto copied = std::make_shared<const UploadRecord>(*check);
  reject([&] {
    reconcileOwnerFlush(budget, copied, retirement, read, [&] { return stopped; }).wait(wait);
  });
  expect(!reads, "accepted a copied ticket before disk inspection");
  charged();

  // A submitter can reply on the right ticket but return an inconsistent
  // journal. Do not even start retirement on the strength of such a miss.
  auto inconsistent = [&](OwnerFileReply reply) {
    reject([&] {
      run([&](OwnerAction) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
        return std::make_shared<const OwnerFileReply>(reply);
      }).wait(wait);
    });
    expect(!retirement.fences && !retirement.probes, "invalid receipt started suffix retirement");
    charged();
  };
  auto hole = absent;
  hole.evidence.exposed = 1;
  inconsistent(hole);
  hole = absent;
  hole.evidence.registered = false;
  inconsistent(hole);
  hole = absent;
  hole.evidence.settled = 1;
  inconsistent(hole);
  hole = absent;
  hole.evidence.published = 1;
  inconsistent(hole);
  hole = absent;
  hole.evidence.database = facet;
  inconsistent(hole);
  hole = absent;
  ++hole.evidence.term;
  inconsistent(hole);
  hole = absent;
  hole.evidence.deletion = DeletionBasis::NAMESPACE;
  inconsistent(hole);
  Commit entry{root, shard, term, 1, 0, 7, {1000, 512, std::string(536, 'a')}};
  hole = absent;
  hole.retained = entry;
  inconsistent(hole);

  reject([&] { run(read).wait(wait); });
  expect(retirement.fences == 1 && retirement.probes == 1, "local absence bypassed the suffix proof");
  charged();

  disk.append(entry);
  auto alive = inspect(check);
  job.verify(alive);
  expect(alive.bytes == bytes, "inspection returned a partial charge");
  auto other = *check;
  ++other.recordBytes;
  reject([&] { inspect(std::make_shared<const UploadRecord>(other)); });
  auto stale = alive;
  stale.checked = std::make_shared<const UploadRecord>(*check);
  reject([&] {
    run([&](OwnerAction) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
      return std::make_shared<const OwnerFileReply>(stale);
    }).wait(wait);
  });
  charged();
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto delayed = [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
    auto result = co_await read(std::move(action));
    co_await kj::mv(gate.promise);
    co_return result;
  };
  auto earlier = run(delayed).eagerlyEvaluate(nullptr);
  wait.poll();
  stopped = false;
  gate.fulfiller->fulfill();
  reject([&] { earlier.wait(wait); });
  charged();
  stopped = true;
  gate = kj::newPromiseAndFulfiller<void>();
  auto late = run(delayed).eagerlyEvaluate(nullptr);
  wait.poll();
  charged();
  run(read).wait(wait);
  expect(!budget->interrupted(root, term, 1) && !budget->reserve(facet, term, 1),
      "surviving record was refunded");
  // Reuse only in the budget to force a stale completion at an identical
  // tuple. The owner never issues this number again.
  budget->covered({root, {File::SMALL_LOG, 1, 1, term}});
  auto old = check;
  check = interrupt();
  expect(*check == *old && check != old, "reused flush ticket");
  auto before = reads;
  reject([&] {
    reconcileOwnerFlush(budget, old, retirement, read, [&] { return stopped; }).wait(wait);
  });
  expect(reads == before, "old ticket inspected a replacement flush");
  gate.fulfiller->fulfill();
  late.wait(wait);
  charged();
  expect(retirement.probes == 1, "retired a surviving record");
  for (auto& name: dir.listNames()) {
    if (name.endsWith(".commit")) dir.remove(kj::Path::parse(name));
  }
  journal.published({root, {File::SMALL_LOG, 1, 1, term}});
  reject([&] { inspect(check); });
}

void unwritten(const kj::Directory& stack, const std::filesystem::path& path) {
  auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  auto ticket = std::make_shared<const Member>(Member{"owner", 1});
  TermRecord old{{space.namespaceId, shard}, 1, *ticket, "original",
      std::string(32, 'a'), {}, 0};
  OwnerIndexJob job{*ticket, ticket, space, old, {}, 7, OwnerIndexJob::PROPOSE};
  // One file worker for all of it, with the names that it has listed once.
  OwnerReceiptNames receiptNames;
  auto runIndex = [&](const std::filesystem::path& stack, const OwnerIndexJob& job) {
    return OwnerIndexReply::run(stack, job, receiptNames);
  };
  auto start = [&] { runIndex(path, job); };
  auto freeze = [&] {
    auto read = job;
    read.action = OwnerIndexJob::INDEX;
    return runIndex(path, read).index->page(old, 0);
  };
  reject([&] { freeze(); });
  // An idle partnered term has neither a solo receipt nor a writer
  // journal. The process that settled its own inventory may release it.
  auto idle = job;
  idle.action = OwnerIndexJob::INDEX;
  idle.previous.partners = {"other"};
  idle.previous.confirmations = 1;
  reject([&] { idle.afterDepartureFreeze("other-process"); });
  idle.afterDepartureFreeze("original");
  auto idlePage = runIndex(path, idle).index->page(idle.previous, 0);
  expect(idlePage.total == 0, "idle maintenance required a journal");
  auto liveIdle = idle;
  idle.owner.nodeEpoch++;
  idle.afterDepartureFreeze("new-process");
  reject([&] { runIndex(path, idle); });
  job.frozenHere = true;
  expect(freeze().total == 0, "fenced live process required an earlier registration's receipt");
  job.frozenHere = false;
  auto receipts = [&] {
    auto scan = job;
    scan.action = OwnerIndexJob::RECEIPTS;
    scan.scope = old.shard;
    return runIndex(path, scan).receipts;
  };
  auto discard = [&] {
    auto drop = job;
    drop.action = OwnerIndexJob::DISCARD;
    runIndex(path, drop);
  };
  expect(receipts().empty(), "unexpected proposal");
  start();
  OwnerInventory::reclaimNamespace(path, std::string(64, 'f'), DeletionBasis::NAMESPACE);
  expect(receipts().size() == 1, "unrelated deletion discarded proposal");
  OwnerInventory::reclaimNamespace(path, space.namespaceId, DeletionBasis::REGISTRATION_GONE);
  expect(receipts().empty(), "a name without its file, or a proposal that survived removal of its registration");
  // Nobody else puts a receipt there. So one that appears beside the worker
  // shows that it did not list the directory again.
  {
    auto records = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::MODIFY);
    auto beside = old;
    beside.number = 9;
    auto name = kj::Path::parse(receiptName(beside.shard, beside.number).c_str());
    records->openFile(name, kj::WriteMode::CREATE)->writeAll(("0" + encodeTerm(beside, 7)).c_str());
    expect(receipts().empty(), "listed the whole directory for one shard");
    receiptNames.forget();
    expect(receipts().size() == 1, "missed a receipt after listing the directory again");
    receiptNames.forget();
    records->remove(name);
    expect(receipts().empty(), "kept a receipt that is gone");
    // Journals of other shards and terms are not read, whatever is in them.
    auto other = std::string(root.object.objectId);
    while (shardOf(other, space.shards) == shard) other = std::string(63, '0') + char('1' + (other.back() + 1) % 9);
    for (auto stem: {ownerStem({{space.namespaceId, other}, 0}, Term{1}), ownerStem(root, Term{77}),
             ownerStem({{std::string(64, 'e'), root.object.objectId}, 0}, Term{1})})
      records->openFile(kj::Path::parse((stem + ".recovery").c_str()), kj::WriteMode::CREATE)->writeAll("not a journal");
    start();
    expect(freeze().total == 0, "read the journal of another shard");
    for (auto& entry: records->listNames())
      if (entry.endsWith(".recovery")) records->remove(kj::Path::parse(entry));
    discard();
    expect(receipts().empty(), "stale receipt");
  }
  start();
  start();
  expect(receipts() == std::vector<OwnerReceipt>{{old, true}}, "missing state-0 receipt");
  job.previous.nonce[0] = 'e';
  reject(discard);
  job.previous = old;
  discard();
  discard();
  expect(receipts().empty(), "stale receipt after refusal");
  auto released = runIndex(path, liveIdle).index->page(liveIdle.previous, 0);
  expect(released.total == 0, "missing owner journal blocked maintenance");
  reject([&] { runIndex(path, idle); });
  start();
  expect(freeze().total == 0, "unwritten winner owed data");
  job.previous.nonce = std::string(32, 'b');
  reject([&] { start(); });
  reject([&] { freeze(); });
  job.previous = old;
  auto newer = std::make_shared<const Member>(Member{"owner", 2});
  job.owner = *newer;
  job.registration = newer;
  reject([&] { start(); });
  expect(receipts() == std::vector<OwnerReceipt>{{old, true}}, "lost receipt at re-registration");
  discard();
  expect(receipts().empty(), "did not clear displaced receipt after restart");
  job.frozenHere = true;
  reject([&] { freeze(); });  // No same-epoch exemption on return.
  job.frozenHere = false;
  job.owner = *ticket;
  job.registration = ticket;
  start();
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::MODIFY);
  Term first{1};
  File cut{File::CUT, 1, 1, first};
  std::vector<ListedObject> names{{key(FileKey{root, cut})}};
  OwnerFiles owner(*dir, root, first, shard);
  owner.prepare(space, cut, std::get<VerifiedHistory>(VerifiedHistory::resolve(root, names, {})));
  expect(freeze().total == 0, "preparation counted as a commit");
  expect(receipts() == std::vector<OwnerReceipt>{{old, false}}, "unconsumed admission proof");
  reject(discard);
  reject(start);
  // Stop just after the first journal replacement for another database
  // on this shard. Recovery must still see the first database's commit.
  owner.append({root, shard, first, 1, 0, 1, {0, 512, std::string(536, 'a')}});
  auto other = root;
  other.object.objectId.back() = 'c';
  expect(shardOf(other.object.objectId, space.shards) == shard, "different shard in recovery test");
  File snapshot{File::SNAPSHOT, 1, 4, first};
  std::vector<ListedObject> listing{{key(FileKey{other, snapshot}), 20, "\"etag\"", 64}};
  auto verified = std::get<VerifiedHistory>(VerifiedHistory::resolve(other, listing,
      [](const FileKey&, const ListedObject&) {
    return AppliedFile{{true, 0, 4, 4}, 512, 1, 1};
  }));
  auto foreign = space;
  foreign.namespaceId[0] = 'f';
  reject([&] { RecoveryJournal(*dir, other, first).reopen(foreign, {other, cut}, verified); });
  expect(!RecoveryJournal(*dir, other, first).read().registered, "persisted a foreign namespace");
  pid_t child;
  KJ_SYSCALL(child = fork());
  if (!child) {
    try {
      RecoveryJournal(*dir, other, first).reopen(space, {other, cut}, verified);
      _exit(0);
    } catch (...) {
      _exit(1);
    }
  }
  int status;
  KJ_SYSCALL(waitpid(child, &status, 0));
  expect(WIFEXITED(status) && WEXITSTATUS(status) == 0, "failed to persist the second opening");
  auto pending = OwnerInventory::load(path);
  expect(pending.streams.size() == 1 && pending.streams.front().evidence.database == root &&
      pending.streams.front().evidence.exposed == 1, "lost the pending owner record");
  auto page = freeze();
  expect(page.total == 2 && page.streams.at(0).database == other && page.streams.at(0).through == 4 &&
      page.streams.at(1).database == root && page.streams.at(1).through == 1,
      "incomplete opening blocked the other database");
  owner.published({root, {File::SMALL_LOG, 1, 1, first}}, 0);
  expect(OwnerInventory::load(path).streams.empty(), "recovered upload stayed charged");

  // A lost initial reply cannot reinstall an empty-term certificate
  // after the last evidence of an opened database has gone missing.
  reject(start);
  for (auto& name: dir->listNames()) {
    if (std::string_view(name.begin(), name.size()).ends_with(".recovery")) {
      dir->remove(kj::Path::parse(name));
    }
  }
  reject([&] { freeze(); });
  job.frozenHere = true;
  reject([&] { freeze(); });  // A consumed receipt contradicts the empty directory.
}

void stoppedTrim(const kj::Directory& stack, const std::filesystem::path& path) {
  auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  for (unsigned step = 0; step < 3; ++step) {
    Term epoch{term + step};
    pid_t pid;
    KJ_SYSCALL(pid = fork());
    if (!pid) {
      try {
        RecoveryJournal journal(*dir, root, epoch);
        journal.registered(space);
        OwnerFiles files(*dir, root, epoch, shard);
        for (uint64_t n = 1; n <= 3; ++n) {
          files.append({root, shard, epoch, n, n - 1, n, {0, 512, std::string(536, 'a')}});
        }
        if (step == 2) {
          journal.settle(3, DeletionBasis::NAMESPACE);
        } else {
          if (step == 1) files.published({root, {File::SMALL_LOG, 1, 1, epoch}}, 0);
          journal.published({root, {File::SMALL_LOG, 1, 2, epoch}});
        }
        _exit(0);  // Stop before unlinking, with no request to retry.
      } catch (...) {
        _exit(1);
      }
    }
    int status = 0;
    KJ_SYSCALL(waitpid(pid, &status, 0));
    expect(WIFEXITED(status) && !WEXITSTATUS(status), "owner stop failed");
    OwnerFiles files(*dir, root, epoch, shard);
    auto saved = files.evidence();
    expect(files.read(2) && files.read(3), "stop missed retained files");
    for (unsigned boot = 0; boot < 2; ++boot) {
      auto inventory = OwnerInventory::load(path);
      expect(!files.read(1) && !files.read(2) && bool(files.read(3)) == (step != 2) &&
          files.evidence() == saved, "restart left covered files or lost the live suffix");
      auto budget = makeNodeUploadBudget((step == 0 ? 1 : 2) * ownerRecordBytes(536));
      inventory.restore(*budget);
      expect(!budget->reserve(facet, term, 1), "lost a retained term's charge");
      if (step == 2) {
        budget->covered({root, {File::SMALL_LOG, 3, 3, term}});
        expect(!budget->reserve(root, epoch, 1) && budget->reserve(facet, term, 1),
            "lost deletion fence or charged deleted files");
      }
    }
  }
}

// Records of two databases that this disk alone has reach it with one flush.
void recordsTogether(const kj::Directory& stack) {
  auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  std::vector<bool> flushed;  // true: the directory
  size_t broken = SIZE_MAX;
  RecordGroup group([&](const kj::FsNode& node) {
    flushed.push_back(node.stat().type == kj::FsNode::Type::DIRECTORY);
    KJ_REQUIRE(flushed.size() - 1 != broken, "broken disk");
  });
  LateDisk late;
  late.written = [] { KJ_FAIL_REQUIRE("left the only copy to the write-back"); };
  late.together = &group;
  Term epoch{term + 20};
  std::vector<std::pair<bool, size_t>> answers;  // on the disk, after how many flushes
  auto append = [&](const Database& db, uint64_t n, std::string body = std::string(536, 'a')) {
    OwnerFiles(*dir, db, epoch, shard, late).append({db, shard, epoch, n, n - 1, n, {0, 512, std::move(body)}});
    group.answer([&](kj::Maybe<kj::Exception> error) { answers.emplace_back(error == kj::none, flushed.size()); });
  };
  auto settle = [&](std::vector<bool> flushes, bool good) {
    auto count = answers.size();
    expect(!count, "answered before the flush");
    group.settle();
    expect(flushed == flushes, "different flushes");
    expect(!answers.empty() && std::ranges::all_of(answers, [&](auto& answer) {
      return answer == std::pair(good, flushes.size());
    }), "answered before the last flush, or not alike");
    flushed.clear();
    answers.clear();
  };
  auto there = [&](const Database& db, uint64_t n) { return bool(OwnerFiles(*dir, db, epoch, shard).read(n)); };
  for (auto& db: {root, facet}) RecoveryJournal(*dir, db, epoch).registered(space);
  append(root, 1);
  settle({false, true}, true);  // A single one: its file, then the directory.
  append(root, 2);
  append(facet, 1);
  append(root, 3);
  settle({false, false, false, true}, true);
  expect(there(root, 3) && there(facet, 1), "missing records");
  // One that cannot be flushed fails all of them, and none is left behind.
  for (size_t at: {1, 3}) {
    broken = at;
    append(root, 4);
    append(facet, 2);
    append(root, 5);
    settle(at == 1 ? std::vector{false, false} : std::vector{false, false, false, true}, false);
    expect(!there(root, 4) && !there(root, 5) && !there(facet, 2) && there(root, 3), "kept an unflushed record");
    reject([&] { append(root, 5); });  // The gap stays closed.
  }
  // The disk takes no change any more, not even the removal. The answer is no.
  auto fd = KJ_ASSERT_NONNULL(dir->getFd());
  broken = 0;
  append(root, 4);
  KJ_SYSCALL(fchmod(fd, 0500));
  settle({false}, false);
  KJ_SYSCALL(fchmod(fd, 0700));
  dir->tryRemove(kj::Path::parse(kj::str(ownerStem(root, epoch).c_str(), "-4.commit")));
  // A repeated record was there before. It stays when its flush fails.
  broken = 0;
  append(root, 3);
  settle({false}, false);
  expect(there(root, 3), "lost an earlier record");
  broken = SIZE_MAX;
  append(root, 4);
  settle({false, true}, true);
  group.settle();
  expect(flushed.empty(), "flushed nothing");
}

void publishedFacet(const kj::Directory& stack, const std::filesystem::path& path) {
  auto space = Reader{}.record;
  auto ticket = std::make_shared<const Member>(Member{"owner", 1});
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  RecoveryJournal journal(*dir, facet, term);
  OwnerFileJob job{*ticket, ticket, space, facet, term, shardOf(facet.object.objectId, space.shards),
      FacetKey{facet, true}};
  job.verify(job.run(path));  // No writer in this term.
  journal.registered(space);
  journal.endsAt(1);
  reject([&] { job.run(path); });
  auto before = OwnerFileReply{journal.read()};
  reject([&] { job.verify(before); });
  journal.published({facet, {File::SMALL_LOG, 1, 1, term}});
  job.verify(job.run(path));
  auto saved = journal.read();
  expect(saved.settled == 1 && saved.deletion == DeletionBasis::FACET, "missing terminal facet position");
  job.action = FacetKey{facet, false};
  reject([&] { job.run(path); });
}

void settledInstall(const kj::Directory& stack, const std::filesystem::path& path, kj::WaitScope& wait) {
  auto space = Reader{}.record;
  auto shard = shardOf(facet.object.objectId, space.shards);
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  RecoveryJournal journal(*dir, facet, term);
  journal.registered(space);
  journal.published({facet, {File::SMALL_LOG, 1, 4, term}});
  journal.endsAt(4);
  auto stem = databasePrefix(facet);
  std::replace(stem.begin(), stem.end(), '/', '-');
  auto name = stem + termDigits(term) + "-5.commit";
  pid_t pid;
  KJ_SYSCALL(pid = fork());
  if (!pid) {
    try {
      std::string frame(536, 0);
      frame[3] = frame[7] = 1;
      journal::install(*dir, kj::Path::parse(name.c_str()),
          {facet, shard, term, 5, 4, 5, {0, 512, frame}}, {}, true);
      _exit(0);  // Installed. Its position is written nowhere else.
    } catch (...) {
      _exit(1);
    }
  }
  int status = 0;
  KJ_SYSCALL(waitpid(pid, &status, 0));
  expect(WIFEXITED(status) && !WEXITSTATUS(status), "owner install failed");
  auto recovered = OwnerInventory::load(path);
  expect(recovered.streams.at(0).bytes.size() == 1 && journal.saved().exposed == 4 && journal.read().exposed == 5,
      "lost an installed record");
  journal.settle(5, DeletionBasis::FACET);
  OwnerFiles files(*dir, facet, term, shard);
  TermRecord old{{space.namespaceId, shard}, term, {"owner", 1}, "original",
      std::string(32, 'c'), {}, 0};
  auto ticket = std::make_shared<const Member>(Member{"owner", 2});
  OwnerIndexJob job{*ticket, ticket, space, old, {}};
  for (unsigned boot = 0; boot < 3; ++boot) {
    if (boot) {
      auto inventory = OwnerInventory::load(path);
      auto saved = inventory.streams.at(0).evidence;
      expect(!files.read(5) && saved.settled == 5 && saved.published == 4 && saved.exposed == 5 &&
          saved == journal.read(), "lost installed admission bound during trim");
    }
    OwnerReceiptNames names;
    FrozenOwnerIndex index(path, job, names);
    bool deleted = false;
    Handover verify{space.shards,
      [&](TermRecord record, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
        return std::optional{index.page(record, offset)};
      },
      [&](Database, Term) -> kj::Promise<OwnerEvidence> { return journal.read(); },
      [&](std::string mark) -> kj::Promise<bool> { return deleted && mark == key(FacetKey{facet, true}); }};
    reject([&] { verify.verify(old).wait(wait); });
    deleted = true;
    verify.verify(old).wait(wait);
    expect(bool(files.read(5)) == !boot && index.page(old, 0).streams.at(0).through == 5,
        "handover altered or missed installed settlement");
  }
}

void retainedSizes(const kj::Directory& stack, const std::filesystem::path& path) {
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  RecoveryJournal journal(*dir, root, term);
  journal.registered(space);
  journal.published({root, {File::SMALL_LOG, 1, 2, term}});
  OwnerFiles records(*dir, root, term, shard);
  auto append = [&](uint64_t number, uint32_t width, uint32_t count) {
    std::string frames((width + 24) * 2, 0);
    frames[3] = 1;
    frames[width + 24 + 3] = 2;
    for (int i = 0; i < 4; ++i) frames[width + 24 + 7 - i] = char(count >> (8 * i));
    records.append({root, shard, term, number, number - 1, number, {0, width, std::move(frames)}});
  };
  append(3, 4096, 258);
  append(4, 4096, 2);
  auto inventory = OwnerInventory::load(path);
  using Image = OwnerInventory::Retained::Image;
  expect(inventory.streams.at(0).images == std::vector<Image>{{4096, 258, 3}, {4096, 2, 4}},
      "lost intermediate retained size before shrink");
  records.published({root, {File::SMALL_LOG, 3, 3, term}}, 2);
  auto late = OwnerInventory::departing(path);
  expect(late.streams.size() == 1 && late.streams[0].evidence.published == 3 &&
      late.streams[0].images == std::vector<Image>{{4096, 2, 4}} && records.read(4).has_value(),
      "departure reused the startup suffix or changed an unpublished record");
  append(5, 4096, 0);
  reject([&] { OwnerInventory::departing(path); });
  reject([&] { OwnerInventory::load(path); });
}

void rangeCredits(const kj::Directory& stack, const std::filesystem::path& path) {
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  RecoveryJournal journal(*dir, root, term);
  journal.registered(space);
  OwnerFiles records(*dir, root, term, shard);
  for (uint64_t n: {1, 2}) {
    std::string frames(n * 536, 0);
    for (uint64_t i = 0; i < n; ++i) frames[i * 536 + 3] = char(i + 1);
    frames[(n - 1) * 536 + 7] = char(n);
    records.append({root, shard, term, n, n - 1, n, {0, 512, frames}});
  }
  auto saved = journal.read();
  const auto first = ownerRecordBytes(536), second = ownerRecordBytes(1072);
  FileKey later{root, {File::SMALL_LOG, 2, 2, term}};
  for (unsigned mode = 0; mode < 7; ++mode) {
    auto inventory = OwnerInventory::load(path, [&](const kj::Directory& files, const OwnerEvidence& state) {
      KJ_REQUIRE(state == saved && RecoveryJournal(files, root, term).read() == saved);
      std::vector<FileKey> keys{later};
      if (mode == 1) KJ_FAIL_REQUIRE("unreadable range index");
      if (mode == 2) keys.push_back({facet, later.file});
      if (mode == 3) keys.push_back({root, {File::SMALL_LOG, 2, 3, term}});
      if (mode == 4) keys.push_back({root, {File::CUT, 2, 2, term}});
      if (mode == 5) keys.push_back({root, {File::SMALL_LOG, 2, 2, term + 1}});
      if (mode == 6) keys.push_back(later);
      return keys;
    });
    auto budget = makeNodeUploadBudget(first + second);
    inventory.restore(*budget);
    expect(inventory.streams.size() == 1 && inventory.streams[0].bytes.size() == 2 &&
        journal.read() == saved && records.read(1) && records.read(2), "range credit trimmed a gap");
    // Drop each probe before measuring the next one.
    auto available = [&](uint64_t bytes) { return bool(budget->reserve(facet, term, bytes)); };
    bool credited = mode == 0 || mode == 6;
    expect(available(second) == credited, "wrong startup range credit");
    expect(!available(credited ? second + 1 : 1), "returned extra startup bytes");
    budget->covered({root, {File::SMALL_LOG, 1, 1, term}});
    auto free = first + (credited ? second : 0);
    expect(available(free) && !available(free + 1), "wrong remaining charge");
  }
  reject([&] { OwnerInventory::reclaimNamespace(path, root.object.namespaceId, DeletionBasis::NONE); });
  expect(records.read(2).has_value(), "unproven namespace removal lost a record");
  auto budget = makeNodeUploadBudget(first + second + 1);
  auto hold = budget->reserve(root, term, second);
  hold->commit(2);
  hold->flushed();
  hold->expose();
  hold.reset();
  auto other = root;
  other.object.namespaceId = std::string(64, 'f');
  budget->recover(other, term, 1, first, false);
  auto pending = budget->reserve(root, term, 1);
  // A registration can restore the full debt before installing any writer.
  auto restored = makeNodeUploadBudget(first + second);
  OwnerInventory::load(path).restore(*restored);
  expect(!restored->reserve(other, term, 1), "missing restored owner debt");
  // A corrupt journal in a neighboring namespace must not be opened.
  auto unrelated = kj::Path::parse(kj::str(ownerStem(other, term).c_str(), ".recovery"));
  dir->openFile(unrelated, kj::WriteMode::CREATE)->writeAll(kj::str("broken").asBytes());
  auto reclaim = [&](DeletionBasis basis) {
    std::vector<OwnerEvidence> receipts;
    OwnerInventory::reclaimNamespace(path, root.object.namespaceId, basis, &receipts);
    return receipts;
  };
  auto settled = reclaim(DeletionBasis::NAMESPACE);
  expect(dir->openFile(unrelated)->readAllText() == "broken", "changed unrelated owner journal");
  reject([&] { OwnerInventory::load(path); });  // Startup still checks every namespace.
  dir->remove(unrelated);
  auto closed = journal.read();
  expect(settled == std::vector<OwnerEvidence>{closed}, "wrong terminal receipt");
  restored->reclaimed(settled.front());
  expect(bool(restored->reserve(other, term, first + second)), "restored account retained trimmed debt");
  reject([&] { budget->reclaimed(saved); });
  reject([&] { budget->reclaimed(closed); });
  pending.reset();
  expect(!budget->reserve(other, term, second), "premature upload credit");
  budget->reclaimed(closed);
  auto retry = reclaim(DeletionBasis::REGISTRATION_GONE);
  expect(retry == settled, "lost receipt after trimming");
  budget->reclaimed(retry.front());
  expect(budget->reserve(other, term, second + 1) && !budget->reserve(root, term, 1),
      "deleted stream still charged or accepting");
  expect(!budget->reserve(other, term, second + 2), "released a neighbor's upload charge");
  expect(closed.deletion == DeletionBasis::NAMESPACE && closed.settled == 2 &&
      !records.read(1) && !records.read(2), "deleted namespace retained owner debt");
  // A terminal watermark alone cannot cover a missing final facet admission.
  RecoveryJournal child(*dir, facet, term);
  child.registered(space);
  child.settle(1, DeletionBasis::NAMESPACE);
  reject([&] { reclaim(DeletionBasis::NAMESPACE); });
  // Departure needs no live receipt and can still skip this settled journal.
  OwnerInventory::reclaimNamespace(path, root.object.namespaceId, DeletionBasis::NAMESPACE);
  expect(child.read().settled == 1 && !child.read().exposed, "departure invented an admission");
}

void inventory(const kj::Directory& stack, const std::filesystem::path& path) {
  auto load = [&] { return OwnerInventory::load(path); };
  expect(load().streams.empty(), "new stack owes owner bytes");
  auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  TermRecord previous{{space.namespaceId, shard}, term, {"owner", 1}, "original",
      std::string(32, 'a'), {}, 0};
  auto ticket = std::make_shared<const Member>(previous.owner);
  auto capture = [&] { OwnerReceiptNames names; return FrozenOwnerIndex(path, {*ticket, ticket, space, previous, {}}, names); };
  reject([&] { capture(); });
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  reject([&] { capture(); });
  OwnerFiles records(*dir, root, term, shard);
  RecoveryJournal journal(*dir, root, term);
  journal.registered(space);
  expect(!capture().page(previous, 0).total, "prepared stream already holds data");
  Commit entry{root, shard, term, 1, 0, 1, {0, 512, std::string(536, 'a')}};
  records.append(entry);
  auto recordName = [&](std::string_view suffix) {
    for (auto& file: dir->listNames()) {
      if (std::string_view(file.begin(), file.size()).ends_with(suffix)) return kj::Path::parse(file);
    }
    KJ_FAIL_REQUIRE("no such local record");
  };
  auto marker = recordName(".recovery");
  auto journalFile = dir->openFile(marker, kj::WriteMode::MODIFY);
  auto before = journalFile->readAllBytes();
  dir->remove(marker);
  reject([&] { load(); });
  auto restore = [&](const auto& name, const auto& bytes) {
    dir->openFile(name, kj::WriteMode::CREATE | kj::WriteMode::MODIFY)->writeAll(bytes);
  };
  restore(marker, before);
  // Simulate a lost reply after saving coverage but before unlinking.
  journal.published({root, {File::SMALL_LOG, 1, 1, term}});
  expect(load().streams.empty(), "double-billed a covered file");
  auto covered = capture();
  auto first = covered.page(previous, 0);
  expect(first.total == 1 && first.streams.at(0).through == 1 &&
      first.streams.at(0).database == root, "lost published stream at handover");
  auto replaced = previous;
  replaced.nonce = std::string(32, 'c');
  reject([&] { covered.page(replaced, 0); });
  reject([&] { covered.page(previous, 1); });
  kj::Array<kj::byte> atTwo;
  for (uint64_t n: {2, 3}) {
    if (n == 3) atTwo = dir->openFile(marker)->readAllBytes();
    entry.number = n;
    entry.preChecksum = n - 1;
    entry.postChecksum = n;
    entry.payload.frames.assign(n * 536, 0);
    for (uint64_t i = 0; i < n; ++i) entry.payload.frames[i * 536 + 3] = char(i + 1);
    entry.payload.frames[(n - 1) * 536 + 7] = char(n);
    records.append(entry);
  }
  auto two = recordName("-2.commit"), three = recordName("-3.commit");
  auto middle = dir->openFile(two)->readAllBytes();
  auto last = dir->openFile(three)->readAllBytes();
  // A loss of power can take any of the records that were not flushed yet.
  auto left = [&](size_t count) {
    auto found = load();
    expect((found.streams.empty() ? 0 : found.streams.front().bytes.size()) == count &&
        journal.read().exposed == 1 + count && !dir->exists(three), "went on behind a lost record");
    std::filesystem::remove_all(path / OwnerFiles::SUPERSEDED);
    restore(two, middle);
    restore(three, last);
  };
  dir->remove(two);
  left(0);
  dir->remove(three);
  left(1);
  last[210] ^= 1;
  restore(three, last);
  last[210] ^= 1;
  left(1);
  dir->openFile(three, kj::WriteMode::MODIFY)->truncate(100);
  left(1);
  auto misnamed = kj::Path::parse("orphan-01.commit");
  restore(misnamed, last);
  reject([&] { load(); });
  dir->remove(misnamed);
  auto after = dir->openFile(marker)->readAllBytes();
  restore(marker, atTwo);
  auto interrupted = load();
  expect(interrupted.streams.size() == 1 && interrupted.streams.front().bytes.size() == 2,
      "ignored a record not yet marked exposed");
  auto interruptedIndex = capture();
  expect(interruptedIndex.page(previous, 0).streams.at(0).through == 3 &&
      covered.page(previous, 0).streams.at(0).through == 1, "lost install before watermark");
  // In a term with partners a loss of power can empty the position. They
  // have the records, and the node starts without its own.
  dir->openFile(marker, kj::WriteMode::MODIFY)->truncate(0);
  expect(load().streams.empty() && !dir->exists(marker) && !dir->exists(two) && !dir->exists(three),
      "kept records without a position");
  // Neither is gone for good.
  expect(std::ranges::distance(std::filesystem::directory_iterator(
      std::filesystem::directory_iterator(path / OwnerFiles::SUPERSEDED)->path())) == 2, "did not set them aside");
  std::filesystem::remove_all(path / OwnerFiles::SUPERSEDED);
  restore(marker, after);
  restore(two, middle);
  restore(three, last);

  RecoveryJournal closed(*dir, facet, term);
  closed.registered(space);
  closed.settle(1, DeletionBasis::FACET);
  reject([&] { capture(); });  // A deletion receipt alone cannot supply the admission bound.
  auto cold = load();
  expect(cold.streams.size() == 2, "lost retained owner or zero-debt fence");
  auto& live = cold.streams.front();
  expect(live.evidence == journal.read() && live.shard == shard &&
      live.bytes == std::vector<uint64_t>{middle.size(), last.size()}, "wrong startup debt");
  auto total = middle.size() + last.size();
  auto budget = makeNodeUploadBudget(total + 1);
  cold.restore(*budget);
  expect(!budget->reserve(facet, term, 1) && !budget->reserve(root, term, 2) &&
      budget->reserve(root, term, 1) != nullptr, "did not restore charges and terminal fence");
  expect(kj::runCatchingExceptions([&] {
    budget->recover(root, term, 2, middle.size(), false, RecoveryExposure::NEVER_EXPOSED);
  }) != kj::none, "assumed non-exposure after restart");
  budget->covered({root, {File::SMALL_LOG, 2, 2, term}});
  expect(!budget->reserve(root, term, middle.size() + 2) &&
      budget->reserve(root, term, middle.size() + 1) != nullptr, "wrong credit after startup");
  // Two individually valid records from incompatible histories.
  auto branch = stack.openSubdir(kj::Path({"other"}), kj::WriteMode::CREATE);
  auto fork = [&](uint32_t branchShard, Term branchTerm) {
    RecoveryJournal other(*branch, root, branchTerm);
    other.registered(space);
    other.published({root, {File::SMALL_LOG, 1, 2, branchTerm}});
    auto different = entry;
    different.shard = branchShard;
    different.term = branchTerm;
    return different;
  };
  auto bad = fork(shard, term);
  ++bad.preChecksum;
  OwnerFiles(*branch, root, term, shard).append(bad);
  restore(three, branch->openFile(three)->readAllBytes());
  reject([&] { load(); });
  branch->remove(three);
  branch->remove(marker);
  bad = fork(shard + 1, term);
  OwnerFiles(*branch, root, term, shard + 1).append(bad);
  restore(three, branch->openFile(three)->readAllBytes());
  reject([&] { load(); });
  restore(three, last);
  expect(load().streams.size() == 2, "lost retained owners after repair");
}

void frozen(const kj::Directory& stack, const std::filesystem::path& path, kj::WaitScope& wait) {
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  auto space = Reader{}.record;
  auto shard = shardOf(root.object.objectId, space.shards);
  TermRecord old{{space.namespaceId, shard}, term, {"owner", 1}, "original",
      std::string(32, 'c'), {}, 0};
  // The root owes a publication. All but one of its facets were evicted
  // after publication. Close the last one with an independent position.
  RecoveryJournal rootJournal(*dir, root, term);
  rootJournal.registered(space);
  OwnerFiles live(*dir, root, term, shard);
  live.append({root, shard, term, 1, 0, 1, {0, 512, std::string(536, 'a')}});
  for (uint32_t number = 1; number <= 34; ++number) {
    Database db{root.object, number};
    RecoveryJournal journal(*dir, db, term);
    journal.registered(space);
    if (db == facet) {
      journal.endsAt(5);
      journal.settle(5, DeletionBasis::FACET);
    } else {
      journal.published({db, {File::SMALL_LOG, 1, 1, term}});
    }
  }
  // A registration without a first write and an older term with the
  // same database numbers do not extend this roster.
  RecoveryJournal(*dir, {root.object, 35}, term).registered(space);
  Term prior{term - 1};
  RecoveryJournal earlier(*dir, root, prior);
  earlier.registered(space);
  earlier.published({root, {File::SMALL_LOG, 1, 9, prior}});
  auto ticket = std::make_shared<const Member>(Member{"owner", 2});
  OwnerIndexJob job{*ticket, ticket, space, old, {}};
  auto run = [&] { return runIndex(path, job); };
  auto result = run();
  auto& index = *result.index;
  auto a = index.page(old, 0), b = index.page(old, 32);
  expect(a.total == 35 && b.total == a.total && a.streams.size() == 32 && b.streams.size() == 3 &&
      a.streams.front().database.number == 34 && b.streams.back().database == root &&
      a.streams.back().database == facet && a.streams.back().through == 5, "incomplete frozen index");
  job.read = OwnerIndexJob::Read{result.index, root, prior};
  reject([&] { run(); });
  job.read = OwnerIndexJob::Read{result.index, {root.object, 35}, term};
  reject([&] { run(); });
  job.read = OwnerIndexJob::Read{result.index, root, term};
  ++job.space.createdUnixMs;
  reject([&] { run(); });
  job.space = space;
  ++job.previous.owner.nodeEpoch;
  reject([&] { run(); });
  job.previous = old;
  job.previous.owner.nodeId = "other";
  reject([&] { run(); });
  job.previous = old;
  ++job.owner.nodeEpoch;
  reject([&] { run(); });
  job.owner = *ticket;
  auto other = std::make_shared<const Member>(*ticket);
  job.registration = other;
  reject([&] { run(); });
  job.registration = ticket;
  bool marked = true, interrupted = false;
  Database drained{root.object, 4};
  unsigned reads = 0;
  Handover verify{space.shards,
    [&](TermRecord record, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
      return std::optional{index.page(record, offset)};
    },
    [&](Database db, Term epoch) -> kj::Promise<OwnerEvidence> {
      ++reads;
      job.read = OwnerIndexJob::Read{result.index, db, epoch};
      return run().evidence.value();
    },
    [&](std::string name) -> kj::Promise<bool> {
      return (marked && name == key(FacetKey{facet, true})) ||
          (interrupted && name == key(FacetKey{drained, true}));
    }};
  reject([&] { verify.verify(old).wait(wait); });
  live.published({root, {File::SMALL_LOG, 1, 1, term}}, 0);
  marked = false;
  reject([&] { verify.verify(old).wait(wait); });
  marked = true;
  reads = 0;
  verify.verify(old).wait(wait);
  expect(reads == 35, "skipped frozen stream");

  // The permanent mark landed after publication but the owner stopped
  // before saving its settlement. Require the exact file-worker receipt.
  interrupted = true;
  reject([&] { verify.verify(old).wait(wait); });
  RecoveryJournal drainedJournal(*dir, drained, term);
  unsigned attempts = 0;
  verify.settlePublishedFacet = [&](FacetKey mark, Term epoch) -> kj::Promise<OwnerEvidence> {
    expect(mark == FacetKey{drained, true} && epoch == term, "settled a different facet");
    if (++attempts == 1) {
      auto wrong = drainedJournal.read();
      wrong.settled = 1;
      wrong.deletion = DeletionBasis::FACET;
      ++wrong.term;
      return wrong;
    }
    OwnerFileJob save{*ticket, ticket, space, drained, term, shard, mark};
    auto reply = save.run(path);
    save.verify(reply);
    return reply.evidence;
  };
  reject([&] { verify.verify(old).wait(wait); });
  verify.verify(old).wait(wait);
  verify.verify(old).wait(wait);
  auto saved = drainedJournal.read();
  expect(attempts == 2 && saved.settled == 1 && saved.published == 1 &&
      saved.deletion == DeletionBasis::FACET, "lost or repeated marked facet settlement");
  interrupted = false;
  reject([&] { verify.verify(old).wait(wait); });
  job.read.reset();
  auto different = job;
  different.space.namespaceId = std::string(64, 'f');
  reject([&] { OwnerReceiptNames names; FrozenOwnerIndex(path, different, names); });
  auto changed = old;
  ++changed.owner.nodeEpoch;
  reject([&] { index.page(changed, 0); });

  // A durable fifth record beyond an apparent settlement at four wins,
  // even if its exposure update never ran.
  Database torn{root.object, 36};
  RecoveryJournal journal(*dir, torn, term);
  journal.registered(space);
  journal.published({torn, {File::SMALL_LOG, 1, 4, term}});
  journal.settle(4, DeletionBasis::FACET);
  auto stem = databasePrefix(torn);
  std::replace(stem.begin(), stem.end(), '/', '-');
  auto name = stem + termDigits(term) + "-5.commit";
  journal::install(*dir, kj::Path::parse(name.c_str()),
      {torn, shard, term, 5, 4, 5, {0, 512, std::string(536, 'b')}}, {}, true);
  reject([&] { run(); });
  job.read = OwnerIndexJob::Read{result.index, root, term};
  ticket.reset();
  reject([&] { run(); });
}

void laterTerm(const kj::Directory& dir) {
  Database db{facet.object, 10};
  FileKey cut{db, {File::CUT, 10, 10, term}};
  File snapshot{File::SNAPSHOT, 1, 7, 4};
  File log{File::SMALL_LOG, 7, 9, 6};
  File late{File::SMALL_LOG, 9, 11, 6};
  auto recover = [&](Database scope, std::vector<File> files) {
    std::vector<ListedObject> capture;
    for (const auto& file: files) {
      capture.push_back({key(FileKey{scope, file}), 20, "\"etag\"", 64, 30});
    }
    std::ranges::sort(capture, {}, &ListedObject::key);
    return VerifiedHistory::resolve(scope, capture, [&](const FileKey& id, const ListedObject&) {
      expect(id.file != late, "late file at the cut was replayed");
      return AppliedFile{{true, id.file.start - 1, id.file.end, id.file.end}, 512, 1, 1};
    });
  };
  RecoveryJournal journal(dir, db, term);
  auto rejectPlan = [&](auto result) {
    auto& history = std::get<VerifiedHistory>(result);
    reject([&] { journal.inherit(cut, history); });
    expect(!journal.read().published, "accepted unrelated history");
  };
  auto gap = [&](std::vector<File> files) {
    expect(std::get<ReadFailure>(recover(db, std::move(files))).reason == ReadFailure::GAP,
        "missing publication at cut");
  };
  gap({cut.file});
  gap({cut.file, snapshot});
  gap({cut.file, snapshot, {File::SMALL_LOG, 9, 9, 6}});
  rejectPlan(recover(root, {cut.file, snapshot, log}));
  rejectPlan(recover(db, {snapshot, log}));
  auto wrong = cut.file;
  wrong.previousCut = Term{3};
  rejectPlan(recover(db, {wrong, snapshot, log}));
  rejectPlan(recover(db, {cut.file, snapshot, log, {File::SMALL_LOG, 10, 10, term}}));
  auto future = log;
  future.term = term;
  rejectPlan(recover(db, {cut.file, snapshot, future}));
  auto history = std::get<VerifiedHistory>(recover(db, {cut.file, snapshot, log, late}));
  expect(history.plan().excluded.size() == 1 && history.plan().excluded.front().file == late &&
      history.checksum() == 9, "wrong prefix at cut");
  journal.inherit(cut, history);
  expect(journal.read().published == 9, "credited a position across the cut");
  journal.published({db, {File::SMALL_LOG, 10, 10, term}});
  journal.inherit(cut, history);
  expect(journal.read().published == 10, "later term lost its published prefix");
}

void publishedPrefix(const kj::Directory& dir) {
  Database db{facet.object, 9};
  struct Suffix { Database database; Term term; uint64_t first, last; } suffix{db, term, 2, 2};
  struct Prefix {
    std::optional<FacetKey> permanentMark;
    bool alreadyCovered = true;
  };
  Prefix deleted{FacetKey{db, true}};
  RecoveryJournal journal(dir, db, term);
  journal.endsAt(1);
  expect(!journal.retained(suffix, deleted).alreadyCovered, "exposure proved publication");
  reject([&] { journal.published({root, {File::SMALL_LOG, 1, 1, term}}); });
  reject([&] { journal.published({db, {File::SMALL_LOG, 1, 1, 6}}); });
  reject([&] { journal.published({db, {File::SMALL_LOG, 2, 2, term}}); });
  reject([&] { journal.published({db, {File::CUT, 1, 1, term}}); });
  journal.published({db, {File::SMALL_LOG, 1, 1, term}});
  RecoveryJournal reopened(dir, db, term);
  expect(!reopened.retained(suffix, Prefix{}).alreadyCovered, "live coverage used a deletion shortcut");
  expect(!reopened.retained(suffix, Prefix{FacetKey{db, false}}).alreadyCovered, "registration as deletion");
  expect(!reopened.retained(suffix, Prefix{FacetKey{facet, true}}).alreadyCovered, "wrong deleted number");
  RecoveryJournal beforeFirst(dir, root, Term{10});
  expect(!beforeFirst.retained(Suffix{root, 10, 1, 1}, Prefix{FacetKey{root, true}}).alreadyCovered,
      "root has no facet mark");
  expect(reopened.retained(suffix, deleted).alreadyCovered, "lost partner publication after sweep");
  reopened.endsAt(2);
  reject([&] { reopened.retained(suffix, Prefix{}); });
}

// An independent partner may answer during persistence, between attempts
// or during the retry. The terminal decision cannot mask that receipt or
// allow any more bytes to be charged to the old stream.
void lateCoverage(const kj::Directory& dir, kj::WaitScope& wait) {
  Database db{facet.object, 20};
  Database other{{std::string(64, 'c'), db.object.objectId}, 0};
  Fixture f(dir, db);
  f.deleted = f.lose = true;
  f.journal.endsAt(4);
  RecordBorrows borrows;
  auto recovery = f.bind(borrows);
  auto budget = makeNodeUploadBudget(40);
  for (uint64_t n = 1; n <= 4; ++n) budget->recover(db, term, n, 10, true);
  auto available = [&](uint64_t amount) {
    expect(!budget->reserve(db, term, 1), "reopened a closed owner");
    auto hold = budget->reserve(other, term, amount);
    expect(hold && !budget->reserve(other, term, 1), "wrong independent refund");
  };
  auto deliver = [&](uint64_t number) {
    FileKey answer{db, {File::SMALL_LOG, number, number, term}};
    recovery.covered(*budget, answer).wait(wait);
    recovery.covered(*budget, answer).wait(wait);
    auto saved = RecoveryJournal(dir, db, term).read();
    expect(saved.published == number && saved.settled == 4 && saved.exposed == 4 &&
        saved.deletion == DeletionBasis::FACET, "coverage lost the terminal fence");
    available(10 * number);
  };
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.reply = [&] { return kj::mv(gate.promise); };
  auto first = budget->settleDeleted(db, term, recovery);
  expect(!first.poll(wait) && f.facets == 1 && f.saves == 1 && borrows.closed(), "save did not wait");
  deliver(1);
  expect(!first.poll(wait), "receipt finished deletion");
  gate.fulfiller->fulfill();
  reject([&] { first.wait(wait); });
  deliver(2);
  f.lose = false;
  auto retry = kj::newPromiseAndFulfiller<void>();
  f.reply = [&] { return kj::mv(retry.promise); };
  auto again = budget->settleDeleted(db, term, recovery);
  expect(!again.poll(wait) && f.saves == 2 && f.facets == 1, "did not retry persisted decision");
  deliver(3);
  reject([&] { recovery.covered(*budget, {db, {File::SMALL_LOG, 4, 5, term}}).wait(wait); });
  available(30);
  retry.fulfiller->fulfill();
  expect(again.wait(wait), "settlement failed");
  available(40);
}

void restartFence(const kj::Directory& dir, kj::WaitScope& wait) {
  Database db{facet.object, 15};
  struct Budget {
    std::vector<FileKey> files;
    std::optional<Stream> closed;
    bool blocked = false;
    unsigned retries = 0;
    void covered(FileKey accepted) { files.push_back(accepted); }
    void recoverDeletion(Stream target) { closed = target; }
    kj::Promise<bool> settleDeleted(Database database, Term epoch, Recovery& io) {
      ++retries;
      expect(closed && closed->database == database && closed->term == epoch, "no exact fence");
      if (blocked) co_return false;
      co_await io.fence(database, epoch);
      auto proof = co_await io.prove(*closed);
      co_await io.persist(*closed, proof);
      co_return true;
    }
  };
  FileKey first{db, {File::SMALL_LOG, 1, 1, term}};
  FileKey last{db, {File::SMALL_LOG, 2, 2, term}};
  {
    Fixture f(dir, db);
    f.deleted = f.lose = true;
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.lookup = [&] { return kj::mv(gate.promise); };
    Budget budget;
    RecordBorrows loans;
    auto guard = loans.borrow();
    auto recovery = f.bind(loans);
    expect(!recovery.restoreDeletion(budget).wait(wait) && !budget.closed, "sealed a live stream");
    auto closing = recovery.fence(db, term);
    expect(!closing.poll(wait), "ignored loan");
    recovery.covered(budget, first).wait(wait);
    guard.reset();
    closing.wait(wait);
    Stream endpoint{db, term, 2};
    auto pending = recovery.prove(endpoint);
    expect(!pending.poll(wait) && f.facets == 1, "missing mark lookup");
    for (FileKey wrong: {FileKey{facet, last.file}, FileKey{db, {File::SMALL_LOG, 2, 2, 8}},
                         FileKey{db, {File::CUT, 2, 2, term}}}) {
      reject([&] { recovery.covered(budget, wrong).wait(wait); });
    }
    recovery.covered(budget, last).wait(wait);
    expect(budget.files == std::vector<FileKey>{first, last} && f.journal.read().published == 2 &&
        !f.saves && !pending.poll(wait), "coverage waited for deletion or crossed streams");
    gate.fulfiller->fulfill();
    auto proof = pending.wait(wait);
    reject([&] { recovery.persist(endpoint, proof).wait(wait); });
  }
  Fixture restarted(dir, db);
  Budget empty;
  RecordBorrows loans;
  auto recovery = restarted.bind(loans);
  // A crossed worker callback may have the right terminal position and
  // permanent mark basis while referring to a different stream.
  for (auto other: {RecoveryJournal(dir, Database{db.object, 16}, term),
                    RecoveryJournal(dir, db, Term{term + 1})}) {
    other.settle(2, DeletionBasis::FACET);
    restarted.redirected = other.read();
    reject([&] { recovery.restoreDeletion(empty).wait(wait); });
    expect(!empty.closed && !empty.retries, "restored a different deletion");
  }
  restarted.redirected.reset();
  empty.blocked = true;
  reject([&] { recovery.restoreDeletion(empty).wait(wait); });
  empty.blocked = false;
  expect(recovery.restoreDeletion(empty).wait(wait) && empty.closed && empty.closed->database == db &&
      empty.closed->term == term && empty.closed->through == 2 && empty.retries == 2 && empty.files.empty() &&
      restarted.saves == 1 && !restarted.facets && loans.closed(), "lost zero-debt fence");
}
}  // namespace

void replaced(const kj::Directory& stack, const std::filesystem::path& path) {
  auto dir = stack.openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  const auto space = Reader{}.record;
  const auto shard = shardOf(root.object.objectId, space.shards);
  const Term next{9}, last{12};
  auto file = [&](const Database& db, Term t, const char* suffix = ".recovery") {
    return kj::Path::parse((ownerStem(db, t) + suffix).c_str());
  };
  auto receipt = [&](uint32_t number, Term t) { return kj::Path::parse(receiptName({space.namespaceId, number}, t).c_str()); };
  auto put = [&](kj::Path name, const char* body) { dir->openFile(name, kj::WriteMode::CREATE)->writeAll(kj::StringPtr(body)); };
  auto covered = [&](const Database& db, Term t) {
    RecoveryJournal journal(*dir, db, t);
    journal.registered(space);
    journal.published({db, {File::SMALL_LOG, 1, 4, t}});
  };
  // In either order of the names.
  auto sweep = [&] {
    std::vector<std::string> names;
    for (auto& name: dir->listNames()) names.push_back(name.cStr());
    std::ranges::sort(names);
    size_t removed = 0;
    for (bool back: {false, true}) {
      if (back) std::ranges::reverse(names);
      ReplacedRecords found;
      for (auto& name: names) found.observe(name);
      auto older = found.take();
      if (!back) for (auto& item: older) {
        expect(item.term < item.later, "replaced by an earlier term");
      } else for (auto& item: older) removed += ReplacedRecords::removable(*dir, item) && dir->tryRemove(kj::Path::parse(item.name().c_str()));
    }
    return removed;
  };
  const Database busy{root.object, 4}, settled{root.object, 5}, indexed{root.object, 6}, unready{root.object, 7},
      alone{root.object, 8}, owing{root.object, 9};
  for (auto t: {term, next, last}) covered(root, t);
  // The bucket lacks a record of the earlier term.
  RecoveryJournal(*dir, busy, term).registered(space);
  Commit entry{busy, shard, term, 1, 0, 1, {0, 512, std::string(536, 'a')}};
  OwnerFiles(*dir, busy, term, shard).append(entry);
  covered(busy, next);
  covered(settled, term);
  RecoveryJournal(*dir, settled, term).settle(4, DeletionBasis::FACET);
  covered(settled, next);
  covered(indexed, term);
  covered(indexed, next);
  put(file(indexed, term, ".ranges"), "x");
  covered(unready, term);
  put(file(unready, next), "");
  covered(alone, term);
  // It says that a record left the owner, and there is no file of it.
  covered(owing, term);
  RecoveryJournal(*dir, owing, term).endsAt(5);
  covered(owing, next);
  put(receipt(3, term), "1used");
  put(receipt(3, next), "0proposed");
  put(receipt(3, last), "1used");
  put(receipt(4, term), "1used");
  put(receipt(5, term), "1used");
  put(receipt(5, next), "0proposed");
  // The later file was there for the walk and is gone since.
  for (auto [name, suffix]: {std::pair(ownerStem(alone, term), ".recovery"),
      std::pair(std::string(receipt(4, term).toString().cStr()), ".holder")}) {
    auto stream = name.substr(0, name.rfind('-') + 1);
    expect(!ReplacedRecords::removable(*dir, {stream, suffix, term, next}), "removed without a later term");
  }
  {
    ReplacedRecords found;
    for (auto& name: dir->listNames()) found.observe(name.cStr());
    unsigned refused = 0;
    for (auto& item: found.take()) try {
      if (ReplacedRecords::removable(*dir, item)) dir->remove(kj::Path::parse(item.name().c_str()));
    } catch (const kj::Exception&) {
      ++refused;  // of the empty file, which only a start can judge
    }
    expect(refused == 1, "judged an empty journal");
  }
  expect(!dir->exists(file(root, term)) && !dir->exists(file(root, next)) && dir->exists(file(root, last)),
      "kept a replaced journal or lost the latest one");
  expect(dir->exists(file(busy, term)) && dir->exists(file(busy, term, "-1.commit")) && dir->exists(file(busy, next)),
      "removed the journal of a record that is not in the bucket");
  expect(dir->exists(file(settled, term)) && dir->exists(file(indexed, term)) && dir->exists(file(unready, term)) &&
      dir->exists(file(alone, term)) && dir->exists(file(owing, term)), "removed a journal that is still needed");
  expect(!dir->exists(receipt(3, term)) && dir->exists(receipt(3, next)) && dir->exists(receipt(3, last)) &&
      dir->exists(receipt(4, term)), "wrong receipts removed");
  // The proposal can be lost. Then this is the receipt of the last term that served.
  expect(dir->exists(receipt(5, term)) && dir->exists(receipt(5, next)), "a proposal replaced a used receipt");
  dir->remove(file(unready, next));
  expect(!sweep(), "removed something later");
  // The record reaches the bucket. Its file goes before the journal does.
  RecoveryJournal(*dir, busy, term).published({busy, {File::SMALL_LOG, 1, 1, term}});
  expect(!sweep() && dir->exists(file(busy, term)), "left a record without its journal");
  dir->remove(file(busy, term, "-1.commit"));
  expect(sweep() == 1 && !dir->exists(file(busy, term)), "kept the journal of an uploaded record");
  // A start finds a complete directory. The latest term can still prove what it held.
  expect(OwnerInventory::load(path).streams.size() == 1, "a start lost the settled stream");
  TermRecord holder{{space.namespaceId, shard}, last, {"owner", 1}, "original", std::string(32, 'a'), {}, 0};
  auto ticket = std::make_shared<const Member>(holder.owner);
  OwnerReceiptNames listed;
  expect(FrozenOwnerIndex(path, {*ticket, ticket, space, holder, {}}, listed).page(holder, 0).total == 1,
      "the latest term lost its roster");
}

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  readJournalFixtures();
  auto temp = (std::filesystem::temp_directory_path() / "owner-recovery-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto dir = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(temp.c_str()), kj::WriteMode::MODIFY);
  records(std::filesystem::path(temp) / "records", *dir->openSubdir(kj::Path({"records", "owner-records"}),
      kj::WriteMode::CREATE | kj::WriteMode::CREATE_PARENT));
  inspections(*dir->openSubdir(kj::Path({"inspections"}), kj::WriteMode::CREATE), wait);
  unwritten(*dir->openSubdir(kj::Path({"unwritten"}), kj::WriteMode::CREATE),
      std::filesystem::path(temp) / "unwritten");
  stoppedTrim(*dir->openSubdir(kj::Path({"trim"}), kj::WriteMode::CREATE),
      std::filesystem::path(temp) / "trim");
  recordsTogether(*dir->openSubdir(kj::Path({"together"}), kj::WriteMode::CREATE));
  publishedFacet(*dir->openSubdir(kj::Path({"deleted"}), kj::WriteMode::CREATE),
      std::filesystem::path(temp) / "deleted");
  settledInstall(*dir->openSubdir(kj::Path({"installed"}), kj::WriteMode::CREATE),
      std::filesystem::path(temp) / "installed", wait);
  retainedSizes(*dir->openSubdir(kj::Path({"sizes"}), kj::WriteMode::CREATE),
      std::filesystem::path(temp) / "sizes");
  rangeCredits(*dir->openSubdir(kj::Path({"ranges"}), kj::WriteMode::CREATE),
      std::filesystem::path(temp) / "ranges");
  replaced(*dir->openSubdir(kj::Path({"replaced"}), kj::WriteMode::CREATE),
      std::filesystem::path(temp) / "replaced");
  inventory(*dir, temp);
  frozen(*dir->openSubdir(kj::Path({"frozen"}), kj::WriteMode::CREATE),
      std::filesystem::path(temp) / "frozen", wait);
  offline(*dir, wait);
  settlement(*dir, facet, wait);
  settlement(*dir, root, wait);
  lateBorrow(wait);
  publishedPrefix(*dir);
  restartFence(*dir, wait);
  lateCoverage(*dir, wait);
  laterTerm(*dir);
}
