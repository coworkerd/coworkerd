#pragma once

#include "keys.h"
#include "state/namespaces.h"

#include <kj/debug.h>
#include <kj/filesystem.h>

#include <functional>
#include <memory>
#include <utility>
#include <variant>

namespace coworkerd::data {

class VerifiedHistory;
class ShardOpenings;

// Local evidence for one immutable (database, term) stream. Coverage is
// independent of confirmation, possible exposure and terminal settlement.
enum class DeletionBasis { NONE, FACET, NAMESPACE, REGISTRATION_GONE, SUPERSEDED };
struct OwnerEvidence {
  Database database;
  Term term;
  void requireStream(const Database& expected, Term epoch) const {
    KJ_REQUIRE(database == expected && term == epoch, "different recovery evidence stream");
  }
  bool registered = false;
  uint64_t exposed = 0, published = 0, settled = 0;
  DeletionBasis deletion = DeletionBasis::NONE;
  bool operator==(const OwnerEvidence&) const = default;
};

// Only a completed section 3 replay under an open successor can create
// this request. Carry the exact expected receipt across the worker queue.
class SelectedOwnerCut {
public:
  static SelectedOwnerCut verify(const VerifiedHistory&, Term serving, const ShardOpenings& holder,
      OwnerEvidence prefix, uint64_t last, std::optional<File> higherSnapshot = {});
  const OwnerEvidence& receipt() const { return expected; }

private:
  explicit SelectedOwnerCut(OwnerEvidence expected): expected(std::move(expected)) {}
  OwnerEvidence expected;
};

// Serialize operations on the log file worker. The directory is private to
// the node and survives cache eviction and remote namespace cleanup.
class RecoveryJournal {
public:
  RecoveryJournal(const kj::Directory&, Database, Term);
  // Every record in the directory can have left the owner. Its position is
  // not written for each of them: the files tell how far they go.
  OwnerEvidence read() const;
  // As last written, without a look at the records after it.
  OwnerEvidence saved() const;
  void registered(const state::NamespaceRegistration&);
  // The last record that is there and usable, found at startup.
  void endsAt(uint64_t position, bool flush = true);
  // Only an accepted, independently verified publication, including a
  // partner upload. A flush acknowledgement has no FileKey.
  void published(const FileKey&, bool flush = true);
  // Seed a later term from the selected and verified snapshot/log chain
  // at its cut. Neither the cut alone nor a local position proves coverage.
  void inherit(const FileKey& cut, const VerifiedHistory&);
  // Install the namespace registration and verified prefix together.
  // Even the first durable image must be usable during shard handover.
  // Under continuous ownership the original cut can predate the term
  // or have been replaced by a covering snapshot.
  void reopen(const state::NamespaceRegistration&, const FileKey& answered, const VerifiedHistory&);
  void settle(uint64_t through, DeletionBasis);
  void settle(const SelectedOwnerCut&);
  // Startup has independently read the last installed record of a
  // closed stream. Keep its bound before reclaiming the only copy.
  void preserveAdmission(uint64_t number);

  // For SuffixRecovery::retainedPrefix after fencing. Even if no file
  // remains, a verified publication can establish the preceding prefix.
  template <class Suffix, class Prefix>
  Prefix retained(const Suffix& suffix, Prefix proof) const {
    KJ_REQUIRE(suffix.database == database && suffix.term == term && suffix.first &&
        suffix.first <= suffix.last, "unrelated suffix");
    auto saved = read();
    KJ_REQUIRE(!saved.settled && saved.exposed < suffix.first && saved.published < suffix.first,
        "suffix may have left the owner");
    // A live stream reports individual store answers via covered().
    // Only the exact deleted facet can use historical prefix evidence.
    proof.alreadyCovered = database.number && proof.permanentMark == FacetKey{database, true} &&
        saved.published == suffix.first - 1;
    return proof;
  }

private:
  const kj::Directory& directory;
  Database database;
  Term term;
  std::string name;
  void save(const OwnerEvidence&, bool flush = true) const;
};

// On the owner event loop keep one token until the last callback using
// the bytes has returned, even after cancellation of its caller.
class RecordBorrows {
  struct Pending {
    kj::Own<kj::PromiseFulfiller<void>> empty;
    ~Pending() noexcept { if (empty->isWaiting()) empty->fulfill(); }
  };
  std::shared_ptr<Pending> pending;
  kj::ForkedPromise<void> drained{nullptr};

public:
  RecordBorrows() {
    auto pair = kj::newPromiseAndFulfiller<void>();
    drained = pair.promise.fork();
    pending.reset(new Pending{kj::mv(pair.fulfiller)});
  }
  KJ_DISALLOW_COPY_AND_MOVE(RecordBorrows);
  bool closed() const { return !pending; }
  std::shared_ptr<void> borrow() const {
    KJ_REQUIRE(pending != nullptr, "closed owner stream");
    return pending;
  }
  kj::Promise<void> close() {
    pending.reset();
    return drained.addBranch();
  }
};

// The caller retains the token through the last use of the bytes. The
// owner budget validates the recovered debit again after persistence.
template <class Budget, class Record, class Publisher>
kj::Promise<std::shared_ptr<void>> borrowRecovered(
    RecordBorrows& borrows, Budget& budget, Record record, Publisher& publisher) {
  auto token = borrows.borrow();
  auto allowed = co_await budget.prepareExposure(std::move(record), publisher);
  KJ_REQUIRE(allowed && !borrows.closed(), "recovered record unavailable");
  co_return token;
}

// Bind to a single stream. The journal callbacks run on its serialized
// worker. Stop settles or fences all writes, sends and uploads. A successful
// save includes the directory sync. Neither callback refunds any bytes.
struct SettlementHooks {
  std::function<kj::Promise<void>()> stop;
  std::function<kj::Promise<OwnerEvidence>()> load;
  std::function<kj::Promise<void>(uint64_t, DeletionBasis)> save;
  std::function<kj::Promise<bool>(std::string)> exists;
  // Persist the accepted range in the log's recovery index. Only
  // contiguous coverage advances RecoveryJournal::published.
  std::function<kj::Promise<void>(FileKey)> recordCoverage;

  void requireComplete() const {
    KJ_REQUIRE(bool(stop) && load && save && exists && recordCoverage, "incomplete owner settlement");
  }
};

// Bind the owner log's DeletionRecovery, DeletedStream, DeletionProof and
// NamespaceDeletion. Standalone builds supply only those declarations.
template <class Recovery, class Stream, class Proof, class Namespace>
class OwnerSettlement final: public Recovery {
public:
  OwnerSettlement(Database db, Term term, state::NamespaceReader& namespaces,
      RecordBorrows& borrows, SettlementHooks hooks)
      : db(std::move(db)), term(term), namespaces(namespaces), borrows(borrows),
        hooks(std::move(hooks)) {
    this->hooks.requireComplete();
  }

  // Report independent store answers even during a deletion check. The
  // budget alone decides when the last in-use bytes can be released.
  template <class Budget>
  kj::Promise<void> covered(Budget& budget, FileKey accepted) const {
    (void)key(accepted);
    KJ_REQUIRE(accepted.database == db && accepted.file.term == term &&
        accepted.file.kind != File::CUT, "not a publication for this stream");
    co_await hooks.recordCoverage(accepted);
    budget.covered(accepted);
  }

  // After importing only still-outstanding debits, before any admission.
  // The final reply may have been lost after the last debit disappeared.
  // A proven settlement permanently closes this identity even at zero debt.
  template <class Budget>
  kj::Promise<bool> restoreDeletion(Budget& budget) {
    auto saved = co_await load();
    if (!saved.settled) co_return false;
    budget.recoverDeletion(Stream{db, term, saved.settled});
    KJ_REQUIRE(co_await budget.settleDeleted(db, term, *this), "incomplete deletion recovery");
    co_return true;
  }

  // An admitted callback may still add a record during stop. The budget
  // selects the last position only once the fence and all tickets settle.
  kj::Promise<void> fence(Database database, Term epoch) override {
    KJ_REQUIRE(database == db && epoch == term, "wrong settlement identity");
    stopped = false;
    basis = DeletionBasis::NONE;
    auto drained = borrows.close();
    co_await hooks.stop();
    co_await drained;
    stopped = true;
  }

  kj::Promise<Proof> prove(Stream target) override {
    check(target);
    basis = DeletionBasis::NONE;
    auto evidence = co_await load();
    KJ_REQUIRE(target.through >= evidence.exposed && target.through >= evidence.published,
        "incomplete settlement boundary");
    KJ_REQUIRE(!evidence.settled || evidence.settled == target.through, "different persisted settlement");
    upper = target.through;
    auto id = db.object.namespaceId;
    if (evidence.settled) {
      basis = evidence.deletion;
    } else if (co_await namespaces.deleted(id)) {
      basis = DeletionBasis::NAMESPACE;
    } else if (db.number && (co_await hooks.exists(key(FacetKey{db, true})))) {
      basis = DeletionBasis::FACET;
    } else if (evidence.registered && !(co_await namespaces.registration(id))) {
      // This reader must issue a fresh GET for the exact id. Only a
      // confirmed absence returns nullopt. Never use the tenant cache.
      basis = DeletionBasis::REGISTRATION_GONE;
    } else {
      basis = DeletionBasis::NONE;
    }
    co_return proof();
  }

  kj::Promise<void> persist(Stream target, Proof confirmed) override {
    check(target);
    auto expected = proof();
    KJ_REQUIRE(basis != DeletionBasis::NONE && expected.index() == confirmed.index());
    if (auto mark = std::get_if<FacetKey>(&confirmed)) {
      KJ_REQUIRE(*mark == std::get<FacetKey>(expected));
    } else {
      auto& ns = std::get<Namespace>(confirmed);
      KJ_REQUIRE(ns.namespaceId == db.object.namespaceId &&
          ns.evidence == std::get<Namespace>(expected).evidence);
    }
    co_await hooks.save(upper, basis);
    auto saved = co_await load();
    KJ_REQUIRE(saved.settled == upper && saved.deletion == basis, "settlement not durable");
  }

private:
  Database db;
  Term term;
  state::NamespaceReader& namespaces;
  RecordBorrows& borrows;
  SettlementHooks hooks;
  uint64_t upper = 0;
  bool stopped = false;
  DeletionBasis basis = DeletionBasis::NONE;

  kj::Promise<OwnerEvidence> load() const {
    auto state = co_await hooks.load();
    state.requireStream(db, term);
    co_return state;
  }

  void check(const Stream& target) const {
    KJ_REQUIRE(stopped && target.database == db && target.term == term && target.through &&
        (!upper || target.through == upper), "unfenced or unrelated settlement");
  }
  Proof proof() const {
    switch (basis) {
      case DeletionBasis::FACET: return FacetKey{db, true};
      case DeletionBasis::NAMESPACE: return Namespace{db.object.namespaceId, Namespace::MARK};
      case DeletionBasis::REGISTRATION_GONE:
        return Namespace{db.object.namespaceId, Namespace::KNOWN_REGISTRATION_ABSENT};
      default: return {};
    }
  }
};

}  // namespace coworkerd::data
