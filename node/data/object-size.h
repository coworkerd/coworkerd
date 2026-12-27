#pragma once

#include "bucket-history.h"

#include <kj/async.h>
#include <kj/debug.h>

#include <bit>
#include <functional>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace coworkerd::data {

// The account uses currentBytes for this database and tenant usage.
// Sibling growth must leave room for recoverableBytes, inclusive of the
// current size. Outstanding reservations are accounted for separately.
struct DatabaseCharge {
  uint64_t currentBytes, recoverableBytes;
  bool operator==(const DatabaseCharge&) const = default;
};

// Size at the end of a verified history, including any committed local
// suffix. The cut position is zero until its exact name has been answered.
// A cut at 1 can establish an empty history, even without a SQLite file.
struct DatabaseSize {
  Database database;
  Term term;
  uint64_t answeredCut, through;
  uint32_t pageSize, pageCount;
  // Mandatory for a local suffix. An answered cut immediately after
  // the verified end already excludes every earlier recovery point.
  std::optional<uint64_t> recoverableBytes = std::nullopt;

  std::optional<DatabaseCharge> charge() const {
    if (!answeredCut || answeredCut - 1 > through || (!through && pageCount) ||
        pageSize < 512 || pageSize > 65536 || !std::has_single_bit(pageSize)) return {};
    auto bytes = uint64_t{pageSize} * pageCount;
    auto largest = recoverableBytes.value_or(bytes);
    if (largest < bytes) return {};
    if (answeredCut - 1 == through && largest != bytes) return {};
    if (answeredCut - 1 < through && !recoverableBytes) return {};
    return DatabaseCharge{bytes, largest};
  }
};

// Use after first open has resolved deletion and confirmed this exact cut.
// A local suffix must be accounted separately through SizeHistory.
inline DatabaseSize coldSize(const VerifiedHistory& history, const FileKey& answered, Term owner,
    uint32_t initialPageSize) {
  const auto& plan = history.plan();
  const auto& cut = answered.file;
  KJ_REQUIRE(answered.database == history.database() && cut.term == owner &&
      !plan.cutChain.empty() && plan.cutChain.front() == cut && cut.start - 1 == plan.through,
      "missing answered cut for the verified image");
  auto& end = history.boundary();
  KJ_REQUIRE((end ? end->through == plan.through : !plan.through), "unknown cold database layout");
  DatabaseSize result{answered.database, owner, cut.start, plan.through,
      end ? end->pageSize : initialPageSize, end ? end->pageCount : 0};
  KJ_REQUIRE(result.charge().has_value(), "invalid cold database size");
  return result;
}

// One stream in commit order. Start at a verified, settled position.
// On restart reconstruct the suffix in order before enabling growth.
// An older, no-larger prefix can never be the maximum while the later
// one is still possible. Keep only decreasing sizes, at most one entry
// per outstanding owner record plus the settled base.
class SizeHistory {
  struct Prefix { uint64_t through, bytes; };
  DatabaseSize size;
  std::list<Prefix> maxima;
  uint64_t floor;
  bool staged = false;

public:
  explicit SizeHistory(DatabaseSize base): size(std::move(base)), floor(size.through) {
    auto charge = size.charge();
    KJ_REQUIRE(charge.has_value() && charge->currentBytes == charge->recoverableBytes,
        "missing settled size");
    maxima.push_back({floor, charge->currentBytes});
  }
  KJ_DISALLOW_COPY_AND_MOVE(SizeHistory);
  const DatabaseSize& current() const { return size; }
  // A WAL reservation is not a commit awaiting confirmation. The same
  // cumulative proof that excludes earlier sizes also settles these writes.
  bool writesPending() const { return floor < size.through; }

  // A late answer can advance the owner log before the writer updates
  // this history. Read the same suffix maximum as confirmed() would,
  // without consuming any entry or changing the live charge. Zero held
  // bytes still counts as pending. An empty result means fully settled.
  std::optional<uint64_t> pendingShrink(uint64_t confirmedThrough) const {
    KJ_REQUIRE(confirmedThrough <= size.through, "confirmation beyond local size history");
    if (!writesPending() || confirmedThrough == size.through) return {};
    auto largest = maxima.begin();
    while (largest->through < confirmedThrough) ++largest;
    return largest->bytes - uint64_t{size.pageSize} * size.pageCount;
  }

  // The writer's process is gone and its commits past this position never
  // reached the owner's log. Return to the size that the log ends with. A
  // larger size before it that such a commit had replaced stays forgotten:
  // nothing grows here again until the whole log is in the bucket.
  void dropAfter(uint64_t through, uint32_t pageCount) {
    KJ_REQUIRE(!staged && floor <= through && through < size.through, "dropped a commit of the owner's log");
    auto bytes = uint64_t{size.pageSize} * pageCount;
    while (!maxima.empty() && (maxima.back().through > through || maxima.back().bytes <= bytes)) maxima.pop_back();
    maxima.push_back({through, bytes});
    size.through = through;
    size.pageCount = pageCount;
    size.recoverableBytes = maxima.front().bytes;
  }

  // Allocate alongside the WAL reservation. The stream outlives this
  // ticket. Retain it on an uncertain WAL outcome until the process ends.
  // Destruction before commit rolls back just this staged observation.
  class Change {
  public:
    Change(SizeHistory& history, uint32_t pageSize, uint32_t pages)
        : owner(&history), pageSize(pageSize), pages(pages) {
      KJ_REQUIRE(pageSize >= 512 && pageSize <= 65536 && std::has_single_bit(pageSize));
      KJ_REQUIRE(!owner->staged && owner->size.through != UINT64_MAX, "invalid size reservation");
      pending.push_back({owner->size.through + 1, uint64_t{pageSize} * pages});
      owner->staged = true;
    }
    KJ_DISALLOW_COPY_AND_MOVE(Change);
    ~Change() noexcept { if (owner) owner->staged = false; }

    void commit() noexcept {
      if (!owner) return;
      auto& maxima = owner->maxima;
      auto next = pending.front();
      while (!maxima.empty() && maxima.back().bytes <= next.bytes) maxima.pop_back();
      maxima.splice(maxima.end(), pending);
      owner->size.through = next.through;
      owner->size.pageSize = pageSize;
      owner->size.pageCount = pages;
      owner->size.recoverableBytes = maxima.front().bytes;
      owner->staged = false;
      owner = nullptr;
    }

  private:
    SizeHistory* owner;
    uint32_t pageSize, pages;
    std::list<Prefix> pending;
  };

  // Only the owner's cumulative recovery guarantee or a verified bucket
  // prefix can advance this floor. No individual flush or peer reply.
  bool confirmed(const Database& db, Term term, uint64_t through) {
    if (db != size.database || term != size.term || through <= floor || through > size.through)
      return false;
    floor = through;
    while (maxima.front().through < floor) maxima.pop_front();
    size.recoverableBytes = maxima.front().bytes;
    return true;
  }
};

struct ObjectSizeHooks {
  // Local, synchronous check of the original process, open term, lease
  // and verified namespace owner. Never fetch a binding in this callback.
  std::function<bool(const Object&, Term, std::string_view tenant)> current;
  // FacetRegistry::unmarked for this object only.
  std::function<kj::Promise<std::vector<Database>>(Object)> facets;
  // All local bindings, including new facets and unuploaded commits.
  std::function<std::vector<DatabaseSize>(const Object&)> local;
  // Use the shared first-open decision without starting SQLite. Resolve
  // deletion before the cut. Reject missing, pending or uncertain evidence.
  std::function<kj::Promise<DatabaseSize>(Database, Term)> cold;
  // Snapshot the namespace's cold ledger before any bucket reads. For an
  // absorbed object use this same version in restoreAbsorbedObject. Never
  // retry an uncertain restore as a new load. Preserve outstanding holds.
  std::function<uint64_t(const std::string&)> coldVersion;
  std::function<void(const Object&, std::string_view tenant, uint64_t version,
      std::map<uint32_t, DatabaseCharge>)> install;
  // Replace one preallocated pair in the same turn as commit or prefix
  // advancement. Never add the committed growth a second time. Return
  // false if the slot is absent. Like the lease check this must not throw.
  std::function<bool(const Database&, DatabaseCharge)> update;
  // Remove the exact resident or evicted charge in the same turn as
  // accepting permanent deletion and local settlement.
  std::function<void(const Database&)> remove = {};
  std::function<std::shared_ptr<void>(const Object&)> pinDeletion = {};

  void requireComplete() const {
    KJ_REQUIRE(bool(current) && facets && local && cold && coldVersion && install && update && remove && pinDeletion,
        "incomplete owner size accounting");
  }
};

// One per object on the owner's event loop. Prepare before entering the
// synchronous admission hook. All ledger updates and their notifications
// below run in the same turn, with no intervening yield.
class ObjectSize {
public:
  ObjectSize(Object object, Term term, std::string tenant, ObjectSizeHooks hooks)
      : state(std::make_shared<State>(std::move(object), term, std::move(tenant), std::move(hooks))) {}
  ObjectSize(const ObjectSize&) = delete;
  ObjectSize& operator=(const ObjectSize&) = delete;
  ~ObjectSize() noexcept(false) { state->closed = true; }

  // Concurrent callers share the scan. On failure, discard all partial
  // evidence. Reuse an answered cut through the first-open module on retry.
  kj::Promise<void> prepare() {
    return kj::evalNow([this]() -> kj::Promise<void> {
      state->check();
      if (!state->installed.empty()) return kj::READY_NOW;
      if (!state->busy) {
        state->stale = false;
        flight.emplace(kj::evalLater([s = state] { return scan(s); }).fork());
        state->busy = true;
      }
      return flight->addBranch();
    });
  }

  // For a write that found no total. Nobody else counts it again while the
  // database stays open. `flight` keeps the scan going without a waiter,
  // and a failed one starts afresh at the next write.
  void prepareAgain() { auto started = prepare(); }

  // A deleting facet blocks growth on a stale inventory. It need not
  // prevent a different database from committing without growing.
  bool current(const Database& db, Term term) const {
    return db.object == state->object && term == state->term &&
        !state->deleting.contains(db.number) && state->authorized();
  }

  // Consult only for positive growth. The guard handles over-quota
  // non-growing writes independently. No bucket access in this path.
  bool prepared(const Database& db) const {
    return db.object == state->object && state->installed.contains(db.number) && state->current();
  }

  // GrowthAccount already charges current sizes and reservations. Add
  // only the excess that another database could recover on takeover.
  // A database can reuse its own old high-water mark.
  uint64_t siblingReserve(const Database& db) const {
    KJ_REQUIRE(prepared(db), "unverified sibling sizes");
    return state->excess - state->installed.at(db.number);
  }

  // Hold through available() and reserveCommit() in one synchronous
  // turn. Absorption can race the interval after prepare() completes.
  template <class Account>
  auto pinGrowth(Account& account, const Database& db) {
    KJ_REQUIRE(prepared(db), "growth before complete accounting");
    auto pin = account.pinVerifiedObject(db.object);
    if (!pin) {
      invalidate();
      KJ_FAIL_REQUIRE("cold object requires revalidation");
    }
    return pin;
  }

  // A reservation or rollback already updated the live ledger.
  // A concurrent scan must not install an older view over that change.
  void accountingChanged() { state->stale = true; }

  // Call after a SizeHistory change alongside the live guard settlement.
  // If delivery fails, block positive growth until both sizes are known.
  void sizeChanged(const SizeHistory& history) noexcept {
    const auto& size = history.current();
    if (size.database.object != state->object || size.term != state->term) return;
    accountingChanged();
    if (state->installed.empty()) return;
    auto charge = size.charge();
    // This is the node's own ledger. A lease in doubt stops new writes
    // by itself and says nothing about sizes that are already settled.
    if (!charge || !state->installed.contains(size.database.number) ||
        !state->hooks.update || !state->hooks.update(size.database, *charge)) {
      invalidate();
      return;
    }
    auto& old = state->installed.at(size.database.number);
    auto other = state->excess - old;
    auto next = charge->recoverableBytes - charge->currentBytes;
    if (next > UINT64_MAX - other) {
      invalidate();
      return;
    }
    state->excess = other + next;
    old = next;
  }

  // Invalidate the complete result on eviction or reassignment to the
  // tenant ledger. A held scan must not reinstall a superseded total.
  void invalidate() {
    accountingChanged();
    state->installed.clear();
  }

  // Call before the new binding's first reservation, even if it has not
  // reached the registry yet.
  void bindingChanged() { invalidate(); }

  // Retain this through the last settlement, including uncertain replies.
  std::shared_ptr<void> pinDeletion() const {
    KJ_REQUIRE(state->authorized());
    return state->hooks.pinDeletion ? state->hooks.pinDeletion(state->object) : nullptr;
  }

  void deleting(const Database& db) {
    KJ_REQUIRE(db.object == state->object && db.number != 0);
    state->deleting.insert(db.number);
    bindingChanged();
  }

  // A request, lost PUT reply or an unsettled local write leaves the old
  // charge in place. Start a fresh scan only after both proofs arrive.
  void deleted(const Database& db, bool permanentMark, bool settled) {
    KJ_REQUIRE(db.object == state->object && permanentMark && settled);
    KJ_REQUIRE(state->deleting.contains(db.number));
    if (state->hooks.remove) state->hooks.remove(db);
    state->deleting.erase(db.number);
    bindingChanged();
  }

private:
  struct State {
    Object object;
    Term term;
    std::string tenant;
    ObjectSizeHooks hooks;
    std::map<uint32_t, uint64_t> installed{};
    uint64_t excess = 0;
    std::set<uint32_t> deleting{};
    bool busy = false, stale = false, closed = false;

    bool authorized() const {
      return !closed && !tenant.empty() && hooks.current(object, term, tenant);
    }
    bool current() const { return deleting.empty() && authorized(); }
    void check() const { KJ_REQUIRE(current(), "object size authority unavailable"); }
    void checkScan() const {
      check();
      KJ_REQUIRE(!stale, "object changed during size preparation");
    }
  };
  std::shared_ptr<State> state;
  std::optional<kj::ForkedPromise<void>> flight;

  static kj::Promise<void> scan(std::shared_ptr<State> s) {
    KJ_DEFER(s->busy = false);
    s->checkScan();
    const auto version = s->hooks.coldVersion(s->object.namespaceId);
    auto facets = co_await s->hooks.facets(s->object);
    s->checkScan();
    std::set<uint32_t> numbers{0};
    for (auto& db: facets) {
      KJ_REQUIRE(db.object == s->object && db.number != 0 && numbers.insert(db.number).second,
          "unrelated or duplicate facet");
    }

    std::map<uint32_t, DatabaseCharge> charges;
    uint64_t total = 0;
    auto add = [&](const DatabaseSize& size) {
      KJ_REQUIRE(size.database.object == s->object && size.term == s->term,
          "size belongs to another owner or object");
      auto charge = size.charge();
      KJ_REQUIRE(charge.has_value(), "unverified database size or recovery bound");
      KJ_REQUIRE(charge->recoverableBytes <= std::numeric_limits<uint64_t>::max() - total,
          "recoverable object size overflow");
      KJ_REQUIRE(charges.emplace(size.database.number, *charge).second, "duplicate local charge");
      total += charge->recoverableBytes;
    };
    // A local image replaces its bucket prefix. Never add both.
    for (auto& size: s->hooks.local(s->object)) {
      add(size);
      numbers.insert(size.database.number);
    }
    for (auto number: numbers) {
      if (charges.contains(number)) continue;
      s->checkScan();
      auto size = co_await s->hooks.cold({s->object, number}, s->term);
      s->checkScan();
      KJ_REQUIRE(size.database.number == number, "size belongs to another database");
      add(size);
    }
    s->checkScan();
    KJ_REQUIRE(s->hooks.coldVersion(s->object.namespaceId) == version, "cold ledger changed during scan");
    std::map<uint32_t, uint64_t> installed;
    for (auto& [number, charge]: charges) {
      total -= charge.currentBytes;
      installed.emplace(number, charge.recoverableBytes - charge.currentBytes);
    }
    s->hooks.install(s->object, s->tenant, version, std::move(charges));
    s->installed.swap(installed);
    s->excess = total;
  }
};

}  // namespace coworkerd::data
