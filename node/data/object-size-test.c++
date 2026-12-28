#include "object-size-account.h"
#include "facet-registry.h"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Object object{std::string(64, 'a'), std::string(64, 'b')};
const Object unrelated{object.namespaceId, std::string(64, 'c')};
const Database root{object, 0}, hot{object, 1}, cold{object, 2}, fresh{object, 4};
constexpr Term term{8};
constexpr uint64_t page = 4096;

void expect(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

template <typename F>
void rejected(F&& action) {
  try {
    action();
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("accepted incomplete or superseded accounting");
}

struct Fixture {
  bool live = true, tenantBound = true, listingFails = false;
  unsigned lists = 0, installs = 0, historyReads = 0;
  // The listing also contains a permanently marked number. A deletion
  // request alone still needs resolution by the cold history reader.
  std::vector<FacetKey> entries{{hot, false}, {cold, false}, {{object, 3}, false}, {{object, 3}, true}};
  std::vector<DatabaseSize> local{{root, term, 1, 2, page, 2, 2 * page}, {hot, term, 1, 3, page, 3, 3 * page}};
  uint32_t oldPages = 1;
  std::optional<uint32_t> cutPages;
  std::function<kj::Promise<void>()> answer = [] { return kj::READY_NOW; };
  std::function<void(DatabaseSize&)> alter = [](DatabaseSize&) {};
  std::map<uint32_t, DatabaseCharge> committed;
  uint64_t held = 0, version = 7;

  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor) {
    expect(prefix == facetsPrefix(object), "scanned another object");
    ++lists;
    if (listingFails && !cursor.empty()) failStorage("incomplete registry");
    auto i = cursor.empty() ? 0 : std::stoul(cursor);
    ObjectListingPage result;
    if (i < entries.size()) result.objects.push_back({key(entries[i])});
    if (i + 1 < entries.size()) result.nextToken = std::to_string(i + 1);
    co_return result;
  }
  FacetRegistry<Fixture> registry{
      *this, object, {7, std::string(32, 'a')}, [this] { return live; }};

  ObjectSizeHooks hooks() {
    return {
      [this](const Object& id, Term t, std::string_view tenant) {
        return live && tenantBound && id == object && t == term && tenant == "tenant";
      },
      [this](Object id) {
        expect(id == object, "unscoped registry");
        return registry.unmarked();
      },
      [this](const Object& id) {
        expect(id == object, "unscoped local lookup");
        return local;
      },
      [this](Database db, Term t) -> kj::Promise<DatabaseSize> {
        expect(db == cold && t == term, "opened a hot, deleted or unrelated database");
        ++historyReads;
        // Stand in for first open. A repeated call retains the chosen
        // boundary even when the first answer was lost.
        if (!cutPages) cutPages = oldPages;
        co_await answer();
        DatabaseSize result{db, t, *cutPages + 1, *cutPages, page, *cutPages};
        alter(result);
        co_return result;
      },
      [this](const std::string& ns) {
        expect(ns == object.namespaceId, "unrelated cold version");
        return version;
      },
      [this](const Object& id, std::string_view tenant, uint64_t captured,
          std::map<uint32_t, DatabaseCharge> sizes) {
        ++installs;
        expect(captured == version, "wrong cold version");
        expect(id == object && tenant == "tenant", "wrong account");
        committed.swap(sizes);
      },
      [this](const Database& db, DatabaseCharge charge) {
        auto slot = committed.find(db.number);
        if (db.object != object || slot == committed.end()) return false;
        slot->second = charge;
        return true;
      }
    };
  }
  ObjectSize sizes{object, term, "tenant", hooks()};

  uint64_t used(const Database& target = root) const {
    uint64_t result = held;
    for (auto& [number, charge]: committed) {
      result += number == target.number ? charge.currentBytes : charge.recoverableBytes;
    }
    return result;
  }

  // Admission uses the completed account and existing holds synchronously.
  bool reserve(Database db, uint64_t limit) {
    if (!sizes.prepared(db) || used(db) + page > limit) return false;
    held += page;
    sizes.accountingChanged();
    return true;
  }

  kj::Promise<bool> growingWrite(Database db, uint64_t limit) {
    co_await sizes.prepare();
    co_return reserve(db, limit);
  }
};

void takeover(kj::WaitScope& wait) {
  for (bool beforeCut: {true, false}) {
    Fixture f;
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.answer = [&] { return kj::mv(gate.promise); };
    if (beforeCut) ++f.oldPages;
    auto first = f.growingWrite(root, 8 * page);
    auto second = f.growingWrite(hot, 8 * page);
    expect(!first.poll(wait) && !second.poll(wait) && f.historyReads == 1 && f.lists == 4,
        "competing scans or premature admission");
    expect(!f.installs && !f.reserve(root, 8 * page), "growth before the cut answer");
    if (!beforeCut) ++f.oldPages;
    gate.fulfiller->fulfill();
    auto accepted = unsigned(first.wait(wait)) + unsigned(second.wait(wait));
    expect(accepted == (beforeCut ? 1u : 2u), "wrong growth after delayed log or duplicate reservation");
    expect(f.installs == 1 && f.used() == 8 * page && f.committed.size() == 3 &&
        f.committed.at(0).currentBytes == 2 * page && f.committed.at(1).currentBytes == 3 * page &&
        f.committed.at(2).currentBytes == (beforeCut ? 2 : 1) * page, "wrong root, local suffix or cold sibling");
    f.sizes.prepare().wait(wait);
    expect(f.lists == 4 && f.historyReads == 1 && !f.sizes.prepared({unrelated, 0}) &&
        !f.sizes.prepared(fresh), "synchronous admission did I/O or accepted an unknown binding");
  }
}

void coldRoot(kj::WaitScope& wait) {
  Fixture f;
  f.local.clear();
  f.entries.clear();
  auto hooks = f.hooks();
  hooks.cold = [&](Database db, Term t) -> kj::Promise<DatabaseSize> {
    expect(db == root && t == term, "cold root was not scoped to this object");
    ++f.historyReads;
    return DatabaseSize{db, t, 7, 6, 8192, 5};
  };
  ObjectSize account(object, term, "tenant", std::move(hooks));
  account.prepare().wait(wait);
  expect(f.historyReads == 1 && account.prepared(root) && f.committed.size() == 1 &&
      f.used() == 5 * 8192, "skipped the unregistered root or assumed a page size");
  f.tenantBound = false;
  expect(!account.prepared(root), "admitted after the tenant binding expired");
}

void pendingAndCancelled(kj::WaitScope& wait) {
  Fixture f;
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.answer = [&] { return kj::mv(gate.promise); };
  auto other = f.sizes.prepare();
  {
    auto cancelled = f.sizes.prepare();
    expect(!cancelled.poll(wait) && !other.poll(wait), "scan did not share a pending cut");
  }
  gate.fulfiller->fulfill();
  other.wait(wait);
  expect(f.installs == 1 && f.historyReads == 1 && f.sizes.prepared(cold),
      "one cancelled caller cancelled the shared scan");

  f.local.push_back({fresh, term, 1, 0, page, 0});
  f.sizes.bindingChanged();
  expect(!f.sizes.prepared(root) && !f.sizes.prepared(fresh), "granted growth across a binding change");
  auto late = kj::newPromiseAndFulfiller<void>();
  f.answer = [&] { return kj::mv(late.promise); };
  auto pending = f.sizes.prepare();
  expect(!pending.poll(wait), "missing binding rescan");
  f.sizes.deleting(cold);
  late.fulfiller->fulfill();
  rejected([&] { pending.wait(wait); });
  expect(f.installs == 1 && f.used() == 6 * page, "late scan raced deletion");
}

void superseded(kj::WaitScope& wait) {
  for (unsigned action = 0; action < 5; ++action) {
    Fixture f;
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.answer = [&] { return kj::mv(gate.promise); };
    auto old = f.sizes.prepare();
    expect(!old.poll(wait) && f.historyReads == 1, "missing outstanding scan");
    switch (action) {
      case 0:
        // The local commit has not reached the bucket.
        ++f.local[1].through;
        ++f.local[1].pageCount;
        f.local[1].recoverableBytes = f.local[1].pageCount * page;
        f.sizes.accountingChanged();
        break;
      case 1:
        f.held = page;
        f.sizes.accountingChanged();
        break;
      case 2:
        f.local.push_back({fresh, term, 1, 0, page, 0});
        f.sizes.bindingChanged();
        break;
      case 3: f.tenantBound = false; break;
      case 4: f.live = false; break;
    }
    gate.fulfiller->fulfill();
    rejected([&] { old.wait(wait); });
    expect(!f.installs && !f.sizes.prepared(root), "installed an outdated object total");
    if (action >= 3) continue;
    f.answer = [] { return kj::READY_NOW; };
    ++f.oldPages;  // The rescan must reuse its earlier cut.
    f.sizes.prepare().wait(wait);
    expect(f.installs == 1 && f.used() == (action == 2 ? 6 : 7) * page, "lost a local charge on refresh");
    expect(f.sizes.prepared(fresh) == (action == 2), "missed a new local binding");
    expect(f.reserve(action == 2 ? fresh : root, 8 * page), "frozen after a successful rescan");
    if (action != 2) expect(!f.reserve(hot, 8 * page), "reserved the same headroom twice");
  }
}

void invalidated(kj::WaitScope& wait) {
  Fixture f;
  f.sizes.prepare().wait(wait);
  f.sizes.invalidate();
  expect(!f.sizes.prepared(root) && !f.sizes.prepared(hot), "evicted object retained growth authority");
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.answer = [&] { return kj::mv(gate.promise); };
  auto stale = f.sizes.prepare();
  expect(!stale.poll(wait), "missing cold read");
  f.sizes.invalidate();  // Transfer while the object is out of the local account.
  gate.fulfiller->fulfill();
  rejected([&] { stale.wait(wait); });
  expect(f.installs == 1 && !f.sizes.prepared(hot), "transferred charge reinstalled");
}

void versioned(kj::WaitScope& wait) {
  Fixture f;
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.answer = [&] { return kj::mv(gate.promise); };
  auto stale = f.sizes.prepare();
  expect(!stale.poll(wait), "no cold read");
  ++f.version;  // No local notification of the transfer yet.
  gate.fulfiller->fulfill();
  rejected([&] { stale.wait(wait); });
  expect(!f.installs && !f.sizes.prepared(root), "stale cold transfer");
  f.answer = [] { return kj::READY_NOW; };
  f.sizes.prepare().wait(wait);
  struct Account {
    std::shared_ptr<int> pin = std::make_shared<int>();
    unsigned calls = 0;
    std::shared_ptr<int> pinVerifiedObject(const Object& id) {
      ++calls;
      expect(id == object, "pinned another object");
      return pin;
    }
  } account;
  rejected([&] { f.sizes.pinGrowth(account, fresh); });
  expect(!account.calls, "pinned an unverified database");
  {
    auto loan = f.sizes.pinGrowth(account, hot);
    expect(account.pin.use_count() == 2 && f.reserve(hot, 7 * page), "released pin before reservation");
  }
  expect(account.pin.use_count() == 1, "kept idle object pinned");
  account.pin.reset();
  rejected([&] { f.sizes.pinGrowth(account, root); });
  expect(!f.sizes.prepared(hot), "used absorbed balance");
}

void deletion(kj::WaitScope& wait) {
  Fixture f;
  f.sizes.prepare().wait(wait);
  f.sizes.deleting(cold);
  // A mark has appeared in LIST, but a write or its receipt is still pending.
  f.entries.insert(f.entries.begin() + 2, {cold, true});
  for (bool settled: {true, false}) {
    rejected([&] { f.sizes.deleted(cold, !settled, settled); });
    rejected([&] { f.sizes.prepare().wait(wait); });
    expect(!f.reserve(hot, 6 * page) && f.used() == 6 * page && f.installs == 1,
        "released a facet without settlement and a permanent mark");
  }
  f.sizes.deleted(cold, true, true);
  f.sizes.prepare().wait(wait);
  expect(f.used() == 5 * page && f.reserve(hot, 6 * page) && !f.sizes.prepared(cold),
      "did not release a settled permanent deletion");
}

// Reopen the exact surviving prefix in a new term, with neither the
// original process's local totals nor any outstanding reservations.
void failover(kj::WaitScope& wait, uint32_t rootPages, uint32_t facetPages) {
  Fixture f;
  f.entries = {{hot, false}};
  f.local.clear();
  Term next{term + 1};
  auto hooks = f.hooks();
  hooks.current = [&](const Object& id, Term t, std::string_view tenant) {
    return id == object && t == next && tenant == "tenant";
  };
  hooks.cold = [&](Database db, Term t) -> kj::Promise<DatabaseSize> {
    expect(t == next && (db == root || db == hot), "recovered another object");
    return DatabaseSize{db, t, 6, 5, page, db == root ? rootPages : facetPages};
  };
  ObjectSize successor(object, next, "tenant", std::move(hooks));
  successor.prepare().wait(wait);
  expect(successor.prepared(hot) && f.used(hot) == page * (rootPages + facetPages) &&
      f.used(hot) <= 4 * page, "takeover exceeded the object limit");
}

void shrink(kj::WaitScope& wait) {
  Fixture f;
  f.entries = {{hot, false}};
  SizeHistory history({root, term, 4, 3, page, 3});
  f.local = {history.current(), {hot, term, 2, 1, page, 1}};
  f.sizes.prepare().wait(wait);
  auto publish = [&] {
    f.local[0] = history.current();
    f.sizes.sizeChanged(history);
  };
  auto blocked = [&] {
    expect(f.sizes.prepared(hot) && !f.reserve(hot, 4 * page), "premature sibling growth");
  };
  blocked();
  failover(wait, 3, 1);
  {
    SizeHistory::Change rollback(history, page, 2);
    blocked();
    rejected([&] { SizeHistory::Change concurrent(history, page, 1); });
  }
  expect(history.current().through == 3 && history.current().pageCount == 3, "charged rollback");
  SizeHistory::Change shrink(history, page, 2);
  shrink.commit();
  publish();
  expect(f.used(root) == 3 * page && f.used(hot) == 4 * page, "confused current and possible sizes");
  blocked();
  // At this point the successor may see either prefix.
  failover(wait, 3, 1);
  failover(wait, 2, 1);
  expect(!history.confirmed(hot, term, 4) && !history.confirmed(root, 7, 4) &&
      !history.confirmed(root, term, 5), "foreign or future proof");
  f.sizes.bindingChanged();
  f.sizes.prepare().wait(wait);
  blocked();
  expect(history.confirmed(root, term, 4), "missed recovery progress");
  publish();
  expect(!history.confirmed(root, term, 4) && !history.confirmed(root, term, 3),
      "duplicate or regressing proof");
  expect(f.reserve(hot, 4 * page) && !f.reserve(hot, 4 * page) && f.held == page,
      "did not release one page exactly once");
  failover(wait, 2, 1);
  failover(wait, 2, 2);
  // A missing slot forces a complete reinstall, retaining the live hold.
  f.committed.erase(0);
  publish();
  expect(!f.sizes.prepared(hot), "continued after losing an account slot");
  f.sizes.prepare().wait(wait);
  expect(!f.reserve(hot, 4 * page) && f.held == page, "rescan overwrote a live reservation");
}

void staleDelivery(kj::WaitScope& wait) {
  Fixture f;
  f.sizes.prepare().wait(wait);
  auto before = f.committed;
  SizeHistory foreign({{unrelated, 0}, term, 4, 3, page, 1});
  SizeHistory old({root, 7, 4, 3, page, 1});
  f.sizes.sizeChanged(foreign);
  f.sizes.sizeChanged(old);
  expect(f.committed == before && f.sizes.prepared(root), "stale stream changed the live account");
  f.live = false;
  SizeHistory current({root, term, 4, 3, page, 1});
  f.sizes.sizeChanged(current);
  f.live = true;
  expect(f.committed.at(0) == *current.current().charge() && f.sizes.prepared(root),
      "a lease in doubt for a moment lost the counted sizes");
}

void intermediate(kj::WaitScope& wait) {
  Fixture f;
  SizeHistory history({root, term, 3, 2, page, 2});
  f.local[0] = history.current();
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.answer = [&] { return kj::mv(gate.promise); };
  auto pending = f.sizes.prepare();
  expect(!pending.poll(wait), "missing delayed size scan");
  for (auto count: {3u, 2u}) {
    SizeHistory::Change change(history, page, count);
    change.commit();
    f.local[0] = history.current();
    f.sizes.sizeChanged(history);
  }
  gate.fulfiller->fulfill();
  rejected([&] { pending.wait(wait); });
  expect(!f.installs && !f.sizes.prepared(hot), "installed the pre-growth view");
  f.answer = [] { return kj::READY_NOW; };
  f.sizes.prepare().wait(wait);
  expect(f.committed.at(0) == DatabaseCharge{2 * page, 3 * page} &&
      f.sizes.siblingReserve(root) == 0 && f.sizes.siblingReserve(hot) == page &&
      !f.reserve(hot, 7 * page), "skipped a larger intermediate prefix");
  expect(history.confirmed(root, term, 3), "missed intermediate proof");
  f.sizes.sizeChanged(history);
  expect(!f.reserve(hot, 7 * page), "lost the confirmed intermediate size");
  expect(history.confirmed(root, term, 4), "missed final proof");
  f.sizes.sizeChanged(history);
  expect(!f.sizes.siblingReserve(hot) && f.reserve(hot, 7 * page), "retained impossible prefixes");
}

void differentPageSizes() {
  // Fewer pages can still mean a larger database. Keep the old size in
  // bytes even across two page-size changes and a reset.
  SizeHistory history({root, term, 4, 3, 4096, 3});
  SizeHistory::Change large(history, 16384, 1);
  large.commit();
  SizeHistory::Change small(history, 512, 6);
  small.commit();
  expect(history.current().charge() == DatabaseCharge{3072, 16384}, "compared page counts");
  expect(history.confirmed(root, term, 4) &&
      history.current().charge() == DatabaseCharge{3072, 16384}, "lost larger page size");
  SizeHistory::Change reset(history, 512, 0);
  reset.commit();
  expect(history.confirmed(root, term, 5) &&
      history.current().charge() == DatabaseCharge{0, 3072}, "reset credited before recovery");
  expect(history.confirmed(root, term, 6) &&
      history.current().charge() == DatabaseCharge{0, 0}, "did not settle reset");
  rejected([&] { SizeHistory::Change invalid(history, 513, 1); });
}

void prefixes() {
  // Five possible page counts at each of five positions. Compare each
  // successive recovery floor with every prefix that can still be chosen.
  for (unsigned sequence = 0; sequence < 3125; ++sequence) {
    auto digits = sequence;
    std::array<uint32_t, 5> counts;
    for (auto& n: counts) {
      n = digits % 5;
      digits /= 5;
    }
    SizeHistory history({root, term, 2, 1, page, counts.front()});
    for (size_t i = 1; i < counts.size(); ++i) {
      SizeHistory::Change change(history, page, counts[i]);
      change.commit();
      change.commit();
    }
    for (size_t i = 0; i < counts.size(); ++i) {
      if (i) expect(history.confirmed(root, term, i + 1), "lost a prefix advance");
      auto largest = *std::max_element(counts.begin() + i, counts.end());
      expect(history.current().through == counts.size() &&
          history.current().charge() == DatabaseCharge{counts.back() * page, largest * page},
          "wrong maximum at takeover");
    }
  }
  rejected([&] { SizeHistory unresolved({root, term, 1, 2, page, 2, 3 * page}); });
  rejected([&] {
    SizeHistory end({root, term, 1, UINT64_MAX, page, 2, 2 * page});
    SizeHistory::Change wrap(end, page, 1);
  });
}

void incomplete(kj::WaitScope& wait) {
  for (unsigned fault = 0; fault < 14; ++fault) {
    Fixture f;
    f.oldPages = 0;
    if (fault == 0) f.tenantBound = false;
    if (fault == 1) f.listingFails = true;
    if (fault == 9) f.local[0].pageSize = 513;
    if (fault == 10) f.local.push_back(f.local[0]);
    if (fault == 11) f.local[0].recoverableBytes.reset();
    if (fault == 12) f.local[0].recoverableBytes = page;
    if (fault == 13) {
      f.local[0].answeredCut = 3;
      f.local[0].recoverableBytes = 3 * page;
    }
    if (fault == 2) f.answer = []() -> kj::Promise<void> { return KJ_EXCEPTION(FAILED, "unresolved deletion"); };
    f.alter = [&](DatabaseSize& size) {
      if (fault == 3) size.answeredCut = 0;
      if (fault == 4) size.answeredCut = 2;
      if (fault == 5) ++size.term;
      if (fault == 6) size.database.object = unrelated;
      if (fault == 7) size.database.number = 4;
      if (fault == 8) size.pageCount = 1;
    };
    rejected([&] { f.sizes.prepare().wait(wait); });
    expect(!f.installs && !f.sizes.prepared(root), "used an incomplete scan");
    if (!fault) expect(!f.lists, "read the bucket before binding a tenant");
  }
  Fixture f;
  f.oldPages = 0;
  f.sizes.prepare().wait(wait);
  expect(f.sizes.prepared(cold) && f.committed.at(2).currentBytes == 0, "cut at one did not establish an empty sibling");
  f.live = false;
  expect(!f.sizes.prepared(root), "continued to grow after losing ownership");
}
// The startup stream carries whole-record lengths independently of the
// end image. The fully published root is absent from the retained set.
void startupCharges(kj::WaitScope& wait) {
  OwnerInventory::Retained stream{{hot, term, true, 6, 4}, 1, {80, 114},
      {{8192, 4, 1}, {page, 1, 2}}};
  DatabaseSize base{hot, term, 5, 4, page, 3};
  auto end = retainedSize(base, stream);
  expect(end.through == 6 && end.charge() == DatabaseCharge{page, 8 * page},
      "ignored the intermediate retained image");
  stream.images.pop_back();
  rejected([&] { retainedSize(base, stream); });
  stream.images.push_back({page, 1});
  ++stream.evidence.published;
  rejected([&] { retainedSize(base, stream); });

  GrowthAccount growth;
  growth.setTenantQuota("tenant", 5 * page);
  DatabaseSize published{root, term, 2, 1, page, 2};
  std::array<StartupSize, 2> rows{{{"tenant", published}, {"tenant", end}}};
  restoreDatabaseSizes(growth, rows);
  restoreDatabaseSizes(growth, rows);
  expect(growth.localTenantBytes("tenant") == 3 * page &&
      growth.available({unrelated, 0}).tenantBytesFree == 2 * page &&
      growth.stats().evictedDatabases == 2, "missing or doubled startup tenant charge");
  Fixture f;
  f.entries = {{hot, false}};
  f.local = {end};
  auto hooks = bindGrowth(growth, f.hooks());
  hooks.cold = [published](Database db, Term) -> kj::Promise<DatabaseSize> {
    expect(db == root, "replaced retained suffix with cold image");
    return published;
  };
  ObjectSize sizes(object, term, "tenant", std::move(hooks));
  sizes.prepare().wait(wait);
  expect(growth.databaseBytes(hot) == page && !growth.databaseBytes(root) &&
      growth.localTenantBytes("tenant") == 3 * page && sizes.siblingReserve(root) == 7 * page,
      "lost recoverable reserve or double counted local image");
}

void startupInventory(kj::WaitScope& wait) {
  auto path = (std::filesystem::temp_directory_path() / "object-size-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(path.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(path, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto dir = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(path.c_str()).append("owner-records"),
      kj::WriteMode::CREATE);
  state::NamespaceRegistration space{object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 4, 1};
  auto save = [&](Database db, Term epoch, uint64_t through) {
    RecoveryJournal journal(*dir, db, epoch);
    journal.registered(space);
    journal.published({db, {File::SMALL_LOG, 1, through, epoch}});
  };
  save(root, 7, 1);
  save(root, term, 2);
  save(hot, term, 1);
  save(cold, term, 3);
  RecoveryJournal(*dir, cold, term).settle(3, DeletionBasis::FACET);
  auto shard = shardOf(object.objectId, space.shards);
  OwnerFiles records(*dir, hot, term, shard);
  for (unsigned n: {2, 3}) {
    std::string frames(page + 24, 0);
    frames[3] = 1;
    frames[7] = n == 2 ? 8 : 1;
    records.append({hot, shard, term, n, n - 1, n, {0, page, std::move(frames)}});
  }
  auto inventory = StartupSizes::load(path);
  bool wrong = true;
  auto measure = [&](OwnerEvidence saved) -> kj::Promise<std::optional<StartupSizes::Baseline>> {
    expect(saved.term == term && saved.database != cold, "obsolete or deleted journal charged");
    auto n = saved.published + (wrong && saved.database == root);
    return std::optional(StartupSizes::Baseline{space,
        {saved.database, term, n + 1, n, page, uint32_t(n)}});
  };
  auto recover = [&] {
    return inventory.measure("tenant", {object.namespaceId}, measure,
        [](Object) -> kj::Promise<std::vector<Database>> { return std::vector{hot}; },
        [](Database) -> kj::Promise<StartupSizes::Baseline> { KJ_FAIL_REQUIRE("unexpected cold read"); });
  };
  rejected([&] { recover().wait(wait); });
  wrong = false;
  auto rows = recover().wait(wait);
  GrowthAccount invalid;
  std::array duplicate{rows.front(), rows.front()};
  rejected([&] { restoreDatabaseSizes(invalid, duplicate); });
  expect(!invalid.localTenantBytes("tenant"), "partial duplicate installation");
  GrowthAccount account;
  restoreDatabaseSizes(account, rows);
  expect(rows.size() == 2 && account.localTenantBytes("tenant") == 3 * page &&
      rows.back().size.database == hot && rows.back().size.charge() == DatabaseCharge{page, 8 * page},
      "startup walk missed the published root or charged a record length");
}

void startupSiblings(kj::WaitScope& wait) {
  auto path = (std::filesystem::temp_directory_path() / "startup-size-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(path.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(path, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto dir = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(path.c_str()).append("owner-records"),
      kj::WriteMode::CREATE);
  state::NamespaceRegistration space{object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 4, 1};
  RecoveryJournal journal(*dir, root, term);
  journal.registered(space);
  journal.published({root, {File::SMALL_LOG, 1, 1, term}});
  Fixture f;
  f.entries = {{cold, false}};
  auto inventory = StartupSizes::load(path);
  auto rows = inventory.measure("tenant", {space.namespaceId},
      [&](OwnerEvidence saved) -> kj::Promise<std::optional<StartupSizes::Baseline>> {
        expect(saved.database == root, "unexpected journal");
        return std::optional(StartupSizes::Baseline{space, {root, term, 2, 1, page, 1}});
      }, f.hooks().facets, [&](Database db) -> kj::Promise<StartupSizes::Baseline> {
        expect(db == cold, "wrong cold database");
        return StartupSizes::Baseline{space, {db, 9, 3, 2, page, 2}};
      }).wait(wait);
  GrowthAccount growth;
  growth.setTenantQuota("tenant", 3 * page);
  restoreDatabaseSizes(growth, rows);
  expect(growth.localTenantBytes("tenant") == 3 * page &&
      std::holds_alternative<Refusal>(growth.hold({unrelated, 0}, page)), "unbilled cold startup sibling");
  constexpr Term next{9};
  auto hooks = f.hooks();
  hooks.current = [](auto& id, Term t, auto tenant) { return id == object && t == Term{9} && tenant == "tenant"; };
  f.local = {{root, next, 2, 1, page, 1}};
  hooks.cold = [](Database db, Term t) -> kj::Promise<DatabaseSize> {
    expect(db == cold && t == Term{9}, "stale startup cut");
    return DatabaseSize{db, t, 3, 2, page, 2};
  };
  ObjectSize current(object, next, "tenant", bindGrowth(growth, std::move(hooks)));
  current.prepare().wait(wait);
  expect(current.prepared(root) && growth.databaseBytes(root) == page &&
      growth.localTenantBytes("tenant") == 3 * page, "fresh term lost or doubled startup usage");
}

void independentStartup(kj::WaitScope& wait) {
  StartupSizes inventory;
  Database other{{std::string(64, 'd'), object.objectId}, 0};
  for (auto db: {root, other}) {
    inventory.journals.emplace(databasePrefix(db), StartupSizes::Journal{{db, term, true, 1, 1}});
  }
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto recover = [&](Database db, std::string tenant) {
    return inventory.measure(tenant, {db.object.namespaceId},
        [&, db, tenant](OwnerEvidence saved) -> kj::Promise<std::optional<StartupSizes::Baseline>> {
          expect(saved.database == db, "verified a different tenant");
          if (db == root) co_await kj::mv(gate.promise);
          state::NamespaceRegistration space{db.object.namespaceId, tenant, state::NamespaceRegistration::CLASS, 4, 1};
          co_return StartupSizes::Baseline{space, {db, term, 2, 1, page, 1}};
        }, [](Object) -> kj::Promise<std::vector<Database>> { return std::vector<Database>{}; }, {});
  };
  GrowthAccount growth;
  growth.setTenantQuota("A", 2 * page);
  growth.setTenantQuota("B", 2 * page);
  auto a = recover(root, "A");
  expect(!a.poll(wait), "tenant A admitted without verification");
  auto b = recover(other, "B");
  expect(b.poll(wait), "tenant B waited on tenant A");
  auto rows = b.wait(wait);
  restoreDatabaseSizes(growth, rows);
  expect(growth.localTenantBytes("B") == page && !growth.localTenantBytes("A") &&
      std::holds_alternative<std::unique_ptr<GrowthHold>>(growth.hold(other, page)) &&
      std::holds_alternative<Refusal>(growth.hold(root, page)), "independent tenant gate failed");
  gate.fulfiller->reject(KJ_EXCEPTION(FAILED, "read failed"));
  rejected([&] { a.wait(wait); });
  expect(growth.localTenantBytes("B") == page, "read failure changed another tenant");
}

void growthBinding(kj::WaitScope& wait) {
  GrowthAccount growth(GrowthLimits{.objectBytes = 9 * page});
  Fixture f;
  ObjectSize sizes(object, term, "tenant", bindGrowth(growth, f.hooks()));
  sizes.prepare().wait(wait);
  expect(growth.objectBytes(object) == 6 * page && growth.databaseBytes(hot) == 3 * page &&
      growth.stats().evictedDatabases == 1, "mixed live and cold charges");
  SizeHistory history(f.local[1]);
  auto hold = std::get<std::unique_ptr<GrowthHold>>(growth.hold(hot, page));
  sizes.accountingChanged();
  f.local.push_back({fresh, term, 1, 0, page, 0});
  sizes.bindingChanged();
  sizes.prepare().wait(wait);
  expect(growth.reservedObjectBytes(object) == page && growth.available(fresh).objectBytesFree == 2 * page,
      "lost outstanding reservation during rescan");
  SizeHistory::Change change(history, page, 4);
  hold->commit();
  hold.reset();
  change.commit();
  sizes.sizeChanged(history);
  f.local[1] = history.current();
  expect(sizes.prepared(hot) && growth.localTenantBytes("tenant") == 7 * page,
      "commit did not update the shared ledger exactly once");
  sizes.deleting(cold);
  rejected([&] { sizes.deleted(cold, false, true); });
  rejected([&] { sizes.deleted(cold, true, false); });
  expect(growth.objectBytes(object) == 7 * page && !sizes.prepared(hot), "premature cold credit");
  sizes.deleted(cold, true, true);
  expect(growth.localTenantBytes("tenant") == 6 * page && growth.databaseBytes(hot) == 4 * page,
      "deleted sibling kept its evicted charge");
  f.entries = {{hot, false}, {fresh, false}};
  sizes.prepare().wait(wait);
  expect(sizes.prepared(fresh) && growth.available(fresh).objectBytesFree == 3 * page,
      "fresh number could not use released space");
}

void absorbedBinding(kj::WaitScope& wait) {
  Fixture f;
  GrowthAccount growth;
  growth.bindNamespace(object.namespaceId, "tenant");
  growth.loadVerifiedObject(object, {{0, 2 * page}, {1, 3 * page}, {2, page}});
  ColdDebit debit(growth, object, {{0, 2 * page}, {1, 3 * page}, {2, page}});
  growth.absorbIdleColdObjects("tenant");
  expect(growth.absorbedColdTenantBytes("tenant") == 6 * page, "missing cold balance");
  ObjectSize sizes(object, term, "tenant", bindGrowth(growth, f.hooks(),
      [&](const Object&) { return &debit; }));
  rejected([&] { debit.restore(growth, object, growth.coldVersion(object.namespaceId) - 1); });
  expect(debit.pending() && growth.absorbedColdTenantBytes("tenant") == 6 * page,
      "retried uncertain restore as a fresh load");
  f.oldPages = 2;
  sizes.prepare().wait(wait);
  sizes.invalidate();
  sizes.prepare().wait(wait);
  expect(!debit.pending() && !growth.absorbedColdTenantBytes("tenant") &&
      growth.localTenantBytes("tenant") == 7 * page && growth.databaseBytes(root) == 2 * page,
      "absorbed charge was not transferred exactly once");
}

void collidingDebits(kj::WaitScope& wait) {
  GrowthAccount growth;
  Object first{object.namespaceId, std::string(64, '3')}, second{object.namespaceId, std::string(64, '4')};
  growth.bindNamespace(object.namespaceId, "tenant");
  growth.loadVerifiedObject(first, {{0, page}});
  growth.loadVerifiedObject(second, {{0, 3 * page}});
  ColdDebit debit(growth, first, {{0, page}});
  ColdDebit neighbor(growth, second, {{0, 3 * page}});
  growth.absorbIdleColdObjects("tenant");
  ObjectSizeHooks hooks;
  hooks.current = [](auto&, Term, auto) { return true; };
  hooks.facets = [](Object) -> kj::Promise<std::vector<Database>> { return std::vector<Database>{}; };
  hooks.local = [](auto&) { return std::vector<DatabaseSize>{}; };
  hooks.cold = [](Database db, Term t) -> kj::Promise<DatabaseSize> {
    return DatabaseSize{db, t, 3, 2, page, 2};
  };
  ObjectSize sizes(first, term, "tenant", bindGrowth(growth, std::move(hooks),
      [&](const Object&) { return &debit; }));
  sizes.prepare().wait(wait);
  expect(growth.localTenantBytes("tenant") == 5 * page && growth.absorbedColdTenantBytes("tenant") == 3 * page,
      "reacquisition spent another object's debit");
  neighbor.restore(growth, second, growth.coldVersion(object.namespaceId));
  expect(growth.objectBytes(second) == 3 * page, "neighbor could not restore its original balance");
}

void namespaceCredit(kj::WaitScope& wait) {
  struct Reader: state::NamespaceReader {
    state::NamespaceRegistration known{object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 4, 1};
    bool marked = false, gone = false, fail = true;
    kj::Promise<bool> deleted(std::string id) override {
      expect(id == known.namespaceId, "foreign namespace mark");
      KJ_REQUIRE(!fail, "lost namespace read");
      return marked;
    }
    kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
      expect(id == known.namespaceId && !marked, "wrong registration probe");
      return gone ? std::nullopt : std::optional(known);
    }
  };
  for (bool marked: {true, false}) {
    Reader reader;
    GrowthAccount growth;
    growth.setTenantQuota("tenant", 10 * page);
    Database neighbor{{std::string(64, 'd'), object.objectId}, 0};
    growth.bindNamespace(neighbor.object.namespaceId, "tenant");
    growth.bindNamespace(object.namespaceId, "tenant");
    growth.setDatabaseBytes(neighbor, page);
    growth.loadVerifiedObject(unrelated, {{0, 4 * page}});
    growth.absorbIdleColdObjects("tenant");
    growth.loadVerifiedObject(object, {{0, 2 * page}, {1, 3 * page}});
    growth.reopenEvictedDatabase(root, 2 * page);
    auto gate = kj::newPromiseAndFulfiller<void>();
    unsigned calls = 0;
    bool failSettlement = true;
    auto release = [&] {
      return releaseNamespaceSizes(growth, reader, reader.known, [&](DeletionBasis basis) -> kj::Promise<void> {
        expect(basis == (marked ? DeletionBasis::NAMESPACE : DeletionBasis::REGISTRATION_GONE),
            "wrong terminal settlement proof");
        if (++calls == 1) co_await kj::mv(gate.promise);
        KJ_REQUIRE(!failSettlement, "lost namespace settlement");
      });
    };
    rejected([&] { release().wait(wait); });
    reader.fail = false;
    rejected([&] { release().wait(wait); });
    expect(!calls, "unconfirmed notice settled a live namespace");
    reader.marked = marked;
    reader.gone = !marked;
    auto pending = release();
    expect(!pending.poll(wait) && !growth.available(neighbor).tenantBytesFree,
        "returned quota before final settlement");
    gate.fulfiller->fulfill();
    rejected([&] { pending.wait(wait); });
    expect(!growth.available(neighbor).tenantBytesFree, "failed settlement returned quota");
    failSettlement = false;
    release().wait(wait);
    release().wait(wait);
    expect(growth.localTenantBytes("tenant") == page && growth.databaseBytes(neighbor) == page &&
        growth.available(neighbor).tenantBytesFree == 9 * page && !growth.absorbedColdTenantBytes("tenant"),
        "wrong tenant credit after namespace deletion");
  }
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  startupInventory(wait);
  startupSiblings(wait);
  independentStartup(wait);
  startupCharges(wait);
  growthBinding(wait);
  absorbedBinding(wait);
  collidingDebits(wait);
  namespaceCredit(wait);
  takeover(wait);
  coldRoot(wait);
  pendingAndCancelled(wait);
  superseded(wait);
  invalidated(wait);
  versioned(wait);
  deletion(wait);
  incomplete(wait);
  shrink(wait);
  staleDelivery(wait);
  intermediate(wait);
  differentPageSizes();
  prefixes();
}
