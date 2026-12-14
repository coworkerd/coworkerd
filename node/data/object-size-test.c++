#include "object-size.h"
#include "facet-registry.h"
#include "test-listing-progress.h"

#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Object object{std::string(64, 'a'), std::string(64, 'b')};
const Object unrelated{object.namespaceId, std::string(64, 'c')};
const Database root{object, 0}, hot{object, 1}, cold{object, 2}, fresh{object, 4};
constexpr Term term{1, 8};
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
  std::vector<DatabaseSize> local{{root, term, 1, 2, page, 2}, {hot, term, 1, 3, page, 3}};
  uint32_t oldPages = 1;
  std::optional<uint32_t> cutPages;
  std::function<kj::Promise<void>()> answer = [] { return kj::READY_NOW; };
  std::function<void(DatabaseSize&)> alter = [](DatabaseSize&) {};
  std::map<uint32_t, uint64_t> committed;
  uint64_t held = 0;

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
  FacetRegistry<Fixture, TestListingProgress> registry{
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
      [this](const Object& id, std::string_view tenant, std::map<uint32_t, uint64_t> sizes) {
        expect(id == object && tenant == "tenant", "wrong account");
        committed.swap(sizes);
        ++installs;
      }
    };
  }
  ObjectSize sizes{object, term, "tenant", hooks()};

  uint64_t used() const {
    uint64_t result = held;
    for (auto& entry: committed) result += entry.second;
    return result;
  }

  // Admission uses the completed account and existing holds synchronously.
  bool reserve(Database db, uint64_t limit) {
    if (!sizes.prepared(db) || used() + page > limit) return false;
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
        f.committed.at(0) == 2 * page && f.committed.at(1) == 3 * page &&
        f.committed.at(2) == (beforeCut ? 2 : 1) * page, "wrong root, local suffix or cold sibling");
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

void incomplete(kj::WaitScope& wait) {
  for (unsigned fault = 0; fault < 11; ++fault) {
    Fixture f;
    f.oldPages = 0;
    if (fault == 0) f.tenantBound = false;
    if (fault == 1) f.listingFails = true;
    if (fault == 9) f.local[0].pageSize = 513;
    if (fault == 10) f.local.push_back(f.local[0]);
    if (fault == 2) f.answer = []() -> kj::Promise<void> { return KJ_EXCEPTION(FAILED, "unresolved deletion"); };
    f.alter = [&](DatabaseSize& size) {
      if (fault == 3) size.answeredCut = 0;
      if (fault == 4) size.answeredCut = 2;
      if (fault == 5) ++size.term.number;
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
  expect(f.sizes.prepared(cold) && f.committed.at(2) == 0, "cut at one did not establish an empty sibling");
  f.live = false;
  expect(!f.sizes.prepared(root), "continued to grow after losing ownership");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  takeover(wait);
  coldRoot(wait);
  pendingAndCancelled(wait);
  superseded(wait);
  deletion(wait);
  incomplete(wait);
}
