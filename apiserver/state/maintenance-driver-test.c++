#include "maintenance-driver.h"
#include "bucket-test-support.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

struct Reports {
  std::vector<std::pair<CodeKey, uint64_t>> unused;
  std::vector<CodeKey> missing;
  std::vector<std::string> deleted;

  void reportMissing(std::string tenant, std::string worker, std::string version, CodeKey key) {
    check(tenant == "a" && worker == "site" && version == "one", "wrong version report");
    missing.push_back(key);
  }
  void reportDeleted(std::string tenant, std::string id) {
    check(tenant == "a", "wrong tenant report");
    deleted.push_back(id);
  }
  void reportUnreferenced(CodeKey key, uint64_t age) { unused.emplace_back(key, age); }
};

// Exercise the recovery interface independently of the deletion request
// adapter. The orphan path uses real serial namespace publishers and a
// transport that can lose both the announcement reply and its read-back.
struct Recovery {
  Rig& rig;
  std::vector<std::string> tenants, namespaces;
  std::optional<std::string> pending;
  std::unique_ptr<BucketNamespaces<Objects>> stream;
  kj::Promise<void>* gate = nullptr;
  bool reject = false;

  kj::Promise<void> resumeTenant(std::string id) {
    tenants.push_back(id);
    co_return;
  }

  kj::Promise<void> resumeNamespace(std::string id) {
    if (gate) co_await *std::exchange(gate, nullptr);
    if (reject) failStorage("interrupted namespace cleanup");
    namespaces.push_back(id);
  }

  std::optional<std::string> pendingNamespace() const { return pending; }

  kj::Promise<void> resumePending() {
    check(pending && stream, "no interrupted orphan");
    auto record = co_await stream->registration(*pending);
    if (record && (co_await stream->deleted(*pending))) co_await deleteNamespace(*stream, *record, 1);
    pending.reset();
    stream.reset();
  }

  kj::Promise<bool> runOrphan(std::string id, OrphanSweep& sweep, OrphanChecks& checks,
      uint64_t age, uint64_t window) {
    check(!pending, "new orphan before settlement");
    pending = id;
    stream = std::make_unique<BucketNamespaces<Objects>>(rig.transport, rig.claims, rig.o,
        newChangeWriter(), newChangeWriter(), rig.limits, rig.graph, [this](Record r) -> kj::Promise<void> {
          if (gate) co_await *std::exchange(gate, nullptr);
          rig.o.events.push_back("stop " + r.namespaceId);
        });
    auto result = co_await sweep.run(*stream, checks, age, window);
    pending.reset();
    stream.reset();
    co_return result;
  }
};

using Writer = BucketWriter<Objects>;
using Driver = MaintenanceDriver<Objects, Recovery, Reports>;

struct World {
  Rig rig;
  Objects& o = rig.o;
  Writer api{o, o.marker, o.local, {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes,
      [this] { return o.writerAllowed; }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  Reports reports;
  Recovery recovery{rig};
  Driver driver;
  kj::WaitScope& wait;

  explicit World(kj::WaitScope& wait, uint32_t limit = 100)
      : driver(api, recovery, reports, 10000, limit), wait(wait) {
    o.date = 101000;
    o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
    api.check().wait(wait);
  }

  Manifest seed(std::string id, uint64_t n = 1) {
    o.data[key(TenantIdKey{id, false})] = encodeRegistration(TenantRegistration{id, 1});
    Manifest m{};
    m.tenantId = id;
    m.status = "active";
    m.deletion = "null";
    m.writer = writer;
    m.revision = n;
    o.seed(m);
    return m;
  }

  bool step() { return driver.step().wait(wait); }

  void finish() {
    for (unsigned i = 0; i < 100; ++i) if (step()) return;
    throw std::runtime_error("unbounded maintenance pass");
  }
};

void reports(kj::WaitScope& wait) {
  World w(wait);
  auto m = w.seed("a");
  auto unused = module("a", "unused");
  w.o.data[key(unused.key)] = unused.bytes;
  w.driver.startTenant("a");
  w.finish();
  check(w.reports.unused == std::vector<std::pair<CodeKey, uint64_t>>{{unused.key, 100000}},
      "lost unused report");
  check(w.o.data.contains(key(unused.key)), "old content disappeared");
  w.o.data.erase(key(unused.key));
  m.revision = 2;
  m.databases["missing"] = {{db, 1, "active", 1024}, {}};
  m.workers["site"].versions["one"] = {std::string(64, 'f'), 1};
  w.o.seed(m);
  w.driver.startTenant("a");
  w.finish();
  check(w.reports.missing == std::vector<CodeKey>{{"a", CodeKey::DEFINITION, std::string(64, 'f')}} &&
      w.reports.deleted == std::vector<std::string>{db}, "lost graph reports");
  check(!w.o.count("remove " + key(unused.key)),
      "deleted unreferenced content");
  check(!w.o.count("list " + namespacesPrefix()) && !w.o.count("list " + tenantIdsPrefix()),
      "exact visit entered a shared prefix");
}

void prune(kj::WaitScope& wait) {
  World w(wait, 1);
  for (uint64_t n = 1; n <= 5; ++n) w.seed("default", n);
  auto name = [](uint64_t n) { return key(ManifestKey{"default", n}); };
  w.driver.startTenant("default");
  check(!w.step() && !w.step() &&
      decodeCurrentHint(CurrentHint::TENANT, w.o.data.at(key(ManifestKey{"default", {}}))) == 5,
      "missed system hint");
  check(!w.step() && !w.o.data.contains(name(1)) && w.o.data.contains(name(2)), "prune exceeded its budget");
  w.o.removeReply = ObjectResponse{204, {}};
  failed(wait, w.driver.step());
  check(w.o.count("remove " + name(2)) == 1 && !w.o.count("remove " + name(3)), "advanced past unconfirmed delete");
  w.o.removeReply.reset();
  check(!w.step() && !w.o.data.contains(name(2)) && w.o.data.contains(name(3)), "failed to resume pruning");
  check(!w.step() && !w.o.data.contains(name(3)) && w.o.data.contains(name(4)) &&
      w.o.data.contains(name(5)), "wrong retention");
}

void inventory(kj::WaitScope& wait) {
  World w(wait);
  auto a = w.seed("a");
  a.databases["db"] = {{db, 1, "deleting", 1024}, {}};
  w.o.seed(a);
  auto b = w.seed("b");
  markTenantDeleting(b);
  w.o.seed(b);
  w.o.data[key(TenantIdKey{"gone", true})] = encodeDeletion(TenantDeletion{"gone", 2});
  const auto ids = tenantIdsPrefix();
  w.o.listing = [&](auto p, auto, auto after) -> std::optional<ObjectListingPage> {
    if (p != ids) return {};
    if (after.empty()) return ObjectListingPage{{}, {}, "a/b"};
    check(after == "a/b", "lost inventory continuation");
    return ObjectListingPage{{{key(TenantIdKey{"a", false})}, {key(TenantIdKey{"b", false})},
        {key(TenantIdKey{"gone", true})}}, {}, {}};
  };
  w.driver.startInventory();
  check(!w.step() && !w.driver.finished() && w.o.count("list " + ids) == 1, "empty inventory ended pass");
  w.finish();
  check(w.o.count("list " + ids) == 2 && w.recovery.tenants == std::vector<std::string>{"b", "gone"} &&
      w.recovery.namespaces == std::vector<std::string>{db}, "missed deleting or permanently marked id");
  check(!w.o.data.contains(key(ManifestKey{"b", {}})), "repaired deleting tenant");
}

void cycles(kj::WaitScope& wait) {
  World w(wait);
  auto& d = w.driver;
  unsigned pages = 0;
  w.o.listing = [&](auto p, auto, auto) -> std::optional<ObjectListingPage> {
    if (p != namespacesPrefix()) return {};
    check(++pages <= 3, "unbounded mark pass");
    ObjectListingPage page;
    page.nextToken = pages == 2 ? "B" : "A";
    if (pages == 3) page.objects.push_back({mark});
    return page;
  };
  d.startNamespaceMarks();
  check(!w.step() && !w.step(), "empty mark pages ended pass");
  failed(wait, d.step());
  check(w.recovery.namespaces.empty() && !d.finished(), "repeated page dispatched or acknowledged");
  d.reset();
  w.o.listing = {};
  d.startNamespaceMarks();
  check(w.step() && d.finished(), "empty final page unfinished");
}

void cancellation(kj::WaitScope& wait) {
  World w(wait);
  auto& d = w.driver;
  auto next = key(NamespaceKey{cls, true});
  w.o.data[mark] = encodeDeletion(NamespaceDeletion{db, 1});
  w.o.data[next] = encodeDeletion(NamespaceDeletion{cls, 2});
  d.startNamespaceMarks();
  auto gate = kj::newPromiseAndFulfiller<void>();
  w.recovery.gate = &gate.promise;
  auto outstanding = d.step();
  check(!outstanding.poll(wait) && !w.recovery.gate, "step did not suspend");
  bool rejected = false;
  try {
    d.step().wait(wait);
  } catch (const kj::Exception&) {
    rejected = true;
  }
  check(rejected, "overlapping step admitted");
  d.cancel();
  failed(wait, kj::mv(outstanding));
  gate.fulfiller->fulfill();
  check(!d.finished() && w.recovery.namespaces.empty(), "cancelled cleanup acknowledged");
  check(!w.step() && w.recovery.namespaces == std::vector<std::string>{db}, "lost first candidate");
  w.recovery.reject = true;
  failed(wait, d.step());
  w.recovery.reject = false;
  w.finish();
  check(w.recovery.namespaces == std::vector<std::string>{db, cls} &&
      w.o.count("list " + namespacesPrefix()) == 1, "replayed a completed id or lost failed id");
}

void interrupted(kj::WaitScope& wait) {
  for (auto mode: {0, 1, 2}) {
    World w(wait);
    auto& d = w.driver;
    auto& o = w.o;
    w.seed("a");
    w.seed("b");
    o.add(database);
    o.add(Record{cls, "b", Record::CLASS, 1024, 1});
    const auto second = key(NamespaceKey{cls, true});
    d.startInventory();
    w.finish();
    check(!o.data.contains(mark) && !o.data.contains(second), "orphan before later revision");
    w.seed("a", 2);
    w.seed("b", 2);
    d.startInventory();
    if (mode == 2) {
      auto gate = kj::newPromiseAndFulfiller<void>();
      w.recovery.gate = &gate.promise;
      for (unsigned n = 0; n < 20; ++n) {
        auto promise = d.step();
        if (promise.poll(wait)) {
          check(!promise.wait(wait), "missing interrupted purge");
          continue;
        }
        check(!w.recovery.gate, "unexpected suspension");
        d.cancel();
        failed(wait, kj::mv(promise));
        gate.fulfiller->fulfill();
        break;
      }
    } else {
      o.loseNotice = true;
      bool lost = false;
      try {
        w.finish();
      } catch (kj::Exception& error) {
        lost = isWriteOutcomeUnknown(error);
      }
      check(lost && !o.failReadBack, "did not lose announcement and read-back");
    }
    check(w.recovery.pending == db && o.data.contains(mark) && !o.data.contains(second) &&
        !o.count("stop " + db), "lost pending identity or admitted another orphan");

    if (mode == 1) {
      auto deleted = decodeNamespaceDeletion(o.data.at(mark));
      sweepNamespace(w.rig.names, *deleted, 200000, 1000).wait(wait);
      check(!o.data.contains(reg) && !o.data.contains(mark), "other writer did not retire the orphan");
    }
    o.beforeRead = [&](auto name) {
      if (name == reg) failStorage("inconclusive retirement");
    };
    failed(wait, d.step());
    check(w.recovery.pending == db && !o.data.contains(second), "incomplete read released binding");
    o.beforeRead = {};
    check(!w.step() && !w.recovery.pending && !o.data.contains(second), "did not settle pending id first");
    w.finish();
    check(o.count("write " + mark) == 1 && o.count("stop " + db) == 1 &&
        o.count("write " + second) == 1 && o.count("stop " + cls) == 1 && o.data.contains(second) &&
        o.data.contains(key(NamespaceKey{cls, false})), "the second orphan stalled or lost its records");
    if (mode != 1) check(o.changes.size() == 2 && o.data.contains(reg) && o.data.contains(mark),
        "duplicated the lost announcement or retired early");
  }
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  reports(wait);
  prune(wait);
  inventory(wait);
  cycles(wait);
  cancellation(wait);
  interrupted(wait);
}
