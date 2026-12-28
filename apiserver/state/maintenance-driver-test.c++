#include "maintenance-driver.h"
#include "periodic-maintenance.h"
#include "bucket-test-support.h"
#include "bucket-removal.h"

#include <chrono>
#include <thread>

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
    if (co_await rig.registry.deleted(id)) co_await deleteTenant(rig.registry, id, 1);
  }

  kj::Promise<void> resumeNamespace(std::string id) {
    if (gate) co_await *std::exchange(gate, nullptr);
    if (reject) failStorage("interrupted namespace cleanup");
    namespaces.push_back(id);
    if (auto record = co_await rig.names.registration(id)) {
      if (!(co_await rig.names.deleted(id)))
        co_await revisitDeletedNamespace(rig.names, record->tenantId, id, 1);
    }
  }

  kj::Promise<void> retireNamespace(NamespaceDeletion record, uint64_t recheck, uint64_t wait, uint64_t lease) {
    co_await sweepNamespace(rig.names, record, 1, namespaceKeepMs(recheck, wait, lease));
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
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  Driver driver;
  kj::WaitScope& wait;

  explicit World(kj::WaitScope& wait, uint32_t limit = 100, kj::Duration budget = 30 * kj::SECONDS)
      : driver(api, recovery, reports, timer, budget, 10000, limit), wait(wait) {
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

  void permanent(std::string id) {
    o.data[key(TenantIdKey{id, false})] = encodeRegistration(TenantRegistration{id, 1});
    o.data[key(TenantIdKey{id, true})] = encodeDeletion(TenantDeletion{id, 2});
  }

  bool step() { return driver.step().wait(wait); }

  void finish() {
    for (unsigned i = 0; i < 100; ++i) if (step()) return;
    throw std::runtime_error("unbounded maintenance pass");
  }
};

void periodic(kj::WaitScope& wait) {
  World w(wait);
  using Rotation = PeriodicMaintenance<Objects, Reports>;
  Rotation jobs(w.api, w.reports, w.timer, 2 * kj::SECONDS, 10000);
  w.o.events.clear();
  jobs.tick().wait(wait);
  check(w.o.events.empty(), "idle control plane scanned for tenants");
  check(kj::runCatchingExceptions([&] { jobs.observe("../foreign"); }) != kj::none,
      "invalid id admitted to maintenance");

  w.seed("a");
  auto unused = module("a", "unused");
  w.o.data[key(unused.key)] = unused.bytes;
  w.permanent("b");
  const auto late = key(ManifestKey{"b", 1});
  w.o.data[late] = "late";
  jobs.observe("a");
  jobs.observe("a");
  jobs.observe("b");
  jobs.tick().wait(wait);
  check(w.o.data.contains(late), "poll ran more than one step");
  jobs.tick().wait(wait);
  jobs.tick().wait(wait);
  check(w.reports.unused.size() == 1 && w.o.data.contains(key(unused.key)) && w.o.data.contains(late),
      "live tenant visit did not stop after reporting");
  jobs.tick().wait(wait);
  check(!w.o.data.contains(late), "next tenant did not resume permanent cleanup");
  // Nothing is due any more. That costs no request, however often it is asked.
  auto pass = [&] { for (unsigned step = 0; step < 10; ++step) jobs.tick().wait(wait); };
  w.o.data[late] = "arrived after purge";
  pass();
  w.o.events.clear();
  pass();
  check(w.o.events.empty() && w.o.data.contains(late), "went on visiting without a reason");
  jobs.observe("a");
  pass();
  check(w.o.count("list " + manifestsPrefix("a")) && w.o.data.contains(late), "a request brought no visit of its tenant, or another one");
  w.timer.advanceTo(w.timer.now() + 9 * kj::SECONDS);
  w.o.events.clear();
  pass();
  check(w.o.events.empty(), "visited before the rest was over");
  w.timer.advanceTo(w.timer.now() + 1 * kj::SECONDS);
  pass();
  check(!w.o.data.contains(late), "permanent mark was not revisited");
  for (auto prefix: {tenantIdsPrefix(), tenantsPrefix(), namespacesPrefix(), std::string("credentials/"),
           std::string("hostnames/"), std::string("do/")})
    check(!w.o.count("list " + prefix), "timer listed a shared prefix");

  Rotation bounded(w.api, w.reports, w.timer, 2 * kj::SECONDS, 10000);
  bounded.observe("b");
  for (size_t i = 1; i < Rotation::CAPACITY; ++i) bounded.observe("t" + std::to_string(i));
  bounded.observe("a");
  w.o.events.clear();
  bounded.tick().wait(wait);
  check(w.o.count("list " + manifestsPrefix("a")) && !w.o.count("list " + tenantPrefix("b")),
      "new admission did not replace the oldest id");
}

// A deletion that is under way does not wait for the rest to be over.
void unfinished(kj::WaitScope& wait) {
  World w(wait);
  PeriodicMaintenance<Objects, Reports> jobs(w.api, w.reports, w.timer, 2 * kj::SECONDS, 10000);
  auto m = w.seed("a");
  auto visits = [&] {
    w.o.events.clear();
    jobs.observe("a");
    for (unsigned step = 0; step < 20; ++step) {
      try {
        jobs.tick().wait(wait);
      } catch (const kj::Exception&) {}  // an interrupted visit starts again
    }
    return w.o.count("list " + manifestsPrefix("a"));
  };
  const auto one = visits();
  m.databases["db"] = {{db, 1, "deleting", 1024}, {}};
  w.o.seed(m);
  check(one && visits() > one, "a deletion under way was left alone for the rest");
  m.databases.clear();
  w.o.seed(m);
  check(visits() == one, "went on after the deletion");
}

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
  check(!w.step(), "stopped before pruning");
  check(!w.step() && !w.o.data.contains(name(1)) && w.o.data.contains(name(2)), "prune exceeded its budget");
  w.seed("default", 6);  // The running prune still keeps revisions 4 and 5.
  w.o.removeReply = ObjectResponse{204, {}};
  failed(wait, w.driver.step());
  check(w.o.count("remove " + name(2)) == 1 && !w.o.count("remove " + name(3)), "advanced past unconfirmed delete");
  w.o.removeReply.reset();
  check(!w.step() && !w.o.data.contains(name(2)) && w.o.data.contains(name(3)), "failed to resume pruning");
  check(!w.step() && !w.o.data.contains(name(3)) && w.o.data.contains(name(4)) &&
      w.o.data.contains(name(5)) && w.o.data.contains(name(6)), "wrong retention");
  // The one-entry fixture does not page the tenant directory.
  w.o.listing = [](auto p, auto, auto) -> std::optional<ObjectListingPage> {
    if (p == tenantPrefix("default")) return ObjectListingPage{};
    return {};
  };
  w.finish();
  check(w.o.data.contains(name(4)), "prune chased a concurrent commit");
}

void replay(kj::WaitScope& wait) {
  World w(wait);
  w.seed("a");
  auto unused = module("a", "unused").key;
  w.o.data[key(unused)] = "unused";
  unsigned attempts = 0;
  w.o.listing = [&](auto p, auto, auto token) -> std::optional<ObjectListingPage> {
    if (p != tenantPrefix("a")) return {};
    if (token.empty()) return ObjectListingPage{{}, {}, "A"};
    if (token == "A") return ObjectListingPage{{}, {}, "B"};
    if (token == "B") {
      if (++attempts == 1) w.o.date = 0;
      return ObjectListingPage{{{key(unused)}}, {}, "C"};
    }
    check(token == "C", "skipped failed sweep page");
    return ObjectListingPage{{{key(unused)}}, {}, "A"};
  };
  w.driver.startTenant("a");
  for (unsigned n = 0; n < 4; ++n) check(!w.step(), "lost empty sweep page");
  failed(wait, w.driver.step());
  check(attempts == 1 && w.reports.unused.empty(), "missing store clock authorized a report");
  w.o.date = 101000;
  check(!w.step() && attempts == 2 && w.reports.unused.size() == 1, "changed continuation after failure");
  auto heads = w.o.count("head " + key(unused));
  failed(wait, w.driver.step());
  check(w.o.count("head " + key(unused)) == heads && w.reports.unused.size() == 1,
      "started work on a repeated sweep page");
}

void admission(kj::WaitScope& wait) {
  World w(wait);
  for (unsigned limit: {0, 1001}) {
    bool rejected = false;
    try {
      Driver invalid(w.api, w.recovery, w.reports, w.timer, 30 * kj::SECONDS, 1000, limit);
    } catch (const kj::Exception&) {
      rejected = true;
    }
    check(rejected, "accepted oversized page or zero limit");
  }
  bool zero = false;
  try {
    Driver invalid(w.api, w.recovery, w.reports, w.timer, 0 * kj::SECONDS, 1000);
  } catch (const kj::Exception&) {
    zero = true;
  }
  check(zero, "accepted a zero step budget");
  Driver driver(w.api, w.recovery, w.reports, w.timer, 30 * kj::SECONDS, 1000, 1000);
  driver.startInventory();
  auto gate = kj::newPromiseAndFulfiller<void>();
  w.o.readDelay = [&](const auto&) -> kj::Promise<void> { co_await gate.promise; };
  auto blocked = driver.step();
  check(!blocked.poll(wait), "writer admission did not suspend");
  w.timer.advanceTo(w.timer.now() + 31 * kj::SECONDS);
  check(blocked.poll(wait) && failed(wait, kj::mv(blocked)).getType() == kj::Exception::Type::OVERLOADED,
      "unbounded writer admission");
  w.o.readDelay = {};
  w.o.writerAllowed = false;
  failed(wait, driver.step());
  check(!driver.finished() && !w.o.count("list " + tenantIdsPrefix()), "lost fence admitted inventory");
  w.o.writerAllowed = true;
  check(driver.step().wait(wait), "empty inventory did not finish");
  driver.startInventory();
  w.api.stop();
  failed(wait, driver.step());
  check(!driver.finished() && w.o.count("list " + tenantIdsPrefix()) == 1, "stopped writer admitted a step");
}

void unconfirmed(kj::WaitScope& wait) {
  World w(wait, 1);
  for (uint64_t n = 1; n <= 5; ++n) w.seed("a", n);
  const auto first = key(ManifestKey{"a", 1}), second = key(ManifestKey{"a", 2});
  w.driver.startTenant("a");
  check(!w.step(), "missing prune stage");
  w.o.beforeDelete = [&](auto k) {
    check(k == first, "wrong first removal");
    w.o.data.erase(k);
    failStorage("lost removal reply");
  };
  failed(wait, w.driver.step());
  w.o.beforeDelete = {};
  check(!w.step() && !w.o.count("remove " + first) && w.o.data.contains(second),
      "retried a confirmed removal");
  auto deleting = w.o.revision(5);
  deleting.revision = 6;
  markTenantDeleting(deleting);
  w.o.seed(deleting);
  w.finish();
  check(w.o.data.contains(second) && !w.o.count("list " + tenantPrefix("a")),
      "continued ordinary work after deletion");
}

void confirmDelete(kj::WaitScope& wait) {
  World w(wait, 1);
  for (uint64_t n = 1; n <= 4; ++n) w.seed("a", n);
  auto first = key(ManifestKey{"a", 1}), second = key(ManifestKey{"a", 2});
  auto gate = kj::newPromiseAndFulfiller<void>();
  w.o.beforeDelete = [&](auto name) {
    if (name == first) w.o.confirming = &gate.promise;
  };
  w.driver.startTenant("a");
  check(!w.step(), "missed prune");
  auto pending = w.driver.step();
  check(!pending.poll(wait) && !w.o.confirming && !w.o.data.contains(first), "did not pause at confirmation");
  w.driver.cancel();
  failed(wait, kj::mv(pending));
  gate.fulfiller->fulfill();
  w.o.beforeDelete = {};
  check(!w.step() && w.o.count("remove " + first) == 1 && w.o.data.contains(second),
      "cancelled confirmation repeated a DELETE or skipped its budget");
  check(!w.step() && !w.o.data.contains(second), "stalled after confirmation");
}

void deadline(kj::WaitScope& wait) {
  World w(wait);
  auto a = w.seed("a");
  a.databases["db"] = {{db, 1, "deleting", 1024}, {}};
  w.o.seed(a);
  auto b = w.seed("b");
  markTenantDeleting(b);
  w.o.seed(b);
  // Model a recovery round longer than half the 60s sweep age.
  // Each retry would read 20,000 assets at 2ms each and start over.
  auto gate = kj::newPromiseAndFulfiller<void>();
  w.recovery.gate = &gate.promise;
  w.driver.startInventory();
  check(!w.step() && !w.step(), "missed blocked tenant");
  auto cancelled = w.driver.step();
  check(!cancelled.poll(wait) && !w.recovery.gate, "missing cancellable recovery");
  w.driver.cancel();
  failed(wait, kj::mv(cancelled));
  auto blocked = kj::newPromiseAndFulfiller<void>();
  w.recovery.gate = &blocked.promise;
  auto step = w.driver.step();
  check(!step.poll(wait) && !w.recovery.gate, "namespace recovery did not block");
  w.timer.advanceTo(w.timer.now() + 20000 * 2 * kj::MILLISECONDS);
  check(step.poll(wait) && !step.wait(wait), "slow tenant blocked inventory");
  check(!w.step() && !w.step() && w.recovery.tenants == std::vector<std::string>{"b"},
      "later tenant deletion stalled");
  auto error = failed(wait, w.driver.step());
  check(error.getType() == kj::Exception::Type::OVERLOADED && w.driver.finished(),
      "lost deferred timeout");
  w.driver.startInventory();
  w.finish();
  check(w.recovery.namespaces == std::vector<std::string>{db}, "deferred tenant not reconsidered");
}

void pendingTimeout(kj::WaitScope& wait, bool cancel, bool blockSettlement = false) {
  World w(wait, 100, kj::SECONDS);
  auto& o = w.o;
  auto& d = w.driver;
  w.seed("a");
  o.add(database);
  d.startInventory();
  w.finish();
  w.seed("a", 2);
  auto b = w.seed("b");
  markTenantDeleting(b);
  o.seed(b);
  auto gate = kj::newPromiseAndFulfiller<void>();
  o.listingUploads = &gate.promise;
  d.startInventory();
  for (unsigned n = 0; n < 20; ++n) {
    auto p = d.step();
    if (p.poll(wait)) {
      check(!p.wait(wait), "skipped eligible orphan");
      continue;
    }
    check(!o.listingUploads && w.recovery.pending == db, "did not reach multipart listing");
    if (cancel) {
      d.cancel();
      failed(wait, kj::mv(p));
      d.reset();
      d.startInventory();
    } else {
      w.timer.advanceTo(w.timer.now() + 2 * kj::SECONDS);
      check(p.poll(wait) && !p.wait(wait), "pending timeout blocked inventory");
    }
    break;
  }
  check(w.recovery.pending == db && !o.data.contains(mark), "lost pre-mark interruption");
  if (blockSettlement) {
    auto stalled = kj::newPromiseAndFulfiller<void>();
    o.readDelay = [&](const auto& name) -> kj::Promise<void> {
      if (name == reg) co_await stalled.promise;
    };
    auto p = d.step();
    check(!p.poll(wait), "settlement did not suspend");
    w.timer.advanceTo(w.timer.now() + 2 * kj::SECONDS);
    check(p.poll(wait) && !p.wait(wait) && w.recovery.pending == db, "lost stalled publisher");
    o.readDelay = {};
  } else {
    check(!w.step() && !w.recovery.pending, "unsettled pre-mark interruption");
  }
  if (cancel) {
    unsigned reads = 0;
    o.readDelay = [&](const auto& name) -> kj::Promise<void> {
      if (name == reg || name == mark) {
        ++reads;
        w.timer.advanceTo(w.timer.now() + 600 * kj::MILLISECONDS);
        co_await kj::evalLater([]() {});
      }
    };
    check(!w.step() && reads == 1, "combined slow reconciliation reads");
    d.reset();
    d.startTenant("b");
    w.finish();
    check(reads == 1 && w.recovery.tenants == std::vector<std::string>{"b"},
        "reconciliation blocked an unrelated exact visit");
    d.startInventory();
    check(!w.step() && reads == 2, "lost reconciliation across reset");
    o.readDelay = {};
  } else {
    bool surfaced = false;
    try {
      w.finish();
    } catch (const kj::Exception& error) {
      surfaced = d.finished() && error.getType() == kj::Exception::Type::OVERLOADED;
    }
    check(surfaced && w.recovery.tenants == std::vector<std::string>{"b"} && !o.data.contains(mark),
        "retried A before B or hid its timeout");
    d.startInventory();
  }
  w.finish();
  check(o.data.contains(mark), "discarded an interrupted pre-mark observation");
}

void markTimeout(kj::WaitScope& wait) {
  World w(wait, 100, 10 * kj::SECONDS);
  auto& o = w.o;
  o.data[mark] = encodeDeletion(NamespaceDeletion{db, 1});
  w.permanent("b");
  o.add(Record{cls, "b", Record::CLASS, 1024, 1});
  o.data[key(NamespaceKey{other, true})] = encodeDeletion(NamespaceDeletion{other, 2});
  auto late = dataPrefix(cls) + "late";
  o.uploads[late] = "upload";
  auto gate = kj::newPromiseAndFulfiller<void>();
  w.recovery.gate = &gate.promise;
  w.driver.startNamespaceMarks();
  auto blocked = w.driver.step();
  check(!blocked.poll(wait) && !w.recovery.gate, "missing slow mark");
  w.timer.advanceTo(w.timer.now() + 20000 * kj::MILLISECONDS);
  check(blocked.poll(wait) && !blocked.wait(wait), "slow mark blocked its neighbor");
  check(!w.step() && !o.uploads.contains(late) && o.count("abort " + late) == 1, "missed B's late upload");
  w.recovery.reject = true;
  check(!w.step(), "later failure finished early");
  auto error = failed(wait, w.driver.step());
  check(w.driver.finished() && error.getType() == kj::Exception::Type::OVERLOADED, "lost mark timeout");
}

void slowPage(kj::WaitScope& wait) {
  World w(wait, 1000);
  auto& o = w.o;
  o.data[key(TenantIdKey{"a", false})] = encodeRegistration(TenantRegistration{"a", 1});
  w.permanent("b");
  ObjectListingPage first;
  for (unsigned n = 0; n < 1000; ++n) {
    auto id = std::string(60, '0') + std::to_string(1000 + n);
    o.add(Record{id, "a", Record::CLASS, 1024, 1});
    first.objects.push_back({key(NamespaceKey{id, false})});
  }
  first.nextToken = "later";
  o.add(Record{cls, "b", Record::CLASS, 1024, 1});
  unsigned pages = 0, reads = 0;
  o.listing = [&](auto p, auto, auto token) -> std::optional<ObjectListingPage> {
    if (p == featuresPrefix()) return ObjectListingPage{};
    if (p != namespacesPrefix()) return {};
    ++pages;
    if (token.empty()) return first;
    check(token == "later", "wrong registration continuation");
    return ObjectListingPage{{{key(NamespaceKey{cls, false})}}, {}, {}};
  };
  o.readDelay = [&](const auto& name) -> kj::Promise<void> {
    if (name.starts_with(namespacesPrefix() + "0")) {
      ++reads;
      w.timer.advanceTo(w.timer.now() + 31 * kj::MILLISECONDS);
      co_await kj::evalLater([]() {});
    }
  };
  w.driver.startInventory();
  for (unsigned n = 0; n < 1100 && !w.driver.finished(); ++n) {
    auto before = reads;
    w.step();
    check(reads <= before + 1, "unbounded registration reads per step");
  }
  check(w.driver.finished() && reads == 1000 && pages == 2 && o.data.contains(key(NamespaceKey{cls, true})),
      "slow foreign registrations stalled the later orphan");
}

void inventory(kj::WaitScope& wait) {
  World w(wait);
  auto a = w.seed("a");
  a.databases["db"] = {{db, 1, "deleting", 1024}, {}};
  a.workers["site"].namespaces["Class"] = {cls, 1, "deleting", 1024};
  w.o.seed(a);
  auto b = w.seed("b");
  markTenantDeleting(b);
  w.o.seed(b);
  w.permanent("gone");
  const auto ids = tenantIdsPrefix();
  w.o.listing = [&](auto p, auto, auto after) -> std::optional<ObjectListingPage> {
    if (p != ids) return {};
    if (after.empty()) return ObjectListingPage{{}, {}, "a/b"};
    check(after == "a/b", "lost inventory continuation");
    return ObjectListingPage{{{key(TenantIdKey{"a", false})}, {key(TenantIdKey{"b", false})},
        {key(TenantIdKey{"gone", false})}, {key(TenantIdKey{"gone", true})}}, {}, {}};
  };
  w.driver.startInventory();
  check(!w.step() && !w.driver.finished() && w.o.count("list " + ids) == 1, "empty inventory ended pass");
  w.finish();
  check(w.o.count("list " + ids) == 2 && w.recovery.tenants == std::vector<std::string>{"b", "gone"} &&
      w.recovery.namespaces == std::vector<std::string>{cls, db}, "missed deleting or permanently marked id");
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
  check(!w.step(), "failed mark finished early");
  failed(wait, d.step());
  w.recovery.reject = false;
  check(d.finished() && w.recovery.namespaces == std::vector<std::string>{db} &&
      w.o.count("list " + namespacesPrefix()) == 1, "replayed a completed id or lost failed id");
}

void deletedOwners(kj::WaitScope& wait) {
  World w(wait);
  auto& o = w.o;
  o.add(database);
  o.add(worker);
  o.add(Record{other, "b", Record::CLASS, 1024, 1});
  w.permanent("a");
  o.data[mark] = encodeDeletion(NamespaceDeletion{db, 2});
  w.driver.startNamespaceMarks();
  w.finish();
  check(w.recovery.namespaces == std::vector<std::string>{db, cls},
      "lost unmarked registration of a deleted owner or revisited a marked id");
  check(!o.count("list " + state::tenantPrefix("a")) &&
      !o.count("list " + state::manifestsPrefix("a")), "required a surviving tenant manifest");
}

void retirement(kj::WaitScope& wait) {
  World w(wait);
  auto& o = w.o;
  o.data[mark] = encodeDeletion(NamespaceDeletion{db, 1});
  auto& d = w.driver;
  d.startNamespaceMarks();
  w.finish();
  // The lower age bound after the store clock margin is 99,000 ms.
  d.startNamespaceMarks(Driver::Retirement{30000, 49000, 20000});
  w.finish();
  d.startNamespaceMarks(Driver::Retirement{UINT64_MAX, 1, 2});
  w.finish();
  check(w.recovery.namespaces == std::vector<std::string>{db, db, db} &&
      o.data.contains(mark) && !o.count("remove " + reg), "early retirement or skipped resumption");
  o.add(database);
  w.permanent("a");
  d.startNamespaceMarks(Driver::Retirement{30000, 48999, 20000});
  check(!w.step(), "missed marked registration");
  o.afterRemoval = ObjectResponse{500, {}};
  check(!w.step(), "failed retirement finished early");
  failed(wait, d.step());
  check(!o.data.contains(reg) && o.count("remove " + reg) == 1 &&
      o.data.contains(mark) && !o.count("remove " + mark), "retired on an inconclusive registration read");
  o.afterRemoval.reset();
  d.reset();
  d.startNamespaceMarks(Driver::Retirement{30000, 48999, 20000});
  w.finish();
  check(!o.data.contains(mark) && o.count("remove " + mark) == 1 &&
      w.recovery.namespaces.size() == 3, "did not finish interrupted retirement");
}

void dispatch(kj::WaitScope& wait) {
  World w(wait);
  auto& o = w.o;
  BucketRemoval<Objects> removal(w.api);
  MaintenanceDriver<Objects, BucketRemoval<Objects>, Reports> driver(
      w.api, removal, w.reports, w.timer, 30 * kj::SECONDS, 100);
  w.seed("a");
  o.add(database);
  driver.startInventory();
  for (unsigned n = 0; n < 30 && !driver.finished(); ++n) driver.step().wait(wait);
  check(driver.finished() && !o.data.contains(mark), "missing first orphan observation");

  w.seed("a", 2);
  auto gate = kj::newPromiseAndFulfiller<void>();
  unsigned probes = 0;
  bool armed = false;
  o.onUploads = [&] { ++probes; };
  o.listing = [&](auto p, auto, auto) -> std::optional<ObjectListingPage> {
    // After the emptiness probe and retained-revision listing, hold
    // the writer check in the actual publication stream.
    if (probes && p == manifestsPrefix("a") && !std::exchange(armed, true))
      o.checkingFeatures = &gate.promise;
    return {};
  };
  o.beforeCreate = [&](auto name) { check(name != mark, "expired observation dispatched a mark"); };
  auto late = prefix + "late";
  driver.startInventory();
  for (unsigned n = 0; n < 30 && !driver.finished(); ++n) {
    auto step = driver.step();
    if (!step.poll(wait)) {
      check(armed && !o.checkingFeatures && probes == 1, "wrong dispatch suspension");
      // The storage adapter measures the 100 ms window on steady_clock.
      std::this_thread::sleep_for(std::chrono::milliseconds(150));
      o.uploads[late] = "upload";
      gate.fulfiller->fulfill();
    }
    step.wait(wait);
  }
  check(driver.finished() && probes == 2 && o.uploads.contains(late) &&
      !o.data.contains(mark) && !o.count("write " + mark), "did not repeat the expired emptiness check");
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

    if (mode == 2) {
      d.reset();
      d.startInventory();
    }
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

void largeGraph(World& w, Manifest& m) {
  PackageContents packageContents;
  auto main = module(m.tenantId, "export default {}");
  w.o.data[key(main.key)] = main.bytes;
  packageContents.modules.push_back({"main.js", "esm", main.key.hash, main.bytes.size()});
  for (int i = 0; i < 20000; ++i) {
    auto name = std::to_string(i);
    auto leaf = module(m.tenantId, name);
    w.o.data[key(leaf.key)] = leaf.bytes;
    packageContents.assets.push_back({"/" + name, leaf.key.hash, "text/plain", leaf.bytes.size()});
    packageContents.assetBytes += leaf.bytes.size();
  }
  auto contents = package(m.tenantId, packageContents);
  w.o.data[key(contents.key)] = contents.bytes;
  VersionDefinition v;
  v.contentHash = contents.key.hash;
  v.assets = true;
  v.assetsNotFoundHandling = "none";
  v.compatibilityDate = "2025-01-01";
  v.versionId = "one";
  v.mainModule = "main.js";
  auto def = definition(m.tenantId, "site", v);
  w.o.data[key(def.key)] = def.bytes;
  m.workers["site"].versions["one"] = {def.key.hash, 1};
  w.o.seed(m);
}

void graphs(kj::WaitScope& wait) {
  World w(wait, 1000);
  auto& o = w.o;
  const auto empty = o.data;
  for (unsigned n = 0; n < MAINTENANCE_OPEN_SCANS; ++n) {
    auto id = "t" + std::to_string(n);
    auto m = w.seed(id);
    largeGraph(w, m);
    o.listing = [&](auto p, auto size, auto token) -> std::optional<ObjectListingPage> {
      if (p == featuresPrefix()) return ObjectListingPage{};
      if (p != tenantPrefix(id)) return {};
      ObjectListingPage page;
      auto it = token.empty() ? o.data.lower_bound(p) : o.data.upper_bound(token);
      for (; it != o.data.end() && it->first.starts_with(p); ++it) {
        if (page.objects.size() == size) {
          page.nextToken = page.objects.back().key;
          break;
        }
        page.objects.push_back({it->first});
      }
      return page;
    };
    w.driver.startTenant(id);
    w.finish();
    check(w.reports.missing.empty() && o.count("list " + tenantPrefix(id)) == 21 &&
        !w.driver.openSweeps(), "completed visit retained the asset graph");
    o.data = empty;
    o.events.clear();
  }
}

void fullTable(kj::WaitScope& wait, bool duringCheck) {
  World w(wait);
  auto& o = w.o;
  auto& d = w.driver;
  // Present one independent quiet tenant at a time. None is visited
  // again. Keep the same driver (and hence the same observation table).
  const auto empty = o.data;
  for (unsigned n = 1; n < MAINTENANCE_ORPHAN_CANDIDATES; ++n) {
    auto tenant = "t" + std::to_string(n);
    w.seed(tenant);
    o.add(Record{objectSha256(tenant), tenant, Record::CLASS, 1024, 1});
    d.startInventory();
    w.finish();
    o.data = empty;
    o.events.clear();
  }
  w.seed("a");
  o.add(database);
  d.startInventory();
  w.finish();
  w.seed("a", 2);
  o.loseNotice = true;
  d.startInventory();
  try {
    w.finish();
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
  }
  check(w.recovery.pending == db && !o.failReadBack && o.data.contains(mark), "lost full-table interruption");
  auto deleted = decodeNamespaceDeletion(o.data.at(mark));
  if (!duringCheck) {
    sweepNamespace(w.rig.names, *deleted, 200000, 1000).wait(wait);
    check(!o.data.contains(reg) && !o.data.contains(mark), "other writer did not retire X");
  }
  d.reset();
  w.seed("b");
  o.add(Record{cls, "b", Record::CLASS, 1024, 1});
  d.startInventory();
  check(!w.step() && !w.recovery.pending, "did not resolve X before B");
  if (duringCheck) {
    check(o.data.contains(reg) && o.data.contains(mark), "recovery retired X prematurely");
    o.beforeRead = [&](auto name) {
      if (name == mark) {
        o.data.erase(reg);  // Another writer finishes step 6 before the mark GET.
        o.data.erase(mark);
      }
    };
  }
  w.finish();
  o.beforeRead = {};
  check(!o.data.contains(reg) && !o.data.contains(mark), "missed concurrent retirement");
  auto second = key(NamespaceKey{cls, true});
  check(!o.data.contains(second), "marked B without observing it first");
  w.seed("b", 2);
  d.startInventory();
  w.finish();
  check(o.data.contains(second), "retired orphan still held the last observation slot");
}

// The last tenant page also consumes the transition to the namespace
// directory. A limit of one therefore reaches the guard at 131,073 keys.
void exhausted(kj::WaitScope& wait) {
  World w(wait, 1);
  auto& d = w.driver;
  w.seed("a");
  const auto gone = key(TenantIdKey{"b", true});
  w.permanent("b");
  auto late = key(CredentialKey{"b", writer, false});
  auto neighbor = key(CredentialKey{"bb", writer, false});
  auto delayed = encodeCredential({"b", writer, "tenant:b", db, {}, 1, 0});
  w.o.data[late] = delayed;
  w.o.data[neighbor] = encodeCredential({"bb", writer, "tenant:bb", cls, {}, 1, 0});
  unsigned pages = 0, count = 131073;
  w.o.listing = [&](auto p, auto, auto token) -> std::optional<ObjectListingPage> {
    if (p == tenantIdsPrefix()) {
      if (token.empty()) return ObjectListingPage{{{key(TenantIdKey{"a", false})}}, {}, "b"};
      if (token == "b") return ObjectListingPage{{{key(TenantIdKey{"b", false})}}, {}, "mark"};
      return ObjectListingPage{{{gone}}, {}, {}};
    }
    if (p != tenantPrefix("a")) return {};
    ++pages;
    auto name = pages == 1 ? obsoleteHint : pages == 2 ? key(ManifestKey{"a", 1}) : p + "z/" + std::to_string(1000000 + pages);
    return ObjectListingPage{{{name}}, {}, pages == count ? "" : std::to_string(pages)};
  };
  d.startInventory();
  bool failedAtEnd = false;
  try {
    for (unsigned i = 0; i < 131100; ++i) {
      w.o.events.clear();
      if (w.step()) break;
    }
  } catch (const kj::Exception& error) {
    failedAtEnd = d.finished() && kj::str(error.getDescription()).contains("object listing does not end");
  }
  check(failedAtEnd && pages == 131073 && w.recovery.tenants == std::vector<std::string>{"b"},
      "exhausted sweep hid failure or blocked later permanent cleanup");
  check(!w.o.data.contains(late) && w.o.data.contains(neighbor), "missed B's late credential");
  w.o.data[late] = delayed;
  d.reset();
  d.startTenant("b");
  w.finish();
  check(w.recovery.tenants == std::vector<std::string>{"b", "b"} &&
      !w.o.data.contains(late) && w.o.data.contains(neighbor), "exact visit skipped permanent cleanup");

  // Fill every guard slot, ending the exact visit at N. A permanently
  // deleted A next enters the namespace directory at the same token.
  pages = 0;
  count = 131072;
  d.startTenant("a");
  for (unsigned i = 0; i < count + 10 && !d.finished(); ++i) {
    w.o.events.clear();
    w.step();
  }
  check(d.finished() && pages == count, "failed exact visit at guard capacity");
  d.reset();
  w.o.data.erase(key(ManifestKey{"a", 1}));
  w.o.data.erase(obsoleteHint);
  w.permanent("a");
  w.o.listing = [](auto p, auto, auto token) -> std::optional<ObjectListingPage> {
    if (p == tenantIdsPrefix()) {
      if (token.empty()) return ObjectListingPage{{{key(TenantIdKey{"a", false})}}, {}, "mark"};
      if (token == "mark") return ObjectListingPage{{{dead}}, {}, "b"};
      if (token == "b") return ObjectListingPage{{{key(TenantIdKey{"b", false})}}, {}, "b-mark"};
      return ObjectListingPage{{{key(TenantIdKey{"b", true})}}, {}, {}};
    }
    if (p == namespacesPrefix() && token.empty()) return ObjectListingPage{{}, {}, "next"};
    if (p == namespacesPrefix()) return ObjectListingPage{};
    return {};
  };
  d.startInventory();
  w.finish();
  check(w.o.count("list " + namespacesPrefix()) == 4, "completed sweep retained its guard");
}

void directoryBounds(kj::WaitScope& wait) {
  for (uint32_t limit: {1, 1000}) {
    World w(wait, limit);
    uint64_t keys = 131073ULL * limit + 1;
    auto prefix = limit == 1 ? tenantIdsPrefix() : namespacesPrefix();
    w.o.listing = [&](auto p, auto size, auto) -> std::optional<ObjectListingPage> {
      if (p != prefix) return {};
      check(size == limit && keys > 0, "wrong directory page size");
      keys -= std::min<uint64_t>(size, keys);
      // The guard counts tokens. Model full pages by their last key
      // without materializing 131 million ignored names.
      return ObjectListingPage{{{prefix + "unknown/" + std::to_string(1000000000 - keys)}}, {},
          keys ? std::to_string(keys) : ""};
    };
    if (limit == 1) w.driver.startInventory();
    else w.driver.startNamespaceMarks();
    for (unsigned n = 0; n < 131072; ++n) {
      w.o.events.clear();
      check(!w.step(), "directory guard fired early");
    }
    auto error = failed(wait, w.driver.step());
    check(keys == 1 && !w.driver.finished() &&
        kj::str(error.getDescription()).contains("object listing does not end"), "accepted oversized directory");
  }
}

}  // namespace

int main(int argc, char** argv) {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  if (argc == 2 && std::string_view(argv[1]) == "--periodic") {
    periodic(wait);
    unfinished(wait);
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "--graphs") {
    graphs(wait);
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "--capacity") {
    fullTable(wait, false);
    fullTable(wait, true);
    exhausted(wait);
    directoryBounds(wait);
    return 0;
  }
  reports(wait);
  prune(wait);
  admission(wait);
  replay(wait);
  unconfirmed(wait);
  confirmDelete(wait);
  deadline(wait);
  pendingTimeout(wait, false);
  pendingTimeout(wait, true);
  pendingTimeout(wait, false, true);
  markTimeout(wait);
  slowPage(wait);
  inventory(wait);
  cycles(wait);
  cancellation(wait);
  deletedOwners(wait);
  retirement(wait);
  dispatch(wait);
  interrupted(wait);
}
