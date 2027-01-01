#include "bucket-removal.h"
#include "bucket-maintenance.h"
#include "bucket-test-support.h"
#include "restore-reservation.h"

#include <sstream>

template class coworkerd::control::BucketRemoval<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

struct Removal {
  kj::TimerImpl clock{kj::origin<kj::TimePoint>()};
  Rig rig;
  Objects& o = rig.o;
  std::function<kj::Promise<void>(Record)> stop;
  BucketWriter<Objects> api{o, o.marker, o.local, {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes,
      [this] { return o.writerAllowed; }, [this](Record r) -> kj::Promise<void> {
    auto name = key(NamespaceKey{r.namespaceId, true});
    check(o.data.contains(name), "stop before durable mark");
    o.events.push_back("stop " + r.namespaceId);
    if (stop) co_await stop(r);
  }, &clock}};
  BucketRemoval<Objects> remove{api};

  explicit Removal(kj::WaitScope& wait, MemberFeatures::Role role = MemberFeatures::CONTROL_PLANE,
      std::string tenant = "a"): rig(role) {
    rig.seed(tenant);
    o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
    api.check().wait(wait);
  }
};

std::string snapshot(const std::string& id) {
  const data::Database actor{{id, databaseRootId(id)}, 0};
  return data::key(data::FileKey{actor, {data::File::SNAPSHOT, 1, 3, 1}});
}

void recoverMapping(kj::WaitScope& wait) {
  for (auto target: {database, worker}) {
    Removal r(wait);
    auto& o = r.o;
    auto name = key(NamespaceKey{target.namespaceId, true});
    o.beforeCreate = [&](auto k) { if (k == name) failStorage("mark interrupted"); };
    failed(wait, r.remove.removeNamespace("a", target.kind, target.namespaceId));
    auto marked = o.revision(2);
    check(!o.data.contains(name) && !o.count("stop " + target.namespaceId) &&
        (target == database ? marked.databases.at("db").status :
        marked.workers.at("worker").namespaces.at("class").status) == "deleting",
        "expected only the deleting revision");
    o.beforeCreate = {};
    r.remove.resumeNamespace(target.namespaceId).wait(wait);
    auto released = o.revision(3);
    check(released.databases.empty() == (target == database) &&
        released.workers.at("worker").namespaces.empty() == (target == worker) &&
        o.data.contains(name) && o.count("stop " + target.namespaceId) == 1,
        "recovery repeated the mark revision or lost the mapping");
  }
}

void loseWrite() {
  auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost write reply"));
  markWriteOutcomeUnknown(error);
  kj::throwFatalException(kj::mv(error));
}

// A fresh request or maintenance can meet a deleting revision whose
// publisher never got as far as writing the notice. No namespace work
// will incidentally wake a reader of this tenant.
void resumeUnannounced(kj::WaitScope& wait) {
  for (bool maintenance: {true, false}) {
    Removal r(wait);
    auto& o = r.o;
    auto head = o.revision(1);
    head.workers.clear();
    head.databases.clear();
    o.seed(head);
    o.data.erase(reg);
    o.data.erase(key(NamespaceKey{cls, false}));
    o.failPublication = 2;
    auto error = failed(wait, r.remove.removeTenant("a"));
    check(isWriteOutcomeUnknown(error) && o.revision(2).status == "deleting" && !o.data.contains(dead),
        "did not interrupt the first deleting revision");
    BucketRemoval<Objects> fresh(r.api);
    auto resume = [&] { return maintenance ? fresh.resumeTenant("a") : fresh.removeTenant("a"); };
    failed(wait, resume());
    check(!o.data.contains(dead), "permanent deletion skipped a failed repair");
    o.failPublication = 0;
    auto notice = key(ChangeKey{GLOBAL_WRITER, 1});
    o.beforeCreate = [&](const auto& name) {
      if (name == dead) check(o.data.contains(notice), "permanent mark preceded the repair");
    };
    resume().wait(wait);
    auto change = decodeChange(o.data.at(notice));
    check(o.data.contains(dead) && change && change->revisions == Cursor{{"a", 2}} &&
        o.count("write " + key(ManifestKey{"a", 2})) == 1 &&
        o.count("write " + key(ManifestKey{"a", 3})) == 0,
        maintenance ? "maintenance purged without notice" : "DELETE retry purged without notice");
  }
}

void attemptedRevision(kj::WaitScope& wait) {
  for (bool whole: {false, true}) {
    for (uint64_t revision: {2, 3}) {
      for (bool committed: {false, true}) {
        Removal r(wait);
        auto& o = r.o;
        auto name = key(ManifestKey{"a", revision});
        if (committed) {
          o.failPublication = revision;
        } else {
          o.beforeCreate = [&](auto k) { if (k == name) loseWrite(); };
        }
        auto error = failed(wait, whole ? r.remove.removeTenant("a") :
            r.remove.removeNamespace("a", Record::DATABASE, db));
        auto attempt = tenantWriteAttempt(error);
        check(isWriteOutcomeUnknown(error) && attempt && attempt->tenantId == "a" &&
            attempt->revision == revision && o.count("write " + name) == 1 &&
            o.data.contains(name) == committed && !o.data.contains(dead),
            "lost deletion attempt or replayed a PUT");
      }
    }
  }

  for (uint64_t revision: {2, 3}) {
    Removal r(wait);
    auto& o = r.o;
    auto proposal = key(ManifestKey{"a", revision});
    o.beforeCreate = [&](auto k) { if (k == proposal) loseWrite(); };
    failed(wait, deleteNamespace(r.rig.names, database, 30));
    for (const auto& interrupted: {reg, mark, key(TenantIdKey{"a", false})}) {
      o.beforeRead = [&](auto k) { if (k == interrupted) failStorage("interrupted confirmation"); };
      auto error = failed(wait, deleteNamespace(r.rig.names, database, 30));
      auto attempt = tenantWriteAttempt(error);
      check(isWriteOutcomeUnknown(error) && attempt && attempt->tenantId == "a" &&
          attempt->revision == revision && o.count("write " + proposal) == 1,
          "forgot unresolved attempt on retry");
    }
    o.beforeRead = {};
  }

  {
    Removal r(wait);
    auto& o = r.o;
    auto m = o.revision(1);
    m.hostnames["site.test"] = {"01", 1};
    o.seed(m);
    m.tenantId = "b";
    m.hostnames["site.test"] = {"1", 1};
    m.databases.clear();
    m.workers.clear();
    o.seed(m);
    o.data[key(TenantIdKey{"b", false})] = encodeRegistration(TenantRegistration{"b", 1});
    o.data[key(HostnameKey{"site.test", 1})] = encodeClaim({"site.test", "b", "1", 1});
    auto repair = key(ManifestKey{"a", 2});
    o.afterCreate = [&](auto name) {
      if (name != repair) return;
      o.beforeHead = [&](auto k) { if (k == repair) failStorage("lost repair read-back"); };
      loseWrite();
    };
    auto error = failed(wait, r.remove.removeNamespace("a", Record::DATABASE, db));
    auto attempt = tenantWriteAttempt(error);
    check(isWriteOutcomeUnknown(error) && attempt && attempt->tenantId == "a" && attempt->revision == 2 &&
        o.revision(2).hostnames.empty() && o.revision(2).databases.at("db").status == "active" &&
        !o.data.contains(mark), "lost hostname repair attempt");
  }

  Removal r(wait);
  r.o.beforeCreate = [](auto k) { if (k == mark) loseWrite(); };
  auto error = failed(wait, r.remove.removeNamespace("a", Record::DATABASE, db));
  check(isWriteOutcomeUnknown(error) && !tenantWriteAttempt(error) && r.o.count("write " + mark) == 1 &&
      !r.o.count("stop " + db), "assigned a revision to the namespace mark or retried it");
}

bool announced(const Objects& o, const std::string& id) {
  for (const auto& [k, v]: o.data) {
    if (!k.starts_with(changesPrefix())) continue;
    auto change = decodeChange(v);
    if (change && change->deletedNamespaces == std::vector{id}) return true;
  }
  return false;
}

void quotaAfterPurge(kj::WaitScope& wait) {
  for (unsigned path: {0, 1, 2, 3}) {
    Removal r(wait);
    auto& o = r.o;
    auto full = o.revision(1);
    full.quotas.durableObjectNamespaces = 2;
    o.seed(full);
    const data::Database source{{db, databaseRootId(db)}, 0};
    const data::Database actor{{cls, other}, 0};
    const auto bytes = data::key(data::FileKey{actor, {data::File::SNAPSHOT, 1, 3, 1}});
    const auto part = data::key(data::FileKey{actor, {data::File::SMALL_LOG, 4, 4, 1}});
    o.data[snapshot(db)] = "neighbor";
    o.data[bytes] = "stored";
    o.uploads[part] = "part";
    RestoreReservations reservations(r.rig.names.tenants, r.rig.names);
    unsigned selected = 0;
    auto reserve = [&] {
      return reservations.reserve({"a", "copy", "Restore-00000001", source, int64_t(100)},
          [&](data::Database from, RestorePoint requested) -> kj::Promise<std::optional<data::RestoreRequest>> {
        ++selected;
        co_return data::RestoreRequest{db, requested, {from, 2, (uint64_t{1} << 63) | 17, other}};
      });
    };
    failed(wait, reserve());
    auto gate = kj::newPromiseAndFulfiller<void>();
    r.stop = [&](Record record) -> kj::Promise<void> {
      check(record == worker && announced(o, cls), "stop before confirmed class announcement");
      co_await gate.promise;
    };
    auto removal = r.remove.removeNamespace("a", Record::CLASS, cls, 30);
    check(!removal.poll(wait) && o.count("stop " + cls) == 1 && o.uploads.contains(part) &&
        o.data.contains(bytes), "purged before local stop");
    failed(wait, reserve());
    o.failAbort = true;
    gate.fulfiller->fulfill();
    failed(wait, kj::mv(removal));
    r.stop = {};
    failed(wait, reserve());
    o.failAbort = false;
    o.failDelete = true;
    failed(wait, r.remove.resumeNamespace(cls));
    failed(wait, reserve());
    check(!selected && !o.uploads.contains(part) && o.data.contains(bytes) &&
        o.revision(2).workers.at("worker").namespaces.at("class").status == "deleting" &&
        !o.data.contains(key(ManifestKey{"a", 3})), "quota returned before purge");

    o.failDelete = false;
    if (path) {
      o.failPublication = 3;
      auto error = failed(wait, r.remove.resumeNamespace(cls));
      check(isWriteOutcomeUnknown(error) && o.data.contains(key(ManifestKey{"a", 3})),
          "expected lost release publication");
      if (path == 3) {
        BucketRemoval interrupted(r.api);
        failed(wait, interrupted.retireNamespace({cls, 30}, 10, 20, 30));
        check(o.data.contains(key(NamespaceKey{cls, false})) && o.data.contains(key(NamespaceKey{cls, true})),
            "lost retirement evidence during publication");
      }
      o.failPublication = 0;
      if (path >= 2) {
        if (path == 3) {
          BucketRemoval another(r.api);
          another.retireNamespace({cls, 30}, 10, 20, 30).wait(wait);
          check(!o.data.contains(key(NamespaceKey{cls, false})) &&
              !o.data.contains(key(NamespaceKey{cls, true})),
              "retired registration before release publication");
        }
        r.remove.removeNamespace("a", Record::CLASS, cls).wait(wait);
        bool published = false;
        for (auto& [k, v]: o.data) {
          if (!k.starts_with(changesPrefix())) continue;
          auto change = decodeChange(v);
          if (change && change->revisions == Cursor{{"a", 3}}) published = true;
        }
        check(published && o.count("write " + key(ManifestKey{"a", 3})) == 1 &&
            !o.data.contains(key(ManifestKey{"a", 4})), "retry lost release publication");
      }
    } else {
      r.remove.resumeNamespace(cls).wait(wait);
      auto notice = decodeChange(o.data.at(key(ChangeKey{GLOBAL_WRITER, 5})));
      check(notice && notice->revisions == Cursor{{"a", 3}}, "missing step 5 change");
    }
    // A separate tenant reader catches up by listing even after a
    // lost publication. Only removal of this id frees the occupied slot.
    auto observed = r.rig.names.tenants.read("a").wait(wait);
    check(observed && observed->revision == 3 && observed->workers.at("worker").namespaces.empty() &&
        observed->databases == full.databases && !o.data.contains(bytes) && o.data.contains(snapshot(db)),
        "release lost a neighbor or left the class charged");
    auto copy = reserve().wait(wait);
    check(selected == 1 && !copy.active && copy.reservation.target.object.namespaceId != cls &&
        o.revision(4).databases.size() == 2, "could not reuse the released quota");
  }
}

void activeBudget(kj::WaitScope& wait) {
  for (bool afterPurge: {false, true}) {
    Removal r(wait);
    auto& o = r.o;
    const auto dataKey = snapshot(db);
    o.data[dataKey] = "stored";
    if (afterPurge) {
      o.beforeRead = [&](const auto& k) {
        if (k == dead && o.data.contains(mark) && o.uploads.empty() && !o.data.contains(dataKey))
          failStorage("interrupted before step 5");
      };
      failed(wait, r.remove.removeNamespace("a", Record::DATABASE, db, 30));
      o.beforeRead = {};
      check(o.data.contains(mark) && !o.data.contains(dataKey) && o.uploads.empty() &&
          o.revision(2).databases.at("db").status == "deleting" &&
          !o.data.contains(key(ManifestKey{"a", 3})), "missed step 5 boundary");
    }
    auto current = o.revision(afterPurge ? 2 : 1);
    auto smaller = current;
    smaller.databases.clear();
    // Even after releasing the id the active manifest exceeds this
    // write limit, but it remains well within the retained read budget.
    auto budget = encodedManifestSize(smaller) - 1;
    BucketWriter<Objects> lowered(o, o.marker, o.local, {"entry.test", {budget}, 60000,
        ManifestLimits{}.encodedBytes, [] { return true; }, [](Record) -> kj::Promise<void> { co_return; }});
    lowered.check().wait(wait);
    BucketRemoval removal(lowered);
    if (afterPurge) {
      removal.removeNamespace("a", Record::DATABASE, db, 30).wait(wait);
    } else {
      auto error = failed(wait, removal.removeNamespace("a", Record::DATABASE, db, 30));
      auto refusal = tenantRefusal(error);
      check(refusal && refusal->status == 413 && refusal->code == "MANIFEST_TOO_LARGE" &&
          !o.data.contains(key(ManifestKey{"a", 2})) && !o.data.contains(mark) && o.data.contains(dataKey) &&
          !o.uploads.empty() && lowered.read("a").wait(wait) == current, "relaxed the initial mark");
      r.remove.removeNamespace("a", Record::DATABASE, db, 30).wait(wait);
    }
    auto released = o.revision(3);
    smaller.revision = 3;
    smaller.writer = released.writer;
    smaller.computation = released.computation;
    check(released == smaller && encodedManifestSize(released) > budget && o.uploads.empty() &&
        !o.data.contains(dataKey), "release changed unrelated fields or missed the write limit");
    markTenantDeleting(released);
    ++released.revision;
    check(encodedManifestSize(released) <= ManifestLimits{}.encodedBytes, "lost tenant deletion reserve");
  }
}

void scopedRecovery(kj::WaitScope& wait) {
  Removal r(wait);
  auto& o = r.o;
  const auto bare = key(TenantIdKey{"bare", false});
  o.data[bare] = encodeRegistration(TenantRegistration{"bare", 7});
  o.add({other, "a", Record::CLASS, 1024, 8});
  auto unchanged = o.data;
  r.remove.resumeTenant("bare").wait(wait);
  r.remove.resumeTenant("a").wait(wait);
  for (const auto& id: {db, cls, other}) r.remove.resumeNamespace(id).wait(wait);
  failed(wait, r.remove.removeNamespace("aa", Record::DATABASE, db));
  failed(wait, r.remove.removeNamespace("a", Record::CLASS, db));
  check(o.data == unchanged && !o.count("stop " + db) && !o.count("stop " + cls),
      "resumed a live entry, adopted a reservation or accepted a foreign mapping");

  // A retry after name reuse has authority over the old id alone.
  r.remove.removeNamespace("a", Record::DATABASE, db).wait(wait);
  auto replacement = o.revision(3);
  replacement.revision = 4;
  const std::string fresh(64, 'f');
  replacement.databases["db"] = {{fresh, 4, "active", 1024}, {}};
  o.add({fresh, "a", Record::DATABASE, 1024, 25});
  o.seed(replacement);
  r.remove.resumeNamespace(db).wait(wait);
  check(!o.data.contains(key(NamespaceKey{fresh, true})) && !o.count("stop " + fresh) &&
      r.api.read("a").wait(wait) == replacement, "retried by name");

  {
    Removal tool(wait, MemberFeatures::TOOL);
    auto& o = tool.o;
    auto item = key(CredentialKey{"a", std::string(16, '1'), false});
    o.data[item] = "fixture";
    auto before = o.data;
    auto calls = o.events.size();
    failed(wait, kj::evalNow([&] { return tool.remove.removeTenant("a"); }));
    check(o.data == before && calls == o.events.size(), "tool touched live tenant");
    o.data[dead] = encodeDeletion(TenantDeletion{"a", 20});
    o.data[item] = "late";
    before = o.data;
    failed(wait, kj::evalNow([&] { return tool.remove.resumeTenant("a"); }));
    check(o.data == before && calls == o.events.size(), "tool touched late credentials");
  }

  for (auto role: {MemberFeatures::CONTROL_PLANE, MemberFeatures::TOOL}) {
    Removal system(wait, role, DEFAULT_TENANT);
    auto& store = system.o;
    auto before = store.data;
    auto calls = store.events.size();
    failed(wait, kj::evalNow([&] { return system.remove.removeTenant(DEFAULT_TENANT); }));
    failed(wait, kj::evalNow([&] { return system.remove.resumeTenant(DEFAULT_TENANT); }));
    check(before == store.data && calls == store.events.size(), "touched default tenant");
    auto close = [&] { return system.remove.removeNamespace(DEFAULT_TENANT, Record::CLASS, cls); };
    if (role == MemberFeatures::CONTROL_PLANE) {
      failed(wait, kj::evalNow(close));
      check(calls == store.events.size() && before == store.data, "API touched system namespace");
    } else {
      close().wait(wait);
      auto head = system.api.read(DEFAULT_TENANT).wait(wait);
      check(head && head->status == "active" && head->workers.at("worker").namespaces.empty() &&
          head->databases.at("db").id == db, "tool closed the system tenant");
    }
  }
}

void tenantCleanup(kj::WaitScope& wait) {
  Removal r(wait);
  auto& o = r.o;
  auto credential = key(CredentialKey{"a", std::string(16, '1'), false});
  auto neighbor = key(CredentialKey{"aa", std::string(16, '1'), false});
  auto late = key(ManifestKey{"a", 1});
  auto original = o.data.at(late);
  o.data[credential] = o.data[neighbor] = "record";
  r.stop = [&](Record record) -> kj::Promise<void> {
    check(announced(o, record.namespaceId) && o.data.contains(credential) && !o.data.contains(dead),
        "credentials removed before stop or stop before notice");
    if (record == worker) failStorage("stop interrupted");
    co_return;
  };
  failed(wait, r.remove.removeTenant("a", 60));
  check(o.revision(3).status == "deleting" && o.revision(3).databases.empty() &&
      !o.revision(3).workers.at("worker").namespaces.empty() && o.data.contains(credential) &&
      !o.data.contains(dead), "lost interrupted tenant");
  r.stop = {};
  BucketRemoval restarted(r.api);
  bool closed = false;
  o.beforeDelete = [&](const auto& k) {
    if (k != credential) return;
    auto head = o.revision(4);
    check(head.databases.empty() && head.workers.at("worker").namespaces.empty() &&
        !o.data.contains(dead), "credentials removed out of order");
    closed = true;
  };
  restarted.resumeTenant("a").wait(wait);
  auto first = o.data.at(dead);
  check(closed && !o.data.contains(credential) && !o.data.contains(late) && !o.data.contains(obsoleteHint) &&
      o.data.contains(neighbor) && o.data.contains(key(TenantIdKey{"a", false})), "tenant purge incomplete");

  o.beforeDelete = {};
  o.data[credential] = "late";
  o.data[late] = original;
  o.add({other, "a", Record::DATABASE, 1024, 1});
  restarted.resumeTenant("a").wait(wait);
  restarted.resumeNamespace(other).wait(wait);
  auto orphanMark = key(NamespaceKey{other, true});
  check(!o.data.contains(orphanMark) && !o.data.contains(credential) && !o.data.contains(late) &&
      o.data.at(dead) == first && o.data.contains(neighbor), "late cleanup touched an empty orphan or neighbor");
  o.uploads[snapshot(other)] = "unfinished";
  restarted.resumeNamespace(other).wait(wait);
  check(o.data.contains(orphanMark) && o.uploads.empty() && o.count("stop " + other) == 1 &&
      !o.data.contains(obsoleteHint), "lost late upload without a live manifest");
}

void retirement(kj::WaitScope& wait) {
  Removal r(wait);
  auto& o = r.o;
  r.remove.removeNamespace("a", Record::DATABASE, db, 30).wait(wait);
  auto late = snapshot(db);
  o.data[late] = "late";
  auto retire = [&] { return r.remove.retireNamespace({db, 30}, 1000, 1000, 1000); };
  o.date = 4999;
  retire().wait(wait);
  check(o.data.contains(reg) && o.data.contains(mark) && o.data.contains(late), "retired too early");
  o.date = 5000;
  o.afterRemoval = ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
  failed(wait, retire());
  check(!o.data.contains(reg) && o.data.contains(mark) && !o.data.contains(late),
      "missing registration proof or late object");
  o.afterRemoval.reset();
  retire().wait(wait);
  check(!o.data.contains(mark) && o.data.contains(key(NamespaceKey{cls, false})), "failed to retire one mark");
}

// The two candidates are outside all revisions. The fixture advances
// each owner once after the first observation. Age checks use a fixed
// store clock and do not depend on how fast the process runs.
struct Checks final: OrphanChecks {
  Removal& r;
  struct Reports {
    void reportMissing(std::string, std::string, std::string, CodeKey) { KJ_UNREACHABLE; }
    void reportUnreferenced(CodeKey, uint64_t) { KJ_UNREACHABLE; }
    void reportDeleted(std::string, std::string) { KJ_UNREACHABLE; }
  } reports;
  BucketMaintenance<Objects, Reports> maintenance;
  explicit Checks(Removal& r): r(r), maintenance(r.rig.names, reports, 10) {}
  uint64_t clock = 10, age = 200;
  uint64_t monotonicMs() const override { return clock; }
  uint64_t nowUnixMs() const override { return 30; }
  kj::Promise<NamespaceBase> current(std::string tenant) override {
    auto head = co_await r.api.read(tenant);
    check(head.has_value(), "missing orphan owner");
    co_return NamespaceBase{head->revision, false};
  }
  kj::Promise<uint64_t> ageMs(std::string) override { return age; }
  kj::Promise<bool> dataEmpty(std::string id) override {
    co_return !(co_await r.rig.names.hasDataOrUploads(id));
  }
  kj::Promise<bool> retainedReferences(std::string id) override {
    return maintenance.retainedReferences(std::move(id));
  }
};

void pendingBudget(kj::WaitScope& wait) {
  for (bool interrupted: {false, true}) {
    Removal r(wait);
    Checks checks(r);
    auto& o = r.o;
    auto mapped = o.revision(1);
    auto empty = mapped;
    empty.databases.clear();
    o.seed(empty);
    BucketWriter<Objects> api(o, o.marker, o.local, {"entry.test", {encodedManifestSize(empty) - 1},
        60000, ManifestLimits{}.encodedBytes, [] { return true; }, [](Record) -> kj::Promise<void> {
      co_return;
    }});
    api.check().wait(wait);
    BucketRemoval low(api);
    OrphanSweep x(db);
    auto sweep = [&] { return low.runOrphan(db, x, checks, 100, 10); };
    check(!sweep().wait(wait), "missing first observation");
    if (interrupted) {
      auto gate = kj::newPromiseAndFulfiller<void>();
      o.checkingFeatures = &gate.promise;
      auto task = sweep();
      check(!task.poll(wait) && low.pendingNamespace() == db, "candidate not suspended");
    }

    // A writer with the original budget wins introduction and gets as
    // far as the mark. Recovery must verify the neighboring class too.
    mapped.revision = 2;
    mapped.databases["db"] = {{db, 2, "active", 1024}, {}};
    o.seed(mapped);
    o.failAbort = true;
    failed(wait, r.remove.removeNamespace("a", Record::DATABASE, db, 30));
    o.failAbort = false;
    auto prior = o.count("get " + key(NamespaceKey{cls, false}));
    if (interrupted) low.resumePending().wait(wait);
    else check(sweep().wait(wait), "orphan sweep did not finish the mapped deletion");
    check(!low.pendingNamespace() && o.revision(4).databases.empty() &&
        o.revision(4).workers == mapped.workers && o.uploads.empty() &&
        o.count("get " + key(NamespaceKey{cls, false})) > prior, "left a charged or pinned orphan");

    empty.tenantId = "b";
    empty.workers.clear();
    o.seed(empty);
    o.data[key(TenantIdKey{"b", false})] = encodeRegistration(TenantRegistration{"b", 1});
    o.add({other, "b", Record::DATABASE, 1024, 1});
    o.data[key(NamespaceKey{other, true})] = encodeDeletion(NamespaceDeletion{other, 10});
    o.uploads[snapshot(other)] = "part";
    OrphanSweep y(other);
    check(low.runOrphan(other, y, checks, 100, 10).wait(wait) && o.uploads.empty(),
        "active tenant budget blocked another owner");
  }
}

void dispatchWindow(kj::WaitScope& wait) {
  for (bool retire: {false, true}) {
    Removal r(wait);
    Checks checks(r);
    checks.age = 61000;
    auto& o = r.o;
    auto name = key(NamespaceKey{other, true});
    auto registration = key(NamespaceKey{other, false});
    o.add({other, "a", Record::DATABASE, 1024, 1});
    OrphanSweep x(other), y(other);
    BucketRemoval another(r.api);
    check(!r.remove.runOrphan(other, x, checks, 60000, 100).wait(wait) &&
        !another.runOrphan(other, y, checks, 60000, 100).wait(wait), "missing first observation");
    auto m = o.revision(1);
    m.revision = 2;
    o.seed(m);
    auto gate = kj::newPromiseAndFulfiller<void>();
    unsigned checksMade = 0;
    o.onUploads = [&] {
      if (++checksMade == 1) o.checkingFeatures = &gate.promise;
    };
    auto attempt = r.remove.runOrphan(other, x, checks, 60000, 100);
    check(!attempt.poll(wait) && !o.checkingFeatures && checksMade == 1 && !o.data.contains(name),
        "did not suspend the final writer check");
    if (retire) {
      check(another.runOrphan(other, y, checks, 60000, 100).wait(wait), "concurrent purge failed");
      another.retireNamespace({other, 30}, 10, 20, 30).wait(wait);
      check(!o.data.contains(name) && !o.data.contains(registration), "second writer did not retire");
    } else {
      o.uploads[snapshot(other)] = "late";
    }
    checks.clock += 150;
    gate.fulfiller->fulfill();
    check(!attempt.wait(wait) && !o.data.contains(name) && !r.remove.pendingNamespace() &&
        o.count("write " + name) == unsigned(retire) &&
        (retire || (checksMade == 2 && o.uploads.contains(snapshot(other)))),
        "expired sweep dispatched a stale mark");
  }
}

void lateOrphanRelease(kj::WaitScope& wait) {
  Removal r(wait);
  Checks checks(r);
  auto& o = r.o;
  o.add({other, "a", Record::DATABASE, 1024, 1});
  OrphanSweep sweep(other);
  {
    auto gate = kj::newPromiseAndFulfiller<void>();
    o.checkingFeatures = &gate.promise;
    auto interrupted = r.remove.runOrphan(other, sweep, checks, 100, 10);
    check(!interrupted.poll(wait) && !o.checkingFeatures && r.remove.pendingNamespace() == other,
        "lost candidate before the first read");
  }
  auto m = o.revision(1);
  m.revision = 2;
  m.databases["added"] = {{other, 2, "active", 1024}, {}};
  o.seed(m);
  r.stop = [](Record) -> kj::Promise<void> { failStorage("interrupted after mark"); };
  failed(wait, r.remove.removeNamespace("a", Record::DATABASE, other, 30));
  r.stop = {};
  auto release = key(ManifestKey{"a", 4});
  o.afterCreate = [&](auto name) {
    if (name != release) return;
    auto released = o.revision(4);
    for (auto revision: {5, 6}) {
      released.revision = revision;
      o.seed(released);
    }
    o.data.erase(name);
  };
  auto error = failed(wait, r.remove.resumePending());
  auto attempt = tenantWriteAttempt(error);
  check(isWriteOutcomeUnknown(error) && attempt && attempt->revision == 4 &&
      r.remove.pendingNamespace() == other && !o.revision(6).databases.contains("added"),
      "late release was not terminal");
  r.remove.resumePending().wait(wait);
  check(!r.remove.pendingNamespace() && o.count("write " + release) == 1 &&
      !o.data.contains(key(ManifestKey{"a", 7})), "replayed the late release");
  OrphanSweep next(db);
  check(!r.remove.runOrphan(db, next, checks, 100, 10).wait(wait), "lost the next sweep");
}

void interruptedOrphan(kj::WaitScope& wait) {
  for (bool retired: {false, true}) {
    Removal r(wait);
    auto& o = r.o;
    Checks checks(r);
    const std::string second(64, 'f');
    const auto firstKey = key(NamespaceKey{other, false});
    const auto firstMark = key(NamespaceKey{other, true});
    o.add({other, "a", Record::DATABASE, 1024, 1});
    o.add({second, "b", Record::CLASS, 1024, 1});
    auto a = o.revision(1), b = a;
    b.tenantId = "b";
    b.databases.clear();
    b.workers.clear();
    o.data[key(TenantIdKey{"b", false})] = encodeRegistration(TenantRegistration{"b", 1});
    o.seed(b);
    OrphanSweep x(other), y(second);
    auto run = [&](std::string id, OrphanSweep& sweep) {
      return r.remove.runOrphan(id, sweep, checks, 100, 10);
    };
    check(!run(other, x).wait(wait) && !run(second, y).wait(wait), "marked on first sight");
    a.revision = b.revision = 2;
    o.seed(a);
    o.seed(b);

    std::string notice;
    o.afterCreate = [&](auto k) {
      if (k.starts_with(changesPrefix())) {
        notice = k;
        loseWrite();
      }
    };
    o.beforeRead = [&](auto k) { if (k == notice) failStorage("lost notice read-back"); };
    auto error = failed(wait, run(other, x));
    check(isWriteOutcomeUnknown(error) && !notice.empty() && o.data.contains(firstMark) &&
        !o.count("stop " + other) && r.remove.pendingNamespace() == other, "lost interrupted orphan");
    o.afterCreate = {};
    o.beforeRead = {};
    if (retired) {
      BucketRemoval another(r.api);
      another.retireNamespace({other, 30}, 10, 20, 30).wait(wait);
      check(!o.data.contains(firstKey) && !o.data.contains(firstMark), "external retirement failed");
    }

    o.beforeRead = [&](auto k) { if (k == firstKey) failStorage("inconclusive registration"); };
    failed(wait, r.remove.resumePending());
    failed(wait, run(second, y));
    check(r.remove.pendingNamespace() == other && !o.data.contains(key(NamespaceKey{second, true})),
        "lost pending id on incomplete read or admitted another orphan");
    o.beforeRead = {};
    auto reads = o.count("get " + firstKey);
    auto noticeCount = [&] {
      return std::count_if(o.data.begin(), o.data.end(), [](const auto& entry) {
        return entry.first.starts_with(changesPrefix());
      });
    };
    const auto before = noticeCount();
    r.remove.resumePending().wait(wait);
    check(!r.remove.pendingNamespace() && o.count("get " + firstKey) > reads &&
        o.count("write " + notice) == 1 && noticeCount() == before + (retired ? 0 : 1) && o.count("stop " + other) == 1 &&
        o.data.contains(firstKey) == !retired && o.data.contains(firstMark) == !retired,
        "failed to settle the original binding or repeated an expired notice");
    check(run(second, y).wait(wait) && o.count("stop " + second) == 1 && announced(o, second) &&
        o.data.contains(key(NamespaceKey{second, false})) && o.data.contains(key(NamespaceKey{second, true})),
        "blocked the next owner or lost its observation");
  }
}

void prunedNotice(kj::EventLoop& loop, kj::WaitScope& wait) {
  bool cancelled = false;
  for (unsigned turns = 0; turns <= 16; ++turns) {
    Removal r(wait);
    auto& o = r.o;
    Checks checks(r);
    o.add({other, "a", Record::DATABASE, 1024, 1});
    OrphanSweep x(other);
    auto run = [&] { return r.remove.runOrphan(other, x, checks, 100, 10); };
    check(!run().wait(wait), "premature orphan mark");
    auto a = o.revision(1);
    a.revision = 2;
    o.seed(a);
    auto gate = kj::newPromiseAndFulfiller<void>();
    o.publishing = &gate.promise;
    {
      auto purge = run();
      check(!purge.poll(wait) && !o.publishing, "orphan notice not suspended");
      gate.fulfiller->fulfill();
      loop.run(turns);
    }
    if (!r.remove.pendingNamespace() || o.count("stop " + other)) continue;
    std::string notice;
    for (auto& [k, v]: o.data) if (k.starts_with(changesPrefix())) notice = k;
    check(!notice.empty(), "no orphan notice");
    // Pruning always leaves a higher position behind.
    o.data[key(ChangeKey{GLOBAL_WRITER, 2})] = encodeChange({{{"a", 2}}, {}, {}});
    o.data.erase(notice);
    auto reads = o.count("get " + notice);
    r.remove.resumePending().wait(wait);
    r.remove.resumePending().wait(wait);
    if (o.count("write " + notice) != 1 || o.count("get " + notice) != reads) continue;
    check(!r.remove.pendingNamespace() && o.count("stop " + other) == 1,
        "cancelled delivery prevented purge");
    const std::string second(64, 'f');
    a.tenantId = "b";
    a.revision = 1;
    a.databases.clear();
    a.workers.clear();
    o.data[key(TenantIdKey{"b", false})] = encodeRegistration(TenantRegistration{"b", 1});
    o.seed(a);
    o.add({second, "b", Record::CLASS, 1024, 1});
    OrphanSweep y(second);
    check(!r.remove.runOrphan(second, y, checks, 100, 10).wait(wait), "premature second mark");
    a.revision = 2;
    o.seed(a);
    check(r.remove.runOrphan(second, y, checks, 100, 10).wait(wait), "blocked second tenant");
    cancelled = true;
  }
  check(cancelled, "did not cover cancelled delivery after confirmation");
}

void removalAdmission(kj::WaitScope& wait) {
  Removal r(wait);
  std::ostringstream log;
  auto sink = std::cerr.rdbuf(log.rdbuf());
  KJ_DEFER(std::cerr.rdbuf(sink));
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> gates;
  std::vector<kj::Promise<void>> held;
  for (int i = 0; i < 3; ++i) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    r.o.checkingFeatures = &gate.promise;
    held.push_back(r.remove.removeTenant("tenant" + std::to_string(i)));
    check(!held.back().poll(wait) && !r.o.checkingFeatures, "tenant removal missed admission");
    gates.push_back(kj::mv(gate.fulfiller));
  }
  auto next = r.remove.resumeNamespace(db);
  check(!next.poll(wait), "maintenance bypassed the removal limit");
  r.clock.advanceTo(r.clock.now() + 9 * kj::SECONDS);
  // An ordinary writer wakes the queue but cannot grant removal capacity.
  r.api.publish("a", [](const Manifest& base) {
    Revision edit{base};
    edit.manifest.note = "updated";
    return edit;
  }).wait(wait);
  check(!next.poll(wait) && log.str().empty(), "premature admission or warning");
  r.clock.advanceTo(r.clock.now() + kj::SECONDS);
  check(!next.poll(wait) && log.str() ==
      R"([control] {"event":"write-stream-wait","afterMs":10000,"operation":"removal","busy":3,"removals":3})" "\n",
      "wake reset the removal warning");
  held.pop_back();
  check(next.poll(wait), "last cancellation leaked a removal slot");
  next.wait(wait);
}

void joinedRemoval(kj::WaitScope& wait) {
  for (bool interrupted: {false, true}) {
    Removal r(wait);
    auto pause = kj::newPromiseAndFulfiller<void>();
    r.stop = [&](Record) -> kj::Promise<void> { co_await pause.promise; };
    std::optional<kj::Promise<void>> follower;
    {
      BucketRemoval first(r.api);
      auto starting = first.removeNamespace("a", Record::DATABASE, db, 30);
      check(!starting.poll(wait) && r.o.count("stop " + db) == 1, "missing deletion barrier");
      follower.emplace(r.remove.removeNamespace("a", Record::DATABASE, db, 40));
      check(!follower->poll(wait), "duplicate did not wait");
      failed(wait, r.remove.removeNamespace("b", Record::DATABASE, db));
      failed(wait, r.remove.removeNamespace("a", Record::CLASS, db));
    }  // Drop the initiating request and its BucketRemoval.
    auto last = r.remove.removeNamespace("a", Record::DATABASE, db);
    check(!last.poll(wait) && r.o.count("stop " + db) == 1, "lost shared operation on cancellation");
    if (interrupted) r.o.failPublication = 3;
    pause.fulfiller->fulfill();
    if (interrupted) {
      for (auto* branch: {&*follower, &last}) {
        auto error = failed(wait, kj::mv(*branch));
        auto attempt = tenantWriteAttempt(error);
        check(isWriteOutcomeUnknown(error) && attempt && attempt->tenantId == "a" && attempt->revision == 3,
            "lost uncertain outcome on a joined deletion");
      }
      r.o.failPublication = 0;
      r.stop = {};
      r.remove.removeNamespace("a", Record::DATABASE, db).wait(wait);
    } else {
      follower->wait(wait);
      last.wait(wait);
    }
    check(r.o.revision(3).databases.empty() && r.o.count("write " + key(ManifestKey{"a", 3})) == 1,
        "duplicate release revision");
  }
}

void independentRequests(kj::WaitScope& wait) {
  Removal r(wait);
  auto& o = r.o;
  Checks checks(r);
  auto m = o.revision(1);
  m.databases["db"].status = "restoring";
  m.databases["db"].restore = restoreIntent;
  o.seed(m);
  r.remove.resumeNamespace(db).wait(wait);
  check(!o.data.contains(mark) && !o.count("stop " + db) && o.revision(1) == m,
      "recovery marked a restoring database");

  const std::string orphan(64, 'e');
  o.add({other, "a", Record::DATABASE, 1024, 1});
  check(checks.retainedReferences(other).wait(wait), "missed the restore source");
  o.add({orphan, "a", Record::DATABASE, 1024, 1});
  OrphanSweep sweep(orphan);
  auto run = [&] { return r.remove.runOrphan(orphan, sweep, checks, 100, 10); };
  {
    auto pause = kj::newPromiseAndFulfiller<void>();
    o.checkingFeatures = &pause.promise;
    auto mismatch = r.remove.runOrphan(db, sweep, checks, 100, 10);
    check(mismatch.poll(wait) && !r.remove.pendingNamespace() && o.checkingFeatures,
        "bound the wrong orphan before checking its id");
    failed(wait, kj::mv(mismatch));
    o.checkingFeatures = nullptr;
  }
  check(!r.remove.pendingNamespace() && !run().wait(wait), "accepted a mismatched sweep");
  m.revision = 2;
  o.seed(m);
  auto name = key(NamespaceKey{orphan, true});
  auto gate = kj::newPromiseAndFulfiller<void>();
  o.onUploads = [&] { o.checkingFeatures = &gate.promise; };
  auto pending = run();
  check(!pending.poll(wait) && !o.checkingFeatures, "orphan check did not wait");
  o.onUploads = {};
  r.remove.removeNamespace("a", Record::CLASS, cls).wait(wait);
  check(!o.data.contains(name) && r.remove.pendingNamespace() == orphan &&
      o.revision(4).workers.at("worker").namespaces.empty(), "independent request blocked");
  o.beforeCreate = [&](auto k) { if (k == name) loseWrite(); };
  gate.fulfiller->fulfill();
  failed(wait, kj::mv(pending));
  o.beforeCreate = {};
  r.remove.resumePending().wait(wait);
  check(!o.data.contains(name) && !o.count("stop " + orphan), "retried an uncertain orphan mark");
  o.data[name] = encodeDeletion(NamespaceDeletion{orphan, 30});
  o.uploads[snapshot(orphan)] = "late";
  r.remove.resumeNamespace(orphan).wait(wait);
  check(o.count("write " + name) == 1 && !o.uploads.contains(snapshot(orphan)) &&
      o.count("stop " + orphan) == 1, "lost late orphan mark");
}

void cancelledOrphan(kj::WaitScope& wait) {
  for (bool beforeMark: {false, true}) {
    Removal r(wait);
    auto& o = r.o;
    Checks checks(r);
    o.add({other, "a", Record::DATABASE, 1024, 1});
    auto name = key(NamespaceKey{other, true});
    OrphanSweep sweep(other);
    auto run = [&] { return r.remove.runOrphan(other, sweep, checks, 100, 10); };
    check(!run().wait(wait), "no first observation");
    auto head = o.revision(1);
    head.revision = 2;
    o.seed(head);
    if (beforeMark) {
      o.beforeCreate = [&](auto k) { if (k == name) loseWrite(); };
      failed(wait, run());
      o.beforeCreate = {};
    } else {
      auto gate = kj::newPromiseAndFulfiller<void>();
      o.publishing = &gate.promise;
      auto purge = run();
      check(!purge.poll(wait) && !o.publishing && r.remove.pendingNamespace() == other &&
          !o.count("stop " + other), "notice did not suspend");
      failed(wait, r.remove.resumePending());
      // Drop the only waiter without resolving the change write.
    }
    check(r.remove.pendingNamespace() == other, "forgot the orphan on interruption");
    r.remove.resumePending().wait(wait);
    check(!r.remove.pendingNamespace() && o.count("write " + name) == 1 &&
        o.data.contains(name) == !beforeMark && o.count("stop " + other) == !beforeMark,
        "retried an unproven orphan mark or skipped a confirmed one");
  }
}

// A tool alone edits the system manifest. The control plane can retire
// the two records only after publishing the tool's verified release.
void publishSystemRelease(kj::WaitScope& wait) {
  Removal tool(wait, MemberFeatures::TOOL, DEFAULT_TENANT);
  auto& o = tool.o;
  const auto release = key(ManifestKey{DEFAULT_TENANT, 3});
  auto published = [&] {
    for (auto& [k, v]: o.data) {
      if (!k.starts_with(changesPrefix())) continue;
      auto change = decodeChange(v);
      if (change && change->revisions == Cursor{{DEFAULT_TENANT, 3}}) return true;
    }
    return false;
  };
  auto remove = [&] { return tool.remove.removeNamespace(DEFAULT_TENANT, Record::DATABASE, db, 30); };
  o.beforeCreate = [&](const auto& name) {
    if (name.starts_with(changesPrefix()) && o.data.contains(release)) failStorage("lost system release change");
  };
  auto error = failed(wait, remove());
  auto attempt = tenantWriteAttempt(error);
  check(isWriteOutcomeUnknown(error) && attempt && attempt->tenantId == DEFAULT_TENANT &&
      attempt->revision == 3 && o.data.contains(release) && !published(), "expected unpublished system release");

  auto local = o.local;
  local.role = MemberFeatures::CONTROL_PLANE;
  BucketWriter<Objects> api(o, o.marker, local, {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes,
      [] { return true; }, [](Record) -> kj::Promise<void> { co_return; }});
  api.check().wait(wait);
  BucketRemoval maintenance(api);
  auto retire = [&] { return maintenance.retireNamespace({db, 30}, 10, 20, 30); };
  failed(wait, retire());
  check(o.data.contains(reg) && o.data.contains(mark) && o.data.contains(release) && !published(),
      "retired system id without its change");
  o.beforeCreate = {};
  o.beforeDelete = [&](const auto& name) {
    if (name == reg || name == mark) check(o.data.contains(release) && published(), "retired before publication");
  };
  retire().wait(wait);
  remove().wait(wait);
  check(!o.data.contains(reg) && !o.data.contains(mark) && o.data.contains(release) && published() &&
      o.count("write " + key(ManifestKey{DEFAULT_TENANT, 3})) == 1 &&
      !o.data.contains(key(ManifestKey{DEFAULT_TENANT, 4})), "missing publication or extra system edit");
}

void pendingSystemMapping(kj::WaitScope& wait) {
  Removal tool(wait, MemberFeatures::TOOL, DEFAULT_TENANT);
  auto& o = tool.o;
  auto local = o.local;
  local.role = MemberFeatures::CONTROL_PLANE;
  BucketWriter<Objects> api(o, o.marker, local, {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes,
      [] { return true; }, [](Record) -> kj::Promise<void> { co_return; }});
  api.check().wait(wait);
  BucketRemoval maintenance(api);
  auto retire = [&] { return maintenance.retireNamespace({db, 30}, 10, 20, 30); };
  Checks checks(tool);
  OrphanSweep system(db);
  auto mapped = *api.read(DEFAULT_TENANT).wait(wait);
  auto empty = mapped;
  empty.databases.clear();
  o.seed(empty);
  check(!maintenance.runOrphan(db, system, checks, 100, 10).wait(wait), "early system purge");
  mapped.revision = 2;
  mapped.databases["db"] = {{db, 2, "active", 1024}, {}};
  o.seed(mapped);
  o.failAbort = true;
  failed(wait, tool.remove.removeNamespace(DEFAULT_TENANT, Record::DATABASE, db, 30));
  o.failAbort = false;
  auto before = o.data;
  check(!maintenance.runOrphan(db, system, checks, 100, 10).wait(wait) &&
      !maintenance.pendingNamespace(), "system mapping pinned the orphan sweep");
  {
    auto suspended = kj::newPromiseAndFulfiller<void>();
    o.checkingFeatures = &suspended.promise;
    auto interrupted = maintenance.runOrphan(db, system, checks, 100, 10);
    check(!interrupted.poll(wait) && maintenance.pendingNamespace() == db, "lost system candidate");
  }
  maintenance.resumePending().wait(wait);
  check(!maintenance.pendingNamespace(), "pending system mapping blocked recovery");
  maintenance.resumeNamespace(db).wait(wait);
  retire().wait(wait);
  check(o.data == before && !o.uploads.empty(), "control plane purged a mapped system id");
  OrphanSweep next(other);
  o.add({other, "b", Record::DATABASE, 1024, 1});
  auto m = *api.read(DEFAULT_TENANT).wait(wait);
  m.tenantId = "b";
  m.revision = 1;
  m.databases.clear();
  m.workers.clear();
  o.seed(m);
  o.data[key(TenantIdKey{"b", false})] = encodeRegistration(TenantRegistration{"b", 1});
  check(!maintenance.runOrphan(other, next, checks, 100, 10).wait(wait) &&
      o.count("get " + key(NamespaceKey{other, false})), "blocked another tenant");
  tool.remove.resumeNamespace(db).wait(wait);
  retire().wait(wait);
  auto head = api.read(DEFAULT_TENANT).wait(wait);
  check(head && head->status == "active" && head->databases.empty() && !o.data.contains(reg) &&
      !o.data.contains(mark) && o.uploads.empty(), "failed to retire a tool-released id");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  resumeUnannounced(wait);
  pendingBudget(wait);
  dispatchWindow(wait);
  lateOrphanRelease(wait);
  recoverMapping(wait);
  attemptedRevision(wait);
  quotaAfterPurge(wait);
  activeBudget(wait);
  scopedRecovery(wait);
  tenantCleanup(wait);
  retirement(wait);
  interruptedOrphan(wait);
  prunedNotice(loop, wait);
  removalAdmission(wait);
  joinedRemoval(wait);
  independentRequests(wait);
  cancelledOrphan(wait);
  pendingSystemMapping(wait);
  publishSystemRelease(wait);
  return 0;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
}
