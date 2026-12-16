#include "bucket-removal.h"
#include "bucket-test-support.h"
#include "restore-reservation.h"

template class coworkerd::control::BucketRemoval<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

struct Removal {
  Rig rig;
  Objects& o = rig.o;
  std::function<kj::Promise<void>(Record)> stop;
  BucketWriter<Objects> api{o, o.marker, o.local, {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes,
      [this] { return o.writerAllowed; }, [this](Record r) -> kj::Promise<void> {
    auto name = key(NamespaceKey{r.namespaceId, true});
    check(o.data.contains(name), "stop before durable mark");
    o.events.push_back("stop " + r.namespaceId);
    if (stop) co_await stop(r);
  }}};
  BucketRemoval<Objects> remove{api};

  explicit Removal(kj::WaitScope& wait, MemberFeatures::Role role = MemberFeatures::CONTROL_PLANE,
      std::string tenant = "a"): rig(role) {
    rig.seed(tenant);
    o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
    api.check().wait(wait);
  }
};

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

void attemptedRevision(kj::WaitScope& wait) {
  for (bool whole: {false, true}) {
    for (uint64_t revision: {2, 3}) {
      for (bool committed: {false, true}) {
        Removal r(wait);
        auto& o = r.o;
        auto name = key(ManifestKey{"a", revision});
        if (committed) {
          o.failHint = revision;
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
  for (bool lost: {false, true}) {
    Removal r(wait);
    auto& o = r.o;
    auto full = o.revision(1);
    full.quotas.durableObjectNamespaces = 2;
    o.seed(full);
    const data::Database source{{db, databaseRootId(db)}, 0};
    const data::Database actor{{cls, other}, 0};
    const auto bytes = data::key(data::FileKey{actor, {data::File::SNAPSHOT, 1, 3, {1, 1}}});
    const auto part = data::key(data::FileKey{actor, {data::File::SMALL_LOG, 4, 4, {1, 1}}});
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
    if (lost) {
      o.failHint = 3;
      auto error = failed(wait, r.remove.resumeNamespace(cls));
      check(isWriteOutcomeUnknown(error) && decodeCurrentHint(CurrentHint::TENANT, o.data.at(directory)) == 2,
          "expected lost release with stale hint");
      o.failHint = 0;
    } else {
      r.remove.resumeNamespace(cls).wait(wait);
      auto release = o.revision(3);
      auto notice = decodeChange(o.data.at(key(ChangeKey{release.writer, 1})));
      check(notice && notice->revisions == Cursor{{"a", 3}}, "missing step 5 change");
    }
    // A separate tenant reader catches up from the hint even after a
    // lost publication. Only removal of this id frees the occupied slot.
    auto observed = r.rig.names.tenants.read("a").wait(wait);
    check(observed && observed->revision == 3 && observed->workers.at("worker").namespaces.empty() &&
        observed->databases == full.databases && !o.data.contains(bytes) && o.data.contains(prefix + "data"),
        "release lost a neighbor or left the class charged");
    auto copy = reserve().wait(wait);
    check(selected == 1 && !copy.active && copy.reservation.target.object.namespaceId != cls &&
        o.revision(4).databases.size() == 2, "could not reuse the released quota");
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
  auto credential = credentialsPrefix("a") + "unknown";
  auto neighbor = credentialsPrefix("aa") + "unknown";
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
  check(closed && !o.data.contains(credential) && !o.data.contains(late) && !o.data.contains(directory) &&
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
  o.uploads[dataPrefix(other) + "late"] = "unfinished";
  restarted.resumeNamespace(other).wait(wait);
  check(o.data.contains(orphanMark) && o.uploads.empty() && o.count("stop " + other) == 1 &&
      !o.data.contains(directory), "lost late upload without a live manifest");
}

void retirement(kj::WaitScope& wait) {
  Removal r(wait);
  auto& o = r.o;
  r.remove.removeNamespace("a", Record::DATABASE, db, 30).wait(wait);
  auto late = prefix + "late";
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
  explicit Checks(Removal& r): r(r) {}
  uint64_t monotonicMs() const override { return 10; }
  uint64_t nowUnixMs() const override { return 30; }
  kj::Promise<NamespaceBase> current(std::string tenant) override {
    auto head = co_await r.api.read(tenant);
    check(head.has_value(), "missing orphan owner");
    co_return NamespaceBase{head->revision, false};
  }
  kj::Promise<uint64_t> ageMs(std::string) override { return uint64_t{200}; }
  kj::Promise<bool> dataEmpty(std::string id) override {
    co_return !(co_await r.rig.names.hasDataOrUploads(id));
  }
  kj::Promise<bool> retainedReferences(std::string id) override {
    co_return id == db || id == cls;
  }
};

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
    r.remove.resumePending().wait(wait);
    check(!r.remove.pendingNamespace() && o.count("get " + firstKey) > reads &&
        o.count("write " + notice) == (retired ? 1 : 2) && o.count("stop " + other) == 1 &&
        o.data.contains(firstKey) == !retired && o.data.contains(firstMark) == !retired,
        "failed to settle the original binding or repeated an expired notice");
    check(run(second, y).wait(wait) && o.count("stop " + second) == 1 && announced(o, second) &&
        o.data.contains(key(NamespaceKey{second, false})) && o.data.contains(key(NamespaceKey{second, true})),
        "blocked the next owner or lost its observation");
  }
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

void pendingSystemMapping(kj::WaitScope& wait) {
  Removal tool(wait, MemberFeatures::TOOL, DEFAULT_TENANT);
  auto& o = tool.o;
  o.failAbort = true;
  failed(wait, tool.remove.removeNamespace(DEFAULT_TENANT, Record::DATABASE, db, 30));
  o.failAbort = false;
  auto local = o.local;
  local.role = MemberFeatures::CONTROL_PLANE;
  BucketWriter<Objects> api(o, o.marker, local, {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes,
      [] { return true; }, [](Record) -> kj::Promise<void> { co_return; }});
  api.check().wait(wait);
  BucketRemoval maintenance(api);
  auto retire = [&] { return maintenance.retireNamespace({db, 30}, 10, 20, 30); };
  auto before = o.data;
  maintenance.resumeNamespace(db).wait(wait);
  retire().wait(wait);
  check(o.data == before && !o.uploads.empty(), "control plane purged a mapped system id");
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
  recoverMapping(wait);
  attemptedRevision(wait);
  quotaAfterPurge(wait);
  scopedRecovery(wait);
  tenantCleanup(wait);
  retirement(wait);
  interruptedOrphan(wait);
  cancelledOrphan(wait);
  pendingSystemMapping(wait);
  return 0;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
}
