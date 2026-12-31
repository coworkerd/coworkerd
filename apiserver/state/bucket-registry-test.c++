#include "bucket-test-support.h"
#include "tenant-identity.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

void freshBucket(kj::WaitScope& wait) {
  // This private object map has no other writers during setup.
  struct Exclusive final: integration::SetupExclusion<Objects> {
    explicit Exclusive(Objects& objects): objects(objects) {}
    bool heldFor(const Objects& target) const override { return &objects == &target; }
    Objects& objects;
  };
  Objects o(MemberFeatures::CONTROL_PLANE);
  const auto proposal = o.marker;
  const auto marker = key(Marker::BUCKET);
  {
    Exclusive exclusive(o);
    integration::SetupStore init(o, exclusive);
    MemberFeatures tool{"init", proposal.clusterId, {}, MemberFeatures::TOOL};
    check(!integration::setup(init, tool).wait(wait) && o.data.size() == 1 &&
        o.data.at(marker) == encodeBucket(proposal), "setup wrote an unexpected marker");
  }
  integration::SetupStore reader(o);
  BucketTenantStorage storage(o, reader, proposal, o.local, [&] { return o.writerAllowed; }, 60000);
  BucketClaims claims(storage, "entry.test");
  NamespaceObjects<Objects> io{o, storage, o.local.role};
  ManifestContentGraph graph;
  BucketNamespaces<Objects> names(io, claims, o, {writer, 1}, {notices, 1}, {}, graph,
      [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; });
  claims.bind(names.tenants);
  BucketRegistry registry(names, reader, proposal, o.local, 30);
  auto result = createTenant(registry, "a", 30).wait(wait);
  check(result.result == Creation::CREATED && reader.localClusterId() == proposal.clusterId &&
      o.revision(1).tenantId == "a" && !o.data.contains(obsoleteHint) && o.changes.size() == 1,
      "tenant publication did not use the setup identity");

  // A successful first write never authorizes a later one.
  auto refused = [&] {
    auto before = o.data;
    failed(wait, registry.registerOnce({"b", 31}));
    failed(wait, storage.createRevision({"a", 2}, "unreachable"));
    check(o.data == before && o.changes.size() == 1 && reader.localClusterId() == proposal.clusterId,
        "writer continued after the bucket became incompatible");
  };
  auto active = o.data.at(marker);
  o.data.erase(marker);
  refused();
  o.data[marker] = encodeBucket(newBucket(integration::FORMAT));
  refused();
  o.data[marker] = encodeBucket({integration::FORMAT + 1, proposal.clusterId});
  refused();
  o.data[marker] = active;
  for (auto legacy: {Marker::LEGACY_CLUSTER, Marker::LEGACY_ROOT}) {
    o.data[key(legacy)] = "legacy";
    refused();
    o.data.erase(key(legacy));
  }
  o.data[key(FeatureKey{"future"})] = encodeFeature({"future", Feature::MAY_IGNORE, proposal.format});
  check(!integration::check(reader, Access::READ, o.local).wait(wait), "optional feature stopped reads");
  refused();
  check(o.count("write " + marker) == 1, "tenant path repeated setup");
}

void interruptions(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  o.loseNotice = true;
  failed(wait, deleteNamespace(r.names, database, 40));
  auto marked = o.revision(2);
  check(marked.databases.at("db").status == "deleting" && o.data.contains(mark) &&
      !o.count("stop " + db) && o.changes.size() == 2, "premature purge");
  check(o.changes.at(key(ChangeKey{notices, 1})).deletedNamespaces == std::vector{db} &&
      o.changes.at(key(ChangeKey{writer, 1})).revisions.at("a") == 2, "wrong change stream");
  o.failAbort = true;
  failed(wait, deleteNamespace(r.names, database, 41));
  check(!o.uploads.empty() && o.data.contains(prefix + "data") && o.changes.size() == 2 &&
      o.count("notice " + db) == 2,
      "lost notice or failed abort allowed cleanup");
  o.writerAllowed = false;
  failed(wait, deleteNamespace(r.names, database, 41));
  check(o.count("stop " + db) == 1, "old notice bypassed writer check");
  o.writerAllowed = true;
  o.failAbort = false;
  o.failDelete = true;
  failed(wait, deleteNamespace(r.names, database, 42));
  check(o.uploads.empty() && o.data.contains(prefix + "data") && !o.data.contains(key(ManifestKey{"a", 3})),
      "released before purge");
  o.failDelete = false;
  o.failPublication = 3;
  failed(wait, deleteNamespace(r.names, database, 43));
  check(o.revision(3).databases.empty() && !o.data.contains(prefix + "data") && o.changes.size() == 2,
      "incorrect release after purge");
  o.failPublication = 0;
  deleteNamespace(r.names, database, 44).wait(wait);
  auto latest = r.names.tenants.read("a").wait(wait);
  check(latest && latest->revision == 3 && latest->workers.at("worker").namespaces.at("class").id == cls &&
      o.changes.size() == 3 && o.changes.at(key(ChangeKey{writer, 2})).revisions.at("a") == 3 &&
      o.count("write " + mark) == 1 && o.count("stop " + db) == 4, "lost exact release retry");
}

void systemAndRestore(kj::WaitScope& wait) {
  Rig r(MemberFeatures::TOOL);
  r.seed("default");
  auto& o = r.o;
  failed(wait, deleteTenant(r.registry, "default", 30));
  auto target = worker;
  target.tenantId = "default";
  Rig api;
  api.seed("default");
  failed(wait, deleteNamespace(api.names, target, 30));
  check(!api.o.data.contains(key(NamespaceKey{cls, true})) && api.o.changes.empty(), "API edited default");
  auto serving = [&] {
    auto head = r.names.tenants.read("default").wait(wait);
    check(head && head->status == "active" && head->databases.at("db").id == db, "system tenant closed");
    RouteCandidate candidate{*head, {}};
    check(selectRoute("entry.example", "/status", {&candidate, 1}, "entry.example") ==
        RouteMatch{"default", "site"}, "unrelated system route lost");
    return *head;
  };
  o.failDelete = true;
  o.data[dataPrefix(cls) + "data"] = "old";
  failed(wait, deleteNamespace(r.names, target, 30));
  check(serving().workers.at("worker").namespaces.at("class").status == "deleting", "class not closed");
  api.o.data = o.data;
  failed(wait, api.registry.sweepNamespaceMarks(10, 20, 30));
  check(api.o.data.contains(key(NamespaceKey{cls, false})) && !api.o.data.contains(key(ManifestKey{"default", 3})),
      "maintenance released a pending system mapping");
  o.failDelete = false;
  deleteNamespace(r.names, target, 30).wait(wait);
  check(serving().workers.at("worker").namespaces.empty() &&
      !o.data.contains(key(TenantIdKey{"default", true})), "system mark or class survived");
  api.o.data = o.data;
  api.registry.sweepNamespaceMarks(10, 20, 30).wait(wait);
  check(!api.o.data.contains(key(NamespaceKey{cls, true})), "released system namespace never retired");

  for (bool activated: {false, true}) {
    Rig restore;
    restore.seed();
    auto m = restore.o.revision(1);
    m.revision = 2;
    auto& entry = m.databases.at("db");
    entry.status = activated ? "active" : "restoring";
    (activated ? entry.restoreReceipt : entry.restore) = restoreIntent;
    if (activated) entry.restoredAtUnixMs = 250;
    restore.o.seed(m);
    restore.o.failAbort = true;
    failed(wait, deleteNamespace(restore.names, database, 30));
    auto deleting = restore.o.revision(3).databases.at("db");
    check(deleting.status == "deleting" && !deleting.restore && !deleting.restoreReceipt &&
        !deleting.restoredAtUnixMs &&
        deleting.id == db && restore.o.data.contains(prefix + "data") &&
        !restore.o.data.contains(key(ManifestKey{"a", 4})), "restore identity or mapping survived the wrong step");
    restore.o.failAbort = false;
    deleteNamespace(restore.names, database, 31).wait(wait);
    check(restore.o.revision(4).databases.empty(), "abandoned restore bypassed purge");
  }
}

void expiredMark(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  o.fenceAfterMark = true;
  failed(wait, deleteNamespace(r.names, database, 30));
  check(o.changes.size() == 1 && !o.data.contains(mark), "mark not interrupted");
  o.changes.clear();
  o.fenceAfterMark = false;
  o.writerAllowed = true;
  deleteNamespace(r.names, database, 31).wait(wait);
  check(o.revision(3).databases.empty() && o.changes.size() == 2 &&
      !o.changes.contains(key(ChangeKey{writer, 1})), "settled mark depended on expired history");

  for (bool whole: {true, false}) {
    Rig interrupted;
    interrupted.seed();
    auto& storage = interrupted.o;
    auto remove = [&]() {
      if (whole) return deleteTenant(interrupted.registry, "a", 30);
      return deleteNamespace(interrupted.names, database, 30);
    };
    storage.failPublication = 2;
    failed(wait, remove());
    check(storage.changes.empty() && !storage.data.contains(mark), "advanced before publishing");
    storage.failPublication = 0;
    remove().wait(wait);
    check(storage.changes.at(key(ChangeKey{writer, 1})).revisions.at("a") == 2,
        "skipped unfinished publication");
  }
}

void deletionBudget(kj::WaitScope& wait) {
  Rig setup;
  setup.seed();
  auto before = setup.o.revision(1);
  auto closed = before;
  markTenantDeleting(closed);
  closed.revision = 2;
  const auto activeBytes = encodedManifestSize(before);
  const auto needed = encodedManifestSize(closed);
  check(needed > activeBytes, "unexpected deletion size");
  const auto role = MemberFeatures::CONTROL_PLANE;
  auto markTenant = [](Rig& r, std::string id = "a") {
    return static_cast<TenantRegistry&>(r.registry).markDeleting(std::move(id));
  };

  // The storage encoder must enforce the reserved deletion space on
  // revision one as well, before the first conditional create.
  auto assertTooLarge = [](const kj::Exception& e) {
    auto reply = tenantRefusal(e);
    check(reply && reply->status == 413 && reply->code == "MANIFEST_TOO_LARGE", "untyped manifest rejection");
  };
  bool rejected = false;
  try { setup.storage.encode(before, {needed - 1}); }
  catch (const kj::Exception& e) { assertTooLarge(e); rejected = true; }
  check(rejected && setup.storage.encode(before, {needed}) == encodeManifest(before, {}),
      "storage encoder ignored deletion reserve");

  Rig small(role, {activeBytes}, needed - 1);
  small.seed();
  assertTooLarge(failed(wait, markTenant(small)));
  check(!small.o.data.contains(key(ManifestKey{"a", 2})) && small.o.changes.empty(), "oversized mark reached storage");

  Rig r(role, {activeBytes - 1}, needed);
  r.seed();
  r.o.failPublication = 2;
  failed(wait, markTenant(r));
  check(r.o.revision(2).status == "deleting" && r.o.changes.empty(), "unpublished tenant mark");
  r.o.failPublication = 0;
  markTenant(r).wait(wait);
  check(r.o.count("write " + key(ManifestKey{"a", 2})) == 1 && r.o.changes.size() == 1,
      "lost or replayed the tenant mark");

  // Another process has no in-memory Publication for the tenant mark.
  // It must still validate each mapping and purge under the read budget.
  Rig restarted(role, {activeBytes - 1}, needed);
  restarted.seed();
  restarted.o.data = r.o.data;
  markTenant(restarted).wait(wait);
  markTenant(restarted).wait(wait);
  failed(wait, markTenant(restarted, "aa"));
  check(restarted.o.changes.size() == 1 &&
      restarted.o.changes.begin()->second == Change{{{"a", 2}}, {}, {}},
      "restart did not announce the existing deleting revision exactly once");
  check(restarted.o.data == r.o.data && !restarted.o.data.contains(key(ManifestKey{"a", 3})) &&
      !restarted.o.count("write " + key(ManifestKey{"a", 2})) && !restarted.o.count("write " + key(ManifestKey{"a", 3})),
      "wrote another tenant mark on restart");
  auto& registry = static_cast<TenantRegistry&>(restarted.registry);
  registry.deleteNamespaces("a").wait(wait);
  auto head = restarted.o.revision(4);
  check(head.databases.empty() && head.workers.at("worker").namespaces.empty() &&
      restarted.o.uploads.empty() && !restarted.o.data.contains(prefix + "data") &&
      !restarted.o.data.contains(key(ManifestKey{"a", 5})), "lowered limit blocked or repeated namespace release");

  for (auto target: {database, worker}) {
    for (auto mismatch: {0, 1, 2}) {
      Rig stale;
      stale.seed();
      stale.o.seed(closed);
      auto wrong = target;
      if (mismatch == 0) ++wrong.shards;
      if (mismatch == 1) wrong.kind = target.kind == Record::DATABASE ? Record::CLASS : Record::DATABASE;
      if (mismatch == 2) wrong.namespaceId = other;
      // Exercise the adapter itself. The registration codec also rejects
      // invalid shard counts before reaching this call.
      failed(wait, static_cast<NamespaceStore&>(stale.names).markDeleting(wrong));
      check(!stale.o.data.contains(key(NamespaceKey{wrong.namespaceId, true})) && stale.o.changes.empty() &&
          !stale.o.count("stop " + wrong.namespaceId), "closed tenant authorized a different namespace");
    }
  }
}

void loweredDeletion(kj::WaitScope& wait) {
  for (bool restart: {false, true}) {
    Rig r(MemberFeatures::CONTROL_PLANE, {2048});
    r.seed();
    auto& o = r.o;
    auto base = o.revision(1);
    base.note = std::string(4096, 'x');
    base.hostnames["pending.test"] = {"01", 1};
    o.seed(base);
    auto cred = credentialsPrefix("a") + "key", neighbor = credentialsPrefix("aa") + "key";
    auto data = dataPrefix(cls) + "record";
    o.data[cred] = o.data[neighbor] = o.data[data] = "value";

    if (restart) {
      // Publish under a different writer, then discard every receipt.
      BucketClaims priorClaims(r.storage, "entry.test");
      BucketNamespaces prior(r.transport, priorClaims, o, {std::string(16, 'f'), 1},
          {std::string(16, 'c'), 1}, r.limits, r.graph, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; });
      priorClaims.bind(prior.tenants);
      BucketRegistry priorRegistry(prior, o, o.marker, o.local, 29);
      static_cast<TenantRegistry&>(priorRegistry).markDeleting("a").wait(wait);
      check(o.changes.size() == 1 && o.revision(2).status == "deleting" &&
          !o.data.contains(mark) && !o.uploads.empty(), "wrong restart boundary");
    }
    bool released = false;
    o.beforeDelete = [&](const auto& name) {
      if (name != cred) return;
      auto closed = o.revision(2), dbGone = o.revision(3), bothGone = o.revision(4);
      check(closed.status == "deleting" && closed.hostnames.empty() && closed.databases == base.databases &&
          closed.workers == base.workers && dbGone.databases.empty() && dbGone.workers == base.workers &&
          bothGone.databases.empty() && bothGone.workers.at("worker").namespaces.empty() &&
          bothGone.note == base.note && !o.data.contains(key(ManifestKey{"a", 5})),
          "expected one tenant mark and exactly two releases");
      check(o.uploads.empty() && !o.data.contains(prefix + "data") && !o.data.contains(data) &&
          !o.data.contains(dead), "removed credentials before completing purge");
      released = true;
    };
    deleteTenant(r.registry, "a", 30).wait(wait);
    check(released && o.data.contains(dead) && !o.data.contains(obsoleteHint) && !o.data.contains(cred) &&
        o.data.at(neighbor) == "value" && !o.data.contains(key(HostnameKey{"pending.test", 1})),
        "deletion repaired a pending claim or crossed tenant boundaries");
  }
}

void tenantDeletion(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  const auto cred = credentialsPrefix("a") + "unknown";
  const auto neighbor = credentialsPrefix("aa") + "unknown";
  o.data[cred] = o.data[neighbor] = "record";
  o.data[dataPrefix(cls) + "x"] = "class";
  o.failDelete = true;
  failed(wait, deleteTenant(r.registry, "a", 30));
  check(o.revision(2).status == "deleting" && o.revision(2).databases.at("db").id == db &&
      !o.data.contains(key(ManifestKey{"a", 3})) && o.data.contains(mark) &&
      o.data.contains(cred) && !o.data.contains(dead), "closed credentials before purge");
  // Expiry can remove every settled change before the purge resumes.
  failed(wait, static_cast<TenantRegistry&>(r.registry).markDeleting("aa"));
  o.changes.clear();
  o.failDelete = false;
  o.failPublication = 3;
  failed(wait, deleteTenant(r.registry, "a", 30));
  check(o.revision(3).databases.empty() && o.data.contains(cred), "interrupted release lost credentials");
  o.failPublication = 0;
  o.beforeDelete = [&](auto name) {
    if (name != cred) return;
    auto head = o.revision(4);
    check(head.databases.empty() && head.workers.at("worker").namespaces.empty() &&
        o.changes.at(key(ChangeKey{writer, 2})).revisions.at("a") == 3 &&
        !o.data.contains(dead), "credentials removed out of order");
  };
  deleteTenant(r.registry, "a", 30).wait(wait);
  check(o.data.contains(dead) && o.data.contains(neighbor) && !o.data.contains(cred) &&
      !o.data.contains(obsoleteHint) && !o.data.contains(dataPrefix(cls) + "x") &&
      o.changes.at(key(ChangeKey{notices, 2})).deletedNamespaces == std::vector{cls},
      "incomplete tenant deletion");
}

void revisit(kj::WaitScope& wait) {
  Rig r;
  auto& o = r.o;
  o.data[dead] = encodeDeletion(TenantDeletion{"a", 30});
  o.add(database);
  o.add(worker);
  o.add({other, "aa", Record::DATABASE, 1024, 7});
  o.uploads[prefix + "late"] = "partial";
  o.data[dataPrefix(other) + "data"] = "neighbor";
  r.registry.sweepTenantNamespaces().wait(wait);
  check(o.data.contains(mark) && o.uploads.empty() && o.count("stop " + db) == 1 &&
      !o.data.contains(key(NamespaceKey{cls, true})) && o.data.contains(dataPrefix(other) + "data") &&
      o.changes.size() == 1 && !o.count("list " + manifestsPrefix("a")), "wrong permanent tenant revisit");
  o.data[prefix + "late"] = "late";
  o.date = 4999;
  r.registry.sweepNamespaceMarks(1000, 1000, 1000).wait(wait);
  check(o.data.contains(reg) && o.data.contains(prefix + "late"), "short retention");
  o.date = 5000;
  r.registry.sweepNamespaceMarks(1000, 1000, 1000).wait(wait);
  check(!o.data.contains(reg) && !o.data.contains(mark) && !o.data.contains(prefix + "late") &&
      o.data.contains(dead) && o.changes.size() == 2, "late data survived retirement");
}

void restartRetirement(kj::WaitScope& wait) {
  Rig restarted;
  {
    Rig first;
    auto& o = first.o;
    o.add(database);
    o.data[dead] = encodeDeletion(TenantDeletion{"a", 30});
    o.data[mark] = encodeDeletion(NamespaceDeletion{db, 1});
    o.beforeRead = [&](const auto& name) {
      if (name == reg && o.count("remove " + reg)) failStorage("stop after registration DELETE");
    };
    failed(wait, first.registry.sweepNamespaceMarks(10, 20, 30));
    check(!o.data.contains(reg) && o.data.contains(mark) && !o.count("remove " + mark),
        "did not stop between retirement deletes");
    restarted.o.data = o.data;
  }
  auto& o = restarted.o;
  // Let the sweep see the missing registration. Break only the final
  // exact check made by the adapter after the idempotent DELETE.
  o.beforeRead = [&](const auto& name) {
    if (name == reg && o.count("remove " + reg)) o.afterRemoval = ObjectResponse{503, {}};
  };
  failed(wait, restarted.registry.sweepNamespaceMarks(10, 20, 30));
  check(o.afterRemoval && o.count("get " + reg) == 2 && !o.count("remove " + mark) && o.data.contains(mark),
      "restart retired the mark on uncertain registration absence");
  o.beforeRead = {};
  o.afterRemoval.reset();
  restarted.registry.sweepNamespaceMarks(10, 20, 30).wait(wait);
  check(o.count("get " + reg) == 4 && o.count("remove " + mark) == 1 && !o.data.contains(mark),
      "restart did not retire the mark after confirmed absence");
}

void retirement(kj::WaitScope& wait) {
  for (int fault: {0, 1, 2}) {
    Rig r;
    auto& o = r.o;
    o.add(database);
    o.data[dead] = encodeDeletion(TenantDeletion{"a", 30});
    o.data[mark] = encodeDeletion(NamespaceDeletion{db, 1});
    o.cycle = true;
    failed(wait, r.registry.sweepNamespaceMarks(10, 20, 30));
    check(o.pages == 3 && o.changes.empty() && o.data.contains(reg), "processed a repeated page");
    o.cycle = false;
    if (fault == 0) o.holdRegistration = true;
    if (fault == 1) o.afterRemoval = ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
    if (fault == 2) o.afterRemoval = ObjectResponse{503, {}};
    failed(wait, r.registry.sweepNamespaceMarks(10, 20, 30));
    check(o.data.contains(mark) && !o.count("remove " + mark) && o.count("remove " + reg) == 1,
        "retired mark without confirmed absence");
    o.afterRemoval.reset();
    o.holdRegistration = false;
    o.data[prefix + "late"] = "new";
    r.registry.sweepNamespaceMarks(10, 20, 30).wait(wait);
    check(!o.data.contains(mark) && !o.data.contains(reg) && o.data.contains(prefix + "late") == (fault != 0),
        "failed retirement retry or purged new orphan without age evidence");
    auto last = std::find(o.events.rbegin(), o.events.rend(), "remove " + mark);
    check(last != o.events.rend() && std::next(last) != o.events.rend() && *std::next(last) == "get " + reg,
        "wrong retirement lookup");
  }
}

void revisions(kj::WaitScope& wait) {
  Rig r;
  auto& o = r.o;
  o.lostFirst = true;
  auto result = createTenant(r.registry, "a", 30).wait(wait);
  auto head = o.revision(1);
  check(result.result == Creation::CREATED && head.status == "active" && head.writer == writer &&
      head.createdAtUnixMs == 30 && head.updatedAtUnixMs == 30 && head.computation != ComputationId{} &&
      o.changes.at(key(ChangeKey{writer, 1})).revisions.at("a") == 1 &&
      o.count("write " + key(ManifestKey{"a", 1})) == 1 && !o.data.contains(obsoleteHint),
      "first revision lost its identity or publication");

  Rig otherWriter;
  otherWriter.o.lostFirst = true;
  otherWriter.o.afterCreate = [&](const auto& name) {
    if (name != key(ManifestKey{"a", 1})) return;
    auto m = otherWriter.o.revision(1);
    m.computation[0] ^= 1;
    otherWriter.o.seed(m);
  };
  auto loser = createTenant(otherWriter.registry, "a", 30).wait(wait);
  check(loser.result == Creation::ALREADY_EXISTS && otherWriter.o.changes.empty() &&
      !otherWriter.o.data.contains(obsoleteHint), "adopted another computation");

  Rig ambiguous;
  ambiguous.o.ambiguousFirst = true;
  auto error = failed(wait, createTenant(ambiguous.registry, "a", 30));
  auto attempt = tenantWriteAttempt(error);
  check(isWriteOutcomeUnknown(error) && attempt && attempt->revision == 1 &&
      ambiguous.o.changes.empty(), "unconfirmed first request treated as definitive");

  Rig bare;
  bare.o.data[key(TenantIdKey{"a", false})] = encodeRegistration(TenantRegistration{"a", 1});
  bare.o.afterCreate = [&](const auto& name) {
    if (name == key(ManifestKey{"a", 1}))
      check(bare.o.revision(1).status == "deleting", "admitted work to an interrupted reservation");
  };
  deleteTenant(bare.registry, "a", 30).wait(wait);
  check(bare.o.data.contains(dead) && bare.o.count("write " + key(ManifestKey{"a", 1})) == 1,
      "bare registration deletion did not compete for revision one");
}

void lateRelease(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  o.afterCreate = [&](const auto& name) {
    if (name != key(ManifestKey{"a", 3})) return;
    auto released = o.revision(3);
    o.add({other, "a", Record::DATABASE, 1024, 7});
    released.databases["db"] = {{other, 4, "active", 1024}, {}};
    for (auto revision: {4, 5}) {
      released.revision = revision;
      o.seed(released);
    }
    o.data.erase(name);
  };
  auto error = failed(wait, deleteNamespace(r.names, database, 30));
  check(isWriteOutcomeUnknown(error) && isWriteConflict(error) && o.count("head " + key(ManifestKey{"a", 5})) &&
      o.revision(5).databases.at("db").id == other && o.changes.size() == 2,
      "late release skipped the new binding");
  auto previous = o.count("notice " + db);
  failed(wait, deleteNamespace(r.names, database, 30));
  check(o.count("notice " + db) == previous && o.changes.size() == 2 && !o.data.contains(key(ManifestKey{"a", 6})),
      "replayed an indeterminate release");
}

void registryAuthority(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  auto& registry = static_cast<TenantRegistry&>(r.registry);
  auto& keys = r.registry.credentials();
  auto issued = issue(keys, "a", "tenant:a", {}, 10, 0).wait(wait);
  auto credential = key(CredentialKey{"a", issued.keyId, false});
  check(o.data.contains(credential), "authorized issue did not reach storage");
  auto before = o.data;
  o.writerAllowed = false;
  failed(wait, registry.registerOnce({"b", 1}));
  failed(wait, registry.markDeletedOnce({"a", 30}));
  failed(wait, registry.removeCredentials("a"));
  failed(wait, issue(keys, "a", "tenant:a", {}, 11, 0));
  failed(wait, keys.revokeOnce({"a", issued.keyId, 12}));
  failed(wait, keys.removeListed(credentialsPrefix("a"), credential));
  check(o.data == before, "registry or credentials bypassed the manifest writer");

  // The first DELETE finishes after the writer loses the bucket. The
  // second name on the same page needs its own check before dispatch.
  o.writerAllowed = true;
  o.data[dead] = encodeDeletion(TenantDeletion{"a", 30});
  o.data[obsoleteHint] = "hint";
  o.beforeDelete = [&](const auto&) { o.writerAllowed = false; };
  failed(wait, registry.removeDirectory("a"));
  auto revision = key(ManifestKey{"a", 1});
  check(o.data.contains(obsoleteHint) != o.data.contains(revision), "issued a second unfenced DELETE");
  o.beforeDelete = {};
  o.writerAllowed = true;
  registry.removeDirectory("a").wait(wait);
  check(!o.data.contains(obsoleteHint) && !o.data.contains(revision), "did not resume directory purge");
}

void fences(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  o.onList = [&] { o.writerAllowed = false; };
  failed(wait, deleteNamespace(r.names, database, 30));
  check(o.data.contains(prefix + "data") && !o.count("purge " + prefix + "data"), "unfenced purge");
  o.writerAllowed = true;
  o.onList = {};
  auto changed = database;
  ++changed.createdUnixMs;
  o.add(changed);
  failed(wait, deleteNamespace(r.names, changed, 30));
  check(o.count("notice " + db) == 1 && o.data.contains(prefix + "data"), "resumed a different purge");
  o.add(database);
  deleteNamespace(r.names, database, 30).wait(wait);

  Rig missing;
  missing.seed();
  auto absent = missing.o.revision(1);
  // The old registration still exists, but another database now holds
  // the same name. The edit must match the id on this very base.
  absent.databases.at("db").id = other;
  missing.o.add({other, "a", Record::DATABASE, 1024, 7});
  missing.o.seed(absent);
  failed(wait, deleteNamespace(missing.names, database, 30));
  check(!missing.o.data.contains(mark) && missing.o.changes.empty() &&
      !missing.o.data.contains(key(ManifestKey{"a", 2})), "marked a reused name");

  Rig wrong;
  wrong.seed();
  auto foreign = database;
  foreign.tenantId = "aa";
  wrong.o.add(foreign);
  failed(wait, deleteTenant(wrong.registry, "a", 30));
  check(!wrong.o.data.contains(mark) && !wrong.o.data.contains(dead), "purged foreign registration");

  Rig blocked;
  blocked.o.writerAllowed = false;
  failed(wait, blocked.names.registerOnce(database));
  check(!blocked.o.data.contains(reg), "writer lost authority before registration");
}

void boundaries(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  o.failPublication = 2;
  failed(wait, deleteNamespace(r.names, database, 30));
  check(!o.data.contains(mark) && o.changes.empty(), "marked before closing publication");
  o.failPublication = 0;
  o.afterCreate = [&](const auto& name) { if (name == mark) o.writerAllowed = false; };
  failed(wait, deleteNamespace(r.names, database, 30));
  check(o.data.contains(mark) && o.changes.size() == 1 && !o.count("notice " + db) &&
      !o.data.contains(key(ManifestKey{"a", 3})), "lost mark attempt or announced without authority");
  o.writerAllowed = true;
  o.onUploads = [&] { o.writerAllowed = false; };
  failed(wait, deleteNamespace(r.names, database, 30));
  check(!o.count("abort " + prefix + "partial") && o.uploads.size() == 1, "unfenced abort");
  o.writerAllowed = true;
  o.onUploads = {};
  NamespaceStore& store = r.names;
  failed(wait, store.removeFromManifest(database));
  check(!o.data.contains(key(ManifestKey{"a", 3})), "released on the mark alone");
  deleteNamespace(r.names, database, 30).wait(wait);
  check(o.revision(3).databases.empty(), "failed to resume marked deletion");

  Rig retired;
  auto& b = retired.o;
  b.data[mark] = encodeDeletion(NamespaceDeletion{db, 30});
  b.removeReply = ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
  failed(wait, retired.registry.sweepNamespaceMarks(1, 2, 3));
  check(!b.count("remove " + mark), "unconfirmed registration DELETE");
  b.removeReply.reset();
  b.beforeRead = [&](const auto& name) {
    if (name == reg && b.count("remove " + reg) == 2) b.writerAllowed = false;
  };
  failed(wait, retired.registry.sweepNamespaceMarks(1, 2, 3));
  check(!b.count("remove " + mark), "unfenced mark retirement");
  b.writerAllowed = true;
  b.data[mark] = encodeDeletion(NamespaceDeletion{cls, 30});
  failed(wait, retired.registry.sweepNamespaceMarks(1, 2, 3));
  check(b.count("remove " + reg) == 2, "wrong id in a retirement mark");
}

void missingRegistration(kj::WaitScope& wait) {
  for (auto id: {db, cls}) {
    Rig r;
    r.seed();
    auto& o = r.o;
    auto name = key(NamespaceKey{id, false});
    unsigned hits = 0;
    o.beforeRead = [&](const auto& k) {
      if (k != name || !o.data.contains(key(ManifestKey{"a", id == db ? 2u : 3u}))) return;
      // The purge request read a registration. A later read by T5 sees it
      // retired. It can return without releasing a still-visible mapping.
      if (++hits == 2) o.data.erase(name);
      if (hits == 3) o.add(id == db ? database : worker);
    };
    auto cred = credentialsPrefix("a") + "unknown";
    o.data[cred] = "record";
    failed(wait, deleteTenant(r.registry, "a", 30));
    check(o.data.contains(cred) && !o.data.contains(dead), "unreleased mapping allowed credential removal");
  }
}

void configuration() {
  auto refused = [](auto construct) {
    try {
      construct();
    } catch (const kj::Exception&) {
      return;
    }
    throw std::runtime_error("invalid registry configuration");
  };
  refused([] { Rig node(MemberFeatures::NODE); });
  Rig r;
  auto& o = r.o;
  for (bool format: {false, true}) {
    auto wrong = o.marker;
    if (format) ++wrong.format;
    else wrong = newBucket(integration::FORMAT);
    refused([&] { BucketTenantStorage storage(o, o, wrong, o.local, [] { return true; }, 60000); });
    refused([&] { BucketRegistry registry(r.names, o, wrong, o.local, 30); });
  }
  refused([&] { r.claims.bind(r.names.tenants); });
  refused([&] { BucketTenantStorage storage(o, o, o.marker, o.local, {}, 60000); });
  refused([&] {
    auto wrong = o.local;
    wrong.memberId = "another";
    BucketRegistry registry(r.names, o, o.marker, wrong, 30);
  });
  refused([&] {
    integration::SetupStore other(o);
    BucketRegistry registry(r.names, other, o.marker, o.local, 30);
  });
  refused([&] {
    Objects other(o.local.role);
    NamespaceObjects<Objects> mixed{other, r.storage, o.local.role};
    BucketNamespaces names(mixed, r.claims, o, {writer, 1}, {notices, 1}, {}, r.graph,
        [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; });
    BucketRegistry registry(names, o, o.marker, o.local, 30);
  });
  refused([&] { BucketClaims<Objects> wrong(r.storage, "bad/name"); });
  refused([&] {
    BucketClaims<Objects> other(r.storage, "entry.test");
    other.bind(r.names.tenants);
  });
  refused([&] {
    BucketNamespaces<Objects> noStop{r.transport, r.claims, o, {writer, 1}, {notices, 1}, {}, r.graph, {}};
  });
  refused([&] {
    BucketNamespaces<Objects> duplicate{r.transport, r.claims, o, {writer, 1}, {writer, 1}, {}, r.graph,
        [](Record) -> kj::Promise<void> { return kj::READY_NOW; }};
  });
  refused([&] {
    auto wrong = o.local;
    wrong.role = MemberFeatures::TOOL;
    BucketRegistry<Objects> registry{r.names, o, o.marker, wrong, 30};
  });
  // A caller cannot inject a complete manifest, including existing
  // workers, databases or claim pairs, into a new registration.
  static_assert(!std::is_constructible_v<BucketRegistry<Objects>, BucketNamespaces<Objects>&,
      MarkerStore&, Bucket, MemberFeatures, uint64_t, Manifest>);
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  configuration();
  freshBucket(wait);
  interruptions(wait);
  boundaries(wait);
  missingRegistration(wait);
  revisions(wait);
  lateRelease(wait);
  registryAuthority(wait);
  fences(wait);
  systemAndRestore(wait);
  expiredMark(wait);
  tenantDeletion(wait);
  deletionBudget(wait);
  loweredDeletion(wait);
  revisit(wait);
  restartRetirement(wait);
  retirement(wait);
  return 0;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
}
