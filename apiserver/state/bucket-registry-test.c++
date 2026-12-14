#include "bucket-registry.h"
#include "bucket-tenant-storage.h"
#include "state/route-rule.h"

#include <algorithm>
#include <iostream>
#include <map>
#include <stdexcept>

// These tests have no hostname claims. Use the real change publisher.
namespace coworkerd::state {
bool ownsHostname(const Claim&, const Manifest&) { KJ_FAIL_REQUIRE("unexpected claim"); }
kj::Promise<ClaimResult> repairHostname(ClaimStore&, std::string, std::string) {
  KJ_FAIL_REQUIRE("unexpected claim repair");
}
}  // namespace coworkerd::state

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using Record = NamespaceRegistration;

void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}
template <typename T>
kj::Exception failed(kj::WaitScope& wait, kj::Promise<T> request) {
  try {
    request.wait(wait);
  } catch (const kj::Exception& e) {
    return e.clone();
  }
  throw std::runtime_error("expected failure");
}

const std::string db(64, 'a'), cls(64, 'b'), other(64, 'c');
const auto reg = key(NamespaceKey{db, false}), mark = key(NamespaceKey{db, true});
const auto prefix = dataPrefix(db);
const auto directory = key(ManifestKey{"a", {}});
const auto dead = key(TenantIdKey{"a", true});
const std::string writer(16, 'd'), notices(16, 'e');
const Record database{db, "a", Record::DATABASE, 1024, 5};
const Record worker{cls, "a", Record::CLASS, 1024, 6};

struct Objects final: MarkerStore, ClaimStore, ChangeStore {
  explicit Objects(MemberFeatures::Role role) { local.role = role; }
  Bucket marker = newBucket(36);
  MemberFeatures local{"writer", marker.clusterId, {}, MemberFeatures::CONTROL_PLANE};
  std::optional<std::string> pin;
  std::map<std::string, std::string> data;
  std::map<std::string, Change> changes;
  std::vector<std::string> events;
  std::map<std::string, std::string> uploads;
  bool writerAllowed = true, loseNotice = false, failAbort = false, failDelete = false;
  bool failReadBack = false, fenceAfterMark = false;
  bool lostFirst = false, ambiguousFirst = false, holdRegistration = false, cycle = false;
  uint64_t date = 5000, failHint = 0;
  unsigned pages = 0;
  std::optional<ObjectResponse> afterRemoval;
  std::function<void(std::string)> afterCreate, beforeDelete, beforeRead;
  std::function<void()> onList, onUploads;
  std::optional<ObjectResponse> removeReply;

  kj::Promise<std::optional<Bucket>> read() override { co_return marker; }
  kj::Promise<bool> exists(Marker) override { return false; }
  kj::Promise<void> visitFeatures(std::function<void(const Feature&)>) override { return kj::READY_NOW; }
  std::optional<std::string> localClusterId() override { return pin; }
  void rememberClusterId(std::string id) override { pin = std::move(id); }
  kj::Promise<bool> clusterEmpty() override { KJ_UNREACHABLE; }
  kj::Promise<bool> createOnce(Bucket) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<BucketError>> registerOnce(Bucket, Feature, std::vector<MemberFeatures>) override {
    KJ_UNREACHABLE;
  }

  std::string randomNumber() override { KJ_UNREACHABLE; }
  bool isDefaultHostname(std::string_view) const override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<Claim>> largest(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<Claim>> readClaim(std::string, uint64_t) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<Manifest>> current(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<bool> listPair(Claim) override { KJ_UNREACHABLE; }
  kj::Promise<bool> replacePair(Claim, Claim) override { KJ_UNREACHABLE; }
  kj::Promise<bool> removePair(Claim) override { KJ_UNREACHABLE; }
  kj::Promise<bool> createOnce(Claim) override { KJ_UNREACHABLE; }
  kj::Promise<void> publishHints(Claim) override { KJ_UNREACHABLE; }

  kj::Promise<bool> createOnce(ChangeKey k, Change change) override {
    auto inserted = changes.emplace(key(k), change).second;
    if (fenceAfterMark && !change.revisions.empty()) writerAllowed = false;
    if (!change.deletedNamespaces.empty()) {
      auto id = change.deletedNamespaces.at(0);
      check(data.contains(key(NamespaceKey{id, true})), "announced before mark");
      events.push_back("notice " + id);
      if (std::exchange(loseNotice, false)) {
        failReadBack = true;
        auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost notice reply"));
        markWriteOutcomeUnknown(error);
        kj::throwFatalException(kj::mv(error));
      }
    }
    co_return inserted;
  }
  kj::Promise<std::optional<Change>> read(ChangeKey k) override {
    if (std::exchange(failReadBack, false)) failStorage("lost notice read-back");
    if (!changes.contains(key(k))) co_return std::nullopt;
    co_return changes.at(key(k));
  }
  kj::Promise<Cursor> heads() override { KJ_UNREACHABLE; }
  kj::Promise<Cursor> firstKept() override { KJ_UNREACHABLE; }

  kj::Promise<ObjectResponse> get(std::string k) {
    if (beforeRead) beforeRead(k);
    events.push_back("get " + k);
    if (k == reg && afterRemoval && !data.contains(k)) co_return *afterRemoval;
    if (!data.contains(k)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(k), date, 1000};
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string k) {
    events.push_back("head " + k);
    if (!data.contains(k)) co_return std::nullopt;
    co_return ListedObject{k, 1000, "etag", data.at(k).size(), date};
  }
  kj::Promise<ObjectResponse> getRange(std::string k, uint64_t at, uint64_t size, std::string tag) {
    check(tag == "etag", "missing read pin");
    co_return ObjectResponse{206, data.at(k).substr(at, size)};
  }
  kj::Promise<ObjectListingPage> listPage(std::string p, uint32_t limit, std::string token,
      std::string delimiter = {}, std::string start = {}) {
    ObjectListingPage page;
    check(delimiter.empty() && limit > 0, "invalid listing");
    events.push_back("list " + p);
    if (p == namespacesPrefix() && cycle) {
      check(++pages <= 4, "continued beyond repeated token");
      page.nextToken = token == "A" ? "B" : "A";
      if (pages == 3) page.objects.push_back(ListedObject{mark});
      co_return page;
    }
    check(token.empty(), "unexpected cursor");
    for (const auto& [k, v]: data)
      if (k.starts_with(p) && k > start) page.objects.push_back(ListedObject{k});
    if (p == prefix && onList) onList();
    co_return page;
  }
  kj::Promise<MultipartPage> listMultipartPage(std::string p, std::string, std::string) {
    MultipartPage page;
    if (onUploads) onUploads();
    for (const auto& [k, upload]: uploads)
      if (k.starts_with(p)) page.uploads.push_back({k, upload, 50});
    co_return page;
  }
  kj::Promise<bool> abortMultipart(std::string k, std::string upload) {
    events.push_back("abort " + k);
    if (failAbort) failStorage("abort failed");
    check(uploads.at(k) == upload, "wrong upload");
    uploads.erase(k);
    co_return true;
  }
  kj::Promise<void> removeListed(std::string p, std::string k) {
    events.push_back("purge " + k);
    if (failDelete) failStorage("delete failed");
    check(k.starts_with(p), "outside purge");
    data.erase(k);
    return kj::READY_NOW;
  }
  kj::Promise<ObjectResponse> remove(std::string k) {
    if (beforeDelete) beforeDelete(k);
    events.push_back("remove " + k);
    if (removeReply) co_return *removeReply;
    if (k != reg || !holdRegistration) data.erase(k);
    co_return ObjectResponse{204, {}};
  }
  kj::Promise<CreateResult> create(std::string, std::string) { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> createOnce(std::string k, std::string bytes) {
    events.push_back("write " + k);
    if (ambiguousFirst && k == key(ManifestKey{"a", 1})) co_return CreateResult{false, 409};
    bool inserted = data.emplace(k, bytes).second;
    if (afterCreate) afterCreate(k);
    if (lostFirst && k == key(ManifestKey{"a", 1})) {
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost first revision"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{inserted, inserted ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> put(std::string k, std::string bytes) {
    if (failHint && k == directory && decodeCurrentHint(CurrentHint::TENANT, bytes) == failHint)
      failStorage("interrupted publication");
    data[k] = std::move(bytes);
    co_return ObjectResponse{200, {}};
  }

  void seed(Manifest head) {
    data[key(ManifestKey{head.tenantId, head.revision})] = encodeManifest(head, {});
  }
  Manifest revision(uint64_t n) {
    return decodeManifest(data.at(key(ManifestKey{"a", n})), "a", n);
  }
  void add(Record r) { data[key(NamespaceKey{r.namespaceId, false})] = encodeRegistration(r); }
  unsigned count(std::string event) const { return std::count(events.begin(), events.end(), event); }
};

struct Rig {
  explicit Rig(MemberFeatures::Role role = MemberFeatures::CONTROL_PLANE): o(role) {}
  Objects o;
  BucketTenantStorage<Objects> storage{o, o, o.marker, o.local, [this] { return o.writerAllowed; }, 60000};
  NamespaceObjects<Objects> transport{o, storage, o.local.role};
  ManifestContentGraph graph;
  BucketNamespaces<Objects> names{transport, o, o, {writer, 1}, {notices, 1}, {}, graph, [this](Record r) {
    o.events.push_back("stop " + r.namespaceId);
    return kj::Promise<void>(kj::READY_NOW);
  }};
  BucketRegistry<Objects> registry{names, o, o.marker, o.local, 30};

  void seed(std::string tenant = "a") {
    o.data[key(TenantIdKey{tenant, false})] = encodeRegistration(TenantRegistration{tenant, 1});
    auto d = database, c = worker;
    d.tenantId = c.tenantId = tenant;
    o.add(d);
    o.add(c);
    Manifest base{};
    base.tenantId = tenant;
    base.status = "active";
    base.deletion = "null";
    base.writer = writer;
    base.revision = 1;
    base.databases["db"] = {{db, 1, "active", 1024}, {}};
    base.workers["worker"].namespaces["class"] = {cls, 1, "active", 1024};
    if (tenant == "default") base.workers["site"].routes = {{"*", "/status"}};
    o.seed(base);
    o.data[prefix + "data"] = "value";
    o.uploads[prefix + "partial"] = "id";
  }
};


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
  o.failHint = 3;
  failed(wait, deleteNamespace(r.names, database, 43));
  check(o.revision(3).databases.empty() && !o.data.contains(prefix + "data") && o.changes.size() == 2,
      "incorrect release after purge");
  o.failHint = 0;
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

  Rig restore;
  restore.seed();
  auto m = restore.o.revision(1);
  m.revision = 2;
  auto& entry = m.databases.at("db");
  entry.status = "restoring";
  entry.restore = RestoreIntent{other, int64_t(100), {cls, 0, 2, (uint64_t{1} << 63) | 17, db}};
  restore.o.seed(m);
  deleteNamespace(restore.names, database, 30).wait(wait);
  auto deleting = restore.o.revision(3).databases.at("db");
  check(deleting.status == "deleting" && !deleting.restore && restore.o.revision(4).databases.empty(),
      "abandoned restore bypassed purge");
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
    storage.failHint = 2;
    failed(wait, remove());
    check(storage.changes.empty() && !storage.data.contains(mark), "advanced before publishing");
    storage.failHint = 0;
    remove().wait(wait);
    check(storage.changes.at(key(ChangeKey{writer, 1})).revisions.at("a") == 2,
        "skipped unfinished publication");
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
  check(o.revision(2).status == "deleting" && o.revision(3).databases.at("db").status == "deleting" &&
      o.data.contains(cred) && !o.data.contains(dead), "closed credentials before purge");
  // Expiry can remove every settled change before the purge resumes.
  failed(wait, static_cast<TenantRegistry&>(r.registry).markDeleting("aa"));
  o.changes.clear();
  o.failDelete = false;
  o.failHint = 4;
  failed(wait, deleteTenant(r.registry, "a", 30));
  check(o.revision(4).databases.empty() && o.data.contains(cred), "interrupted release lost credentials");
  o.failHint = 0;
  o.beforeDelete = [&](auto name) {
    if (name != cred) return;
    auto head = o.revision(6);
    check(head.databases.empty() && head.workers.at("worker").namespaces.empty() &&
        o.changes.at(key(ChangeKey{writer, 3})).revisions.at("a") == 4 &&
        !o.data.contains(dead), "credentials removed out of order");
  };
  deleteTenant(r.registry, "a", 30).wait(wait);
  check(o.data.contains(dead) && o.data.contains(neighbor) && !o.data.contains(cred) &&
      !o.data.contains(directory) && !o.data.contains(dataPrefix(cls) + "x") &&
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
  check(result.result == Creation::CREATED && head.status == "active" && head.writer == notices &&
      head.createdAtUnixMs == 30 && head.updatedAtUnixMs == 30 && head.computation != ComputationId{} &&
      o.changes.at(key(ChangeKey{notices, 1})).revisions.at("a") == 1 &&
      o.count("write " + key(ManifestKey{"a", 1})) == 1 && o.data.contains(directory),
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
      !otherWriter.o.data.contains(directory), "adopted another computation");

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
  o.failHint = 2;
  failed(wait, deleteNamespace(r.names, database, 30));
  check(!o.data.contains(mark) && o.changes.empty(), "marked before closing publication");
  o.failHint = 0;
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
      if (k != name || !o.data.contains(key(ManifestKey{"a", id == db ? 2u : 4u}))) return;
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
  refused([&] {
    BucketNamespaces<Objects> noStop{r.transport, o, o, {writer, 1}, {notices, 1}, {}, r.graph, {}};
  });
  refused([&] {
    BucketNamespaces<Objects> duplicate{r.transport, o, o, {writer, 1}, {writer, 1}, {}, r.graph,
        [](Record) -> kj::Promise<void> { return kj::READY_NOW; }};
  });
  refused([&] {
    auto wrong = o.local;
    wrong.role = MemberFeatures::TOOL;
    BucketRegistry<Objects> registry{r.names, o, o.marker, wrong, 30};
  });
  for (auto field: {0, 1, 2}) {
    Manifest m{};
    if (field == 0) m.workers["worker"] = {};
    if (field == 1) m.databases["db"] = {};
    if (field == 2) m.hostnames["example.test"] = {};
    refused([&] { BucketRegistry<Objects> registry{r.names, o, o.marker, o.local, 30, m}; });
  }
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  configuration();
  interruptions(wait);
  boundaries(wait);
  missingRegistration(wait);
  revisions(wait);
  lateRelease(wait);
  fences(wait);
  systemAndRestore(wait);
  expiredMark(wait);
  tenantDeletion(wait);
  revisit(wait);
  retirement(wait);
  return 0;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
}
