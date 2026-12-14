#include "bucket-tenants.h"

#include <map>
#include <set>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

template <typename T>
void fails(kj::WaitScope& wait, kj::Promise<T> promise, bool storage = true) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception& e) {
    check(!storage || isStorageFailure(e), "lost storage error");
    return;
  }
  throw std::runtime_error("expected failure");
}

// The same adapter uses ListingProgress in the product.
struct Progress {
  std::set<std::pair<std::string, std::string>> uploads;
  void advance(std::string_view key, std::string_view uploadId) {
    requireStorage(key.empty() == uploadId.empty() && uploads.emplace(key, uploadId).second, "bad upload cursor");
  }
  std::set<std::string> seen;
  void advance(std::string_view token) {
    requireStorage(seen.emplace(token).second, "repeated token");
  }
};

const std::string registrationKey = key(TenantIdKey{"a", false});
const std::string mark = key(TenantIdKey{"a", true});
const std::string current = key(ManifestKey{"a", {}});
const std::string module = key(CodeKey{"a", CodeKey::MODULE, std::string(64, 'a')});
const std::string neighbor = key(ManifestKey{"a-b", {}});
const std::string ns(64, 'b');
const std::string nsKey = key(NamespaceKey{ns, false});
const std::string nsMark = key(NamespaceKey{ns, true});

struct Store final: MarkerStore, NamespaceReader {
  Bucket expected = newBucket(37);
  Bucket actual = expected;
  MemberFeatures local{"control", expected.clusterId, {}, MemberFeatures::CONTROL_PLANE};
  std::optional<std::string> pin;
  std::optional<Feature> feature;
  std::map<std::string, std::string> data;
  std::map<std::string, NamespaceRegistration> records;
  std::map<std::pair<std::string, std::string>, ObjectListingPage> pages;
  std::vector<std::string> reads, removed, namespaceReads, visits, writes, credentials;
  std::vector<std::pair<std::string, std::string>> lists;
  std::set<std::string> keys;
  std::optional<ObjectResponse> readError, deleteReply;
  bool pause = false, lose = false;
  std::string changeAt;
  std::optional<uint32_t> outerLimit;

  using Upload = std::pair<std::string, std::string>;
  std::map<Upload, MultipartPage> uploads;
  std::vector<Upload> cursors, aborted;
  std::vector<std::string> dataDeletes;
  std::string failedRegistration;
  bool restoreRegistration = false;
  kj::Promise<void>* holdObjects = nullptr;

  kj::Promise<MultipartPage> listMultipartPage(std::string prefix, std::string name, std::string id) {
    check(prefix == "do/" && cursors.size() < 16, "wrong or unbounded upload scan");
    cursors.emplace_back(name, id);
    co_return uploads.at({name, id});
  }
  kj::Promise<bool> abortMultipart(std::string name, std::string id) {
    aborted.emplace_back(name, id);
    if (restoreRegistration) records[ns] = {ns, "a", NamespaceRegistration::CLASS, 1, 3};
    return id != "completed";
  }
  kj::Promise<void> removeListed(std::string prefix, std::string name) {
    check(prefix == dataPrefix(ns) && name.starts_with(prefix), "foreign data removal");
    dataDeletes.push_back(name);
    if (restoreRegistration) records[ns] = {ns, "a", NamespaceRegistration::CLASS, 1, 3};
    return kj::READY_NOW;
  }
  void page(std::string prefix, std::string token, std::string next, std::vector<std::string> names = {}) {
    ObjectListingPage p;
    p.nextToken = std::move(next);
    for (auto& name: names) p.objects.push_back(ListedObject{name});
    pages[{prefix, token}] = std::move(p);
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token) {
    check(ObjectStore::stateKey(prefix, true), "bad listing prefix");
    lists.emplace_back(prefix, token);
    check(lists.size() <= 32, "scan failed to stop");
    if (pause) co_await kj::Promise<void>(kj::NEVER_DONE);
    if (changeAt == prefix) actual = newBucket(expected.format);
    auto p = pages.at({prefix, token});
    if (holdObjects && prefix == "do/") co_await *std::exchange(holdObjects, nullptr);
    if (outerLimit && (prefix == tenantIdsPrefix() || prefix == namespacesPrefix()))
      check(limit == *outerLimit, "lost requested page size");
    co_return p;
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    check(ObjectStore::stateKey(name, false), "bad GET key");
    reads.push_back(name);
    if (readError) co_return *readError;
    if (data.contains(name)) co_return ObjectResponse{200, data.at(name)};
    co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    check(ObjectStore::stateKey(name, false), "bad PUT key");
    writes.push_back(name);
    bool created = data.emplace(name, bytes).second;
    if (lose) {
      auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost reply"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> remove(std::string name) {
    removed.push_back(name);
    if (deleteReply) co_return *deleteReply;
    data.erase(name);
    co_return ObjectResponse{204, {}};
  }

  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    namespaceReads.push_back(id);
    if (failedRegistration == id) failStorage("registration unavailable");
    if (!records.contains(id)) co_return std::nullopt;
    co_return records.at(id);
  }
  kj::Promise<bool> deleted(std::string) override { KJ_FAIL_REQUIRE("unexpected namespace mark check"); }

  kj::Promise<std::optional<Bucket>> read() override { co_return actual; }
  kj::Promise<bool> exists(Marker) override { return false; }
  kj::Promise<void> visitFeatures(std::function<void(const Feature&)> visitor) override {
    if (feature) visitor(*feature);
    return kj::READY_NOW;
  }
  std::optional<std::string> localClusterId() override { return pin; }
  void rememberClusterId(std::string id) override { pin = std::move(id); }
  kj::Promise<bool> clusterEmpty() override { KJ_FAIL_REQUIRE("unexpected setup"); }
  kj::Promise<bool> createOnce(Bucket) override { KJ_FAIL_REQUIRE("unexpected setup"); }
  kj::Promise<std::optional<BucketError>> registerOnce(Bucket, Feature, std::vector<MemberFeatures>) override {
    KJ_FAIL_REQUIRE("unexpected feature registration");
  }
};

struct Registry final: control::BucketTenants<Store, Progress> {
  Store& store;
  explicit Registry(Store& s): BucketTenants(s, s, s, s.expected, s.local), store(s) {}
  std::string randomId() override { return "lost"; }
  kj::Promise<void> removeCredentials(std::string id) override {
    store.credentials.push_back(id);
    store.keys.erase(id);
    return kj::READY_NOW;
  }
  kj::Promise<void> revisitNamespace(NamespaceRegistration record) override {
    store.visits.push_back(record.namespaceId);
    return kj::READY_NOW;
  }
  kj::Promise<bool> initialManifest(std::string, InitialState) override { KJ_FAIL_REQUIRE("unexpected create"); }
  kj::Promise<std::optional<bool>> readInitialManifest(std::string) override { KJ_FAIL_REQUIRE("unexpected read"); }
  kj::Promise<void> publish(ManifestKey) override { KJ_FAIL_REQUIRE("unexpected publication"); }
  kj::Promise<void> markDeleting(std::string) override { KJ_FAIL_REQUIRE("unexpected edit"); }
  kj::Promise<void> deleteNamespaces(std::string) override { KJ_FAIL_REQUIRE("unexpected namespace scan"); }
};

void records(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  check(!r.registered("a").wait(wait) && !r.deleted("a").wait(wait), "absent permanent records");
  check(r.registerOnce({"a", 11}).wait(wait) && !r.registerOnce({"a", 12}).wait(wait), "reservation collision");
  check(r.registration("a").wait(wait)->createdUnixMs == 11, "replaced reservation");
  r.markDeletedOnce({"a", 21}).wait(wait);
  r.markDeletedOnce({"a", 22}).wait(wait);
  check(r.deletion("a").wait(wait)->deletedUnixMs == 21, "replaced deletion");
  check(s.writes == std::vector{registrationKey, registrationKey, mark, mark}, "wrong permanent objects");
  fails(wait, r.markDeletedOnce({"default", 1}), false);
  check(s.writes.size() == 4, "wrote a system mark");

  for (auto response: {ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"}, ObjectResponse{503, {}},
          ObjectResponse{200, "bad"}, ObjectResponse{200, encodeDeletion(TenantDeletion{"b", 1})}}) {
    s.readError = response;
    fails(wait, r.deletion("a"));
  }
  s.readError = ObjectResponse{200, encodeRegistration(TenantRegistration{"b", 3})};
  fails(wait, r.registration("a"));
  s.readError.reset();
  s.lose = true;
  try {
    createTenant(r, std::nullopt, 77).wait(wait);
    throw std::runtime_error("lost write reported success");
  } catch (const kj::Exception& e) {
    auto attempt = tenantWriteAttempt(e);
    check(isWriteOutcomeUnknown(e) && attempt && attempt->tenantId == "lost" && !attempt->revision,
        "lost reservation target");
  }
  check(s.writes.size() == 5 && s.writes.back() == key(TenantIdKey{"lost", false}), "replayed reservation");
}

void revisions(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  auto prefix = manifestsPrefix("a");
  auto rev = [](uint64_t n) { return key(ManifestKey{"a", n}); };
  s.page(prefix, "", "A", {rev(1), rev(2), prefix + "unknown"});
  s.page(prefix, "A", "B");
  s.page(prefix, "B", "", {rev(2)});
  check(r.successors("a", 1).wait(wait) == 1 && r.successors("a", 2).wait(wait) == 0, "successor count");
  s.page(prefix, "B", "C", {rev(3)});
  check(r.successors("a", 1).wait(wait) == 2 && s.lists.size() == 9, "did not stop after two distinct revisions");
  s.page(prefix, "B", "A", {rev(3)});
  fails(wait, r.successors("a", 1));
}

void restart(kj::WaitScope& wait) {
  Store s;
  auto tenant = tenantPrefix("a");
  s.data[registrationKey] = encodeRegistration(TenantRegistration{"a", 1});
  s.data[mark] = encodeDeletion(TenantDeletion{"a", 2});
  s.data[neighbor] = "keep";
  s.keys.insert("a-b");
  s.page(tenantIdsPrefix(), "", "A", {registrationKey});
  s.page(tenantIdsPrefix(), "A", "B");
  s.page(tenantIdsPrefix(), "B", "", {mark});
  s.page(tenant, "", "A", {current});
  s.page(tenant, "A", "B");
  s.page(tenant, "B", "", {module});
  s.page(namespacesPrefix(), "", "A", {nsMark});
  s.page(namespacesPrefix(), "A", "B");
  s.page(namespacesPrefix(), "B", "", {nsKey});

  s.outerLimit = 1;
  for (unsigned pass = 1; pass <= 2; ++pass) {
    // A late write can recreate each object after the first purge.
    s.data[current] = s.data[module] = "late";
    s.keys.insert("a");
    if (pass == 2) s.records[ns] = {ns, "a", NamespaceRegistration::CLASS, 1, 3};
    Registry r(s);
    auto ids = r.sweepDeletedTenants(1).eagerlyEvaluate(nullptr);
    r.sweepTenantNamespaces(1).wait(wait);
    ids.wait(wait);
    check(s.credentials.size() == pass && s.keys == std::set<std::string>{"a-b"}, "credential purge");
    check(!s.data.contains(current) && !s.data.contains(module) && s.removed.size() == 2 * pass, "directory purge");
    check(s.data.contains(registrationKey) && s.data.contains(mark) && s.data.at(neighbor) == "keep",
        "crossed the tenant boundary");
    check(s.namespaceReads.size() == pass && s.visits.size() == pass - 1, "late namespace not revisited");
    check(s.lists.size() == 9 * pass, "missing or per-tenant namespace pass");
  }
  Registry r(s);
  s.outerLimit.reset();
  s.records[ns].tenantId = "a-b";
  r.sweepTenantNamespaces().wait(wait);
  check(s.visits == std::vector{ns}, "revisited a live tenant");
  s.records[ns].namespaceId = std::string(64, 'c');
  fails(wait, r.sweepTenantNamespaces());
  s.data[mark] = encodeDeletion(TenantDeletion{"a-b", 9});
  fails(wait, r.sweepDeletedTenants());
  check(s.credentials.size() == 2, "unverified deletion reached cleanup");
}

void cycles(kj::WaitScope& wait) {
  for (bool entries: {false, true}) {
    Store s;
    Registry r(s);
    auto cycle = [&](const auto& prefix, const auto& name) {
      s.page(prefix, "", "A");
      s.page(prefix, "A", "B");
      s.page(prefix, "B", "A", entries ? std::vector{name} : std::vector<std::string>{});
    };
    cycle(tenantIdsPrefix(), mark);
    cycle(namespacesPrefix(), nsKey);
    fails(wait, r.sweepDeletedTenants());
    fails(wait, r.sweepTenantNamespaces());
    check(s.lists.size() == 6 && s.reads.empty() && s.namespaceReads.empty(), "consumed a repeated page");

    s.data[mark] = encodeDeletion(TenantDeletion{"a", 2});
    s.page(tenantIdsPrefix(), "B", "", {mark});
    cycle(tenantPrefix("a"), current);
    fails(wait, r.sweepDeletedTenants());
    check(s.lists.size() == 12 && s.removed.empty(), "removed an entry on a repeated page");
    s.page(tenantPrefix("a"), "B", "", {current});
    r.sweepDeletedTenants().wait(wait);
    check(s.removed == std::vector{current}, "failed pass poisoned retry");
  }
}

void failures(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  s.page(tenantIdsPrefix(), "", "next");
  s.page(tenantIdsPrefix(), "next", "", {mark});
  s.data[mark] = encodeDeletion(TenantDeletion{"a", 2});
  s.page(tenantPrefix("a"), "", "", {current});

  s.local.clusterId.clear();
  bool rejected = false;
  try { Registry unbound(s); } catch (const kj::Exception&) { rejected = true; }
  check(rejected, "adopted bucket identity");
  s.local.clusterId = s.expected.clusterId;
  s.feature = Feature{"future", Feature::MAY_IGNORE, s.expected.format};
  fails(wait, r.sweepDeletedTenants(), false);
  fails(wait, r.registerOnce({"x", 1}), false);
  fails(wait, r.markDeletedOnce({"x", 1}), false);
  check(s.lists.empty() && s.writes.empty(), "a read-only member wrote");
  s.feature.reset();
  s.changeAt = tenantIdsPrefix();
  fails(wait, r.sweepDeletedTenants(), false);
  check(s.lists.size() == 1 && s.credentials.empty(), "marker not rechecked on continuation");
  s.changeAt.clear();
  s.actual = s.expected;
  s.pause = true;
  {
    auto first = r.sweepDeletedTenants();
    check(!first.poll(wait), "listing did not suspend");
    fails(wait, r.sweepDeletedTenants(), false);
  }
  s.pause = false;
  s.page(tenantIdsPrefix(), "", "", {registrationKey, mark});
  fails(wait, r.sweepDeletedTenants(1));
  s.page(tenantIdsPrefix(), "", "", {mark});
  s.pages.at({tenantIdsPrefix(), ""}).commonPrefixes.push_back("unexpected/");
  fails(wait, r.sweepDeletedTenants());
  s.page(tenantIdsPrefix(), "", "", {key(TenantIdKey{"default", true})});
  fails(wait, r.sweepDeletedTenants());
  check(s.credentials.empty(), "partial listing or system deletion accepted");
  s.page(tenantIdsPrefix(), "", "", {mark});
  s.changeAt = namespacesPrefix();
  s.page(namespacesPrefix(), "", "", {nsKey});
  s.records[ns] = {ns, "a", NamespaceRegistration::CLASS, 1, 3};
  fails(wait, r.sweepTenantNamespaces(), false);
  check(s.visits.empty(), "revisited a namespace after losing the bucket");
  s.actual = s.expected;
  s.changeAt = tenantIdsPrefix();
  fails(wait, r.sweepDeletedTenants(), false);
  check(s.credentials.empty(), "removed credentials after losing the bucket");
  s.actual = s.expected;
  s.changeAt = tenantPrefix("a");
  fails(wait, r.sweepDeletedTenants(), false);
  check(s.removed.empty(), "purged after losing the bucket");
  s.actual = s.expected;
  s.changeAt.clear();
  s.page(tenantPrefix("a"), "", "", {current, neighbor});
  fails(wait, r.sweepDeletedTenants());
  check(s.removed.empty(), "removed from a page with a foreign key");
  s.page(tenantPrefix("a"), "", "", {tenantPrefix("a") + "../escape"});
  fails(wait, r.sweepDeletedTenants());
  check(s.removed.empty(), "sent an unsafe name");
  s.page(tenantPrefix("a"), "", "", {current});
  s.deleteReply = ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
  fails(wait, r.sweepDeletedTenants());
  s.deleteReply = ObjectResponse{200, "<Error/>"};
  fails(wait, r.sweepDeletedTenants());
  s.deleteReply = ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
  r.sweepDeletedTenants().wait(wait);
  check(s.removed.size() == 3, "incorrect DELETE outcome handling");
}

void lateCompletion(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  auto name = dataPrefix(ns) + "late";
  auto& objects = s.pages[{"do/", ""}];
  s.feature = Feature{"future", Feature::MAY_IGNORE, s.expected.format};
  fails(wait, r.sweepUnregisteredData(10), false);
  check(s.cursors.empty() && s.lists.empty(), "started inventory without writer access");
  s.feature.reset();
  objects.dateUnixMs = 100;
  auto& first = s.uploads[{}];
  first = {{{name, "completed", 1}}, name, "completed", 100};
  auto& second = s.uploads[{name, "completed"}];
  second = {{{name, "sibling", 35}, {name, "young", 40}}, "", "", 50};
  auto held = kj::newPromiseAndFulfiller<void>();
  s.holdObjects = &held.promise;
  auto pass = r.sweepUnregisteredData(10);
  check(!pass.poll(wait), "object listing did not suspend");
  check(s.aborted == std::vector<Store::Upload>{{name, "completed"}, {name, "sibling"}},
      "upload-only prefix, sibling or page clock");
  // Completion won against abort. The outstanding object LIST captured
  // no entry. Only a later pass can observe and age the new object.
  objects.objects = {{name, 99}};
  held.fulfiller->fulfill();
  pass.wait(wait);
  check(s.dataDeletes.empty(), "deleted a completion without listing it");

  first = {{{name, "young", 40}}, "", "", 51};
  r.sweepUnregisteredData(10).wait(wait);
  check(s.dataDeletes.empty() && s.aborted.size() == 3 && s.aborted.back().second == "young",
      "incorrect age on retry");
  objects.dateUnixMs = 110;
  first = {{}, "", "", 0};
  r.sweepUnregisteredData(10).wait(wait);
  check(s.dataDeletes == std::vector{name}, "missed late completion");
}

void orphanChecks(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  auto prefix = dataPrefix(ns);
  auto name = prefix + "a";
  auto live = std::string(64, 'c');
  auto other = dataPrefix(live) + "b";
  s.records[live] = {live, "a-b", NamespaceRegistration::CLASS, 1, 3};
  auto& first = s.pages[{"do/", ""}];
  auto& second = s.pages[{"do/", "A"}];
  first = {{{name, 1}}, {}, "A", 0};
  second = {{{prefix + "b", 0}, {prefix + "c", 100}, {prefix + "d", 90}, {prefix + "e", 150},
      {"do/bad/file", 1}, {other, 1}}, {}, "", 100};
  auto& uploads = s.uploads[{}];
  uploads = {{{name, "no-clock", 1}}, "", "", 0};
  r.sweepUnregisteredData(10).wait(wait);
  check(s.aborted.empty() && s.dataDeletes.empty() && s.namespaceReads == std::vector{live},
      "missing or unsafe age evidence");

  first = {{{name, 1}, {prefix + "b", 2}}, {}, "A", 500};
  second = {{{prefix + "c", 50}}, {}, "", 55};
  uploads = {{{name, "no-start", 0}, {other, "registered", 1}}, "", "", 200};
  s.restoreRegistration = true;
  r.sweepUnregisteredData(10).wait(wait);
  check(s.aborted.empty() && s.dataDeletes == std::vector{name}, "cached registration absence");
  check(s.namespaceReads.size() == 4, "borrowed the first page clock");
  s.records.erase(ns);
  s.failedRegistration = ns;
  uploads = {{{name, "pending", 1}}, "", "", 30};
  fails(wait, r.sweepUnregisteredData(10));
  check(s.dataDeletes.size() == 1 && s.aborted.empty(), "acted on an uncertain registration");
  s.failedRegistration.clear();
  s.restoreRegistration = false;
  first = {{}, {}, "", 0};
  r.sweepUnregisteredData(10).wait(wait);
  check(s.aborted == std::vector<Store::Upload>{{name, "pending"}}, "missed deferred upload");

  s.restoreRegistration = true;
  uploads = {{{name, "first", 1}, {name, "second", 2}}, "", "", 50};
  r.sweepUnregisteredData(10).wait(wait);
  check(s.aborted.size() == 2 && s.aborted.back().second == "first", "reused an earlier upload check");
}

void orphanCursors(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  auto name = dataPrefix(ns) + "object";
  s.page("do/", "", "A");
  s.page("do/", "A", "B");
  s.pages[{"do/", "B"}] = {{{name, 1}}, {}, "A", 100};
  s.uploads[{}] = {{{name, "old", 1}}, "", "", 100};
  fails(wait, r.sweepUnregisteredData(10));
  check(s.lists.size() == 3 && s.dataDeletes.empty() && s.aborted.size() == 1,
      "bad object cursor cancelled the independent upload scan");
  s.pages[{"do/", ""}] = {{{name, 1}}, {}, "", 100};
  s.uploads[{}] = {{{name, "A", 1}}, name, "A", 2};
  s.uploads[{name, "A"}] = {{{name, "B", 1}}, name, "B", 2};
  s.uploads[{name, "B"}] = {{{name, "A", 1}}, name, "A", 100};
  fails(wait, r.sweepUnregisteredData(10));
  check(s.cursors.size() == 4 && s.aborted.size() == 1 && s.dataDeletes == std::vector{name},
      "consumed a repeated upload or lost the independent object scan");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  records(wait);
  revisions(wait);
  restart(wait);
  cycles(wait);
  failures(wait);
  lateCompletion(wait);
  orphanChecks(wait);
  orphanCursors(wait);
}
