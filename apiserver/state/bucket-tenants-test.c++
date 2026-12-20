#include "bucket-tenants.h"

#include "state/manifest.h"

#include <algorithm>
#include <map>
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
    if (storage && !isStorageFailure(e)) throw;
    return;
  }
  throw std::runtime_error("expected failure");
}

const std::string registrationKey = key(TenantIdKey{"a", false});
const std::string mark = key(TenantIdKey{"a", true});
const std::string firstRevision = key(ManifestKey{"a", 1});
const std::string module = key(CodeKey{"a", CodeKey::MODULE, std::string(64, 'a')});
const std::string neighbor = key(ManifestKey{"a-b", 1});
const std::string ns(64, 'b');
const std::string nsKey = key(NamespaceKey{ns, false});
const std::string nsMark = key(NamespaceKey{ns, true});

struct Store final: MarkerStore, NamespaceReader {
  Bucket expected = newBucket(integration::FORMAT);
  Bucket actual = expected;
  MemberFeatures local{"control", expected.clusterId, {}, MemberFeatures::CONTROL_PLANE};
  std::optional<std::string> pin;
  std::optional<Feature> feature;
  std::map<std::string, std::string> data;
  std::map<std::string, NamespaceRegistration> records;
  std::map<std::pair<std::string, std::string>, ObjectListingPage> pages;
  std::vector<std::string> reads, removed, namespaceReads, visits, writes, tenantReads;
  std::vector<std::pair<std::string, std::string>> lists;
  std::optional<Manifest> latest;
  bool unavailable = false;
  kj::Promise<std::optional<Manifest>> read(std::string id) {
    tenantReads.push_back(id);
    if (unavailable) failStorage("tenant read failed");
    if (!data.contains(key(TenantIdKey{id, false})) || data.contains(key(TenantIdKey{id, true})))
      co_return std::nullopt;
    co_return latest;
  }
  std::optional<ObjectResponse> readError, deleteReply;
  bool pause = false, lose = false;
  std::string changeAt, pauseToken;
  std::optional<uint32_t> outerLimit;
  uint32_t lastLimit = 0;

  using Upload = std::pair<std::string, std::string>;
  std::map<Upload, MultipartPage> uploads;
  std::vector<Upload> cursors, aborted;
  std::optional<Upload> rejectedBoundary;
  std::vector<std::string> dataDeletes;
  std::string failedRegistration;
  bool restoreRegistration = false, writer = true, loseAtRegistration = false;
  kj::Promise<void>* holdObjects = nullptr;

  kj::Promise<MultipartPage> listMultipartPage(std::string prefix, std::string name, std::string id) {
    check(prefix == "do/" && cursors.size() < 16, "wrong or unbounded upload scan");
    cursors.emplace_back(name, id);
    if (rejectedBoundary == cursors.back()) failStorage("multipart boundary no longer available");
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
    lastLimit = limit;
    lists.emplace_back(prefix, token);
    check(lists.size() <= 32, "scan failed to stop");
    if (pause || (!pauseToken.empty() && token == pauseToken)) co_await kj::Promise<void>(kj::NEVER_DONE);
    if (changeAt == prefix) actual = newBucket(expected.format);
    if (prefix == credentialsPrefix("a") && token.empty() && !pages.contains({prefix, token}))
      co_return ObjectListingPage{};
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
  kj::Promise<CreateResult> create(std::string name, std::string bytes) {
    return createOnce(std::move(name), std::move(bytes));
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
    if (loseAtRegistration) writer = false;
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

struct Registry final: control::BucketTenants<Store, Store> {
  Store& store;
  explicit Registry(Store& s): BucketTenants(s, s, s, s, s.expected, s.local), store(s) {}
  bool writerHeld() const override { return store.writer; }
  std::string randomId() override { return "lost"; }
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

void orphanPages(kj::WaitScope& wait) {
  struct Jobs {
    std::vector<std::string> visits;
    bool cycle = false;
    kj::Promise<std::string> sweep(std::string id, std::string token, uint32_t limit) {
      check(limit == 1 && visits.size() < 8, "unbounded orphan sweep");
      visits.push_back(id + "/" + token);
      if (token.empty()) co_return "A";
      if (token == "A") co_return "B";
      co_return cycle ? "A" : "";
    }
  } jobs;
  Store s;
  Registry registry(s);
  s.outerLimit = 1;
  auto root = tenantIdsPrefix();
  auto second = key(TenantIdKey{"b", true});
  s.data[mark] = encodeDeletion(TenantDeletion{"a", 10});
  s.data[second] = encodeDeletion(TenantDeletion{"b", 11});
  s.page(root, "", "A", {registrationKey});
  s.page(root, "A", "B", {mark});
  s.page(root, "B", "A", {second});
  for (uint32_t invalid: {0u, 1001u})
    fails(wait, registry.sweepDeletedOrphans(jobs, invalid), false);
  check(s.lists.empty(), "listed with an invalid page size");
  auto scan = [&] { return registry.sweepDeletedOrphans(jobs, 1); };
  const std::vector<std::string> first{"a/", "a/A", "a/B"};
  fails(wait, scan());
  check(jobs.visits == first && s.lists.size() == 3, "acted on a repeated permanent-mark page");
  s.page(root, "B", "", {second});
  jobs.visits.clear();
  jobs.cycle = true;
  fails(wait, scan());
  check(jobs.visits == first, "followed a repeated per-tenant cursor");
  jobs.visits.clear();
  jobs.cycle = false;
  s.reads.clear();
  scan().wait(wait);
  check(std::count(s.reads.begin(), s.reads.end(), mark) == 3 &&
      std::count(s.reads.begin(), s.reads.end(), second) == 3, "did not renew the mark on each page");
  check(jobs.visits == std::vector<std::string>{"a/", "a/A", "a/B", "b/", "b/A", "b/B"} &&
      s.removed.empty() && s.writes.empty(), "shared cursors or mixed orphan work with directory cleanup");
  s.data.erase(mark);
  jobs.visits.clear();
  fails(wait, scan());
  s.data[mark] = s.data.at(second);
  fails(wait, scan());
  check(jobs.visits.empty(), "unconfirmed deletion reached sweep");
  s.page(root, "", "", {key(TenantIdKey{"default", true})});
  s.reads.clear();
  fails(wait, scan());
  check(s.reads.empty() && jobs.visits.empty(), "accepted a permanent system mark");
}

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

void credentials(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  auto& keys = r.credentials();
  s.latest = Manifest{};
  s.latest->tenantId = "a";
  s.latest->status = "active";
  check(!keys.active("a").wait(wait), "unregistered tenant was active");
  s.data[registrationKey] = encodeRegistration(TenantRegistration{"a", 1});
  s.feature = Feature{"future", Feature::MAY_IGNORE, s.expected.format};
  fails(wait, control::issue(keys, "a", "tenant:a", {}, 10, 0), false);
  check(s.writes.empty(), "issued under incompatible features");
  s.feature.reset();
  auto token = control::issue(keys, "a", "tenant:a", {}, 10, 0).wait(wait);
  auto authenticate = [&] {
    return control::authenticateCredential(keys, control::encodeToken(token), {}, "tenant:a", 11);
  };
  auto identity = authenticate().wait(wait);
  check(identity && !identity->administrator && identity->tenantId == "a" && identity->keyId == token.keyId,
      "lost tenant identity");
  check(s.tenantReads == std::vector<std::string>(5, "a") && s.lists.empty(), "non-local credential lookup");
  s.latest->tenantId = "b";
  fails(wait, authenticate());
  s.latest->tenantId = "a";
  s.latest->status = "deleting";
  check(!authenticate().wait(wait), "accepted a closing tenant");
  s.latest->status = "active";
  s.data[mark] = encodeDeletion(TenantDeletion{"a", 12});
  check(!authenticate().wait(wait), "accepted a late active manifest");
  s.data.erase(mark);
  s.unavailable = true;
  fails(wait, authenticate());
  s.unavailable = false;
  s.actual = newBucket(s.expected.format);
  fails(wait, control::revoke(keys, {"a", token.keyId, 13}), false);
  check(s.writes.size() == 1, "revoked in the wrong bucket");
  s.actual = s.expected;
  control::revoke(keys, {"a", token.keyId, 14}).wait(wait);
  check(!authenticate().wait(wait), "accepted revoked key");
  s.data[mark] = encodeDeletion(TenantDeletion{"a", 15});
  auto prefix = credentialsPrefix("a");
  auto name = key(CredentialKey{"a", token.keyId, false});
  s.page(tenantIdsPrefix(), "", "", {mark});
  s.page(prefix, "", "", {name});
  s.page(tenantPrefix("a"), "", "", {firstRevision});
  s.changeAt = prefix;
  fails(wait, r.sweepDeletedTenants(), false);
  check(s.removed.empty(), "removed credentials after marker replacement");
  s.changeAt.clear();
  s.actual = s.expected;
  s.deleteReply = ObjectResponse{503, {}};
  fails(wait, r.sweepDeletedTenants());
  check(s.removed == std::vector{name} && s.data.contains(name), "continued purge after credential failure");
}

void credentialBoundary(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  auto& keys = r.credentials();
  s.latest = Manifest{};
  s.latest->status = "active";
  for (auto id: {"a", "aa", "default"}) {
    s.data[key(TenantIdKey{id, false})] = encodeRegistration(TenantRegistration{id, 1});
  }
  s.latest->tenantId = "default";
  fails(wait, control::issue(keys, "default", "tenant:default", {}, 1, 0), false);
  check(s.writes.empty() && s.tenantReads.empty(), "attempted system credential issuance");

  s.latest->tenantId = "a";
  auto token = control::issue(keys, "a", "tenant:a", {}, 2, 0).wait(wait);
  auto name = key(CredentialKey{"a", token.keyId, false});
  auto revoked = key(CredentialKey{"a", token.keyId, true});
  auto sibling = key(CredentialKey{"aa", token.keyId, false});
  auto other = token;
  other.tenantId = "aa";
  auto record = control::decodeCredential(s.data.at(name)).value();
  record.tenantId = "aa";
  record.scope = "tenant:aa";
  check(keys.createOnce(record).wait(wait), "same suffix collided across tenants");
  auto preserved = s.data.at(sibling);
  control::revoke(keys, {"a", token.keyId, 3}).wait(wait);
  check(!control::verify(keys, token, "tenant:a", 4).wait(wait), "revocation missed the named key");
  s.latest->tenantId = "aa";
  s.reads.clear();
  check(control::verify(keys, other, "tenant:aa", 4).wait(wait).has_value(), "cross-tenant revocation");
  check(s.reads == std::vector{sibling, key(CredentialKey{"aa", token.keyId, true})} && s.lists.empty(),
      "credential authentication exceeded its two named reads");

  s.data[mark] = encodeDeletion(TenantDeletion{"a", 5});
  s.page(tenantIdsPrefix(), "", "", {mark});
  auto prefix = credentialsPrefix("a");
  s.page(prefix, "", "resume", {name});
  s.page(prefix, "resume", "", {revoked});
  s.pauseToken = "resume";
  {
    auto pending = r.sweepDeletedTenants();
    check(!pending.poll(wait) && s.removed == std::vector{name}, "did not stop after one credential delete");
  }
  s.pauseToken.clear();
  auto late = prefix + "future.record";
  check(ObjectStore::stateKey(late, false) && !parseKey(late), "fixture needs an unknown transport key");
  s.data[late] = "late";
  s.page(prefix, "", "again", {revoked});
  s.page(prefix, "again", "", {late});
  s.page(tenantPrefix("a"), "", "");
  Registry restarted(s);
  restarted.sweepDeletedTenants().wait(wait);
  check(s.removed == std::vector{name, revoked, late} && !s.data.contains(late) && !s.data.contains(revoked),
      "restart skipped a late or unrecognized credential object");
  check(s.data.at(sibling) == preserved && control::verify(restarted.credentials(), other, "tenant:aa", 6)
      .wait(wait).has_value(), "restart affected the sibling key");
}

void credentialPages(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  s.data[registrationKey] = encodeRegistration(TenantRegistration{"a", 1});
  s.latest = Manifest{};
  s.latest->tenantId = "a";
  s.latest->status = "active";
  auto& keys = r.credentials();
  auto token = control::issue(keys, "a", "tenant:a", "listed", 2, 0).wait(wait);
  control::revoke(keys, {"a", token.keyId, 3}).wait(wait);
  auto prefix = credentialsPrefix("a");
  auto name = key(CredentialKey{"a", token.keyId, false});
  s.page(prefix, "", "A");
  s.page(prefix, "A", "B");
  s.page(prefix, "B", "A", {name});
  s.tenantReads.clear();
  s.reads.clear();

  control::CredentialScan scan(keys, "a");
  auto first = scan.next(7).wait(wait);
  check(first.entries.empty() && first.continuation == "A" && s.lastLimit == 7, "lost an empty page");
  control::CredentialScan resumed(keys, "a", first.continuation);
  for (auto* cursor: {&scan, &resumed}) {
    check(cursor->next(2).wait(wait).continuation == "B" && s.lastLimit == 2, "wrong resume position");
    fails(wait, cursor->next(1));
    fails(wait, cursor->next(1), false);
  }
  check(s.lists.size() == 5 && s.tenantReads == std::vector<std::string>(3, "a") && s.reads.empty(),
      "consumed a repeated credential page or reused a failed scan");

  s.page(prefix, "B", "", {name});
  control::CredentialScan retry(keys, "a", "A");
  check(retry.next(1).wait(wait).continuation == "B", "failed scan leaked cursor history");

  // The same opaque cursor can name another tenant's independent page.
  s.data[key(TenantIdKey{"aa", false})] = encodeRegistration(TenantRegistration{"aa", 1});
  s.latest->tenantId = "aa";
  s.page(credentialsPrefix("aa"), "B", "");
  control::CredentialScan sibling(keys, "aa", "B");
  auto empty = sibling.next(1).wait(wait);
  check(empty.entries.empty() && empty.continuation.empty() && s.tenantReads.back() == "aa",
      "credential scan crossed the tenant boundary");

  s.latest->tenantId = "a";
  auto last = retry.next(1).wait(wait);
  check(last.continuation.empty() && last.entries.size() == 1 && last.entries[0].keyId == token.keyId &&
      last.entries[0].revokedUnixMs == 3, "wrong credential or status after restart");
  fails(wait, retry.next(1), false);
  check(s.lists.size() == 8, "restarted a completed scan");
}

void interruptedCredentialScan(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  auto prefix = credentialsPrefix("a");
  s.page(prefix, "", "A");
  control::CredentialScan cancelled(r.credentials(), "a");
  s.pause = true;
  {
    auto pending = cancelled.next(1);
    check(!pending.poll(wait), "expected a suspended credential listing");
    s.pause = false;
    fails(wait, cancelled.next(1), false);
  }
  fails(wait, cancelled.next(1), false);
  check(s.lists.size() == 1, "overlapped or continued a cancelled scan");

  control::CredentialScan interrupted(r.credentials(), "a");
  s.unavailable = true;
  fails(wait, interrupted.next(1));
  s.unavailable = false;
  fails(wait, interrupted.next(1), false);
  check(s.lists.size() == 2 && s.tenantReads.size() == 1, "advanced after an uncertain tenant check");
}

void restart(kj::WaitScope& wait) {
  Store s;
  auto tenant = tenantPrefix("a");
  s.data[registrationKey] = encodeRegistration(TenantRegistration{"a", 1});
  s.data[mark] = encodeDeletion(TenantDeletion{"a", 2});
  s.data[neighbor] = "keep";
  auto keys = credentialsPrefix("a");
  auto credential = key(CredentialKey{"a", std::string(16, '1'), false});
  auto revoked = key(CredentialKey{"a", std::string(16, '1'), true});
  auto sibling = key(CredentialKey{"a-b", std::string(16, '1'), false});
  s.data[sibling] = "keep";
  s.page(keys, "", "A", {credential});
  s.page(keys, "A", "B");
  s.page(keys, "B", "", {revoked});
  s.page(tenantIdsPrefix(), "", "A", {registrationKey});
  s.page(tenantIdsPrefix(), "A", "B");
  s.page(tenantIdsPrefix(), "B", "", {mark});
  s.page(tenant, "", "A", {firstRevision});
  s.page(tenant, "A", "B");
  s.page(tenant, "B", "", {module});
  s.page(namespacesPrefix(), "", "A", {nsMark});
  s.page(namespacesPrefix(), "A", "B");
  s.page(namespacesPrefix(), "B", "", {nsKey});

  s.outerLimit = 1;
  for (unsigned pass = 1; pass <= 2; ++pass) {
    // A late write can recreate each object after the first purge.
    s.data[firstRevision] = s.data[module] = "late";
    s.data[credential] = s.data[revoked] = "late";
    if (pass == 2) s.records[ns] = {ns, "a", NamespaceRegistration::CLASS, 1, 3};
    Registry r(s);
    auto ids = r.sweepDeletedTenants(1).eagerlyEvaluate(nullptr);
    r.sweepTenantNamespaces(1).wait(wait);
    ids.wait(wait);
    check(!s.data.contains(credential) && !s.data.contains(revoked) && s.data.at(sibling) == "keep",
        "credential purge crossed tenant boundary or missed late keys");
    check(!s.data.contains(firstRevision) && !s.data.contains(module) && s.removed.size() == 4 * pass, "directory purge");
    check(s.data.contains(registrationKey) && s.data.contains(mark) && s.data.at(neighbor) == "keep",
        "crossed the tenant boundary");
    check(s.namespaceReads.size() == pass && s.visits.size() == pass - 1, "late namespace not revisited");
    check(s.lists.size() == 12 * pass, "missing or per-tenant namespace pass");
  }
  s.lists.clear();
  Registry r(s);
  s.outerLimit.reset();
  s.records[ns].tenantId = "a-b";
  r.sweepTenantNamespaces().wait(wait);
  check(s.visits == std::vector{ns}, "revisited a live tenant");
  s.records[ns].namespaceId = std::string(64, 'c');
  fails(wait, r.sweepTenantNamespaces());
  s.data[mark] = encodeDeletion(TenantDeletion{"a-b", 9});
  fails(wait, r.sweepDeletedTenants());
  check(s.removed.size() == 8, "unverified deletion reached cleanup");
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
    cycle(tenantPrefix("a"), firstRevision);
    fails(wait, r.sweepDeletedTenants());
    check(s.lists.size() == 13 && s.removed.empty(), "removed an entry on a repeated page");
    s.page(tenantPrefix("a"), "B", "", {firstRevision});
    r.sweepDeletedTenants().wait(wait);
    check(s.removed == std::vector{firstRevision}, "failed pass poisoned retry");
  }
}

void failures(kj::WaitScope& wait) {
  Store s;
  Registry r(s);
  s.page(tenantIdsPrefix(), "", "next");
  s.page(tenantIdsPrefix(), "next", "", {mark});
  s.data[mark] = encodeDeletion(TenantDeletion{"a", 2});
  s.page(tenantPrefix("a"), "", "", {firstRevision});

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
  check(s.lists.size() == 1 && s.removed.empty(), "marker not rechecked on continuation");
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
  check(s.removed.empty(), "partial listing or system deletion accepted");
  s.page(tenantIdsPrefix(), "", "", {mark});
  s.changeAt = namespacesPrefix();
  s.page(namespacesPrefix(), "", "", {nsKey});
  s.records[ns] = {ns, "a", NamespaceRegistration::CLASS, 1, 3};
  fails(wait, r.sweepTenantNamespaces(), false);
  check(s.visits.empty(), "revisited a namespace after losing the bucket");
  s.actual = s.expected;
  s.changeAt = tenantIdsPrefix();
  fails(wait, r.sweepDeletedTenants(), false);
  check(s.removed.empty(), "removed credentials after losing the bucket");
  s.actual = s.expected;
  s.changeAt = tenantPrefix("a");
  fails(wait, r.sweepDeletedTenants(), false);
  check(s.removed.empty(), "purged after losing the bucket");
  s.actual = s.expected;
  s.changeAt.clear();
  s.page(tenantPrefix("a"), "", "", {firstRevision, neighbor});
  fails(wait, r.sweepDeletedTenants());
  check(s.removed.empty(), "removed from a page with a foreign key");
  s.page(tenantPrefix("a"), "", "", {tenantPrefix("a") + "../escape"});
  fails(wait, r.sweepDeletedTenants());
  check(s.removed.empty(), "sent an unsafe name");
  s.page(tenantPrefix("a"), "", "", {firstRevision});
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

void lostDuringLookup(kj::WaitScope& wait) {
  for (bool upload: {false, true}) {
    Store s;
    Registry r(s);
    auto name = dataPrefix(ns) + "late";
    auto& objects = s.pages[{"do/", ""}];
    auto& uploads = s.uploads[{}];
    objects.dateUnixMs = uploads.dateUnixMs = 100;
    if (upload) uploads.uploads.push_back({name, "unfinished", 1});
    else objects.objects.push_back({name, 1});
    s.loseAtRegistration = true;
    fails(wait, r.sweepUnregisteredData(10), false);
    check(s.namespaceReads == std::vector{ns} && s.aborted.empty() && s.dataDeletes.empty(),
        "continued cleanup after losing writer authority");
    s.loseAtRegistration = false;
    s.writer = true;
    r.sweepUnregisteredData(10).wait(wait);
    check(s.aborted.size() == (upload ? 1 : 0) && s.dataDeletes.size() == (upload ? 0 : 1),
        "did not resume authorized cleanup");
  }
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

void vanishedBoundary(kj::WaitScope& wait) {
  for (auto id: {"completed", "aborted"}) {
    Store s;
    Registry r(s);
    auto name = dataPrefix(ns) + "late";
    s.page("do/", "", "");
    s.uploads[{}] = {{{name, id, 1}}, name, id, 100};
    s.rejectedBoundary = Store::Upload{name, id};
    fails(wait, r.sweepUnregisteredData(10));
    check(s.cursors == std::vector<Store::Upload>{{}, {name, id}} &&
        s.aborted == std::vector<Store::Upload>{{name, id}}, "retried a rejected multipart continuation");

    // Only a separately scheduled pass can restart the inventory.
    s.rejectedBoundary.reset();
    s.uploads[{}] = {{{name, "sibling", 2}}, "", "", 110};
    r.sweepUnregisteredData(10).wait(wait);
    check(s.cursors.size() == 3 && s.cursors.back() == Store::Upload{} &&
        s.aborted == std::vector<Store::Upload>{{name, id}, {name, "sibling"}},
        "missed an upload behind a vanished boundary");
  }
}

void opaqueUploadCursors(kj::WaitScope& wait) {
  const auto prefix = dataPrefix(ns);
  const auto z = prefix + "z", a = prefix + "a", x = prefix + "x", y = prefix + "y";
  for (bool repeat: {false, true}) {
    Store s;
    Registry r(s);
    s.page("do/", "", "");
    s.uploads[{}] = {{}, z, "1", 100};
    s.uploads[{z, "1"}] = {{}, a, "2", 100};
    // Only the listed names identify work. A repeated pair invalidates
    // its entire page, even if all the uploads on it are old enough.
    auto& last = s.uploads[{a, "2"}];
    last = {{{x, "one", 2}, {x, "two", 1}, {y, "later", 3}}, "", "", 100};
    if (repeat) {
      last.nextKey = z;
      last.nextUploadId = "1";
      fails(wait, r.sweepUnregisteredData(10));
      check(s.aborted.empty() && s.namespaceReads.empty(), "used a page with a repeated opaque cursor");
    } else {
      r.sweepUnregisteredData(10).wait(wait);
      check(s.aborted == std::vector<Store::Upload>{{x, "one"}, {x, "two"}, {y, "later"}},
          "lost an upload behind a backwards key marker");
    }
    check(s.cursors == std::vector<Store::Upload>{{}, {z, "1"}, {a, "2"}}, "changed a continuation pair");
  }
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
  orphanPages(wait);
  revisions(wait);
  credentials(wait);
  credentialBoundary(wait);
  credentialPages(wait);
  interruptedCredentialScan(wait);
  restart(wait);
  cycles(wait);
  failures(wait);
  lateCompletion(wait);
  lostDuringLookup(wait);
  orphanChecks(wait);
  vanishedBoundary(wait);
  opaqueUploadCursors(wait);
  orphanCursors(wait);
}
