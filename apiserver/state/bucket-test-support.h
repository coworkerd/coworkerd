#pragma once

#include "bucket-registry.h"
#include "bucket-claims.h"
#include "state/route-rule.h"

#include <algorithm>
#include <iostream>
#include <map>
#include <source_location>
#include <stdexcept>

namespace coworkerd::control::fixture {
using namespace coworkerd::state;
using Record = NamespaceRegistration;

inline void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}
template <typename T>
kj::Exception failed(kj::WaitScope& wait, kj::Promise<T> request,
    std::source_location where = std::source_location::current()) {
  try {
    request.wait(wait);
  } catch (const kj::Exception& e) {
    return e.clone();
  }
  throw std::runtime_error("expected failure at line " + std::to_string(where.line()));
}

const std::string db(64, 'a'), cls(64, 'b'), other(64, 'c');
const auto reg = key(NamespaceKey{db, false}), mark = key(NamespaceKey{db, true});
const auto prefix = dataPrefix(db);
const std::string obsoleteHint = "tenants/a/current";
const auto dead = key(TenantIdKey{"a", true});
const std::string writer(16, 'd'), notices(16, 'e');
const Record database{db, "a", Record::DATABASE, 1024, 5};
const Record worker{cls, "a", Record::CLASS, 1024, 6};
const RestoreIntent restoreIntent{"Restore-00000001", other, int64_t(100),
    {databaseRootId(other), 0, 2, (uint64_t{1} << 63) | 17, db}};

struct Objects final: MarkerStore, ChangeStore {
  explicit Objects(MemberFeatures::Role role) { local.role = role; }
  Bucket marker = newBucket(integration::FORMAT);
  MemberFeatures local{"writer", marker.clusterId, {}, MemberFeatures::CONTROL_PLANE};
  std::optional<std::string> pin;
  std::map<std::string, std::string> data;
  std::map<std::string, Change> changes;
  std::vector<std::string> events;
  std::map<std::string, std::string> uploads;
  bool writerAllowed = true, loseNotice = false, failAbort = false, failDelete = false;
  std::function<void(std::string)> beforeCreate, afterPut;
  bool failReadBack = false, fenceAfterMark = false;
  bool lostFirst = false, ambiguousFirst = false, holdRegistration = false, cycle = false;
  uint64_t date = 5000, failPublication = 0;
  bool loseRevision = false;
  kj::Promise<void>* publishing = nullptr;
  kj::Promise<void>* checkingFeatures = nullptr;
  unsigned pages = 0;
  std::optional<ObjectResponse> afterRemoval;
  std::function<void(std::string)> afterCreate, beforeDelete, beforeRead, beforeHead;
  std::function<void()> onList, onUploads;
  std::function<std::optional<ObjectListingPage>(std::string, uint32_t, std::string)> listing;
  std::optional<ObjectResponse> removeReply;
  kj::Promise<void>* confirming = nullptr;
  kj::Promise<void>* listingUploads = nullptr;
  std::function<kj::Promise<void>(const std::string&)> readDelay, purgeDelay;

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

  kj::Promise<bool> createOnce(ChangeKey k, Change change) override {
    checkPublication(change);
    if (!change.claimedHostnames.empty()) events.push_back("change " + key(k));
    auto inserted = changes.emplace(key(k), change).second;
    if (!change.revisions.empty()) {
      if (publishing) co_await *std::exchange(publishing, nullptr);
      if (std::exchange(loseRevision, false)) {
        failReadBack = true;
        auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost deployment notice"));
        markWriteOutcomeUnknown(error);
        kj::throwFatalException(kj::mv(error));
      }
    }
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
    if (!change.claimedHostnames.empty() && std::exchange(loseNotice, false)) {
      failReadBack = true;
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost hostname notice"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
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
    if (readDelay) co_await readDelay(k);
    if (beforeRead) beforeRead(k);
    events.push_back("get " + k);
    if (k == reg && afterRemoval && !data.contains(k)) co_return *afterRemoval;
    if (!data.contains(k)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(k), date, 1000};
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string k) {
    if (confirming) co_await *std::exchange(confirming, nullptr);
    events.push_back("head " + k);
    if (beforeHead) beforeHead(k);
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
    page.dateUnixMs = date;
    const bool tenants = p.starts_with(nodesPrefix()) && p.ends_with("/usage-rows/");
    check(limit > 0 && (delimiter.empty() || (delimiter == "/" && ((p == nodesPrefix() && listing) || tenants))),
        "invalid listing");
    events.push_back("list " + p);
    if (p == featuresPrefix() && checkingFeatures) co_await *std::exchange(checkingFeatures, nullptr);
    if (listing) {
      auto custom = listing(p, limit, token);
      if (custom) co_return std::move(*custom);
    }
    if (!delimiter.empty() && tenants) {
      // The tenant directories of a node's usage rows, in one page.
      check(token.empty() && start.empty(), "unexpected cursor");
      for (const auto& [k, v]: data) {
        if (!k.starts_with(p)) continue;
        auto group = k.substr(0, k.find('/', p.size()) + 1);
        if (page.commonPrefixes.empty() || page.commonPrefixes.back() != group) page.commonPrefixes.push_back(group);
      }
      check(page.commonPrefixes.size() <= limit, "tenant page exceeds its limit");
      co_return page;
    }
    check(delimiter.empty(), "missing node discovery page");
    if (p == namespacesPrefix() && cycle) {
      check(++pages <= 4, "continued beyond repeated token");
      page.nextToken = token == "A" ? "B" : "A";
      if (pages == 3) page.objects.push_back(ListedObject{mark});
      co_return page;
    }
    check(token.empty(), "unexpected cursor");
    for (auto it = data.lower_bound(p); it != data.end() && it->first.starts_with(p); ++it)
      if (it->first > start) page.objects.push_back(ListedObject{it->first});
    if (p == prefix && onList) onList();
    co_return page;
  }
  kj::Promise<MultipartPage> listMultipartPage(std::string p, std::string, std::string) {
    MultipartPage page;
    if (listingUploads) co_await *std::exchange(listingUploads, nullptr);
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
    if (purgeDelay) co_await purgeDelay(k);
    events.push_back("purge " + k);
    if (failDelete) failStorage("delete failed");
    check(k.starts_with(p), "outside purge");
    data.erase(k);
  }
  kj::Promise<ObjectResponse> remove(std::string k) {
    if (beforeDelete) beforeDelete(k);
    events.push_back("remove " + k);
    if (removeReply) co_return *removeReply;
    if (k != reg || !holdRegistration) data.erase(k);
    co_return ObjectResponse{204, {}};
  }
  kj::Promise<CreateResult> create(std::string name, std::string bytes) {
    auto parsed = parseKey(name);
    check(parsed && std::holds_alternative<CredentialKey>(*parsed), "unexpected retriable create");
    return createOnce(std::move(name), std::move(bytes));
  }
  kj::Promise<CreateResult> createOnce(std::string k, std::string bytes) {
    events.push_back("write " + k);
    if (ambiguousFirst && k == key(ManifestKey{"a", 1})) co_return CreateResult{false, 409};
    if (beforeCreate) beforeCreate(k);
    if (failPublication && k.starts_with(changesPrefix())) checkPublication(decodeChange(bytes).value());
    bool inserted = data.emplace(k, bytes).second;
    if (afterCreate) afterCreate(k);
    if (inserted && publishing && k.starts_with(changesPrefix())) co_await *std::exchange(publishing, nullptr);
    if (lostFirst && k == key(ManifestKey{"a", 1})) {
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost first revision"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{inserted, inserted ? 200u : 412u, date};
  }
  void checkPublication(const Change& change) {
    if (failPublication && change.revisions == Cursor{{"a", failPublication}})
      failStorage("interrupted publication");
  }
  kj::Promise<ObjectResponse> put(std::string k, std::string bytes) {
    data[k] = std::move(bytes);
    if (afterPut) afterPut(k);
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
  explicit Rig(MemberFeatures::Role role = MemberFeatures::CONTROL_PLANE, ManifestLimits limits = {},
      uint64_t budget = ManifestLimits{}.encodedBytes)
      : limits(limits), o(role), storage(o, o, o.marker, o.local, [this] { return o.writerAllowed; }, 60000, budget) {
    claims.bind(names.tenants);
  }
  const ManifestLimits limits;
  Objects o;
  BucketTenantStorage<Objects> storage;
  BucketClaims<Objects> claims{storage, "entry.test"};
  NamespaceObjects<Objects> transport{o, storage, o.local.role};
  ManifestContentGraph graph;
  BucketNamespaces<Objects> names{transport, claims, o, {writer, 1}, {notices, 1}, limits, graph, [this](Record r) {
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
}  // namespace coworkerd::control::fixture
