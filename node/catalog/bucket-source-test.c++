#include "bucket-accounting.h"
#include "catalog-test-limits.h"
#include "bucket-source.h"
#include "file-cache.h"
#include "http-ingress.h"
#include "live-catalog.h"
#include "node-deployment.h"
#include "state/tenant-ids.h"
#include "worker-loads.h"
#include "../ordinary-routing.h"
#include "../egress-lease.h"
#include "../resident-http-call.h"
#include "trial-input.h"

#include <capnp/message.h>
#include <kj/async-io.h>
#include <unistd.h>
#include <algorithm>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <thread>

template class coworkerd::catalog::BucketSource<coworkerd::ObjectStore>;
template class coworkerd::catalog::NodeBinding<coworkerd::ObjectStore>;
template class coworkerd::catalog::LiveCatalog<coworkerd::ObjectStore>;
template class coworkerd::catalog::HttpIngress<coworkerd::ObjectStore>;
template class coworkerd::catalog::NodeDeployment<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

struct Store {
  uint64_t date = 0;
  std::map<std::string, std::string> data;
  std::map<std::string, unsigned> reads;
  std::map<std::string, ObjectResponse> errors;
  std::vector<std::string> directories;
  std::function<ObjectListingPage(std::string, std::string)> claims;
  std::function<ObjectListingPage(std::string)> changePage;
  std::function<void(std::string)> beforeGet;
  std::string delay;
  kj::Promise<void>* gate = nullptr;

  void put(const CodeObject& object) { data[key(object.key)] = object.bytes; }
  void publish(const Manifest& m) {
    data[key(TenantIdKey{m.tenantId, false})] = encodeRegistration(TenantRegistration{m.tenantId, 1});
    data[key(ManifestKey{m.tenantId, m.revision})] = encodeManifest(m, {});
  }

  kj::Promise<ObjectResponse> get(std::string name) {
    check(ObjectStore::stateKey(name, false), "non-state lookup");
    ++reads[name];
    if (beforeGet) beforeGet(name);
    if (name == delay && gate) co_await *std::exchange(gate, nullptr);
    if (errors.contains(name)) co_return errors.at(name);
    if (!data.contains(name)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>", date};
    co_return ObjectResponse{200, data.at(name), date};
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    check(name == key(Marker::BUCKET), "unexpected node fixture write");
    bool inserted = data.emplace(name, std::move(bytes)).second;
    co_return CreateResult{inserted, inserted ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> remove(std::string) { KJ_UNREACHABLE; }
  kj::Promise<std::optional<ListedObject>> headObject(std::string name) {
    if (!data.contains(name)) co_return std::nullopt;
    co_return ListedObject{name, 0, "validator", data.at(name).size()};
  }
  kj::Promise<ObjectResponse> getRange(std::string name, uint64_t start, uint64_t count, std::string etag) {
    check(!start && count == data.at(name).size() && etag == "validator", "wrong tenant range");
    co_return ObjectResponse{206, data.at(name)};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token,
      std::string delimiter = {}, std::string after = {}) {
    if (prefix == delay && gate) co_await *std::exchange(gate, nullptr);
    if (errors.contains(prefix)) failStorage("listing unavailable");
    if (changePage && prefix == writerPrefix(GLOBAL_WRITER)) co_return changePage(std::move(token));
    if (claims) {
      check(prefix == hostnamePrefix("site.test") && limit == 1000 && delimiter.empty(), "wrong hostname page");
      co_return claims(token, after);
    }
    check(token.empty() && delimiter.empty(), "unexpected listing");
    directories.push_back(prefix);
    ObjectListingPage result;
    result.dateUnixMs = date;
    for (const auto& [name, body]: data)
      if (name.starts_with(prefix) && name > after) result.objects.push_back({name});
    co_return result;
  }
};

// A disk that remembers only what came from the bucket, to count that.
struct Files final: StoredFiles {
  Store& store;
  std::set<std::string> disk;
  explicit Files(Store& store): store(store) {}
  kj::Promise<AssetRead> read(StoredFile file, Use, double) override {
    auto name = key(CodeKey{file.tenantId, CodeKey::MODULE, file.hash});
    auto response = disk.insert(name).second ? co_await store.get(name) : ObjectResponse{200, store.data[name]};
    if (response.status != 200) disk.erase(name);
    if (response.status != 200 || sha256Hex(response.bytes) != file.hash || response.bytes.size() != file.bytes)
      co_return AssetRead{{}, "unavailable"};
    co_return AssetRead{std::move(response.bytes), {}};
  }
  kj::Promise<std::string> ensure(StoredFile file, double deadline) override {
    co_return (co_await read(std::move(file), Use::CODE, deadline)).reason;
  }
  kj::Promise<void> watch() override { return kj::NEVER_DONE; }
  std::string json() const override { return "{}"; }
};

struct Source final: BucketSource<Store> {
  uint64_t now = 0;
  explicit Source(Store& store): Source(store, std::make_unique<Files>(store)) {}
  Source(Store& store, std::unique_ptr<Files> files): BucketSource("entry.test", store, ManifestLimits{}.encodedBytes,
      kj::systemPreciseMonotonicClock(), files.get()), assetFiles(std::move(files)) {}
  const std::unique_ptr<Files> assetFiles;
  uint64_t monotonicMs() const override { return now; }
};

Manifest active(std::string id) {
  Manifest m{};
  m.tenantId = std::move(id);
  m.revision = 1;
  m.status = "active";
  m.writer = std::string(16, 'a');
  m.computation.front() = 1;
  m.deletion = "null";
  return m;
}

void claimDirectory(kj::WaitScope& wait) {
  Store store;
  Source source(store);
  std::string host = "site.test";
  auto name = [&](uint64_t n) { return key(HostnameKey{host, n}); };
  auto hint = key(HostnameKey{host, {}});
  check(ObjectStore::stateKey(hint, false) && ObjectStore::stateKey(name(7), false) &&
      ObjectStore::stateKey(hostnamePrefix(host), true), "invalid hostname path");
  check(!source.latest(host).wait(wait), "absent claim");
  store.data[name(2)] = encodeClaim({host, "old", "1", 2});
  store.data[name(7)] = encodeClaim({host, "new", "01", 7});
  store.data[hint] = encodeCurrentHint(2);
  unsigned pages = 0;
  store.claims = [&](const std::string& token, const std::string& after) {
    ObjectListingPage page;
    if (++pages == 1) {
      check(token.empty() && after == name(2), "missing exclusive seek");
      page.nextToken = "next";
    } else {
      check(token == "next" && after.empty(), "repeated seek");
      page.objects = {{name(7)}, {hint}};
    }
    return page;
  };
  auto highest = source.latest(host).wait(wait);
  check(pages == 2 && highest && highest->tenantId == "new" && highest->sequence == 7 &&
      highest->number == "01" && store.reads[name(2)] == 1 && store.reads.size() == 3, "wrong claim");
  store.claims = {};
  for (auto bytes: {std::string("{"), std::string(R"({"format":1,"revision":"9"})"),
                    encodeCurrentHint(9)}) {
    store.data[hint] = bytes;
    check(source.latest(host).wait(wait)->sequence == 7, "invalid hint hid winner");
  }
  auto reject = [&] {
    try { source.latest(host).wait(wait); }
    catch (const kj::Exception&) { return; }
    throw std::runtime_error("invalid hostname evidence accepted");
  };
  for (auto path: {hint, name(7)}) {
    for (auto error: {ObjectResponse{404, "unknown"}, ObjectResponse{503, "<Error><Code>NoSuchKey</Code></Error>"},
                      ObjectResponse{206, store.data.at(path)}}) {
      store.errors[path] = error;
      reject();
    }
    store.errors.erase(path);
  }
  store.data[hint] = encodeCurrentHint(2);
  store.data[name(2)] = "{}";
  reject();
  store.data.erase(hint);
  store.data[name(2)] = encodeClaim({host, "old", "1", 2});
  std::vector<std::string> tooMany;
  for (unsigned n = 1; n <= 1001; ++n) tooMany.push_back(name(n));
  store.data[name(1001)] = encodeClaim({host, "new", "9", 1001});
  for (auto names: {std::vector{name(2), name(2)}, std::vector{name(7), name(2)},
                    std::vector{key(HostnameKey{"other.test", 3})}, tooMany,
                    std::vector<std::string>{}}) {
    store.claims = [&](auto, auto) {
      ObjectListingPage page;
      if (names.empty()) page.commonPrefixes = {"other/"};
      for (auto& item: names) page.objects.push_back({item});
      return page;
    };
    reject();
  }
  pages = 0;
  auto reads = store.reads[name(7)];
  store.claims = [&](std::string token, auto) {
    check(++pages <= 3, "ran past first repeat");
    ObjectListingPage page;
    page.nextToken = token == "A" ? "B" : "A";
    if (pages == 3) page.objects.push_back({name(7)});
    return page;
  };
  reject();
  check(pages == 3 && store.reads[name(7)] == reads, "published partial claim list");
}

struct Fixture {
  Store store;
  Source source{store};
  Manifest tenant;
  CodeObject script;
  CodeObject asset = module(tenant.tenantId, std::string("a\0b", 3));
  PackageContents contents{{{"main.js", "esm", script.key.hash, script.bytes.size()}}, {}, 0};

  explicit Fixture(std::string id = "a", std::string bytes = "export default {}")
      : tenant(active(std::move(id))), script(module(tenant.tenantId, std::move(bytes))) {
    store.put(script);
    store.put(asset);
  }
  CodeObject add(std::string worker, std::string label, const CodeObject& directory,
      bool assets = false, std::string main = "main.js", std::string service = {},
      std::vector<std::string> secrets = {}) {
    VersionDefinition version;
    version.versionId = label;
    version.compatibilityDate = "2025-01-01";
    version.mainModule = std::move(main);
    version.contentHash = directory.key.hash;
    version.assets = assets;
    version.secrets = std::move(secrets);
    if (!service.empty()) version.bindings.push_back({"NEXT", std::move(service), "run"});
    if (assets) version.assetsNotFoundHandling = "none";
    auto code = definition(tenant.tenantId, worker, version);
    store.put(code);
    store.put(directory);
    auto& w = tenant.workers[worker];
    w.versions[label] = {code.key.hash, 1};
    w.active = ManifestPointer{label, code.key.hash, {}};
    return code;
  }
  void withAssets() {
    contents.assets = {{"/asset", asset.key.hash, "text/plain", asset.bytes.size()},
        {"/alias", asset.key.hash, "text/plain", asset.bytes.size()}};
  }
  void refuse(kj::WaitScope& wait) {
    try {
      source.content(tenant).wait(wait);
    } catch (const kj::Exception& error) {
      check(isStorageFailure(error), "wrong content error");
      return;
    }
    throw std::runtime_error("accepted an incomplete or inconsistent read");
  }
};

void inventory(kj::WaitScope& wait) {
  Fixture f;
  auto single = package("a", f.contents);
  auto first = f.add("site", "one", single);
  f.withAssets();
  auto assets = package("a", f.contents);
  auto second = f.add("site", "two", assets, true);
  auto third = f.add("other", "one", assets, true);
  f.store.publish(f.tenant);
  auto loaded = f.source.read("a").wait(wait);
  check(loaded && *loaded == f.tenant, "manifest changed on load");
  loaded->readOnly = true;
  f.store.reads.clear();
  auto objects = f.source.content(*loaded).wait(wait);
  // The versions in use, without the bytes of any module or static file.
  check(objects.size() == 3 && f.store.reads.size() == 3, "read a stored version, a module or a file into memory");
  for (const auto& expected: {second, third, assets}) {
    auto name = key(expected.key);
    check(f.store.reads.at(name) == 1, "reread a shared key");
    check(std::ranges::count_if(objects, [&](const auto& object) {
      return object.key == expected.key && object.bytes == expected.bytes;
    }) == 1, "lost key or changed stored bytes");
  }
  // An edit keeps the version that it replaces, and only that one.
  LoadedTenant old{*loaded, {}, std::make_shared<const std::vector<CodeObject>>(objects)};
  auto next = f.tenant;
  next.workers.at("site").active = ManifestPointer{"one", first.key.hash, {}};
  f.store.reads.clear();
  auto after = f.source.contentAfter(next, old).wait(wait);
  auto has = [&](const CodeObject& object) { return std::ranges::any_of(after, [&](auto& o) { return o.key == object.key; }); };
  check(after.size() == 5 && has(first) && has(single) && has(second) && f.store.reads.size() == 2,
      "an edit lost the version it replaced or read again what was known");
  LoadedTenant replaced{next, {}, std::make_shared<const std::vector<CodeObject>>(after)};
  after = f.source.contentAfter(next, replaced).wait(wait);
  check(after.size() == 4 && !has(second), "a version outlived two edits");
  f.store.data.erase(key(assets.key));
  f.store.reads.clear();
  auto partial = f.source.content(*loaded).wait(wait);
  check(partial.size() == 2 && f.store.reads.at(key(assets.key)) == 1, "missing directory");
  for (auto reply: {ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"}, ObjectResponse{503, {}}}) {
    f.store.errors[key(second.key)] = reply;
    f.refuse(wait);
  }
}

void invalid(kj::WaitScope& wait) {
  Fixture f;
  auto dir = package("a", f.contents);
  auto root = f.add("site", "one", dir);
  auto& worker = f.tenant.workers.at("site");
  worker.active.reset();
  auto version = worker.versions.extract("one");
  version.key() = "different";
  worker.versions.insert(std::move(version));
  worker.active = ManifestPointer{"different", root.key.hash, {}};
  auto rejected = f.source.content(f.tenant).wait(wait);
  check(rejected.size() == 1 && !f.source.matchesDefinition(f.tenant, rejected.front()) &&
      !f.store.reads.contains(key(dir.key)), "followed a mislabeled definition");

  Fixture badHash;
  badHash.add("site", "one", dir);
  badHash.store.data[key(dir.key)] += " ";
  rejected = badHash.source.content(badHash.tenant).wait(wait);
  check(rejected.size() == 2 && !verifyContent(rejected.back()) &&
      !badHash.store.reads.contains(key(f.script.key)), "followed a corrupt directory");
  badHash.store.data.erase(key(root.key));
  check(badHash.source.content(badHash.tenant).wait(wait).empty(), "cached a missing definition");

  Fixture aliases;
  aliases.withAssets();
  // The directory sorts /alias before /asset. Keep the first length
  // correct so a later body check cannot mask a missed alias conflict.
  ++aliases.contents.assets.front().bytes;
  aliases.add("site", "one", package("a", aliases.contents), true);
  aliases.refuse(wait);
  check(!aliases.store.reads.contains(key(aliases.asset.key)), "read a leaf despite conflicting lengths");

  Fixture wrongMain;
  wrongMain.add("site", "one", dir, false, "other.js");
  wrongMain.refuse(wait);
  Fixture wrongAssets;
  wrongAssets.add("site", "one", dir, true);
  wrongAssets.refuse(wait);
  Fixture disagree;
  disagree.add("site", "one", dir);
  disagree.add("site", "two", dir, true);
  disagree.refuse(wait);
}

void claimedRoute(kj::WaitScope& wait) {
  for (bool resident: {false, true}) {
    Fixture f;
    f.store.publish(active("default"));
    f.add("site", "one", package("a", f.contents));
    std::string host = "site.test", writer(16, 'b');
    f.tenant.workers.at("site").routes = {{host, "/"}};
    f.tenant.hostnames[host] = {"01", 7};
    f.store.publish(f.tenant);
    auto put = [&](uint64_t n, std::string number) {
      f.store.data[key(HostnameKey{host, n})] = encodeClaim({host, "a", number, n});
    };
    f.store.data[key(HostnameKey{host, {}})] = encodeCurrentHint(2);
    put(2, "01");
    TenantCatalog catalog(f.source, fixtureLimits(4, 8, 1000, 100, 1000, 200), "entry.test", f.source.contentGraph());
    catalog.start({}).wait(wait);
    if (resident) check(std::holds_alternative<Tenant>(catalog.byId("a").wait(wait)), "initial resident");
    auto route = [&] { return catalog.route("SITE.TEST.:443", "/").wait(wait); };
    auto notify = [&](uint64_t n) {
      Changes c{};
      c.through[writer] = n;
      c.entryKeys.push_back({writer, n});
      c.entries.emplace_back().claimedHostnames = {host};
      catalog.refresh(std::move(c)).wait(wait);
    };
    check(std::get<LookupError>(route()) == LookupError::NOT_FOUND, "wrong slot became owner");
    put(7, "01");
    notify(1);
    auto held = std::get<Tenant>(route());
    check(held && held->manifest.tenantId == "a" && held->manifest.revision == 1 &&
        f.source.selectWorker(host, "/", held) == "site", "failed promotion at unchanged revision");
    put(8, "1");
    notify(2);
    check(std::get<LookupError>(route()) == LookupError::NOT_FOUND, "retained stale claim");
    check(f.source.selectWorker(host, "/", held) == "site", "mutated admitted snapshot");
    for (const auto& dir: f.store.directories)
      check(dir == manifestsPrefix("default") || dir == manifestsPrefix("a") || dir == hostnamePrefix(host),
          "read unrelated directory");
  }
}

void namespaceReads(kj::WaitScope& wait) {
  Store store;
  BucketSource source("entry.test", store, ManifestLimits{}.encodedBytes);
  TenantCatalog catalog(source, fixtureLimits(4, 8, 100, 100, 1000, 200), "entry.test", source.contentGraph());
  data::NamespaceRevocations revoked;
  const std::string id(64, 'a'), other(64, 'b');
  auto watching = revoked.watch(id), watchingOther = revoked.watch(other);
  const auto reg = key(NamespaceKey{id, false}), mark = key(NamespaceKey{id, true});
  NamespaceRegistration record{id, "a", NamespaceRegistration::DATABASE, 1024, 1};
  auto read = [&] { return source.registration(id).wait(wait); };
  auto reject = [&] {
    try { read(); }
    catch (const kj::Exception&) { return; }
    throw std::runtime_error("uncertain namespace accepted");
  };
  reject();
  BucketSource<Store>::NamespaceBinding binding(source, catalog, revoked);
  check(!read() && store.reads[mark] == 1 && !revoked.isNamespaceDeleted(id), "absent registration");
  store.data[reg] = encodeRegistration(record);
  check(read() == record && store.reads[mark] == 2, "missing live registration");
  for (auto path: {reg, mark}) {
    for (auto response: {ObjectResponse{404, "unknown"}, ObjectResponse{503, "<Error><Code>NoSuchKey</Code></Error>"},
                         ObjectResponse{206, path == reg ? encodeRegistration(record) :
                             encodeDeletion(NamespaceDeletion{id, 3})}, ObjectResponse{200, "invalid"}}) {
      store.errors[path] = response;
      reject();
    }
    store.errors.erase(path);
  }
  auto changed = record;
  changed.namespaceId = other;
  store.data[reg] = encodeRegistration(changed);
  reject();
  store.data[reg] = encodeRegistration(record);
  store.data[mark] = encodeDeletion(NamespaceDeletion{other, 3});
  reject();
  store.data.erase(mark);
  changed = record;
  changed.tenantId = "aa";
  store.beforeGet = [&](auto k) { if (k == mark) store.data[reg] = encodeRegistration(changed); };
  reject();
  store.beforeGet = [&](auto k) { if (k == mark) store.data.erase(reg); };
  check(!read(), "retired registration survived delayed read");
  store.beforeGet = {};
  store.data[reg] = encodeRegistration(record);
  auto gate = kj::newPromiseAndFulfiller<bool>();
  bool started = false;
  auto term = createNamespaceTerm(binding.dispatch.checkedReader(), id, "a", [&] {
    started = true;
    return kj::mv(gate.promise);
  });
  check(!term.poll(wait) && started, "term never started");
  store.data[mark] = encodeDeletion(NamespaceDeletion{id, 3});
  check(!read() && revoked.isNamespaceDeleted(id), "deleted registration returned to catalog");
  // Even stale successful replies to the last checks cannot revive the grant.
  store.data.erase(mark);
  gate.fulfiller->fulfill(true);
  check(!term.wait(wait), "catalog observation failed to cancel term");
  store.data[key(NamespaceKey{other, true})] = encodeDeletion(NamespaceDeletion{other, 4});
  check(!source.registration(other).wait(wait) && revoked.isNamespaceDeleted(other),
      "surviving mark not propagated");
}

void namespacePins(kj::WaitScope& wait) {
  Fixture f;
  const std::string id(64, 'c');
  auto reg = key(NamespaceKey{id, false});
  f.store.publish(active("default"));
  f.tenant.workers["site"].namespaces["Paused"] = {id, 1, "active", 1024};
  f.store.publish(f.tenant);
  f.store.publish(active("b"));
  f.store.data[reg] = encodeRegistration(NamespaceRegistration{id, "a", NamespaceRegistration::CLASS, 1024, 1});
  TenantCatalog catalog(f.source, fixtureLimits(2, 8, 100, 100, 1000, 200), "entry.test", f.source.contentGraph());
  data::NamespaceRevocations revoked;
  BucketSource<Store>::NamespaceBinding binding(f.source, catalog, revoked);
  auto& dispatch = binding.dispatch;
  catalog.start({}).wait(wait);
  check(catalog.loadedIds() == std::vector<std::string>{"default"}, "eager namespace load");
  auto resolved = dispatch.resolveRegistration(id).wait(wait);
  check(resolved && resolved->tenantId == "a", "cold alarm attribution");
  auto watching = revoked.watch(id);
  data::Shard first{id, 2}, second{id, 3};
  data::Term term{3};
  for (auto shard: {first, second}) {
    check(dispatch.createTerm(shard, "a", [] { return kj::Promise<bool>(true); }).wait(wait),
        "paused namespace cannot recover");
    auto owner = std::get<NamespaceOwner>(dispatch.adopt(shard, term,
        dispatch.beginGrant(shard, term), [] { return true; }).wait(wait));
    check(owner.worker == "a/site" && !owner.active(), "paused namespace admitted");
  }
  dispatch.release(first, term);
  check(dispatch.loadedTenant(id) == "a" &&
      std::get<LookupError>(catalog.byId("b").wait(wait)) == LookupError::CACHE_FULL, "lost last shard pin");
  f.store.data[key(NamespaceKey{id, true})] = encodeDeletion(NamespaceDeletion{id, 3});
  check(!f.source.registration(id).wait(wait) && revoked.isRevoked(second, term) && !dispatch.loadedTenant(id),
      "mark did not revoke all shards");
  check(std::holds_alternative<Tenant>(catalog.byId("b").wait(wait)), "mark did not unpin");
  dispatch.release(second, term);
}

struct Feed final: ChangeStore, DeploymentInvalidation {
  const std::string a = std::string(16, 'a'), b = std::string(16, 'b');
  std::map<std::string, Change> records;
  bool gapA = false, outage = false, stalled = false;
  unsigned gaps = 0, headReads = 0;
  kj::Promise<void>* headGate = nullptr;
  std::function<void()> onHeads;
  std::vector<std::string> released;
  kj::Promise<Cursor> heads() override {
    ++headReads;
    if (headGate) co_await *std::exchange(headGate, nullptr);
    if (onHeads) onHeads();
    co_return Cursor{{a, 1}, {b, 1}};
  }
  kj::Promise<Cursor> firstKept() override { return heads(); }
  kj::Promise<Hint> lookup(ChangeKey k) override {
    check(k.sequence > 1, "replayed startup history");
    if (outage) failStorage("poll failed");
    if (gapA && k == ChangeKey{a, 2}) co_return Hint{{}, true};
    co_return Hint{co_await read(k)};
  }
  kj::Promise<std::optional<Change>> read(ChangeKey k) override {
    auto it = records.find(key(k));
    if (it == records.end()) co_return std::nullopt;
    co_return it->second;
  }
  kj::Promise<bool> createOnce(ChangeKey, Change) override { KJ_UNREACHABLE; }
  bool gap() noexcept override { ++gaps; return !stalled; }
  bool hostname(const std::string&) noexcept override { return !stalled; }
  bool binding(const std::string&) noexcept override { return !stalled; }
  void release(const std::string& id) noexcept override { released.push_back(id); }
};

struct Meter final: BucketAccounting<Store> {
  using BucketAccounting<Store>::BucketAccounting;
  std::vector<HourlyRow> writes;
  bool fail = false;
  kj::Promise<std::optional<UsagePage>> page(UsageQuery query, std::string) override {
    co_return UsagePage{};
  }
  kj::Promise<bool> replace(HourlyRow row) override {
    writes.push_back(std::move(row));
    if (std::exchange(fail, false)) failStorage("unconfirmed replacement");
    co_return true;
  }
  std::string sealedBefore(const std::string&) const override { return {}; }
  kj::Promise<std::optional<std::string>> sealBefore(std::string, std::string) override {
    co_return std::nullopt;
  }
};

struct Stack {
  std::filesystem::path directory;
  Meter meter;
  TenantAccounting ledger{meter, "node", 0, 744, 1};
  Bucket proposal = newBucket(integration::FORMAT);
  MemberFeatures local{"node", proposal.clusterId, {}};

  Stack(Store& store, kj::WaitScope& wait): meter(store) {
    struct Exclusive final: integration::SetupExclusion<Store> {
      explicit Exclusive(Store& store): store(store) {}
      bool heldFor(const Store& other) const override { return &store == &other; }
      Store& store;
    } exclusive(store);
    integration::SetupStore setup(store, exclusive);
    MemberFeatures tool{"setup", proposal.clusterId, {}, MemberFeatures::TOOL};
    check(!integration::setup(setup, tool).wait(wait), "failed to set up node fixture");
    auto name = (std::filesystem::temp_directory_path() / "catalog-stack-XXXXXX").string();
    check(::mkdtemp(name.data()) != nullptr, "failed to create fresh test directory");
    directory = name;
  }
  ~Stack() {
    std::error_code error;
    std::filesystem::remove_all(directory, error);
  }
  std::string savedId() const {
    std::ifstream in(directory / "cluster-id", std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), {});
  }
  KJ_DISALLOW_COPY_AND_MOVE(Stack);
};

// Use the real disk owner for immutable content. A tenant with two sites
// can stay resident while its hot file list changes. Both directories
// remain usable when their bucket copies are unavailable.
void packageResidency(kj::WaitScope& wait) {
  Fixture f;
  Stack stack(f.store, wait);
  DesiredStateConfig config;
  config.objectStore.backend = "directory";
  config.objectStore.directory = stack.directory / "bucket";
  config.cache.directory = stack.directory / "disk";
  auto save = [&](const CodeObject& object) {
    auto path = config.objectStore.directory / key(object.key);
    std::filesystem::create_directories(path.parent_path());
    std::ofstream(path, std::ios::binary) << object.bytes;
  };

  f.withAssets();
  const auto first = package("a", f.contents);
  const auto site = f.add("site", "one", first, true);
  f.contents.assets.front().path = "/other";
  const auto second = package("a", f.contents);
  const auto other = f.add("other", "one", second, true);
  f.store.publish(active("default"));
  f.store.publish(f.tenant);
  auto future = f.add("site", "two", first, true);
  for (auto& object: {first, second, site, other, future, f.script, f.asset}) save(object);
  config.packageCacheMaxBytes = std::max(DirectoryCache::weight(*decodeDirectory(first)),
      DirectoryCache::weight(*decodeDirectory(second)));

  {
    auto small = config;
    small.cache.directory = stack.directory / "small";
    small.cache.maxBytes = 8000;  // only one 4KiB block plus directory entry
    FileCache files(small);
    check(files.metadata(first.key).wait(wait) && files.metadata(site.key).wait(wait) &&
        std::filesystem::exists(small.cache.directory / "files" / ("a.d." + site.key.hash)) &&
        !std::filesystem::exists(small.cache.directory / "files" / ("a.p." + first.key.hash)),
        "metadata kinds did not share the disk bound");
  }
  auto firstCopy = config.cache.directory / "files" / ("a.p." + first.key.hash);
  auto siteCopy = config.cache.directory / "files" / ("a.d." + site.key.hash);
  {
    FileCache files(config);
    check(files.metadata(site.key).wait(wait) == site.bytes &&
        files.metadata(first.key).wait(wait) == first.bytes, "metadata missed the bucket");
    // A local file of the right length is still untrusted.
    std::ofstream(firstCopy) << std::string(first.bytes.size(), 'X');
    std::ofstream(siteCopy) << std::string(site.bytes.size(), 'X');
    check(files.metadata(site.key).wait(wait) == site.bytes &&
        files.metadata(first.key).wait(wait) == first.bytes, "damaged metadata survived validation");
    for (auto& object: {second, other, future}) check(files.metadata(object.key).wait(wait) == object.bytes,
        "missing metadata");
  }
  for (auto& object: {first, second, site, other, future})
    std::filesystem::remove(config.objectStore.directory / key(object.key));

  FileCache files(config);
  BucketSource source("entry.test", f.store, ManifestLimits{}.encodedBytes, kj::systemPreciseMonotonicClock(), &files);
  TenantCatalog catalog(source, {1 << 20, 8, 100, 100, 1000, 200}, "entry.test", source.contentGraph());
  catalog.start({}).wait(wait);
  auto tenant = std::get<Tenant>(catalog.byId("a").wait(wait));
  auto revision = std::make_shared<RuntimeRevision>(tenant);
  check(tenant->packages && tenant->packages->size() == 2 && tenant->content->size() == 2 &&
      revision->content(first.key) == nullptr && revision->content(second.key) == nullptr &&
      !revision->loaderHash({"b", CodeKey::PACKAGE, first.key.hash}) &&
      !revision->loaderHash({"a", CodeKey::DEFINITION, first.key.hash}) &&
      files.json().contains("\"entries\":0") && files.json().contains("\"fetchStarted\":0"),
      "publication retained file lists, reused foreign metadata or fetched a cached object");
  const auto deadline = monotonicTimeMs() + 10000;
  auto closure = std::make_shared<RuntimeClosure>(bindRuntime(revision, "site", {7, 128}, {}));
  WorkerSource worker(closure, versionPin(readDefinition(site)));
  PlainPlanCache plans;
  auto published = worker.preparedDispatch(plans, 7, 128);
  PackageAssets reader(*closure, worker.version());
  std::weak_ptr<const AssetIndex> held;
  {
    auto list = reader.readAssetIndex(first.key.hash, deadline).wait(wait).index;
    check(list && list->find("/asset") && reader.answers(worker.version(), "/asset", false) &&
        list == reader.readAssetIndex(first.key.hash, deadline).wait(wait).index, "hot index not shared");
    held = list;
    auto next = files.directory(second.key, deadline).wait(wait);
    check(next->assets.find("/other") && !next->assets.find("/asset") &&
        reader.readAssetBytes(f.asset.key.hash, deadline).wait(wait).bytes == f.asset.bytes &&
        !reader.readAssetBytes(f.script.key.hash, deadline).wait(wait).reason.empty(),
        "an eviction broke the admitted file list or lent an unlisted file");
  }
  check(held.expired() && !reader.answers(worker.version(), "/asset", false) &&
      files.json().contains("\"evictions\":1"), "tenant, runtime or asset shortcut pinned a cold directory");
  const auto beforePlan = files.json();
  check(worker.preparedDispatch(plans, 7, 128) == published &&
      worker.loadRevision(plans) == worker.loadRevision() && files.json() == beforePlan,
      "checking an admitted plan required its evicted package directory");
  check(worker.sourceJson(worker.loaderPin(), deadline).wait(wait).contains(worker.loaderPin().contentHash) &&
      reader.readAssetIndex(first.key.hash, deadline).wait(wait).index->find("/asset"),
      "cold Worker or asset request lost its immutable package");

  // A private lock can share the same stored package with a published
  // version. The definition must remain private to the forwarded call.
  auto pin = versionPin(readDefinition(future));
  auto pins = std::make_shared<VersionPins>(VersionPins{{pin.workerId, pin}});
  auto prefetched = source.prefetch(revision, pin.workerId, pins, [] { return true; }).wait(wait);
  auto locked = bindRuntime(revision, "site", {7, 128}, {}, *pins, prefetched);
  check(locked.definition(pin.workerId).versionId == "two" && !revision->version("site", "two") &&
      locked.directory(first.key) != nullptr, "forwarded pin lost or installed private content");
  WorkerSource forwarded(std::make_shared<RuntimeClosure>(std::move(locked)), pin);
  auto privatePlan = forwarded.preparedDispatch(plans, 7, 128);
  check(forwarded.loaderPin().contentHash == worker.loaderPin().contentHash &&
      privatePlan->fingerprint != published->fingerprint && privatePlan->selection.contains("\"activePlan\":false") &&
      worker.preparedDispatch(plans, 7, 128) == published && published->selection.contains("\"activePlan\":true"),
      "private and published definitions sharing a package shared their execution plan");
  for (const auto& key: {CodeKey{"b", CodeKey::PACKAGE, first.key.hash},
      CodeKey{"a", CodeKey::DEFINITION, first.key.hash}}) {
    try { check(!files.metadata(key).wait(wait), "cross-tenant or cross-kind cache hit"); }
    catch (const kj::Exception& e) { check(isStorageFailure(e), "unexpected metadata failure"); }
  }
  config.packageCacheMaxBytes = 0;
  FileCache bypass(config);
  std::weak_ptr<const PackageDirectory> transient = bypass.directory(first.key, deadline).wait(wait);
  check(transient.expired(), "zero memory budget retained a directory");

  // Two overlapping requests can complete separate disk reads. A short
  // HEAD must not replace the directory held by a GET still reading its body.
  auto view = std::make_shared<LoadedTenant>(*tenant);
  view->files = &bypass;
  auto bound = bindRuntime(std::make_shared<RuntimeRevision>(view), "site", {7, 128}, {});
  PackageAssets shared(bound, worker.version());
  {
    auto get = shared.readAssetIndex(first.key.hash, deadline);
    auto head = shared.readAssetIndex(first.key.hash, deadline);
    auto list = get.wait(wait).index;
    check(list && head.wait(wait).index == list, "concurrent requests replaced a live directory");
    held = list;
    std::filesystem::remove(firstCopy);
    check(shared.readAssetBytes(f.asset.key.hash, deadline).wait(wait).bytes == f.asset.bytes,
        "GET lost its directory when HEAD finished");
    check(shared.readAssetIndex(first.key.hash, deadline).wait(wait).index == list,
        "overlapping requests reread an evicted directory");
  }
  check(held.expired(), "reader retained a directory after the last request");
}

struct Node: Fixture {
  Feed feed;
  Stack stack;
  integration::SetupStore<Store> markers{store};
  integration::NodeBucket bucket{markers, stack.proposal, stack.local, stack.directory};
  data::NamespaceRevocations revoked;
  std::vector<std::string> installed;
  using Quota = std::tuple<std::string, uint64_t, uint64_t>;
  std::vector<Quota> quotas;
  LiveCatalog<Store> live;
  const std::string host = "site.test", hint = key(HostnameKey{host, {}});
  explicit Node(kj::WaitScope& wait, CatalogLimits limits = fixtureLimits(4, 8, 100, 100, 2500, 10))
      : stack(store, wait),
        live(bucket, source, limits, "entry.test", feed, LiveCatalog<Store>::checkedHeads(bucket, feed).wait(wait),
            revoked, feed, stack.ledger,
            [this](auto work) {
    for (auto& item: work) installed.push_back(item->revision->view()->manifest.tenantId);
  }, {1 << 20, [this](auto id, auto lines, auto bytes) { quotas.emplace_back(id, lines, bytes); }}) {
    store.publish(active("default"));
    withAssets();
    add("site", "one", package("a", contents), true);
    tenant.workers.at("site").routes = {{host, "/asset"}};
    tenant.hostnames[host] = {"01", 7};
    store.publish(tenant);
    store.data[key(HostnameKey{host, 7})] = encodeClaim({host, "a", "01", 7});
    live.start().wait(wait);
    check(installed == std::vector<std::string>{"default"}, "eager tenant publication");
  }
  auto route(kj::WaitScope& wait) { return live.prepare("SITE.TEST.:443", "/asset?rev=1").wait(wait); }
  auto report() { return live.deploymentReport(0).value(); }
  void expectWatch(bool connected, uint64_t failures, std::string error = {}) {
    auto bytes = "{" + live.statusFields() + "}";
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    check(live.watchConnected() == connected && json::field(root, "watchConnected").isBoolean() &&
        json::boolean(root, "watchConnected") == connected, "incorrect watch connection state");
    check(json::field(root, "pollFailures").getNumber() == failures, "incorrect poll failure count");
    check(json::field(root, "watchLastError").isString() && json::text(root, "watchLastError") == error,
        "incorrect watch error");
  }
  void expectStatus(std::vector<std::string> residents, std::vector<std::string> failed = {}) {
    auto reads = store.reads;
    auto listings = store.directories.size();
    auto bytes = "{" + live.statusFields() + "}";
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec codec;
    codec.decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    auto ids = [&](const char* field) {
      std::vector<std::string> result;
      for (auto id: json::field(root, field).getArray()) result.emplace_back(id.getString().cStr());
      return result;
    };
    check(ids("residentTenants") == residents, "wrong resident tenants");
    check(ids("failedRefreshes") == failed, "wrong failed refreshes");
    check(reads == store.reads && listings == store.directories.size(), "status accessed storage");
  }
};

template <typename F>
void refusedBucket(F run) {
  try { run(); }
  catch (const kj::Exception&) { return; }
  throw std::runtime_error("accepted an unchecked node bucket");
}

void nodeIdentity(kj::WaitScope& wait) {
  Store objects;
  Stack stack(objects, wait);
  const auto pin = stack.directory / "cluster-id";
  Feed changes;
  integration::SetupStore reader(objects);
  for (unsigned mismatch = 0; mismatch < 4; ++mismatch) {
    auto proposed = stack.proposal;
    auto local = stack.local;
    if (mismatch == 0) ++proposed.format;
    if (mismatch == 1) local.clusterId = newBucket(proposed.format).clusterId;
    if (mismatch == 2) local.role = MemberFeatures::TOOL;
    if (mismatch == 3) local.memberId.clear();
    refusedBucket([&] { integration::NodeBucket invalid(reader, proposed, local, stack.directory); });
  }

  integration::NodeBucket node(reader, stack.proposal, stack.local, stack.directory);
  refusedBucket([&] { node.checked(); });
  auto start = [&] { LiveCatalog<Store>::checkedHeads(node, changes).wait(wait); };
  const auto marker = key(Marker::BUCKET);
  objects.errors[marker] = {503, {}};
  refusedBucket(start);
  check(!node.stopped() && !changes.headReads && !std::filesystem::exists(pin),
      "an unavailable startup read pinned the directory or stopped retries");
  objects.errors.clear();
  auto feature = key(FeatureKey{"future"});
  objects.data[feature] = encodeFeature({"future", Feature::MUST_UNDERSTAND, integration::FORMAT});
  refusedBucket(start);
  check(node.stopped() && !changes.headReads && !std::filesystem::exists(pin),
      "pinned before completing the feature check");
  objects.data.erase(feature);
  auto before = objects.reads;
  refusedBucket(start);
  check(objects.reads == before, "stopped node touched storage");

  auto boot = [&](Store& store, const Stack& expected) {
    integration::SetupStore fresh(store);
    integration::NodeBucket next(fresh, expected.proposal, expected.local, stack.directory);
    LiveCatalog<Store>::checkedHeads(next, changes).wait(wait);
    check(next.checked() == expected.proposal, "startup changed the proposal");
  };
  boot(objects, stack);
  boot(objects, stack);
  check(stack.savedId() == stack.proposal.clusterId && changes.headReads == 2, "did not retain the directory binding");
  Store other;
  Stack second(other, wait);
  refusedBucket([&] { boot(other, second); });
  check(stack.savedId() == stack.proposal.clusterId && changes.headReads == 2, "replaced another cluster's binding");
  for (auto bytes: {std::string(), stack.proposal.clusterId.substr(0, 31), stack.proposal.clusterId + "0"}) {
    std::ofstream(pin, std::ios::binary) << bytes;
    refusedBucket([&] { boot(objects, stack); });
    check(stack.savedId() == bytes && changes.headReads == 2, "adopted a corrupt cluster binding");
  }
  std::filesystem::remove(pin);
  auto outside = second.directory / "external";
  std::ofstream(outside, std::ios::binary) << stack.proposal.clusterId;
  std::filesystem::create_symlink(outside, pin);
  refusedBucket([&] { boot(objects, stack); });
}

void usageAdmission(kj::WaitScope& wait) {
  Node n(wait);
  auto& access = n.live.tenants();
  auto& ledger = n.stack.ledger;
  auto& meter = n.stack.meter;
  const std::string hour = "2026-01-01T05";
  auto held = std::get<RuntimeRequest>(n.route(wait));
  n.store.publish(active("b"));
  n.store.delay = key(TenantIdKey{"b", false});
  auto paused = kj::newPromiseAndFulfiller<void>();
  n.store.gate = &paused.promise;
  auto first = access.byId("b");
  check(!first.poll(wait) && !n.store.gate, "pending tenant did not reach storage");
  ledger.charge("a", hour, {2});
  auto joined = access.byId("b");
  check(!joined.poll(wait), "denied a waiter on a load already in progress");
  auto cold = active("cold");
  cold.hostnames["cold.test"] = {"02", 7};
  n.store.publish(cold);
  n.store.data[key(HostnameKey{"cold.test", 7})] = encodeClaim({"cold.test", "cold", "02", 7});
  auto name = key(TenantIdKey{"cold", false});
  check(std::get<LookupError>(access.byId("cold").wait(wait)) == LookupError::STORAGE_UNAVAILABLE &&
      !n.store.reads[name], "started a tenant load at the dirty limit");
  auto refusal = std::get<Refusal>(n.live.prepare("cold.test", "/").wait(wait));
  check(refusal.status == 503 && refusal.code == "STORAGE_UNAVAILABLE" && !refusal.retryAfterSeconds &&
      !refusal.dispatched && n.store.reads[name], "a confirmed claim bypassed the dirty limit");
  check(std::get<RuntimeRequest>(n.route(wait)).views().source == held.views().source,
      "blocked a resident tenant under usage pressure");
  paused.fulfiller->fulfill();
  auto loaded = std::get<Tenant>(first.wait(wait));
  check(std::get<Tenant>(joined.wait(wait)) == loaded, "lost an admitted load");
  n.source.now = 10;
  auto before = n.store.reads[n.hint];
  n.live.recheckDue().wait(wait);
  check(n.store.reads[n.hint] > before && std::holds_alternative<RuntimeRequest>(n.route(wait)),
      "usage pressure blocked resident refresh");
  n.expectStatus({"a", "b", "default"});

  ledger.charge("b", hour, {3});
  meter.fail = true;
  check(!flushUsageBatch(ledger, 2).wait(wait) && meter.writes.size() == 2 &&
      meter.writes[0].id.tenant == "a" && meter.writes[1].id.tenant == "b" &&
      ledger.dirtyCount() == 1 && !ledger.admitsLoad(), "failed delivery blocked or lost a sibling");
  ledger.charge("b", "2026-01-01T06", {1});
  check(flushUsageBatch(ledger, 1).wait(wait) && meter.writes.size() == 3 &&
      meter.writes.back().id == meter.writes.front().id && meter.writes.back().counts.requests == 2 &&
      ledger.dirtyCount() == 1, "flush exceeded the batch or changed the retry");
  check(flushUsageBatch(ledger, 1).wait(wait) && meter.writes.size() == 4 && !ledger.dirtyCount() &&
      std::holds_alternative<Tenant>(access.byId("cold").wait(wait)), "settled rows blocked a new load");
}

void stoppedStartup(kj::WaitScope& wait) {
  for (auto step: {0, 1, 2, 3, 4}) {
    Store store;
    Stack stack(store, wait);
    integration::SetupStore reader(store);
    integration::NodeBucket bucket(reader, stack.proposal, stack.local, stack.directory);
    Source source(store);
    Feed feed;
    data::NamespaceRevocations revoked;
    store.publish(active("default"));
    if (step == 0) feed.onHeads = [&] { bucket.stop(); };
    auto start = [&] {
      auto heads = LiveCatalog<Store>::checkedHeads(bucket, feed).wait(wait);
      check(step != 0, "returned change heads after a stop");
      if (step == 1) bucket.stop();
      LiveCatalog<Store> live(bucket, source, defaultCatalogLimits(100), "entry.test", feed,
          std::move(heads), revoked, feed, stack.ledger, [&](auto) {
        // Stop after default was installed, just before start() resumes.
        if (step == 4) bucket.stop();
      }, {1 << 20, [](auto, auto, auto) {}});
      check(step != 1, "constructed a catalog after a stop");
      if (step == 2) live.invalidBucket();
      if (step == 3) store.beforeGet = [&](const std::string&) { live.invalidBucket(); };
      live.start().wait(wait);
    };
    refusedBucket(start);
    check(bucket.stopped() && store.reads.contains(key(TenantIdKey{"default", false})) == (step >= 3),
        "unexpected system tenant read across a stop");
  }
}

// Without a control plane that counts its notices they are polled by the timer.
void discoveryWatch(kj::WaitScope& wait) {
  for (bool failed: {false, true}) {
    Node n(wait);
    kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
    auto held = kj::newPromiseAndFulfiller<void>();
    n.feed.headGate = &held.promise;
    auto driver = n.live.run(timer, 5, 8);
    check(!driver.poll(wait), "driver did not start");
    auto tick = [&] {
      n.source.now += 5;
      timer.advanceTo(timer.now() + 5 * kj::MILLISECONDS);
      check(!driver.poll(wait), "driver stopped during discovery");
    };
    tick();
    check(!n.feed.headGate, "writer discovery did not start");
    n.expectWatch(true, 0);
    auto heads = n.feed.headReads;
    tick();
    check(n.feed.headReads == heads, "a tick overlapped a poll");
    if (failed) n.feed.onHeads = [] { failStorage("discovery failed"); };
    held.fulfiller->fulfill();
    auto expected = failed ? AvailabilityStatus::DEGRADED : AvailabilityStatus::HEALTHY;
    check(!driver.poll(wait) && n.live.health().status() == expected, "wrong status after a discovery");
    n.expectWatch(!failed, failed, failed ? "change poll failed" : "");
    n.feed.onHeads = nullptr;
    tick();
    n.expectWatch(true, failed);
    check(n.live.health().status() == AvailabilityStatus::HEALTHY, "fresh poll did not clear outage");
  }
}

// Only a complete read through the end can renew change freshness.
void uncountedNotices(kj::WaitScope& wait) {
  Node n(wait);
  double now = 1000;
  auto rounds = std::make_shared<ControlRounds>([&] { return now; });
  n.live.noteRounds(rounds);
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto driver = n.live.run(timer, 5, 8);
  auto tick = [&] {
    now += 5;
    n.source.now += 5;
    timer.advanceTo(timer.now() + 5 * kj::MILLISECONDS);
    check(!driver.poll(wait), "driver stopped");
  };
  auto age = [&] { return rounds->ageMs(ControlRounds::CHANGES); };
  auto stored = n.store.reads;
  tick();
  check(age() == 0 && n.store.reads == stored, "idle poll read a tenant");
  n.feed.outage = true;
  tick();
  tick();
  check(age() == 10 && !n.live.watchConnected(), "failed poll certified freshness");
  n.feed.outage = false;
  tick();
  check(age() == 0 && n.live.watchConnected(), "poll did not recover");
  n.feed.gapA = true;
  tick();
  check(rounds->missing(), "ignored a lost entry");
}

// A poll counts from its start, on the clock it is given, and only if it
// succeeded as a whole.
void controlRounds(kj::WaitScope& wait) {
  Node n(wait);
  double now = 1000;
  auto rounds = std::make_shared<ControlRounds>([&] { return now; });
  n.live.noteRounds(rounds);
  using R = ControlRounds;
  auto age = [&](R::Kind kind) { return rounds->ageMs(kind); };
  check(age(R::CHANGES) < 0 && n.live.controlRounds() == rounds, "a round nobody ran");

  // A poll that is answered 20 s after it was sent.
  auto held = kj::newPromiseAndFulfiller<void>();
  n.feed.headGate = &held.promise;
  auto poll = n.live.poll(8, true, false);
  check(!poll.poll(wait) && !n.feed.headGate, "discovery did not suspend");
  now += 20000;
  held.fulfiller->fulfill();
  poll.wait(wait);
  check(age(R::CHANGES) == 20000, "a change poll aged from its answer");
  n.live.poll(8, true, false).wait(wait);
  check(age(R::CHANGES) == 0, "a complete change poll did not count");
  now += 500;
  n.feed.outage = true;
  refusedBucket([&] { n.live.poll(8, true, false).wait(wait); });
  check(age(R::CHANGES) == 500, "a failed change poll counted");
  n.feed.outage = false;
  // Without a discovery a poll cannot tell that it reached the end.
  n.live.poll(8, false, false).wait(wait);
  check(age(R::CHANGES) == 500, "a poll without a discovery counted");
  n.live.poll(8, true, false).wait(wait);
  check(age(R::CHANGES) >= 0 && age(R::CHANGES) <= 500, "polls stopped counting");
  now += 100;
  n.live.poll(8, true, false).wait(wait);
  check(age(R::CHANGES) == 0, "the walk's start outlived its walk");
  // Entries are gone: this poll counts for nothing.
  now += 500;
  n.feed.gapA = true;
  n.live.poll(8, true, false).wait(wait);
  check(age(R::CHANGES) == -1 && rounds->missing() && rounds->changesMissed() == 1, "a gap left old notices good");

  // A drain ends the polls, while the node goes on answering its peers.
  Node leaving(wait);
  now = 1000;
  auto last = std::make_shared<ControlRounds>([&] { return now; });
  leaving.live.noteRounds(last);
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto drain = kj::newPromiseAndFulfiller<void>();
  auto driver = leaving.live.run(timer, 5, 8, kj::mv(drain.promise));
  auto tick = [&] {
    now += 5;
    leaving.source.now += 5;
    timer.advanceTo(timer.now() + 5 * kj::MILLISECONDS);
    check(!driver.poll(wait), "driver stopped");
  };
  for (int i = 0; i < 4; ++i) tick();
  check(last->ageMs(R::CHANGES) == 0, "the driver's rounds did not count");
  drain.fulfiller->fulfill();
  for (int i = 0; i < 4; ++i) tick();
  check(last->ageMs(R::CHANGES) == 20, "a drained driver went on with its rounds");
}

// The change list as a bucket holds it.
struct Notices final: ChangeBucket {
  std::map<std::string, std::string> objects;
  static ChangeKey at(char writer, uint64_t sequence) { return {std::string(16, writer), sequence}; }
  void put(char writer, uint64_t sequence, Change change = {}) {
    objects[key(at(writer, sequence))] = encodeChange(change);
  }
  kj::Promise<bool> createOnce(std::string, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> remove(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<std::string>> read(std::string name) override {
    auto it = objects.find(name);
    if (it == objects.end()) co_return std::nullopt;
    co_return it->second;
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token,
      std::string after) override {
    ObjectListingPage page;
    auto it = objects.upper_bound(token.empty() ? after : token);
    for (; it != objects.end() && it->first.starts_with(prefix) && page.objects.size() < limit; ++it)
      page.objects.push_back({it->first});
    if (it != objects.end() && it->first.starts_with(prefix)) page.nextToken = page.objects.back().key;
    co_return page;
  }
};

// What the change notices tell a partner about a tenant and a namespace of
// which this node serves nothing and has loaded nothing.
void foreignNotices(kj::WaitScope& wait) {
  struct Watch: Fixture {
    Notices list;
    PagedChangeStore changes{list, 1000};
    Feed cache;
    Stack stack;
    integration::SetupStore<Store> markers{store};
    integration::NodeBucket bucket{markers, stack.proposal, stack.local, stack.directory};
    std::shared_ptr<data::NamespaceRevocations> revoked = std::make_shared<data::NamespaceRevocations>();
    LiveCatalog<Store> live;
    double now = 1;
    std::shared_ptr<ControlRounds> rounds = std::make_shared<ControlRounds>([this] { return now; });
    Watch(kj::WaitScope& wait): stack(store, wait),
        live(bucket, source, defaultCatalogLimits(60000), "entry.test", changes,
            LiveCatalog<Store>::checkedHeads(bucket, changes).wait(wait), *revoked, cache, stack.ledger,
            [](auto) {}, {1 << 20, [](auto, auto, auto) {}}) {
      store.publish(active("default"));
      live.start().wait(wait);
      live.noteRounds(rounds);
    }
  } n(wait);
  const auto ns = std::string(64, '7');
  std::vector<std::string> tenants, namespaces;
  n.live.dispatch().onTenantChange = [&](const std::string& id) { tenants.push_back(id); };
  n.live.dispatch().onDeletion = [&](const std::string& id) { namespaces.push_back(id); };
  auto watch = n.revoked->watch(ns);
  auto poll = [&] { return kj::runCatchingExceptions([&] { n.live.poll(8, true, false).wait(wait); }) == kj::none; };
  auto fresh = [&] { return n.rounds->ageMs(ControlRounds::CHANGES) == 0; };
  check(poll() && fresh() && !n.live.tenants().identity("elsewhere"), "no first poll");
  n.list.put('a', 1, {{{"elsewhere", 9}}, {ns}, {}});
  check(poll() && fresh() && tenants == std::vector<std::string>{"elsewhere"} &&
      namespaces == std::vector<std::string>{ns} && n.revoked->isNamespaceDeleted(ns) && !n.rounds->changesMissed(),
      "a notice about an unloaded tenant was dropped");

  // A kind of entry that this release does not know, though it is well
  // formed. A later complete poll counts again. The miss stays counted.
  auto unknown = encodeChange({{{"elsewhere", 10}}, {}, {}});
  unknown.replace(unknown.find(":2,"), 3, ":3,");
  n.list.objects[key(Notices::at('a', 2))] = unknown;
  check(poll() && !fresh() && n.rounds->changesMissed() == 1 && n.rounds->missing(), "an unknown entry was passed over");
  check(poll() && fresh() && n.rounds->changesMissed() == 1 && !n.rounds->missing() && tenants.size() == 1,
      "polls stopped counting after an unknown entry");
  // An entry that is gone.
  n.list.put('a', 4);
  check(poll() && !fresh() && n.rounds->changesMissed() == 2, "a hole was passed over");
  check(poll() && fresh(), "polls stopped counting after a hole");
  // One that cannot be decoded, until its writer prunes it.
  n.list.objects[key(Notices::at('a', 5))] = R"({"format":2})";
  check(!poll() && !fresh() && !poll() && !fresh() && n.rounds->changesMissed() == 4, "an unreadable entry was passed over");
  // A renewal ends all the same. Once the entry is gone it has the notices.
  auto renew = [&] {
    n.now += 20000;
    auto asked = n.rounds->begin(ControlRounds::CHANGES);
    n.rounds->renew().wait(wait);
    return n.rounds->since(asked);
  };
  check(!renew(), "a renewal passed over an unreadable entry");
  n.list.objects.clear();
  check(renew(), "a renewal left something out");
}

// Once in a while every loaded tenant is checked again. Nothing was lost, so
// what is in memory answers until that check has found something else. After a
// lost notice nothing about names and namespaces is known.
void routineRecheck(kj::WaitScope& wait) {
  for (bool lost: {false, true}) {
    Node n(wait, fixtureLimits(4, 8, 1000, 100, 2500, 10));
    const std::string space(64, 'c');
    const auto registration = key(NamespaceKey{space, false}), mark = key(NamespaceKey{space, true});
    const auto nobody = key(HostnameKey{"nobody.test", {}});
    n.tenant.databases["db"] = {{space, 1, "active", 1024}, {}};
    n.store.publish(n.tenant);
    n.store.data[registration] = encodeRegistration(
        NamespaceRegistration{space, "a", NamespaceRegistration::DATABASE, 1024, 1});
    auto answered = [&](const char* what) {
      auto claimed = n.live.prepare(n.host, "/asset"), unclaimed = n.live.prepare("nobody.test", "/a");
      auto database = n.live.dispatch().resolve(space);
      check(claimed.poll(wait) && unclaimed.poll(wait) && database.poll(wait), what);
      check(std::holds_alternative<RuntimeRequest>(claimed.wait(wait)) &&
          std::get<Refusal>(unclaimed.wait(wait)).status == 404 &&
          std::holds_alternative<NamespaceOwner>(database.wait(wait)), what);
    };
    answered("cold lookups");
    n.source.now += 10;  // the proof of the hostname is due as well
    auto reads = n.store.reads;
    auto paused = kj::newPromiseAndFulfiller<void>();
    n.store.delay = key(TenantIdKey{"a", false});
    n.store.gate = &paused.promise;
    n.feed.gapA = lost;
    n.live.poll(8, false, true).wait(wait);
    if (!lost) {
      answered("a request waited for the periodic check");
      check(n.store.reads[mark] == reads[mark] && n.store.reads[nobody] == reads[nobody],
          "the periodic check emptied the memory");
      paused.fulfiller->fulfill();
      wait.poll();
      check(n.store.reads[n.hint] > reads[n.hint], "the periodic check did not read the claim");
      check(n.store.reads[registration] == reads[registration], "it asked for a namespace of an unchanged tenant");
      answered("the periodic check lost something");
    } else {
      paused.fulfiller->fulfill();
      wait.poll();
      check(n.store.reads[registration] > reads[registration], "a lost notice left a namespace unread");
      reads = n.store.reads;
      answered("nothing after a lost notice");
      check(n.store.reads[mark] > reads[mark] && n.store.reads[nobody] > reads[nobody],
          "a lost notice left something in memory");
    }
  }
}

void catalogTimer(kj::WaitScope& wait) {
  const auto marker = key(Marker::BUCKET);
  const auto system = key(TenantIdKey{"default", false});
  Node n(wait);
  auto held = std::get<RuntimeRequest>(n.route(wait));
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto advance = [&](unsigned ms) {
    n.source.now += ms;
    timer.advanceTo(timer.now() + ms * kj::MILLISECONDS);
  };
  auto initial = n.feed.headReads;
  auto reads = n.store.reads[system];
  auto checks = n.store.reads[marker];
  auto paused = kj::newPromiseAndFulfiller<void>();
  n.feed.headGate = &paused.promise;
  auto background = n.live.run(timer, 5, 8);
  check(!background.poll(wait), "catalog timer returned at startup");
  auto duplicate = n.live.run(timer, 5, 8);
  check(duplicate.poll(wait), "started a second catalog driver");
  refusedBucket([&] { duplicate.wait(wait); });
  advance(4);
  check(!background.poll(wait) && n.feed.headReads == initial && n.store.reads[marker] == checks,
      "poll before deadline");
  advance(1);
  check(!background.poll(wait) && n.feed.headReads == initial + 1 && !n.feed.headGate &&
      n.store.reads[system] == reads, "missing first scheduled poll");
  advance(5);
  check(!background.poll(wait) && n.feed.headReads == initial + 1 && n.store.reads[system] == reads,
      "overlapping change poll or unrelated tenant read");
  n.feed.onHeads = [] { failStorage("discovery failed"); };
  paused.fulfiller->fulfill();
  check(!background.poll(wait) && n.live.health().status() == AvailabilityStatus::DEGRADED &&
      std::holds_alternative<RuntimeRequest>(n.route(wait)), "an outage passed unnoticed or lost warm service");
  n.expectWatch(false, 1, "change poll failed");
  advance(5);
  check(!background.poll(wait) && n.live.health().status() == AvailabilityStatus::DEGRADED, "an outage ended scheduling");
  n.expectWatch(false, 2, "change poll failed");
  n.feed.onHeads = nullptr;
  reads = n.store.reads[system];
  advance(5);
  check(!background.poll(wait) && n.live.health().status() == AvailabilityStatus::HEALTHY, "lost recovery");
  advance(5);
  check(!background.poll(wait) && n.store.reads[system] == reads, "temporary failure reread healthy tenants");
  n.expectWatch(true, 2);
  auto late = kj::newPromiseAndFulfiller<void>();
  n.feed.headGate = &late.promise;
  advance(5);
  check(!background.poll(wait) && !n.feed.headGate, "did not resume discovery");
  advance(5);
  check(!background.poll(wait) && n.store.reads[marker] == checks, "read the marker by the clock");
  // Whoever checks the marker and finds another bucket ends the driver.
  n.store.data[marker] = encodeBucket(newBucket(integration::FORMAT));
  refusedBucket([&] { n.live.checkMarker().wait(wait); });
  check(background.poll(wait), "incompatible marker did not terminate scheduling");
  refusedBucket([&] { background.wait(wait); });
  check(!late.fulfiller->isWaiting() && n.bucket.stopped() &&
      n.live.health().status() == AvailabilityStatus::STOPPED &&
      std::get<Refusal>(n.route(wait)).status == 503 && held.worker() == "site", "missed terminal marker change");
  n.expectWatch(false, 3, "incompatible bucket");

  {
    Node leaving(wait);
    auto drain = kj::newPromiseAndFulfiller<void>();
    auto driver = leaving.live.run(timer, 5, 8, kj::mv(drain.promise));
    auto heads = leaving.feed.headReads;
    drain.fulfiller->fulfill();
    check(!driver.poll(wait), "drain revoked the catalog");
    advance(10);
    check(!driver.poll(wait) && leaving.feed.headReads == heads, "drain applied a deployment");
    leaving.live.checkMarker().wait(wait);
    leaving.store.data[marker] = encodeBucket(newBucket(integration::FORMAT));
    refusedBucket([&] { leaving.live.checkMarker().wait(wait); });
    refusedBucket([&] { driver.wait(wait); });
  }

  Node stopped(wait);
  auto admitted = std::get<RuntimeRequest>(stopped.route(wait));
  stopped.store.publish(active("b"));
  stopped.store.delay = key(TenantIdKey{"b", false});
  auto cold = kj::newPromiseAndFulfiller<void>();
  auto pending = [&] {
    auto run = stopped.live.run(timer, 5, 8);
    check(!run.poll(wait), "catalog stopped on start");
    auto initial = stopped.store.reads[system];
    stopped.source.now += 5;
    timer.advanceTo(timer.now() + 5 * kj::MILLISECONDS);
    check(!run.poll(wait) && !stopped.feed.gaps && stopped.store.reads[system] == initial,
        "full recheck before the resident deadline");
    stopped.store.gate = &cold.promise;
    auto pending = stopped.live.tenants().byId("b");
    check(!pending.poll(wait) && !stopped.store.gate, "missing read during shutdown");
    return pending;
  }();
  cold.fulfiller->fulfill();
  check(std::get<LookupError>(pending.wait(wait)) == LookupError::STORAGE_UNAVAILABLE &&
      !stopped.live.consumers().current("b"), "installed a late publication after shutdown");
  stopped.live.drain().wait(wait);
  check(std::get<Refusal>(stopped.route(wait)).status == 503 && admitted.worker() == "site",
      "shutdown admitted work or revoked a held version");
  check(std::get<LookupError>(stopped.live.tenants().byId("c").wait(wait)) == LookupError::STORAGE_UNAVAILABLE &&
      !stopped.store.reads.contains(key(TenantIdKey{"c", false})), "started a tenant load after shutdown");
  stopped.expectWatch(false, 0);
}

void markerChecks(kj::WaitScope& wait) {
  const auto marker = key(Marker::BUCKET);
  const auto feature = key(FeatureKey{"future"});
  Node n(wait);
  auto held = std::get<RuntimeRequest>(n.route(wait));
  auto& live = n.live;
  auto& store = n.store;
  auto term = [&] { live.checkMarker().wait(wait); };
  auto periodic = [&] { live.recheckDue().wait(wait); };
  auto before = store.reads[marker];
  term();
  periodic();
  check(store.reads[marker] == before + 2, "a term check reused marker evidence, or the periodic one asked for it");
  store.errors[marker] = {503, {}};
  refusedBucket(term);
  check(!n.bucket.stopped() && std::holds_alternative<RuntimeRequest>(n.route(wait)),
      "transport failure stopped warm reads");
  store.errors.clear();
  store.data[feature] = encodeFeature({"future", Feature::MAY_IGNORE, integration::FORMAT});
  term();
  store.data[feature] = encodeFeature({"future", Feature::MUST_UNDERSTAND, integration::FORMAT});
  refusedBucket(term);
  store.data.erase(feature);
  refusedBucket(term);
  check(live.health().status() == AvailabilityStatus::STOPPED &&
      std::get<Refusal>(n.route(wait)).status == 503 && held.worker() == "site", "lost the marker fence");

  for (unsigned fault = 0; fault < 5; ++fault) {
    Node bad(wait);
    auto& data = bad.store.data;
    if (fault == 0) data.erase(marker);
    if (fault == 1) data[marker] = "{";
    if (fault == 2) data[key(Marker::LEGACY_ROOT)] = "legacy";
    if (fault == 3) data[key(Marker::LEGACY_CLUSTER)] = "legacy";
    if (fault == 4) data[feature] = "{}";
    refusedBucket([&] { bad.live.checkMarker().wait(wait); });
    check(bad.live.health().status() == AvailabilityStatus::STOPPED, "invalid marker did not stop admission");
  }

  // Hold the last legacy GET, after both reads of the accepted identity.
  Node race(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto last = key(Marker::LEGACY_ROOT);
  unsigned reads = 0;
  race.store.beforeGet = [&](const std::string& name) {
    if (name == last && ++reads == 2) {
      race.store.delay = name;
      race.store.gate = &gate.promise;
    }
  };
  auto old = race.bucket.checkMarker();
  check(!old.poll(wait) && !race.store.gate, "marker race did not suspend");
  race.store.data[marker] = encodeBucket(newBucket(integration::FORMAT));
  refusedBucket([&] { race.live.checkMarker().wait(wait); });
  gate.fulfiller->fulfill();
  refusedBucket([&] { old.wait(wait); });
  refusedBucket([&] { race.bucket.checked(); });
  check(race.live.health().status() == AvailabilityStatus::STOPPED, "late check revived the catalog");
}

void stoppedLookups(kj::WaitScope& wait) {
  for (bool fenced: {false, true}) {
    Node n(wait);
    auto held = std::get<RuntimeRequest>(n.route(wait));
    n.store.publish(active("b"));
    auto slow = kj::newPromiseAndFulfiller<void>();
    n.store.delay = key(TenantIdKey{"b", false});
    n.store.gate = &slow.promise;
    auto load = n.live.tenants().byId("b");
    check(!load.poll(wait) && !n.store.gate, "tenant load did not wait");

    auto miss = kj::newPromiseAndFulfiller<void>();
    n.store.delay = key(TenantIdKey{"absent", false});
    n.store.gate = &miss.promise;
    auto request = n.live.prepare("entry.test", "/absent");
    check(!request.poll(wait) && !n.store.gate, "path lookup did not wait");

    if (fenced) {
      // A separate term check can fence the shared bucket before the
      // control loop has observed its failure or cancelled the driver.
      n.store.data[key(Marker::BUCKET)] = encodeBucket(newBucket(integration::FORMAT));
      refusedBucket([&] { n.bucket.checkMarker().wait(wait); });
    }
    slow.fulfiller->fulfill();
    auto result = load.wait(wait);
    if (fenced) {
      check(std::get<LookupError>(result) == LookupError::STORAGE_UNAVAILABLE && !n.live.consumers().current("b"),
          "tenant publication ignored the shared bucket fence");
    } else {
      check(std::holds_alternative<Tenant>(result) && n.live.consumers().current("b"),
          "lost a tenant publication without a fence");
    }
    miss.fulfiller->fulfill();
    auto reply = std::get<Refusal>(request.wait(wait));
    check(reply.code == (fenced ? "STORAGE_UNAVAILABLE" : "ROUTE_NOT_FOUND") &&
        held.worker() == "site", "late route miss hid a stop or changed an admitted view");

    auto next = n.live.tenants().byId("c").wait(wait);
    check(std::get<LookupError>(next) == (fenced ? LookupError::STORAGE_UNAVAILABLE : LookupError::NOT_FOUND) &&
        n.store.reads.contains(key(TenantIdKey{"c", false})) == !fenced,
        "new cold load crossed the shared bucket fence");
  }
}

void delayedRefresh(kj::WaitScope& wait) {
  Node n(wait);
  auto& live = n.live;
  auto held = std::get<RuntimeRequest>(n.route(wait));
  check(held.worker() == "site" && held.views().source->content->size() == 2, "code closure");
  auto firstTicket = live.deployment().lastResidentRead("a").value();
  check(firstTicket.serial && !live.deployment().pending(firstTicket), "missing installed ticket");
  n.store.publish(active("b"));
  check(std::holds_alternative<Tenant>(live.tenants().byId("b").wait(wait)), "second resident");
  n.store.delay = n.hint;
  auto paused = kj::newPromiseAndFulfiller<void>();
  n.store.gate = &paused.promise;
  n.store.errors[n.hint] = {503, {}};
  auto bId = key(TenantIdKey{"b", false});
  n.store.errors[bId] = {503, {}};
  n.feed.gapA = true;
  live.poll(8, false, false).wait(wait);
  auto draining = live.drain();
  check(!draining.poll(wait) && !n.store.gate && n.feed.gaps == 1, "no delayed first tenant");
  check(live.health().failedRefreshes() == std::set<std::string>{"b"},
      "completed sibling hidden by aggregate wait or counted pending as failure");
  paused.fulfiller->fulfill();
  draining.wait(wait);
  check(live.health().failedRefreshes() == std::set<std::string>{"a", "b"}, "lost late failure");
  auto lastTicket = live.deployment().lastResidentRead("a").value();
  check(lastTicket.serial > firstTicket.serial && !live.deployment().pending(lastTicket),
      "failed refresh did not close its own ticket");
  n.feed.records[key(ChangeKey{n.feed.b, 2})].revisions = {{"b", 1}, {"cold", 2}};
  n.store.errors.erase(bId);
  live.poll(8, false, false).wait(wait);
  live.drain().wait(wait);
  live.poll(8, false, false).wait(wait);
  check(live.health().failedRefreshes() == std::set<std::string>{"a"} &&
      live.health().status() == AvailabilityStatus::DEGRADED, "poll cleared refresh error");
  check(live.deployment().through() == Cursor{{n.feed.a, 2}, {n.feed.b, 2}} &&
      n.report().through == Cursor{{n.feed.a, 1}, {n.feed.b, 2}} &&
      n.report().pending == std::vector<std::string>{"a"}, "premature deployment");
  auto before = n.store.reads;
  n.source.now = 9;
  check(std::get<RuntimeRequest>(n.route(wait)).views().source == held.views().source, "lost retained route");
  check(std::get<Refusal>(live.prepare(n.host, "/else").wait(wait)).code == "ROUTE_NOT_FOUND",
      "retained host bypassed path");
  n.source.now = 10;
  auto refused = std::get<Refusal>(n.route(wait));
  check(refused.status == 503 && refused.code == "STORAGE_UNAVAILABLE" && !refused.dispatched &&
      before == n.store.reads, "admitted expired claim or attempted fallback");
  n.store.errors.clear();
  live.recheckDue().wait(wait);
  check(live.health().status() == AvailabilityStatus::HEALTHY && n.report().pending.empty() &&
      n.report().through == live.deployment().through() && std::holds_alternative<RuntimeRequest>(n.route(wait)),
      "periodic recovery did not release gap");
  check(held.views().source->content->size() == 2 && !n.store.reads.contains(key(TenantIdKey{"cold", false})),
      "mutated admitted slot or loaded cold tenant");
}

void liveAdmission(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(2, 8, 100, 1, 2500, 10));
  auto& live = n.live;
  auto held = std::get<RuntimeRequest>(n.route(wait));
  auto before = n.store.reads;
  auto limited = std::get<Refusal>(live.prepare("entry.test", "/b").wait(wait));
  check(limited.status == 503 && limited.code == "MISS_LIMIT" && limited.retryAfterSeconds == 3 &&
      !limited.dispatched && limited.retryable && before == n.store.reads, "incorrect retry window");
  n.source.now = 1501;
  check(std::get<Refusal>(live.prepare("entry.test", "/b").wait(wait)).retryAfterSeconds == 1,
      "stale retry window");
  n.feed.outage = true;
  bool failed = false;
  try { live.poll(8, false, false).wait(wait); } catch (const kj::Exception&) { failed = true; }
  check(failed && live.health().status() == AvailabilityStatus::DEGRADED &&
      std::holds_alternative<RuntimeRequest>(n.route(wait)), "poll failure lost warm tenant");
  n.expectWatch(false, 1, "change poll failed");
  n.feed.outage = false;
  live.poll(8, false, false).wait(wait);
  check(live.health().status() == AvailabilityStatus::HEALTHY, "failed poll did not recover");
  n.expectWatch(true, 1);
  n.store.errors[n.hint] = {503, {}};
  try { live.recheckDue().wait(wait); } catch (const kj::Exception&) {}
  check(live.health().failedRefreshes().contains("a"), "missed periodic failure");
  live.poll(8, false, false).wait(wait);
  n.expectWatch(true, 1);
  n.expectStatus({"a", "default"}, {"a"});
  n.store.publish(active("b"));
  n.source.now = 2500;
  check(std::holds_alternative<Tenant>(live.tenants().byId("b").wait(wait)) &&
      live.health().status() == AvailabilityStatus::HEALTHY && !live.consumers().current("a") &&
      !live.deployment().hostname(n.host, 2500), "eviction left stale status or retained route");
  n.expectStatus({"b", "default"});
  live.invalidBucket();
  n.expectStatus({});
  live.invalidBucket();
  n.expectWatch(false, 2, "incompatible bucket");
  check(n.bucket.stopped(), "catalog stop left the node bucket usable");
  before = n.store.reads;
  check(live.health().status() == AvailabilityStatus::STOPPED &&
      std::get<Refusal>(n.route(wait)).code == "STORAGE_UNAVAILABLE" && before == n.store.reads &&
      held.views().source->manifest.tenantId == "a", "stopped node admitted a route");
}

void requiredPolicy(kj::WaitScope& wait) {
  Node n(wait);
  n.tenant.outbound = TenantOutbound{"b/policy"};
  n.store.publish(n.tenant);
  auto provider = key(TenantIdKey{"b", false});
  n.store.errors[provider] = {503, {}};
  check(std::get<Refusal>(n.route(wait)).code == "STORAGE_UNAVAILABLE", "policy outage became route miss");
  n.store.errors.clear();
  auto invalid = std::get<Refusal>(n.route(wait));
  check(invalid.code == "WORKER_INVALID" && !invalid.dispatched && !invalid.retryable,
      "absent required policy allowed dispatch");

  Fixture policy("b");
  policy.add("policy", "one", package("b", policy.contents));
  n.store.data.merge(policy.store.data);
  n.store.publish(policy.tenant);
  auto update = [&](uint64_t revision) {
    n.feed.records[key(ChangeKey{n.feed.b, revision + 1})].revisions = {{"b", revision}};
    n.live.poll(8, false, false).wait(wait);
    n.live.drain().wait(wait);
  };
  update(1);
  auto first = std::get<RuntimeRequest>(n.route(wait));
  auto caller = n.live.consumers().current("a");
  check(first.views().outbound.value()->manifest.tenantId == "b", "wrong policy provider");
  policy.tenant.revision = 2;
  policy.tenant.computation[0] = 2;
  policy.add("policy", "two", package("b", policy.contents));
  n.store.data.merge(policy.store.data);
  n.store.publish(policy.tenant);
  n.installed.clear();
  update(2);
  auto next = std::get<RuntimeRequest>(n.route(wait));
  check(n.installed == std::vector<std::string>{"b", "a"} &&
      caller != n.live.consumers().current("a") && first.views().source == next.views().source &&
      first.views().outbound.value()->manifest.revision == 1 &&
      next.views().outbound.value()->manifest.revision == 2, "lost caller or mixed policy revisions");
}

void replies(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(3, 4, 100, 0, 2500, 10));
  kj::HttpHeaderTable table;
  auto answer = [&](const Refusal& error) {
    kj::HttpHeaders headers(table);
    auto body = n.live.refusalBody(error, 100, headers);
    std::string delay;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (name == "Retry-After") delay = value.cStr();
    });
    check(body.contains("\"dispatched\":false") && body.contains("\"code\":\"" + error.code + "\"") &&
        body.contains(error.retryable ? "\"retryable\":true" : "\"retryable\":false") &&
        body.contains("\"status\":" + std::to_string(error.status)), "wrong pre-dispatch response");
    return delay;
  };
  auto reads = n.store.reads;
  n.source.now = 1;
  auto denied = std::get<Refusal>(n.route(wait));
  check(answer(denied) == "3", "window not rounded up");
  n.source.now = 3000;
  check(answer(denied) == "1", "expired window reused");
  auto again = std::get<Refusal>(n.route(wait));
  check(answer(denied) == "3" && answer(again) == "3" && n.store.reads == reads, "stale delayed reply");
  auto miss = std::get<Refusal>(n.live.prepare("entry.test", "/").wait(wait));
  check(miss.status == 404 && answer(miss).empty(), "miss inherited retry delay");

  auto limits = defaultCatalogLimits(100);
  check(limits.maxResidentBytes == (128ull << 20) && limits.missesPerWindow == 256 &&
      limits.maxConcurrentLoads == 256 && limits.maxConcurrentHosts == 256 &&
      limits.windowMs == 1000, "wrong cold-start defaults");
  Node cold(wait, limits);
  for (unsigned i = 0; i < limits.missesPerWindow; ++i) {
    auto id = "tenant" + std::to_string(i);
    auto m = active(id);
    auto ns = sha256Hex(id);
    m.databases["db"] = {{ns, 1, "active", 1024}, {}};
    cold.store.data[key(NamespaceKey{ns, false})] = encodeRegistration(
        NamespaceRegistration{ns, id, NamespaceRegistration::DATABASE, 1024, 1});
    cold.store.publish(m);
    auto loaded = cold.live.tenants().byId(id).wait(wait);
    check(std::holds_alternative<Tenant>(loaded), "cold burst denied early");
    cold.live.tenants().pin(std::get<Tenant>(loaded));
  }
  auto before = cold.store.reads;
  check(std::get<LookupError>(cold.live.tenants().byId("next").wait(wait)) == LookupError::MISS_LIMIT &&
      std::holds_alternative<Tenant>(cold.live.tenants().byId("tenant255").wait(wait)) &&
      cold.store.reads == before, "node budget affected a hit or allowed another read");
  cold.source.now += limits.windowMs;
  cold.store.publish(active("next"));
  check(std::holds_alternative<Tenant>(cold.live.tenants().byId("next").wait(wait)),
      "256 pinned database tenants prevented a new load");
  auto fields = cold.live.statusFields();
  check(fields.contains("\"tenantCacheMaxBytes\":134217728") &&
      fields.contains("\"tenantCacheResidentCount\":258") && fields.contains("\"tenantCachePinnedCount\":257") &&
      fields.contains("\"tenantCacheEvictions\":0") && fields.contains("\"tenantCacheRefusals\":0"),
      "wrong default byte budget or pin status");
  for (unsigned i = 0; i < limits.missesPerWindow; ++i)
    cold.live.tenants().unpin("tenant" + std::to_string(i));
}

// A full catalog can replace a released view without an explicit eviction,
// another poll, or an extra byte of headroom. Only pins block that exchange.
void replaceReleasedTenant(kj::WaitScope& wait) {
  auto limits = defaultCatalogLimits(60000);
  constexpr unsigned count = 256;
  limits.maxResidentBytes = (count + 1) * limits.minResidentBytes;
  bool deleted = false;
  Node n(wait, limits);
  n.live.onTenantDeleted([&](const std::string&) { deleted = true; });
  auto& tenants = n.live.tenants();
  for (unsigned i = 0; i < count; ++i) {
    auto id = "t" + std::to_string(i);
    n.store.publish(active(id));
    tenants.pin(std::get<Tenant>(tenants.byId(id).wait(wait)));
  }
  n.source.now += limits.windowMs;
  n.store.publish(active("newcomer"));
  const auto registration = key(TenantIdKey{"newcomer", false});
  check(std::get<LookupError>(tenants.byId("newcomer").wait(wait)) == LookupError::CACHE_FULL &&
      !n.store.reads[registration], "a fully pinned catalog read another tenant");
  auto held = n.live.consumers().current("t0");
  for (unsigned i = 0; i < count; ++i) tenants.unpin("t" + std::to_string(i));
  check(std::get<LookupError>(tenants.byId("missing").wait(wait)) == LookupError::NOT_FOUND &&
      held && n.live.consumers().current("t0") == held, "a negative result evicted a usable tenant");
  check(std::holds_alternative<Tenant>(tenants.byId("newcomer").wait(wait)) &&
      n.store.reads[registration] == 1, "full cache blocked replacement after the last pin was released");
  const auto status = n.live.statusFields();
  check(!n.live.deployment().resident("t0") && !n.live.consumers().current("t0") &&
      n.live.deployment().resident("t1") && n.live.deployment().resident("default") &&
      held->revision->view()->manifest.tenantId == "t0" && !deleted &&
      status.contains("\"tenantCacheResidentCount\":257,") && status.contains("\"tenantCacheEvictions\":1,") &&
      status.contains("\"tenantCacheRefusals\":1,"), "replacement over-evicted or signalled tenant deletion");
}

void contraryEvidence(kj::WaitScope& wait) {
  for (int cause: {0, 1, 2, 3}) {
    Node n(wait);
    const std::string space(64, 'd');
    const auto registration = key(NamespaceKey{space, false});
    if (cause == 2) {
      n.tenant.databases["db"] = {{space, 1, "active", 1024}, {}};
      n.store.publish(n.tenant);
      n.store.data[registration] = encodeRegistration(
          NamespaceRegistration{space, "a", NamespaceRegistration::DATABASE, 1024, 1});
    }
    auto held = std::get<RuntimeRequest>(n.route(wait));
    auto& live = n.live;
    n.feed.gapA = true;
    n.store.errors[n.hint] = {503, {}};
    live.poll(8, false, false).wait(wait);
    live.drain().wait(wait);
    check(live.deployment().hostname(n.host, 1).has_value(), "no grace before contrary evidence");
    n.store.errors.clear();
    if (cause == 0) {
      n.store.data[key(HostnameKey{n.host, 8})] = encodeClaim({n.host, "b", "02", 8});
    } else if (cause == 1) {
      n.tenant.revision = 2;
      n.tenant.computation[0] = 2;
      n.tenant.hostnames.clear();
      n.tenant.workers.at("site").routes.clear();
      auto later = module("a", "export default {later: 1}");
      n.store.put(later);
      // An inconclusive content read must not restore the disproved host.
      n.store.errors[key(later.key)] = {503, {}};
      n.add("site", "later", package("a", {{{"main.js", "esm", later.key.hash, later.bytes.size()}}, {}}));
      n.store.publish(n.tenant);
    } else if (cause == 2) {
      n.store.data.erase(registration);
    } else {
      n.store.data[key(TenantIdKey{"a", true})] = encodeDeletion(TenantDeletion{"a", 1});
    }
    live.poll(8, false, true).wait(wait);
    live.drain().wait(wait);
    check(!live.deployment().hostname(n.host, 1) && held.views().source->verified.size() == 1,
        "retained a disproved owner or altered the admitted request");
    if (cause == 2) {
      check(!live.consumers().current("a") && !live.deployment().current("a"), "withdrew only one serving index");
      check(!live.consumers().standing("a"), "a withdrawn tenant looks deleted");
      n.expectStatus({"default"}, {"a"});
    }
    if (cause == 3) {
      check(!live.deployment().resident("a") && live.health().failedRefreshes().empty(), "deletion kept stale failure");
      check(live.consumers().standing("a")->deleted, "a deletion is not known");
      n.expectStatus({"default"});
    }
  }
}

// §9 step 1 closes all mappings at once. The per-id marks and notices
// can arrive later, after a term create that was already in flight.
void deletingTenant(kj::WaitScope& wait) {
  Node n(wait);
  auto& live = n.live;
  auto& dispatch = live.dispatch();
  const std::string cls(64, 'c'), db(64, 'd');
  auto tenant = active("b");
  tenant.workers["work"].namespaces["Paused"] = {cls, 1, "active", 1024};
  tenant.databases["data"] = {{db, 1, "active", 1024}, {}};
  n.store.publish(tenant);
  for (const auto& id: {cls, db}) {
    auto kind = id == cls ? NamespaceRegistration::CLASS : NamespaceRegistration::DATABASE;
    n.store.data[key(NamespaceKey{id, false})] = encodeRegistration({id, "b", kind, 1024, 1});
  }
  auto watching = n.revoked.watch(cls);
  data::Shard held{cls, 2}, pending{cls, 3};
  data::Term term{3};
  auto owner = std::get<NamespaceOwner>(dispatch.adopt(held, term,
      dispatch.beginGrant(held, term), [] { return true; }).wait(wait));
  check(dispatch.loadedTenant(cls) == "b" && std::get<NamespaceOwner>(dispatch.resolve(db).wait(wait)).active(),
      "missing initial class pin or database");
  auto reply = kj::newPromiseAndFulfiller<bool>();
  bool started = false;
  auto grant = dispatch.createTerm(pending, "b", [&] {
    started = true;
    return kj::mv(reply.promise);
  });
  check(!grant.poll(wait) && started, "term did not reach conditional create");

  markTenantDeleting(tenant);
  check(tenant.workers.at("work").namespaces.at("Paused").status == "active" &&
      tenant.databases.at("data").status == "active", "tenant mark rewrote an individual mapping");
  tenant.revision = 2;
  tenant.computation.front() = 2;
  n.store.publish(tenant);
  n.feed.records[key(ChangeKey{n.feed.a, 2})].revisions = {{"b", 2}};
  live.poll(8, false, false).wait(wait);
  live.drain().wait(wait);
  check(live.consumers().standing("b")->deleted, "a tenant that is being deleted is not known as such");
  check(!live.tenants().isCurrent(owner.tenant) && !live.consumers().current("b") &&
      n.report().through.at(n.feed.a) == 2, "tenant mark did not retire the installed view");
  n.expectStatus({"default"});
  reply.fulfiller->fulfill(true);
  check(!grant.wait(wait), "late grant survived the tenant mark");
  for (const auto& id: {cls, db}) {
    auto result = dispatch.resolve(id).wait(wait);
    auto error = std::get_if<LookupError>(&result);
    check(error && *error == LookupError::NOT_FOUND &&
        !n.revoked.isNamespaceDeleted(id), "mapping still serves or inferred a permanent namespace mark");
  }

  n.store.data[key(NamespaceKey{cls, true})] = encodeDeletion(NamespaceDeletion{cls, 3});
  n.feed.records[key(ChangeKey{n.feed.b, 2})].deletedNamespaces = {cls};
  live.poll(8, false, false).wait(wait);
  live.drain().wait(wait);
  check(n.revoked.isRevoked(held, term) && n.feed.released == std::vector{cls} &&
      !n.revoked.isNamespaceDeleted(db) && n.report().through.at(n.feed.b) == 2,
      "per-namespace release lost after tenant retirement");
  dispatch.release(held, term);
}

void stalledDelivery(kj::WaitScope& wait) {
  // The same slot announced twice invalidates both outstanding probes.
  // The last probe transfers its fence to the ID load without a fourth read.
  Node cold(wait, fixtureLimits(2, 8, 100, 1, 2500, 10));
  cold.store.delay = key(TenantIdKey{"a", false});
  auto first = kj::newPromiseAndFulfiller<void>();
  auto second = kj::newPromiseAndFulfiller<void>();
  cold.store.gate = &first.promise;
  auto probe = cold.live.prepare(cold.host, "/asset");
  check(!probe.poll(wait) && !cold.store.gate && cold.store.reads[cold.hint] == 1, "first claim not held");
  cold.store.gate = &second.promise;
  auto announce = [&](uint64_t sequence) {
    cold.feed.records[key(ChangeKey{cold.feed.a, sequence})].claimedHostnames = {cold.host};
    cold.live.poll(8, false, false).wait(wait);
    cold.live.drain().wait(wait);
  };
  announce(2);
  check(!probe.poll(wait) && !cold.store.gate && !first.fulfiller->isWaiting() &&
      cold.store.reads[cold.hint] == 2, "first announcement missed a probe");
  announce(3);
  check(std::holds_alternative<RuntimeRequest>(probe.wait(wait)) && !second.fulfiller->isWaiting() &&
      cold.store.reads[cold.hint] == 3, "repeated announcement reused or duplicated a claim read");

  Node n(wait);
  auto& live = n.live;
  auto held = std::get<RuntimeRequest>(n.route(wait));
  n.feed.records[key(ChangeKey{n.feed.a, 2})].claimedHostnames = {n.host};
  n.feed.records[key(ChangeKey{n.feed.b, 2})].revisions = {{"cold", 9}};
  n.feed.stalled = true;
  n.store.errors[n.hint] = {503, {}};
  bool paused = false;
  try { live.poll(8, false, false).wait(wait); } catch (const kj::Exception&) { paused = true; }
  live.drain().wait(wait);
  check(paused && n.report().through == Cursor{{n.feed.a, 1}, {n.feed.b, 2}} &&
      !live.deployment().hostname(n.host, 0) && std::get<Refusal>(n.route(wait)).code == "STORAGE_UNAVAILABLE",
      "stalled invalidation admitted the cached owner or blocked the sibling");
  n.feed.stalled = false;
  n.store.errors.clear();
  live.poll(8, false, false).wait(wait);
  live.drain().wait(wait);
  check(n.report().through.at(n.feed.a) == 2 && std::holds_alternative<RuntimeRequest>(n.route(wait)) &&
      held.worker() == "site", "failed invalidation retry");
}

void superseded(kj::WaitScope& wait) {
  Node n(wait);
  auto& live = n.live;
  auto held = std::get<RuntimeRequest>(n.route(wait));
  n.store.delay = n.hint;
  auto gate = kj::newPromiseAndFulfiller<void>();
  n.store.gate = &gate.promise;
  n.source.now = 10;
  auto old = live.recheckDue();
  check(!old.poll(wait) && !n.store.gate, "first attempt not suspended");
  n.tenant.revision = 2;
  n.tenant.computation[0] = 2;
  n.store.publish(n.tenant);
  n.feed.records[key(ChangeKey{n.feed.a, 2})].revisions = {{"a", 2}};
  live.poll(8, false, false).wait(wait);
  live.drain().wait(wait);
  old.wait(wait);
  check(!gate.fulfiller->isWaiting() && live.health().status() == AvailabilityStatus::HEALTHY &&
      live.deployment().trialReady("a", 2) && n.report().pending.empty() &&
      std::get<RuntimeRequest>(n.route(wait)).views().source->manifest.revision == 2 &&
      held.views().source->manifest.revision == 1 && n.installed == std::vector<std::string>{"default", "a", "a"},
      "superseded load installed or reported an old result");

  Node evicted(wait, fixtureLimits(2, 8, 100, 100, 2500, 10));
  auto retained = std::get<RuntimeRequest>(evicted.route(wait));
  auto delayed = kj::newPromiseAndFulfiller<void>();
  evicted.store.delay = evicted.hint;
  evicted.store.gate = &delayed.promise;
  evicted.source.now = 10;
  auto pending = evicted.live.recheckDue();
  check(!pending.poll(wait) && !evicted.store.gate, "recheck did not wait");
  evicted.store.publish(active("b"));
  check(std::holds_alternative<Tenant>(evicted.live.tenants().byId("b").wait(wait)) &&
      !evicted.live.deployment().resident("a"), "pending refresh prevented eviction");
  evicted.feed.records[key(ChangeKey{evicted.feed.a, 2})].revisions = {{"a", 1}};
  evicted.live.poll(8, false, false).wait(wait);
  evicted.live.drain().wait(wait);
  pending.wait(wait);
  check(!delayed.fulfiller->isWaiting() && evicted.report().pending.empty() &&
      !evicted.live.consumers().current("a") && !evicted.live.deployment().hostname(evicted.host, 10) &&
      retained.worker() == "site", "late recheck left progress or revived an evicted slot");
}

// A deleted tenant is reported once, when this node had it installed. Never
// for an id the node did not serve.
void deletedTenantReported(kj::WaitScope& wait) {
  Node n(wait);
  std::vector<std::string> told;
  n.live.onTenantDeleted([&](const std::string& id) { told.push_back(id); });
  check(std::holds_alternative<RuntimeRequest>(n.route(wait)), "fixture route did not load");
  check(std::holds_alternative<LookupError>(n.live.tenants().byId("nobody").wait(wait)) && told.empty(),
      "reported an id this node never served");
  auto gone = n.tenant;
  gone.status = "deleting";
  gone.revision = 2;
  n.store.publish(gone);
  n.feed.records[key(ChangeKey{n.feed.b, 2})].revisions = {{"a", 2}};
  n.live.poll(8, false, false).wait(wait);
  n.live.drain().wait(wait);
  check(told == std::vector<std::string>{"a"}, "deletion of an installed tenant was not reported once");
}


struct Gateway final: SelectedIngressOwner {
  kj::HttpHeaderTable table;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  AssetStats stats;
  HttpIngress<Store> ingress;
  std::optional<AdmittedIngress> worker;
  unsigned calls = 0;

  explicit Gateway(Node& n): Gateway(n.live) {}
  explicit Gateway(LiveCatalog<Store>& live, OpenSecret open = {})
      : ingress(live, {7, 128}, std::move(open), stats, timer, table) {}
  bool selectsIngressOnControl() const override { return true; }
  bool usesNativeIngressPreparation() const override { return true; }
  void observeForwardingRefusals(uint64_t) override {}
  kj::Promise<void> requestSelected(std::shared_ptr<const SelectedIngressRequest> selected,
      kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    check(selected && selected->http && selected->memory->isAcquired(), "lost listener reservation");
    selected->http->wait.finish();
    co_await request(method, url, headers, body, response);
  }
  const double requestDeadline = monotonicTimeMs() + 5000;
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    GatewayIngress& control = ingress;
    auto accepted = co_await control.accept(method, url, headers, response, requestDeadline);
    if (accepted) co_await dispatch(std::move(*accepted), method, url, headers, body, response, requestDeadline);
  }
  std::string lastBody, lastUrl;
  kj::Promise<void> dispatch(AdmittedIngress admitted, kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders&, kj::AsyncInputStream& body, Response& response, double deadline) {
    check(deadline == requestDeadline, "changed ingress deadline");
    ++calls;
    worker.emplace(std::move(admitted));
    lastUrl = url.cStr();
    if (method == kj::HttpMethod::POST) lastBody = (co_await body.readAllText(1024)).cStr();
    response.send(204, "No Content", kj::HttpHeaders(table), uint64_t{0});
  }
  struct Reply {
    unsigned status;
    std::string bytes, delay, type;
  };
  Reply send(kj::WaitScope& wait, kj::StringPtr path, kj::HttpMethod method = kj::HttpMethod::GET) {
    return fetch(method, path, "SITE.TEST.:443").wait(wait);
  }
  kj::Promise<Reply> fetch(kj::HttpMethod method, kj::StringPtr path, kj::StringPtr host) {
    auto client = kj::newHttpClient(*this);
    kj::HttpHeaders headers(table);
    headers.setPtr(kj::HttpHeaderId::HOST, host);
    auto message = client->request(method, path, headers, uint64_t{0});
    auto result = co_await message.response;
    auto field = [&](kj::StringPtr name) { return AssetLayer::requestHeader(*result.headers, name).value_or(""); };
    auto body = co_await result.body->readAllBytes();
    co_return Reply{result.statusCode, std::string(body.asChars().begin(), body.size()),
        field("retry-after"), field("content-type")};
  }
  void checkHead(kj::WaitScope& wait, unsigned expected) {
    // The HTTP client discards a HEAD body. Check writes at the sender.
    struct Head final: Response {
      struct Sink final: kj::AsyncOutputStream {
        kj::Promise<void> write(kj::ArrayPtr<const kj::byte>) override {
          KJ_FAIL_REQUIRE("HEAD wrote bytes");
        }
        kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>>) override {
          KJ_FAIL_REQUIRE("HEAD wrote chunks");
        }
        kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
      };
      unsigned status = 0;
      kj::Own<kj::AsyncOutputStream> send(unsigned code, kj::StringPtr, const kj::HttpHeaders&,
          kj::Maybe<uint64_t> size) override {
        check(!status && KJ_REQUIRE_NONNULL(size) > 0, "wrong HEAD response length or duplicate response");
        status = code;
        return kj::heap<Sink>();
      }
      kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_UNREACHABLE; }
    } head;
    kj::HttpHeaders headers(table);
    headers.setPtr(kj::HttpHeaderId::HOST, "site.test");
    check(!ingress.accept(kj::HttpMethod::HEAD, "/asset", headers, head, monotonicTimeMs() + 5000).wait(wait) &&
        head.status == expected, "unexpected HEAD admission");
  }
};

void registrationFields() {
  MemberRecord record{"east", "host:1234", "active", "boot", MAX_COUNTER};
  record.interNodeGeneration = 7;
  NodeRegistration key{"east", "boot", MAX_COUNTER};
  MemberFeatures node{"east", std::string(32, 'a'), {"fast-read", "v2"}};
  auto text = encodeNodeRegistration(record, node);
  auto old = parseMemberRecord(text);
  check(old && old->nodeId == "east" && old->instance == "boot" && old->epoch == MAX_COUNTER &&
      old->address == "host:1234" && old->interNodeGeneration == 7, "lost ordinary membership fields");
  auto decode = [&](const std::string& raw) { return decodeNodeRegistration(raw, key); };
  auto prefix = text.substr(0, text.size() - 1);
  check(decode(text) == node && decode(prefix + ",\"next\":0,\"next\":[1]}") == node,
      "lost advertised features or rejected an unknown field");
  check(!decode(memberRecordJson(record)), "inferred data identity from a heartbeat");
  auto changed = [&](std::string field, std::string value) {
    auto pos = text.find(field);
    check(pos != std::string::npos, "missing registration field");
    auto raw = text;
    raw.replace(pos, field.size(), value);
    return decode(raw);
  };
  for (auto field: {"nodeId", "instance", "role", "clusterId", "epoch", "knownFeatures"}) {
    auto quoted = json::quote(field) + ":";
    check(!changed(quoted, "\"other\":"), "missing mandatory registration field");
    auto start = text.find(quoted);
    auto next = text.find(',', start);
    if (std::string_view(field) == "knownFeatures") next = text.size() - 1;
    check(!decode(prefix + "," + text.substr(start, next - start) + "}"), "repeated registration field");
  }
  check(!changed("\"east\"", "\"west\"") && !changed("\"boot\"", "\"boot2\"") &&
      !changed("\"node\"", "\"tool\"") && !changed("\"node\"", "1") &&
      !changed("\"node\"", "\"node\\u0000x\"") &&
      !changed("9999999999", "9999999998") &&
      !changed(node.clusterId, std::string(31, 'a')) && !changed(node.clusterId, std::string(32, 'A')),
      "accepted the wrong registration identity");
  check(!changed("\"fast-read\"", "\"v2\"") && !changed("\"fast-read\"", "\"bad/name\"") &&
      !changed("\"fast-read\"", "true") && !changed("[\"fast-read\",\"v2\"]", "null"),
      "accepted invalid features");
  auto reject = [&](MemberFeatures other) {
    try { (void)encodeNodeRegistration(record, other); }
    catch (const std::invalid_argument&) { return; }
    check(false, "encoded mismatched node features");
  };
  reject({"east", node.clusterId, {}, MemberFeatures::TOOL});
  reject({"east", node.clusterId, {}, MemberFeatures::CONTROL_PLANE});
  reject({"west", node.clusterId, {}});
  reject({"east", "bad", {}});
  reject({"east", node.clusterId, {"bad/name"}});
}

void memberAdmission(kj::WaitScope& wait) {
  Node n(wait);
  auto& store = n.store;
  auto& live = n.live;
  MembershipView view;
  view.backend = "objectStore";
  view.instance = "local";
  view.epoch = "3";
  NodeRegistration self{"node", "local", 3}, peer{"peer", "remote", 5};
  auto row = [](const NodeRegistration& id) {
    Member m{id.nodeId, "host:1234", std::to_string(id.epoch), 1};
    m.instance = id.instance;
    return m;
  };
  auto bytes = [](const NodeRegistration& id, const MemberFeatures& features) {
    return encodeNodeRegistration({id.nodeId, "host:1234", "active", id.instance, id.epoch}, features);
  };
  auto observe = [&] { live.observeMembers("node", view); };
  auto settle = [&] { live.drain().wait(wait); };
  auto admitted = [&](const NodeRegistration& key) { return live.admittedNode(key); };
  MemberFeatures remote{"peer", n.stack.proposal.clusterId, {"v2", "range"}};
  auto foreign = remote;
  foreign.clusterId = newBucket(integration::FORMAT).clusterId;
  const auto name = memberRegistrationKey("peer", 5);
  store.data[name] = bytes(peer, remote);
  store.data[memberRegistrationKey("node", 3)] = bytes(self, n.stack.local);
  store.data[memberHeartbeatKey("peer", 5)] = bytes(peer, foreign);
  view.members["node"] = row(self);
  view.recoveryMembers["peer"] = row(peer);
  observe();
  settle();
  check(admitted(self) == n.stack.local && !admitted(peer) && !store.reads.contains(name),
      "trusted the recovery address cache or lost the local member");
  view.members["peer"] = row(peer);
  auto& current = view.members.at("peer");
  for (auto s: {"", "0", "05", "5x", "18446744073709551616"}) {
    current.epoch = s;
    observe();
    settle();
  }
  current = row(peer);
  current.id = "other";
  observe();
  settle();
  current = row(peer);
  current.instance.clear();
  observe();
  settle();
  check(!store.reads.contains(name) && !admitted(peer), "read an invalid live row");
  current = row(peer);
  store.errors[name] = {503, bytes(peer, foreign)};
  observe();
  settle();
  check(!admitted(peer) && admitted(self) && !n.bucket.stopped(), "treated a failed read as identity");
  store.errors.erase(name);
  store.data.erase(name);
  observe();
  settle();
  check(!admitted(peer) && !store.reads.contains(memberHeartbeatKey("peer", 5)), "fell back to heartbeat");
  store.data[name] = bytes({"peer", "older", 5}, foreign);
  observe();
  settle();
  check(!admitted(peer) && !n.bucket.stopped(), "stopped on a mismatched instance");
  store.data[name] = bytes(peer, remote);
  observe();
  settle();
  check(admitted(peer) == remote && !admitted({"peer", "remote", 6}) &&
      !admitted({"peer", "other", 5}) && !admitted({"other", "remote", 5}), "wrong epoch or features");
  auto reads = store.reads[name];
  view.epoch = "4";
  observe();
  check(!admitted(self) && admitted(peer) == remote, "kept local epoch until next listing");
  settle();
  check(store.reads[name] == reads, "re-read continuous immutable registration");
  view.epoch = "3";
  view.instance = "restarted";
  observe();
  settle();
  check(!admitted(self), "kept replaced local process");
  view.instance = "local";
  view.selfExpired = true;
  observe();
  settle();
  check(!admitted(self) && admitted(peer), "admitted an expired local epoch");
  view.selfExpired = false;
  view.stopping = true;
  observe();
  check(!admitted(peer), "kept admitted peers while stopping");
  view.stopping = false;
  observe();
  settle();
  check(admitted(peer) == remote, "failed to establish a fresh peer");
  reads = store.reads[name];
  view.identityTaken = true;
  observe();
  check(!admitted(peer), "kept peers after losing local identity");
  view.identityTaken = false;
  view.backend = "file";
  observe();
  settle();
  check(!admitted(peer) && store.reads[name] == reads, "admitted file membership");
  view.backend = "objectStore";

  // A stale GET returns after removal and re-addition of the very same
  // registration. Only the second proof can authorize or stop this node.
  auto pending = kj::newPromiseAndFulfiller<void>();
  store.delay = name;
  store.gate = &pending.promise;
  store.data[name] = bytes(peer, foreign);
  store.beforeGet = [&](const auto& key) {
    if (key == name && store.reads[name] == reads + 2) store.data[name] = bytes(peer, remote);
  };
  observe();
  auto draining = live.drain();
  check(!draining.poll(wait) && !store.gate && !admitted(peer), "did not suspend registration read");
  view.members.erase("peer");
  observe();
  view.members["peer"] = row(peer);
  observe();
  pending.fulfiller->fulfill();
  draining.wait(wait);
  check(!n.bucket.stopped() && admitted(peer) == remote && store.reads[name] == reads + 2,
      "stale registration proof survived an omission");
  store.beforeGet = {};
  peer.epoch = 6;
  view.members["peer"] = row(peer);
  store.data[memberRegistrationKey("peer", 6)] = bytes(peer, foreign);
  observe();
  check(!admitted({"peer", "remote", 5}), "returned a superseded member");
  settle();
  check(n.bucket.stopped() && !admitted(peer) && !admitted(self) &&
      live.health().status() == AvailabilityStatus::STOPPED &&
      std::get<Refusal>(n.route(wait)).code == "STORAGE_UNAVAILABLE", "foreign cluster did not stop the catalog");
  observe();
  settle();
  check(store.reads[memberRegistrationKey("peer", 6)] == 1, "read again after cluster mismatch");
}

void stopOnMismatch(kj::WaitScope& wait) {
  for (bool duringPoll: {false, true}) {
    Node n(wait);
    kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
    auto driver = n.live.run(timer, 60000, 8);
    check(!driver.poll(wait), "failed to start driver");
    auto blocked = kj::newPromiseAndFulfiller<void>();
    if (duringPoll) {
      n.feed.headGate = &blocked.promise;
      timer.advanceTo(timer.now() + 60000 * kj::MILLISECONDS);
      check(!driver.poll(wait) && !n.feed.headGate, "did not begin a poll");
    }
    MembershipView view;
    view.backend = "objectStore";
    view.members["peer"] = {"peer", "host:1234", "5", 1, "active", 0, 0, 1, "instance"};
    n.store.data[memberRegistrationKey("peer", 5)] = encodeNodeRegistration(
        {"peer", "host:1234", "active", "instance", 5}, {"peer", newBucket(integration::FORMAT).clusterId, {}});
    n.live.observeMembers("node", view);
    n.live.drain().wait(wait);
    check(driver.poll(wait), "foreign cluster did not interrupt the running node");
    refusedBucket([&] { driver.wait(wait); });
    check(!duringPoll || !blocked.fulfiller->isWaiting(), "left a poll after cluster mismatch");
  }
}

void bindBeforeAdmission(kj::WaitScope& wait) {
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto advance = [&](unsigned ms) { timer.advanceTo(timer.now() + ms * kj::MILLISECONDS); };
  const auto marker = key(Marker::BUCKET);
  const auto system = key(TenantIdKey{"default", false});
  for (bool cancel: {false, true}) {
    Store objects;
    Stack stack(objects, wait);
    objects.reads.clear();
    refusedBucket([&] { NodeBinding invalid(objects, "bad/node", stack.directory); });
    NodeBinding node(objects, "node", stack.directory);
    refusedBucket([&] { node.member(); });
    refusedBucket([&] { node.bind(timer, 0, 100).wait(wait); });
    refusedBucket([&] { node.bind(timer, 10, 0).wait(wait); });
    check(objects.reads.empty(), "invalid timing reached the bucket");
    auto candidate = objects.data.extract(marker);
    auto missing = node.bind(timer, 10, 100);
    check(missing.poll(wait), "retried a missing marker");
    refusedBucket([&] { missing.wait(wait); });
    check(!objects.data.contains(marker) && stack.savedId().empty(), "initialized a missing bucket");
    objects.data.insert(std::move(candidate));

    // Suspend the independent verification, after reading the candidate.
    auto gate = kj::newPromiseAndFulfiller<void>();
    unsigned reads = 0;
    objects.beforeGet = [&](auto name) {
      if (name == marker && ++reads == 2) {
        objects.delay = marker;
        objects.gate = &gate.promise;
      }
    };
    {
      auto checking = node.bind(timer, 10, 100);
      check(!checking.poll(wait) && !objects.gate && stack.savedId().empty(), "early cluster binding");
      refusedBucket([&] { node.member(); });
      refusedBucket([&] { node.bind(timer, 10, 100).wait(wait); });
      if (!cancel) {
        objects.errors[marker] = {503, {}};
        gate.fulfiller->fulfill();
        check(!checking.poll(wait), "transport failure terminated startup");
        objects.errors.clear();
        objects.data[marker] = encodeBucket(newBucket(integration::FORMAT));
        advance(9);
        check(!checking.poll(wait) && reads == 2, "retried before the configured delay");
        advance(1);
        check(checking.poll(wait), "did not detect a changed marker on retry");
        refusedBucket([&] { checking.wait(wait); });
      }
    }
    objects.beforeGet = {};
    objects.data[marker] = encodeBucket(newBucket(integration::FORMAT));
    refusedBucket([&] { node.bind(timer, 10, 100).wait(wait); });
    refusedBucket([&] { node.member(); });
    check(stack.savedId().empty(), "replaced a candidate after an interruption");
  }

  {
    Store objects;
    Stack stack(objects, wait);
    NodeBinding node(objects, "node", stack.directory);
    auto gate = kj::newPromiseAndFulfiller<void>();
    objects.delay = marker;
    objects.gate = &gate.promise;
    auto stalled = node.bind(timer, 10, 100);
    check(!stalled.poll(wait) && !objects.gate, "missing initial read");
    advance(99);
    check(!stalled.poll(wait), "shortened startup timeout");
    advance(1);
    check(stalled.poll(wait), "hung binding exceeded startup timeout");
    refusedBucket([&] { stalled.wait(wait); });
    check(!gate.fulfiller->isWaiting() && stack.savedId().empty(), "startup timeout left a reader");
    objects.errors[marker] = {503, {}};
    auto retry = node.bind(timer, 10, 100);
    check(!retry.poll(wait), "failed to retry the initial read");
    objects.errors.clear();
    advance(10);
    check(retry.poll(wait), "initial read did not recover");
    retry.wait(wait);
    check(node.checked() == stack.proposal, "retry lost the cluster id");
  }

  for (bool replace: {true, false}) {
    Store objects;
    Stack stack(objects, wait);
    Feed cache;
    data::NamespaceRevocations revoked;
    objects.publish(active("default"));
    objects.publish(active("other"));
    NodeBinding node(objects, "node", stack.directory);
    auto open = [&] {
      return LiveCatalog<Store>::open(node, ManifestLimits{}.encodedBytes, defaultCatalogLimits(60000),
          "*", revoked, cache, stack.ledger, [](auto) {}, {1 << 20, [](auto, auto, auto) {}});
    };
    refusedBucket([&] { open().wait(wait); });
    objects.directories.clear();
    node.bind(timer, 10, 100).wait(wait);
    check(node.member() == stack.local && node.checked() == stack.proposal &&
        stack.savedId() == stack.proposal.clusterId && !objects.reads.contains(system) &&
        objects.directories == std::vector<std::string>{featuresPrefix()}, "incorrect membership binding");
    objects.directories.clear();
    if (replace) {
      objects.data[marker] = encodeBucket(newBucket(integration::FORMAT));
      refusedBucket([&] { open().wait(wait); });
      check(objects.directories.empty() && !objects.reads.contains(system), "read after cluster replacement");
    } else {
      auto live = open().wait(wait);
      check(live->deployment().resident("default") && !objects.reads.contains(key(TenantIdKey{"other", false})) &&
          objects.directories == std::vector<std::string>{featuresPrefix(), writerPrefix(GLOBAL_WRITER),
              manifestsPrefix("default"), manifestsPrefix("default")}, "bound catalog startup order");
      live->invalidBucket();
    }
    refusedBucket([&] { node.member(); });
    refusedBucket([&] { node.checked(); });
    check(stack.savedId() == stack.proposal.clusterId, "replaced the durable cluster binding");
  }
}

DesiredStateConfig deploymentConfig(const Stack& stack) {
  DesiredStateConfig config;
  config.backend = "objectStore";
  config.secretsKeyFile = (stack.directory / "key").string();
  std::ofstream output(config.secretsKeyFile);
  std::filesystem::permissions(config.secretsKeyFile,
      std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
  output << SecretsKey::generateJson();
  return config;
}

void startupProgress(kj::WaitScope& wait, bool stall) {
  Fixture f("default");
  Stack stack(f.store, wait);
  auto directory = package("default", f.contents);
  auto code = f.add("site", "one", directory);
  const std::string id(64, 'a'), host = "site.test";
  f.tenant.hostnames[host] = {"01", 1};
  f.store.data[key(HostnameKey{host, 1})] = encodeClaim({host, "default", "01", 1});
  f.tenant.databases["data"] = {{id, 1, "active", 1024}, {}};
  f.store.data[key(NamespaceKey{id, false})] = encodeRegistration(
      NamespaceRegistration{id, "default", NamespaceRegistration::DATABASE, 1024, 1});
  f.store.publish(f.tenant);
  Feed cache;
  data::NamespaceRevocations revoked;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  NodeBinding node(f.store, "node", stack.directory);
  node.bind(timer, 10, 100).wait(wait);
  auto config = deploymentConfig(stack);
  config.startupTimeoutMs = 15000;
  unsigned queued = 0;
  NodeDeployment<Store> deployment(node, config, timer, defaultCatalogLimits(60000), "*",
      revoked, cache, stack.ledger, [&](auto work) { queued += work.size(); },
      ConsoleQuotas{1 << 20, [](auto, auto, auto) {}});

  auto held = kj::newPromiseAndFulfiller<void>();
  f.store.delay = key(TenantIdKey{"default", false});
  f.store.gate = &held.promise;
  auto starting = deployment.start();
  auto advance = [&](unsigned ms) {
    timer.advanceTo(timer.now() + ms * kj::MILLISECONDS);
    check(!starting.poll(wait) && !queued, "startup ended or published before the last read");
  };
  advance(0);
  // Cross the original deadline during metadata and again during code.
  for (const auto& name: {key(TenantIdKey{"default", true}), key(HostnameKey{host, {}}),
           key(HostnameKey{host, 1}), key(NamespaceKey{id, false}), key(NamespaceKey{id, true}),
           key(NamespaceKey{id, false}), key(code.key), key(directory.key)}) {
    check(!f.store.gate, "startup skipped a read");
    advance(10000);
    held.fulfiller->fulfill();
    held = kj::newPromiseAndFulfiller<void>();
    f.store.delay = name;
    f.store.gate = &held.promise;
    advance(0);
  }
  check(!f.store.gate, "did not request the file");
  advance(14999);
  if (stall) {
    timer.advanceTo(timer.now() + kj::MILLISECONDS);
    check(starting.poll(wait), "progress reports extended a stalled read");
    try {
      starting.wait(wait);
      throw std::runtime_error("published an incomplete default tenant");
    } catch (const kj::Exception& error) {
      check(error.getType() == kj::Exception::Type::OVERLOADED &&
          error.getDescription().contains("default tenant") && error.getDescription().contains("objectsRead = 1"),
          "timeout did not identify the stalled default load");
    }
    check(!held.fulfiller->isWaiting() && !queued && !deployment.watchConnected(),
        "startup timeout left a reader or published a partial tenant");
  } else {
    held.fulfiller->fulfill();
    starting.wait(wait);
    check(queued && deployment.catalog().deployment().resident("default"), "slow default load was not installed");
    deployment.catalog().drain().wait(wait);
  }
}

void deploymentStartup(kj::WaitScope& wait) {
  struct Members final: Membership {
    MembershipView current;
    std::function<void()> changed;
    bool started = false;
    const MembershipView& view() const override { return current; }
    void onMembers(std::function<void()> callback) override {
      if (callback && started) callback();
      changed = std::move(callback);
    }
    kj::Promise<void> start() override { KJ_UNREACHABLE; }
    kj::Promise<void> run() override { KJ_UNREACHABLE; }
    kj::Promise<void> stop() override { KJ_UNREACHABLE; }
    kj::Promise<void> announceDraining() override { KJ_UNREACHABLE; }
  } members;

  Fixture f;
  auto& store = f.store;
  Stack stack(store, wait);
  Feed cache;
  data::NamespaceRevocations revoked;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto advance = [&](unsigned ms) { timer.advanceTo(timer.now() + ms * kj::MILLISECONDS); };
  NodeBinding node(store, "node", stack.directory);
  auto config = deploymentConfig(stack);
  config.pollIntervalMs = 100;
  config.startupTimeoutMs = 700;
  auto keyring = SecretsKey::load(config.secretsKeyFile);
  auto code = f.add("site", "one", package("a", f.contents), false, "main.js", {}, {"CONFIG"});
  auto pin = versionPin(readDefinition(code));
  auto pins = std::make_shared<VersionPins>(VersionPins{{pin.workerId, pin}});
  auto& worker = f.tenant.workers.at("site");
  worker.secrets["CONFIG"] = seal(keyring, {"a", "site", "CONFIG"}, "local-value", 1);
  worker.routes = {{"*", "/a"}};
  store.publish(f.tenant);
  store.publish(active("default"));
  unsigned queued = 0;
  auto create = [&] {
    return kj::heap<NodeDeployment<Store>>(node, config, timer, defaultCatalogLimits(60000), "*",
        revoked, cache, stack.ledger, [&](auto work) { queued += work.size(); }, ConsoleQuotas{1 << 20, [](auto, auto, auto) {}});
  };
  refusedBucket([&] { create(); });
  node.bind(timer, 10, 100).wait(wait);
  config.backend = "file";
  refusedBucket([&] { create(); });
  config.backend = "objectStore";
  for (auto* setting: {&config.retryMs, &config.pollIntervalMs, &config.startupTimeoutMs}) {
    auto previous = std::exchange(*setting, 0u);
    refusedBucket([&] { create(); });
    *setting = previous;
  }
  {
    auto deployment = create();
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.delay = key(TenantIdKey{"default", false});
    store.gate = &gate.promise;
    auto starting = deployment->start();
    check(!starting.poll(wait) && !store.gate, "did not await default");
    refusedBucket([&] { deployment->catalog(); });
    advance(699);
    check(!starting.poll(wait), "stopped before the configured timeout");
    advance(1);
    check(starting.poll(wait), "hung past the startup deadline");
    refusedBucket([&] { starting.wait(wait); });
    gate.fulfiller->fulfill();
    auto reads = store.reads;
    refusedBucket([&] { deployment->start().wait(wait); });
    check(reads == store.reads && !deployment->watchConnected() && !queued, "retried or published a timed out catalog");
  }

  {
    MembershipConfig local;
    local.backend = "file";
    UsageDriver driver(local, {200, 1, 100}, {}, timer, [] { return uint64_t(0); });
    NodeDeployment<Store> instance(node, config, timer, defaultCatalogLimits(60000), "*",
        revoked, cache, driver, [](auto) {}, ConsoleQuotas{1 << 20, [](auto, auto, auto) {}});
    instance.start().wait(wait);
    auto& live = instance.catalog();
    check(live.deployment().resident("default"), "local accounting blocked the eager load");
    driver.stop();
    check(std::get<LookupError>(live.tenants().byId("a").wait(wait)) == LookupError::STORAGE_UNAVAILABLE &&
        !store.reads.contains(key(TenantIdKey{"a", false})), "loaded through a stopped driver");
    live.drain().wait(wait);
  }
  auto deployment = create();
  DesiredState& base = *deployment;
  kj::HttpHeaderTable table;
  AssetStats stats;
  refusedBucket([&] { deployment->ingress({7, 128}, stats, table); });
  base.start().wait(wait);
  auto& live = deployment->catalog();
  check(base.watchConnected() && queued == 1 && !store.reads.contains(key(TenantIdKey{"a", false})) &&
      live.deployment().resident("default") && !live.deployment().resident("a"), "wrong catalog startup");
  auto ingress = deployment->ingress({7, 128}, stats, table);
  auto other = f.tenant;
  other.workers.at("site").secrets["CONFIG"] = seal(keyring, {"b", "site", "CONFIG"}, "foreign-value", 1);
  check(std::holds_alternative<Refusal>(ingress.trial(pin, other).wait(wait)) &&
      std::holds_alternative<ReceivedWorker>(ingress.trial(pin, f.tenant).wait(wait)) &&
      ingress.currentSecrets().current().empty(), "trial accepted a foreign secret or published a private opening");
  struct UnexpectedResponse final: kj::HttpService::Response {
    kj::Own<kj::AsyncOutputStream> send(unsigned, kj::StringPtr, const kj::HttpHeaders&,
        kj::Maybe<uint64_t>) override { KJ_FAIL_REQUIRE("expected Worker dispatch"); }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_UNREACHABLE; }
  } response;
  kj::HttpHeaders headers(table);
  headers.setPtr(kj::HttpHeaderId::HOST, "site.test");
  {
    auto accepted = ingress.accept(kj::HttpMethod::GET, "/a", headers, response, monotonicTimeMs() + 5000).wait(wait);
    check(accepted && accepted->takeSource()->bound().secrets.at("CONFIG") == "local-value",
        "HTTP dispatch did not use the admitted tenant");
  }
  auto received = ingress.receive(pin.workerId, pins).wait(wait);
  check(std::holds_alternative<ReceivedWorker>(received) &&
      std::get<ReceivedWorker>(received).source->bound().secrets.at("CONFIG") == "local-value" &&
      queued == 2 && ingress.currentSecrets().current().at("a").contains("local-value"),
      "node did not open the scoped secret");
  check(base.json().find("local-value") == std::string::npos && base.state().workers().empty() &&
      base.ingressRoutingReader().get() == nullptr && !base.startupRootFormat(), "constructed a global deployment");
  std::string reason;
  auto reads = store.reads;
  auto directories = store.directories;
  auto version = readDefinition(code);
  check(!base.find(pin, reason) && !reason.empty() && !base.byHash(pin.definitionHash) &&
      !base.resolve(pin, 123, reason).wait(wait) && !base.ensureCode(version, 123).wait(wait).empty() &&
      !base.readAssetIndex(pin.contentHash, 123).wait(wait).reason.empty() &&
      !base.readAssetBytes(pin.contentHash, 123).wait(wait).reason.empty(), "unscoped Worker read");
  refusedBucket([&] { base.exact("a/site@one"); });
  refusedBucket([&] { base.source(version).wait(wait); });
  refusedBucket([&] { base.refresh().wait(wait); });
  refusedBucket([&] { base.reload(); });
  refusedBucket([&] { base.onApplied([] {}); });
  check(reads == store.reads && directories == store.directories, "legacy read reached the object store");

  auto& view = members.current;
  NodeRegistration self{"node", "local", 3};
  auto registration = memberRegistrationKey("node", 3);
  store.data[registration] = encodeNodeRegistration({"node", "host:1234", "active", "local", 3}, stack.local);
  view.instance = "local";
  view.epoch = "3";
  view.members["node"] = Member{"node", "host:1234", "3", 1};
  view.members["node"].instance = "local";
  unsigned published = 0;
  auto subscribe = [&] {
    return deployment->follow(members, [&](const MembershipView& next) {
      ++published;
      check(&next == &view && (!view.selfExpired || !live.admittedNode(self)), "late membership fence");
    });
  };
  view.backend = "objectStore";
  refusedBucket([&] { subscribe(); });
  check(!members.changed, "listener activated before membership startup");
  members.started = true;
  view.backend = "file";
  refusedBucket([&] { subscribe(); });
  view.backend = "objectStore";
  view.identityTaken = true;
  refusedBucket([&] { subscribe(); });
  view.identityTaken = false;
  view.stopping = true;
  refusedBucket([&] { subscribe(); });
  view.stopping = false;
  refusedBucket([&] { auto subscription = deployment->follow(members, {}); });
  {
    auto subscription = subscribe();
    refusedBucket([&] { subscribe(); });
    live.drain().wait(wait);
    check(published == 1 && live.admittedNode(self) == stack.local, "missing initial membership");
    view.selfExpired = true;
    members.changed();
    check(!live.admittedNode(self) && published == 2, "missed withdrawal");
    view.selfExpired = false;
    members.changed();
    live.drain().wait(wait);
    check(live.admittedNode(self) == stack.local && published == 3, "missed return");
  }
  check(!members.changed && !live.admittedNode(self), "subscription retained a grant");
  refusedBucket([&] {
    auto subscription = deployment->follow(members, [](auto&) { KJ_FAIL_REQUIRE("log unavailable"); });
  });
  live.drain().wait(wait);
  check(!members.changed && !live.admittedNode(self), "failed initial handoff retained a grant");
  auto late = kj::newPromiseAndFulfiller<void>();
  store.delay = registration;
  store.gate = &late.promise;
  {
    auto subscription = subscribe();
    check(!live.drain().poll(wait) && !store.gate, "reused a released registration");
  }
  late.fulfiller->fulfill();
  live.drain().wait(wait);
  check(!members.changed && !live.admittedNode(self), "late registration restored a grant");
  {
    auto driver = base.run();
    const auto markers = store.reads[key(Marker::BUCKET)];
    auto polls = [&] { return store.reads[key(ChangeKey{GLOBAL_WRITER, 1})]; };
    const auto before = polls();
    advance(99);
    check(!driver.poll(wait) && polls() == before, "polled too soon");
    advance(1);
    check(!driver.poll(wait) && polls() > before && base.watchConnected() &&
        store.reads[key(Marker::BUCKET)] == markers, "missed catalog poll");
  }
  live.drain().wait(wait);
  check(!base.watchConnected() && !ingress.memberDeployment(0) &&
      std::holds_alternative<Refusal>(ingress.receive(pin.workerId, pins).wait(wait)) &&
      std::get<ReceivedWorker>(received).source->bound().secrets.at("CONFIG") == "local-value",
      "drain lost a pin or kept admitting work");
}

// No member sample is required for ordinary or failed tenant refreshes.
void shortLivedWriter(kj::WaitScope& wait) {
  Store store;
  Stack stack(store, wait);
  Feed cache;
  data::NamespaceRevocations revoked;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  NodeBinding node(store, "node", stack.directory);
  store.date = 100000;
  store.publish(active("default"));
  auto a = active("a");
  const auto ns = sha256Hex("retry-db");
  a.databases["db"] = {{ns, 1, "active", 1024}, {}};
  store.data[key(NamespaceKey{ns, false})] =
      encodeRegistration(NamespaceRegistration{ns, "a", NamespaceRegistration::DATABASE, 1024, 1});
  store.publish(a);
  node.bind(timer, 10, 100).wait(wait);
  auto live = LiveCatalog<Store>::open(node, ManifestLimits{}.encodedBytes, defaultCatalogLimits(60000),
      "*", revoked, cache, stack.ledger, [](auto) {}, {1 << 20, [](auto, auto, auto) {}}, timer).wait(wait);
  auto revision = [&] {
    return std::get<Tenant>(live->tenants().byId("a").wait(wait))->manifest.revision;
  };
  check(revision() == 1, "first revision not visible");
  double now = 1000;
  auto rounds = std::make_shared<ControlRounds>([&] { return now; });
  live->noteRounds(rounds);
  auto driver = live->run(timer, 5000, 1000);
  auto listed = [&] {
    check(!driver.poll(wait), "change driver stopped");
  };
  listed();
  store.reads.clear();
  a.revision = a.computation.front() = 2;
  store.publish(a);
  auto change = key(ChangeKey{GLOBAL_WRITER, 1});
  store.data[change] = encodeChange({{{"a", 2}}, {}, {}});
  // The short-lived B writer never appears in a registration sample.
  for (unsigned i = 0; i < 3; ++i) {
    store.date += 5000;
    now += 5000;
    timer.advanceTo(timer.now() + 5 * kj::SECONDS);
    listed();
  }
  live->drain().wait(wait);
  check(store.reads[change] == 1 && revision() == 2 && !store.reads[key(TenantIdKey{"default", false})],
      "unchanged member counts hid a new writer or caused an unrelated refresh");

  // The notice can be consumed before its asynchronous refresh fails.
  // Recover that tenant without another publication or a full scan.
  a.revision = a.computation.front() = 3;
  store.publish(a);
  auto second = key(ChangeKey{GLOBAL_WRITER, 2});
  const auto probes = store.reads[second];
  store.data[second] = encodeChange({{{"a", 3}}, {}, {}});
  auto registration = key(TenantIdKey{"a", false});
  store.errors[registration] = {503, ""};
  auto advance = [&](unsigned seconds) {
    store.date += seconds * 1000;
    now += seconds * 1000;
    timer.advanceTo(timer.now() + seconds * kj::SECONDS);
    listed();
    live->drain().wait(wait);
  };
  advance(15);
  check(revision() == 2 && live->health().failedRefreshes().contains("a"), "missing refresh failure");
  store.errors.erase(registration);
  advance(60);
  check(revision() == 3 && live->health().failedRefreshes().empty() &&
      live->deployment().trialReady("a", 3) && store.reads[second] == probes + 1 &&
      !store.reads[key(TenantIdKey{"default", false})], "failed refresh required another notice or a full scan");

  // A namespace deletion withdraws a resident immediately, even if the
  // replacement read fails. Retry only that tenant in this case too.
  a.revision = a.computation.front() = 4;
  a.databases.clear();
  store.publish(a);
  store.data[key(ChangeKey{GLOBAL_WRITER, 3})] = encodeChange({{{"a", 4}}, {ns}, {}});
  store.errors[registration] = {503, ""};
  advance(15);
  check(std::get<LookupError>(live->tenants().byId("a").wait(wait)) == LookupError::STORAGE_UNAVAILABLE,
      "failed read did not withdraw an obsolete binding");
  store.errors.erase(registration);
  advance(60);
  check(revision() == 4 && live->health().failedRefreshes().empty() && !store.reads[key(TenantIdKey{"default", false})],
      "recovering a withdrawn tenant refreshed healthy residents");
}

void suspendedDiskRead(kj::WaitScope& wait) {
  Store store;
  Stack stack(store, wait);
  ManifestRecovery disk(stack.directory / "cache", stack.proposal.clusterId, 1 << 20);
  disk.checkpoint().wait(wait);
  auto manifest = active("a");
  auto ticket = disk.ticket();
  disk.store(ticket, manifest, encodeManifest(manifest, {})).wait(wait);
  check(disk.read("a", 1 << 20).wait(wait).has_value(), "did not prime a disk read");
  auto pending = disk.read("a", 1 << 20);
  disk.suspend();
  check(!disk.ticket() && !disk.read("a", 1 << 20).wait(wait), "read began without coverage");
  disk.reset({{GLOBAL_WRITER, 4}}, 10000).wait(wait);
  disk.resume();
  check(!pending.wait(wait), "a suspended disk read survived recovery");
  disk.store(ticket, manifest, encodeManifest(manifest, {})).wait(wait);
  check(!disk.read("a", 1 << 20).wait(wait), "a pre-gap fill restored an old row");
}

enum class RecoveryCase { REPLAY, BLOCKED, RETRY, UNDATED, RESTART, DELETION, BASELINE, MIXED, SLEEP };

void recoverChanges(kj::WaitScope& wait, RecoveryCase test = RecoveryCase::REPLAY) {
  Store store;
  Stack stack(store, wait);
  Feed cache;
  data::NamespaceRevocations revoked;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  NodeBinding node(store, "node", stack.directory);
  store.date = 100000;
  node.bind(timer, 10, 100).wait(wait);
  constexpr uint64_t minute = 60 * 1000;
  const bool timing = test == RecoveryCase::BASELINE || test == RecoveryCase::MIXED || test == RecoveryCase::SLEEP;
  auto open = [&] {
    return LiveCatalog<Store>::open(node, ManifestLimits{}.encodedBytes, defaultCatalogLimits(60000),
        "*", revoked, cache, stack.ledger, [](auto) {}, {1 << 20, [](auto, auto, auto) {}},
        timer, nullptr, nullptr, {stack.directory / "cache", 512ull << 20,
            timing ? 30 * minute : CHANGE_RETENTION_MS / 2}).wait(wait);
  };
  auto tick = [&] {
    store.date += 15000;
    timer.advanceTo(timer.now() + 15 * kj::SECONDS);
  };
  auto publish = [&](const std::string& id, unsigned revision) {
    auto m = active(id);
    m.revision = m.computation.front() = revision;
    store.publish(m);
  };
  auto revision = [&](auto& live, std::string id) {
    return std::get<Tenant>(live->tenants().byId(std::move(id)).wait(wait))->manifest.revision;
  };
  for (auto id: {"default", "a", "b", "c"}) publish(id, 1);
  const auto reg = key(TenantIdKey{"b", false});
  const auto writer = std::string(GLOBAL_WRITER);
  auto notice = [&](unsigned sequence, unsigned revision) {
    store.data[key(ChangeKey{writer, sequence})] = encodeChange({{{"a", revision}}, {}, {}});
  };
  auto at = [&](uint64_t number) { return key(ChangeKey{writer, number}); };
  notice(1, 1);
  if (timing) {
    auto advance = [&](unsigned minutes) {
      store.date += minutes * minute;
      timer.advanceTo(timer.now() + minutes * kj::MINUTES);
    };
    auto poll = [&](auto& live) {
      live->poll(16, true, false).wait(wait);
      live->drain().wait(wait);
    };
    if (test == RecoveryCase::BASELINE) {
      // A valid but slow baseline must keep its first observation on disk.
      notice(2, 1);
      const auto start = store.date;
      unsigned delay = 12;
      store.changePage = [&](std::string token) {
        ObjectListingPage page;
        if (token.empty()) {
          page.objects.push_back({at(1)});
          page.nextToken = "second";
        } else {
          check(token == "second", "unexpected page");
          page.objects.push_back({at(2)});
          if (delay == 45) {
            // Commit after this page was sampled, before it comes back.
            publish("c", 2);
            store.data[at(3)] = encodeChange({{{"c", 2}}, {}, {}});
            notice(4, 1);
          } else if (!delay) {
            page.objects.push_back({at(3)});
            page.objects.push_back({at(4)});
          }
          advance(std::exchange(delay, 0));
        }
        page.dateUnixMs = store.date;
        return page;
      };
      {
        auto live = open();
        check(revision(live, "c") == 1, "initial c");
      }
      {
        ManifestCache disk(stack.directory / "cache", stack.proposal.clusterId);
        auto cp = disk.checkpoint().wait(wait);
        check(cp.cursor == Cursor{{writer, 2}} && cp.dateUnixMs == start, "dated baseline by its final page");
      }
      auto live = open();
      check(revision(live, "c") == 1, "warm c");
      advance(35);
      delay = 45;
      poll(live);
      check(!delay, "long baseline did not run");
      store.changePage = {};
      advance(22);
      notice(5, 1);
      for (unsigned i = 1; i <= 4; ++i) store.data.erase(at(i));
      poll(live);
      check(revision(live, "c") == 2 && store.reads[at(5)] && live->watchConnected(),
          "slow baseline granted a new window to a pruned cursor");
      return;
    }
    auto live = open();
    live->noteRounds(std::make_shared<ControlRounds>([&] { return double(store.date); }));
    check(revision(live, "b") == 1, "initial b");
    store.reads.clear();
    store.directories.clear();
    store.errors[at(2)] = {404, "<Error><Code>NoSuchKey</Code></Error>", 0};
    if (test == RecoveryCase::MIXED) {
      advance(16);
      poll(live);
      store.errors.clear();
      notice(2, 1);
      tick();
      poll(live);
      check(!store.reads[reg] && store.directories.empty() && store.reads[at(3)] == 1,
          "debited the same interval for an undated miss and the next Date");
    } else {
      // The node lease counts host suspend even if the event timer stops.
      publish("b", 2);
      store.data.erase(at(1));
      notice(3, 1);
      store.date += 70 * minute;
      tick();
      poll(live);
      poll(live);
      check(revision(live, "b") == 2 && store.reads[at(4)] && live->watchConnected(),
          "undated miss after suspend certified a pruned cursor");
    }
    return;
  }
  {
    auto live = open();
    check(revision(live, "a") == 1 && revision(live, "b") == 1 && revision(live, "c") == 1, "first fills");
    store.reads.clear();
    store.directories.clear();
    for (unsigned i = 1; i <= 4; ++i) {
      tick();
      live->poll(16, true, false).wait(wait);
    }
    check(store.reads.size() == 1 && store.reads[at(2)] == 4 && store.directories.empty(),
        "idle poll did more than one exact GET");
    // A committed revision without a notice is an uncertain publication.
    publish("a", 2);
    tick();
    live->poll(16, true, false).wait(wait);
    check(revision(live, "a") == 1 && !store.reads[reg], "scanned despite an absent next notice");
    notice(2, 2);
    notice(3, 2);
    tick();
    live->poll(1, true, false).wait(wait);
    live->drain().wait(wait);
    check(revision(live, "a") == 2 && store.reads[at(3)] == 1 && store.reads[at(4)] == 1 &&
        !store.reads[reg], "a full batch deferred the next entry");
  }
  const auto prefix = writerPrefix(GLOBAL_WRITER);
  auto tenantKey = [](const char* id) { return key(TenantIdKey{id, false}); };
  if (test != RecoveryCase::REPLAY) {
    auto live = open();
    check(revision(live, "b") == 1, "missing warm resident");
    store.reads.clear();
    store.directories.clear();
    if (test == RecoveryCase::DELETION) {
      // A resumed deletion announced the deleting revision. The
      // permanent marks can already be present by the time we poll.
      for (auto id: {"b", "c"}) {
        store.data[key(TenantIdKey{id, true})] = encodeDeletion(TenantDeletion{id, store.date});
        store.data.erase(key(ManifestKey{id, 1}));
      }
      store.data[at(4)] = encodeChange({{{"b", 2}}, {}, {}});
      store.data[at(5)] = encodeChange({{{"c", 2}}, {}, {}});
      live->poll(16, true, false).wait(wait);
      live->drain().wait(wait);
      check(!live->consumers().current("b") && !store.reads[tenantKey("c")],
          "failed to retire resident or preloaded disk-only deletion");
      for (auto id: {"b", "c"}) {
        auto result = live->tenants().byId(id).wait(wait);
        check(std::holds_alternative<LookupError>(result) && std::get<LookupError>(result) == LookupError::NOT_FOUND,
            "deletion notice left a manifest usable");
      }
      return;
    }
    if (test == RecoveryCase::UNDATED || test == RecoveryCase::RESTART) {
      store.errors[at(4)] = {404, "<Error><Code>NoSuchKey</Code></Error>", 0};
      for (int i = 0; i < 4; ++i) {
        tick();
        live->poll(16, true, false).wait(wait);
        live->drain().wait(wait);
      }
      check(store.reads[at(4)] == 4 && store.directories.empty() && !store.reads[reg],
          "undated misses listed the log or refreshed a healthy tenant");
      if (test == RecoveryCase::RESTART) {
        live = nullptr;
        {
          ManifestCache disk(stack.directory / "cache", stack.proposal.clusterId);
          auto cp = disk.checkpoint().wait(wait);
          check(cp.cursor == Cursor{{writer, 3}} && cp.dateUnixMs && cp.dateUnixMs < store.date,
              "undated tail renewed the checkpoint");
        }
        // An undated first response cannot establish how long we were
        // down. Starting from the old row would miss this revision.
        publish("c", 2);
        store.date += CHANGE_RETENTION_MS;
        live = open();
        check(revision(live, "c") == 2 && store.reads[tenantKey("c")],
            "undated restart trusted an expired checkpoint");
        return;
      }
      // The local monotonic budget still runs out. A dated rebase
      // establishes a new boundary without invalidating on every tick.
      publish("b", 2);
      store.date += CHANGE_RETENTION_MS / 2;
      timer.advanceTo(timer.now() + (CHANGE_RETENTION_MS / 2) * kj::MILLISECONDS);
      live->poll(16, true, false).wait(wait);
      live->drain().wait(wait);
      check(revision(live, "b") == 2 && std::ranges::count(store.directories, prefix) == 1,
          "undated misses extended the recovery window");
      return;
    }
    // The skipped notice for c expired. Its old row is only on disk.
    publish("c", 2);
    store.date += CHANGE_RETENTION_MS / 2;
    notice(5, 3);
    auto gate = kj::newPromiseAndFulfiller<void>();
    if (test == RecoveryCase::BLOCKED) {
      store.delay = prefix;
      store.gate = &gate.promise;
      auto poll = live->poll(16, true, false);
      check(!poll.poll(wait) && !store.gate, "baseline search did not block");
      check(revision(live, "c") == 2 && store.reads[tenantKey("c")],
          "expired disk row escaped while the baseline was blocked");
      gate.fulfiller->fulfill();
      poll.wait(wait);
      live->drain().wait(wait);
      return;
    }
    store.delay = reg;
    store.gate = &gate.promise;
    store.errors[prefix] = {503, "unavailable", store.date};
    refusedBucket([&] { live->poll(16, true, false).wait(wait); });
    auto drain = live->drain();
    check(!drain.poll(wait) && !store.gate, "no resident check after expiry");
    tick();
    refusedBucket([&] { live->poll(16, true, false).wait(wait); });
    check(!drain.poll(wait) && gate.fulfiller->isWaiting() && store.reads[reg] == 1 &&
        store.reads[tenantKey("default")] == 1 && !live->watchConnected(),
        "failed baseline retry cancelled or repeated a healthy read");
    gate.fulfiller->fulfill();
    drain.wait(wait);
    check(revision(live, "c") == 2, "retry re-enabled an unverified row");
    live = nullptr;
    ManifestCache disk(stack.directory / "cache", stack.proposal.clusterId);
    check(!disk.checkpoint().wait(wait).dateUnixMs, "failed rebase certified a checkpoint");
    return;
  }
  // A backlog larger than the old 4,096-entry cutoff must not discard b.
  store.reads.clear();
  store.directories.clear();
  publish("a", 3);
  for (unsigned i = 4; i <= 50003; ++i) notice(i, 3);
  tick();
  {
    auto live = open();
    check(store.reads[at(3)] == 0 && store.reads[at(4)] == 1 && store.reads[at(50003)] == 1 &&
        store.reads[at(50004)] == 1 && !store.reads[reg] && !store.reads[key(TenantIdKey{"a", false})] &&
        std::ranges::count(store.directories, writerPrefix(GLOBAL_WRITER)) == 0, "warm restart listed or preloaded tenants");
    check(revision(live, "b") == 1 && !store.reads[reg] && revision(live, "a") == 3,
        "large replay lost a healthy row or kept a stale one");
    store.errors[at(50004)] = {503, "unavailable", store.date};
    tick();
    refusedBucket([&] { live->poll(16, true, false).wait(wait); });
    check(!live->watchConnected(), "503 was treated as the end of the log");
    store.errors.clear();
  }
  {
    ManifestCache disk(stack.directory / "cache", stack.proposal.clusterId);
    auto cp = disk.checkpoint().wait(wait);
    check(cp.cursor == Cursor{{writer, 50003}} && cp.dateUnixMs < store.date,
        "failed GET moved the disk checkpoint");
  }
  for (unsigned i = 1; i < 50003; ++i) store.data.erase(at(i));
  // A pruned prefix can also look like a 404. Outside the recovery
  // window discard rows and establish the new tail without scanning tenants.
  store.date += CHANGE_RETENTION_MS / 2;
  publish("b", 2);
  store.data.erase(at(50003));
  notice(50005, 3);
  store.reads.clear();
  {
    auto live = open();
    check(!store.reads[reg] && revision(live, "b") == 2 && store.reads[reg],
        "expired checkpoint preloaded tenants or trusted an old row");
    tick();
    live->poll(8, true, false).wait(wait);
    check(store.reads[at(50006)] == 1, "expired checkpoint did not rebase");
    publish("b", 3);
    store.date += CHANGE_RETENTION_MS / 2;
    live->poll(8, true, false).wait(wait);
    live->drain().wait(wait);
    check(revision(live, "b") == 3, "a suspended reader missed a pruned entry");
    publish("b", 4);
    store.date -= 5000;
    live->poll(8, true, false).wait(wait);
    live->drain().wait(wait);
    check(revision(live, "b") == 4, "clock reversal reused stale state");
    // Prime a disk-only row for the next restart.
    tick();
    live->poll(8, true, false).wait(wait);
    check(revision(live, "c") == 1, "could not prime the rebase test");
  }
  {
    auto live = open();
    publish("c", 2);
    store.date += CHANGE_RETENTION_MS / 2;
    store.errors[writerPrefix(GLOBAL_WRITER)] = {503, "unavailable", store.date};
    refusedBucket([&] { live->poll(8, true, false).wait(wait); });
    live->drain().wait(wait);
    check(!live->watchConnected() && revision(live, "c") == 2,
        "failed baseline left a disk hit on an expired row");
    store.errors.clear();
    live->poll(8, true, false).wait(wait);
    live->drain().wait(wait);
    check(live->watchConnected(), "baseline did not recover");
  }
}

void openCatalog(kj::WaitScope& wait) {
  Fixture f;
  auto& store = f.store;
  Stack stack(store, wait);
  Feed cache;
  data::NamespaceRevocations revoked;
  std::vector<std::string> published, quotas;
  auto open = [&](uint64_t budget = ManifestLimits{}.encodedBytes) {
    return LiveCatalog<Store>::open(store, stack.proposal, stack.local, stack.directory,
        budget, defaultCatalogLimits(60000), "entry.test", revoked, cache,
        stack.ledger, [&](auto work) {
      for (auto& item: work) published.push_back(item->revision->view()->manifest.tenantId);
    }, {1 << 20, [&](auto id, auto, auto) { quotas.push_back(id); }});
  };
  store.publish(active("default"));
  auto directory = package("a", f.contents);
  f.add("site", "one", directory);
  f.tenant.workers.at("site").routes = {{"*", "/a"}};
  store.publish(f.tenant);
  const auto prior = key(ChangeKey{GLOBAL_WRITER, 7});
  store.data[prior] = encodeChange({{{"a", 1}}, {}, {}});
  const auto system = key(TenantIdKey{"default", false});
  const auto ordinary = key(TenantIdKey{"a", false});

  store.data[key(Marker::BUCKET)] = encodeBucket(newBucket(integration::FORMAT));
  refusedBucket([&] { open().wait(wait); });
  check(stack.savedId().empty(), "adopted an unexpected cluster id");
  store.data[key(Marker::BUCKET)] = encodeBucket(stack.proposal);
  store.data[key(Marker::LEGACY_ROOT)] = "legacy";
  store.directories.clear();
  refusedBucket([&] { open().wait(wait); });
  check(std::ranges::find(store.directories, writerPrefix(GLOBAL_WRITER)) == store.directories.end() &&
      !store.reads.contains(system) && published.empty(), "discovery before the marker check");
  store.data.erase(key(Marker::LEGACY_ROOT));

  unsigned pages = 0;
  store.changePage = [&](std::string token) {
    check(++pages <= 3, "discovery did not stop at the first repeat");
    ObjectListingPage page;
    page.nextToken = token == "A" ? "B" : "A";
    if (pages == 3) page.objects.push_back({prior});
    return page;
  };
  refusedBucket([&] { open().wait(wait); });
  check(pages == 3 && !store.reads.contains(system) && published.empty(), "booted with partial heads");
  store.changePage = {};
  refusedBucket([&] { open(1).wait(wait); });
  check(published.empty(), "published default beyond the supplied read budget");

  // A claim made after the baseline, during the default load, must still arrive.
  const auto claim = key(ChangeKey{GLOBAL_WRITER, 8});
  store.beforeGet = [&](const std::string& name) {
    if (name == system) store.data[claim] = encodeChange({{}, {}, {"new.test"}});
  };
  store.directories.clear();
  auto live = open().wait(wait);
  store.beforeGet = {};
  auto through = [&] { return deploymentSummary(live->deployment(), 8, 0, {1, "digest"}).value().through; };
  check(stack.savedId() == stack.proposal.clusterId && quotas == published && published == std::vector<std::string>{"default"} &&
      !store.reads.contains(ordinary) && through() == Cursor{{GLOBAL_WRITER, 7}} &&
      store.directories == std::vector<std::string>{featuresPrefix(), writerPrefix(GLOBAL_WRITER),
          manifestsPrefix("default"), manifestsPrefix("default")}, "wrong catalog startup order or cursor");
  Gateway gateway(*live);
  auto first = gateway.fetch(kj::HttpMethod::GET, "/a", "entry.test").wait(wait);
  check(first.status == 204 && gateway.worker && gateway.worker->selection.version->versionId == "one" &&
      store.reads[ordinary] == 1 && !store.reads.contains(key(HostnameKey{"entry.test", {}})),
      "first request did not select the cold tenant through the default host");
  auto held = std::move(*gateway.worker);

  f.tenant.revision = 2;
  f.tenant.computation.front() = 2;
  f.add("site", "two", directory);
  store.publish(f.tenant);
  const auto next = key(ChangeKey{GLOBAL_WRITER, 9});
  store.data[next] = encodeChange({{{"a", 2}}, {}, {}});
  cache.stalled = true;
  refusedBucket([&] { live->poll(8, true, false).wait(wait); });
  live->drain().wait(wait);
  check(!store.reads.contains(prior) && store.reads[next] == 1 && store.reads[claim] == 1 &&
      through() == Cursor{{GLOBAL_WRITER, 7}},
      "replayed history, lost a deployment or confirmed a stalled writer");
  cache.stalled = false;
  live->poll(8, true, false).wait(wait);
  live->drain().wait(wait);
  check(through() == Cursor{{GLOBAL_WRITER, 9}} && store.reads[claim] == 2 && live->deployment().trialReady("a", 2),
      "lost a stalled claim or the following revision");
  auto second = gateway.fetch(kj::HttpMethod::GET, "/a", "entry.test").wait(wait);
  check(second.status == 204 && gateway.worker && gateway.worker->selection.version->versionId == "two" &&
      held.selection.version->versionId == "one", "change did not preserve separate request versions");
}

void outageStatus(kj::WaitScope& wait) {
  Node n(wait);
  Revision trial;
  for (std::string id: {"warm", "cold"}) {
    Fixture f(id);
    auto dir = package(id, f.contents);
    f.add("caller", "v1", dir);
    f.tenant.workers.at("caller").routes = {{"*", "/" + id + "/caller"}};
    if (id == "warm") f.add("guard", "guard-v1", dir);
    f.tenant.outbound = TenantOutbound{"warm/guard"};
    n.store.data.merge(f.store.data);
    n.store.publish(f.tenant);
    if (id == "cold") {
      // A private trial may have all the bytes without publishing a resident.
      auto view = std::make_shared<LoadedTenant>();
      view->manifest = f.tenant;
      view->content = std::make_shared<const std::vector<CodeObject>>(n.source.content(f.tenant).wait(wait));
      trial = n.live.consumers().retain(view);
    }
  }
  Gateway gateway(n);
  auto request = [&](kj::StringPtr path) {
    return gateway.fetch(kj::HttpMethod::GET, path, "localhost");
  };
  auto admitted = [&](kj::StringPtr path, const std::string& worker) {
    auto calls = gateway.calls;
    check(request(path).wait(wait).status == 204 && gateway.calls == calls + 1, "policy request was refused");
    auto& result = gateway.worker.value();
    check(result.selection.workerId == worker && result.selection.version->versionId == "v1" &&
        result.execution.outbound &&
        result.execution.outbound->definition("warm/guard").versionId == "guard-v1",
        "lost caller or policy across outage");
    gateway.worker.reset();
  };
  n.expectStatus({"default"});
  admitted("/warm/caller", "warm/caller");
  n.expectStatus({"default", "warm"});

  n.feed.outage = true;
  refusedBucket([&] { n.live.poll(8, false, false).wait(wait); });
  const auto cold = key(TenantIdKey{"cold", false});
  n.store.errors[cold] = {503, {}};
  n.source.now = 3000;  // Past both the hostname miss TTL and the miss window.
  auto reads = n.store.reads;
  auto listings = n.store.directories;
  auto hold = kj::newPromiseAndFulfiller<void>();
  n.store.delay = cold;
  n.store.gate = &hold.promise;
  auto pending = request("/cold/caller");
  check(!pending.poll(wait) && !n.store.gate, "cold lookup did not wait for storage");
  n.expectStatus({"default", "warm"});
  admitted("/warm/caller", "warm/caller");
  hold.fulfiller->fulfill();
  auto reply = pending.wait(wait);
  check(reply.status == 503 && reply.bytes.contains("\"code\":\"STORAGE_UNAVAILABLE\"") &&
      reply.bytes.contains("\"dispatched\":false") && reply.bytes.contains("\"retryable\":true") &&
      reply.delay.empty() && !gateway.worker, "wrong cold outage response");
  ++reads[cold];
  admitted("/warm/caller", "warm/caller");
  check(n.store.reads == reads && n.store.directories == listings, "warm path needed storage or a hostname claim");
  n.expectStatus({"default", "warm"});

  n.store.errors.clear();
  n.feed.outage = false;
  n.live.poll(8, false, false).wait(wait);
  n.expectStatus({"default", "warm"});
  admitted("/cold/caller", "cold/caller");
  auto current = n.live.consumers().current("cold");
  check(current && current->revision != trial, "trial became a resident");
  n.expectStatus({"cold", "default", "warm"});
}

// The release gateway has its own producer inventory. Compare the 0.7
// table directly with replies from the catalog's HTTP admission path.
void catalogErrors(kj::WaitScope& wait, const char* guide) {
  std::set<std::string> replies;
  auto record = [&](Node& node, kj::StringPtr path) {
    Gateway http(node);
    auto reply = http.send(wait, path);
    check(!http.calls && reply.type == "application/json", "expected a pre-dispatch JSON refusal");
    capnp::MallocMessageBuilder message;
    auto body = message.initRoot<json::Json>();
    capnp::JsonCodec codec;
    codec.decodeRaw(kj::arrayPtr(reply.bytes.data(), reply.bytes.size()), body);
    auto code = json::text(body, "code");
    check(json::field(body, "status").getNumber() == reply.status &&
        !json::field(body, "dispatched").getBoolean(), "documented refusal was dispatched or changed status");
    auto retry = json::field(body, "retryable").getBoolean();
    auto row = "| " + std::to_string(reply.status) + " | `" + code + "` | " + (retry ? "true" : "false") + " | ";
    check(replies.insert(row).second, "two distinct refusal cases produced the same row");
    check((code == "MISS_LIMIT") == !reply.delay.empty(), "wrong Retry-After source");
  };
  Node unavailable(wait), miss(wait), invalid(wait);
  unavailable.store.errors[unavailable.hint] = {503, {}};
  record(unavailable, "/asset");
  record(miss, "/missing");
  Node limited(wait, fixtureLimits(3, 4, 100, 0, 2500, 10));
  record(limited, "/asset");
  Node pinned(wait, fixtureLimits(1, 4, 100, 2, 2500, 10));
  record(pinned, "/asset");
  invalid.tenant.outbound = TenantOutbound{"b/missing"};
  invalid.store.publish(invalid.tenant);
  record(invalid, "/asset");

  std::ifstream source(guide);
  bool catalog = false;
  for (std::string line; std::getline(source, line);) {
    if (line.starts_with("## ")) catalog = line == "## 1a. Tenant catalog admission in 0.7";
    if (!catalog || !line.starts_with("| ") || line.starts_with("| HTTP ") || line.starts_with("| --- ")) continue;
    auto found = std::ranges::find_if(replies, [&](const auto& prefix) { return line.starts_with(prefix); });
    if (found == replies.end()) throw std::runtime_error("unexpected or duplicate catalog refusal " + line);
    check(line.size() > found->size() + 2 && line.ends_with(" |"), "missing catalog refusal guidance");
    if (found->contains("`MISS_LIMIT`")) check(line.contains("`Retry-After`"), "missing retry header guidance");
    replies.erase(found);
  }
  if (!replies.empty()) throw std::runtime_error("undocumented catalog refusal " + *replies.begin());
}

// Decode the same two strings as the threaded loader. Check the hash
// of the actual payload manifest against the descriptor.
kj::Promise<std::string> loaderPayload(const WorkerSource& source) {
  auto& pin = source.loaderPin();
  auto body = co_await source.sourceJson(pin, 0);
  capnp::MallocMessageBuilder message, inner;
  auto root = message.initRoot<json::Json>();
  auto package = inner.initRoot<json::Json>();
  capnp::JsonCodec codec;
  codec.decodeRaw(kj::arrayPtr(body.data(), body.size()), root);
  check(json::text(root, "workerId") == pin.workerId && json::text(root, "versionId") == pin.versionId &&
      json::text(root, "contentHash") == pin.contentHash, "unexpected loader response");
  auto payload = json::text(root, "source");
  codec.decodeRaw(kj::arrayPtr(payload.data(), payload.size()), package);
  check(deploymentSha256(json::text(package, "manifest")) == pin.contentHash, "wrong kernel manifest hash");
  co_return payload;
}
std::string loaderPayload(kj::WaitScope& wait, const WorkerSource& source) { return loaderPayload(source).wait(wait); }

// The test kernel serves each distinct module on a separate loopback
// socket. Select that socket from the admitted loader payload, never the URL.
struct RestartGateway final: kj::HttpService {
  kj::AsyncIoProvider& io;
  const std::map<std::string, uint16_t>& ports;
  kj::HttpHeaderTable table;
  AssetStats stats;
  HttpIngress<Store> ingress;

  RestartGateway(kj::AsyncIoProvider& io, NodeDeployment<Store>& deployment,
      const std::map<std::string, uint16_t>& ports)
      : io(io), ports(ports), ingress(deployment.ingress({7, 128}, stats, table)) {}

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream&, Response& response) override {
    auto accepted = co_await ingress.accept(method, url, headers, response, monotonicTimeMs() + 5000);
    if (accepted) co_await dispatch(std::move(*accepted), method, url, headers, response);
  }
  kj::Promise<void> dispatch(AdmittedIngress admitted, kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, Response& response) {
    auto source = admitted.takeSource();
    auto addr = co_await io.getNetwork().parseAddress("127.0.0.1", ports.at(co_await loaderPayload(*source)));
    admitted.placement.reset();
    auto client = kj::newHttpClient(io.getTimer(), table, *addr);
    auto request = client->request(method, url, headers, uint64_t{0});
    auto reply = co_await request.response;
    auto body = co_await reply.body->readAllBytes(4096);
    auto out = response.send(reply.statusCode, reply.statusText, kj::HttpHeaders(table), body.size());
    co_await out->write(body.asPtr());
  }

  kj::Promise<void> first(std::string id) {
    auto client = kj::newHttpClient(*this);
    kj::HttpHeaders headers(table);
    // Include a cold hostname lookup for the always-resident default tenant.
    headers.setPtr(kj::HttpHeaderId::HOST, id == "default" ? "new.test" : "entry.test");
    auto path = kj::str("/", id.c_str());
    auto request = client->request(kj::HttpMethod::GET, path, headers, uint64_t{0});
    auto reply = co_await request.response;
    auto body = co_await reply.body->readAllText(4096);
    KJ_REQUIRE(reply.statusCode == 200 && body == kj::str("worker/", id.c_str()),
        id.c_str(), reply.statusCode, body);
  }
};

void restartBurst(int argc, char** argv) {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  Store store;
  Stack stack(store, wait);
  std::map<std::string, uint16_t> ports;
  std::vector<std::string> ids;
  for (int i = 2; i < argc; i += 3) {
    check(i + 2 < argc, "incomplete Worker fixture");
    std::string id = argv[i];
    Fixture f(id, argv[i + 1]);
    auto payload = packageSource(packageJson(f.contents), {{f.script.key.hash, f.script.bytes}});
    ports.emplace(std::move(payload), std::stoul(argv[i + 2]));
    ids.push_back(id);
    f.add("site", "one", package(id, f.contents));
    f.tenant.workers.at("site").routes = {{"*", "/" + id}};
    store.data.merge(f.store.data);
    store.publish(f.tenant);
  }
  check(ids.size() == 4 && ports.size() == ids.size() && ids.front() == "default", "wrong restart fixture");
  const auto config = deploymentConfig(stack);
  // Each boot starts with the same bucket, proposal and identity file
  // but no catalog. A fixed clock keeps slow replies in the same window.
  for (unsigned boot = 0; boot < 4; ++boot) {
    auto limits = defaultCatalogLimits(100);
    const bool exhaustWindow = boot % 2 == 1;
    if (exhaustWindow) limits.missesPerWindow = ids.size();
    if (boot) check(stack.savedId() == stack.proposal.clusterId, "lost the previous boot's cluster id");
    kj::TimerImpl clock{kj::origin<kj::TimePoint>()};
    Feed cache;
    data::NamespaceRevocations revoked;
    store.reads.clear();
    store.directories.clear();
    NodeBinding node(store, "node", stack.directory);
    node.bind(clock, 250, 15000).wait(wait);
    check(node.checked() == stack.proposal && node.member() == stack.local &&
        stack.savedId() == stack.proposal.clusterId, "wrong cluster before admission");
    Files files(store);
    NodeDeployment<Store> deployment(node, config, clock, limits, "entry.test",
        revoked, cache, stack.ledger, [](auto) {}, {1 << 20, [](auto, auto, auto) {}}, &files);
    deployment.start().wait(wait);
    auto& live = deployment.catalog();
    check(store.directories == std::vector<std::string>{featuresPrefix(), featuresPrefix(), writerPrefix(GLOBAL_WRITER),
        manifestsPrefix("default"), manifestsPrefix("default")}, "eager or unchecked restart");
    RestartGateway gateway(*io.provider, deployment, ports);
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.delay = key(TenantIdKey{ids[1], false});
    store.gate = &gate.promise;
    std::vector<kj::Promise<void>> replies;
    for (auto& id: ids) replies.push_back(gateway.first(id));
    auto follower = gateway.first(ids[1]);
    check(!replies[1].poll(wait) && !store.gate && !follower.poll(wait), "did not join the held load");
    for (size_t i = 0; i < ids.size(); ++i)
      if (i != 1) replies[i].wait(wait);
    gate.fulfiller->fulfill();
    replies[1].wait(wait);
    follower.wait(wait);
    for (auto& id: ids) {
      check(live.deployment().resident(id) && store.reads[key(TenantIdKey{id, false})] == 1,
          "missing resident, reused local state or duplicated a read");
    }
    const auto registration = key(TenantIdKey{"overflow", false});
    if (exhaustWindow) {
      check(std::get<Refusal>(live.prepare("entry.test", "/overflow").wait(wait)).code == "MISS_LIMIT",
          "burst did not spend the exact budget");
      clock.advanceTo(kj::origin<kj::TimePoint>() + 999 * kj::MILLISECONDS);
      check(std::get<Refusal>(live.prepare("entry.test", "/overflow").wait(wait)).code == "MISS_LIMIT" &&
          !store.reads[registration], "window ended early or a rejected read reached storage");
      clock.advanceTo(kj::origin<kj::TimePoint>() + 1000 * kj::MILLISECONDS);
    }
    check(std::get<Refusal>(live.prepare("entry.test", "/overflow").wait(wait)).status == 404 &&
        store.reads[registration] == 1, "available cold-read capacity did not admit the next lookup exactly once");
    live.drain().wait(wait);
  }
}

void interruptedFallback(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(4, 0, 0, 2, 2500, 10));
  Fixture blue("blue");
  blue.add("fallback", "one", package("blue", blue.contents));
  blue.tenant.workers.at("fallback").routes = {{"*", "/blue"}};
  n.store.data.merge(blue.store.data);
  n.store.publish(blue.tenant);
  n.tenant.workers.at("site").routes = {{n.host, "/blue"}};
  n.store.publish(n.tenant);
  auto claim = n.store.data.extract(key(HostnameKey{n.host, 7}));
  auto fallback = kj::newPromiseAndFulfiller<void>();
  n.store.delay = key(TenantIdKey{"blue", false});
  n.store.gate = &fallback.promise;
  Gateway gateway(n);
  auto client = kj::newHttpClient(gateway);
  kj::HttpHeaders headers(gateway.table);
  headers.setPtr(kj::HttpHeaderId::HOST, "site.test");
  auto request = client->request(kj::HttpMethod::GET, "/blue", headers, uint64_t{0});
  check(!request.response.poll(wait) && !n.store.gate && n.store.reads[n.hint] == 1,
      "hostname miss did not reach the pending path tenant");

  n.store.data.insert(std::move(claim));
  auto verifying = kj::newPromiseAndFulfiller<void>();
  n.store.delay = key(TenantIdKey{"a", false});
  n.store.gate = &verifying.promise;
  {
    auto observer = n.live.prepare(n.host, "/blue");
    check(!observer.poll(wait) && !n.store.gate && n.store.reads[n.hint] == 2,
        "first claim was not observed before cancellation");
  }
  check(!verifying.fulfiller->isWaiting(), "cancelled observer kept checking the new owner");
  fallback.fulfiller->fulfill();
  auto reply = request.response.wait(wait);
  check(reply.statusCode == 204 && gateway.calls == 1 && gateway.worker->selection.workerId == "a/site" &&
      n.store.reads[n.hint] == 3 && n.report().pending.empty(),
      "stale path selected or first claim did not reuse the original reservation");
  auto reads = n.store.reads;
  check(std::get<Refusal>(n.live.prepare("other.test", "/blue").wait(wait)).code == "MISS_LIMIT" &&
      n.store.reads == reads, "cancelled observer refunded the cold lookup");
}

void gatewayHandoff(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(2, 8, 100, 32, 2500, 10));
  Gateway owner(n);
  auto memory = std::make_shared<NativeExecutionByteBudget>(64 * 1024);
  kj::HttpHeaders headers(owner.table);
  headers.setPtr(kj::HttpHeaderId::HOST, "site.test:443");
  kj::StringPtr path = "/asset/to-worker?preserved";
  auto prepare = [&](kj::HttpMethod method, kj::StringPtr url) {
    auto metadata = captureIngressRequest(nullptr, memory, method, url, headers);
    auto result = GatewayIngress::prepare(owner, std::move(metadata));
    return kj::mv(std::get<PreparedIngressHttp>(result).service);
  };
  auto released = [&] {
    check(memory->snapshot() == NativeExecutionByteBudget::Totals{}, "gateway kept the ingress credit");
  };
  auto rejected = [&](auto&& action) {
    check(kj::runCatchingExceptions(action) != kj::none, "accepted an invalid handoff");
  };
  for (unsigned step = 0; step < 6; ++step) {
    auto metadata = captureIngressRequest(nullptr, memory, kj::HttpMethod::GET, path, headers);
    if (step == 0) metadata->memory.reset();
    if (step == 1) metadata->mayServeAssets = true;
    if (step == 2) metadata->assetRouteDeadline = 1;
    if (step == 3) metadata->http.reset();
    if (step == 4) metadata->selection.version = std::make_shared<VersionDefinition>();
    if (step == 5) metadata->selection.pins = std::make_shared<VersionPins>();
    rejected([&] { GatewayIngress::prepare(owner, std::move(metadata)); });
    released();
  }
  auto reads = n.store.reads;
  for (unsigned step = 0; step < 3; ++step) {
    auto handoff = prepare(kj::HttpMethod::GET, path);
    auto client = kj::newHttpClient(*handoff);
    auto wrong = headers.clone();
    if (step == 0) wrong.setPtr(kj::HttpHeaderId::HOST, "other.test");
    rejected([&] {
      client->request(step == 1 ? kj::HttpMethod::POST : kj::HttpMethod::GET,
          step == 2 ? kj::StringPtr("/asset") : path, wrong, uint64_t{0}).response.wait(wait);
    });
    released();
  }
  check(n.store.reads == reads && !owner.calls, "invalid metadata reached the catalog");
  {
    auto handoff = prepare(kj::HttpMethod::GET, "/asset");
    auto client = kj::newHttpClient(*handoff);
    auto response = client->request(kj::HttpMethod::GET, "/asset", headers).response.wait(wait);
    auto bytes = response.body->readAllBytes().wait(wait);
    check(response.statusCode == 200 && std::string(bytes.asChars().begin(), bytes.size()) == n.asset.bytes &&
        !owner.calls, "asset handoff changed the response or reached Worker dispatch");
    rejected([&] { client->request(kj::HttpMethod::GET, "/asset", headers).response.wait(wait); });
  }
  released();
  {
    auto handoff = prepare(kj::HttpMethod::POST, path);
    auto client = kj::newHttpClient(*handoff);
    kj::StringPtr bytes = "original body";
    auto pending = client->request(kj::HttpMethod::POST, path, headers, bytes.size());
    check(!pending.response.poll(wait) && memory->snapshot() != NativeExecutionByteBudget::Totals{},
        "gateway answered or surrendered memory before dispatch consumed the body");
    pending.body->write(bytes.asBytes()).wait(wait);
    pending.body = nullptr;
    auto response = pending.response.wait(wait);
    check(response.statusCode == 204 && owner.calls == 1 && owner.lastBody == bytes.cStr() &&
        owner.lastUrl == path.cStr() && owner.worker->selection.workerId == "a/site" && owner.worker->placement,
        "gateway lost the selected Worker, request or placement pins");
  }
  released();
}

// What a site costs the bucket: its code at the first visit, each file at
// its first request, nothing while nothing changes, and after an edit only
// what the edit brought.
void filesOnDemand(kj::WaitScope& wait) {
  Node n(wait);
  constexpr unsigned count = 3000;
  std::vector<CodeObject> files;
  auto site = [&](std::string label) {
    n.contents.assets.clear();
    for (unsigned i = 0; i < count; ++i) {
      const auto& file = files.at(i);
      n.contents.assets.push_back({"/file-" + std::to_string(i), file.key.hash, "text/plain", file.bytes.size()});
      n.store.put(file);
    }
    n.add("site", label, package("a", n.contents), true);
    n.tenant.workers.at("site").routes = {{n.host, "/"}};
    n.store.publish(n.tenant);
  };
  for (unsigned i = 0; i < count; ++i) files.push_back(module("a", "file " + std::to_string(i)));
  site("many");
  // The definitions, directories, modules and files read since the last call.
  std::map<std::string, unsigned> seen;
  auto fetched = [&] {
    std::set<std::string> result;
    for (const auto& [name, reads]: n.store.reads) {
      for (auto kind: {CodeKey::DEFINITION, CodeKey::PACKAGE, CodeKey::MODULE})
        if (name.starts_with(codePrefix("a", kind)) && reads != seen[name]) result.insert(name);
    }
    seen = n.store.reads;
    return result;
  };
  Gateway gateway(n);
  auto get = [&](unsigned i) {
    auto reply = gateway.send(wait, ("/file-" + std::to_string(i)).c_str());
    check(reply.status == 200 && reply.bytes == files.at(i).bytes, "wrong file");
  };
  get(7);
  auto first = fetched();
  check(first.size() == 3 && first.contains(key(files[7].key)), "the first visit fetched more than its lists and one file");
  get(8);
  check(fetched() == std::set{key(files[8].key)}, "a request fetched another file");

  for (int round = 0; round < 3; ++round) {
    auto checked = n.store.reads[n.hint];
    n.live.poll(8, false, true).wait(wait);
    n.live.drain().wait(wait);
    check(n.store.reads[n.hint] > checked, "the periodic check did not run");
    check(fetched().empty(), "the periodic check fetched content that did not change");
  }

  files[9] = module("a", "edited");
  ++n.tenant.revision;
  n.tenant.computation[0] = 2;
  site("edited");
  n.feed.records[key(ChangeKey{n.feed.a, 2})].revisions = {{"a", n.tenant.revision}};
  n.live.poll(8, false, false).wait(wait);
  n.live.drain().wait(wait);
  const auto& edited = n.tenant.workers.at("site").versions.at("edited").definitionHash;
  // Its code comes to the disk before the edit is installed. Nobody had asked for it yet.
  check(fetched() == std::set{key(CodeKey{"a", CodeKey::DEFINITION, edited}), key(n.script.key),
      key(CodeKey{"a", CodeKey::PACKAGE, package("a", n.contents).key.hash})}, "an edit read again what was known");
  get(9);
  check(fetched() == std::set{key(files[9].key)}, "the edited file was not fetched alone");

  // A file the bucket has lost fails alone. The site and its code go on.
  n.store.data.erase(key(files[10].key));
  check(gateway.send(wait, "/file-10").status == 503, "a missing file was answered");
  get(11);
}

// One poll in twelve carries the periodic check behind the entries of a new
// deployment. The refresh that the entries started has to be installed.
void checkDuringRefresh(kj::WaitScope& wait) {
  for (bool cold: {false, true}) {
    Node n(wait);
    if (!cold) check(std::holds_alternative<RuntimeRequest>(n.route(wait)), "missing resident");
    auto later = module("a", "export default {later: 1}");
    n.store.put(later);
    ++n.tenant.revision;
    n.tenant.computation[0] = 2;
    n.contents.modules.push_back({"later.js", "esm", later.key.hash, later.bytes.size()});
    n.add("site", "two", package("a", n.contents), true);
    n.store.publish(n.tenant);
    auto paused = kj::newPromiseAndFulfiller<void>();
    const auto list = package("a", n.contents).key;
    n.store.delay = key(list);
    n.store.gate = &paused.promise;
    std::optional<kj::Promise<LiveCatalog<Store>::Prepared>> request;
    if (cold) request.emplace(n.live.prepare(n.host, "/asset"));
    n.feed.records[key(ChangeKey{n.feed.a, 2})].revisions = {{"a", n.tenant.revision}};
    if (cold) check(!request->poll(wait) && !n.store.gate, "the first load did not reach its content");
    else n.live.poll(8, false, false).wait(wait);
    wait.poll();
    check(!n.store.gate, "the refresh did not reach its content");
    auto reads = n.store.reads[key(list)];
    for (int round = 0; round < 3; ++round) n.live.poll(8, false, true).wait(wait);
    paused.fulfiller->fulfill();
    n.live.drain().wait(wait);
    if (cold) check(std::holds_alternative<RuntimeRequest>(request->wait(wait)), "the check ended a first load");
    auto ticket = n.live.consumers().current("a");
    check(ticket && ticket->revision->view()->manifest.revision == n.tenant.revision && n.report().pending.empty() &&
        n.live.health().failedRefreshes().empty(), "the check left a deployment without its confirmation");
    // The entry reaches a first load only with a later poll, which starts it again.
    check(cold || n.store.reads[key(list)] == reads, "the check started the refresh again");
  }
}

// An inline source without a package store decodes the file list once per
// installed revision and releases it with that revision.
void directoryOnce(kj::WaitScope& wait) {
  Node n(wait);
  Gateway gateway(n);
  auto selected = [&] {
    check(gateway.send(wait, "/asset/to-worker").status == 204, "missing Worker request");
    const auto& source = gateway.worker.value().execution.source;
    return source.directory({"a", CodeKey::PACKAGE, source.workers.at("a/site").pin.contentHash});
  };
  std::weak_ptr<const PackageDirectory> first = selected();
  check(!first.expired() && selected() == first.lock(), "a second request decoded the list again");
  {
    auto& held = gateway.worker.value();
    PackageAssets reader(held.execution.source, *held.selection.version);
    check(reader.readAssetIndex(held.selection.version->contentHash, 0).wait(wait).index.get() == &first.lock()->assets,
        "the static files decoded the list again");
    check(!held.execution.source.directory({"b", CodeKey::PACKAGE, held.selection.version->contentHash}) &&
        !held.execution.source.directory(n.script.key), "a directory without its tenant or kind");
  }
  n.live.poll(8, false, true).wait(wait);
  n.live.drain().wait(wait);
  check(selected() == first.lock(), "the periodic check dropped the list");

  ++n.tenant.revision;
  n.tenant.computation[0] = 2;
  n.contents.assets.push_back({"/more", n.asset.key.hash, "text/plain", n.asset.bytes.size()});
  n.add("site", "two", package("a", n.contents), true);
  n.store.publish(n.tenant);
  n.feed.records[key(ChangeKey{n.feed.a, 2})].revisions = {{"a", n.tenant.revision}};
  n.live.poll(8, false, false).wait(wait);
  n.live.drain().wait(wait);
  check(!first.expired(), "a new revision took the list from a running request");
  auto second = selected();
  check(second && second->assets.find("/more") && first.expired(), "the old list outlived its revision and requests");
}

void residentHttpLatePublication(kj::WaitScope& wait) {
  Node n(wait);
  n.contents.assets.clear();
  auto directory = package("a", n.contents);
  VersionDefinition version;
  version.versionId = "two";
  version.compatibilityDate = "2025-01-01";
  version.mainModule = "main.js";
  version.contentHash = directory.key.hash;
  version.declaredClasses = {"Owner"};
  version.durableObjects = {{"OBJECT", "Owner", ""}};
  auto definitionObject = definition("a", "site", version);
  n.store.put(directory);
  n.store.put(definitionObject);
  auto& site = n.tenant.workers.at("site");
  site.routes = {{"*", "/a"}};
  site.versions["two"] = {definitionObject.key.hash, 1};
  site.active = ManifestPointer{"two", definitionObject.key.hash, {}};
  const std::string ns(64, 'a');
  site.namespaces["Owner"] = {ns, 1, "active", 1024};
  n.store.data[key(NamespaceKey{ns, false})] = encodeRegistration({ns, "a", NamespaceRegistration::CLASS, 1024, 1});
  n.store.publish(n.tenant);
  MembershipView view;
  view.epoch = "3";
  view.members.emplace("node", Member{"node", "host:1234", "3", 1});
  n.live.observeMembers("node", view);
  Gateway gateway(n);
  auto select = [&] {
    auto result = gateway.fetch(kj::HttpMethod::GET, "/a/b", "entry.test").wait(wait);
    check(result.status == 204 && gateway.worker.has_value(), "missing ordinary winner");
    return gateway.worker->selection.workerId;
  };
  check(select() == "a/site", "tenant route should win initially");
  auto tenant = std::get<Tenant>(n.live.tenants().byId("a").wait(wait));
  auto source = gateway.worker->takeSource();
  check(source->namespaceId("Owner") == ns, "missing admitted durable namespace");
  auto publish = [&] {
    n.live.publishGet(tenant, "entry.test", "/a/b", "tenant-copy", 10, 100, source);
  };
  auto hit = [&] {
    bool expired = false;
    return n.live.residentAssets().matchGet("entry.test", "/a/b", 0, expired);
  };
  n.live.publishGet(tenant, "entry.test", "/a/b", "invalid", 10, 100, {});
  check(!hit(), "a route was published without an admitted source");
  publish();
  check(hit() && hit()->route == "tenant-copy" && hit()->admitted == source, "direct publication never warmed");
  view.members.emplace("peer", Member{"peer", "other:1234", "4", 1});
  n.live.observeMembers("node", view);
  publish();
  check(!hit(), "unplaced multi-member call retained an old local grant");
  n.live.observeMembers("node", view, true);
  publish();
  check(bool(hit()), "local placement should allow a live member");
  view.members.at("node").epoch = "5";
  n.live.observeMembers("node", view, true);
  publish();
  check(!hit(), "a replaced node republished its old local route");
  view.members.at("node").epoch = view.epoch;
  view.draining = true;
  n.live.observeMembers("node", view, true);
  publish();
  check(!hit(), "a draining node admitted another invocation");
  view.draining = false;
  view.members.erase("peer");
  n.live.observeMembers("node", view);
  publish();
  check(bool(hit()), "the original selection did not warm again");
  check(select() == "a/site", "second selection did not hold the original route");

  // Keep the admitted identity after the preparation deadline. The drain
  // changes its lifetime exactly once and cannot mint another subrequest.
  auto report = std::make_shared<resident_http::Report>("a/site", "p0", 1, 3);
  report->allowance = 2;
  auto& pin = source->loaderPin();
  const std::string nonce(32, 'd');
  EgressInvocation event{{pin.workerId, pin.versionId, "p0", 1}, "http-invocation-" + nonce};
  using resident_http::DirectCall;
  {
    DirectCall call(nonce.data(), source, report, 30000);
    auto debit = [&](double now) {
      return debitEgressEvent(event, DirectCall::lookup(event).get(), false, false, now);
    };
    check(debit(25000) == EgressDebit::charged, "initial debit was refused");
    call.beginDrain(25000);
    check(debit(35000) == EgressDebit::charged, "drain inherited the preparation deadline");
    check(debit(36000) == EgressDebit::exhausted, "drain refreshed the subrequest quota");
    call.beginDrain(54000);
    check(debit(55000) == EgressDebit::expired, "a second drain extended the lease");
  }
  check(!DirectCall::lookup(event), "settled invocation survived in the live parent table");

  kj::TimerImpl timer{kj::origin<kj::TimePoint>() + 25 * kj::SECONDS};
  const std::string tree = "http-tree-" + nonce;
  using Binding = DirectCall::Binding;
  auto loopback = [&](const VersionPin& caller) {
    return DirectCall::bindingParent(event.invocationId, tree, caller, 30000, 25000, "node", timer,
        Binding::LOOPBACK);
  };
  auto object = [&](double now) {
    return DirectCall::bindingParent(event.invocationId, tree, pin, 30000, now, "node", timer, Binding::OBJECT);
  };
  {
    DirectCall call(nonce.data(), source, report, 30000);
    auto wrong = pin;
    wrong.versionId += "-wrong";
    auto refused = [&](const std::string& presentedTree, const VersionPin& presentedPin, double expiry) {
      return !DirectCall::bindingParent(event.invocationId, presentedTree, presentedPin, expiry, 25000,
          "node", timer, Binding::OBJECT).root;
    };
    check(refused(tree, wrong, 30000) && refused("wrong", pin, 30000) && refused(tree, pin, 31000),
        "unrelated invocation materialized a binding scope");
    auto otherTenant = pin;
    otherTenant.workerId = "b/site";
    check(!loopback(otherTenant).root && !loopback(source->bound().pin).root &&
        refused(tree, otherTenant, 30000), "a different tenant or Service Binding entered a direct call");
    auto first = object(25000);
    check(first.root && first.scope && first.root->matchesExecution(event.execution) &&
        first.root->workerSource == source && first.root->ingressServerId == "node" &&
        first.root->pins && first.root->pins->at(pin.workerId) == source->bound().pin &&
        first.root->requestLease == nullptr && first.root->budget.debit(false) == BudgetDebit::charged,
        "first self binding lost its root, stored pin or execution source");
    auto stale = event;
    ++stale.execution.processGeneration;
    check(!DirectCall::lookup(stale) && !DirectCall::bindingParent(event.invocationId, tree, pin,
        30000, 25000, "wrong", timer, Binding::OBJECT).root, "another source reused the direct invocation");
    auto again = object(25000);
    auto self = loopback(pin);
    check(again.root == first.root && again.scope == first.scope &&
        self.root == first.root && self.scope == first.scope &&
        debitEgressEvent(event, DirectCall::lookup(event).get(), false, false, 25000) == EgressDebit::charged &&
        first.root->budget.debit(false) == BudgetDebit::subrequestsExhausted,
        "an outbound request and a binding spent different budgets");
    auto closing = first.scope->whenClosing();
    std::thread ingress([&] { call.beginDrain(25000, true); });
    ingress.join();
    closing.wait(wait);
    check(first.scope->wasAbandoned() && first.scope->remainingMs() == 30000 &&
        object(35000).scope == first.scope, "late child did not inherit cancellation or drain");
    call.beginDrain(35000);
    timer.advanceTo(timer.now() + 30 * kj::SECONDS);
    check(!object(55000).root, "a later child renewed an expired drain");
  }
  check(!object(56000).root, "a settled GET could still allocate object work");
  {
    auto call = std::make_unique<DirectCall>(nonce.data(), source, report, 30000);
    auto self = loopback(pin);
    check(self.scope && self.root && !self.scope->isClosing(), "first self export missed its admitted root");
    auto old = std::weak_ptr<RequestLease>(self.scope);
    check(self.root->budget.debit(false) == BudgetDebit::charged, "missing self export budget");
    self.scope.reset();
    check(old.expired(), "a quiet HTTP invocation retained CONTROL's child scope");
    auto next = object(25000);
    check(next.root == self.root && next.scope && next.root->budget.balance().subrequests == 1,
        "a second child recreated the parent budget");
    auto closing = next.scope->whenClosing();
    std::thread ingress([call = std::move(call)]() mutable { call.reset(); });
    ingress.join();
    closing.wait(wait);
    check(next.scope->isClosing() && !next.scope->wasAbandoned() && !loopback(pin).root &&
        !DirectCall::lookup(event), "settled HTTP request retained a grant or abandoned an active child");
  }
  {
    DirectCall call(nonce.data(), source, report, 30000);
    call.beginDrain(55000);
    auto late = object(56000);
    check(late.root && late.scope && late.scope->isClosing() && !late.scope->wasAbandoned() &&
        late.childDeadline(56000, 500) == 56500 && late.childDeadline(56000, 50000) == 85000 &&
        late.root->budget.balance().subrequests == 2, "first waitUntil binding did not inherit its own drain");
    report->closed = true;
    check(!object(56000).root && !DirectCall::lookup(event), "closed session admitted another child");
  }

  Fixture system("default");
  system.add("system", "one", package("default", system.contents));
  system.tenant.workers.at("system").routes = {{"*", "/a/b"}};
  system.tenant.revision = 2;
  system.tenant.computation[0] = 2;
  n.store.data.insert(system.store.data.begin(), system.store.data.end());
  n.store.publish(system.tenant);
  n.feed.records[key(ChangeKey{n.feed.a, 2})].revisions = {{"default", 2}};
  n.live.poll(8, false, false).wait(wait);
  n.live.drain().wait(wait);
  check(!hit() && select() == "default/system" && n.live.tenants().isCurrent(tenant),
      "fixture did not change only the competing tenant");
  publish();
  check(!hit() && select() == "default/system", "a delayed publication resurrected a losing route");
}

void residentAssetAdmission(kj::WaitScope& wait) {
  Node n(wait);
  n.contents.assets = {{"/a/file", n.asset.key.hash, "text/plain", n.asset.bytes.size()}};
  n.add("site", "two", package("a", n.contents), true);
  n.tenant.workers.at("site").routes = {{"*", "/a"}};
  n.store.publish(n.tenant);
  Gateway gateway(n);
  const auto& assets = n.live.residentAssets();
  const char* host = "unclaimed.test";
  check(!assets.select(host, "/a/file", 0), "cold asset escaped tenant admission");
  auto first = gateway.fetch(kj::HttpMethod::GET, "/a/file", host).wait(wait);
  auto selected = assets.select(host, "/a/file", 99);
  check(first.status == 200 && first.bytes == n.asset.bytes && selected &&
      selected->reader->answers(*selected->version, "/a/file", false) &&
      !selected->reader->answers(*selected->version, "/a/miss", false) &&
      !assets.select("other.test", "/a/file", 99) && !assets.select(host, "/a/file", 100),
      "resident asset lost its package, Worker fallback or hostname expiry");
  n.feed.records[key(ChangeKey{n.feed.a, 2})].claimedHostnames = {host};
  n.live.poll(8, false, false).wait(wait);
  check(!assets.select(host, "/a/file", 1), "claim announcement retained a path asset");
  gateway.fetch(kj::HttpMethod::GET, "/a/file", "entry.test").wait(wait);
  check(assets.select("entry.test", "/a/file", 1).has_value(), "default host asset was not admitted");
  n.bucket.stop();
  check(!assets.select("entry.test", "/a/file", 1), "fenced node admitted a new asset request");
}

void httpAdmission(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(2, 8, 100, 32, 2500, 10));
  n.add("child", "child-v1", package("a", {{{"main.js", "esm", n.script.key.hash, n.script.bytes.size()}}, {}}));
  n.add("site", "two", package("a", n.contents), true, "main.js", "a/child");
  n.store.publish(n.tenant);
  Gateway gateway(n);
  auto asset = gateway.send(wait, "/asset?ignored");
  check(asset.status == 200 && asset.type == "text/plain" && asset.bytes == n.asset.bytes &&
      !gateway.calls, "asset bypassed approved package or dispatched a Worker");
  auto before = n.store.reads;
  auto head = gateway.send(wait, "/asset", kj::HttpMethod::HEAD);
  check(head.status == 200 && head.bytes.empty() && !gateway.calls, "asset HEAD emitted a body");
  gateway.checkHead(wait, 200);
  auto miss = gateway.send(wait, "/other");
  check(miss.status == 404 && miss.bytes.contains("ROUTE_NOT_FOUND") &&
      miss.type == "application/json" && !gateway.calls, "route miss reached placement");
  auto result = gateway.send(wait, "/asset/to-worker");
  check(result.status == 204 && gateway.calls == 1 && before == n.store.reads, "unexpected Worker dispatch");
  auto& held = gateway.worker.value();
  auto& selection = held.selection;
  check(selection.kind == DeploymentState::Selection::Kind::SELECTED && selection.workerId == "a/site" &&
      selection.version->versionId == "two" && selection.pins->size() == 2 &&
      selection.pins->at("a/site").definitionHash == selection.version->definitionHash &&
      selection.pins->at("a/child").versionId == "child-v1" &&
      held.execution.source.workers.at("a/site").limits.memoryMiB == 128, "incorrect prepared selection");

  n.store.publish(active("b"));
  check(held.placement &&
      std::get<LookupError>(n.live.tenants().byId("b").wait(wait)) == LookupError::CACHE_FULL,
      "placement did not retain its source");
  held.placement.reset();
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("b").wait(wait)) &&
      !n.live.consumers().current("a"), "completed placement pinned a resident slot");
  PackageAssets reader(held.execution.source, *held.selection.version);
  auto directory = selection.version->contentHash;
  check(!reader.readAssetIndex(n.script.key.hash, 0).wait(wait).index &&
      reader.readAssetIndex(directory, 0).wait(wait).index->bytes == 2 * n.asset.bytes.size() &&
      !reader.readAssetBytes(n.script.key.hash, 0).wait(wait).reason.empty() &&
      reader.readAssetBytes(n.asset.key.hash, 0).wait(wait).bytes == n.asset.bytes,
      "asset access escaped its selected package or was lost on eviction");

  Node empty(wait, fixtureLimits(3, 4, 100, 0, 2500, 10));
  Gateway limited(empty);
  auto denied = limited.send(wait, "/asset");
  check(denied.status == 503 && denied.delay == "3" && denied.bytes.contains("MISS_LIMIT") &&
      denied.bytes.contains("\"dispatched\":false") && !limited.calls, "cold refusal not sent");
  auto deniedHead = limited.send(wait, "/asset", kj::HttpMethod::HEAD);
  check(deniedHead.status == 503 && deniedHead.delay == "3" && deniedHead.bytes.empty(), "refused HEAD body");
  limited.checkHead(wait, 503);

  for (bool policy: {false, true}) {
    Node invalid(wait);
    if (policy) invalid.tenant.outbound = TenantOutbound{"b/missing"};
    else invalid.add("site", "broken", package("a", invalid.contents), true, "main.js", "a/missing");
    invalid.store.publish(invalid.tenant);
    Gateway refuse(invalid);
    auto error = refuse.send(wait, "/asset");
    check(error.status == 503 && error.bytes.contains("WORKER_INVALID") &&
        error.bytes.contains("\"retryable\":false") && !refuse.calls &&
        !refuse.stats.counters("a/site", AssetStats::Source::INGRESS).requests,
        "invalid binding or required policy reached asset service");
  }

  Node pair(wait, fixtureLimits(3, 8, 100, 32, 2500, 10));
  pair.tenant.outbound = TenantOutbound{"b/policy"};
  pair.store.publish(pair.tenant);
  Fixture provider("b");
  provider.add("policy", "policy-v1", package("b", provider.contents));
  pair.store.data.merge(provider.store.data);
  pair.store.publish(provider.tenant);
  pair.store.publish(active("c"));
  Gateway policy(pair);
  check(policy.send(wait, "/asset/to-worker").status == 204 && policy.calls == 1, "policy placement");
  auto& pending = policy.worker.value();
  check(pending.execution.outbound && pending.execution.outbound->workers.contains("b/policy") &&
      !pending.selection.pins->contains("b/policy") &&
      std::get<LookupError>(pair.live.tenants().byId("c").wait(wait)) == LookupError::CACHE_FULL,
      "missing provider pin or exposed policy as source binding");
  auto selectedSource = pending.takeSource();
  pending.placement.reset();
  check(std::holds_alternative<Tenant>(pair.live.tenants().byId("c").wait(wait)) &&
      pending.request.views().outbound.value()->manifest.tenantId == "b" &&
      selectedSource->outbound() && selectedSource->outbound()->definition("b/policy").versionId == "policy-v1",
      "release discarded the admitted policy");
}

void workerSources(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(2, 8, 100, 32, 2500, 10));
  Gateway gateway(n);
  check(gateway.send(wait, "/asset/to-worker").status == 204, "missing source admission");
  auto& admission = gateway.worker.value();
  auto local = std::make_shared<const RuntimeClosure>(std::move(admission.execution.source));
  auto selected = versionPin(*admission.selection.version);
  WorkerSource source(local, selected);
  auto loader = source.loaderPin();
  auto expected = selected;
  expected.contentHash = deploymentSha256(packageJson(n.contents));
  check(loader == expected && selected != loader && selected == admission.selection.pins->at("a/site"),
      "conflated stored directory and kernel manifest");
  admission.placement.reset();
  n.store.publish(active("b"));
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("b").wait(wait)) &&
      !n.live.consumers().current("a"), "test needs an evicted resident");
  check(loaderPayload(wait, source) == packageSource(packageJson(n.contents), {{n.script.key.hash, n.script.bytes}}) &&
      !n.store.reads.contains(key(n.asset.key)), "wrong code for a cold load, or a static file among it");

  auto refuse = [](auto action) {
    try {
      action();
    } catch (const kj::Exception&) {
      return;
    } catch (const std::invalid_argument&) {
      return;
    }
    throw std::runtime_error("unbound or damaged Worker source");
  };
  refuse([&] { WorkerSource invalid({}, selected); });
  for (auto field: {&VersionPin::workerId, &VersionPin::versionId,
                    &VersionPin::contentHash, &VersionPin::definitionHash}) {
    auto wrong = loader;
    wrong.*field = "other";
    refuse([&] { source.sourceJson(wrong, 0).wait(wait); });
    wrong = selected;
    wrong.*field = "other";
    refuse([&] { WorkerSource invalid(local, wrong); });
  }

  // The sending revision is ahead of this receiver. Only the request
  // has the other definition, package and binary module.
  Fixture sent("a", "export default {fetch(){}}");
  sent.contents.modules.push_back({"data.bin", "data", sent.asset.key.hash, sent.asset.bytes.size()});
  sent.contents.modules.push_back({"more.bin", "data", sent.asset.key.hash, sent.asset.bytes.size()});
  auto directory = package("a", sent.contents);
  auto code = sent.add("site", "future", directory);
  auto pin = versionPin(readDefinition(code));
  auto read = [&](const CodeKey& id) -> std::optional<CodeObject> {
    return CodeObject{id, sent.store.data.at(key(id))};
  };
  auto remote = std::make_shared<RuntimeClosure>(
      bindRuntime(local->revision, "site", {}, {}, {{pin.workerId, pin}}, read));
  WorkerSource forwarded(remote, pin);
  check(forwarded.plainDispatch(7, 128).selection.contains("\"activePlan\":false"),
      "forwarded version became the active plan");
  auto payload = packageSource(packageJson(sent.contents),
      {{sent.script.key.hash, sent.script.bytes}, {sent.asset.key.hash, sent.asset.bytes}});
  refuse([&] { loaderPayload(wait, forwarded); });  // the bucket has no such module
  n.store.put(sent.script);
  n.store.put(sent.asset);
  check(loaderPayload(wait, forwarded) == payload && !local->revision->version("site", "future"),
      "forwarded source changed the receiver or lost a module");
  refuse([&] { source.sourceJson(forwarded.loaderPin(), 0).wait(wait); });
  refuse([&] { WorkerSource invalid(local, pin); });
  auto damaged = [&](auto change) {
    auto copy = std::make_shared<RuntimeClosure>(*remote);
    change(*copy);
    refuse([&] { loaderPayload(wait, WorkerSource(copy, pin)); });
  };
  auto packageId = std::pair{CodeKey::PACKAGE, directory.key.hash};
  damaged([&](auto& copy) { copy.workers.at("a/site").pin = selected; });
  damaged([&](auto& copy) { copy.locked.at("a/site").definitionHash = selected.definitionHash; });
  damaged([&](auto& copy) { copy.locked.at("a/site").mainModule.clear(); });
  damaged([&](auto& copy) { copy.fetched.at(packageId).key.tenantId = "b"; });
  damaged([&](auto& copy) { copy.fetched.at(packageId).bytes += ' '; });
  auto& stored = n.store.data.at(key(sent.script.key));
  stored[0] ^= 1;
  refuse([&] { loaderPayload(wait, forwarded); });
  stored[0] ^= 1;

  // The hash still names the supplied bytes but the directory claims a
  // different length. Neither check alone covers both forms of damage.
  auto wrongSize = std::make_shared<RuntimeClosure>(*remote);
  ++sent.contents.modules.front().bytes;
  auto bad = package("a", sent.contents);
  pin.contentHash = bad.key.hash;
  wrongSize->workers.at(pin.workerId).pin = pin;
  wrongSize->locked.at(pin.workerId).contentHash = pin.contentHash;
  wrongSize->fetched.emplace(std::pair{CodeKey::PACKAGE, pin.contentHash}, std::move(bad));
  refuse([&] { loaderPayload(wait, WorkerSource(wrongSize, pin)); });
  remote.reset();
  check(loaderPayload(wait, forwarded) == payload, "forwarded request lost its private package");
}

// Consume the immutable selection on another loop. The ordinary reader
// deliberately has no such package. A global fallback would return 503.
void bindingAssets(BindingAssetHandoff& handoff, const std::string& expected) {
  auto selected = handoff.take();
  check(selected && selected->reader && !handoff.take(), "missing or reused asset selection");
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  struct Other final: AssetReader {
    unsigned reads = 0;
    kj::Promise<AssetIndexRead> readAssetIndex(std::string, double) override {
      ++reads;
      co_return AssetIndexRead{nullptr, "other package"};
    }
    kj::Promise<AssetRead> readAssetBytes(std::string, double) override { KJ_UNREACHABLE; }
  } other;
  struct Service final: kj::HttpService {
    BindingAssetSelection& selection;
    kj::HttpHeaderTable table;
    kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
    AssetStats stats;
    AssetLayer assets;
    Service(AssetReader& reader, BindingAssetSelection& selection)
        : selection(selection), assets(reader, stats, timer, 5000, table) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream&, Response& response) override {
      auto layer = assets.withReader(selection.reader.get());
      auto kind = selection.assetsOnly ? AssetLayer::Source::ASSETS_BINDING : AssetLayer::Source::BINDING;
      if (!co_await layer.serve(*selection.version, kind, method, requestPath(url), headers, response, selection.deadline))
        response.send(204, "Worker", kj::HttpHeaders(table), uint64_t(0));
    }
  } service(other, *selected);
  auto client = kj::newHttpClient(service);
  auto get = [&](kj::StringPtr path, unsigned status) {
    kj::HttpHeaders headers(service.table);
    auto reply = client->request(kj::HttpMethod::GET, path, headers, uint64_t(0)).response.wait(wait);
    auto bytes = reply.body->readAllBytes().wait(wait);
    check(reply.statusCode == status &&
        (status != 200 || std::string(bytes.asChars().begin(), bytes.size()) == expected),
        "Binding used the wrong asset or fallback");
  };
  get("/asset", 200);
  get("/missing", selected->assetsOnly || !selected->version->hasCode() ? 404 : 204);
  auto kind = selected->assetsOnly ? AssetLayer::Source::ASSETS_BINDING : AssetLayer::Source::BINDING;
  check(!other.reads && service.stats.counters(selected->version->workerId, kind).requests == 2,
      "lost accepting loop counters");
  selected->reader.reset();
  get("/asset", 503);
  check(other.reads == 1, "request replaced the file reader");
}

void bindingSources(kj::WaitScope& wait) {
  Fixture f;
  f.withAssets();
  auto dir = package("a", f.contents);
  auto files = f.contents;
  files.modules.clear();
  auto staticDir = package("a", files);
  auto child = f.add("child", "one", dir, true, "main.js", "a/grandchild");
  auto leaf = f.add("grandchild", "one", dir, true);
  auto site = f.add("files", "one", staticDir, true, "");
  VersionDefinition root;
  root.versionId = "one";
  root.mainModule = "main.js";
  root.compatibilityDate = "2025-01-01";
  root.contentHash = dir.key.hash;
  root.assets = true;
  root.assetsNotFoundHandling = "none";
  root.bindings = {{"NEXT", "a/child", ""}, {"FILES", "a/files", ""}, {"STATIC", "", "", true}};
  auto code = definition("a", "app", root);
  auto& worker = f.tenant.workers["app"];
  worker.versions["one"] = {code.key.hash, 1};
  worker.active = ManifestPointer{"one", code.key.hash, {}};
  auto content = std::make_shared<const std::vector<CodeObject>>(
      std::vector{code, dir, f.script, f.asset, child, leaf, site, staticDir});
  auto view = std::make_shared<const LoadedTenant>(LoadedTenant{f.tenant, {}, content, f.source.files()});
  auto revision = std::make_shared<const RuntimeRevision>(view);
  auto closure = std::make_shared<const RuntimeClosure>(bindRuntime(revision, "app", {7, 128}, {}));
  auto policy = std::make_shared<const RuntimeClosure>(bindRuntime(revision, "files", {9, 256}, {}));
  auto app = versionPin(readDefinition(code));
  auto target = versionPin(readDefinition(child));
  auto next = versionPin(readDefinition(leaf));
  WorkerSource source(closure, app, policy);
  auto service = source.binding(target, false);
  VersionPins pins{{app.workerId, app}, {target.workerId, target}};
  auto stored = source.assetPin(source.loaderPin(), pins);
  auto wrongDefinition = source.loaderPin();
  wrongDefinition.definitionHash = target.definitionHash;
  check(stored == app && !source.assetPin(wrongDefinition, pins) && !source.assetPin(app, pins) &&
      !source.assetPin(source.loaderPin(), {}) &&
      !source.assetPin(source.loaderPin(), {{app.workerId, source.loaderPin()}}),
      "ASSETS did not check both the loader identity and the lease's stored package");
  auto assets = source.binding(*stored, true);
  auto only = source.binding(versionPin(readDefinition(site)), false);
  check(service && service->source && service->assets && service->version.get() == &service->source->version() &&
      service->source->outbound() == policy && service->source->binding(next, false) &&
      assets && assets->assets && !assets->source && only && !only->source && only->assets,
      "wrong binding view or unexpected execution");
  check(!source.binding(next, false) && !source.binding(app, false) && !source.binding(target, true) &&
      !service->source->binding(target, true), "undeclared binding or sibling pin");
  check(source.matchesLoopbackPin(source.loaderPin()) && !source.matchesLoopbackPin(app) &&
      !source.matchesLoopbackPin(service->source->loaderPin()), "accepted a stored or sibling pin as a loopback");
  auto altered = target;
  altered.contentHash = source.loaderPin().contentHash;
  check(!source.binding(altered, false) && !service->assets->readAssetIndex(altered.contentHash, 0).wait(wait).index &&
      !service->assets->readAssetBytes(f.script.key.hash, 0).wait(wait).reason.empty(), "wrong asset authority");
  auto damaged = dir;
  damaged.bytes += ' ';
  bool refused = false;
  try { decodeDirectory(damaged); } catch (...) { refused = true; }
  check(refused && !closure->directory({"b", CodeKey::PACKAGE, dir.key.hash}), "decoded a damaged or foreign directory");
  auto lengths = f.contents;
  for (auto& asset: lengths.assets) ++asset.bytes;
  auto wrong = package("a", lengths);
  auto fake = source.version();
  fake.contentHash = wrong.key.hash;
  auto different = *closure;
  different.directories.emplace(wrong.key.hash, decodeDirectory(wrong));
  PackageAssets reader(different, fake);
  check(reader.readAssetIndex(wrong.key.hash, 0).wait(wait).index != nullptr, "missing private directory");
  check(!reader.readAssetBytes(f.asset.key.hash, 0).wait(wait).reason.empty(), "ignored asset size");
  for (auto* selected: {&*service, &*assets, &*only}) {
    BindingAssetHandoff handoff;
    handoff.publish({selected->version, monotonicTimeMs() + 5000, selected == &*assets, std::move(selected->assets)});
    std::exception_ptr error;
    std::thread owner([&] {
      try { bindingAssets(handoff, f.asset.bytes); }
      catch (...) { error = std::current_exception(); }
    });
    owner.join();
    if (error) std::rethrow_exception(error);
  }
}

void consoleQuotas(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(2, 8, 100, 32, 2500, 10));
  std::vector<Node::Quota> expected{{"default", 100, 1 << 20}};
  check(n.quotas == expected, "quotas before cold load");
  auto load = [&](std::string id) {
    check(std::holds_alternative<Tenant>(n.live.tenants().byId(id).wait(wait)), "missing tenant");
  };
  auto edit = [&](uint64_t lines, uint64_t bytes) {
    n.tenant.quotas.logLinesPerSecond = lines;
    n.tenant.quotas.logBufferBytes = bytes;
    ++n.tenant.revision;
    ++n.tenant.computation[0];
    n.store.publish(n.tenant);
    n.live.poll(8, false, true).wait(wait);
    n.live.drain().wait(wait);
  };
  load("a");
  expected.emplace_back("a", 100, 1 << 20);
  check(n.quotas == expected, "missing first quota");
  edit(2, 8192);
  edit(5, 8192);
  edit(5, 4096);
  edit(5, 4096);
  edit(7, (1 << 20) + 1);
  expected.insert(expected.end(), {{"a", 2, 8192}, {"a", 5, 8192}, {"a", 5, 4096}});
  check(n.quotas == expected, "overrode valid quota or repeated unchanged quota");
  n.store.publish(active("aa"));
  load("aa");
  expected.emplace_back("aa", 100, 1 << 20);
  check(!n.live.consumers().current("a") && n.quotas == expected, "eviction reset log limits");
  load("a");
  check(n.quotas == expected, "reloading an oversized quota replaced valid limits");
  edit(3, 1 << 20);
  expected.emplace_back("a", 3, 1 << 20);
  check(n.quotas == expected, "exact fit did not restore quota publication");
}

void pendingBudget() {
  // A poll after a wave of deployments can leave every resident pending.
  // Charge the actual id lengths, including quotes and separators.
  constexpr size_t slots = 256;  // documented example, independent of the tenant cache budget
  DeploymentProgress progress({{std::string(16, 'a'), 9}});
  progress.begin("default");
  for (size_t i = 1; i < slots; ++i) {
    auto name = std::to_string(i);
    progress.begin(std::string(63 - name.size(), 'a') + name);
  }
  auto report = [&](size_t used) { return deploymentSummary(progress, SIZE_MAX, used, {0, {}}).value(); };
  auto all = report(245206);
  check(all.pending.size() == 256 && !all.pendingCut && all.writersCut && !all.local &&
      all.json().size() + 245206 <= NODE_SUMMARY_MAX_BYTES, "cut before the last resident");
  auto shortByOne = report(245207);
  check(shortByOne.pending.size() == 255 && shortByOne.pendingCut &&
      !shortByOne.took({std::string(16, 'a'), 9}, "other"), "ignored a cut pending list");
  auto tight = report(240 * 1024);
  check(tight.pending.size() == 246 && tight.pendingCut && tight.json().size() <= 16 * 1024 &&
      tight.through.at(std::string(16, 'a')) == 9 && !tight.took({std::string(16, 'a'), 9}, "other"),
      "incorrect capacity with long ids");
}

void hostnameRecency(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(3, 8, 100, 100, 2500, 10));
  auto hit = [&] {
    check(std::holds_alternative<RuntimeRequest>(n.route(wait)), "hostname not served");
  };
  auto cold = [&](std::string id) {
    n.store.publish(active(id));
    check(std::holds_alternative<Tenant>(n.live.tenants().byId(id).wait(wait)), "cold load failed");
  };
  hit();
  cold("b");
  hit();
  cold("c");
  check(n.live.deployment().resident("a") && !n.live.deployment().resident("b"),
      "indexed hostname hit did not promote its tenant");
}

void deploymentReport(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(2, 8, 100, 100, 2500, 10));
  auto inspect = [&](uint64_t count, const std::string& revisions) {
    const auto reads = n.store.reads;
    const auto lists = n.store.directories.size();
    auto report = n.report();
    check(report.local && report.local->workers == count &&
        report.local->digest == deploymentSha256(revisions) &&
        n.store.reads == reads && n.store.directories.size() == lists, "wrong local revision coverage");
    return report;
  };
  const auto initial = inspect(0, "default:1\n");
  Gateway gateway(n);
  auto member = [&](size_t bytes) { return gateway.ingress.memberDeployment(bytes); };
  const auto start = member(0).value();
  check(start == "{\"watchConnected\":true,\"progress\":" + initial.json() + "}" &&
      member(NODE_SUMMARY_MAX_BYTES - start.size()) == start &&
      member(NODE_SUMMARY_MAX_BYTES - start.size() + 1).value().size() < start.size() &&
      !member(SIZE_MAX), "member progress lost its scope or exceeded the byte limit");
  n.feed.outage = true;
  try { n.live.poll(8, false, false).wait(wait); } catch (const kj::Exception&) {}
  check(member(0).value() == "{\"watchConnected\":false,\"progress\":" + initial.json() + "}",
      "poll failure lost the last verified positions");
  n.feed.outage = false;
  n.live.poll(8, false, false).wait(wait);
  check(member(0) == start, "empty poll changed progress");
  n.add("paused", "two", package("a", n.contents), true);
  n.tenant.workers.at("paused").active.reset();
  n.store.publish(n.tenant);
  auto paused = kj::newPromiseAndFulfiller<void>();
  n.store.delay = n.hint;
  n.store.gate = &paused.promise;
  auto first = n.live.tenants().byId("a");
  check(!first.poll(wait) && !n.store.gate, "first load did not wait");
  auto waiting = inspect(0, "default:1\n");
  check(waiting.loadedTenants == 2 && waiting.pending == std::vector<std::string>{"a"} &&
      !waiting.took({n.feed.a, 1}, "a") && waiting.took({n.feed.a, 1}, "cold"),
      "first read incorrectly acknowledged or blocked another tenant");
  auto empty = ProgressSummary{}.json().size();
  auto cut = n.live.deploymentReport(NODE_SUMMARY_MAX_BYTES - empty);
  check(cut && cut->json().size() <= empty && !cut->local && cut->pendingCut && cut->writersCut &&
      !cut->took({n.feed.a, 1}, "cold") && !n.live.deploymentReport(NODE_SUMMARY_MAX_BYTES - empty + 1) &&
      !n.live.deploymentReport(NODE_SUMMARY_MAX_BYTES), "summary exceeded the envelope");
  paused.fulfiller->fulfill();
  auto held = std::get<Tenant>(first.wait(wait));
  auto installed = inspect(2, "a:1\ndefault:1\n");
  check(installed.through == initial.through && installed.pending.empty() &&
      installed.loadedTenants == 2, "load changed writer positions");
  const auto exact = NODE_SUMMARY_MAX_BYTES - installed.json().size();
  check(n.live.deploymentReport(exact).value().json() == installed.json() &&
      !n.live.deploymentReport(exact + 1).value().local, "statistics failed to yield at the byte limit");
  n.tenant.revision = 2;
  n.tenant.computation[0] = 2;
  n.store.publish(n.tenant);
  auto head = n.live.restoreSource().read("a").wait(wait);
  check(head && head->revision == 2 && std::get<Tenant>(n.live.tenants().byId("a").wait(wait)) == held,
      "restore must read the fresh head without replacing the resident view");
  n.source.now = 10;
  n.live.recheckDue().wait(wait);
  auto refreshed = inspect(2, "a:2\ndefault:1\n");
  check(refreshed.through == initial.through && held->manifest.revision == 1,
      "refresh changed writer positions or mutated the old request");
  n.feed.records[key(ChangeKey{n.feed.b, 2})].revisions = {{"cold", 99}};
  n.live.poll(8, false, false).wait(wait);
  n.live.drain().wait(wait);
  auto cold = inspect(2, "a:2\ndefault:1\n");
  check(cold.took({n.feed.b, 2}, "cold") && !cold.took({n.feed.a, 2}, "cold") &&
      !n.store.reads.contains(key(TenantIdKey{"cold", false})), "cold change crossed writers or loaded");
  n.store.publish(active("b"));
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("b").wait(wait)) &&
      inspect(0, "b:1\ndefault:1\n").through == cold.through, "evicted revision still counted");
  n.live.invalidBucket();
  check(!n.live.deploymentReport(0) && !member(0), "stopped catalog still acknowledged changes");
}

void deploymentStatus(kj::WaitScope& wait) {
  Node n(wait);
  Gateway gateway(n);
  GatewayIngress& control = gateway.ingress;
  auto inspect = [&](bool full, unsigned residents, unsigned count, bool connected, unsigned failures) {
    auto reads = n.store.reads;
    auto lists = n.store.directories.size();
    auto snapshot = control.deploymentStatus(full);
    check(reads == n.store.reads && lists == n.store.directories.size(), "status loaded tenants");
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(snapshot.json.data(), snapshot.json.size()), root);
    check(snapshot.generation == n.live.deployment().planVersion() &&
        json::field(root, "generation").getNumber() == snapshot.generation &&
        json::text(root, "coverage") == "loaded" && json::text(root, "backend") == "objectStore",
        "incorrect deployment scope");
    check(json::boolean(root, "watchConnected") == connected &&
        json::field(root, "pollFailures").getNumber() == failures &&
        json::text(root, "watchLastError").empty() == connected, "wrong deployment poll status");
    if (!full) {
      check(!snapshot.json.contains("residentTenants") && !snapshot.json.contains("failedRefreshes") &&
          !snapshot.json.contains("activeVersion"), "compact probe exposed residents");
      return;
    }
    auto pointers = json::field(root, "activeVersions");
    auto details = json::field(root, "activeVersionDetails");
    check(json::field(root, "residentTenants").getArray().size() == residents &&
        json::field(root, "failedRefreshes").isArray() &&
        pointers.getObject().size() == std::min(256u, count) &&
        details.getObject().size() == std::min(256u, count) &&
        json::boolean(root, "activeVersionsTruncated") == (count > 256) &&
        !snapshot.json.contains("zzpaused"), "wrong active version coverage");
    if (count) {
      auto site = json::field(pointers, "a/site");
      check(json::text(site, "versionId") == "one" &&
          json::text(site, "definitionHash") == n.tenant.workers.at("site").active->definitionHash &&
          json::text(json::field(details, "a/site"), "compatibilityDate") == "2025-01-01",
          "missing active definition");
    }
  };
  inspect(true, 1, 0, true, 0);
  auto dir = package("a", n.contents);
  n.add("zzpaused", "old", dir, true);
  n.tenant.workers.at("zzpaused").active.reset();
  n.tenant.quotas.workers = 300;
  for (unsigned i = 1; i < 256; ++i) n.add("w" + std::to_string(i), "one", dir, true);
  n.store.publish(n.tenant);
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("a").wait(wait)), "resident unavailable");
  inspect(true, 2, 256, true, 0);
  n.feed.outage = true;
  try { n.live.poll(8, false, false).wait(wait); } catch (const kj::Exception&) {}
  inspect(false, 2, 256, false, 1);
  inspect(true, 2, 256, false, 1);
  n.feed.outage = false;
  n.tenant.revision = 2;
  n.tenant.computation[0] = 2;
  n.add("zlast", "two", dir, true);
  n.store.publish(n.tenant);
  n.live.poll(8, false, true).wait(wait);
  n.live.drain().wait(wait);
  inspect(true, 2, 257, true, 1);
  n.live.invalidBucket();
  inspect(true, 0, 0, false, 2);
}

void restoreBeforePoll(kj::WaitScope& wait) {
  Node n(wait);
  const std::string source(64, 'b'), destination(64, 'c');
  for (const auto& id: {source, destination})
    n.store.data[key(NamespaceKey{id, false})] = encodeRegistration({id, "a", NamespaceRegistration::DATABASE, 1024, 1});
  n.tenant.databases["original"] = {{source, n.tenant.revision}, {}};
  n.store.publish(n.tenant);
  auto preview = std::get<Tenant>(n.live.tenants().byId("a").wait(wait));
  ++n.tenant.revision;
  ++n.tenant.computation[0];
  auto& copy = n.tenant.databases["copy"];
  copy.id = destination;
  copy.createdRevision = n.tenant.revision;
  copy.status = "restoring";
  RestorePosition point{databaseRootId(source), 0, 2, uint64_t{1} << 63, std::string(64, 'd')};
  copy.restore = RestoreIntent{"Restore-00000001", source, point, point};
  n.store.publish(n.tenant);
  auto fresh = n.live.restoreSource().read("a").wait(wait);
  auto lookup = n.live.restoreBase("a", fresh.value().revision).wait(wait);
  check(std::holds_alternative<Tenant>(lookup), "restore did not refresh a resident tenant");
  auto base = std::get<Tenant>(lookup);
  check(n.live.tenants().isCurrent(base) && base->manifest.databases.at("copy") == copy &&
      !preview->manifest.databases.contains("copy"), "restore missed the reservation or changed the preview");
  auto missing = n.live.restoreBase("a", n.tenant.revision + 1).wait(wait);
  check(std::get<LookupError>(missing) == LookupError::STORAGE_UNAVAILABLE,
      "restore accepted a revision below its minimum");
}

void coldTrialFailures(kj::WaitScope& wait) {
  Fixture fresh("fresh");
  auto pin = versionPin(readDefinition(fresh.add("app", "one", package("fresh", fresh.contents))));
  auto expect = [&](CatalogLimits limits, const char* kind) {
    Node n(wait, limits);
    Gateway gateway(n);
    TrialDiagnostic failure;
    auto result = gateway.ingress.trial(pin, fresh.tenant, &failure).wait(wait);
    auto& refusal = std::get<Refusal>(result);
    check(refusal.status == 503 && refusal.retryable && refusal.code == "STORAGE_UNAVAILABLE" &&
        failure.fields(refusal.code) == std::string(R"(,"proposalFailure":")") + kind +
            R"(","refusalCode":"STORAGE_UNAVAILABLE")", "wrong cold trial diagnostic");
  };
  expect(defaultCatalogLimits(60000), "base-not-found");
  expect(fixtureLimits(3, 4, 100, 0, 2500, 10), "miss-limit");
  expect(fixtureLimits(1, 4, 100, 2, 2500, 10), "cache-full");
}

void trialBeforePoll(kj::WaitScope& wait) {
  Node n(wait);
  auto pin = versionPin(readDefinition(n.add("site", "one", package("a", n.contents), true)));
  n.store.publish(n.tenant);
  Gateway gateway(n);
  GatewayIngress& ingress = gateway.ingress;
  auto initial = n.tenant;
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("a").wait(wait)), "tenant did not load");
  ++n.tenant.revision;
  ++n.tenant.computation[0];
  n.store.publish(n.tenant);
  auto edit = n.tenant;
  edit.workers.at("site").active->limits.memoryMiB = 256;
  auto trial = ingress.trial(pin, edit).wait(wait);
  auto resident = n.live.consumers().current("a");
  check(std::holds_alternative<ReceivedWorker>(trial) && resident &&
      resident->revision->view()->manifest == n.tenant, "trial missed the uploaded base or installed its edit");
  TrialDiagnostic failure;
  auto old = ingress.trial(pin, initial, &failure).wait(wait);
  auto& invalid = std::get<Refusal>(old);
  check(invalid.status == 400 && invalid.code == "INVALID_TRIAL", "older trial replaced the resident revision");
  check(trialLogPrefix("node-1", pin.workerId, pin.versionId) ==
      R"([trial-load] {"nodeId":"node-1","target":"a/site@one")", "missing trial identity");
  check(failure.fields(invalid.code) ==
      R"(,"proposalFailure":"revision-mismatch","refusalCode":"INVALID_TRIAL")", "missing revision diagnostic");
  ++edit.computation[0];
  auto wrong = ingress.trial(pin, edit, &failure).wait(wait);
  check(failure.fields() == R"(,"proposalFailure":"computation-mismatch")", "missing computation diagnostic");
  check(std::get<Refusal>(wrong).code == "INVALID_TRIAL", "accepted a different computation");
  ++edit.revision;
  auto future = ingress.trial(pin, edit, &failure).wait(wait);
  auto missing = std::get_if<Refusal>(&future);
  check(missing && missing->status == 503 && missing->retryable && resident == n.live.consumers().current("a"),
      "an unconfirmed newer base changed the installed Worker");
  check(failure.fields(missing->code) ==
      R"(,"proposalFailure":"base-behind","refusalCode":"STORAGE_UNAVAILABLE")", "missing older stored base diagnostic");
  n.store.errors[key(TenantIdKey{"a", false})] = {502, "private store response"};
  auto failed = ingress.trial(pin, edit, &failure).wait(wait);
  auto error = std::get_if<Refusal>(&failed);
  check(error && error->status == 503 && error->retryable, "unreadable trial base was a permanent mismatch");
  check(failure.fields(error->code) ==
      R"(,"proposalFailure":"storage","storageStatus":502,"refusalCode":"STORAGE_UNAVAILABLE")",
      "lost the storage status or exposed the response");
  auto exception = KJ_EXCEPTION(FAILED, "private exception text");
  check(TrialDiagnostic::exception(exception).fields("private code") == R"(,"proposalFailure":"exception")",
      "unexpected text in trial diagnostics");
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto timeout = timer.timeoutAfter<void>(1 * kj::MILLISECONDS, kj::NEVER_DONE);
  timer.advanceTo(timer.now() + 1 * kj::MILLISECONDS);
  auto expired = kj::runCatchingExceptions([&] { timeout.wait(wait); });
  check(TrialDiagnostic::timedTrialException(KJ_ASSERT_NONNULL(expired)).fields() ==
      R"(,"proposalFailure":"deadline")", "lost trial deadline");
}

// A creation notice can arrive after the cold base lookup but before
// the first definition read finishes. Keep its same-revision recheck pending.
void firstTrialDuringRefresh(kj::WaitScope& wait) {
  Node n(wait, defaultCatalogLimits(60000));
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto background = n.live.run(timer, 5000, 1000);
  check(!background.poll(wait), "catalog timer returned at startup");
  Fixture fresh("fresh");
  n.store.publish(fresh.tenant);
  auto code = fresh.add("app", "first", package("fresh", fresh.contents));
  fresh.tenant.workers.at("app").versions.at("first").uploadedRevision = 2;
  n.store.data.merge(fresh.store.data);
  auto pin = versionPin(readDefinition(code));
  Gateway gateway(n);
  TrialDiagnostic failure;
  auto attempt = [&] { return gateway.ingress.trial(pin, fresh.tenant, &failure); };
  auto definition = kj::newPromiseAndFulfiller<void>();
  n.store.delay = key(code.key);
  n.store.gate = &definition.promise;
  n.source.now = 4990;
  timer.advanceTo(timer.now() + 4990 * kj::MILLISECONDS);
  auto first = attempt();
  check(!first.poll(wait) && !n.store.gate, "first trial did not reach the definition read");

  auto refresh = kj::newPromiseAndFulfiller<void>();
  n.store.delay = key(TenantIdKey{"fresh", false});
  n.store.gate = &refresh.promise;
  n.feed.records[key(ChangeKey{n.feed.a, 2})].revisions = {{"fresh", 1}};
  n.source.now = 5000;
  timer.advanceTo(timer.now() + 10 * kj::MILLISECONDS);
  check(!background.poll(wait), "catalog timer stopped at first poll");
  auto drain = n.live.drain();
  check(!drain.poll(wait) && !n.store.gate && !n.live.deployment().trialReady("fresh", 1),
      "creation notice did not start a refresh");
  definition.fulfiller->fulfill();
  auto refused = std::get<Refusal>(first.wait(wait));
  check(failure.fields(refused.code) == R"(,"proposalFailure":"base-not-ready","refusalCode":"WORKER_INVALID")",
      "lost the pending refresh behind the trial refusal");

  refresh.fulfiller->fulfill();
  drain.wait(wait);
  check(std::holds_alternative<ReceivedWorker>(attempt().wait(wait)) && !failure.kind,
      "unchanged trial still refused after verification");
  n.store.errors[key(code.key)] = {403, "private definition response"};
  auto blocked = std::get<Refusal>(attempt().wait(wait));
  check(blocked.status == 503 && failure.fields(blocked.code) ==
      R"(,"proposalFailure":"storage","storageStatus":403,"refusalCode":"STORAGE_UNAVAILABLE")",
      "lost the definition read status or exposed the response");
}

void trialPlacement(kj::WaitScope& wait) {
  Node n(wait);
  auto code = n.add("site", "one", package("a", n.contents), true);
  n.tenant.outbound = TenantOutbound{"b/guard", "check"};
  n.store.publish(n.tenant);
  Fixture b("b");
  b.add("guard", "first", package("b", b.contents));
  n.store.data.merge(b.store.data);
  n.store.publish(b.tenant);
  auto edit = n.tenant;
  edit.workers.at("site").active->limits.memoryMiB = 256;
  Gateway gateway(n);
  GatewayIngress& ingress = gateway.ingress;
  auto start = [&] {
    auto result = ingress.trial(versionPin(readDefinition(code)), edit).wait(wait);
    return std::move(std::get<ReceivedWorker>(result).placement);
  };
  auto trial = start();
  check(trial && ingress.trialCurrent(*trial) && ingress.verifyTrial(*trial).wait(wait),
      "valid proposal failed the placement check");

  auto silent = n.tenant;
  silent.revision = 2;
  n.store.publish(silent);
  check(ingress.trialCurrent(*trial) && !ingress.verifyTrial(*trial).wait(wait),
      "missed an unannounced revision during rotation");
  n.store.data.erase(key(ManifestKey{"a", 2}));
  // Vary one field in the fake head to check the other fences separately.
  silent = n.tenant;
  silent.status = "deleting";
  n.store.publish(silent);
  check(!ingress.verifyTrial(*trial).wait(wait), "ignored deletion during rotation");
  silent = n.tenant;
  silent.computation[0] = 2;
  n.store.publish(silent);
  check(!ingress.verifyTrial(*trial).wait(wait), "ignored changed computation during rotation");
  n.store.publish(n.tenant);
  auto pause = kj::newPromiseAndFulfiller<void>();
  n.store.delay = key(TenantIdKey{"a", false});
  n.store.gate = &pause.promise;
  auto checking = ingress.verifyTrial(*trial);
  check(!checking.poll(wait) && !n.store.gate, "trial used the resident head after waiting");
  b.tenant.revision = 2;
  n.store.publish(b.tenant);
  n.feed.records[key(ChangeKey{n.feed.b, 2})].revisions = {{"b", 2}};
  n.live.poll(8, false, false).wait(wait);
  n.live.drain().wait(wait);
  pause.fulfiller->fulfill();
  check(!checking.wait(wait) && !ingress.trialCurrent(*trial),
      "late head read ignored a replacement policy");
  trial = start();
  auto reload = kj::newPromiseAndFulfiller<void>();
  n.store.delay = n.hint;
  n.store.gate = &reload.promise;
  n.live.poll(8, false, true).wait(wait);
  auto pending = n.live.drain();
  check(!pending.poll(wait) && !n.store.gate && !ingress.trialCurrent(*trial),
      "pending refresh allowed a new generation");
  reload.fulfiller->fulfill();
  pending.wait(wait);
  check(ingress.trialCurrent(*trial), "rechecking the same revision lost the placement");
  n.bucket.stop();
  auto reads = n.store.reads;
  check(!ingress.trialCurrent(*trial) && !ingress.verifyTrial(*trial).wait(wait) && n.store.reads == reads,
      "stopped node authorized a trial");
}

void poolLimits(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(2, 8, 100, 32, 2500, 10));
  n.tenant.defaultLimits = {13, 192, 23, 41};
  auto& limits = n.tenant.workers.at("site").active->limits;
  limits = {31, 0};
  n.store.publish(n.tenant);
  Gateway gateway(n);
  GatewayIngress& control = gateway.ingress;
  auto cold = n.store.reads;
  check(control.namedLimits("a/site").empty() && n.store.reads == cold,
      "pool accounting loaded a cold Worker");
  check(gateway.send(wait, "/asset/to-worker").status == 204, "failed to prepare Worker");
  auto retained = gateway.worker->takeSource();
  gateway.worker.reset();
  auto reads = n.store.reads;
  auto lists = n.store.directories.size();
  check(control.namedLimits("a/site") == WorkerLimits{31, 192, 23, 41} &&
      control.namedLimits("a/forwarded") == n.tenant.defaultLimits &&
      control.namedLimits("aa/site").empty() && control.namedLimits("a/").empty() &&
      n.store.reads == reads && n.store.directories.size() == lists,
      "pool limits missed a default, crossed tenants or accessed storage");

  n.tenant.revision = 2;
  n.tenant.computation[0] = 2;
  limits = {0, 128};
  n.store.publish(n.tenant);
  n.live.poll(8, false, true).wait(wait);
  n.live.drain().wait(wait);
  check(control.namedLimits("a/site") == WorkerLimits{13, 128, 23, 41} &&
      retained->bound().limits == WorkerLimits{31, 192, 23, 41}, "a stale view changed the new limits");
  n.store.publish(active("b"));
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("b").wait(wait)) &&
      control.namedLimits("a/site").empty(), "pool retained an evicted Worker");
}

void residentSecrets(kj::WaitScope& wait) {
  SealedSecret seal{"aaaaaaaaaaaa", {std::string(16, 'A'), std::string(24, 'A'), 19}};
  SecretIdentity identity{"a", "site", "CONFIG"};
  auto m = active("a");
  m.workers["site"].secrets = {{"CONFIG", seal}, {"OTHER", seal}};
  m.workers["backup"].secrets["CONFIG"] = seal;
  ResidentSecrets secrets;
  auto rotated = seal;
  rotated.value.ciphertext[0] = 'B';
  secrets.opened(m, {"aa", "site", "CONFIG"}, seal, "wrong tenant");
  secrets.opened(m, {"a", "absent", "CONFIG"}, seal, "wrong worker");
  secrets.opened(m, {"a", "site", "MISSING"}, seal, "wrong name");
  secrets.opened(m, identity, rotated, "wrong ciphertext");
  secrets.opened(m, identity, seal, "");
  check(!secrets.revision() && secrets.current().empty(), "credited an unknown seal");
  secrets.opened(m, identity, seal, "shared");
  secrets.opened(m, identity, seal, "shared");
  secrets.opened(m, {"a", "backup", "CONFIG"}, seal, "shared");
  secrets.opened(m, {"a", "site", "OTHER"}, seal, "different");
  auto other = m;
  other.tenantId = "aa";
  secrets.opened(other, {"aa", "site", "CONFIG"}, seal, "shared");
  check(secrets.revision() == 3 && secrets.redactions() ==
      std::vector<std::string>{"different", "shared", "shared"}, "lost a tenant or double counted a value");
  bool refused = false;
  try {
    secrets.opened(m, identity, seal, "conflict");
  } catch (const kj::Exception& e) {
    std::string message = e.getDescription().cStr();
    refused = message.find("conflict") == std::string::npos && message.find("shared") == std::string::npos;
  }
  check(refused, "inconsistent opening accepted or disclosed");
  auto next = m;
  ++next.revision;
  next.workers.at("site").secrets.at("CONFIG") = rotated;
  next.workers.at("site").secrets.at("OTHER").keyFingerprint[0] = 'b';
  secrets.replaced(m, next);
  check(secrets.revision() == 4 && secrets.current().at("a") == std::set<std::string>{"shared"},
      "removed an unchanged alias or kept a changed key");
  secrets.opened(next, identity, rotated, "replacement");
  m = next;
  next.workers.erase("backup");
  secrets.replaced(m, next);
  check(secrets.revision() == 6 && secrets.current().at("a") == std::set<std::string>{"replacement"},
      "retained a removed Worker or lost its sibling");
  secrets.forget("a");
  secrets.forget("a");
  check(secrets.revision() == 7 && secrets.current() == ResidentSecrets::Values{{"aa", {"shared"}}},
      "retirement crossed tenant boundaries");

  Node n(wait, fixtureLimits(2, 8, 100, 32, 2500, 10));
  auto code = n.add("site", "one", package("a", n.contents), true, "main.js", {}, {"CONFIG"});
  auto& site = n.tenant.workers.at("site");
  site.secrets["CONFIG"] = seal;
  n.store.publish(n.tenant);
  auto pin = versionPin(readDefinition(code));
  auto pins = std::make_shared<VersionPins>(VersionPins{{pin.workerId, pin}});
  bool available = false;
  auto open = [&](const SecretIdentity& id, const SealedSecret& object) -> std::optional<std::string> {
    check(id.tenantId == "a" && id.worker == "site" && id.name == "CONFIG", "wrong opening");
    if (!available) return {};
    return object == seal ? "original" : "replacement";
  };
  Gateway gateway(n.live, open);
  GatewayIngress& ingress = gateway.ingress;
  const auto& current = ingress.currentSecrets();
  check(gateway.send(wait, "/asset/to-worker").status == 503 && !current.revision(),
      "failed opening became current");
  available = true;
  check(std::holds_alternative<ReceivedWorker>(ingress.trial(pin, n.tenant).wait(wait)) &&
      current.current().empty(), "a private trial populated the installed view");
  check(gateway.send(wait, "/asset/to-worker").status == 204 && current.revision() == 1 &&
      current.current().at("a").contains("original"), "missing authenticated ingress value");
  auto retained = gateway.worker->takeSource();
  gateway.worker.reset();
  auto refresh = [&] {
    n.live.poll(8, false, true).wait(wait);
    n.live.drain().wait(wait);
  };
  auto publish = [&] {
    ++n.tenant.revision;
    ++n.tenant.computation[0];
    n.store.publish(n.tenant);
    refresh();
    auto ticket = n.live.consumers().current("a");
    check(ticket && ticket->revision->view()->manifest.revision == n.tenant.revision,
        "did not install replacement");
  };
  publish();
  check(current.revision() == 1 && current.current().at("a").contains("original"),
      "unrelated publication discarded redactions");
  site.secrets.at("CONFIG") = rotated;
  publish();
  auto late = n.live.trackSecrets(open);
  check(late(identity, seal) == "original" && current.current().empty() && current.revision() == 2 &&
      retained->bound().secrets.at("CONFIG") == "original", "mixed live and admitted secrets");
  check(std::holds_alternative<ReceivedWorker>(ingress.receive(pin.workerId, pins).wait(wait)) &&
      current.current().at("a").contains("replacement"), "peer opening missed the dictionary");
  n.store.publish(active("b"));
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("b").wait(wait)) &&
      !n.live.consumers().current("a") && late(identity, rotated) == "replacement" &&
      current.current().empty(), "late opening restored an evicted tenant");
  check(gateway.send(wait, "/asset/to-worker").status == 204 &&
      current.current().at("a").contains("replacement"), "reloaded tenant has no redactions");
  n.store.data[key(TenantIdKey{"a", true})] = encodeDeletion(TenantDeletion{"a", 1});
  refresh();
  check(!n.live.consumers().current("a") && current.current().empty(),
      "confirmed withdrawal retained current values");
}

void trialRecords(kj::WaitScope& wait) {
  Fixture f;
  auto pin = versionPin(readDefinition(f.add("site", "new", package("a", f.contents))));
  auto& m = f.tenant;
  m.revision = 9999999998ull;
  m.workers.at("site").versions.at("new").uploadedRevision = m.revision + 1;
  m.workers.at("site").active->limits = {47, 256};
  m.workers.at("site").routes = {{"*", "/a"}};
  auto bytes = ActivationTrial::encode(pin, 60000, m, {});
  auto split = bytes.find('\n');
  auto header = bytes.substr(0, split);
  auto view = bytes.substr(split + 1);
  auto wire = m;
  ++wire.revision;
  check(view == encodeManifest(wire, {}) && header.find("9999999998") != header.npos &&
      header.find("versionId") == header.npos, "trial rewrote the manifest or rounded the base");
  struct Input final: kj::AsyncInputStream {
    std::string_view text;
    size_t chunk;
    Input(std::string_view text, size_t chunk): text(text), chunk(chunk) {}
    kj::Promise<size_t> tryRead(void* into, size_t, size_t max) override {
      check(max > 0, "trial reader stalled at its limit");
      auto count = std::min({text.size(), chunk, max});
      text.copy(static_cast<char*>(into), count);
      text.remove_prefix(count);
      return count;
    }
  };
  auto read = [&](const std::string& text, size_t budget, size_t chunk = 8192) {
    Input input(text, chunk);
    return readTrial(input, budget).wait(wait);
  };
  auto bad = [&](const std::string& text, TrialInputError error = TrialInputError::INVALID) {
    check(std::get<TrialInputError>(read(text, view.size() + 128)) == error, "wrong trial rejection");
  };
  auto exact = header + std::string(8191 - header.size(), ' ');
  for (auto chunk: {1, 17, 8191, 8192}) {
    auto got = std::get<ActivationTrial>(read(exact + "\n" + view, view.size(), chunk));
    check(got.edit == m && got.target == pin && got.timeoutMs == 60000 && got.routed, "changed trial view");
  }
  check(std::get<TrialInputError>(read(bytes, view.size() - 1)) == TrialInputError::TOO_LARGE,
      "short header lent space to a large manifest");
  bad(exact + " \n{}", TrialInputError::TOO_LARGE);
  bad(exact + " ", TrialInputError::TOO_LARGE);
  bad(header);
  bad(bytes + "\n");
  bad(bytes + " ");
  bad("not-json\n" + view);
  bad("{\"timeoutMs\":1," + bytes.substr(1));
  bad("{\"routed\":false," + bytes.substr(1));
  auto replace = [&](std::string from, std::string to) {
    auto changed = bytes;
    changed.replace(header.find(from), from.size(), to);
    bad(changed);
  };
  replace("60000", "60001");
  replace("60000", "0");
  replace("60000", "1.00000000000000001");
  replace("60000", "4294967297");
  replace("9999999998", "9999999997");
  replace("9999999998", "18446744073709551615");
  replace("9999999998", "0");
  replace("\"revision\"", "\"timeoutMs\"");
  replace("a/site", "aa/site");
  replace("a/site", "a/missing");
  replace("a/site", "a/site\\u0000bad");
  replace(pin.contentHash, "bad");
  replace(pin.contentHash, std::string(64, 'G'));
  auto refuse = [&](VersionPin target, Manifest edit) {
    try { ActivationTrial::encode(target, 1, edit, {}); }
    catch (const kj::Exception&) { return; }
    catch (const std::exception&) { return; }
    throw std::runtime_error("sent trial for a different pointer");
  };
  auto other = pin;
  other.versionId = "different";
  refuse(other, m);
  other = pin;
  other.definitionHash = other.contentHash;
  refuse(other, m);
  auto changed = m;
  changed.revision = UINT64_MAX;
  refuse(pin, changed);
  changed = m;
  changed.workers.at("site").active.reset();
  refuse(pin, changed);
  m.workers.at("site").routes.clear();
  auto plain = ActivationTrial::encode(pin, 1, m, {});
  auto unrouted = std::get<ActivationTrial>(read(plain, view.size()));
  check(!unrouted.routed && unrouted.timeoutMs == 1, "invented a route or lost the deadline");
}

void trialSources(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(3, 8, 100, 32, 2500, 10));
  n.tenant.defaultLimits = {11, 128, 31, 53};
  n.tenant.outbound = TenantOutbound{"b/guard", "allow"};
  n.store.publish(n.tenant);
  Fixture b("b");
  b.add("guard", "current", package("b", b.contents));
  n.store.data.merge(b.store.data);
  n.store.publish(b.tenant);
  auto old = std::get<Tenant>(n.live.tenants().byId("a").wait(wait));
  auto ticket = n.live.consumers().current("a");
  auto stored = n.store.reads;
  Fixture trial("a", "export default { fetch() { return new Response('test'); } }");
  auto dir = package("a", trial.contents);
  auto site = trial.add("site", "new", dir, false, "main.js", "a/next");
  auto child = trial.add("next", "second", dir);
  n.store.data.merge(trial.store.data);
  auto proposed = n.tenant;
  for (auto& [name, source]: trial.tenant.workers) {
    auto& w = proposed.workers[name];
    w.active = source.active;
    w.versions[w.active->versionId] = {source.active->definitionHash, 2};
  }
  proposed.workers.at("site").active->limits = {29, 256};
  auto pin = versionPin(readDefinition(site));
  Gateway gateway(n);
  GatewayIngress& control = gateway.ingress;
  check(control.manifestReadBudget() == ManifestLimits{}.encodedBytes, "trial lost manifest read limit");
  auto prepare = [&](Manifest m, VersionPin p) { return control.trial(std::move(p), std::move(m)); };
  auto refused = [&](Manifest m, VersionPin p) {
    return std::get<Refusal>(prepare(std::move(m), p).wait(wait));
  };
  auto unchanged = [&] {
    check(ticket == n.live.consumers().current("a") && n.live.tenants().isCurrent(old) &&
        *old->manifest.workers.at("site").active == *n.tenant.workers.at("site").active &&
        !old->manifest.workers.contains("next") && !ticket->revision->content(site.key) &&
        !ticket->revision->version("site", "new"),
        "trial published an edit or changed placement");
  };
  auto provider = key(TenantIdKey{"b", false});
  auto bad = proposed;
  bad.computation[0] ^= 1;
  check(refused(bad, pin).status == 400, "wrong trial computation");
  bad = proposed;
  bad.status = "deleting";
  refused(bad, pin);
  bad = proposed;
  bad.outbound.reset();
  refused(bad, pin);
  bad = proposed;
  bad.workers.at("site").versions.at("new").uploadedRevision = 3;
  refused(bad, pin);
  auto wrong = pin;
  wrong.workerId = "aa/site";
  refused(proposed, wrong);
  wrong = pin;
  wrong.definitionHash = child.key.hash;
  refused(proposed, wrong);
  check(n.store.reads == stored, "followed content for an invalid proposal");
  unchanged();

  auto pause = kj::newPromiseAndFulfiller<void>();
  n.store.delay = provider;
  n.store.gate = &pause.promise;
  auto pending = prepare(proposed, pin);
  check(!pending.poll(wait) && !n.store.gate && n.store.reads.at(key(site.key)) == 1 &&
      n.store.reads.at(key(child.key)) == 1 && n.store.reads.at(key(dir.key)) == 1 &&
      !n.store.reads.contains(key(trial.script.key)),
      "trial did not share verified objects or wait for its provider");
  unchanged();
  auto lists = n.store.directories.size();
  pause.fulfiller->fulfill();
  auto admitted = std::get<ReceivedWorker>(pending.wait(wait));
  check(n.store.directories.size() > lists && n.store.directories.back() == manifestsPrefix("a"),
      "trial skipped final tenant listing");
  auto& worker = *admitted.source;
  auto follow = worker.binding(versionPin(readDefinition(child)), false);
  check(admitted.placement &&
      control.namedLimits("a/site") == n.tenant.defaultLimits &&
      worker.tenant() != old && worker.tenant()->manifest.revision == 1 &&
      worker.tenant()->manifest.computation == old->manifest.computation &&
      worker.bound().pin == pin && worker.bound().limits == WorkerLimits{29, 256, 31, 53} &&
      worker.attached() && worker.outbound()->definition("b/guard").versionId == "current" &&
      follow && follow->source && follow->source->bound().limits == n.tenant.defaultLimits &&
      loaderPayload(wait, worker) == packageSource(packageJson(trial.contents), {{trial.script.key.hash, trial.script.bytes}}),
      "trial lost private code, dependency or activation limits");
  admitted.placement.reset();
  unchanged();
  wrong = pin;
  wrong.contentHash = n.script.key.hash;
  auto packageReads = n.store.reads.at(key(dir.key));
  TrialDiagnostic failure;
  auto mismatch = control.trial(wrong, proposed, &failure).wait(wait);
  check(std::get<Refusal>(mismatch).status == 400 &&
      failure.fields() == R"(,"proposalFailure":"version-mismatch")" && n.store.reads.at(key(dir.key)) == packageReads,
      "trial followed a mismatched package");
  // A lost module shows when the trial's isolate asks for its code.
  for (auto& object: {site, dir}) {
    auto name = key(object.key);
    n.store.data.erase(name);
    refused(proposed, pin);
    n.store.data[name] = object.bytes;
    n.store.data[name].back() ^= 1;
    refused(proposed, pin);
    n.store.put(object);
  }
  unchanged();

  // No hint or change entry announces this deletion. It lands while the
  // node is resolving the policy, after selection of the active base.
  auto gate = kj::newPromiseAndFulfiller<void>();
  n.store.publish(active("c"));
  n.live.tenants().pin(old);
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("c").wait(wait)) &&
      !n.live.consumers().current("b"), "provider was not evicted");
  n.live.tenants().unpin("a");
  n.store.delay = provider;
  n.store.gate = &gate.promise;
  auto outcome = prepare(proposed, pin);
  check(!outcome.poll(wait) && !n.store.gate, "trial reused an evicted provider");
  auto gone = n.tenant;
  gone.status = "deleting";
  gone.computation[0] = 2;
  gone.revision = 2;
  n.store.publish(gone);
  gate.fulfiller->fulfill();
  auto error = std::get<Refusal>(outcome.wait(wait));
  check(error.code == "STORAGE_UNAVAILABLE" && error.retryable, "stale trial returned a verdict");
  unchanged();

  // Refresh and trial waits are independent. A pending refresh keeps
  // even a still-resident caller from proving the base is current.
  Node refreshing(wait);
  refreshing.store.put(site);
  refreshing.store.put(child);
  refreshing.store.put(dir);
  refreshing.store.put(trial.script);
  auto local = proposed;
  local.outbound.reset();
  local.defaultLimits = refreshing.tenant.defaultLimits;
  refreshing.live.tenants().byId("a").wait(wait);
  auto blocked = kj::newPromiseAndFulfiller<void>();
  refreshing.store.delay = refreshing.hint;
  refreshing.store.gate = &blocked.promise;
  refreshing.feed.gapA = true;
  refreshing.live.poll(8, false, false).wait(wait);
  auto drain = refreshing.live.drain();
  check(!drain.poll(wait) && !refreshing.store.gate && !refreshing.live.deployment().trialReady("a", 1),
      "trial fixture missed refresh");
  auto tryLocal = [&] { return refreshing.live.trial(pin, local, {7, 64}, {}); };
  auto delayed = tryLocal();
  check(delayed.poll(wait) && std::holds_alternative<Refusal>(delayed.wait(wait)) &&
      !refreshing.store.reads.contains(key(site.key)), "pending refresh allowed a trial");
  blocked.fulfiller->fulfill();
  drain.wait(wait);
  check(std::holds_alternative<ReceivedWorker>(tryLocal().wait(wait)), "verified refresh still blocked trial");

  // The creation notice can arrive while the first trial reads its definition.
  auto definitionRead = kj::newPromiseAndFulfiller<void>();
  refreshing.store.delay = key(site.key);
  refreshing.store.gate = &definitionRead.promise;
  auto reading = tryLocal();
  check(!reading.poll(wait) && !refreshing.store.gate, "trial did not wait for its definition");
  auto checks = refreshing.store.reads.at(refreshing.hint);
  refreshing.feed.records[key(ChangeKey{refreshing.feed.b, 2})].revisions = {{"a", 1}};
  refreshing.live.poll(8, false, false).wait(wait);
  refreshing.live.drain().wait(wait);
  check(refreshing.store.reads.at(refreshing.hint) > checks && refreshing.report().took({refreshing.feed.b, 2}, "a"),
      "creation notice did not refresh the trial base");
  definitionRead.fulfiller->fulfill();
  check(std::holds_alternative<ReceivedWorker>(reading.wait(wait)), "unchanged refresh refused a reading trial");

  auto stall = kj::newPromiseAndFulfiller<void>();
  refreshing.store.delay = key(dir.key);
  refreshing.store.gate = &stall.promise;
  auto last = tryLocal();
  check(!last.poll(wait) && !refreshing.store.gate, "missing delayed trial content");
  refreshing.bucket.stop();
  stall.fulfiller->fulfill();
  check(std::holds_alternative<Refusal>(last.wait(wait)), "trial went on after node stop");
}

void detachedActorSource(kj::WaitScope& wait) {
  for (bool attached: {false, true}) {
    Node n(wait);
    n.tenant.privateNetwork = true;
    VersionDefinition actor;
    actor.versionId = "live";
    actor.mainModule = "main.js";
    actor.compatibilityDate = "2025-01-01";
    actor.contentHash = package("a", n.contents).key.hash;
    actor.assets = true;
    actor.assetsNotFoundHandling = "none";
    actor.declaredClasses = {"Owner"};
    auto code = definition("a", "actor", actor);
    n.store.put(code);
    auto& w = n.tenant.workers["actor"];
    w.versions["live"] = {code.key.hash, 1};
    w.active = ManifestPointer{"live", code.key.hash, {}};
    const std::string ns(64, 'a');
    w.namespaces["Owner"] = {ns, 1, "active", 1024};
    n.store.data[key(NamespaceKey{ns, false})] = encodeRegistration({ns, "a", NamespaceRegistration::CLASS, 1024, 1});
    Fixture b("b");
    if (attached) {
      n.tenant.outbound = TenantOutbound{"b/policy", "authorize"};
      b.add("policy", "first", package("b", b.contents));
      n.store.data.merge(b.store.data);
      n.store.publish(b.tenant);
    }
    n.store.publish(n.tenant);
    Gateway gateway(n);
    auto source = [&] { return gateway.ingress.actorSource("a/actor", "live"); };
    check(!source(), "cold actor borrowed an unrelated tenant");
    auto initial = std::get<RuntimeRequest>(n.route(wait)).views().source;
    auto& dispatch = n.live.dispatch();
    data::Object object{ns, std::string(64, 'e')};
    data::Shard shard{ns, data::shardOf(object.objectId, 1024)};
    data::Term term{3};
    auto owner = std::get<NamespaceOwner>(dispatch.adopt(shard, term,
        dispatch.beginGrant(shard, term), [] { return true; }).wait(wait));
    auto alarm = [&] { return dispatch.alarm(owner, shard, term, object, "a"); };
    auto forwarded = [&] {
      return dispatch.forwarded(owner, shard, term, object, owner.deployment(), &*owner.version);
    };
    check(owner.version && alarm() && forwarded(), "missing initial dispatch authority");
    auto checks = n.store.reads.at(n.hint);
    n.source.now = 10;
    n.live.recheckDue().wait(wait);
    n.live.drain().wait(wait);
    check(n.store.reads.at(n.hint) > checks, "missed resident recheck");
    check(alarm() && forwarded() && n.live.tenants().isCurrent(initial),
        "unchanged recheck refused an alarm or forwarded call");

    // Losing a hostname proof changes the view even at the same revision.
    n.store.data[key(HostnameKey{n.host, 8})] = encodeClaim({n.host, "b", "02", 8});
    n.source.now = 20;
    n.live.recheckDue().wait(wait);
    n.live.drain().wait(wait);
    auto changed = std::get<Tenant>(n.live.tenants().byId("a").wait(wait));
    check(!alarm() && !forwarded() && !n.live.tenants().isCurrent(initial) && changed->verified.empty(),
        "lost hostname proof kept the old view current");
    dispatch.release(shard, term);
    auto reads = n.store.reads;
    auto selected = source();
    check(selected && selected->tenant()->manifest.privateNetwork && !selected->needsPolicy() &&
        bool(selected->attached()) == attached && !gateway.ingress.actorSource("a/actor", "other") &&
        !gateway.ingress.actorSource("a/site", "one") && n.store.reads == reads,
        "detached operation lost its Worker, grant or required policy");
    if (attached) {
      auto target = selected->policyTarget(*selected->attached());
      check(target && target->source->version().workerId == "b/policy", "wrong detached policy");
      b.tenant.revision = 2;
      b.tenant.computation[0] = 2;
      b.tenant.status = "deleting";
      n.store.publish(b.tenant);
      n.feed.records[key(ChangeKey{n.feed.b, 2})].revisions = {{"b", 2}};
      n.live.poll(8, false, false).wait(wait);
      n.live.drain().wait(wait);
      check(!source(), "withdrawn policy allowed direct egress");
    }
  }
}

void policySources(kj::WaitScope& wait) {
  Node n(wait);
  n.tenant.outbound = TenantOutbound{"b/policy", "authorize", R"({"mode":"check"})"};
  n.store.publish(n.tenant);
  Fixture b("b");
  b.tenant.privateNetwork = true;
  b.tenant.defaultLimits = {17, 128, 53, 41};
  b.tenant.outbound = TenantOutbound{"c/guard", "inspect"};
  auto dir = package("b", b.contents);
  auto policy = b.add("policy", "first", dir, false, "main.js", "b/helper");
  auto helper = b.add("helper", "only", dir);
  b.add("extra", "unrelated", dir);
  n.store.data.merge(b.store.data);
  n.store.publish(b.tenant);
  Fixture c("c");
  auto code = package("c", c.contents);
  VersionDefinition protectedGuard;
  protectedGuard.versionId = "fixed";
  protectedGuard.mainModule = "main.js";
  protectedGuard.compatibilityDate = "2025-01-01";
  protectedGuard.contentHash = code.key.hash;
  protectedGuard.secrets = {"CONFIG"};
  auto guard = definition("c", "guard", protectedGuard);
  c.store.put(code);
  c.store.put(guard);
  auto& w = c.tenant.workers["guard"];
  w.active = ManifestPointer{"fixed", guard.key.hash, {}};
  w.versions["fixed"] = {guard.key.hash, 1};
  w.secrets["CONFIG"] = {"aaaaaaaaaaaa", {std::string(16, 'A'), std::string(24, 'A'), 19}};
  n.store.data.merge(c.store.data);
  n.store.publish(c.tenant);
  auto third = key(TenantIdKey{"c", false});
  Gateway gateway(n);
  auto caller = [&] {
    check(gateway.send(wait, "/asset/to-worker").status == 204, "refused policy caller");
    auto source = gateway.worker->takeSource();
    gateway.worker.reset();
    return source;
  };
  auto first = caller();
  check(first->attached() && !first->needsPolicy() && first->attached()->config == *n.tenant.outbound &&
      first->attached()->revision == n.tenant.revision && !first->tenant()->manifest.privateNetwork &&
      first->attached()->environmentNames == std::set<std::string>{"mode", OUTBOUND_SOURCE_BINDING},
      "lost caller attachment or overlaid provider grant");

  // Replace the provider before the first request sends its fetch.
  b.tenant.revision = 2;
  b.tenant.computation[0] = 2;
  b.tenant.privateNetwork = false;
  b.add("policy", "second", dir);
  n.store.data.merge(b.store.data);
  n.store.publish(b.tenant);
  n.feed.records[key(ChangeKey{n.feed.b, 2})].revisions = {{"b", 2}};
  n.live.poll(8, false, false).wait(wait);
  n.live.drain().wait(wait);
  auto next = caller();
  auto reads = n.store.reads;
  auto old = first->policyTarget(*first->attached());
  check(next->attached() && !next->policyTarget(*first->attached()) && !first->policyTarget(*next->attached()),
      "swapped two identical attachments");
  auto fresh = next->policyTarget(*next->attached());
  auto helperPin = versionPin(readDefinition(helper));
  VersionPins expected{{"b/policy", versionPin(readDefinition(policy))}, {"b/helper", helperPin}};
  check(old && old->source && old->pins && *old->pins == expected &&
      old->source->tenant()->manifest.privateNetwork && old->source->bound().limits == b.tenant.defaultLimits &&
      old->source->version().versionId == "first" && old->source->tenant()->manifest.revision == 1 &&
      !old->source->attached() && !first->binding(helperPin, false) &&
      fresh && fresh->pins && fresh->pins->size() == 1 && fresh->source->version().versionId == "second" &&
      !fresh->source->tenant()->manifest.privateNetwork && fresh->source->tenant()->manifest.revision == 2 &&
      n.store.reads == reads && !reads.contains(third), "mixed policy versions, pins or grants");
  auto denied = [](const GatewayIngress::PreparedBinding& result, std::string code) {
    auto error = std::get_if<Refusal>(&result);
    return error && error->code == code && error->status == (code == "LEASE_EXPIRED" ? 410 : 503) &&
        error->retryable == (code == "STORAGE_UNAVAILABLE");
  };
  auto late = old->source->binding(helperPin, false);
  check(late && late->source && late->source->needsPolicy() && !late->source->attached() &&
      denied(gateway.ingress.bindPolicyUntil(late->source, gateway.timer, monotonicTimeMs() + 5000).wait(wait),
          "STORAGE_UNAVAILABLE"),
      "linked an obsolete caller to the provider");

  // A policy's own fetch does not recurse. Its ordinary Service Binding
  // must resolve the provider tenant's policy before running.
  Node chain(wait);
  chain.tenant.outbound = n.tenant.outbound;
  chain.store.publish(chain.tenant);
  chain.store.data.insert(n.store.data.begin(), n.store.data.end());
  chain.store.data.erase(key(ManifestKey{"b", 2}));
  Gateway nested(chain);
  check(nested.send(wait, "/asset/to-worker").status == 204 && !chain.store.reads.contains(third),
      "resolved a policy recursively");
  auto app = nested.worker->takeSource();
  auto target = app->policyTarget(*app->attached());
  check(target && target->source, "missing nested policy");
  auto service = target->source->binding(helperPin, false);
  check(service && service->source && service->source->needsPolicy(), "policy exemption reached a service");
  auto resolve = [&](double deadline, std::shared_ptr<RequestLease> caller = {}) {
    return nested.ingress.bindPolicyUntil(service->source, nested.timer, deadline, std::move(caller));
  };
  check(denied(resolve(monotonicTimeMs() - 1).wait(wait), "LEASE_EXPIRED") &&
      denied(resolve(1e20).wait(wait), "LEASE_EXPIRED") &&
      !chain.store.reads.contains(third), "expired policy call reached the bucket");
  auto canceled = std::make_shared<RequestLease>(nested.timer);
  canceled->close();
  check(denied(resolve(monotonicTimeMs() + 5000, canceled).wait(wait), "LEASE_EXPIRED") &&
      !chain.store.reads.contains(third), "closed caller looked up another tenant");
  // A shared lookup can be canceled before its first GET. Observe the
  // start itself, and expiry between a ready result and its delivery.
  struct Probe final: GatewayIngress {
    unsigned calls = 0;
    std::shared_ptr<RequestLease> parent;
    kj::Promise<PreparedBinding> bindPolicy(std::shared_ptr<const WorkerSource> child) override {
      ++calls;
      parent->startFixed(0 * kj::SECONDS);
      return PreparedBinding{std::move(child)};
    }
    std::shared_ptr<const WorkerSource> actorSource(
        const std::string&, const std::string&) override { KJ_UNREACHABLE; }
    const RuntimeConsumers& installedRuntime() const override { KJ_UNREACHABLE; }
    const ResidentSecrets& currentSecrets() const override { KJ_UNREACHABLE; }
    DeploymentStatus deploymentStatus(bool) const override { KJ_UNREACHABLE; }
    std::optional<std::string> memberDeployment(size_t) const override { KJ_UNREACHABLE; }
    uint64_t manifestReadBudget() const override { KJ_UNREACHABLE; }
    kj::Promise<Received> trial(VersionPin, Manifest, TrialDiagnostic*) override { KJ_UNREACHABLE; }
    bool trialCurrent(const PendingPlacement&) const override { KJ_UNREACHABLE; }
    kj::Promise<bool> verifyTrial(const PendingPlacement&) override { KJ_UNREACHABLE; }
    kj::Promise<Received> receive(std::string, SharedVersionPins) override { KJ_UNREACHABLE; }
    kj::Promise<Resolution> resolve(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&, double) override { KJ_UNREACHABLE; }
  } probe;
  probe.parent = std::make_shared<RequestLease>(nested.timer);
  auto run = [&](auto caller) {
    return probe.bindPolicyUntil(service->source, nested.timer, monotonicTimeMs() + 5000, caller).wait(wait);
  };
  check(denied(run(canceled), "LEASE_EXPIRED") && !probe.calls, "started a lookup for a closed caller");
  check(denied(run(probe.parent), "LEASE_EXPIRED") && probe.calls == 1, "delivered after caller expiry");

  auto pause = kj::newPromiseAndFulfiller<void>();
  chain.store.delay = third;
  chain.store.gate = &pause.promise;
  auto pending = resolve(monotonicTimeMs() + 5000);
  check(!pending.poll(wait) && !chain.store.gate, "missing dependency wait");
  auto callerLease = std::make_shared<RequestLease>(nested.timer);
  auto abandoned = resolve(monotonicTimeMs() + 5000, callerLease);
  check(!abandoned.poll(wait), "service call did not join a pending lookup");
  callerLease->abandon();
  check(abandoned.poll(wait) && denied(abandoned.wait(wait), "LEASE_EXPIRED") &&
      !pending.poll(wait), "disconnect lost the other policy waiter");
  nested.timer.advanceTo(nested.timer.now() + 6 * kj::SECONDS);
  check(pending.poll(wait) && denied(pending.wait(wait), "LEASE_EXPIRED"), "late dependency allowed dispatch");
  pause.fulfiller->fulfill();
  check(denied(resolve(monotonicTimeMs() + 5000).wait(wait), "WORKER_INVALID"),
      "missing provider secret reached the service");
  unsigned opens = 0;
  auto value = chain.live.bindPolicy(service->source, {7, 128}, [&](const auto& id, const auto&) {
    ++opens;
    check(id.tenantId == "c" && id.worker == "guard" && id.name == "CONFIG", "wrong secret identity");
    return std::string("guard value");
  }).wait(wait);
  auto ready = std::get<std::shared_ptr<const WorkerSource>>(value);
  check(opens == 1 && ready && ready->attached(), "provider secret was not opened exactly once");
  check(chain.live.currentSecrets().current() == ResidentSecrets::Values{{"c", {"guard value"}}},
      "provider secret charged to the caller or dropped");
  auto selected = ready->policyTarget(*ready->attached());
  check(ready && !ready->needsPolicy() && ready->attached() && ready->attached()->config == *b.tenant.outbound &&
      ready->tenant() == service->source->tenant() && &ready->version() == service->version.get() &&
      ready->bound().pin == helperPin && service->source->needsPolicy() &&
      selected && selected->source->bound().pin == versionPin(readDefinition(guard)) &&
      selected->source->bound().secrets.at("CONFIG") == "guard value" &&
      denied(nested.ingress.bindPolicy(ready).wait(wait), "STORAGE_UNAVAILABLE"),
      "service lost its selected version or replaced its policy");
  chain.bucket.stop();
  check(denied(resolve(monotonicTimeMs() + 5000).wait(wait), "STORAGE_UNAVAILABLE"),
      "stopped catalog allowed a policy lookup");

  Node self(wait);
  auto local = package("a", self.contents);
  self.add("guard", "check", local, true, "main.js", "a/site");
  self.tenant.outbound = TenantOutbound{"a/guard"};
  self.store.publish(self.tenant);
  Gateway same(self);
  check(same.send(wait, "/asset/to-worker").status == 204, "missing same-tenant caller");
  auto own = same.worker->takeSource();
  auto direct = own->policyTarget(*own->attached());
  check(direct && direct->source, "missing same-tenant policy");
  auto bound = direct->source->binding(own->bound().pin, false);
  check(bound && bound->source && !bound->source->needsPolicy() && bound->source->attached() &&
      bound->source->outbound() == own->outbound() && direct->source->tenant() == own->tenant(),
      "same-tenant binding lost its own policy");

  auto invalid = [&](RuntimeClosure bad) {
    try {
      service->source->withPolicy(std::move(bad));
    } catch (const kj::Exception&) {
      return;
    }
    check(false, "accepted a foreign or incomplete policy closure");
  };
  auto incomplete = *ready->outbound();
  incomplete.workers.clear();
  invalid(std::move(incomplete));
  auto foreign = *ready->outbound();
  foreign.revision = own->outbound()->revision;
  invalid(std::move(foreign));
  auto mixed = std::make_shared<RuntimeClosure>(*own->outbound());
  mixed->revision = std::make_shared<const RuntimeRevision>(std::make_shared<LoadedTenant>(*own->tenant()));
  try {
    WorkerSource swapped(own->outbound(), own->bound().pin, mixed);
  } catch (const kj::Exception&) {
    return;
  }
  check(false, "mixed two views of the same policy tenant");
}

void peerSources(kj::WaitScope& wait) {
  Node n(wait, fixtureLimits(3, 8, 100, 32, 2500, 10));
  n.tenant.defaultLimits = {8, 128, 17, 20};
  n.tenant.outbound = TenantOutbound{"b/policy"};
  n.store.publish(n.tenant);
  Fixture provider("b");
  provider.add("policy", "live", package("b", provider.contents));
  n.store.data.merge(provider.store.data);
  n.store.publish(provider.tenant);
  n.store.publish(active("c"));

  // The receiver is behind. Neither definition has reached its manifest.
  // Exercise an actual cycle, a shared package, duplicated asset bytes
  // and an unrelated pin belonging to an earlier caller.
  Fixture sent("a", "export default {fetch(){}}");
  sent.asset = module("a", "private asset");
  sent.store.put(sent.asset);
  sent.withAssets();
  auto dir = package("a", sent.contents);
  auto first = sent.add("first", "new", dir, true, "main.js", "a/second");
  auto second = sent.add("second", "future", dir, true, "main.js", "a/first");
  auto unused = sent.add("other", "caller", dir, true);
  auto locks = std::make_shared<VersionPins>();
  for (auto* object: {&first, &second, &unused}) {
    auto pin = versionPin(readDefinition(*object));
    locks->emplace(pin.workerId, pin);
  }
  n.store.data.merge(sent.store.data);
  Gateway gateway(n);
  GatewayIngress& receiver = gateway.ingress;
  auto receive = [&] { return receiver.receive("a/first", locks); };
  auto refused = [&](auto promise, std::string code) {
    auto result = promise.wait(wait);
    auto error = std::get_if<Refusal>(&result);
    check(error && error->code == code && error->status == (code == "VERSION_UNAVAILABLE" ? 409 : 503) &&
        error->retryable == (error->status == 503), "wrong peer refusal");
  };
  auto count = [&](const CodeObject& obj) { return n.store.reads[key(obj.key)]; };
  auto pause = kj::newPromiseAndFulfiller<void>();
  n.store.delay = key(dir.key);
  n.store.gate = &pause.promise;
  auto pending = receive();
  check(!pending.poll(wait) && !n.store.gate && count(first) == 1 && !count(second) && !count(sent.asset) &&
      !count(sent.script) && !count(unused), "read before verifying pinned parent");
  auto full = [&] {
    return std::get<LookupError>(n.live.tenants().byId("c").wait(wait)) == LookupError::CACHE_FULL;
  };
  check(full(), "peer did not retain the receiving tenant and policy while loading");
  pause.fulfiller->fulfill();
  auto accepted = std::get<ReceivedWorker>(pending.wait(wait));
  auto source = accepted.source;
  check(accepted.placement && full() && count(first) == 1 && count(second) == 1 && count(dir) == 1 &&
      !count(sent.asset) && !count(sent.script) && !count(unused), "wrong peer read set");
  auto local = n.live.consumers().current("a")->revision;
  check(!local->view()->manifest.workers.contains("first") && !local->version("second", "future") &&
      !local->content(first.key) && source->bound().limits == n.tenant.defaultLimits &&
      source->outbound() && source->outbound()->definition("b/policy").versionId == "live" &&
      source->plainDispatch(8, 128).selection.contains(second.key.hash) &&
      source->version().definitionHash == first.key.hash, "peer installed locks or mixed receiver inputs");
  accepted.placement.reset();
  check(std::holds_alternative<Tenant>(n.live.tenants().byId("c").wait(wait)) &&
      loaderPayload(wait, *source) == packageSource(packageJson(sent.contents), {{sent.script.key.hash, sent.script.bytes}}),
      "lost peer source after placement");

  auto bound = source->binding(locks->at("a/second"), false);
  check(bound && bound->source && bound->source->outbound() == source->outbound() &&
      bound->assets && bound->assets->readAssetBytes(sent.asset.key.hash, 0).wait(wait).bytes == sent.asset.bytes &&
      bound->source->binding(locks->at("a/first"), false), "lost peer closure in a binding");

  auto bad = std::make_shared<VersionPins>(*locks);
  bad->erase("a/second");
  refused(receiver.receive("a/first", bad), "VERSION_UNAVAILABLE");
  auto before = n.store.reads;
  refused(receiver.receive("a/first", {}), "VERSION_UNAVAILABLE");
  refused(receiver.receive("a/absent", locks), "VERSION_UNAVAILABLE");
  check(n.store.reads == before, "missing pin reached storage");
  auto& root = bad->at("a/first");
  root.contentHash = first.key.hash;
  auto packages = count(dir);
  refused(receiver.receive("a/first", bad), "VERSION_UNAVAILABLE");
  check(count(dir) == packages && !n.store.reads.contains(key(CodeKey{"a", CodeKey::PACKAGE, root.contentHash})),
      "followed a mismatched pin");

  auto corrupt = [&](const CodeObject& item, const CodeObject& next) {
    auto& bytes = n.store.data.at(key(item.key));
    auto prior = count(next);
    bytes += ' ';
    refused(receive(), "VERSION_UNAVAILABLE");
    bytes.pop_back();
    check(prior == count(next), "followed corrupt pinned content");
  };
  corrupt(first, dir);
  corrupt(dir, sent.script);
  n.store.errors[key(first.key)] = {503, first.bytes};
  refused(receive(), "VERSION_UNAVAILABLE");
  n.store.errors.clear();
  check(std::holds_alternative<ReceivedWorker>(receive().wait(wait)), "failed peer read poisoned later requests");

  // The sender cannot turn a missing receiving secret into a runnable
  // Worker. Refuse before handing the source to execution.
  VersionDefinition secured;
  secured.versionId = "new";
  secured.mainModule = "main.js";
  secured.compatibilityDate = "2025-01-01";
  secured.contentHash = dir.key.hash;
  secured.assets = true;
  secured.assetsNotFoundHandling = "none";
  secured.secrets = {"CONFIG"};
  auto privateCode = definition("a", "private", secured);
  n.store.put(privateCode);
  auto privateLocks = std::make_shared<VersionPins>(VersionPins{{"a/private", versionPin(readDefinition(privateCode))}});
  refused(receiver.receive("a/private", privateLocks), "VERSION_UNAVAILABLE");

  auto until = [&](double deadline) { return receiver.receiveUntil("a/first", locks, gateway.timer, deadline); };
  auto expired = [&](auto promise) {
    check(promise.poll(wait), "peer waited beyond the lease");
    auto reply = promise.wait(wait);
    auto* error = std::get_if<Refusal>(&reply);
    check(error && error->code == "LEASE_EXPIRED" && error->status == 410 && !error->retryable,
        "peer dispatch after the deadline");
  };
  auto initial = n.store.reads;
  expired(until(monotonicTimeMs() - 1));
  expired(until(1e20));
  check(n.store.reads == initial, "invalid peer deadline read the bucket");
  auto stalled = kj::newPromiseAndFulfiller<void>();
  n.store.gate = &stalled.promise;
  auto late = until(monotonicTimeMs() + 5000);
  check(!late.poll(wait) && !n.store.gate && full(), "peer deadline did not cover the private read");
  gateway.timer.advanceTo(gateway.timer.now() + 6 * kj::SECONDS);
  expired(kj::mv(late));
  check(!stalled.fulfiller->isWaiting() && std::holds_alternative<Tenant>(n.live.tenants().byId("c").wait(wait)),
      "late peer leaked its read or placement");
  check(std::holds_alternative<ReceivedWorker>(until(monotonicTimeMs() + 5000).wait(wait)),
      "peer deadline prevented a fresh call");

  Node unavailable(wait);
  unavailable.tenant.outbound = TenantOutbound{"b/missing"};
  unavailable.store.publish(unavailable.tenant);
  Gateway policy(unavailable);
  auto denied = policy.ingress.receive("a/first", locks).wait(wait);
  check(std::get<Refusal>(denied).code == "WORKER_INVALID" && !unavailable.store.reads.contains(key(first.key)),
      "missed required policy before reading locked data");

  // A stop while a definition is in flight must also prevent the next
  // package read. Do not rely on a later refusal at dispatch.
  auto blocked = kj::newPromiseAndFulfiller<void>();
  n.store.delay = key(first.key);
  n.store.gate = &blocked.promise;
  auto ending = receive();
  auto earlier = count(dir);
  check(!ending.poll(wait) && !n.store.gate, "missing delayed peer definition");
  n.bucket.stop();
  blocked.fulfiller->fulfill();
  refused(kj::mv(ending), "STORAGE_UNAVAILABLE");
  check(count(dir) == earlier, "followed pinned references after stop");

  // A resident parent still needs its locked child, even if its own
  // active child uses the old version. A conflicting label cannot fetch.
  Node hit(wait);
  auto old = hit.add("child", "old", package("a", hit.contents), true);
  auto parent = hit.add("parent", "one", package("a", hit.contents), true, "main.js", "a/child");
  hit.store.publish(hit.tenant);
  auto current = std::make_shared<VersionPins>(VersionPins{
      {"a/parent", versionPin(readDefinition(parent))}, {"a/child", versionPin(readDefinition(old))}});
  Gateway cached(hit);
  auto known = [&] { return cached.ingress.receive("a/parent", current); };
  check(std::holds_alternative<ReceivedWorker>(known().wait(wait)), "missing resident peer");
  auto reads = hit.store.reads;
  check(std::holds_alternative<ReceivedWorker>(known().wait(wait)) && reads == hit.store.reads, "reread resident locks");
  auto next = hit.add("child", "new", package("a", hit.contents), true);
  current->at("a/child").definitionHash = next.key.hash;
  refused(known(), "VERSION_UNAVAILABLE");
  check(reads == hit.store.reads, "conflicting label reached storage");
  current->at("a/child") = versionPin(readDefinition(next));
  auto changed = std::get<ReceivedWorker>(known().wait(wait));
  ++reads[key(next.key)];
  check(reads == hit.store.reads && changed.source->plainDispatch(7, 128).selection.contains(next.key.hash),
      "missed a locked child of a resident Worker");

  auto delayed = kj::newPromiseAndFulfiller<void>();
  hit.store.delay = key(next.key);
  hit.store.gate = &delayed.promise;
  auto loading = known();
  check(!loading.poll(wait) && !hit.store.gate, "private peer load became resident");
  hit.bucket.stop();
  delayed.fulfiller->fulfill();
  refused(kj::mv(loading), "STORAGE_UNAVAILABLE");
  reads = hit.store.reads;
  refused(known(), "STORAGE_UNAVAILABLE");
  check(reads == hit.store.reads, "fenced peer loaded code");
}

void workerLoads(kj::WaitScope& wait) {
  Node n(wait);
  Gateway gateway(n);
  check(gateway.send(wait, "/asset/to-worker").status == 204, "missing Worker load admission");
  auto& admitted = gateway.worker.value();
  InvocationLeases leases(gateway.timer);
  WorkerLoads loads(leases);
  auto refuse = [](auto action) {
    try { action(); } catch (const kj::Exception&) { return; }
    throw std::runtime_error("unowned Worker load");
  };
  auto original = admitted.selection.pins;
  auto changed = std::make_shared<VersionPins>(*original);
  admitted.selection.pins = changed;
  changed->at("a/site").definitionHash = n.asset.key.hash;
  refuse([&] { admitted.takeSource(); });
  changed->at("a/site") = original->at("a/site");
  changed->emplace("b/site", original->at("a/site"));
  refuse([&] { admitted.takeSource(); });
  admitted.selection.pins = original;
  admitted.selection.workerId = "b/site";
  refuse([&] { admitted.takeSource(); });
  admitted.selection.workerId = "a/site";
  auto root = admitted.execution.source.workers.extract("a/site");
  refuse([&] { admitted.takeSource(); });
  admitted.execution.source.workers.insert(std::move(root));
  auto version = admitted.selection.version;
  admitted.selection.version = std::make_shared<const VersionDefinition>(*version);
  refuse([&] { admitted.takeSource(); });
  admitted.selection.version = std::move(version);
  auto placement = std::move(admitted.placement);
  refuse([&] { admitted.takeSource(); });
  admitted.placement = std::move(placement);
  auto source = admitted.takeSource();
  refuse([&] { admitted.takeSource(); });
  check(&source->version() == admitted.selection.version.get() && !source->outbound(),
      "lost the exact selected revision");
  admitted.placement.reset();
  capnp::MallocMessageBuilder descriptor;
  auto wire = descriptor.initRoot<v1::rpc::InvocationDescriptor>();
  WorkerLoads::describe(wire, source->version(), source.get(), nullptr);
  VersionPin pin{wire.getWorkerId().cStr(), wire.getVersionId().cStr(),
      wire.getContentHash().cStr(), wire.getDefinitionHash().cStr()};
  check(pin == source->loaderPin() && wire.getCompatibilityDate() == "2025-01-01" &&
      wire.getMainModule() == "main.js" && wire.getFormat() == "v2", "wrong loader descriptor");
  auto expected = source.get();
  auto publish = [&](uint64_t generation) {
    InvocationLeaseState lease{"tree", {4, 2}, 0, 30, admitted.selection.pins, "node"};
    lease.workerSource = source;
    lease.executionSource = InvocationExecutionSource{pin.workerId, pin.versionId, "process", generation};
    return leases.add("call", std::move(lease));
  };
  auto read = [&](std::string id, std::string process = "process", std::string generation = "12", double now = 19) {
    return loads.fetch(id, pin, process, generation, now);
  };
  refuse([&] { read("call"); });
  refuse([&] { WorkerLoads::Probe bad(loads, "call", "call", "process", 12, 20, source); });
  {
    WorkerLoads::Probe probe(loads, "check", "call", "process", 12, 20, source);
    auto reply = read("check");
    check(leases.records().empty() && reply.invocationId == "call" && reply.source.get() == expected,
        "probe published an execution or lost attribution");
    refuse([&] { WorkerLoads::Probe duplicate(loads, "check", "other", "process", 12, 20, source); });
    refuse([&] { read("call"); });
    refuse([&] { read("check", "other"); });
    refuse([&] { read("check", "process", "13"); });
    refuse([&] { read("check", "process", "12", 20); });
    auto bad = pin;
    bad.definitionHash = n.asset.key.hash;
    refuse([&] { loads.fetch("check", bad, "process", "12", 19); });
    auto collision = leases.add("check", InvocationLeaseState{"tree", {4, 2}, 0, 30, {}, "node"});
    refuse([&] { read("check"); });
    leases.discard("check", collision);
    check(read("check").source.get() == expected, "lost live probe");
  }
  refuse([&] { read("check"); });
  using Trial = WorkerLoads::Probe::Trial;
  refuse([&] { WorkerLoads::Probe bad(loads, Trial{}, "", "process", 12, 20, source); });
  refuse([&] { WorkerLoads::Probe bad(loads, Trial{}, "trial", "", 12, 20, source); });
  refuse([&] { WorkerLoads::Probe bad(loads, Trial{}, "trial", "process", 12, 20, {}); });
  {
    WorkerLoads::Probe trial(loads, Trial{}, "trial", "process", 12, 20, source);
    refuse([&] { WorkerLoads::Probe duplicate(loads, Trial{}, "trial", "process", 12, 20, source); });
    refuse([&] { WorkerLoads::Probe duplicate(loads, "trial", "call", "process", 12, 20, source); });
    refuse([&] { read("trial", "wrong"); });
    refuse([&] { read("trial", "process", "11"); });
    refuse([&] { read("trial", "process", "12", 20); });
    auto wrong = pin;
    wrong.contentHash = source->bound().pin.contentHash;
    refuse([&] { loads.fetch("trial", wrong, "process", "12", 19); });
    auto reply = read("trial");
    check(leases.records().empty() && reply.invocationId == "trial" && reply.source.get() == expected,
        "trial published an execution or changed its callback");
  }
  refuse([&] { read("trial"); });
  auto first = publish(12);
  refuse([&] { WorkerLoads::Probe collision(loads, Trial{}, "call", "process", 12, 23, source); });
  refuse([&] { WorkerLoads::Probe collision(loads, "call", "other", "process", 12, 23, source); });
  refuse([&] { read("check"); });
  auto reply = read("call");
  check(reply.invocationId == "call" && reply.source.get() == expected, "lost execution source");
  refuse([&] { read("call", "other"); });
  refuse([&] { read("call", "process", "012"); });
  refuse([&] { read("call", "process", "12", 30); });
  auto* active = leases.find("call");
  active->executionSource->worker = "b/site";
  refuse([&] { read("call"); });
  active->executionSource->worker = pin.workerId;
  active->executionSource->version = "late";
  refuse([&] { read("call"); });
  active->executionSource.reset();
  refuse([&] { read("call"); });
  leases.discard("call", first);
  auto next = publish(13);
  leases.discard("call", first);
  refuse([&] { read("call"); });
  std::weak_ptr<const WorkerSource> held = source;
  source.reset();
  check(read("call", "process", "13").source.get() == expected, "old completion revoked the replacement");
  leases.discard("call", next);
  reply.source.reset();
  check(held.expired(), "lease retained code after release");
  refuse([&] { read("call", "process", "13"); });
}

void dispatchPlans() {
  Fixture f;
  f.withAssets();
  auto directory = package("a", f.contents);
  auto child = f.add("child", "target", directory, true);
  VersionDefinition v;
  v.versionId = "root";
  v.compatibilityDate = "2025-01-01";
  v.mainModule = "main.js";
  v.contentHash = directory.key.hash;
  v.assets = true;
  v.assetsNotFoundHandling = "none";
  v.bindings = {{"NEXT", "a/child", "run"}, {"STATIC", "", "", true}};
  v.declaredClasses = {"Owner", "Sibling"};
  v.durableObjects = {{"OBJECT", "Owner", ""}, {"DB", DATABASE_CLASS_NAME, "orders"},
      {"SIBLING", "Sibling", ""}};
  v.secrets = {"CONFIG"};
  auto code = definition("a", "site", v);
  auto selected = versionPin(readDefinition(code));
  auto& w = f.tenant.workers["site"];
  w.versions["root"] = {code.key.hash, 1};
  w.active = ManifestPointer{"root", code.key.hash, {}};
  w.secrets["CONFIG"] = {"aaaaaaaaaaaa", {"nonce", "first-sealed-value", 19}};
  std::string ns(64, 'b'), db(64, 'c'), object(64, 'd');
  w.namespaces["Owner"] = {ns, 1};
  std::string sibling(64, 'e');
  w.namespaces["Sibling"] = {sibling, 1};
  f.tenant.databases["orders"].id = db;
  auto objects = std::make_shared<const std::vector<CodeObject>>(
      std::vector{directory, f.asset, f.script, code, child});
  auto bind = [&] {
    auto view = std::make_shared<const LoadedTenant>(LoadedTenant{f.tenant, {}, objects});
    auto revision = std::make_shared<const RuntimeRevision>(view);
    return std::make_shared<RuntimeClosure>(bindRuntime(revision, "site", {7, 128},
        [](const auto&, const auto& sealed) {
      return sealed.value.ciphertext == "first-sealed-value" ? "original" : "replacement";
    }));
  };
  auto bound = bind();
  WorkerSource source(bound, selected);
  auto plain = source.plainDispatch(7, 128);
  check(source.namespaceId("Owner") == ns && source.namespaceId("other").empty() &&
      source.secretValues() == std::set<std::string>{"original"} &&
      source.loadRevision() == plainPlanFingerprint(plain.plan), "incorrect execution settings");
  auto root = source.rootDispatch(7, 128, ns, object, 12, 44, 3);
  check(root && root->selection.contains("\"dataEpoch\":\"12\"") &&
      root->selection.contains("\"alarmFacetId\":3") && root->selection.contains(object) &&
      !source.rootDispatch(7, 128, ns, object, 12, 0, 3)->selection.contains("alarmFacetId") &&
      root->plan.contains(ns) && root->plan.contains(db) && root->plan.contains(databaseRootId(db)) &&
      !source.rootDispatch(7, 128, db, object, 12, 0, 0), "incorrect Durable Object dispatch");
  const std::string base = R"({"workerId":"a/site"})";
  auto wire = plain.descriptor(base);
  PlainPlanCache cache;
  auto reused = source.preparedDispatch(cache, 7, 128);
  // A cached route must be identical to a full wire lookup, including
  // namespace entries without active bindings and independent service pins.
  auto checkRoute = [&](const WorkerSource& current, const PlainPlanCache::Prepared& prepared) {
    const auto& version = current.version();
    auto expected = ordinaryNamespaceList(version.declaredClasses,
        [&](const auto& name) { return current.namespaceId(name); });
    auto encoded = prepared->descriptor("{\"workerId\":" + json::quote(version.workerId) +
        ",\"versionId\":" + json::quote(version.versionId) +
        ",\"definitionHash\":" + json::quote(version.definitionHash) +
        ",\"nativeNamespaces\":" + expected + '}');
    capnp::MallocMessageBuilder storage;
    capnp::JsonCodec codec;
    auto raw = storage.initRoot<capnp::JsonValue>();
    codec.decodeRaw(kj::arrayPtr(encoded.data(), encoded.size()), raw);
    check(prepared->nativeNamespaces == expected &&
        prepared->route == ordinaryRoutingKey(codec, raw.asReader()), "cached route changed identity");
  };
  checkRoute(source, reused);
  auto next = std::make_shared<RuntimeClosure>(*bound);
  auto durable = source.preparedRoot(cache, 7, 128);
  auto event = selectRoot(durable, ns, object, 12, 44, 3);
  const std::string other(64, 'f');
  auto different = selectRoot(durable, sibling, other, 13, 0, 3);
  check(WorkerSource(next, selected).preparedRoot(cache, 7, 128) == durable &&
      durable->nativeNamespaces == reused->nativeNamespaces &&
      event && event->durablePlan == durable && event->descriptor(base) == root->descriptor(base) &&
      event->fingerprint == root->fingerprint && !durable->plan.contains(object) &&
      !durable->plan.contains("first-sealed-value") && !durable->plan.contains("original") &&
      different && different->durablePlan == durable &&
      different->descriptor(base) == source.rootDispatch(7, 128, sibling, other, 13, 0, 3)->descriptor(base) &&
      !different->selection.contains("alarmFacetId") && !selectRoot(durable, db, object, 12, 0, 0),
      "Durable Object plan retained a previous event or selected an undeclared namespace");
  check(source.preparedRoot(cache, 8, 128)->fingerprint != durable->fingerprint &&
      source.preparedRoot(cache, 7, 256)->fingerprint != durable->fingerprint &&
      source.preparedRoot(cache, 7, 128) == durable, "shared object plan across limits");
  check(reused->descriptor(base) == wire && source.loadRevision(cache) == plainPlanFingerprint(plain.plan) &&
      WorkerSource(next, selected).preparedDispatch(cache, 7, 128) == reused,
      "separate admissions did not share an identical plan");
  check(source.preparedDispatch(cache, 8, 128)->fingerprint != reused->fingerprint &&
      source.preparedDispatch(cache, 7, 256)->fingerprint != reused->fingerprint &&
      source.preparedDispatch(cache, 7, 128) == reused, "shared a plan across different resource limits");
  next->workers.at("a/child").pin.versionId = "other-service-version";
  auto alternate = WorkerSource(next, selected).preparedDispatch(cache, 7, 128);
  check(alternate->route == reused->route &&
      alternate->plan == reused->plan && alternate->selection.contains("other-service-version") &&
      alternate->selection != reused->selection && source.preparedDispatch(cache, 7, 128)->descriptor(base) == wire,
      "changed service pins crossed call trees");
  capnp::MallocMessageBuilder message;
  auto descriptor = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(wire.data(), wire.size()), descriptor);
  auto selection = json::field(descriptor, "rootSelection");
  auto versions = json::field(selection, "serviceVersions");
  auto spaces = json::field(selection, "durableObjectBindings");
  check(json::boolean(selection, "activePlan") && !wire.contains("\"catalogGeneration\"") &&
      json::text(json::field(versions, "NEXT"), "definitionHash") == child.key.hash &&
      json::text(json::field(versions, "STATIC"), "contentHash") == selected.contentHash &&
      json::text(json::field(spaces, "OBJECT"), "namespaceId") == ns &&
      json::text(json::field(spaces, "DB"), "objectId") == databaseRootId(db) &&
      !wire.contains("original") && !wire.contains("first-sealed-value"), "mixed dispatch plans");

  w.secrets.at("CONFIG").value.ciphertext = "second-sealed-value";
  WorkerSource updated(bind(), selected);
  check(updated.preparedRoot(cache, 7, 128)->fingerprint != durable->fingerprint &&
      updated.preparedRoot(cache, 7, 128)->plan == updated.rootDispatch(7, 128, ns, object, 12, 0, 0)->plan,
      "same-time secret change reused a Durable Object plan");
  check(source.loadRevision() != updated.loadRevision() && updated.loadRevision(cache) != reused->fingerprint &&
      updated.loadRevision(cache) == updated.loadRevision() &&
      plainPlanFingerprint(plain.plan) != plainPlanFingerprint(updated.plainDispatch(7, 128).plan) &&
      root->fingerprint != updated.rootDispatch(7, 128, ns, object, 12, 0, 0).value().fingerprint,
      "same-time secret change reused a running isolate");
  w.namespaces.at("Owner").status = "deleting";
  WorkerSource removed(bind(), selected);
  auto remaining = removed.plainDispatch(7, 128);
  auto changed = removed.preparedDispatch(cache, 7, 128);
  checkRoute(removed, changed);
  check(changed->route != reused->route && !changed->nativeNamespaces.contains(ns),
      "a deleted namespace still routes to the previous copy");
  auto siblingRoot = removed.rootDispatch(7, 128, sibling, object, 12, 0, 0);
  auto removedPlan = removed.preparedRoot(cache, 7, 128);
  check(!selectRoot(removedPlan, ns, object, 12, 0, 0) &&
      removedPlan->nativeNamespaces == changed->nativeNamespaces && siblingRoot &&
      removedPlan->plan == siblingRoot->plan && event->descriptor(base) == root->descriptor(base),
      "namespace deletion reused an object plan or changed an already admitted event");
  check(removed.preparedDispatch(cache, 7, 128)->descriptor(base) == remaining.descriptor(base) &&
      removed.loadRevision() != updated.loadRevision() && !remaining.plan.contains("\"OBJECT\"") &&
      !remaining.selection.contains("\"OBJECT\"") && remaining.selection.contains(sibling) &&
      remaining.selection.contains(db) && siblingRoot && !siblingRoot->plan.contains("\"OBJECT\"") &&
      siblingRoot->plan.contains(sibling) && siblingRoot->plan.contains(db),
      "deleted class leaked into the environment or removed a live binding");
  f.tenant.databases.at("orders").status = "restoring";
  WorkerSource closing(bind(), selected);
  auto stale = closing.plainDispatch(7, 128);
  check(closing.preparedDispatch(cache, 7, 128)->descriptor(base) == stale.descriptor(base) &&
      closing.namespaceId("Owner").empty() && !closing.rootDispatch(7, 128, ns, object, 12, 0, 0) &&
      !stale.plan.contains("\"DB\"") && !stale.selection.contains("\"DB\"") &&
      !stale.selection.contains(db) && !stale.selection.contains(ns), "inactive namespace still bound");
  check(source.preparedDispatch(cache, 7, 128)->descriptor(base) == wire && reused->descriptor(base) == wire &&
      source.rootDispatch(7, 128, ns, object, 12, 44, 3)->plan == root->plan,
      "an admitted request switched revisions");
  std::weak_ptr<const RuntimeRevision> retired;
  {
    auto temporary = bind();
    retired = temporary->revision;
    WorkerSource(temporary, selected).preparedDispatch(cache, 7, 128);
    WorkerSource(temporary, selected).preparedRoot(cache, 7, 128);
  }
  check(retired.expired(), "a cached dispatch retained a tenant revision");
  auto refuse = [](auto action) {
    try { action(); } catch (const kj::Exception&) { return; }
    throw std::runtime_error("incomplete dispatch accepted");
  };
  DeploymentState files;
  auto describe = [&](const VersionDefinition& version, const WorkerSource* input, const DeploymentState* file,
      const std::string& expected, const std::string& hash) {
    for (auto kind: {WorkerLoads::Definition::INLINE, WorkerLoads::Definition::REFERENCED}) {
      capnp::MallocMessageBuilder message;
      auto wire = message.initRoot<v1::rpc::InvocationDescriptor>();
      WorkerLoads::describe(wire, version, input, file, kind);
      bool inlined = kind == WorkerLoads::Definition::INLINE;
      check(wire.hasCompatibilityDate() == inlined && wire.hasMainModule() == inlined,
          "descriptor sent the wrong definition fields");
      auto secrets = wire.getSecrets();
      check(secrets.size() == 1 && secrets[0].getName() == "CONFIG" && secrets[0].getValue() == expected.c_str() &&
          wire.getContentHash() == hash.c_str(), "descriptor crossed deployment views");
    }
  };
  const auto& version = source.version();
  refuse([&] { describe(version, &updated, nullptr, "", ""); });
  refuse([&] { describe(version, &source, &files, "", ""); });
  refuse([&] { describe(version, nullptr, nullptr, "", ""); });
  refuse([&] { describe(version, nullptr, &files, "", ""); });
  files.apply({{deploymentSecretKey(version.workerId, "CONFIG"), secretRecordJson("file", 19)}}, false, 1);
  // The old file catalog still invalidates a cached plan on either
  // counter. Neither counter is part of the dispatch selection.
  auto legacy = [&] { return cache.prepare(files, version, {}, 7, 128); };
  auto original = legacy();
  constexpr std::string_view marker = ",\"versionFingerprint\":";
  const auto prefix = original->plan.substr(0, original->plan.rfind(marker) + marker.size());
  auto firstRevision = cache.loadRevision(files, version);
  check(legacy() == original && !original->selection.contains("catalogGeneration") &&
      original->fingerprint == version.definitionHash + ":" + sha256Hex(prefix + plainEnvironmentRevision(files, version)) &&
      original->fingerprint == plainPlanFingerprint(original->plan), "legacy selection or loader identity changed");
  files.apply({{"generation", R"("1")"}}, false, 1);
  auto generation = legacy();
  check(generation != original && generation == legacy() && generation->plan == original->plan,
      "legacy cache ignored generation");
  VersionPins pins{{"a/child", bound->workers.at("a/child").pin}};
  auto pinned = cache.prepare(files, version, pins, 7, 128);
  check(pinned->selection.contains("a/child") && !legacy()->selection.contains("a/child"),
      "legacy trial and admitted selection shared pins");
  describe(version, nullptr, &files, "file", selected.contentHash);
  files.apply({{deploymentSecretKey(version.workerId, "CONFIG"), secretRecordJson("replacement-file", 20)}}, false, 2);
  check(legacy()->fingerprint != original->fingerprint && cache.loadRevision(files, version) != firstRevision &&
      cache.loadRevision(files, version) == version.definitionHash + ":" + plainEnvironmentRevision(files, version),
      "legacy cache retained stale secret revision");
  auto beforeApply = legacy();
  files.apply({{deploymentSecretKey(version.workerId, "CONFIG"), secretRecordJson("again", 21)}}, false, 2);
  check(legacy()->fingerprint != beforeApply->fingerprint, "same-counter update retained a file plan");
  auto fileRoot = [&] { return cache.prepareRoot(files, version, 7, 128); };
  const auto key = deploymentNamespacesKey(version.workerId);
  files.apply({{key, namespacesStateJson({{"Owner", {ns, "active"}}})}}, false, 2);
  auto activeRoot = fileRoot();
  auto admitted = selectRoot(activeRoot, ns, object, 12, 44, 3);
  check(fileRoot() == activeRoot && admitted &&
      admitted->descriptor(base) == prepareRootDispatch(files, version, 7, 128, ns, object, 12, 44, 3)->descriptor(base),
      "file catalog did not share the object plan");
  files.apply({{deploymentSecretKey(version.workerId, "CONFIG"), secretRecordJson("latest", 22)}}, false, 2);
  check(fileRoot()->fingerprint != activeRoot->fingerprint, "object plan ignored a file secret change");
  files.apply({{key, namespacesStateJson({{"Owner", {ns, "deleting"}}})}}, false, 2);
  check(!selectRoot(fileRoot(), ns, object, 12, 0, 0) && selectRoot(activeRoot, ns, object, 12, 0, 0),
      "same-counter namespace change retained a file object plan or broke an admitted event");
  describe(version, &source, nullptr, "original", source.loaderPin().contentHash);
  describe(updated.version(), &updated, nullptr, "replacement", source.loaderPin().contentHash);
  auto bad = std::make_shared<RuntimeClosure>(*bound);
  source.preparedDispatch(cache, 7, 128);
  bad->workers.erase("a/child");
  refuse([&] { WorkerSource(bad, selected).preparedDispatch(cache, 7, 128); });
  bad->workers = bound->workers;
  bad->workers.at("a/child").pin = selected;
  refuse([&] { WorkerSource(bad, selected).preparedDispatch(cache, 7, 128); });
  // Even on a hot key, the admitted revision must belong to this tenant.
  auto foreign = std::make_shared<const LoadedTenant>(LoadedTenant{
      active("b"), {}, std::make_shared<const std::vector<CodeObject>>()});
  auto otherTenant = *bound;
  otherTenant.revision = std::make_shared<const RuntimeRevision>(foreign);
  source.preparedRoot(cache, 7, 128);
  refuse([&] { cache.prepare(otherTenant, source.version(), 7, 128); });
  refuse([&] { cache.prepareRoot(otherTenant, source.version(), 7, 128); });
  auto detached = f.tenant;
  auto trial = preparePlainDispatch(detached, source.version(), {}, 7, 128);
  check(!trial.selection.contains("a/child") && trial.selection.contains(selected.contentHash), "trial pins");
  auto& pointer = *detached.workers.at("site").active;
  pointer.definitionHash = child.key.hash;
  check(preparePlainDispatch(detached, source.version(), {}, 7, 128).selection.contains("\"activePlan\":false"),
      "reused a label with another definition");
  pointer.definitionHash = selected.definitionHash;
  pointer.versionId = "other";
  check(preparePlainDispatch(detached, source.version(), {}, 7, 128).selection.contains("\"activePlan\":false"),
      "reused a different label");
  detached.tenantId = "b";
  refuse([&] { preparePlainDispatch(detached, source.version(), {}, 7, 128); });
  detached = f.tenant;
  detached.status = "deleting";
  refuse([&] { prepareRootDispatch(detached, source.version(), 7, 128, ns, object, 12, 0, 0); });
  detached = f.tenant;
  detached.workers.at("site").secrets.clear();
  refuse([&] { preparePlainDispatch(detached, source.version(), {}, 7, 128); });
}

void residentContent(kj::WaitScope& wait) {
  Fixture f;
  f.store.publish(active("default"));
  f.withAssets();
  f.add("site", "one", package("a", f.contents), true);
  f.tenant.workers.at("site").routes = {{"*", "/a"}};
  f.store.publish(f.tenant);
  TenantCatalog catalog(f.source, fixtureLimits(4, 8, 100, 100, 1000, 200), "entry.test", f.source.contentGraph());
  catalog.start({}).wait(wait);
  check(f.store.directories == std::vector<std::string>(2, manifestsPrefix("default")), "eager tenant load");
  auto held = std::get<Tenant>(catalog.route("entry.test", "/a?q").wait(wait));
  check(held->content->size() == 2 && f.source.selectWorker("entry.test", "/a", held) == "site", "cold route");
  // The node serves what it has verified, whatever becomes of the bucket's
  // copy. Only an edit reads the bucket, and only for what is new.
  f.source.now = 200;
  f.store.data[key(f.script.key)] = "broken";
  catalog.recheckDue().wait(wait);
  check(catalog.isCurrent(held), "an unchanged tenant was replaced");
  auto later = module("a", "export default {later: 1}");
  auto broken = later;
  broken.bytes = "broken";
  f.store.put(broken);
  f.contents.modules.push_back({"later.js", "esm", later.key.hash, later.bytes.size()});
  f.add("site", "two", package("a", f.contents), true);
  ++f.tenant.revision;
  f.store.publish(f.tenant);
  f.source.now = 400;
  bool failed = false;
  try { catalog.recheckDue().wait(wait); } catch (const kj::Exception&) { failed = true; }
  check(failed && catalog.isCurrent(held), "a corrupt module was published or withdrew the serving view");
  f.store.put(later);
  f.store.put(f.script);
  f.source.now = 600;
  catalog.recheckDue().wait(wait);
  auto current = std::get<Tenant>(catalog.byId("a").wait(wait));
  check(current->manifest.revision == f.tenant.revision && !catalog.isCurrent(held) && held->content->size() == 2,
      "the edit did not recover or changed an in-flight request");
}
}  // namespace

int main(int argc, char** argv) {
  if (argc > 1 && std::string_view(argv[1]) == "--restart") {
    try {
      restartBurst(argc, argv);
      return 0;
    } catch (const kj::Exception& e) {
      std::cerr << e.getDescription().cStr() << '\n';
    } catch (const std::exception& e) {
      std::cerr << e.what() << '\n';
    }
    return 1;
  }
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  if (argc == 2) {
    catalogErrors(wait, argv[1]);
    return 0;
  }
  claimDirectory(wait);
  inventory(wait);
  packageResidency(wait);
  invalid(wait);
  claimedRoute(wait);
  namespaceReads(wait);
  namespacePins(wait);
  nodeIdentity(wait);
  usageAdmission(wait);
  stoppedStartup(wait);
  markerChecks(wait);
  stoppedLookups(wait);
  discoveryWatch(wait);
  shortLivedWriter(wait);
  suspendedDiskRead(wait);
  for (auto test: {RecoveryCase::MIXED, RecoveryCase::SLEEP, RecoveryCase::BASELINE,
           RecoveryCase::BLOCKED, RecoveryCase::RETRY, RecoveryCase::UNDATED,
           RecoveryCase::RESTART, RecoveryCase::DELETION, RecoveryCase::REPLAY}) recoverChanges(wait, test);
  uncountedNotices(wait);
  controlRounds(wait);
  foreignNotices(wait);
  routineRecheck(wait);
  catalogTimer(wait);
  delayedRefresh(wait);
  liveAdmission(wait);
  requiredPolicy(wait);
  replies(wait);
  replaceReleasedTenant(wait);
  contraryEvidence(wait);
  deletingTenant(wait);
  stalledDelivery(wait);
  superseded(wait);
  registrationFields();
  memberAdmission(wait);
  stopOnMismatch(wait);
  bindBeforeAdmission(wait);
  startupProgress(wait, false);
  startupProgress(wait, true);
  deploymentStartup(wait);
  openCatalog(wait);
  interruptedFallback(wait);
  gatewayHandoff(wait);
  filesOnDemand(wait);
  checkDuringRefresh(wait);
  directoryOnce(wait);
  residentHttpLatePublication(wait);
  residentAssetAdmission(wait);
  httpAdmission(wait);
  workerSources(wait);
  peerSources(wait);
  detachedActorSource(wait);
  policySources(wait);
  consoleQuotas(wait);
  pendingBudget();
  hostnameRecency(wait);
  deploymentReport(wait);
  deploymentStatus(wait);
  restoreBeforePoll(wait);
  coldTrialFailures(wait);
  trialBeforePoll(wait);
  firstTrialDuringRefresh(wait);
  trialPlacement(wait);
  poolLimits(wait);
  residentSecrets(wait);
  trialRecords(wait);
  trialSources(wait);
  bindingSources(wait);
  workerLoads(wait);
  dispatchPlans();
  outageStatus(wait);
  residentContent(wait);
  deletedTenantReported(wait);
}
