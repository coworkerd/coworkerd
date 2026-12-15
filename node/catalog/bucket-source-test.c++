#include "bucket-source.h"

#include <functional>
#include <stdexcept>

template class coworkerd::catalog::BucketSource<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

struct Store {
  std::map<std::string, std::string> data;
  std::map<std::string, unsigned> reads;
  std::map<std::string, ObjectResponse> errors;
  std::vector<std::string> directories;
  std::function<ObjectListingPage(std::string, std::string)> claims;
  std::function<void(std::string)> beforeGet;

  void put(const CodeObject& object) { data[key(object.key)] = object.bytes; }
  void publish(const Manifest& m) {
    data[key(TenantIdKey{m.tenantId, false})] = encodeRegistration(TenantRegistration{m.tenantId, 1});
    data[key(ManifestKey{m.tenantId, m.revision})] = encodeManifest(m, {});
  }

  kj::Promise<ObjectResponse> get(std::string name) {
    check(ObjectStore::stateKey(name, false), "non-state lookup");
    ++reads[name];
    if (beforeGet) beforeGet(name);
    if (errors.contains(name)) co_return errors.at(name);
    if (!data.contains(name)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(name)};
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string name) {
    if (!data.contains(name)) co_return std::nullopt;
    co_return ListedObject{name, 0, "validator", data.at(name).size()};
  }
  kj::Promise<ObjectResponse> getRange(std::string name, uint64_t start, uint64_t count, std::string etag) {
    check(!start && count == data.at(name).size() && etag == "validator", "wrong tenant range");
    co_return ObjectResponse{206, data.at(name)};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token,
      std::string delimiter, std::string after) {
    if (claims) {
      check(prefix == hostnamePrefix("site.test") && limit == 1000 && delimiter.empty(), "wrong hostname page");
      co_return claims(token, after);
    }
    check(token.empty() && delimiter.empty(), "unexpected listing");
    directories.push_back(prefix);
    ObjectListingPage result;
    for (const auto& [name, body]: data)
      if (name.starts_with(prefix) && name > after) result.objects.push_back({name});
    co_return result;
  }
};

struct Source final: BucketSource<Store> {
  uint64_t now = 0;
  explicit Source(Store& store): BucketSource("entry.test", store, ManifestLimits{}.encodedBytes) {}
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
  store.data[hint] = encodeCurrentHint(CurrentHint::HOSTNAME, 2);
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
  for (auto bytes: {std::string("{"), encodeCurrentHint(CurrentHint::TENANT, 9),
                    encodeCurrentHint(CurrentHint::HOSTNAME, 9)}) {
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
  store.data[hint] = encodeCurrentHint(CurrentHint::HOSTNAME, 2);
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
  Manifest tenant = active("a");
  CodeObject script = module("a", "export default {}");
  CodeObject asset = module("a", std::string("a\0b", 3));
  PackageContents contents{{{"main.js", "esm", script.key.hash, script.bytes.size()}}, {}, 0};

  Fixture() {
    store.put(script);
    store.put(asset);
  }
  CodeObject add(std::string worker, std::string label, const CodeObject& directory,
      bool assets = false, std::string main = "main.js") {
    VersionDefinition version;
    version.versionId = label;
    version.compatibilityDate = "2025-01-01";
    version.mainModule = std::move(main);
    version.contentHash = directory.key.hash;
    version.assets = assets;
    if (assets) version.assetsNotFoundHandling = "none";
    auto code = definition("a", worker, version);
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
  check(objects.size() == 7 && f.store.reads.size() == 7, "incomplete or repeated inventory");
  for (const auto& expected: {first, second, third, single, assets, f.script, f.asset}) {
    auto name = key(expected.key);
    check(f.store.reads.at(name) == 1, "reread a shared key");
    check(std::ranges::count_if(objects, [&](const auto& object) {
      return object.key == expected.key && object.bytes == expected.bytes;
    }) == 1, "lost key or changed stored bytes");
  }
  auto foreign = module("aa", f.script.bytes);
  f.store.put(foreign);
  f.store.data.erase(key(f.script.key));
  f.store.reads.clear();
  auto partial = f.source.content(*loaded).wait(wait);
  check(partial.size() == 6 && f.store.reads.at(key(f.script.key)) == 1 &&
      !f.store.reads.contains(key(foreign.key)), "substituted a neighboring tenant's module");
  f.store.data.erase(key(assets.key));
  f.store.reads.clear();
  partial = f.source.content(*loaded).wait(wait);
  check(partial.size() == 4 && f.store.reads.at(key(assets.key)) == 1 &&
      f.store.reads.contains(key(single.key)) && !f.store.reads.contains(key(f.asset.key)), "missing directory");
  for (auto reply: {ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"}, ObjectResponse{503, {}}}) {
    f.store.errors[key(f.script.key)] = reply;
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

  Fixture wrongSize;
  ++wrongSize.contents.modules.front().bytes;
  wrongSize.add("site", "one", package("a", wrongSize.contents));
  wrongSize.refuse(wait);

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
    f.store.data[key(HostnameKey{host, {}})] = encodeCurrentHint(CurrentHint::HOSTNAME, 2);
    put(2, "01");
    TenantCatalog catalog(f.source, {4, 8, 1000, 100, 1000, 200}, "entry.test", f.source.contentGraph());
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
  TenantCatalog catalog(source, {4, 8, 100, 100, 1000, 200}, "entry.test", source.contentGraph());
  data::NamespaceRevocations revoked;
  const std::string id(64, 'a'), other(64, 'b');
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
  TenantCatalog catalog(f.source, {2, 8, 100, 100, 1000, 200}, "entry.test", f.source.contentGraph());
  data::NamespaceRevocations revoked;
  BucketSource<Store>::NamespaceBinding binding(f.source, catalog, revoked);
  auto& dispatch = binding.dispatch;
  catalog.start({}).wait(wait);
  check(catalog.loadedIds() == std::vector<std::string>{"default"}, "eager namespace load");
  auto resolved = dispatch.resolveRegistration(id).wait(wait);
  check(resolved && resolved->tenantId == "a", "cold alarm attribution");
  data::Shard first{id, 2}, second{id, 3};
  data::Term term{1, 3};
  for (auto shard: {first, second}) {
    check(dispatch.createTerm(shard, "a", [] { return kj::Promise<bool>(true); }).wait(wait),
        "paused namespace cannot recover");
    auto owner = std::get<NamespaceOwner>(dispatch.adopt(shard, term, [] { return true; }).wait(wait));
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

void residentContent(kj::WaitScope& wait) {
  Fixture f;
  f.store.publish(active("default"));
  f.withAssets();
  f.add("site", "one", package("a", f.contents), true);
  f.tenant.workers.at("site").routes = {{"*", "/a"}};
  f.store.publish(f.tenant);
  TenantCatalog catalog(f.source, {4, 8, 100, 100, 1000, 200}, "entry.test", f.source.contentGraph());
  catalog.start({}).wait(wait);
  check(f.store.directories == std::vector<std::string>(2, manifestsPrefix("default")), "eager tenant load");
  auto held = std::get<Tenant>(catalog.route("entry.test", "/a?q").wait(wait));
  check(held->content->size() == 4 && f.source.selectWorker("entry.test", "/a", held) == "site", "cold route");
  f.source.now = 200;
  f.store.data[key(f.asset.key)] = "broken";
  bool failed = false;
  try { catalog.recheckDue().wait(wait); } catch (const kj::Exception&) { failed = true; }
  check(failed && std::get<LookupError>(catalog.byId("a").wait(wait)) == LookupError::STORAGE_UNAVAILABLE,
      "corrupt asset left a resident published");
  check(held->content->size() == 4, "changed an in-flight request");
  f.store.put(f.asset);
  f.source.now = 400;
  catalog.recheckDue().wait(wait);
  check(std::holds_alternative<Tenant>(catalog.byId("a").wait(wait)), "failed to restore the verified tenant");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  claimDirectory(wait);
  inventory(wait);
  invalid(wait);
  claimedRoute(wait);
  namespaceReads(wait);
  namespacePins(wait);
  residentContent(wait);
}
