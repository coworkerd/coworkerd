#include "dependencies.h"
#include "catalog-test-limits.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <iostream>
#include <map>
#include <set>
#include <source_location>
#include <stdexcept>

namespace coworkerd::catalog {
struct DependenciesTest {
  static uint64_t validations(const Dependencies& deps, const std::string& caller) {
    return deps.validationCount(caller);
  }
  static bool checked(const Dependencies& deps, const std::string& caller) {
    return deps.hasValidation(caller);
  }
};
}  // namespace coworkerd::catalog

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;

void check(bool ok, const std::string& why) {
  if (!ok) throw std::runtime_error(why);
}

void refused(const ResolvedTenants& result, LookupError expected,
    std::source_location at = std::source_location::current()) {
  auto error = std::get_if<LookupError>(&result);
  check(error && *error == expected, "wrong refusal or partial pair at line " + std::to_string(at.line()));
}

RequestTenants pair(const ResolvedTenants& result, const Tenant& source, const Tenant& provider) {
  auto p = std::get_if<RequestTenants>(&result);
  check(p && p->source == source && p->outbound && *p->outbound == provider, "wrong request snapshots");
  return *p;
}

struct View {
  Manifest manifest{};
  std::vector<CodeObject> objects;

  View(std::string id, uint64_t revision = 1) {
    manifest.tenantId = id;
    manifest.revision = revision;
    manifest.status = "active";
  }

  void add(std::string name, VersionDefinition version = {}) {
    auto& id = manifest.tenantId;
    auto leaf = module(id, "export default {}");
    auto dir = package(id, {{{"index.js", "esm", leaf.key.hash, leaf.bytes.size()}}});
    if (objects.empty()) objects = {leaf, dir};
    version.contentHash = dir.key.hash;
    version.compatibilityDate = "2025-01-01";
    if (!version.assets) version.mainModule = "index.js";
    version.versionId = "live";
    auto object = definition(id, name, version);
    auto& worker = manifest.workers[name];
    worker.active = ManifestPointer{version.versionId, object.key.hash};
    worker.versions[version.versionId] = {object.key.hash, manifest.revision};
    objects.push_back(std::move(object));
  }

  Tenant get() const {
    return std::make_shared<LoadedTenant>(manifest, std::vector<Claim>{},
        std::make_shared<const std::vector<CodeObject>>(objects));
  }
};

Tenant caller(std::string id, uint64_t revision = 1, std::string worker = "p/policy",
    std::string params = "{}") {
  View view(id, revision);
  if (!worker.empty()) view.manifest.outbound = TenantOutbound{worker, "Policy", params};
  return view.get();
}

Tenant policy(std::string id = "p", uint64_t revision = 1) {
  View view(id, revision);
  VersionDefinition version;
  version.variables.push_back({"COLOR", "text", std::to_string(revision)});
  view.add("policy", version);
  return view.get();
}

struct Fake final: TenantAccess {
  using TenantAccess::notifyWithdrawal;
  std::map<std::string, Lookup> results;
  std::map<std::string, size_t> calls, loads;
  std::map<std::string, Tenant> residents;
  // The real catalog shares cold storage work below its resident and
  // withdrawal checks. A delayed reply from a warm hit is private.
  struct Cold {
    Lookup answer;
    bool fail;
    kj::ForkedPromise<void> ready;
  };
  std::weak_ptr<Cold> loading;
  std::string coldId;
  size_t capacity = 0;
  std::map<std::string, kj::Promise<void>> delays;
  std::set<std::string> failures;
  std::multiset<std::string> pins;

  kj::Own<kj::PromiseFulfiller<void>> delay(std::string id) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    delays.emplace(id, kj::mv(gate.promise));
    return kj::mv(gate.fulfiller);
  }

  kj::Own<kj::PromiseFulfiller<void>> cold(std::string id) {
    coldId = id;
    return delay(id);
  }

  kj::Promise<Lookup> byId(std::string id) override {
    ++calls[id];
    if (auto it = residents.find(id); it != residents.end()) co_return it->second;
    auto answer = results.contains(id) ? results.at(id) : Lookup(LookupError::NOT_FOUND);
    auto gate = delays.extract(id);
    bool fail = failures.contains(id);
    if (id == coldId) {
      auto load = loading.lock();
      if (gate) {
        load = std::make_shared<Cold>(answer, fail, gate.mapped().fork());
        loading = load;
        ++loads[id];
      }
      if (load && load->answer == answer) {
        co_await load->ready.addBranch();
        KJ_REQUIRE(!load->fail, "cold read failed");
        co_return load->answer;
      }
    }
    ++loads[id];
    if (gate) co_await kj::mv(gate.mapped());
    KJ_REQUIRE(!fail, "store unavailable");
    if (capacity && residents.size() >= capacity) {
      auto free = std::ranges::find_if(residents, [&](auto& entry) {
        return entry.first != DEFAULT_TENANT && !pins.contains(entry.first);
      });
      if (free == residents.end()) co_return LookupError::CACHE_FULL;
      residents.erase(free);
      residents.emplace(id, std::get<Tenant>(answer));
    }
    co_return answer;
  }
  void pin(const Tenant& view) override {
    auto& id = view->manifest.tenantId;
    // Pinning checks availability by id, not revision (TenantCatalog::pin).
    KJ_REQUIRE(residents.contains(id) && !failures.contains(id), "source is no longer resident");
    pins.insert(id);
  }
  void unpin(std::string id) override {
    auto it = pins.find(id);
    check(it != pins.end(), "unbalanced release");
    pins.erase(it);
  }
};

void selection(kj::WaitScope& wait) {
  Fake catalog;
  Dependencies deps(catalog);
  auto direct = caller("a", 1, "");
  auto result = deps.resolve(direct).wait(wait);
  auto& plain = std::get<RequestTenants>(result);
  check(plain.source == direct && !plain.outbound, "unattached source needs no policy");

  View local("a", 2);
  local.manifest.outbound = TenantOutbound{"a/policy"};
  local.add("policy");
  auto self = local.get();
  auto stall = catalog.delay("a");
  auto selected = deps.resolve(self);
  check(selected.poll(wait), "a local policy waited for its own tenant");
  pair(selected.wait(wait), self, self);
  catalog.notifyWithdrawal("a");
  check(!DependenciesTest::checked(deps, "a"), "local policy kept a withdrawn verdict");
  local.manifest.revision++;
  local.manifest.workers.at("policy").active.reset();
  refused(deps.resolve(local.get()).wait(wait), LookupError::NOT_FOUND);
  check(catalog.calls.empty() && deps.dependents("a").empty(), "local lookup or recursive edge");

  View other("p");
  other.manifest.outbound = TenantOutbound{"a/policy"};
  other.add("policy");
  Tenant target = other.get();
  catalog.results["p"] = target;
  local.manifest.revision++;
  local.manifest.outbound = TenantOutbound{"p/policy"};
  local.add("policy");
  auto a = local.get();
  catalog.residents["a"] = a;
  pair(deps.resolve(a).wait(wait), a, target);
  check(catalog.calls.size() == 2 && catalog.calls.at("a") == 1 && catalog.calls.at("p") == 1 &&
      catalog.loads.size() == 1 && catalog.loads.at("p") == 1, "resolved by short name or followed policy again");
  check(deps.dependents("p") == std::vector<std::string>{"a"}, "missing reverse link");
  auto removed = caller("a", 5, "");
  check(!std::get<RequestTenants>(deps.resolve(removed).wait(wait)).outbound, "attachment not removed");
  check(deps.dependents("p").empty(), "removed policy kept a link");
  refused(deps.resolve(a).wait(wait), LookupError::STORAGE_UNAVAILABLE);
  uint64_t revision = 0;
  for (auto worker : {"policy", "p/", "p/q/policy", "Bad/policy", "-p/policy"})
    refused(deps.resolve(caller("bad", ++revision, worker)).wait(wait), LookupError::NOT_FOUND);
  check(catalog.calls.size() == 2 && catalog.calls.at("a") == 1 && catalog.calls.at("p") == 1,
      "looked up a malformed id");
}

void attachmentRules(kj::WaitScope& wait) {
  Fake catalog;
  Dependencies deps(catalog);
  uint64_t revision = 0;
  for (auto id : {"routes", "generation", "default"}) {
    auto p = policy(id);
    catalog.results[id] = p;
    auto a = caller("a", ++revision, std::string(id) + "/policy");
    catalog.residents["a"] = a;
    pair(deps.resolve(a).wait(wait), a, p);
  }
  auto p = policy();
  catalog.results["p"] = p;
  auto sized = [](size_t n) { return R"({"x":")" + std::string(n - 8, 'v') + R"("})"; };
  auto nested = [](size_t n) {
    return R"({"x":)" + std::string(n - 1, '[') + "0" + std::string(n - 1, ']') + "}";
  };
  for (auto params : {sized(MAX_OUTBOUND_PARAMS_BYTES), nested(MAX_OUTBOUND_PARAMS_DEPTH)}) {
    auto a = caller("a", ++revision, "p/policy", params);
    catalog.residents["a"] = a;
    pair(deps.resolve(a).wait(wait), a, p);
  }
  for (auto params : {sized(MAX_OUTBOUND_PARAMS_BYTES + 1), nested(MAX_OUTBOUND_PARAMS_DEPTH + 1)})
    refused(deps.resolve(caller("a", ++revision, "p/policy", params)).wait(wait), LookupError::NOT_FOUND);
}

void validity(kj::WaitScope& wait) {
  auto a = caller("a");
  auto reject = [&](const View& view, const Tenant& source) {
    Fake catalog;
    Dependencies deps(catalog);
    catalog.results["p"] = view.get();
    catalog.residents["a"] = source;
    refused(deps.resolve(source).wait(wait), LookupError::NOT_FOUND);
    check(catalog.pins.empty(), "invalid provider retained a pin");
  };
  View empty("p");
  reject(empty, a);
  View good("p");
  good.add("policy");
  for (auto params : {R"({"COWORKERD_OUTBOUND_SOURCE":1})", "[]", R"({"k":1,"k":2})"})
    reject(good, caller("a", 1, "p/policy", params));
  auto broken = good;
  broken.manifest.status = "deleting";
  reject(broken, a);
  broken = good;
  broken.manifest.workers.at("policy").versions.clear();
  reject(broken, a);
  broken = good;
  broken.manifest.workers.at("policy").active->definitionHash.assign(64, '0');
  reject(broken, a);
  broken = good;
  broken.objects.back().bytes += ' ';
  reject(broken, a);
  broken = good;
  broken.objects.pop_back();
  reject(broken, a);
  broken = good;
  broken.objects.back().key.tenantId = "another";
  reject(broken, a);
  broken = good;
  broken.manifest.workers["policy"].active->versionId = "old";
  broken.manifest.workers["policy"].versions["old"] = broken.manifest.workers["policy"].versions.at("live");
  reject(broken, a);
  View wrong("p");
  wrong.add("another");
  wrong.manifest.workers["policy"] = wrong.manifest.workers.at("another");
  reject(wrong, a);

  View graph("p");
  VersionDefinition root, child;
  root.bindings.push_back({"NEXT", "p/helper"});
  graph.add("policy", root);
  reject(graph, a);
  child.bindings.push_back({"BACK", "p/policy"});
  child.secrets = {"TOKEN"};
  graph.add("helper", child);
  reject(graph, a);
  graph.manifest.workers.at("helper").secrets["TOKEN"] = {};
  reject(graph, caller("a", 1, "p/policy", R"({"NEXT":3})"));
  auto accepts = [&](const View& view) {
    Fake catalog;
    Dependencies deps(catalog);
    Tenant p = view.get();
    catalog.results["p"] = p;
    catalog.residents["a"] = a;
    pair(deps.resolve(a).wait(wait), a, p);
  };
  accepts(graph);
  graph.manifest.workers.at("helper").active.reset();
  reject(graph, a);
  VersionDefinition assets;
  assets.assets = true;
  View staticOnly("p");
  staticOnly.add("policy", assets);
  reject(staticOnly, a);

  View bound("p");
  VersionDefinition version;
  version.variables.push_back({"MODE", "text", "test"});
  version.secrets.push_back("KEY");
  version.durableObjects = {{"DO", "Class"}, {"DB", DATABASE_CLASS_NAME, "data"}};
  version.declaredClasses = {"Class"};
  bound.add("policy", version);
  auto& worker = bound.manifest.workers.at("policy");
  worker.secrets["KEY"] = {};
  reject(bound, a);
  worker.namespaces["Class"].status = "active";
  bound.manifest.databases["data"].status = "restoring";
  reject(bound, a);
  bound.manifest.databases["data"].status = "active";
  accepts(bound);
  for (auto name : {"MODE", "KEY", "DO", "DB"})
    reject(bound, caller("a", 1, "p/policy", std::string("{\"") + name + "\":0}"));
  version.variables[0].name = OUTBOUND_SOURCE_BINDING;
  View reserved("p");
  reserved.add("policy", version);
  reserved.manifest.workers.at("policy").secrets = worker.secrets;
  reserved.manifest.workers.at("policy").namespaces = worker.namespaces;
  reserved.manifest.databases = bound.manifest.databases;
  reject(reserved, a);
}

void closureLimit(kj::WaitScope& wait) {
  for (auto count : {MAX_DEPLOYMENT_CLOSURE, MAX_DEPLOYMENT_CLOSURE + 1}) {
    Fake catalog;
    Dependencies deps(catalog);
    View view("p");
    for (size_t i = 0; i < count; ++i) {
      VersionDefinition version;
      if (i + 1 < count) version.bindings.push_back({"NEXT", "p/w" + std::to_string(i + 1)});
      view.add(i ? "w" + std::to_string(i) : "policy", version);
    }
    auto p = view.get();
    catalog.results["p"] = p;
    auto a = caller("a");
    catalog.residents["a"] = a;
    auto result = deps.resolve(a).wait(wait);
    if (count > MAX_DEPLOYMENT_CLOSURE) refused(result, LookupError::NOT_FOUND);
    else pair(result, a, p);
  }
}

void refreshAndEviction(kj::WaitScope& wait) {
  Fake catalog;
  Dependencies deps(catalog);
  auto a = caller("a");
  auto b = caller("b", 1, "p/policy", R"({"BLOCK":true})");
  auto c = caller("c", 1, "q/policy");
  auto old = policy();
  auto q = policy("q");
  catalog.results = {{"p", old}, {"q", q}};
  catalog.residents = {{"a", a}, {"b", b}, {"c", c}};
  auto first = pair(deps.resolve(a).wait(wait), a, old);
  pair(deps.resolve(b).wait(wait), b, old);
  pair(deps.resolve(c).wait(wait), c, q);
  auto hash = [](const Tenant& t) { return t->manifest.workers.at("policy").active->definitionHash; };
  auto originalHash = hash(old);
  View changed("p", 2);
  VersionDefinition version;
  version.variables.push_back({"BLOCK", "text", "yes"});
  changed.add("policy", version);
  auto next = changed.get();
  check(hash(next) != originalHash, "fixture did not replace the definition");
  catalog.results["p"] = next;
  catalog.calls.clear();
  catalog.loads.clear();
  // Same hook for an ordinary change and a periodic recheck after a lost hint.
  auto counts = [&] {
    return std::array{DependenciesTest::validations(deps, "a"), DependenciesTest::validations(deps, "b"),
        DependenciesTest::validations(deps, "c")};
  };
  auto expected = counts();
  ++expected[0];
  ++expected[1];
  deps.refresh("p").wait(wait);
  check(counts() == expected, "refresh must validate exactly A and B before the next resolve");
  deps.refresh("unrelated").wait(wait);
  check(counts() == expected, "unrelated recheck revalidated a caller");
  check(catalog.calls.size() == 1 && catalog.calls.at("p") == 1 &&
      catalog.loads.size() == 1 && catalog.loads.at("p") == 1, "refresh scanned unrelated tenants");
  pair(deps.resolve(a).wait(wait), a, next);
  refused(deps.resolve(b).wait(wait), LookupError::NOT_FOUND);
  auto latest = policy("p", 3);
  catalog.results["p"] = latest;
  deps.refresh("p").wait(wait);
  pair(deps.resolve(b).wait(wait), b, latest);

  catalog.failures.insert("p");
  bool failed = false;
  try {
    deps.refresh("p").wait(wait);
  } catch (const kj::Exception&) {
    failed = true;
  }
  check(failed, "refresh hid a read failure");
  // The failed recheck did not withdraw the verified snapshot. A normal
  // resident hit can still use it without revalidating the attachment.
  auto stillChecked = counts();
  catalog.failures.clear();
  pair(deps.resolve(a).wait(wait), a, latest);
  check(counts() == stillChecked, "uncertainty discarded the verified view");
  catalog.failures.insert("p");
  refused(deps.resolve(a).wait(wait), LookupError::STORAGE_UNAVAILABLE);
  catalog.failures.clear();
  for (auto error : {LookupError::STORAGE_UNAVAILABLE, LookupError::CACHE_FULL, LookupError::MISS_LIMIT}) {
    catalog.results["p"] = error;
    refused(deps.resolve(a).wait(wait), error);
  }
  catalog.results["p"] = q;
  refused(deps.resolve(a).wait(wait), LookupError::STORAGE_UNAVAILABLE);
  catalog.results["p"] = old;
  refused(deps.resolve(a).wait(wait), LookupError::STORAGE_UNAVAILABLE);
  catalog.results.erase("p");
  deps.refresh("p").wait(wait);
  refused(deps.resolve(a).wait(wait), LookupError::NOT_FOUND);
  refused(deps.resolve(b).wait(wait), LookupError::NOT_FOUND);
  deps.evicted("p");
  deps.evicted("a");
  deps.evicted("b");
  check(deps.dependents("p").empty() && deps.dependents("q") == std::vector<std::string>{"c"},
      "eviction damaged independent links");
  catalog.calls.clear();
  deps.refresh("p").wait(wait);
  check(catalog.calls.empty() && catalog.pins.empty(), "evicted callers caused reads or retained pins");
  old.reset();
  a.reset();
  check(first.source->manifest.tenantId == "a" && first.outbound.value()->manifest.revision == 1 &&
      hash(*first.outbound) == originalHash &&
      readDefinition((*first.outbound)->content->back()).variables.at(0).value == "1",
      "a running request switched definitions during refresh or eviction");
}

void delayed(kj::WaitScope& wait) {
  Fake catalog;
  Dependencies deps(catalog);
  auto a = caller("a"), b = caller("b");
  auto old = policy(), current = policy("p", 2);
  catalog.failures.insert("a");
  refused(deps.resolve(a).wait(wait), LookupError::STORAGE_UNAVAILABLE);
  check(deps.dependents("p").empty() && catalog.calls.empty(), "unavailable source left a link");
  catalog.failures.clear();
  catalog.results["p"] = old;
  catalog.residents = {{"a", a}, {"b", b}};
  auto gate = catalog.cold("p");
  auto one = deps.resolve(a);
  auto two = deps.resolve(b);
  check(!one.poll(wait) && !two.poll(wait) && catalog.loads["p"] == 1 &&
      catalog.pins == std::multiset<std::string>{"a", "b"}, "callers did not share a load");
  auto replacement = caller("a", 2, "p/policy", R"({"COLOR":0})");
  catalog.residents["a"] = replacement;
  auto changed = deps.resolve(replacement);
  check(!changed.poll(wait) && catalog.loads["p"] == 1, "parameter change lost shared load");
  gate->fulfill();
  refused(one.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  refused(changed.wait(wait), LookupError::NOT_FOUND);
  pair(two.wait(wait), b, old);
  catalog.coldId.clear();

  gate = catalog.delay("p");
  auto late = deps.refresh("p");
  check(!late.poll(wait), "refresh did not stall");
  catalog.results["p"] = current;
  deps.refresh("p").wait(wait);
  gate->fulfill();
  bool stale = false;
  try {
    late.wait(wait);
  } catch (const kj::Exception&) {
    stale = true;
  }
  check(stale, "old refresh superseded newer application");
  pair(deps.resolve(b).wait(wait), b, current);

  gate = catalog.delay("p");
  auto pending = deps.resolve(b);
  check(!pending.poll(wait), "read did not stall");
  deps.evicted("p");
  gate->fulfill();
  refused(pending.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  pair(deps.resolve(b).wait(wait), b, current);
  gate = catalog.delay("p");
  {
    auto cancelled = deps.resolve(b);
    check(!cancelled.poll(wait), "cancellable lookup completed early");
  }
  check(!gate->isWaiting() && catalog.pins.empty(), "abandoned lookup kept a reader or pin");
  pair(deps.resolve(b).wait(wait), b, current);
}

// Exercise the real catalog's two withdrawal paths. Only storage and
// delivery of the captured byId result are controlled by the test.
struct Store final: CatalogSource {
  std::map<std::string, Tenant> views{{"default", caller("default", 1, "")},
      {"a", caller("a")}, {"b", caller("b")}, {"p", policy()}};
  bool oversized = false;
  uint64_t now = 0;
  std::map<std::string, kj::Promise<void>> delays;
  kj::Own<kj::PromiseFulfiller<void>> delay(std::string id) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    delays.emplace(id, kj::mv(gate.promise));
    return kj::mv(gate.fulfiller);
  }
  uint64_t monotonicMs() const override { return now; }
  kj::Promise<std::optional<Claim>> latest(std::string) override { return std::optional<Claim>{}; }
  kj::Promise<std::optional<Manifest>> read(std::string id) override {
    if (auto gate = delays.extract(id)) co_await kj::mv(gate.mapped());
    if (id == "p" && oversized) {
      auto error = KJ_EXCEPTION(FAILED, "oversized live head");
      error.setDetail(OVERSIZED_HEAD_DETAIL, kj::heapArray(kj::str(2).asBytes()));
      throw kj::mv(error);
    }
    if (!views.contains(id)) co_return std::nullopt;
    co_return views.at(id)->manifest;
  }
  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string) override {
    return std::optional<NamespaceRegistration>{};
  }
  kj::Promise<std::vector<CodeObject>> content(const Manifest& manifest) override {
    return *views.at(manifest.tenantId)->content;
  }
  bool matchesDefinition(const Manifest& m, const CodeObject& o) const override {
    return state::matchesDefinition(m, o);
  }
  Tenant selectRoute(std::string_view, std::string_view, std::span<const Tenant>) const override {
    return {};
  }
};

struct DelayedCatalog final: TenantCatalog {
  using TenantCatalog::TenantCatalog;
  size_t lookups = 0;
  kj::Promise<void>* gate = nullptr;
  kj::Promise<Lookup> byId(std::string id) override {
    ++lookups;
    auto result = co_await TenantCatalog::byId(id);
    if (id == "p" && gate) {
      auto pending = kj::mv(*gate);
      gate = nullptr;
      co_await pending;
    }
    co_return result;
  }
};

void withdrawnProvider(kj::WaitScope& wait) {
  for (bool recoverFirst : {false, true}) {
    Store store;
    ManifestContentGraph graph;
    DelayedCatalog catalog(store, fixtureLimits(4, 20, 100, 100, 1000, 100), "base.test", graph);
    catalog.start({}).wait(wait);
    Dependencies deps(catalog);
    auto get = [&](std::string id) { return std::get<Tenant>(catalog.byId(id).wait(wait)); };
    auto change = [&](uint64_t revision) {
      return catalog.refresh({{{"0000000000000001", revision}}, {Change{{{"p", revision}}, {}, {}}}, false});
    };
    auto a = get("a"), b = get("b"), old = get("p");
    auto held = pair(deps.resolve(a).wait(wait), a, old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    catalog.gate = &gate.promise;
    auto pending = deps.resolve(a);
    check(!pending.poll(wait) && !catalog.gate && DependenciesTest::checked(deps, "a"),
        "A did not capture P1");
    // The request branch will be cancelled. Keep a separate poll carrying
    // the same P1 so an actual late answer still exercises the fence.
    auto pollGate = kj::newPromiseAndFulfiller<void>();
    catalog.gate = &pollGate.promise;
    auto poll = deps.refresh("p");
    check(!poll.poll(wait) && !catalog.gate, "poll did not capture P1");
    store.oversized = true;
    auto lookups = catalog.lookups;
    bool failed = false;
    try {
      change(2).wait(wait);
    } catch (const kj::Exception&) {
      failed = true;
    }
    check(failed && catalog.loadedIds().size() == 4 && catalog.lookups == lookups &&
        !DependenciesTest::checked(deps, "a") && DependenciesTest::validations(deps, "a") == 1,
        "in-place withdrawal must invalidate without lookup or recomputation");
    auto fresh = deps.resolve(b);
    check(fresh.poll(wait), "B waited behind an answer captured before withdrawal");
    refused(fresh.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    Tenant later;
    auto recover = [&] {
      store.oversized = false;
      store.views["p"] = policy("p", 3);
      change(3).wait(wait);
      later = get("p");
      check(later->manifest.revision == 3, "P3 did not publish");
      deps.refresh("p").wait(wait);
      check(DependenciesTest::validations(deps, "a") == 2 &&
          DependenciesTest::validations(deps, "b") == 1, "recovery skipped a dependent");
      pair(deps.resolve(b).wait(wait), b, later);
    };
    if (recoverFirst) recover();
    gate.fulfiller->fulfill();
    refused(pending.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    check(pollGate.fulfiller->isWaiting(), "withdrawal cancelled the independent poll");
    pollGate.fulfiller->fulfill();
    bool stale = false;
    try {
      poll.wait(wait);
    } catch (const kj::Exception&) {
      stale = true;
    }
    check(stale && DependenciesTest::checked(deps, "a") == recoverFirst, "late poll reinstated P1");
    if (!recoverFirst) recover();
    pair(deps.resolve(a).wait(wait), a, later);
    store.views.erase("p");
    change(4).wait(wait);
    check(catalog.loadedIds().size() == 3 && !DependenciesTest::checked(deps, "a") &&
        !DependenciesTest::checked(deps, "b"), "removing a provider kept a cached verdict");
    refused(deps.resolve(a).wait(wait), LookupError::NOT_FOUND);
    pair(held, a, old);
  }
}

void uncertainProvider(kj::WaitScope& wait) {
  Fake catalog;
  Dependencies deps(catalog);
  auto a = caller("a"), p = policy();
  catalog.residents["a"] = a;
  catalog.results["p"] = p;
  pair(deps.resolve(a).wait(wait), a, p);
  auto gate = catalog.delay("p");
  auto pending = deps.resolve(a);
  check(!pending.poll(wait), "verified read did not stall");
  catalog.failures.insert("p");
  bool failed = false;
  try {
    deps.refresh("p").wait(wait);
  } catch (const kj::Exception&) {
    failed = true;
  }
  check(failed && DependenciesTest::checked(deps, "a"), "inconclusive read withdrew the provider");
  gate->fulfill();
  pair(pending.wait(wait), a, p);
  catalog.failures.clear();
  auto blocked = catalog.cold("p");
  auto first = deps.resolve(a);
  auto second = deps.resolve(a);
  check(!first.poll(wait) && !second.poll(wait), "expected two waiters for P");
  auto calls = catalog.calls;
  catalog.notifyWithdrawal("p");
  check(!DependenciesTest::checked(deps, "a") && catalog.calls == calls && catalog.pins.count("a") == 1,
      "withdrawal must invalidate synchronously without reentering the catalog");
  check(first.poll(wait) && second.poll(wait) && !blocked->isWaiting() && catalog.pins.empty(),
      "withdrawn requests did not release their shared pin");
  refused(first.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  refused(second.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  deps.refresh("p").wait(wait);
  check(DependenciesTest::validations(deps, "a") == 2, "reloaded snapshot reused its withdrawn verdict");
}

struct LiveCatalog {
  kj::WaitScope& wait;
  Store store;
  ManifestContentGraph graph;
  DelayedCatalog catalog;
  Dependencies deps;
  Tenant a, b;
  LiveCatalog(kj::WaitScope& wait, uint64_t slots, uint64_t allowance = 100)
      : wait(wait), catalog(store, fixtureLimits(slots, 20, 100, allowance, 1000, 100), "base.test", graph),
        deps(catalog) {
    store.views["b"] = caller("b", 1, "q/policy");
    store.views["q"] = policy("q");
    catalog.start({}).wait(wait);
    a = get("a");
    b = get("b");
  }
  Tenant get(std::string id) { return std::get<Tenant>(catalog.byId(id).wait(wait)); }
  void refresh(std::string id, uint64_t revision) {
    catalog.refresh({{{"0000000000000001", revision}}, {Change{{{id, revision}}, {}, {}}}, false}).wait(wait);
  }
  void loadQ() {
    auto result = deps.resolve(b).wait(wait);
    check(std::holds_alternative<RequestTenants>(result), "obsolete work blocked B's cold Q");
    pair(result, b, get("q"));
  }
};

void partialRecheck(kj::WaitScope& wait) {
  LiveCatalog f(wait, 3);
  auto p = f.store.delay("p");
  auto pending = f.deps.resolve(f.a);
  check(!pending.poll(wait) && !f.store.delays.contains("p"), "A1 did not start loading P");
  // A2 retargeted to Q. A different writer edited only the note in A3.
  f.store.views["a"] = caller("a", 2, "q/policy");
  auto latest = std::make_shared<LoadedTenant>(*f.store.views.at("a"));
  latest->manifest.revision = 3;
  latest->manifest.note = "unrelated edit";
  latest->manifest.writer = "0000000000000002";
  f.store.views["a"] = latest;
  auto system = f.store.delay("default");
  f.store.now = 100;
  auto recheck = f.catalog.recheckDue();
  check(!recheck.poll(wait) && f.get("a")->manifest.revision == 3 && system->isWaiting(),
      "A3 did not publish during the blocked recheck");
  check(f.deps.dependents("p").empty(), "A3 retained A1's outgoing link");
  f.loadQ();
  check(!p->isWaiting() && pending.poll(wait), "A1 still waits for P after replacement");
  refused(pending.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  system->fulfill();
  recheck.wait(wait);
  // B is the only evictable slot. No call to Dependencies::evicted.
  f.catalog.pin(f.get("q"));
  f.catalog.evict();
  check(f.deps.dependents("q").empty(), "removed B retained an outgoing link");
  f.catalog.unpin("q");
}

void withdrawalPin(kj::WaitScope& wait) {
  LiveCatalog f(wait, 4);
  f.catalog.pin(f.get("p"));  // independent ownership pin
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.catalog.gate = &gate.promise;
  auto pending = f.deps.resolve(f.a);
  check(!pending.poll(wait) && !f.catalog.gate, "P1 not captured");
  refused(f.deps.resolve(f.b).wait(wait), LookupError::CACHE_FULL);
  f.store.oversized = true;
  bool failed = false;
  try {
    f.refresh("p", 2);
  } catch (const kj::Exception&) {
    failed = true;
  }
  check(failed, "oversized P2 accepted");
  f.loadQ();
  check(!gate.fulfiller->isWaiting() && pending.poll(wait), "withdrawal did not wake A");
  refused(pending.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  f.catalog.unpin("p");
}

void detachedReads(kj::WaitScope& wait) {
  LiveCatalog f(wait, 3);
  std::vector<kj::Promise<ResolvedTenants>> pending;
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> gates;
  for (uint64_t revision = 1; revision <= 3; ++revision) {
    auto a = f.get("a");
    auto provider = tenantOf(a->manifest.outbound->worker);
    gates.push_back(f.store.delay(provider));
    pending.push_back(f.deps.resolve(a));
    check(!pending.back().poll(wait) && !f.store.delays.contains(provider), "cold branch did not stall");
    f.store.views["a"] = caller("a", revision + 1, "p" + std::to_string(revision) + "/policy");
    f.refresh("a", revision + 1);
    f.deps.evicted("a");
  }
  f.loadQ();
  for (size_t i = 0; i < pending.size(); ++i) {
    check(!gates[i]->isWaiting() && pending[i].poll(wait), "detached branch kept a catalog read");
    refused(pending[i].wait(wait), LookupError::STORAGE_UNAVAILABLE);
  }
}

void sharedRead(kj::WaitScope& wait) {
  LiveCatalog f(wait, 4);
  auto gate = f.store.delay("p");
  auto a = f.deps.resolve(f.a);
  auto other = f.catalog.byId("p");
  check(!a.poll(wait) && !other.poll(wait), "P did not stall for both readers");
  f.store.now = 100;
  f.catalog.recheckDue().wait(wait);
  check(!a.poll(wait) && f.deps.dependents("p") == std::vector<std::string>{"a"},
      "an unchanged caller was detached during recheck");
  f.deps.evicted("a");
  check(a.poll(wait) && !other.poll(wait) && gate->isWaiting(), "did not cancel only A's branch");
  refused(a.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  gate->fulfill();
  auto p = std::get<Tenant>(other.wait(wait));
  check(p == f.get("p"), "shared provider did not publish");
}

void delayedAdmission(kj::WaitScope& wait) {
  auto exercise = [&](LookupError error, bool withdraw, bool overlap = false) {
    LiveCatalog f(wait, 3, 2);  // A and B consumed this window's allowance
    if (error == LookupError::CACHE_FULL) f.catalog.pin(f.b);
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.catalog.gate = &gate.promise;
    auto pending = f.deps.resolve(f.a);
    check(!pending.poll(wait) && !f.catalog.gate, "admission result not captured");
    if (error == LookupError::CACHE_FULL) f.catalog.unpin("b");
    f.store.now = 1000;
    if (withdraw) f.get("p");
    // Another request on the same attachment can capture P1 in the
    // next window. Only the first request owns the admission refusal.
    auto otherGate = kj::newPromiseAndFulfiller<void>();
    std::optional<kj::Promise<ResolvedTenants>> other;
    if (overlap) {
      f.catalog.gate = &otherGate.promise;
      other.emplace(f.deps.resolve(f.a));
      check(!other->poll(wait) && !f.catalog.gate, "second lookup did not capture P1");
    }
    f.store.views.erase("p");
    if (withdraw) {
      f.refresh("p", 2);
      check(pending.poll(wait) && !gate.fulfiller->isWaiting(), "withdrawal left a refused request waiting");
    } else {
      f.deps.refresh("p").wait(wait);
      gate.fulfiller->fulfill();
    }
    refused(pending.wait(wait), error);
    if (other) {
      check(other->poll(wait) && !otherGate.fulfiller->isWaiting(), "withdrawn P1 was still pending");
      refused(other->wait(wait), LookupError::STORAGE_UNAVAILABLE);
    }
    refused(f.deps.resolve(f.a).wait(wait), LookupError::NOT_FOUND);
    check(DependenciesTest::validations(f.deps, "a") == 0, "admission refusal published a policy");
  };
  for (auto error : {LookupError::MISS_LIMIT, LookupError::CACHE_FULL}) {
    exercise(error, false);
    exercise(error, true);
    exercise(error, true, true);
  }
}

void obsoletePin(kj::WaitScope& wait) {
  for (bool retarget : {false, true}) {
    Fake catalog;
    Dependencies deps(catalog);
    auto a = caller("a"), b = caller("b", 1, "q/policy"), q = policy("q");
    catalog.capacity = 3;
    catalog.residents = {{"default", caller("default", 1, "")}, {"a", a}, {"b", b}};
    catalog.results = {{"p", policy()}, {"q", q}};
    auto gate = catalog.cold("p");
    auto pending = deps.resolve(a);
    check(!pending.poll(wait), "P did not stall");
    refused(deps.resolve(b).wait(wait), LookupError::CACHE_FULL);
    if (retarget) {
      auto direct = caller("a", 2, "");
      catalog.residents["a"] = direct;
      auto result = deps.resolve(direct).wait(wait);
      check(!std::get<RequestTenants>(result).outbound, "retained obsolete policy");
    } else {
      deps.evicted("a");
    }
    check(catalog.pins.empty(), "obsolete attachment kept A pinned");
    pair(deps.resolve(b).wait(wait), b, q);
    check(!gate->isWaiting() && pending.poll(wait), "obsolete branch still reading P");
    refused(pending.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    check(catalog.pins.empty(), "late release unbalanced pins");
  }
}

void unchangedRecheck(kj::WaitScope& wait) {
  for (bool cancel : {false, true}) {
    Fake catalog;
    Dependencies deps(catalog);
    auto a = caller("a"), p = policy();
    catalog.results["p"] = p;
    catalog.residents["a"] = a;
    pair(deps.resolve(a).wait(wait), a, p);
    auto request = deps.resolve(a);
    {
      auto recheck = deps.refresh("p");
      if (!cancel) recheck.wait(wait);
    }
    pair(request.wait(wait), a, p);
    // Reverse completion order as well, with a re-read of the same
    // immutable revision in a different catalog snapshot.
    auto gate = catalog.delay("p");
    auto first = deps.resolve(a);
    check(!first.poll(wait), "unchanged provider reply did not stall");
    catalog.results["p"] = policy();
    deps.refresh("p").wait(wait);
    gate->fulfill();
    pair(first.wait(wait), a, p);
  }
}

void lateSelection(kj::WaitScope& wait) {
  Fake catalog;
  Dependencies deps(catalog);
  auto old = caller("a"), current = caller("a", 2, "q/policy"), q = policy("q");
  catalog.results = {{"p", policy()}, {"q", q}};
  catalog.residents["a"] = current;
  pair(deps.resolve(current).wait(wait), current, q);
  deps.evicted("a");
  auto late = deps.resolve(old).wait(wait);
  check(deps.dependents("p").empty() && !catalog.calls.contains("p") && catalog.pins.empty(),
      "late A1 restored its obsolete link or loaded P");
  refused(late, LookupError::STORAGE_UNAVAILABLE);
  pair(deps.resolve(current).wait(wait), current, q);
  check(deps.dependents("q") == std::vector<std::string>{"a"}, "lost A2 link");
}

void lateFailure(kj::WaitScope& wait) {
  Fake catalog;
  Dependencies deps(catalog);
  auto a = caller("a"), next = caller("a", 2, "q/policy"), p = policy(), q = policy("q");
  catalog.results = {{"p", p}, {"q", q}};
  catalog.residents["a"] = a;
  pair(deps.resolve(a).wait(wait), a, p);
  catalog.failures.insert("p");
  auto gate = catalog.delay("p");
  auto refresh = deps.refresh("p");
  check(!refresh.poll(wait), "failure not delayed");
  catalog.residents["a"] = next;
  pair(deps.resolve(next).wait(wait), next, q);
  gate->fulfill();
  bool rejected = false;
  try {
    refresh.wait(wait);
  } catch (const kj::Exception&) {
    rejected = true;
  }
  check(rejected, "lost refresh failure after last caller left");
  check(deps.dependents("p").empty() && deps.dependents("q") == std::vector<std::string>{"a"},
      "late error damaged replacement");
}

// Start A and B, update P, retarget A to Q, evict B, finish the first
// read of P. A retarget and eviction follow their respective starts.
// The first read may finish before the second caller joins it.
void schedules(kj::WaitScope& wait) {
  auto a = caller("a"), b = caller("b"), replacement = caller("a", 2, "q/policy");
  auto p1 = policy(), p2 = policy("p", 2), q = policy("q");
  size_t count = 0;
  std::string order = "ABELRU";
  do {
    auto before = [&](char x, char y) { return order.find(x) < order.find(y); };
    if (before('R', 'A') || before('E', 'B') || (before('L', 'A') && before('L', 'B'))) continue;
    for (bool lost : {false, true}) {
      Fake catalog;
      Dependencies deps(catalog);
      catalog.results = {{"p", p1}, {"q", q}};
      catalog.residents = {{"a", a}, {"b", b}};
      auto gate = catalog.cold("p");
      if (lost) catalog.failures.insert("p");
      struct Request {
        Tenant source;
        std::optional<kj::Promise<ResolvedTenants>> pending;
        std::optional<RequestTenants> held;
        Tenant expected;
        bool started = false;
      };
      Request left{a}, right{b};
      bool updated = false, retargeted = false, evicted = false, released = false;
      bool replacedRead = false;
      auto start = [&](Request& request) {
        bool first = !left.started && !right.started;
        request.started = true;
        auto result = deps.resolve(request.source);
        // Once the last branch leaves, a later caller starts a fresh read.
        bool liveReader = (left.pending && !retargeted) || (right.pending && !evicted);
        if (first || (!released && !replacedRead && liveReader)) {
          check(!result.poll(wait) && catalog.loads["p"] == 1, "first load not shared " + order);
          catalog.failures.clear();
          request.pending.emplace(kj::mv(result));
          if (!lost) request.expected = updated ? p2 : p1;
        } else {
          if (!released && !replacedRead)
            check(!gate->isWaiting(), "last detached branch kept the cold load " + order);
          request.expected = updated ? p2 : p1;
          request.held = pair(result.wait(wait), request.source, request.expected);
        }
      };
      auto finish = [&](Request& request) {
        if (!request.pending) return;
        auto result = request.pending->wait(wait);
        request.pending.reset();
        if (!request.expected) refused(result, LookupError::STORAGE_UNAVAILABLE);
        else request.held = pair(result, request.source, request.expected);
      };
      for (char step : order) {
        switch (step) {
          case 'A': start(left); break;
          case 'B': start(right); break;
          case 'R':
            retargeted = true;
            catalog.residents["a"] = replacement;
            if (left.pending) left.expected.reset();
            pair(deps.resolve(replacement).wait(wait), replacement, q);
            if (left.pending) check(left.pending->poll(wait), "retarget left A stalled " + order);
            break;
          case 'E':
            evicted = true;
            if (right.pending) right.expected.reset();
            deps.evicted("b");
            if (right.pending) check(right.pending->poll(wait), "eviction left B stalled " + order);
            break;
          case 'U':
            updated = true;
            replacedRead = left.started || right.started;
            if (left.pending) left.expected.reset();
            if (right.pending) right.expected.reset();
            catalog.results["p"] = p2;
            deps.refresh("p").wait(wait);
            break;
          case 'L':
            released = true;
            gate->fulfill();
            finish(left);
            finish(right);
            break;
        }
        std::vector<std::string> expected;
        if (left.started && !retargeted) expected.push_back("a");
        if (right.started && !evicted) expected.push_back("b");
        check(deps.dependents("p") == expected && deps.dependents("q") ==
            (retargeted ? std::vector<std::string>{"a"} : std::vector<std::string>{}), "links " + order);
        for (auto request : {&left, &right}) {
          if (request->held) pair(*request->held, request->source, request->expected);
        }
      }
      check(catalog.pins.empty(), "leaked pin " + order);
      pair(deps.resolve(replacement).wait(wait), replacement, q);
      ++count;
    }
  } while (std::next_permutation(order.begin(), order.end()));
  check(count == 288, "incomplete schedule set");
  std::cout << count << " dependency schedules passed\n";
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  partialRecheck(wait);
  withdrawalPin(wait);
  detachedReads(wait);
  sharedRead(wait);
  delayedAdmission(wait);
  withdrawnProvider(wait);
  uncertainProvider(wait);
  obsoletePin(wait);
  unchangedRecheck(wait);
  lateSelection(wait);
  lateFailure(wait);
  selection(wait);
  attachmentRules(wait);
  validity(wait);
  closureLimit(wait);
  refreshAndEviction(wait);
  delayed(wait);
  schedules(wait);
}
