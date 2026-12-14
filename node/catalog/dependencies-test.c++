#include "dependencies.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <iostream>
#include <map>
#include <set>
#include <source_location>
#include <stdexcept>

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
  std::map<std::string, Lookup> results;
  std::map<std::string, size_t> calls;
  std::map<std::string, kj::Promise<void>> delays;
  std::set<std::string> failures;
  std::multiset<std::string> pins;

  kj::Own<kj::PromiseFulfiller<void>> delay(std::string id) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    delays.emplace(id, kj::mv(gate.promise));
    return kj::mv(gate.fulfiller);
  }

  kj::Promise<Lookup> byId(std::string id) override {
    ++calls[id];
    auto answer = results.contains(id) ? results.at(id) : Lookup(LookupError::NOT_FOUND);
    bool fail = failures.contains(id);
    if (auto gate = delays.extract(id)) co_await kj::mv(gate.mapped());
    KJ_REQUIRE(!fail, "store unavailable");
    co_return answer;
  }
  void pin(const Tenant& view) override {
    KJ_REQUIRE(!failures.contains(view->manifest.tenantId), "source is no longer resident");
    pins.insert(view->manifest.tenantId);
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
  pair(deps.resolve(a).wait(wait), a, target);
  check(catalog.calls.size() == 1 && catalog.calls.at("p") == 1, "resolved by short name or followed policy again");
  check(deps.dependents("p") == std::vector<std::string>{"a"}, "missing reverse link");
  auto removed = caller("a", 5, "");
  check(!std::get<RequestTenants>(deps.resolve(removed).wait(wait)).outbound, "attachment not removed");
  check(deps.dependents("p").empty(), "removed policy kept a link");
  refused(deps.resolve(a).wait(wait), LookupError::STORAGE_UNAVAILABLE);
  uint64_t revision = 0;
  for (auto worker : {"policy", "p/", "p/q/policy", "Bad/policy", "-p/policy"})
    refused(deps.resolve(caller("bad", ++revision, worker)).wait(wait), LookupError::NOT_FOUND);
  check(catalog.calls.size() == 1 && catalog.calls.at("p") == 1, "looked up a malformed id");
}

void attachmentRules(kj::WaitScope& wait) {
  Fake catalog;
  Dependencies deps(catalog);
  uint64_t revision = 0;
  for (auto id : {"routes", "generation", "default"}) {
    auto p = policy(id);
    catalog.results[id] = p;
    auto a = caller("a", ++revision, std::string(id) + "/policy");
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
  // Same hook for an ordinary change and a periodic recheck after a lost hint.
  deps.refresh("p").wait(wait);
  deps.refresh("unrelated").wait(wait);
  check(catalog.calls.size() == 1 && catalog.calls.at("p") == 1, "refresh scanned unrelated tenants");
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
  refused(deps.resolve(a).wait(wait), LookupError::STORAGE_UNAVAILABLE);
  catalog.failures.clear();
  pair(deps.resolve(a).wait(wait), a, latest);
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
  auto gate = catalog.delay("p");
  auto one = deps.resolve(a);
  auto two = deps.resolve(b);
  check(!one.poll(wait) && !two.poll(wait) && catalog.calls["p"] == 1 &&
      catalog.pins == std::multiset<std::string>{"a", "b"}, "callers did not share a load");
  auto replacement = caller("a", 2, "p/policy", R"({"COLOR":0})");
  auto changed = deps.resolve(replacement);
  check(!changed.poll(wait) && catalog.calls["p"] == 1, "parameter change lost shared load");
  gate->fulfill();
  refused(one.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  refused(changed.wait(wait), LookupError::NOT_FOUND);
  pair(two.wait(wait), b, old);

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
      auto gate = catalog.delay("p");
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
        if (first || (!released && !replacedRead && !retargeted && !evicted)) {
          check(!result.poll(wait) && catalog.calls["p"] == 1, "first load not shared " + order);
          catalog.failures.clear();
          request.pending.emplace(kj::mv(result));
          if (!lost) request.expected = updated ? p2 : p1;
        } else {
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
            if (left.pending) left.expected.reset();
            pair(deps.resolve(replacement).wait(wait), replacement, q);
            break;
          case 'E':
            evicted = true;
            if (right.pending) right.expected.reset();
            deps.evicted("b");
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
  selection(wait);
  attachmentRules(wait);
  validity(wait);
  closureLimit(wait);
  refreshAndEviction(wait);
  delayed(wait);
  schedules(wait);
}
