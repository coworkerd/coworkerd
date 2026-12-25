#include "runtime-consumers.h"

#include "../durable-shards.h"
#include "state/route-rule.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

std::shared_ptr<LoadedTenant> view(std::string id, uint64_t revision = 1) {
  auto t = std::make_shared<LoadedTenant>();
  t->manifest.tenantId = std::move(id);
  t->manifest.status = "active";
  t->manifest.revision = revision;
  t->manifest.workers["app"].active = ManifestPointer{"v", "hash", {}};
  t->content = std::make_shared<const std::vector<state::CodeObject>>();
  return t;
}

void selection(kj::WaitScope& wait) {
  auto a = view("a");
  auto system = view("default");
  a->manifest.workers.at("app").routes = {{"*", "/a"}, {"owned.example", "/run"}};
  a->manifest.workers["longer"].routes = {{"*", "/a/sub"}};
  system->manifest.workers.at("app").routes = {{"*", "/a"}};
  a->manifest.hostnames["owned.example"] = {"second", 2};
  a->verified = {{"owned.example", "a", "second", 2}, {"owned.example", "a", "first", 1}};
  unsigned lookups = 0;
  bool reverse = false;
  auto lookup = [&](std::string host, std::string path) -> kj::Promise<Lookup> {
    ++lookups;
    const state::RouteCandidate first{a->manifest, a->verified}, other{system->manifest, {}};
    state::RouteCandidate candidates[] = {reverse ? other : first, reverse ? first : other};
    auto hit = state::selectRoute(runtimeHostname(host), path.substr(0, path.find('?')), candidates, "entry.example");
    if (!hit) return Lookup{LookupError::NOT_FOUND};
    return Lookup{hit->tenantId == "a" ? a : system};
  };
  auto select = [&](std::string path, std::optional<Lookup> proof = {}) {
    return selectRuntimeRoute("Owned.Example.:443", path, "entry.example", proof, lookup).wait(wait);
  };
  auto retained = select("/run?x", Tenant(a));
  auto* winner = std::get_if<RuntimeRoute>(&retained);
  check(winner && winner->source == a, "retained host");
  check(std::get<LookupError>(select("/runaway", Tenant(a))) == LookupError::NOT_FOUND, "owned miss");
  for (auto error : {LookupError::MISS_LIMIT, LookupError::CACHE_FULL, LookupError::STORAGE_UNAVAILABLE})
    check(std::get<LookupError>(select("/a", error)) == error, "lost check error");
  // Manifest publication can precede creation of the new claim.
  a->manifest.hostnames.at("owned.example") = {"third", 3};
  check(std::get<LookupError>(select("/run", Tenant(a))) == LookupError::NOT_FOUND, "interrupted claim");
  a->manifest.hostnames.at("owned.example") = {"second", 2};
  a->verified.push_back({"owned.example", "a", "third", 3});
  auto stale = select("/a", Tenant(a));
  auto* missed = std::get_if<LookupError>(&stale);
  check(missed && *missed == LookupError::NOT_FOUND, "stale proof used wildcard");
  a->manifest.hostnames.at("owned.example") = {"wrong", 3};
  check(std::get<LookupError>(select("/run", Tenant(a))) == LookupError::NOT_FOUND, "wrong claim number");
  a->manifest.hostnames.clear();
  check(std::get<LookupError>(select("/run", Tenant(a))) == LookupError::NOT_FOUND, "released host");
  a->manifest.hostnames["owned.example"] = {"third", 3};
  check(std::get<RuntimeRoute>(select("/run", Tenant(a))).worker == "app", "reacquired host");
  check(lookups == 0, "checked host consulted ordinary routes");
  for (bool order : {false, true}) {
    reverse = order;
    auto path = [&](std::string url) {
      return std::get<RuntimeRoute>(selectRuntimeRoute("entry.example", url, "entry.example", {}, lookup).wait(wait));
    };
    check(path("/a").source == system, "system tie");
    a->manifest.workers.at("app").routes.push_back({"entry.example", "/a"});
    check(path("/a").source == a, "exact host lost to wildcard");
    a->manifest.workers.at("app").routes.pop_back();
    check(path("/a/sub?x").worker == "longer", "query or prefix");
    check(path("/a/subset").source == system, "partial segment");
  }
  check(lookups == 8, "repeated selection");
}

std::shared_ptr<LoadedTenant> loaded(std::string id, uint64_t revision, uint32_t memory, std::string label = "v") {
  auto t = view(id, revision);
  auto& m = t->manifest;
  m.defaultLimits = {8, memory, 17, 20};
  m.quotas.logLinesPerSecond = revision + 20;
  auto module = state::module(id, "export default {}");
  auto package = state::package(id, {{{"main.js", "esm", module.key.hash, module.bytes.size()}}, {}, 0});
  auto objects = std::make_shared<std::vector<state::CodeObject>>();
  objects->push_back(module);
  objects->push_back(package);
  for (std::string name : {"app", "child"}) {
    auto& w = m.workers[name];
    VersionDefinition v;
    v.versionId = label;
    v.mainModule = "main.js";
    v.compatibilityDate = "2025-01-01";
    v.contentHash = package.key.hash;
    if (name == "app") {
      v.bindings = {{"NEXT", id + "/child", "run"}};
      v.secrets = {"SETTING"};
      w.secrets["SETTING"] = {};
      v.subrequestLimit = 4;
    }
    auto def = state::definition(id, name, v);
    w.versions[label] = {def.key.hash, revision};
    w.active = ManifestPointer{label, def.key.hash, {9, 0}};
    objects->push_back(def);
  }
  t->content = objects;
  return t;
}

void lifetime(kj::WaitScope& wait) {
  RuntimeConsumers runtime;
  auto a = loaded("a", 1, 0), b = loaded("b", 1, 0);
  a->manifest.outbound = TenantOutbound{"b/app", "entry"};
  a->manifest.workers.at("app").routes = {{"*", "/a"}};
  auto pending = kj::newPromiseAndFulfiller<Lookup>();
  auto request = selectRuntimeRoute("entry.example", "/a", "entry.example", {},
      [&](auto, auto) { return kj::mv(pending.promise); });
  check(!request.poll(wait), "lookup was not awaited");
  pending.fulfiller->fulfill(Lookup{a});
  auto selected = std::get<RuntimeRoute>(request.wait(wait));
  auto replacement = loaded("a", 2, 0);
  replacement->manifest.outbound = a->manifest.outbound;
  for (auto invalid : {RequestTenants{replacement, b}, RequestTenants{a, {}}, RequestTenants{a, loaded("c", 1, 0)}}) {
    try {
      RuntimeRequest bad(runtime, selected, invalid);
      throw std::runtime_error("accepted mixed or incomplete pair");
    } catch (const kj::Exception&) {}
  }
  std::weak_ptr<const LoadedTenant> oldA = a, oldB = b;
  {
    auto callback = [prepared = RuntimeRequest(runtime, std::move(selected), {a, b})] {
      return prepared.views().source->manifest.revision == 1 &&
          (*prepared.views().outbound)->manifest.revision == 1 &&
          prepared.definition()->active->versionId == "v";
    };
    a = view("a", 2);
    b = view("b", 3);
    check(callback(), "delayed callback used a replacement");
  }
  check(oldA.expired() && oldB.expired(), "snapshots outlived last callback");
}

void boundPair() {
  RuntimeConsumers runtime;
  auto a = loaded("a", 1, 64), b = loaded("b", 1, 96);
  a->manifest.outbound = TenantOutbound{"b/app", "entry"};
  runtime.publish(a, {});
  runtime.publish(b, {});
  RuntimeRequest prepared(runtime, {a, "app"}, {a, b});
  runtime.publish(loaded("b", 2, 192), {});
  runtime.evict("a");
  auto execution = runtime.bind(prepared, {}, [](const state::SecretIdentity& key, const auto&) {
    return key.tenantId;
  });
  check(execution.source.workers.at("a/app").secrets.at("SETTING") == "a" &&
      execution.outbound && execution.outbound->revision->view() == b &&
      execution.outbound->workers.at("b/app").secrets.at("SETTING") == "b" &&
      execution.outbound->workers.at("b/app").limits.memoryMiB == 96, "lost prepared policy");
  check(!runtime.current("a") && runtime.current("b")->revision->view() != b, "old snapshot republished");
}

void policyChecks() {
  for (bool same : {false, true}) {
    RuntimeConsumers runtime;
    auto source = loaded("routes", 1, 64);
    auto provider = same ? source : loaded("generation", 1, 96);
    auto id = provider->manifest.tenantId;
    source->manifest.outbound = TenantOutbound{id + "/app", "entry"};
    // A cold same-tenant policy must share its request index even before
    // publication. The cross-tenant case exercises two resident hits.
    if (!same) {
      runtime.publish(source, {});
      runtime.publish(provider, {});
    }
    RuntimeRequest ready(runtime, {source, "app"}, {source, provider});
    unsigned opens = 0;
    bool reject = false;
    auto open = [&](const state::SecretIdentity& key, const auto&) -> std::optional<std::string> {
      if (++opens == 2 && reject) return {};
      return key.tenantId;
    };
    auto result = runtime.bind(ready, {}, open);
    check(result.outbound && result.outbound->workers.at(id + "/app").secrets.at("SETTING") == id &&
        (result.outbound->revision == result.source.revision) == same && opens == 2, "policy identity lost");
    reject = true;
    opens = 0;
    try {
      runtime.bind(ready, {}, open);
      throw std::runtime_error("policy secret failure allowed dispatch");
    } catch (const kj::Exception&) {}
    check(opens == 2, "policy secret not authenticated on cache hit");
  }

  auto source = loaded("routes", 1, 64);
  auto provider = loaded("generation", 1, 96);
  source->manifest.outbound = TenantOutbound{"generation/app", "entry"};
  auto content = std::make_shared<std::vector<state::CodeObject>>(*provider->content);
  auto& child = content->back();
  auto version = state::readDefinition(child);
  version.compatibilityDate = "2025-02-30";
  version.definitionHash.clear();
  child = state::definition("generation", "child", version);
  auto& w = provider->manifest.workers.at("child");
  w.active->definitionHash = w.versions.at("v").definitionHash = child.key.hash;
  provider->content = content;
  RuntimeConsumers runtime;
  runtime.publish(source, {});
  runtime.publish(provider, {});
  RuntimeRequest ready(runtime, {source, "app"}, {source, provider});
  try {
    runtime.bind(ready, {}, [](const auto& key, const auto&) { return key.name; });
    throw std::runtime_error("invalid policy binding allowed dispatch");
  } catch (const kj::Exception& error) {
    check(std::string(error.getDescription().cStr()).contains("compatibility date"), "wrong policy error");
  }
}

void delayedBinds() {
  RuntimeConsumers runtime;
  auto a = loaded("a", 1, 128);
  auto old = runtime.publish(a, {}).front()->revision;
  auto retired = std::weak_ptr(old);
  std::vector<RuntimeRequest> requests;
  for (unsigned i = 0; i < 100; ++i)
    requests.emplace_back(runtime, RuntimeRoute{a, "app"}, RequestTenants{a, {}});
  runtime.publish(loaded("a", 2, 256), {});
  old.reset();
  std::set<const RuntimeRevision*> indexes;
  for (auto& request : requests) {
    auto result = runtime.bind(request, {}, [](const auto& key, const auto&) { return key.name; });
    check(result.source.revision == retired.lock(), "delayed bind rebuilt index");
    indexes.insert(result.source.revision.get());
  }
  check(indexes.size() == 1, "shared snapshot used multiple indexes");
  requests.clear();
  check(retired.expired(), "retired index leaked");
}

void changes() {
  RuntimeConsumers runtime;
  auto a = loaded("a", 1, 128), b = loaded("b", 1, 256), c = loaded("c", 1, 256);
  a->manifest.outbound = TenantOutbound{"b/app", "entry"};
  auto first = runtime.publish(a, {}).at(0);
  auto unrelated = runtime.publish(c, {}).at(0);
  std::vector<std::string> callers{"a", "a", "cold", "c", "b"};
  auto work = runtime.publish(b, callers);
  check(work.size() == 2 && work.back()->revision == first->revision, "dependent update");
  check(!runtime.finish(first, "late", true), "superseded prefetch won");
  check(runtime.finish(work.back(), "retry", true) && runtime.current("a")->retry, "lost retry");
  check(runtime.current("c") == unrelated && !runtime.current("cold"), "unrelated tenant touched");
  check(runtime.maxNamedMemoryMiB() == 256, "maximum");
  auto before = runtime.current("a");
  auto provider = runtime.current("b");
  auto recheck = loaded("b", 1, 256);
  check(runtime.retain(recheck) == provider->revision, "same revision rebuilt index");
  check(runtime.publish(loaded("b", 1, 256), callers).empty() && runtime.current("b") == provider &&
      runtime.current("a") == before && before->error == "retry" && before->retry, "identical read reset retry");
  runtime.evict("b");
  check(runtime.current("a") == before, "eviction looked like deletion");
  check(runtime.maxNamedMemoryMiB() == 256, "duplicate maximum lost");
  check(runtime.deleted("b", callers).size() == 1 && !runtime.current("a")->error, "deletion skipped caller");
  check(runtime.publish(loaded("c", 2, 48), {}).size() == 1, "replacement lost");
  check(runtime.publish(c, {}).empty() && runtime.maxNamedMemoryMiB() == 128, "stale publish won");
  check(runtime.retain(b)->view() == b && !runtime.current("b"), "retained view republished");
  runtime.evict("a");
  runtime.evict("c");
  check(runtime.maxNamedMemoryMiB() == 0 && !runtime.finish(unrelated, {}, false), "late eviction reply");
}

// What open connections are judged by. Only a change of the grant, of the attachment or a deletion shows in it.
void standings() {
  RuntimeConsumers runtime;
  auto publish = [&](uint64_t revision, bool grant, bool outbound, std::string version = "v") {
    auto next = loaded("a", revision, 64, version);
    auto& m = next->manifest;
    m.privateNetwork = grant;
    m.outbound.reset();
    if (outbound) m.outbound.emplace().worker = "b/app";
    runtime.publish(next, {});
    return runtime.standing("a");
  };
  auto same = [](const std::optional<RuntimeConsumers::Standing>& now, uint64_t revision, bool grant, bool outbound) {
    return now && !now->deleted && now->revision == revision && now->privateNetwork == grant && now->outbound == outbound;
  };
  check(!runtime.standing("a"), "an unknown tenant has a standing");
  check(same(publish(1, true, false), 1, true, false), "the grant is missing");
  check(same(publish(2, true, false), 2, true, false), "a new revision changed the grant");
  check(same(publish(3, true, false, "w"), 3, true, false), "a deployment changed the grant");
  // A refresh takes the tenant out for a moment, and so does the cache when it is full.
  runtime.evict("a");
  check(!runtime.standing("a"), "an absent tenant has a standing");
  check(same(publish(4, true, false), 4, true, false) && same(publish(5, false, false), 5, false, false) &&
      same(publish(6, true, true), 6, true, true), "a change did not show");
  runtime.deleted("a", {});
  check(runtime.standing("a")->deleted && !runtime.standing("b"), "a deletion did not show");
  check(same(publish(7, true, false), 7, true, false), "an installed tenant looks deleted");
}

void updateOrders() {
  enum Event { REPLACE, RETARGET, EVICT, FINISH };
  std::array order{REPLACE, RETARGET, EVICT, FINISH};
  const std::vector<std::string> callers{"a"};
  unsigned count = 0;
  do {
    ++count;
    RuntimeConsumers runtime;
    auto a = loaded("a", 1, 64);
    a->manifest.outbound = TenantOutbound{"b/app", "entry"};
    runtime.publish(loaded("b", 1, 64), {});
    auto ticket = runtime.publish(a, {}).front();
    bool resident = true, retargeted = false, original = true;
    for (auto event : order) {
      switch (event) {
        case REPLACE: {
          auto work = runtime.publish(loaded("b", 2, 128), callers);
          check(work.size() == (resident && !retargeted ? 2u : 1u), "refresh followed stale attachment");
          original = false;
          break;
        }
        case RETARGET: {
          auto newer = loaded("a", 2, 64);
          newer->manifest.outbound = TenantOutbound{"c/app", "entry"};
          runtime.publish(newer, {});
          retargeted = resident = true;
          original = false;
          break;
        }
        case EVICT:
          runtime.evict("a");
          resident = original = false;
          break;
        case FINISH:
          check(runtime.finish(ticket, "late", true) == original, "late completion changed a replacement");
          break;
      }
      auto current = runtime.current("a");
      check(bool(current) == resident, "completion restored evicted caller");
      if (current) {
        auto& m = current->revision->view()->manifest;
        check(m.outbound->worker == (retargeted ? "c/app" : "b/app") &&
            (original || (!current->retry && !current->error)), "stale callback or target");
      }
    }
  } while (std::next_permutation(order.begin(), order.end()));
  check(count == 24, "incomplete update schedules");
}

void versions() {
  RuntimeConsumers runtime;
  auto old = loaded("a", 1, 64);
  auto next = loaded("a", 2, 256);
  unsigned opens = 0;
  auto open = [&](const state::SecretIdentity& key, const auto&) {
    check(key.tenantId == "a" && key.worker == "app" && key.name == "SETTING", "wrong secret identity");
    return std::to_string(++opens);
  };
  std::shared_ptr<const RuntimeLogs> draining;
  {
    auto saved = runtime.publish(old, {}).at(0)->revision;
    auto fresh = runtime.publish(next, {}).at(0)->revision;
    auto retained = bindRuntime(saved, "app", {}, open);
    auto root = retained.workers.at("a/app");
    check(retained.workers.size() == 2 && retained.workers.at("a/child").limits.subrequests == 17,
        "incomplete binding closure");
    check(root.limits == WorkerLimits{9, 64, 4, 20} && root.secrets.at("SETTING") == "1", "retained inputs");
    auto package = saved->content({"a", state::CodeKey::PACKAGE, root.pin.contentHash});
    check(package && !saved->content({"b", state::CodeKey::PACKAGE, root.pin.contentHash}), "foreign package");
    VersionPins pins{{"a/app", root.pin}, {"a/child", retained.workers.at("a/child").pin}};
    auto forwarded = bindRuntime(fresh, "app", {}, open, pins);
    const auto& current = forwarded.workers.at("a/app");
    check(current.pin == root.pin && current.limits.memoryMiB == 256 &&
        current.secrets.at("SETTING") == "2", "warm hash skipped runtime inputs");
    pins.at("a/app").definitionHash = "other";
    try {
      bindRuntime(saved, "app", {}, open, pins);
      throw std::runtime_error("mixed pin");
    } catch (const kj::Exception&) {}
    draining = retained.logs;
    runtime.evict("a");
  }
  check(draining->linesPerSecond == 21 && draining->redactions == std::vector<std::string>{"1"},
      "old output lost quota or redaction");
}

struct Access final : TenantAccess {
  std::map<std::string, int> held;
  kj::Promise<Lookup> byId(std::string) override { throw std::runtime_error("unexpected reload"); }
  void pin(const Tenant& t) override { ++held[t->manifest.tenantId]; }
  void unpin(std::string id) override { --held.at(id); }
};

struct Store final : CatalogSource {
  uint64_t now = 0;
  std::map<std::string, Tenant> registrations;
  std::vector<std::string> reads;
  std::function<kj::Promise<void>()> paused;
  bool offline = false;
  uint64_t monotonicMs() const override { return now; }
  kj::Promise<std::optional<state::Claim>> latest(std::string) override {
    throw std::runtime_error("unexpected hostname read");
  }
  kj::Promise<std::optional<state::Manifest>> read(std::string id) override {
    reads.push_back(id);
    KJ_REQUIRE(!offline, "offline");
    auto found = registrations.find(id);
    if (found == registrations.end()) co_return std::nullopt;
    auto snapshot = found->second;
    if (paused) co_await std::exchange(paused, {})();
    co_return snapshot->manifest;
  }
  std::optional<state::NamespaceRegistration> record;
  kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
    check(record && record->namespaceId == id, "unexpected registration read");
    return record;
  }
  kj::Promise<std::vector<state::CodeObject>> content(const state::Manifest& m) override {
    return std::vector<state::CodeObject>(*registrations.at(m.tenantId)->content);
  }
  bool matchesDefinition(const state::Manifest& m, const state::CodeObject& o) const override {
    return state::matchesDefinition(m, o);
  }
  Tenant selectRoute(std::string_view host, std::string_view path, std::span<const Tenant> options) const override {
    std::vector<state::RouteCandidate> candidates;
    for (auto& t : options) candidates.push_back({t->manifest, t->verified});
    auto hit = state::selectRoute(host, path, candidates, "entry.example");
    if (hit) for (auto& t : options) if (hit->tenantId == t->manifest.tenantId) return t;
    return {};
  }
};

void trialInputs(kj::WaitScope& wait, const Tenant& old, const Tenant& next) {
  RuntimeConsumers runtime;
  auto ticket = runtime.publish(old, {}).front();
  Store store;
  store.registrations["a"] = old;
  auto proposal = std::make_shared<LoadedTenant>(*next);
  auto& m = proposal->manifest;
  m.revision = old->manifest.revision;
  m.computation = old->manifest.computation;
  m.workers.at("app").active->limits = {23, 256};
  m.outbound = TenantOutbound{"b/app", "entry"};
  auto provider = loaded("b", 1, 32);
  RuntimeTrial trial{ticket->revision, {proposal, "app"}};
  using Reply = std::variant<RequestTenants, std::string>;
  unsigned resolutions = 0;
  auto resolve = [&](Lookup selected) -> kj::Promise<Reply> {
    ++resolutions;
    check(std::get<Tenant>(selected) == proposal, "trial resolved the published Worker");
    return Reply{RequestTenants{proposal, provider}};
  };
  auto ready = [&](const Tenant& base) { return base == old; };
  auto result = prepareRuntimeTrial<std::string>(runtime, store, trial, resolve, ready).wait(wait);
  check(result && resolutions == 1, "trial skipped ordinary preparation");
  Access catalog;
  auto placement = PendingPlacement::admit(catalog, std::get<RuntimeRequest>(std::move(*result)));
  check(placement && catalog.held["a"] == 1 && catalog.held["b"] == 1, "missing trial placement pin");
  auto required = placement->requiredMiB(64, 1024);
  check(required == 256, "trial placed with published limit");
  GenerationGate slot(5000);
  uint32_t running = generationCap(64, runtime.maxNamedMemoryMiB(), 1024);
  auto checkSlot = [&](uint64_t now, bool rotating) {
    return slot.check(now, 500, required, {&running, 1}, placement->nextCap(runtime, 64, 1024), rotating);
  };
  check(running == 128 && checkSlot(0, false) == Placement::REQUEST_ROTATION,
      "trial did not request covering generation");
  check(checkSlot(1, true) == Placement::WAIT, "trial used undersized generation");
  running = placement->nextCap(runtime, 64, 1024);
  check(running == 256 && checkSlot(2, false) == Placement::COVERED &&
      placement->nextCap(runtime, 64, 192) == 192, "trial generation did not cover demand");
  const auto& request = placement->request();
  auto open = [](const auto& key, const auto&) { return key.name; };
  auto bound = runtime.bind(request, {}, open);
  const auto& root = bound.source.workers.at("a/app");
  check(bound.source.revision->view() == proposal && root.pin.versionId == "next" &&
      root.limits.cpuMs == 23 && root.limits.memoryMiB == 256 &&
      bound.source.definition("a/app").mainModule == "new.js" &&
      bound.source.workers.size() == 1 && root.secrets.at("OTHER") == "OTHER" &&
      bound.outbound && bound.outbound->revision->view() == provider,
      "trial mixed proposed and published inputs");
  try {
    runtime.bind(request, {}, [](const auto&, const auto&) -> std::optional<std::string> { return {}; });
    throw std::runtime_error("trial ignored secret failure");
  } catch (const kj::Exception&) {}
  auto refused = prepareRuntimeTrial<std::string>(runtime, store, trial,
      [](Lookup) -> kj::Promise<Reply> { return Reply{std::string("policy")}; }, ready).wait(wait);
  check(refused && std::get<std::string>(*refused) == "policy", "trial skipped policy refusal");
  placement.reset();
  check(!catalog.held["a"] && !catalog.held["b"], "trial leaked placement pins");
  auto live = runtime.bind(RuntimeRequest(runtime, {old, "app"}, {old, {}}), {}, open);
  check(runtime.current("a") == ticket && runtime.maxNamedMemoryMiB() == 128 &&
      !runtime.current("b") && !ticket->revision->version("app", "next") &&
      live.source.workers.at("a/app").limits.memoryMiB == 128 &&
      live.source.workers.at("a/app").pin.versionId == "v", "trial changed live deployment");
  check(!prepareRuntimeTrial<std::string>(runtime, store, trial, resolve,
      [](const Tenant&) { return false; }).wait(wait), "trial ignored pending refresh");
  auto mismatch = prepareRuntimeTrial<std::string>(runtime, store, {ticket->revision, {next, "app"}},
      [&](Lookup) -> kj::Promise<Reply> {
    ++resolutions;
    return Reply{std::string("unexpected")};
  }, ready);
  check(!mismatch.wait(wait) && resolutions == 2, "trial accepted mismatched base");
  // The committing node stops before announcing revision 8. Both the
  // local ticket and the pending-refresh check still say revision 7.
  for (bool refusal : {false, true}) {
    store.reads.clear();
    auto gate = kj::newPromiseAndFulfiller<Reply>();
    auto pending = prepareRuntimeTrial<std::string>(runtime, store, trial,
        [&](Lookup) { return kj::mv(gate.promise); }, ready);
    check(!pending.poll(wait) && store.reads.empty(), "trial checked before provider");
    auto deleting = view("a", 8);
    deleting->manifest.status = "deleting";
    store.registrations["a"] = deleting;
    if (refusal) gate.fulfiller->fulfill(Reply{std::string("policy")});
    else gate.fulfiller->fulfill(Reply{RequestTenants{proposal, provider}});
    check(!pending.wait(wait) && runtime.current("a") == ticket, "trial missed unannounced deletion");
    check(store.reads == std::vector<std::string>{"a"}, "trial missing fresh base read");
    store.registrations["a"] = old;
  }
  TrialDiagnostic failure;
  store.registrations["a"] = view("a", 6);
  check(!prepareRuntimeTrial<std::string>(runtime, store, trial, resolve, ready, &failure).wait(wait) &&
      failure.fields() == R"(,"proposalFailure":"base-behind")", "trial missed a stale reread");
  store.registrations["a"] = next;
  check(!prepareRuntimeTrial<std::string>(runtime, store, trial, resolve, ready, &failure).wait(wait) &&
      failure.fields() == R"(,"proposalFailure":"revision-mismatch")", "trial missed a newer live revision");
  auto other = std::make_shared<LoadedTenant>(*old);
  other->manifest.computation[0] ^= 1;
  store.registrations["a"] = other;
  check(!prepareRuntimeTrial<std::string>(runtime, store, trial, resolve, ready).wait(wait),
      "trial accepted a different computation");
  store.registrations.erase("a");
  check(!prepareRuntimeTrial<std::string>(runtime, store, trial, resolve, ready).wait(wait),
      "trial accepted an absent tenant");
  store.registrations["a"] = old;
  for (bool evict : {false, true}) {
    RuntimeConsumers changing;
    auto base = changing.publish(old, {}).front()->revision;
    auto gate = kj::newPromiseAndFulfiller<Reply>();
    auto pending = prepareRuntimeTrial<std::string>(changing, store, {base, trial.proposed},
        [&](Lookup) { return kj::mv(gate.promise); }, ready);
    check(!pending.poll(wait), "trial did not wait for provider");
    if (evict) changing.evict("a");
    else changing.publish(next, {});
    gate.fulfiller->fulfill(Reply{RequestTenants{proposal, provider}});
    check(!pending.wait(wait), "trial survived changed base");
  }
}

void forwardedWorkers(kj::WaitScope& wait) {
  RuntimeConsumers runtime;
  auto old = loaded("a", 7, 128);
  auto next = loaded("a", 8, 128);
  auto objects = std::make_shared<std::vector<state::CodeObject>>(*next->content);
  next->content = objects;
  auto add = [&](std::string name, std::string child) {
    VersionDefinition def;
    def.versionId = "added";
    def.mainModule = "main.js";
    def.compatibilityDate = "2026-01-01";
    def.contentHash = objects->at(1).key.hash;
    if (!child.empty()) def.bindings = {{"NEXT", "a/" + child, "run"}};
    if (name == "added") def.subrequestLimit = 5;
    auto code = state::definition("a", name, def);
    objects->push_back(code);
    auto& w = next->manifest.workers[name];
    w.versions["added"] = {code.key.hash, 8};
    w.active = ManifestPointer{"added", code.key.hash, {}};
  };
  add("app", "added");
  add("added", "");
  next->manifest.workers.at("added").active->limits = {23, 256};
  const WorkerLimits node{13, 64, 31, 55};
  auto open = [](const auto&, const auto&) -> std::optional<std::string> {
    throw std::runtime_error("unexpected secret");
  };
  auto eight = std::make_shared<RuntimeRevision>(next);
  auto root = bindRuntime(eight, "app", {}, open);
  auto locks = std::make_shared<VersionPins>();
  for (const auto& [id, worker] : root.workers) locks->emplace(id, worker.pin);
  const auto sent = *locks;
  const WorkerLimits caughtUp{23, 256, 5, 20};
  const WorkerLimits behind{8, 128, 5, 20};
  check(root.workers.at("a/added").limits == caughtUp, "sender override");
  auto seven = runtime.publish(old, {}).front()->revision;
  std::map<std::string, state::CodeObject> bucket;
  for (const auto& object : *objects)
    if (object.key.kind == state::CodeKey::DEFINITION)
      bucket.emplace("tenants/a/definitions/" + object.key.hash, object);
  unsigned fetched = 0;
  auto read = [&](const state::CodeKey& key) -> std::optional<state::CodeObject> {
    auto it = bucket.find(state::key(key));
    if (it != bucket.end()) {
      if (key.hash == sent.at("a/added").definitionHash) ++fetched;
      return it->second;
    }
    return {};
  };
  auto call = bindRuntime(seven, "app", {}, open, *locks, read);
  check(call.workers.size() == 2 && call.definition("a/added").versionId == "added",
      "newly introduced child unavailable");
  check(call.workers.at("a/added").limits == behind &&
      call.workers.at("a/added").pin == sent.at("a/added") &&
      call.workers.at("a/app").limits.subrequests == 17, "revision 7 child");
  using Reply = std::variant<RequestTenants, std::string>;
  auto prepared = prepareRuntimeRequest<std::string>(runtime, RuntimeRoute{old, "added", locks},
      [](Lookup source) -> kj::Promise<Reply> {
    return Reply{RequestTenants{std::get<Tenant>(source), {}}};
  }).wait(wait);
  Access catalog;
  auto placement = PendingPlacement::admit(catalog, std::get<RuntimeRequest>(std::move(prepared)));
  check(placement && placement->requiredMiB(64, 1024) == 128, "missing root lost tenant limit");
  check(fetched == 1, "child tenant definition");
  auto forwarded = runtime.bind(placement->request(), node, open, read);
  const auto& added = forwarded.source.workers.at("a/added");
  check(added.pin == locks->at("a/added") && added.limits == behind &&
      added.secrets.empty(), "missing root not bound from pin");
  check(fetched == 2, "root tenant definition");
  try {
    RuntimeRequest missing(runtime, {old, "added"}, {old, {}});
    throw std::runtime_error("unlocked missing root accepted");
  } catch (const kj::Exception&) {}
  try {
    bindRuntime(seven, "app", {}, open, {{"a/app", locks->at("a/app")}}, read);
    throw std::runtime_error("incomplete forwarded closure accepted");
  } catch (const kj::Exception&) {}
  check(!old->manifest.workers.contains("added") && !seven->version("added", "added"),
      "forwarding installed a Worker");

  RuntimeConsumers other;
  auto empty = loaded("a", 7, 0);
  empty->manifest.defaultLimits = {};
  auto noDefaults = other.publish(empty, {}).front()->revision;
  auto children = bindRuntime(noDefaults, "app", node, open, *locks, read);
  const WorkerLimits fallback{13, 64, 5, DEFAULT_D1_QUERY_LIMIT};
  check(children.workers.at("a/added").limits == fallback &&
      children.workers.at("a/app").limits.subrequests == 31, "node fallback child");
  auto pending = PendingPlacement::admit(catalog, RuntimeRequest(other,
      {empty, "added", locks}, {empty, {}}));
  check(pending && pending->requiredMiB(64, 1024) == 64 &&
      other.bind(pending->request(), node, open, read).source.workers.at("a/added").limits == fallback,
      "node fallback root");

  // Vary the pinned definition without installing the missing Worker.
  auto changed = call.definition("a/added");
  changed.definitionHash.clear();
  changed.subrequestLimit.reset();
  auto changePin = [&]() {
    auto object = state::definition("a", "added", changed);
    bucket.emplace("tenants/a/definitions/" + object.key.hash, object);
    auto pins = sent;
    pins.at("a/added").definitionHash = object.key.hash;
    return pins;
  };
  const auto inherited = changePin();
  changed.secrets = {"REQUIRED"};
  const auto missing = changePin();
  for (const auto& name : {"added", "app"}) {
    check(bindRuntime(seven, name, node, open, inherited, read).workers.at("a/added").limits ==
        WorkerLimits{8, 128, 17, 20}, "tenant subrequests");
    check(bindRuntime(noDefaults, name, node, open, inherited, read).workers.at("a/added").limits ==
        WorkerLimits{13, 64, 31, DEFAULT_D1_QUERY_LIMIT}, "node subrequests");
    try {
      bindRuntime(seven, name, node, open, missing, read);
      throw std::runtime_error("pin satisfied missing secret");
    } catch (const kj::Exception& e) {
      check(std::string(e.getDescription().cStr()).find("missing secret") != std::string::npos,
          "unexpected missing Worker failure");
    }
  }

  // The held placement keeps its original view after publication.
  auto current = runtime.publish(next, {}).front()->revision;
  auto fresh = PendingPlacement::admit(catalog, RuntimeRequest(runtime,
      {next, "added", locks}, {next, {}}));
  check(fresh && fresh->requiredMiB(64, 1024) == 256 &&
      runtime.bind(fresh->request(), node, open, read).source.workers.at("a/added").limits == caughtUp,
      "revision 8 root");
  check(bindRuntime(current, "app", node, open, *locks, read).workers.at("a/added").limits == caughtUp,
      "revision 8 child");
  check(*locks == sent && placement->requiredMiB(64, 1024) == 128 &&
      runtime.bind(placement->request(), node, open, read).source.workers.at("a/added").limits == behind,
      "held revision or pins changed");
}

void forwardedLabels(kj::WaitScope& wait) {
  auto old = loaded("a", 7, 128);
  auto next = loaded("a", 8, 128);
  auto& w = next->manifest.workers.at("app");
  auto objects = std::make_shared<std::vector<state::CodeObject>>(*next->content);
  auto module = state::module("a", "export default {newer: true}");
  auto package = state::package("a", {{{"new.js", "esm", module.key.hash, module.bytes.size()}}, {}, 0});
  VersionDefinition def;
  def.versionId = "next";
  def.mainModule = "new.js";
  def.compatibilityDate = "2026-01-01";
  def.contentHash = package.key.hash;
  def.secrets = {"OTHER"};
  auto code = state::definition("a", "app", def);
  objects->insert(objects->end(), {code, package, module});
  next->content = objects;
  w.versions["next"] = {code.key.hash, 8};
  w.active = ManifestPointer{"next", code.key.hash, {}};
  w.secrets["OTHER"] = {};
  old->manifest.workers.at("app").secrets["OTHER"] = {};
  auto open = [](const state::SecretIdentity& key, const auto&) { return key.name; };
  RuntimeConsumers runtime;
  trialInputs(wait, old, next);
  auto seven = runtime.publish(old, {}).front()->revision;
  auto eight = runtime.publish(next, {}).front()->revision;
  auto rollback = std::make_shared<LoadedTenant>(*next);
  rollback->manifest.workers.at("app").active = old->manifest.workers.at("app").active;
  Store store;
  store.registrations["a"] = next;
  using Reply = std::variant<RequestTenants, std::string>;
  auto result = prepareRuntimeTrial<std::string>(runtime, store, {eight, {rollback, "app"}},
      [](Lookup selected) -> kj::Promise<Reply> {
    return Reply{RequestTenants{std::get<Tenant>(selected), {}}};
  }, [&](const Tenant& base) { return base == next; }).wait(wait);
  check(result && std::holds_alternative<RuntimeRequest>(*result) &&
      store.reads == std::vector<std::string>{"a"}, "retained rollback refused");
  auto trial = runtime.bind(std::get<RuntimeRequest>(*result), {}, open).source;
  check(runtime.current("a")->revision == eight &&
      eight->view()->manifest.workers.at("app").active->versionId == "next", "rollback published");
  auto active = bindRuntime(eight, "app", {}, open);
  auto before = trial.workers.at("a/app").pin;
  auto after = active.workers.at("a/app").pin;
  auto verify = [&](const RuntimeClosure& call, bool newer) {
    const auto& root = call.workers.at("a/app");
    const auto& selected = call.definition("a/app");
    const auto secret = newer ? "OTHER" : "SETTING";
    check(root.pin == (newer ? after : before) && selected.versionId == (newer ? "next" : "v") &&
        selected.mainModule == (newer ? "new.js" : "main.js") &&
        selected.bindings.size() == (newer ? 0u : 1u) && call.workers.contains("a/child") == !newer &&
        root.secrets.size() == 1 && root.secrets.at(secret) == secret, "wrong locked or trial definition");
  };
  verify(trial, false);
  verify(active, true);
  VersionPins prior{{"a/app", before}, {"a/child", trial.workers.at("a/child").pin}};
  verify(bindRuntime(eight, "app", {}, open, prior), false);
  unsigned reads = 0;
  auto fetch = [&](const state::CodeKey& key) -> std::optional<state::CodeObject> {
    ++reads;
    for (const auto& o : *objects) if (o.key == key) return o;
    return {};
  };
  VersionPins pins{{"a/app", after}};
  auto forward = bindRuntime(seven, "app", {}, open, pins, fetch);
  verify(forward, true);
  check(reads == 3 && forward.content(module.key) && forward.content(module.key)->bytes == module.bytes &&
      !forward.content({"b", state::CodeKey::MODULE, module.key.hash}) &&
      !seven->version("app", "next"), "lost or published fetched content");
  auto removed = std::make_shared<LoadedTenant>(*next);
  removed->manifest.revision = 9;
  removed->manifest.workers.at("app").versions.erase("v");
  auto remaining = std::make_shared<std::vector<state::CodeObject>>(*objects);
  std::erase_if(*remaining, [&](const auto& o) { return o.key.hash == before.definitionHash; });
  removed->content = remaining;
  auto nine = runtime.publish(removed, {}).front()->revision;
  verify(bindRuntime(nine, "app", {}, open, prior, fetch), false);
  check(reads == 4 && !nine->version("app", "v"), "retired label reinstalled or cached bytes reread");

  for (auto kind : {state::CodeKey::DEFINITION, state::CodeKey::PACKAGE, state::CodeKey::MODULE}) {
    for (bool corrupt : {false, true}) {
      auto bad = [&](const state::CodeKey& key) {
        auto result = fetch(key);
        if (key.kind == kind && result) {
          if (corrupt) result->bytes += "!";
          else result.reset();
        }
        return result;
      };
      try {
        bindRuntime(seven, "app", {}, open, pins, bad);
        throw std::runtime_error("missing or corrupt locked bytes accepted");
      } catch (const kj::Exception&) {}
    }
  }
  auto conflict = after;
  conflict.versionId = "v";
  reads = 0;
  try {
    bindRuntime(seven, "app", {}, open, {{"a/app", conflict}}, fetch);
    throw std::runtime_error("conflicting label accepted");
  } catch (const kj::Exception&) {}
  check(reads == 0, "conflicting label fetched by hash");
  // A legitimately reused label can have a completely valid second definition.
  def.versionId = "v";
  auto reused = state::definition("a", "app", def);
  auto locked = VersionPin{"a/app", "v", package.key.hash, reused.key.hash};
  auto available = [&](const state::CodeKey& key) -> std::optional<state::CodeObject> {
    if (key == reused.key) return reused;
    return fetch(key);
  };
  try {
    bindRuntime(seven, "app", {}, open, {{"a/app", locked}}, available);
    throw std::runtime_error("reused label overrode known hash");
  } catch (const kj::Exception&) {}
  check(bindRuntime(nine, "app", {}, open, {{"a/app", locked}}, available)
      .workers.at("a/app").pin == locked, "unknown label refused valid reused hash");
}

void unnamed() {
  RuntimeConsumers runtime;
  Access catalog;
  runtime.publish(loaded("b", 1, 128), {});
  auto cap = generationCap(0, runtime.maxNamedMemoryMiB(), 1024);
  auto a = loaded("a", 1, 0);
  runtime.publish(a, {});
  auto request = PendingPlacement::admit(catalog, RuntimeRequest(runtime, {a, "app"}, {a, {}}));
  check(request != nullptr, "resident request refused");
  GenerationGate gate(5000);
  check(cap == 128 && request->requiredMiB(0, 1024) == 0, "unset requirement became sandbox maximum");
  check(request->requiredMiB(96, 1024) == 96, "lost node default");
  for (bool evict : {false, true}) {
    if (evict) runtime.evict("b");
    auto next = generationCap(0, runtime.maxNamedMemoryMiB(), 1024);
    check(next == (evict ? 1024 : 128) &&
        gate.check(1, 100, request->requiredMiB(0, 1024), {&cap, 1}, next, false) == Placement::COVERED,
        "unnamed Worker refused on covering generation");
  }
}

void placement() {
  Access catalog;
  GenerationGate gate(5000);
  RuntimeConsumers runtime;
  auto a = loaded("a", 1, 0), b = loaded("b", 1, 0);
  a->manifest.outbound = TenantOutbound{"b/app", "entry"};
  a->manifest.defaultLimits.memoryMiB = 384;
  {
    auto held = PendingPlacement::admit(catalog, RuntimeRequest(runtime, {a, "app"}, {a, b}));
    check(catalog.held["a"] == 1 && catalog.held["b"] == 1, "missing placement pin");
    const uint32_t small[] = {128};
    check(held->nextCap(runtime, 64, 256) == 64, "ordinary request raised next cap");
    auto needed = held->requiredMiB(64, 256);
    check(needed == 256 && generationCap(64, 384, 256) == 256 &&
        generationCap(0, 0, 256) == 256 && generationCap(128, 64, 0) == 128, "sandbox cap");
    check(gate.check(0, 500, needed, small, 256, false) == Placement::REQUEST_ROTATION, "no request");
    check(gate.check(1, 500, 64, small, 256, true) == Placement::COVERED, "small request blocked");
    check(gate.check(2, 500, needed, small, 128, false) == Placement::WAIT, "undersized dispatch");
    check(gate.check(500, 500, needed, small, 128, false) == Placement::REFUSE, "extended wait");
    check(gate.check(6000, 7000, needed, small, 128, false) == Placement::WAIT, "retired cap revived");
    const uint32_t ready[] = {128, 256};
    check(gate.check(6000, 7000, needed, ready, 128, false) == Placement::COVERED, "covering slot ignored");
  }
  check(!catalog.held["a"] && !catalog.held["b"], "leaked placement pin");
  a->manifest.workers.at("app").active->limits.memoryMiB = 512;
  auto override = PendingPlacement::admit(catalog, RuntimeRequest(runtime, {a, "app"}, {a, b}));
  check(override && override->requiredMiB(64, 1024) == 512, "Worker override lost");
  for (uint32_t retry : {0u, 1u, 5000u}) {
    GenerationGate boundary(retry);
    const uint32_t small[] = {128};
    auto checkAt = [&](uint64_t now, bool queued = false) {
      return boundary.check(now, 10000, 512, small, 512, queued);
    };
    auto interval = std::max(1u, retry);
    check(checkAt(7, true) == Placement::WAIT, "duplicate queued rotation");
    check(checkAt(7) == Placement::REQUEST_ROTATION && checkAt(7 + interval - 1) == Placement::WAIT &&
        checkAt(7 + interval) == Placement::REQUEST_ROTATION, "retry boundary");
  }
  // A new maximum every 10 ms, even with instantaneous pool rotations.
  GenerationGate slot(5000);
  uint32_t running = 128;
  unsigned starts = 0;
  for (uint32_t i = 1; i <= 1200; ++i) {
    auto now = i * 10;
    auto need = 128 + i;
    auto action = slot.check(now, now + 1000, need, {&running, 1}, generationCap(128, need, 0), false);
    if (action == Placement::REQUEST_ROTATION) {
      running = need;
      ++starts;
    } else check(action == Placement::WAIT, "ascending maximum dispatched early");
  }
  check(starts == 3, "unbounded generation starts");
  const uint32_t uncapped[] = {0};
  check(slot.check(12001, 12002, 4096, uncapped, 0, false) == Placement::COVERED, "zero cap");
  check(slot.check(12001, 12002, 0, {&running, 1}, 0, false) == Placement::COVERED, "no minimum");
}

struct Reader final : state::NamespaceReader {
  state::NamespaceRegistration record{"ns", "a", state::NamespaceRegistration::CLASS, 1024, 1};
  bool marked = false;
  unsigned reads = 0;
  std::function<kj::Promise<void>()> pause;
  kj::Promise<void> read() {
    ++reads;
    if (pause) co_await pause();
  }
  kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string) override {
    co_await read();
    co_return record;
  }
  kj::Promise<bool> deleted(std::string) override {
    co_await read();
    co_return marked;
  }
};

void acquisitionReads(kj::WaitScope& wait) {
  Reader reader;
  Access catalog;
  auto t = view("a");
  t->manifest.workers.at("app").namespaces["Class"] = {"ns", 1};
  NamespaceOwner owner{t, reader.record, "a/app", "Class"};
  auto current = [](const NamespaceOwner&) { return true; };
  unsigned creates = 0;
  auto create = [&]() -> kj::Promise<bool> { ++creates; return true; };
  ++reader.record.createdUnixMs;
  check(!acquireRuntimeTerm(reader, catalog, owner, create, current).wait(wait) && !creates,
      "unexpected registration accepted");
  reader.record = owner.registration;
  for (unsigned step = 1; step <= 6; ++step) {
    for (bool fail : {false, true}) {
      auto gate = kj::newPromiseAndFulfiller<void>();
      creates = reader.reads = 0;
      reader.pause = [&]() -> kj::Promise<void> {
        if (reader.reads == step) return kj::mv(gate.promise);
        return kj::READY_NOW;
      };
      auto pending = acquireRuntimeTerm(reader, catalog, owner, create, current);
      check(!pending.poll(wait) && catalog.held["a"] == 1, "acquisition read not paused");
      if (fail) {
        gate.fulfiller->reject(KJ_EXCEPTION(FAILED, "read failed"));
        try {
          pending.wait(wait);
          throw std::runtime_error("read failure swallowed");
        } catch (const kj::Exception&) {}
      } else {
        reader.noticeDeletion("ns");
        gate.fulfiller->fulfill();
        check(!pending.wait(wait), "acquisition survived deletion");
      }
      check(!catalog.held["a"] && creates == unsigned(step > 3), "term or pin after interrupted read");
      reader.pause = {};
    }
  }
}

void pausedClass(kj::WaitScope& wait) {
  Reader reader;
  Access catalog;
  auto paused = view("a");
  auto& worker = paused->manifest.workers.at("app");
  worker.active.reset();
  worker.namespaces["Class"] = {"ns", 1};
  Tenant latest = paused;
  auto resolve = [&](std::string) -> kj::Promise<OwnerLookup> {
    return OwnerLookup{NamespaceOwner{latest, reader.record, "a/app", "Class"}};
  };
  unsigned creates = 0;
  auto create = [&]() -> kj::Promise<bool> { ++creates; return true; };
  auto current = [&](const NamespaceOwner& owner) { return owner.tenant == latest; };
  auto lookup = runtimeOwner("ns", 344, resolve).wait(wait);
  check(std::holds_alternative<NamespaceOwner>(lookup), "paused takeover refused");
  auto owner = std::get<NamespaceOwner>(lookup);
  reader.marked = true;
  check(!acquireRuntimeTerm(reader, catalog, owner, create, current).wait(wait) &&
      !creates && !catalog.held["a"], "marked paused class acquired");
  reader.marked = false;
  auto grant = acquireRuntimeTerm(reader, catalog, owner, create, current).wait(wait);
  check(grant && creates == 1 && catalog.held["a"] == 1, "paused ownership not pinned");
  auto alarm = [&] {
    return runtimeOwner("ns", 344, resolve,
        "6b1d5035c91891582ce47ec249b3401a4cea4af35f2f30d0e499c413691e6fc5").wait(wait);
  };
  check(std::holds_alternative<LookupError>(alarm()) && catalog.held["a"] == 1,
      "paused alarm dispatched or ownership lost");
  auto resumed = view("a", 2);
  resumed->manifest.workers.at("app").namespaces = worker.namespaces;
  latest = resumed;
  check(std::get<NamespaceOwner>(alarm()).tenant == resumed, "alarm missed reactivation");
  auto deleting = std::make_shared<LoadedTenant>(*paused);
  deleting->manifest.revision = 3;
  deleting->manifest.workers.at("app").namespaces.at("Class").status = "deleting";
  latest = deleting;
  owner.tenant = deleting;
  grant.reset();
  check(!acquireRuntimeTerm(reader, catalog, owner, create, current).wait(wait) &&
      creates == 1 && !catalog.held["a"], "deleting class acquired");
}

void ownership(kj::WaitScope& wait) {
  Reader reader;
  Access catalog;
  auto t = view("a", 7);
  t->manifest.workers.at("app").namespaces["Renamed"] = {"ns", 1};
  NamespaceOwner owner{t, reader.record, "a/app", "Renamed"};
  auto cold = [&](std::string id) -> kj::Promise<OwnerLookup> {
    check(id == "ns", "incorrect cold namespace");
    return OwnerLookup{owner};
  };
  auto result = runtimeOwner("ns", 0, cold).wait(wait);
  check(std::get<NamespaceOwner>(result).tenant == t, "namespace-first dispatch");
  auto absent = [](const OwnerLookup& result) {
    auto error = std::get_if<LookupError>(&result);
    return error && *error == LookupError::NOT_FOUND;
  };
  const std::string object = "6b1d5035c91891582ce47ec249b3401a4cea4af35f2f30d0e499c413691e6fc5";
  check(std::holds_alternative<NamespaceOwner>(runtimeOwner("ns", 344, cold, object).wait(wait)) &&
      absent(runtimeOwner("ns", 0, cold, object).wait(wait)),
      "class object on wrong shard");
  auto outside = runtimeOwner("ns", 1024, cold).wait(wait);
  auto* refused = std::get_if<LookupError>(&outside);
  check(refused && *refused == LookupError::NOT_FOUND, "shard outside registration");
  auto outage = [](auto) -> kj::Promise<OwnerLookup> { return OwnerLookup{LookupError::STORAGE_UNAVAILABLE}; };
  check(std::get<LookupError>(runtimeOwner("ns", 0, outage).wait(wait)) == LookupError::STORAGE_UNAVAILABLE,
      "unknown namespace became deletion");
  unsigned creates = 0;
  bool live = true;
  auto current = [&](const auto& held) { return live && held.tenant == t; };
  auto create = [&]() -> kj::Promise<bool> { ++creates; return true; };
  {
    auto held = acquireRuntimeTerm(reader, catalog, owner, create, current).wait(wait);
    check(held && catalog.held["a"] == 1 && creates == 1, "term lacks residency");
    runtimeOwner("ns", 0, outage).wait(wait);
    check(catalog.held["a"] == 1, "unknown lookup drained root");
  }
  check(catalog.held["a"] == 0, "release kept tenant pinned");
  reader.marked = true;
  check(!acquireRuntimeTerm(reader, catalog, owner, create, current).wait(wait) && creates == 1,
      "term created after deletion");
  reader.marked = false;
  auto race = [&](auto mark) {
    return acquireRuntimeTerm(reader, catalog, owner, [&]() -> kj::Promise<bool> {
      mark();
      return true;
    }, current).wait(wait);
  };
  check(!race([&] { reader.marked = true; }), "post-create deletion missed");
  reader.marked = false;
  check(!race([&] { reader.noticeDeletion("ns"); }), "in-flight deletion notice missed");
  check(!race([&] { ++reader.record.createdUnixMs; }), "registration changed during creation");
  reader.record = owner.registration;
  check(!race([&] { live = false; }), "local fence missed");
  live = true;
  {
    auto pending = acquireRuntimeTerm(reader, catalog, owner,
        []() -> kj::Promise<bool> { return kj::NEVER_DONE; }, current);
    check(!pending.poll(wait) && catalog.held["a"] == 1, "missing acquisition pin");
  }
  check(catalog.held["a"] == 0, "cancelled acquisition leaked pin");
  reader.record.kind = state::NamespaceRegistration::DATABASE;
  auto& db = t->manifest.databases["data"];
  db.id = reader.record.namespaceId =
      "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
  db.status = "restoring";
  const std::string source(64, 'b');
  state::RestoreIntent intent{"restore-operation", source, int64_t(10),
      {durableObjectIdFromName(source, DATABASE_OBJECT_NAME), 0, 12, 0x8000000000000007ull, std::string(64, 'a')}};
  db.restore = intent;
  RuntimeSeed seed{"a", "data", db.id, intent.operationId, intent};
  Store store;
  store.registrations["a"] = t;
  Tenant latest = t;
  auto currentReservation = [&] { return latest; };
  unsigned writes = 0;
  auto attempt = [&](std::optional<RuntimeSeed> registered) {
    return tryRuntimeSeedWrite(reader, store, seed, std::move(registered), currentReservation,
        [&](RuntimeSeed checked) -> kj::Promise<bool> {
      check(checked == seed, "wrong seed passed to writer");
      ++writes;
      return true;
    });
  };
  check(!attempt({}).wait(wait), "unregistered seed");
  auto wrong = seed;
  wrong.operation = "another-operation";
  check(!attempt(wrong).wait(wait), "unrelated restore");
  check(!tryRuntimeSeedWrite(reader, store, seed, seed, currentReservation, {}).wait(wait),
      "missing writer admitted");
  check(writes == 0 && attempt(seed).wait(wait) && writes == 1, "registered seed refused");
  reader.marked = true;
  check(!attempt(seed).wait(wait), "deleted seed");
  reader.marked = false;
  for (bool activate : {false, true}) {
    for (unsigned step = 1; step <= 4; ++step) {
      auto gate = kj::newPromiseAndFulfiller<void>();
      reader.reads = 0;
      reader.pause = [&]() -> kj::Promise<void> {
        if (reader.reads == step) return kj::mv(gate.promise);
        return kj::READY_NOW;
      };
      auto before = writes;
      auto first = attempt(seed);
      check(!first.poll(wait), "restore read not paused");
      check(attempt(seed).wait(wait), "second retry refused");
      auto next = view("a", 8);
      if (activate) next->manifest.databases["data"].id = db.id;
      latest = next;
      gate.fulfiller->fulfill();
      check(!first.wait(wait) && writes == before + 1, "late retry seeded after activation or abandonment");
      latest = t;
      reader.pause = {};
    }
  }
  // Another writer commits activation but loses its reply before the
  // change is announced. Neither the resident nor the registration moves.
  auto gate = kj::newPromiseAndFulfiller<void>();
  reader.reads = 0;
  reader.pause = [&]() -> kj::Promise<void> {
    if (reader.reads == 1) return kj::mv(gate.promise);
    return kj::READY_NOW;
  };
  store.reads.clear();
  auto afterRetries = writes;
  auto stale = attempt(seed);
  check(!stale.poll(wait) && store.reads.empty(), "seed checked before registration");
  auto activated = view("a", 8);
  activated->manifest.databases["data"].id = db.id;
  store.registrations["a"] = activated;
  gate.fulfiller->fulfill();
  check(!stale.wait(wait) && latest == t, "unannounced activation allowed seed");
  reader.pause = {};
  check(store.reads == std::vector<std::string>{"a"}, "missing fresh reservation read");
  store.registrations.erase("a");
  check(!attempt(seed).wait(wait), "absent reservation allowed seed");
  store.registrations["a"] = t;
  auto last = kj::newPromiseAndFulfiller<void>();
  store.paused = [&] { return kj::mv(last.promise); };
  auto invalidated = attempt(seed);
  check(!invalidated.poll(wait), "seed skipped fresh read");
  latest = activated;
  last.fulfiller->fulfill();
  check(!invalidated.wait(wait), "seed ignored local activation during final read");
  latest = t;

  check(writes == afterRetries, "refused seed reached writer");
  bool called = false;
  try {
    tryRuntimeSeedWrite(reader, store, seed, seed, currentReservation,
        [&](RuntimeSeed) -> kj::Promise<bool> {
      called = true;
      KJ_FAIL_REQUIRE("uncertain target write");
    }).wait(wait);
    throw std::runtime_error("uncertain writer result lost");
  } catch (const kj::Exception& ex) {
    check(called && std::string(ex.getDescription().cStr()).find("uncertain target write") != std::string::npos,
        "unexpected writer error");
  }
  // Fake the restore adapter's shared admission point. Pause before or
  // after admission while a peer tries to publish a verified target.
  for (bool admitted : {false, true}) {
    auto resume = kj::newPromiseAndFulfiller<void>();
    bool closed = false, writing = false, entered = false;
    unsigned copies = 0;
    std::optional<RuntimeSeed> receipt;
    std::string target = "verified";
    auto activate = [&] {
      closed = true;
      if (writing) return false;
      receipt = seed;
      store.registrations["a"] = activated;
      target = "active user write";
      return true;
    };
    auto write = [&](RuntimeSeed checked) -> kj::Promise<bool> {
      entered = true;
      if (!admitted) co_await resume.promise;
      if (closed || checked != seed) co_return false;
      writing = true;
      if (admitted) co_await resume.promise;
      ++copies;
      target = "verified";
      writing = false;
      co_return true;
    };
    store.registrations["a"] = t;
    auto pending = tryRuntimeSeedWrite(reader, store, seed, seed, currentReservation, write);
    check(!pending.poll(wait) && entered && writing == admitted, "seed did not await writer");
    check(activate() == !admitted, "activation passed an unsettled write");
    resume.fulfiller->fulfill();
    check(pending.wait(wait) == admitted && copies == unsigned(admitted), "lost seed fence result");
    if (admitted) check(activate(), "settled write blocked activation");
    // No announcement and no activation reply. Only the restore adapter
    // can match the receipt. The stale resident must not cause a new copy.
    check(!attempt(seed).wait(wait) && writes == afterRetries && latest == t &&
        receipt == seed && target == "active user write", "retry changed active target");
  }
  owner = {t, reader.record, DATABASE_WORKER_NAME, "data"};
  auto sql = [&](auto) -> kj::Promise<OwnerLookup> { return OwnerLookup{owner}; };
  auto attempts = creates;
  check(absent(runtimeOwner(db.id, 344, sql).wait(wait)), "restoring target served");
  check(!acquireRuntimeTerm(reader, catalog, owner, create, current).wait(wait) && creates == attempts,
      "restoring database acquired");
  db.status = "active";
  db.restore.reset();
  check(std::holds_alternative<NamespaceOwner>(runtimeOwner(db.id, 344, sql).wait(wait)), "cold SQL");
  check(acquireRuntimeTerm(reader, catalog, owner, create, current).wait(wait) && creates == attempts + 1,
      "active database acquisition refused");
  check(absent(runtimeOwner(db.id, 0, sql).wait(wait)),
      "SQL on wrong shard");
  auto other = object;
  other.back() = '0';
  check(absent(runtimeOwner(db.id, 344, sql, other).wait(wait)),
      "foreign SQL root");
}

void ownedReloads(kj::WaitScope& wait) {
  Store store;
  Reader reader;
  reader.record.namespaceId = std::string(64, 'a');
  store.record = reader.record;
  auto a = loaded("a", 1, 128);
  a->manifest.workers.at("app").namespaces["Class"] = {reader.record.namespaceId, 1};
  store.registrations = {{"default", loaded("default", 1, 64)}, {"a", a}};
  state::ManifestContentGraph graph;
  TenantCatalog catalog(store, {2, 8, 10, 4, 100, 1000}, "entry.example", graph);
  catalog.start({{"0000000000000001", 1}}).wait(wait);
  std::vector<std::unique_ptr<RuntimeOwnership>> grants;
  for (unsigned shard = 0; shard < 100; ++shard) {
    auto resident = std::get<Tenant>(catalog.byId("a").wait(wait));
    auto previous = std::weak_ptr(resident->content);
    auto grant = acquireRuntimeTerm(reader, catalog, {resident, reader.record, "a/app", "Class"},
        []() -> kj::Promise<bool> { return true; }, [](const auto&) { return true; }).wait(wait);
    check(grant != nullptr, "shard grant refused");
    grants.push_back(std::move(grant));
    // Retire the content with a new revision. An unchanged recheck keeps it resident.
    ++a->manifest.revision;
    ++a->manifest.computation[0];
    store.now += 1000;
    catalog.recheckDue().wait(wait);
    check(!previous.expired(), "lost in-flight request");
    resident.reset();
    check(previous.expired(), "ownership retained retired content");
  }
  grants.resize(1);
  catalog.evict();
  check(catalog.loadedIds().size() == 2, "last grant lost residency");
  grants.clear();
  catalog.evict();
  check(catalog.loadedIds().size() == 1, "release kept ownership pin");
}

void coldPolicy(kj::WaitScope& wait) {
  Store store;
  auto a = loaded("a", 1, 128);
  a->manifest.outbound = TenantOutbound{"b/app", "entry"};
  store.registrations = {{"default", loaded("default", 1, 64)}, {"a", a}, {"b", loaded("b", 1, 64)}};
  state::ManifestContentGraph graph;
  TenantCatalog catalog(store, {2, 8, 10, 4, 100, 1000}, "entry.example", graph);
  catalog.start({{"0000000000000001", 1}}).wait(wait);
  auto source = std::get<Tenant>(catalog.byId("a").wait(wait));
  auto policy = std::get<Tenant>(catalog.byId("b").wait(wait));
  check(catalog.loadedIds() == std::vector<std::string>{"b", "default"}, "cold policy did not evict source");
  RuntimeConsumers runtime;
  RuntimeRequest ready(runtime, {source, "app"}, {source, policy});
  const uint32_t running[] = {128};
  GenerationGate gate(5000);
  check(gate.check(0, 100, 128, running, 64, false) == Placement::COVERED, "expected covering slot");
  check(!PendingPlacement::admit(catalog, ready), "evicted source admitted");
  auto again = std::get<Tenant>(catalog.byId("a").wait(wait));
  check(!PendingPlacement::admit(catalog, RuntimeRequest(runtime, {again, "app"}, {again, policy})),
      "evicted provider admitted");
  catalog.evict();
  check(catalog.loadedIds() == std::vector<std::string>{"default"}, "failed second pin leaked source");
  check(store.reads.size() == 4, "admission reloaded a replacement");
}

void coldTraffic(kj::WaitScope& wait, unsigned count) {
  Store store;
  auto install = [&](uint64_t revision) {
    auto a = loaded("a", revision, 128);
    a->manifest.workers.at("app").routes = {{"*", "/a"}};
    store.registrations["a"] = a;
  };
  install(1);
  store.registrations["default"] = loaded("default", 1, 64);
  for (unsigned i = 0; i < count; ++i) {
    auto id = "cold" + std::to_string(i);
    store.registrations[id] = view(id);
  }
  state::ManifestContentGraph graph;
  TenantCatalog catalog(store, {8, 8, 10, 4, 100, 1000}, "entry.example", graph);
  constexpr auto writer = "0000000000000001";
  catalog.start({{writer, 1}}).wait(wait);
  catalog.recheckDue().wait(wait);
  check(store.reads == std::vector<std::string>{"default"}, "startup or idle scanned tenants");
  auto route = [&](std::string path) {
    return selectRuntimeRoute("ENTRY.EXAMPLE.:80", path, "entry.example", {},
        [&](auto host, auto url) { return catalog.route(host, url); });
  };
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.paused = [&]() { return kj::mv(gate.promise); };
  auto one = route("/a"), two = route("/a?asset");
  check(!one.poll(wait) && !two.poll(wait) && store.reads.size() == 2, "duplicate cold read");
  install(2);
  catalog.refresh({{{writer, 2}}, {state::Change{{{"a", 2}, {"cold0", 1}}, {}, {}}}, false}).wait(wait);
  gate.fulfiller->fulfill();
  auto direct = std::get<RuntimeRoute>(one.wait(wait));
  auto asset = std::get<RuntimeRoute>(two.wait(wait));
  check(direct.source == asset.source && direct.source->manifest.revision == 2, "missed concurrent edit");
  check(store.reads == std::vector<std::string>{"default", "a", "a"}, "unrelated read on edit");
  RuntimeConsumers runtime;
  runtime.publish(direct.source, {});
  unsigned resolved = 0;
  using Reply = std::variant<RequestTenants, std::string>;
  auto prepare = [&](RuntimeSelection selection) {
    return prepareRuntimeRequest<std::string>(runtime, std::move(selection),
        [&](Lookup selected) -> kj::Promise<Reply> {
      if (std::holds_alternative<LookupError>(selected)) return Reply{std::string("route")};
      ++resolved;
      return Reply{RequestTenants{std::get<Tenant>(selected), {}}};
    }).wait(wait);
  };
  check(std::get<std::string>(prepare(LookupError::NOT_FOUND)) == "route" &&
      std::get<std::string>(prepare(LookupError::STORAGE_UNAVAILABLE)) == "route" && resolved == 0,
      "resolution on refusal");
  auto ready = std::get<RuntimeRequest>(prepare(direct));
  auto refused = prepareRuntimeRequest<std::string>(runtime, direct,
      [](Lookup selected) -> kj::Promise<Reply> {
    check(std::holds_alternative<Tenant>(selected), "lost winner");
    return Reply{std::string("policy")};
  }).wait(wait);
  check(std::get<std::string>(refused) == "policy", "policy failure became route miss");
  auto forwarded = ready;
  check(forwarded.views().source == asset.source && resolved == 1, "repeated dependency resolution");
  auto missing = [&](std::string path) { return std::get<LookupError>(route(path).wait(wait)); };
  store.now = 100;
  check(missing("/missing") == LookupError::NOT_FOUND, "miss");
  auto reads = store.reads.size();
  store.now = 109;
  check(missing("/missing") == LookupError::NOT_FOUND && store.reads.size() == reads, "negative cache");
  store.now = 110;
  check(missing("/missing") == LookupError::NOT_FOUND && store.reads.size() == reads + 1, "negative expiry");
  missing("/x");
  missing("/y");
  check(missing("/z") == LookupError::MISS_LIMIT && store.reads.size() == reads + 3, "read over budget");
  check(std::get<RuntimeRoute>(route("/a").wait(wait)).source == direct.source, "warm hit throttled");
  store.now = 200;
  store.offline = true;
  check(missing("/recover") == LookupError::STORAGE_UNAVAILABLE, "outage became absence");
  store.offline = false;
  check(missing("/recover") == LookupError::NOT_FOUND && store.reads.size() == reads + 5, "outage cached");
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  selection(wait);
  lifetime(wait);
  coldTraffic(wait, 1);
  coldTraffic(wait, 10000);
  ownership(wait);
  pausedClass(wait);
  acquisitionReads(wait);
  boundPair();
  policyChecks();
  changes();
  standings();
  delayedBinds();
  updateOrders();
  versions();
  placement();
  forwardedLabels(wait);
  forwardedWorkers(wait);
  unnamed();
  coldPolicy(wait);
  ownedReloads(wait);
  std::cout << "runtime consumers passed\n";
}
