#include "tenant-catalog.h"

#include "dependencies.h"
#include "namespace-owner.h"
#include "trial-diagnostic.h"

#include "state/route-rule.h"
#include "support.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <format>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>
#include <type_traits>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;

// These consumers can use lookup and pinning without the concrete catalog.
static_assert(std::is_abstract_v<TenantAccess>);
static_assert(std::is_constructible_v<Dependencies, TenantAccess&>);
static_assert(std::is_invocable_r_v<kj::Promise<OwnerLookup>, decltype(&namespaceOwner),
    NamespaceReader&, TenantAccess&, std::string>);

void check(bool ok, const std::string& message) {
  if (!ok) throw std::runtime_error(message);
}

Tenant expect(const Lookup& result, const std::string& id, uint64_t revision = 1) {
  auto value = std::get_if<Tenant>(&result);
  check(value && *value && (*value)->manifest.tenantId == id && (*value)->manifest.revision == revision,
      "wrong tenant or revision for " + id + "@" + std::to_string(revision));
  return *value;
}

void error(const Lookup& result, LookupError expected) {
  auto actual = std::get_if<LookupError>(&result);
  check(actual && *actual == expected, "unexpected lookup outcome, expected " + std::to_string(int(expected)));
}

void rejects(kj::Promise<void> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("operation incorrectly reported success");
}

constexpr auto writer = "0000000000000001";
constexpr auto otherWriter = "0000000000000002";

Changes changed(std::string id, uint64_t revision, uint64_t through = 2) {
  return {{{writer, through}}, {Change{{{id, revision}}, {}, {}}}, false};
}

Changes claimed(std::string host, uint64_t through = 1) {
  return {{{otherWriter, through}}, {Change{{}, {}, {host}}}, false};
}

struct Fake final: CatalogSource, ContentGraph {
  std::map<std::string, std::vector<CodeKey>> children;
  std::map<std::string, std::pair<std::string, std::string>> identities;
  mutable std::vector<std::string> candidates;

  std::vector<CodeKey> references(const Manifest& manifest) const override {
    std::vector<CodeKey> result;
    for (auto& [worker, detail] : manifest.workers) {
      for (auto& [label, version] : detail.versions) {
        result.push_back({manifest.tenantId, CodeKey::DEFINITION, version.definitionHash});
      }
    }
    return result;
  }

  bool matchesDefinition(const Manifest& manifest, const CodeObject& object) const override {
    auto identity = identities.find(object.key.hash);
    if (identity == identities.end() || manifest.tenantId != object.key.tenantId) return false;
    auto& [worker, label] = identity->second;
    auto it = manifest.workers.find(worker);
    if (it == manifest.workers.end()) return false;
    auto version = it->second.versions.find(label);
    return version != it->second.versions.end() && version->second.definitionHash == object.key.hash;
  }

  std::vector<CodeKey> references(const CodeObject& object) const override {
    KJ_REQUIRE(!errors.contains("decode:" + object.bytes), "invalid object");
    auto it = children.find(object.bytes);
    if (it == children.end()) return {};
    return it->second;
  }

  Tenant selectRoute(std::string_view host, std::string_view path, std::span<const Tenant> options) const override {
    candidates.clear();
    std::vector<RouteCandidate> views;
    for (auto& tenant : options) {
      candidates.push_back(tenant->manifest.tenantId);
      views.push_back({tenant->manifest, tenant->verified});
    }
    // Deployment policy gates new writes only. Use the installed route
    // rule even when a restart or eviction forces a cold read.
    auto match = state::selectRoute(host, path, views, "base.test");
    if (!match) return {};
    for (auto& tenant : options)
      if (tenant->manifest.tenantId == match->tenantId) return tenant;
    throw std::runtime_error("matched outside the supplied candidates");
  }

  uint64_t now = 0;
  uint8_t nextComputation = 0;
  std::map<std::string, std::map<uint64_t, Manifest>> tenants;
  std::set<std::string> deleted;
  std::map<std::string, NamespaceRegistration> registrations;
  static constexpr uint64_t readBudget = 32;  // fake storage bytes
  std::map<std::string, uint64_t> sizes, bytesRead;

  bool oversized(const std::string& name) {
    auto size = sizes.at(name);
    bytesRead[name] += std::min(size, readBudget);
    return size > readBudget;
  }
  std::vector<std::pair<std::string, uint64_t>> listings;
  std::map<std::string, std::map<uint64_t, Claim>> claims;
  std::map<std::string, uint64_t> claimHints;
  std::vector<std::string> claimPages, manifestReads, deletionChecks;
  std::function<void(uint64_t)> afterRead, afterList;
  std::map<std::string, std::vector<CodeObject>> objects;
  std::map<std::string, unsigned> calls;
  std::map<std::string, kj::Promise<void>> stalls;
  std::set<std::string> errors;
  std::optional<std::pair<std::string, std::string>> detailFault;
  unsigned total = 0;

  Fake() { put(DEFAULT_TENANT); }

  Manifest& put(std::string id, uint64_t revision = 1) {
    auto& versions = tenants[id];
    bool fresh = !versions.contains(revision);
    if (fresh && !versions.empty()) versions.emplace(revision, versions.rbegin()->second);
    auto& manifest = versions[revision];
    if (fresh) manifest.computation.front() = ++nextComputation;
    manifest.writer = writer;
    manifest.tenantId = id;
    manifest.status = "active";
    manifest.revision = revision;
    return manifest;
  }

  void route(std::string id, std::string host, std::string path) {
    put(id).workers["worker"].routes.push_back({host, path});
  }

  void claim(std::string id, std::string host, std::string number = "new") {
    auto sequence = claims[host].size() + 1;
    claims[host][sequence] = {host, id, number, sequence};
  }

  // Each operation snapshots its reply before suspending. Releasing it
  // after a commit really does deliver the old value (unless canceled).
  kj::Own<kj::PromiseFulfiller<void>> delay(const std::string& key) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    stalls.emplace(key, kj::mv(gate.promise));
    return kj::mv(gate.fulfiller);
  }

  kj::Promise<void> step(std::string key) {
    ++calls[key];
    ++total;
    if (auto stall = stalls.extract(key)) co_await kj::mv(stall.mapped());
    KJ_REQUIRE(!errors.contains(key), "unavailable");
    if (detailFault && detailFault->first == key) {
      auto error = KJ_EXCEPTION(FAILED, "live manifest exceeds read budget");
      auto& value = detailFault->second;
      error.setDetail(OVERSIZED_HEAD_DETAIL, kj::heapArray(kj::StringPtr(value.data(), value.size()).asBytes()));
      throw kj::mv(error);
    }
  }

  uint64_t monotonicMs() const override { return now; }

  // The source owns the listing protocol. Model one name per page so a
  // reader stopping at the first page or treating current as a sequence fails.
  kj::Promise<std::optional<Claim>> latest(std::string host) override {
    auto& history = claims[host];
    uint64_t after = claimHints.contains(host) && history.contains(claimHints.at(host)) ? claimHints.at(host) : 0;
    listings.emplace_back(hostnamePrefix(host), after);
    auto largest = after;
    auto page = [&](const std::string& name) {
      claimPages.push_back(name);
      auto parsed = parseKey(name);
      auto claim = parsed ? std::get_if<HostnameKey>(&*parsed) : nullptr;
      if (claim && claim->sequence) largest = std::max(largest, *claim->sequence);
    };
    for (auto it = history.upper_bound(after); it != history.end(); ++it)
      page(key(HostnameKey{host, it->first}));
    if (claimHints.contains(host)) page(key(HostnameKey{host, std::nullopt}));
    std::optional<Claim> result;
    if (largest) result = history.at(largest);
    co_await step("claim:" + host);
    co_return result;
  }

  kj::Promise<std::optional<Manifest>> read(std::string id) override {
    KJ_REQUIRE(!errors.contains("registration-read:" + id), "unreadable tenant registration");
    KJ_REQUIRE(!errors.contains("unknown-format:" + id) && !errors.contains("unknown-feature:" + id),
        "unsupported data");
    std::optional<Manifest> result;
    uint64_t tooLarge = 0;
    if (tenants.contains(id) && !deleted.contains(id)) {
      auto& versions = tenants.at(id);
      uint64_t candidate = 0;
      for (;;) {
        if (candidate && versions.contains(candidate)) {
          auto name = key(ManifestKey{id, candidate});
          manifestReads.push_back(name);
          tooLarge = sizes.contains(name) && oversized(name) ? candidate : 0;
          if (tooLarge) result.reset();
          else result = versions.at(candidate);
          if (afterRead) afterRead(candidate);
        } else {
          result.reset();
          tooLarge = 0;
          candidate = 0;
        }
        if (stalls.contains("list:" + id)) co_await step("list:" + id);
        listings.emplace_back(manifestsPrefix(id), candidate);
        uint64_t largest = 0;
        for (auto it = versions.upper_bound(candidate); it != versions.end(); ++it) largest = it->first;
        if (afterList) afterList(candidate);
        KJ_REQUIRE(largest || !errors.contains("last-list:" + id), "incomplete listing");
        if (!largest) break;
        candidate = largest;
      }
      if (stalls.contains("mark:" + id)) co_await step("mark:" + id);
      deletionChecks.push_back(id);
      if (deleted.contains(id)) {
        result.reset();
        tooLarge = 0;
      }
    }
    co_await step("read:" + id);
    if (tooLarge) {
      auto error = KJ_EXCEPTION(FAILED, "live manifest exceeds read budget");
      error.setDetail(OVERSIZED_HEAD_DETAIL, kj::heapArray(kj::str(tooLarge).asBytes()));
      throw kj::mv(error);
    }
    co_return result;
  }

  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    std::optional<NamespaceRegistration> result;
    if (registrations.contains(id)) result = registrations.at(id);
    co_await step("registration:" + id);
    co_return result;
  }

  kj::Promise<std::vector<CodeObject>> content(const Manifest& manifest) override {
    auto result = objects[manifest.tenantId];
    co_await step("code:" + manifest.tenantId);
    co_return result;
  }
};

constexpr CatalogLimits standard{4 * 4096, 8, 100, 100, 1000, 200};

struct Fixture {
  Fake store;
  TenantCatalog catalog;
  kj::WaitScope& wait;

  Fixture(kj::WaitScope& wait, CatalogLimits limits = standard)
      : catalog(store, limits, "base.test", store), wait(wait) {}

  void start() { catalog.start({{writer, 1}}).wait(wait); }
  Lookup get(std::string id) { return catalog.byId(id).wait(wait); }
  Lookup route(std::string host, std::string path) { return catalog.route(host, path).wait(wait); }
  void refresh(Changes batch) { catalog.refresh(std::move(batch)).wait(wait); }
};

void histories(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.put("unrelated");
  s.put("app", 8);
  s.put("app", 9).hostnames["site.test"] = {"new", 3};
  s.put("app", 1).writer = "0000000000000003";
  s.put("app", 2).writer = "0000000000000002";  // recreated below the retained pair
  s.tenants.at("app").at(9).workers["worker"].routes.push_back({"site.test", "/"});
  s.claim("unrelated", "site.test", "old");
  s.claim("unrelated", "site.test", "another");
  s.claim("app", "site.test");
  f.start();
  using Listings = std::vector<std::pair<std::string, uint64_t>>;
  {
    s.listings.clear();
    expect(f.get("app"), "app", 9);
    Listings expected{{manifestsPrefix("app"), 0}, {manifestsPrefix("app"), 9}};
    auto confirm = expected;
    expected.emplace_back(hostnamePrefix("site.test"), 0);
    expected.insert(expected.end(), confirm.begin(), confirm.end());
    check(s.listings == expected, "missing post-read listing or wrong tenant scope");
    f.catalog.evict();
  }
  for (uint64_t hint : {0, 1, 3, 7}) {
    s.claimPages.clear();
    s.listings.clear();
    if (hint) s.claimHints["site.test"] = hint;
    expect(f.route("site.test", "/"), "app", 9);
    uint64_t after = hint > 3 ? 0 : hint;
    std::vector<std::string> pages;
    for (uint64_t n = after + 1; n <= 3; ++n) pages.push_back(key(HostnameKey{"site.test", n}));
    if (hint) pages.push_back(key(HostnameKey{"site.test", std::nullopt}));
    check(s.claimPages == pages &&
        s.listings == Listings{{hostnamePrefix("site.test"), after}, {manifestsPrefix("app"), 0}, {manifestsPrefix("app"), 9}},
        "incomplete or out-of-scope claim listing");
    if (hint != 7) f.catalog.evict();
  }
  check(!s.calls["read:unrelated"], "loaded an older claimant");
  s.deleted.insert("app");
  f.refresh(changed("app", 10));
  error(f.get("app"), LookupError::NOT_FOUND);
  error(f.route("site.test", "/"), LookupError::NOT_FOUND);
}

void readRaces(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  f.start();
  s.manifestReads.clear();
  s.put("racing", 1);
  s.afterRead = [&](uint64_t revision) {
    if (revision == 1) { s.put("racing", 2); s.put("racing", 3); }
    if (revision == 3) s.put("racing", 4);
  };
  expect(f.get("racing"), "racing", 4);
  check(s.manifestReads == std::vector<std::string>{key(ManifestKey{"racing", 1}),
      key(ManifestKey{"racing", 3}), key(ManifestKey{"racing", 4})}, "did not read the largest successor");
  s.afterRead = {};

  // The largest number returned by the first listing is pruned and
  // recreated before the reader sees its bytes. It has two successors.
  s.put("reuse", 8);
  auto original = s.put("reuse", 9).computation;
  s.afterList = [&](uint64_t after) {
    if (after != 0) return;
    s.put("reuse", 10);
    s.put("reuse", 11);
    s.tenants.at("reuse").erase(8);
    s.tenants.at("reuse").erase(9);
    auto& late = s.put("reuse", 9);
    check(late.computation != original, "late writer reused the original computation");
    late.status = "deleting";
  };
  expect(f.get("reuse"), "reuse", 11);
  // The candidate can also disappear entirely between LIST and GET.
  s.put("pruned", 5);
  s.afterList = [&](uint64_t after) {
    if (after || !s.tenants.at("pruned").contains(5)) return;
    s.put("pruned", 6);
    s.put("pruned", 7);
    s.tenants.at("pruned").erase(5);
  };
  s.listings.clear();
  expect(f.get("pruned"), "pruned", 7);
  check(s.listings.size() == 3 && s.listings[1] == s.listings[0] && s.listings[2].second == 7,
      "did not restart after missing listed successor");
  for (std::string id : {"purging", "empty"}) {
    if (id == "purging") {
      s.put(id);
    } else {
      s.tenants.try_emplace(id);
    }
    s.deletionChecks.clear();
    s.afterList = [&](uint64_t) {
      s.deleted.insert(id);
      s.tenants.at(id).clear();
    };
    error(f.get(id), LookupError::NOT_FOUND);
    check(s.deletionChecks == std::vector<std::string>{id} && !s.calls["code:" + id],
        "missing deletion check after final listing");
    s.afterList = {};
  }
}

void readBudgets(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  f.start();
  auto two = key(ManifestKey{"app", 2});
  auto four = key(ManifestKey{"app", 4});
  auto five = key(ManifestKey{"app", 5});
  auto prefix = manifestsPrefix("app");
  using Listings = decltype(s.listings);

  auto original = s.put("app", 2).computation;
  s.put("app", 3);
  s.put("app", 4);
  s.tenants.at("app").erase(2);
  check(s.put("app", 2).computation != original, "expected a late create at the pruned number");
  s.sizes[two] = Fake::readBudget + 1;
  s.sizes[four] = Fake::readBudget;
  s.listings.clear();
  s.manifestReads.clear();
  expect(f.get("app"), "app", 4);
  check(s.listings == Listings{{prefix, 0}, {prefix, 4}} &&
      s.manifestReads == std::vector<std::string>{four} &&
      !s.bytesRead[two] && s.bytesRead[four] == Fake::readBudget,
      "oversized late create hid the head or exceeded the read budget");
  f.catalog.evict();

  // An oversized successor read can itself acquire a successor.
  s.sizes[four] = Fake::readBudget + 1;
  s.afterRead = [&](uint64_t version) {
    if (version == 4) s.put("app", 5);
  };
  s.listings.clear();
  expect(f.get("app"), "app", 5);
  check(s.listings == Listings{{prefix, 0}, {prefix, 4}, {prefix, 5}},
      "stopped at a later oversized candidate");
  s.afterRead = {};
  f.catalog.evict();

  s.sizes[five] = Fake::readBudget + 1;
  auto calls = s.calls["code:app"];
  s.deletionChecks.clear();
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  check(s.calls["code:app"] == calls && s.deletionChecks == std::vector<std::string>{"app"},
      "oversized live head used old bytes or skipped the deletion check");

  // A permanent mark during the last listing takes precedence over size.
  s.afterList = [&](uint64_t after) {
    if (after == 5) s.deleted.insert("app");
  };
  error(f.get("app"), LookupError::NOT_FOUND);
  check(s.deleted.contains("app") && s.calls["code:app"] == calls &&
      s.deletionChecks == std::vector<std::string>{"app", "app"}, "size failure masked final deletion");
}

void oversizedResident(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.put("b");
  s.route("a", "site.test", "/");
  s.put("a").hostnames["site.test"] = {"first", 1};
  s.claim("a", "site.test", "first");
  f.start();
  auto held = expect(f.get("a"), "a");
  f.catalog.pin(held);
  auto unrelated = expect(f.get("b"), "b");
  s.put("a", 2);
  for (auto& bytes : std::vector<std::string>{"", "0", "02", "+2", "-2", " 2", "2 ", "2x",
           std::string("2\0", 2), "18446744073709551616"}) {
    s.detailFault.emplace("read:a", bytes);
    rejects(f.catalog.refresh(changed("a", 2)), wait);
    check(expect(f.get("a"), "a") == held, "malformed detail revoked the serving view");
  }
  s.detailFault.emplace("code:a", "2");
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  check(expect(f.get("a"), "a") == held, "content error treated as a manifest error");
  s.detailFault.reset();
  s.sizes[key(ManifestKey{"a", 2})] = Fake::readBudget + 1;
  s.errors.insert("last-list:a");
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  check(expect(f.get("a"), "a") == held, "failed listing withdrew the serving view");
  s.errors.clear();
  s.errors.insert("read:a");
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  check(expect(f.get("a"), "a") == held, "uncertain read withdrew the serving view");
  s.errors.clear();
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  error(f.route("site.test", "/"), LookupError::STORAGE_UNAVAILABLE);
  check(f.catalog.applied().at(writer) == 1 && held->manifest.revision == 1 && held->verified.size() == 1,
      "oversized head advanced progress or changed a request snapshot");
  s.errors.insert("read:a");
  rejects(f.catalog.recheckDue(), wait);
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  check(expect(f.get("b"), "b") == unrelated, "unrelated tenant lost its serving view");
  s.errors.clear();
  f.catalog.evict();
  auto ids = f.catalog.loadedIds();
  check(std::ranges::find(ids, "a") != ids.end(), "oversized head discarded an ownership pin");

  s.put("a", 3);
  f.refresh(changed("a", 3));
  expect(f.route("site.test", "/"), "a", 3);
  f.catalog.unpin("a");
  // A delayed failure from a different hostname cannot revoke a newer view.
  s.put("a", 4);
  s.sizes[key(ManifestKey{"a", 4})] = Fake::readBudget + 1;
  s.claim("a", "other.test");
  auto delayed = s.delay("read:a");
  auto stale = f.catalog.route("other.test", "/");
  check(!stale.poll(wait), "size failure did not stall");
  s.put("a", 5);
  s.now = standard.recheckMs;
  f.catalog.recheckDue().wait(wait);
  delayed->fulfill();
  error(stale.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  expect(f.get("a"), "a", 5);

  // A separate hostname probe can discover an oversized head before
  // the original ID load has published any resident.
  f.catalog.evict();
  auto content = s.delay("code:a");
  auto old = f.catalog.byId("a");
  check(!old.poll(wait), "old candidate did not stall");
  s.put("a", 6);
  s.sizes[key(ManifestKey{"a", 6})] = Fake::readBudget + 1;
  error(f.route("site.test", "/"), LookupError::STORAGE_UNAVAILABLE);
  content->fulfill();
  error(old.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  s.put("a", 7);
  expect(f.get("a"), "a", 7);

  // A claim discovered on the first read still requires a fresh manifest.
  s.afterList = [&](uint64_t candidate) {
    if (candidate == 7) {
      s.put("a", 8);
      s.sizes[key(ManifestKey{"a", 8})] = Fake::readBudget + 1;
    }
  };
  rejects(f.catalog.refresh(changed("a", 7, 4)), wait);
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
}

// A different hostname can discover an oversized head while an ID
// refresh is about to publish its old snapshot. After the probe, all
// retries fail at the terminal listing, so they cannot mask its result.
void oversizedProbeDuringRefresh(kj::WaitScope& wait) {
  for (bool proved : {true, false}) {
    Fixture f(wait);
    auto& s = f.store;
    s.route("default", "*", "/");
    s.route("a", "*", "/a");
    s.route("a", "site.test", "/");
    s.put("a").hostnames["site.test"] = {"first", 1};
    s.claim("a", "site.test", "first");
    f.start();
    auto held = expect(f.get("a"), "a");
    s.put("a", 2);
    auto late = s.delay("code:a");
    s.now = standard.recheckMs;
    auto refresh = f.catalog.recheckDue();
    check(!refresh.poll(wait) && s.calls["code:a"] == 2, "ID refresh did not reach old content");

    auto& next = s.put("a", 3);
    next.hostnames["probe.test"] = {"second", 1};
    next.workers.at("worker").routes.push_back({"probe.test", "/"});
    s.claim("a", "probe.test", "second");
    auto key3 = key(ManifestKey{"a", 3});
    s.sizes[key3] = Fake::readBudget + 1;
    s.deletionChecks.clear();
    if (proved) {
      auto reply = s.delay("read:a");
      auto probe = f.catalog.route("probe.test", "/");
      check(!probe.poll(wait) && s.deletionChecks == std::vector<std::string>{"a"},
          "probe did not finish the deletion check");
      // A retry by the ID refresh must not provide a second proof.
      s.errors.insert("last-list:a");
      reply->fulfill();
      error(probe.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    } else {
      s.errors.insert("last-list:a");
      error(f.route("probe.test", "/"), LookupError::STORAGE_UNAVAILABLE);
      check(expect(f.get("a"), "a") == held, "incomplete listing replaced the serving view");
      check(s.bytesRead[key3] == Fake::readBudget && s.deletionChecks.empty(),
          "failure did not occur at the terminal listing");
    }

    uint64_t revision = 1;
    auto checkAccess = [&] {
      for (auto& answer : {f.get("a"), f.route("base.test", "/a"), f.route("site.test", "/")}) {
        if (proved) error(answer, LookupError::STORAGE_UNAVAILABLE);
        else expect(answer, "a", revision);
      }
      check(held->manifest.revision == 1 && held->verified.size() == 1, "changed a selected snapshot");
    };
    checkAccess();
    late->fulfill();
    if (proved) rejects(kj::mv(refresh), wait);
    else refresh.wait(wait);
    revision = 2;
    checkAccess();
    s.errors.clear();
    s.put("a", 4);
    f.refresh(changed("a", 4));
    expect(f.route("probe.test", "/"), "a", 4);
  }
}

// Finish 5's deletion check after 6 has published, then deliver 4.
// A delayed size failure must neither withdraw 6 nor let 4 replace it.
void lateOversizedCheck(kj::WaitScope& wait) {
  for (bool evict : {false, true}) {
    Fixture f(wait);
    auto& s = f.store;
    auto revision = [](uint64_t n) { return key(ManifestKey{"a", n}); };
    s.sizes[revision(4)] = s.sizes[revision(6)] = Fake::readBudget;
    s.sizes[revision(5)] = Fake::readBudget + 1;
    auto& four = s.put("a", 4);
    four.hostnames["old.test"] = {"old", 1};
    four.workers["worker"].routes.push_back({"old.test", "/"});
    s.claim("a", "old.test", "old");
    f.start();
    auto late = s.delay("read:a");
    auto old = f.catalog.route("old.test", "/");
    check(!old.poll(wait) && s.bytesRead[revision(4)] == Fake::readBudget, "4 did not suspend");

    auto& five = s.put("a", 5);
    five.hostnames["site.test"] = {"new", 1};
    five.workers.at("worker").routes.push_back({"site.test", "/"});
    s.claim("a", "site.test");
    s.deletionChecks.clear();
    auto mark = s.delay("mark:a");
    auto oversized = f.catalog.route("site.test", "/");
    check(!oversized.poll(wait) && s.deletionChecks.empty() && s.calls["mark:a"] == 1 &&
        s.listings.back() == std::make_pair(manifestsPrefix("a"), uint64_t{5}) &&
        s.bytesRead[revision(5)] == Fake::readBudget,
        "5 did not reach the final check with independent budgets");

    s.put("a", 6).hostnames.erase("old.test");
    auto current = expect(f.get("a"), "a", 6);
    check(s.calls["code:a"] == 1 && s.bytesRead[revision(6)] == 2 * Fake::readBudget,
        "6 did not confirm the winning pair");
    mark->fulfill();
    error(oversized.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    check(expect(f.get("a"), "a", 6) == current && expect(f.route("site.test", "/"), "a", 6) == current,
        "late size failure withdrew 6");
    if (evict) f.catalog.evict();
    late->fulfill();
    error(old.wait(wait), LookupError::NOT_FOUND);
    check(s.calls["code:a"] == 1, "old proof reached content after 6");
    auto after = expect(f.get("a"), "a", 6);
    check((evict || after == current) && after->verified.size() == 1 &&
        after->verified.front().hostname == "site.test", "4 replaced the current proof");
  }
}

void installedRoutes(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("default", "*", "/app");
  s.route("default", "*", "/app/tie");
  s.route("app", "base.test", "/app");
  s.route("app", "*", "/app/stored/");
  s.route("app", "*", "/app/tie");
  auto& installed = s.tenants.at("app").at(1);
  check(checkRoutes(RouteWriter::API, installed, "base.test", {}, false) == RouteError::WRONG_PREFIX,
      "path write gate did not reject the same routes");
  f.start();
  // An exact host beats a wildcard of equal length. A longer wildcard
  // wins before host specificity. Only an equal match goes to default.
  expect(f.route("BASE.TEST.:443", "/app?next=/other"), "app");
  expect(f.route("base.test", "/app/tie?x"), "default");
  expect(f.route("other.test", "/app/stored/item"), "app");
  expect(f.route("other.test", "/app/storedx"), "default");
  f.catalog.evict();
  expect(f.route("base.test", "/app/stored/?q"), "app");
  check(s.calls["read:app"] == 2, "did not reload the installed path after eviction");
  TenantCatalog restarted(s, standard, "base.test", s);
  restarted.start({}).wait(wait);
  expect(restarted.route("base.test", "/app?x").wait(wait), "app");
  expect(restarted.route("other.test", "/app/stored/item").wait(wait), "app");
  check(s.calls["read:app"] == 3, "restart did not read a fresh tenant view");
}

void routing(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("default", "*", "/system");
  s.route("default", "*", "/app/deep");
  s.route("default", "*", "/app");
  s.route("app", "*", "/app");
  s.route("app", "*", "/app/specific");
  s.route("app", "site.test", "/custom");
  s.tenants.at("app").at(1).hostnames["site.test"] = {"new", 2};
  s.tenants.at("app").at(1).outbound = TenantOutbound{"provider/policy", "dispatch"};
  s.errors.insert("read:provider");
  s.route("ab", "*", "/ab");
  s.claim("app", "site.test", "old");
  f.start();
  check(s.total == 2 && f.catalog.loadedIds() == std::vector<std::string>{"default"}, "startup scanned tenants");
  expect(f.route("BASE.TEST.", "/app/specific"), "app");
  expect(f.route("base.test", "/app/a"), "default");
  const std::vector<std::string> both{"app", "default"};
  check(std::ranges::is_permutation(s.candidates, both), "did not compare both candidates");
  expect(f.route("base.test", "/app/deep/1"), "default");
  error(f.route("base.test", "/app2"), LookupError::NOT_FOUND);
  expect(f.route("base.test", "/ab"), "ab");
  check(s.calls["claim:base.test"] == 0, "default host used a claim");
  error(f.route("site.test", "/custom"), LookupError::NOT_FOUND);
  expect(f.route("site.test", "/system"), "default");
  auto before = s.total;
  expect(f.route("site.test", "/app/specific"), "app");
  check(std::ranges::is_permutation(s.candidates, both), "wrong candidates on unowned host");
  expect(f.route("site.test", "/app/1"), "default");
  check(std::ranges::is_permutation(s.candidates, both), "tie changed the candidate set");
  check(s.total == before, "repeated an unowned-host read");
  s.claim("app", "site.test");
  f.refresh(claimed("site.test"));
  expect(f.route("site.test", "/custom"), "app");
  before = s.total;
  error(f.route("site.test", "/system"), LookupError::NOT_FOUND);
  error(f.route("site.test", "/ab"), LookupError::NOT_FOUND);
  check(s.candidates == std::vector<std::string>{"app"}, "system candidate added for owned host");
  check(s.total == before, "fell through to path tenant on an owned host");

  s.put("app", 2).hostnames.clear();
  f.refresh(changed("app", 2));
  error(f.route("site.test", "/custom"), LookupError::NOT_FOUND);
  expect(f.route("site.test", "/system"), "default");
  s.errors.insert("claim:outage.test");
  error(f.route("outage.test", "/system"), LookupError::STORAGE_UNAVAILABLE);
  s.errors.clear();
  expect(f.route("outage.test", "/system"), "default");
  check(s.calls["claim:outage.test"] == 2, "claim failure cached as unowned");
  auto app = expect(f.get("app"), "app", 2);
  check(app->manifest.outbound && app->manifest.outbound->worker == "provider/policy" &&
      !s.calls["read:provider"] && !s.calls["code:provider"], "catalog resolved or discarded the outbound policy");
}

// The request can see a new claim before the change list announces it.
// A concurrent id lookup may already hold an older manifest or claim.
void claimBeforeNotification(kj::WaitScope& wait) {
  enum Stage { BEFORE_MANIFEST, BEFORE_CLAIM, AFTER_CLAIM };
  for (auto stage : {BEFORE_MANIFEST, BEFORE_CLAIM, AFTER_CLAIM}) {
    Fixture f(wait);
    auto& s = f.store;
    s.route("app", "site.test", "/");
    s.route("default", "*", "/");
    if (stage != BEFORE_MANIFEST) s.put("app").hostnames["site.test"] = {"new", 1};
    if (stage == AFTER_CLAIM) s.claim("app", "site.test");
    f.start();
    auto gate = s.delay(stage == BEFORE_MANIFEST ? "read:app" :
        stage == BEFORE_CLAIM ? "claim:site.test" : "code:app");
    auto first = f.catalog.byId("app");
    check(!first.poll(wait), "expected older lookup to be suspended");
    if (stage == BEFORE_MANIFEST) s.put("app", 2).hostnames["site.test"] = {"new", 1};
    if (stage != AFTER_CLAIM) s.claim("app", "site.test");
    auto code = stage == AFTER_CLAIM ? kj::Own<kj::PromiseFulfiller<void>>() : s.delay("code:app");
    auto routed = f.catalog.route("site.test", "/");
    check(!routed.poll(wait), "route did not join the tenant load");
    gate->fulfill();
    if (code) code->fulfill();
    auto revision = stage == BEFORE_MANIFEST ? 2 : 1;
    auto original = expect(first.wait(wait), "app", revision);
    auto tenant = expect(routed.wait(wait), "app", revision);
    check(tenant == original, "joined request did not share the reconciled view");
    if (stage == AFTER_CLAIM)
      check(tenant == original && s.calls["read:app"] == 3 && s.calls["code:app"] == 1,
          "claim probe repeated a verified content load");
    check(tenant->verified.size() == 1, "new claim lost on joining a load");
    auto calls = s.total;
    check(expect(f.route("site.test", "/"), "app", revision) == tenant && s.total == calls,
        "claim seen before its notification was not cached");
  }
}

void claimSlots(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("default", "*", "/fallback");
  s.route("app", "site.test", "/");
  s.put("app").hostnames["site.test"] = {"pending", 1};
  s.claim("app", "site.test", "winner");
  f.start();
  // A zero slot is malformed, so neither read may cache a miss.
  auto& claim = s.claims.at("site.test").at(1);
  claim.sequence = 0;
  claim.tenantId = "absent";
  error(f.route("site.test", "/fallback"), LookupError::STORAGE_UNAVAILABLE);
  check(!s.calls["read:absent"], "followed an invalid claim");
  claim.tenantId = "app";
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  claim.sequence = 1;
  auto& pair = s.tenants.at("app").at(1).hostnames.at("site.test");
  pair.sequence = 0;
  error(f.route("site.test", "/fallback"), LookupError::STORAGE_UNAVAILABLE);
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  pair.sequence = 1;
  // A competing attempt by this same tenant won the intended slot.
  expect(f.route("site.test", "/fallback"), "default");
  check(expect(f.get("app"), "app")->verified.empty(), "sequence substituted for the random number");

  s.put("app", 2).hostnames["site.test"] = {"fresh", 2};
  s.put("app", 3).note = "unrelated update";
  f.refresh(changed("app", 3));
  expect(f.route("site.test", "/fallback"), "default");
  s.claim("app", "site.test", "fresh");
  f.refresh(claimed("site.test"));
  auto current = expect(f.route("site.test", "/"), "app", 3);
  check(current->verified.size() == 1 && current->verified.front().number == "fresh" &&
      current->verified.front().sequence == 2, "did not verify the replacement pair");

  // Even a stale pair with a copied number must not borrow another slot.
  s.put("app", 4).hostnames["site.test"] = {"fresh", 1};
  f.refresh(changed("app", 4, 3));
  expect(f.route("site.test", "/fallback"), "default");
  check(expect(f.get("app"), "app", 4)->verified.empty() && current->verified.size() == 1,
      "old slot retained authority or invalidated a held request");
}

void hostChanges(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("app", "*", "/app");
  s.route("app", "site.test", "/");
  s.route("second", "site.test", "/");
  s.put("app").hostnames = {{"site.test", {"old", 1}}, {"base.test", {"impossible", 1}}};
  s.put("second").hostnames["site.test"] = {"new", 2};
  s.claim("app", "site.test", "old");
  s.claim("app", "base.test", "impossible");
  f.start();

  auto held = expect(f.route("SITE.TEST.:443", "/"), "app");
  check(held->verified.size() == 1 && !s.calls["claim:base.test"], "allowed a claim on the default host");
  auto before = s.total;
  expect(f.route("SITE.TEST:443", "/"), "app");
  expect(f.route("BASE.TEST.:80", "/app"), "app");
  for (auto invalid : {"local", "a..test", "site.test:bad", "[::1]:80", "site.test..", "-bad.test"})
    expect(f.route(invalid, "/app"), "app");
  check(s.total == before, "invalid or already verified host read storage");

  // Rechecking the former holder can fail. The hostname hint must still
  // invalidate the old owner immediately, without changing a held request.
  s.put("app", 2).hostnames.clear();
  s.claim("second", "site.test");
  s.errors.insert("read:app");
  auto gate = s.delay("read:app");
  auto changedHost = f.catalog.refresh(claimed("site.test"));
  check(!changedHost.poll(wait), "expected a suspended owner recheck");
  s.errors.insert("claim:site.test");
  error(f.route("site.test", "/app"), LookupError::STORAGE_UNAVAILABLE);
  expect(f.route("base.test", "/app"), "app");
  s.errors.erase("claim:site.test");
  expect(f.route("site.test", "/"), "second");
  gate->fulfill();
  rejects(kj::mv(changedHost), wait);
  auto withoutProof = expect(f.get("app"), "app");
  check(withoutProof->verified.empty() && held->verified.size() == 1,
      "old proof survived invalidation or an active snapshot was modified");
  check(held->content && held->content == withoutProof->content, "invalidation copied the content closure");
  s.errors.clear();
  f.refresh(claimed("site.test"));
  expect(f.route("site.test", "/"), "second");
  expect(f.get("app"), "app", 2);
}

void invalidTrialManifest(kj::WaitScope& wait) {
  Fixture f(wait);
  f.start();
  f.store.put("a").tenantId = "b";
  f.store.put("b").revision = 0;
  for (auto id : {"a", "b"}) {
    TrialDiagnostic failure;
    error(f.catalog.trialBase(id, 2, &failure).wait(wait), LookupError::STORAGE_UNAVAILABLE);
    check(failure.fields() == R"(,"proposalFailure":"invalid-manifest")", "damaged record reported as lag");
  }
}

void misses(kj::WaitScope& wait) {
  Fixture f(wait, {3 * 4096, 2, 10, 4, 20, 200});
  f.start();
  auto& s = f.store;
  auto absent = [&](std::string id) { error(f.get(id), LookupError::NOT_FOUND); };
  auto initial = s.total;
  absent("a");
  s.now = 9;
  absent("a");
  check(s.total == initial + 1, "repeated miss inside TTL");
  s.now = 10;
  absent("a");
  wait.poll();
  check(s.total == initial + 2, "an old miss was not looked up again");
  absent("b");
  absent("c");
  auto before = s.total;
  absent("b");
  absent("c");
  error(f.get("a"), LookupError::MISS_LIMIT);
  error(f.get("d"), LookupError::MISS_LIMIT);
  error(f.route("not.test", "/a"), LookupError::MISS_LIMIT);
  check(s.total == before, "storage read past node miss limit");
  s.now = 19;
  error(f.get("d"), LookupError::MISS_LIMIT);
  s.now = 20;
  absent("d");
  check(s.total == before + 1, "wrong window boundary");
  s.put("d");
  f.refresh(changed("d", 1));
  expect(f.get("d"), "d");
  s.errors.insert("read:e");
  error(f.get("e"), LookupError::STORAGE_UNAVAILABLE);
  s.errors.clear();
  s.put("e");
  expect(f.get("e"), "e");
  check(s.calls["read:e"] == 2, "uncertainty treated as absence");
  expect(f.get("d"), "d");
  error(f.get("f"), LookupError::MISS_LIMIT);
  check(s.calls["read:f"] == 0, "failed read did not consume its reservation");
}

void capacity(kj::WaitScope& wait) {
  Fixture f(wait, {3 * 4096, 1, 10, 100, 100, 200});
  for (auto id : {"a", "b", "c", "d"}) f.store.put(id);
  f.start();
  TenantAccess& access = f.catalog;
  auto first = expect(access.byId("a").wait(wait), "a");
  auto held = expect(f.get("b"), "b");
  expect(f.get("a"), "a");
  // A background recheck is not a request. It must not make the last
  // (alphabetically) rechecked tenant the most recently used one.
  f.store.now = 200;
  f.catalog.recheckDue().wait(wait);
  auto c = expect(f.get("c"), "c");
  check(f.catalog.loadedIds() == std::vector<std::string>{"a", "c", "default"}, "LRU did not evict b");
  check(held->manifest.tenantId == "b", "request lost evicted snapshot");
  access.pin(first);
  access.pin(first);
  access.pin(c);
  access.unpin("a");
  f.catalog.evict();
  auto before = f.store.total;
  error(f.get("d"), LookupError::CACHE_FULL);
  check(f.store.total == before && f.catalog.loadedIds().size() == 3, "second shard lost its pin or read when full");
  f.store.put("a", 2);
  f.refresh(changed("a", 2));
  f.catalog.evict();
  expect(f.get("a"), "a", 2);
  check(first->manifest.revision == 1, "refresh changed held revision");
  access.unpin("a");
  expect(f.get("d"), "d");
  check(f.catalog.loadedIds() == std::vector<std::string>{"c", "d", "default"}, "last release kept a pinned");
  access.unpin("c");
  f.catalog.evict();
  f.catalog.evict();
  f.catalog.evict();
  check(f.catalog.loadedIds() == std::vector<std::string>{"default"}, "default was evicted");
}

void byteCapacity(kj::WaitScope& wait) {
  constexpr uint64_t budget = 5 * 4096;
  Fixture f(wait, {budget, 8, 100, 100, 1000, 200});
  f.start();
  auto& s = f.store;
  auto& catalog = f.catalog;
  for (auto id: {"a", "b", "c", "d"}) {
    s.put(id);
    expect(f.get(id), id);
  }
  auto usage = catalog.usage();
  check(usage.residentBytes == budget && usage.pinnedBytes == 4096 && usage.pinnedCount == 1,
      "incorrect default charge or exact-fit admission");
  auto held = catalog.resident("b");
  auto a = catalog.resident("a");
  catalog.pin(a);
  catalog.pin(a);
  catalog.unpin("a");
  auto before = catalog.usage();
  check(before.pinnedBytes == 8192 && before.pinnedCount == 2, "duplicate pin charge");

  // A large definition cannot fit even after evicting every unpinned
  // entry. The attempted admission leaves the LRU and all tenants intact.
  std::string definition(budget, 'x');
  auto hash = sha256Hex(definition);
  s.put("heavy").workers["app"].versions["v"] = {hash, 1};
  s.identities[hash] = {"app", "v"};
  s.objects["heavy"] = {{{"heavy", CodeKey::DEFINITION, hash}, definition}};
  error(f.get("heavy"), LookupError::CACHE_FULL);
  usage = catalog.usage();
  check(usage.refusals == 1 && usage.evictions == 0 && usage.residentBytes == budget,
      "unadmittable definition displaced resident tenants");

  s.put("a", 2).note = std::string(8000, 'x');
  f.refresh(changed("a", 2));
  usage = catalog.usage();
  check(usage.evictions == 2 && usage.residentCount == 3 &&
      catalog.loadedIds() == std::vector<std::string>{"a", "d", "default"} &&
      held->manifest.tenantId == "b" && a->manifest.revision == 1 &&
      usage.residentBytes <= budget && usage.pinnedBytes == usage.residentBytes - 4096,
      "growing pinned revision evicted wrong victims or lost its pins");
  s.put("a", 3).note = std::string(budget, 'x');
  rejects(catalog.refresh(changed("a", 3, 3)), wait);
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  check(catalog.usage().pinnedBytes == usage.pinnedBytes && catalog.usage().evictions == 2 &&
      catalog.applied().at(writer) == 2, "oversized replacement escaped its fence");
  s.put("a", 4).note.reset();
  f.refresh(changed("a", 4, 4));
  check(catalog.usage().pinnedBytes == before.pinnedBytes, "smaller revision kept its prior charge");
  catalog.unpin("a");
  check(catalog.usage().pinnedBytes == 4096, "lost the system pin or leaked a user pin");
  s.deleted.insert("a");
  f.refresh(changed("a", 5, 5));
  check(catalog.usage().residentBytes == 8192, "deletion kept the retired tenant charge");
}

void boundedRefresh(kj::WaitScope& wait) {
  Fixture f(wait, {1 << 20, 8, 100, 100, 1000, 200, 1, 1, 1});
  f.start();
  auto& s = f.store;
  for (auto id: {"a", "b"}) {
    s.put(id);
    expect(f.get(id), id);
  }
  auto gate = s.delay("read:a");
  auto all = f.catalog.refresh({{{writer, 2}}, {}, true});
  check(!all.poll(wait) && s.calls["read:a"] == 2 && s.calls["read:b"] == 1 &&
      s.calls["read:default"] == 1, "gap started more than one resident read");
  s.put("b", 2);
  auto newer = f.catalog.refresh(changed("b", 2, 3));
  check(!newer.poll(wait) && s.calls["read:b"] == 1, "overlapping changes bypassed the queue");
  s.put("cold");
  expect(f.get("cold"), "cold");
  gate->fulfill();
  newer.wait(wait);
  all.wait(wait);
  expect(f.get("b"), "b", 2);
  check(s.calls["read:b"] == 2 && f.catalog.applied().at(writer) == 3,
      "queued change lost its revision floor or duplicated its read");
  auto cancel = s.delay("read:a");
  {
    auto stopped = f.catalog.refresh({{{writer, 4}}, {}, true});
    check(!stopped.poll(wait), "canceled recheck did not stall");
  }
  check(!cancel->isWaiting(), "canceled refresh held its permit");
  f.refresh({{{writer, 4}}, {}, true});
  check(f.catalog.applied().at(writer) == 4, "cancellation stranded a queued reader");
}

void retryFloorAfterEviction(kj::WaitScope& wait) {
  Fixture f(wait);
  f.start();
  f.store.put("b");
  expect(f.get("b"), "b");
  f.store.errors.insert("read:b");
  rejects(f.catalog.refresh(changed("b", 5)), wait);
  f.store.errors.clear();
  // No later notice. Eviction retires the progress ticket during the
  // targeted retry, but the promoted read still owes b@5.
  f.store.put("b", 2);
  auto gate = f.store.delay("read:b");
  const std::set<std::string> failed{"b"};
  auto retry = f.catalog.retryFailed(failed);
  check(!retry.poll(wait) && !f.store.stalls.contains("read:b"), "failed read did not retry");
  f.catalog.evict();
  auto fresh = f.catalog.byId("b");
  gate->fulfill();
  error(fresh.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  rejects(kj::mv(retry), wait);
  check(!f.catalog.resident("b"), "retry published below the original notice");
}

void evictedRefresh(kj::WaitScope& wait) {
  // Publication requires a live ticket. Evicting a resident retires
  // even its outstanding refresh ticket, as in LiveCatalog.
  struct Tickets final: CatalogEvents {
    std::map<std::string, uint64_t> active;
    uint64_t next = 0;
    bool admitsLoad() const override { return true; }
    uint64_t loading(const std::string& id) override { return active[id] = ++next; }
    bool checking(uint64_t serial, const Manifest& m) override { return active[m.tenantId] == serial; }
    void retired(const std::string& id, bool) override { active.erase(id); }
    Tenant accept(uint64_t serial, Tenant t, uint64_t) override {
      return checking(serial, t->manifest) ? t : nullptr;
    }
    void observed(const Claim&) override {}
    void observed(const Manifest&) override {}
    void forgotten(const std::string&) override {}
    void withdrawn(const std::string&) override {}
    void installed(uint64_t, const Tenant&) override {}
    void failedRead(uint64_t, const std::string&) override {}
  };

  // Opposite join order. The host starts an ID read for a new proof
  // on b@2. After cancellation only the change for b@3 still waits.
  for (bool request: {false, true}) {
    Fake store;
    Tickets events;
    TenantCatalog catalog(store, standard, "base.test", store, &events);
    catalog.start({}).wait(wait);
    store.put("b");
    expect(catalog.byId("b").wait(wait), "b");
    auto& next = store.put("b", 2);
    next.hostnames["site.test"] = {"new", 1};
    store.claim("b", "site.test");
    auto initial = store.delay("code:b");
    std::optional<kj::Promise<Lookup>> host(catalog.route("site.test", "/"));
    check(!host->poll(wait) && !store.stalls.contains("code:b"), "host did not start an ID read");
    const auto first = events.active.at("b");
    store.put("b", 3);
    auto blocked = store.delay("code:b");
    auto refresh = catalog.refresh(changed("b", 3));
    host.reset();
    check(!refresh.poll(wait) && !initial->isWaiting() && !store.stalls.contains("code:b") &&
        events.active.at("b") != first, "refresh did not restart the shared ID read");
    const auto old = events.active.at("b");
    catalog.evict();
    check(!events.active.contains("b"), "eviction kept the replacement ticket");
    std::optional<kj::Promise<Lookup>> fresh;
    if (request) fresh.emplace(catalog.byId("b"));
    blocked->fulfill();
    if (fresh) {
      expect(fresh->wait(wait), "b", 3);
      check(events.active.at("b") != old, "ID request reused the retired ticket");
    }
    refresh.wait(wait);
    check(bool(catalog.resident("b")) == request && events.active.contains("b") == request,
        "canceled host retained demand across eviction");
  }

  enum Stage { QUEUED, READING, REGRESSED, RETRIED, HOST, CANCELED_HOST, TRIAL, REJOINED };
  for (auto stage: {QUEUED, READING, REGRESSED, RETRIED, HOST, CANCELED_HOST, TRIAL, REJOINED}) {
    Fake store;
    Tickets events;
    CatalogLimits limits{3 * 65536, 8, 100, 100, 1000, 200};
    limits.minResidentBytes = 65536;  // room for three tenants even with the hostname
    limits.maxRefreshes = 1;
    TenantCatalog catalog(store, limits, "base.test", store, &events);
    catalog.start({}).wait(wait);
    for (auto id: {"b", "a"}) {
      store.put(id);
      expect(catalog.byId(id).wait(wait), id);
    }
    const bool host = stage == HOST || stage == CANCELED_HOST;
    auto& next = store.put("b", 2);
    if (host) {
      next.hostnames["site.test"] = {"new", 1};
      next.workers["site"].routes.push_back({"site.test", "/"});
      store.claim("b", "site.test");
    }
    if (stage == RETRIED) store.put("b", 5);
    auto blocked = store.delay(stage == QUEUED ? "read:a" : "code:b");
    auto gap = catalog.refresh({{{writer, 2}}, {}, true});
    check(!gap.poll(wait) && (stage == QUEUED ? store.calls["read:b"] == 1 : store.calls["code:b"] == 2),
        "refresh did not wait at the intended stage");

    // This proof is absent from b@1. A foreground request can therefore
    // join the refresh even before eviction retires the ticket.
    std::optional<kj::Promise<Lookup>> earlier;
    if (host) {
      earlier.emplace(catalog.route("site.test", "/"));
      check(!earlier->poll(wait) && store.calls["read:b"] == 4, "host did not join the refresh");
      if (stage == CANCELED_HOST) earlier.reset();
    }
    // An older notice can restart the read between observing b@5 and
    // eviction. The next attempt still owes at least that revision.
    kj::Own<kj::PromiseFulfiller<void>> retryGate;
    std::optional<kj::Promise<void>> retry;
    if (stage == RETRIED) {
      store.tenants.at("b").erase(5);
      retryGate = store.delay("read:b");
      retry.emplace(catalog.refresh(changed("b", 2, 3)));
      check(!retry->poll(wait) && !store.stalls.contains("read:b"), "retry did not start");
    }
    if (stage == REGRESSED) store.tenants.at("b").erase(2);
    if (stage == QUEUED || stage == READING) store.put("b", 3);
    const auto old = events.active.at("b");
    auto gate = store.delay("read:b");
    store.put("c");
    expect(catalog.byId("c").wait(wait), "c");
    check(!events.active.contains("b") || events.active.at("b") != old, "eviction kept the refresh ticket");
    std::optional<kj::Promise<Lookup>> first(catalog.byId("b"));
    if (stage == QUEUED) blocked->fulfill();
    check(!first->poll(wait) && !store.stalls.contains("read:b"), "no fresh attempt after eviction");
    if (stage == REJOINED) {
      // The gap still awaits the new ticket after the only request cancels.
      const auto promoted = events.active.at("b");
      first.reset();
      first.emplace(catalog.byId("b"));
      check(!first->poll(wait) && gate->isWaiting() && events.active.at("b") == promoted,
          "rejoining after cancellation restarted a live ticket");
    }
    auto second = catalog.byId("b");
    TrialDiagnostic failure;
    std::optional<kj::Promise<Lookup>> trial;
    // A trial requesting b@4 cannot use b@2 or raise the floor for
    // ordinary requests already sharing a healthy replacement read.
    if (stage == TRIAL) trial.emplace(catalog.trialBase("b", 4, &failure));
    check(!second.poll(wait) && gate->isWaiting(), "a follower restarted the promoted read");
    gate->fulfill();
    if (stage == REGRESSED || stage == RETRIED) {
      error(first->wait(wait), LookupError::STORAGE_UNAVAILABLE);
      error(second.wait(wait), LookupError::STORAGE_UNAVAILABLE);
      rejects(kj::mv(gap), wait);
      if (retry) rejects(kj::mv(*retry), wait);
    } else {
      const auto expected = store.tenants.at("b").rbegin()->first;
      expect(first->wait(wait), "b", expected);
      expect(second.wait(wait), "b", expected);
      if (earlier) expect(earlier->wait(wait), "b", 2);
      if (trial) {
        error(trial->wait(wait), LookupError::STORAGE_UNAVAILABLE);
        check(failure.fields() == R"(,"proposalFailure":"base-behind")", "lost the trial waiter's higher floor");
      }
      gap.wait(wait);
    }
  }
}

struct Errors final: kj::ExceptionCallback {
  std::string messages;
  void logMessage(kj::LogSeverity severity, const char*, int, int, kj::String&& text) override {
    if (severity == kj::LogSeverity::ERROR) messages.append(text.cStr());
  }
};

void missingVersion(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  Errors errors;
  s.route("a", "*", "/a");
  auto& original = s.tenants.at("a").at(1).workers.at("worker");
  s.identities[sha256Hex("good")] = {"worker", "stable"};
  original.versions["stable"] = {sha256Hex("good"), 1};
  original.active = ManifestPointer{"stable", sha256Hex("good"), {}};
  s.objects["a"] = {{{"a", CodeKey::DEFINITION, sha256Hex("good")}, "good"}};
  f.start();
  auto old = expect(f.route("base.test", "/a"), "a");

  auto& worker = s.put("a", 2).workers.at("worker");
  for (std::string label : {"new", "canary"}) {
    s.identities[sha256Hex(label)] = {"worker", label};
    worker.versions[label] = {sha256Hex(label), 2};
    s.objects["a"].push_back({{"a", CodeKey::DEFINITION, sha256Hex(label)}, label});
    s.children[label] = {{"a", CodeKey::PACKAGE, sha256Hex("shared")}};
  }
  worker.active = ManifestPointer{"new", sha256Hex("new"), {}};
  s.objects["a"].push_back({{"a", CodeKey::PACKAGE, sha256Hex("shared")}, "shared"});
  s.children["shared"] = {{"a", CodeKey::MODULE, sha256Hex("absent")}};
  s.errors.insert("code:a");
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  check(errors.messages.empty(), "transport failure reported a missing version");
  s.errors.clear();
  s.objects["a"].back().bytes = "corrupt";
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  check(errors.messages.empty(), "bad hash reported a missing version");
  s.objects["a"].back().bytes = "shared";
  s.errors.insert("decode:shared");
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  check(errors.messages.empty(), "decode failure reported a missing version");
  s.errors.clear();
  // A decoder failure on an independent root must not suppress reports
  // for the two versions with a confirmed missing module.
  s.errors.insert("decode:good");
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  s.errors.clear();
  check(errors.messages.find("a/worker@new") != std::string::npos &&
      errors.messages.find("a/worker@canary") != std::string::npos &&
      errors.messages.find("stable") == std::string::npos, "wrong versions named for missing module");
  check(expect(f.route("base.test", "/a"), "a") == old && f.catalog.applied().at(writer) == 1,
      "missing module published a bad version or acknowledged its revision");
  s.objects["a"].push_back({{"a", CodeKey::MODULE, sha256Hex("absent")}, "absent"});
  f.refresh(changed("a", 2));
  expect(f.route("base.test", "/a"), "a", 2);
}

void publication(kj::WaitScope& wait) {
  Errors errors;
  Fixture f(wait);
  auto& s = f.store;
  auto gate = s.delay("read:default");
  auto start = f.catalog.start({{writer, 17}});
  check(!start.poll(wait) && f.catalog.applied() == Cursor{{writer, 17}}, "heads recorded after first read");
  gate->fulfill();
  start.wait(wait);

  auto& worker = s.put("a").workers["app"];
  std::string hash = sha256Hex("definition");
  s.identities[hash] = {"app", "v"};
  worker.versions["v"] = {hash, 1};
  worker.active = ManifestPointer{"v", hash, {}};
  s.errors.insert("code:a");
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  check(errors.messages.empty(), "incomplete read reported a missing version");
  s.errors.clear();
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  check(errors.messages.find("a/app@v") != std::string::npos, "missing definition not reported");
  errors.messages.clear();
  s.children["definition"] = {{"a", CodeKey::PACKAGE, sha256Hex("package")}};
  s.children["package"] = {{"a", CodeKey::MODULE, sha256Hex("code")}, {"a", CodeKey::MODULE, sha256Hex("asset")}};
  s.objects["a"] = {{{"a", CodeKey::DEFINITION, hash}, "definition"}};
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  check(errors.messages.find("a/app@v") != std::string::npos, "missing package not reported");
  check(s.calls["read:a"] == 3 && s.calls["code:a"] == 3, "failed cold load was cached");
  errors.messages.clear();
  s.objects["a"].front().bytes = "corrupt";
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.objects["a"] = {{{"b", CodeKey::DEFINITION, hash}, "definition"}};
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  check(errors.messages.empty(), "invalid definition reported missing");
  s.objects["a"] = {{{"a", CodeKey::DEFINITION, hash}, "definition"},
      {{"a", CodeKey::PACKAGE, sha256Hex("package")}, "package"},
      {{"a", CodeKey::MODULE, sha256Hex("code")}, "code"}};
  s.errors.insert("decode:code");
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.errors.clear();
  check(errors.messages.find("a/app@v") != std::string::npos, "missing sibling asset not reported");
  s.objects["a"].push_back({{"a", CodeKey::MODULE, sha256Hex("asset")}, "asset"});
  s.objects["a"].back().bytes = "corrupt";
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.objects["a"].back().bytes = "asset";
  s.objects["a"].back().key.tenantId = "b";
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.objects["a"].back().key.tenantId = "a";
  s.children["package"].back().tenantId = "b";
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.children["package"].back().tenantId = "a";
  auto old = expect(f.get("a"), "a");
  check(old->content->size() == 4, "verified bytes missing");

  s.put("a", 2);
  s.errors.insert("code:a");
  rejects(f.catalog.refresh(changed("a", 2, 18)), wait);
  check(f.catalog.applied().at(writer) == 17 && expect(f.get("a"), "a") == old, "failed load acknowledged");
  s.errors.clear();
  auto code = s.delay("code:a");
  auto updating = f.catalog.refresh(changed("a", 2, 18));
  check(!updating.poll(wait) && f.catalog.applied().at(writer) == 17, "progress before publication");
  s.put("a", 3);
  f.refresh(changed("a", 3, 19));
  code->fulfill();
  updating.wait(wait);
  expect(f.get("a"), "a", 3);
  check(old->manifest.revision == 1 && f.catalog.applied().at(writer) == 19, "late reply regressed progress");
  s.tenants.at("a").erase(3);  // stale source reply
  rejects(f.catalog.refresh(changed("a", 3, 20)), wait);
  expect(f.get("a"), "a", 3);
  s.put("a", 4).status = "deleting";
  f.refresh(changed("a", 4, 20));
  error(f.get("a"), LookupError::NOT_FOUND);
  check(f.catalog.loadedIds() == std::vector<std::string>{"default"}, "deleting tenant still resident");
}

void registrations(kj::WaitScope& wait) {
  Errors errors;
  Fixture f(wait);
  auto& s = f.store;
  const std::string cls(64, 'a'), db(64, 'b'), restoring(64, 'c');
  auto& manifest = s.put("app");
  manifest.workers["worker"].namespaces["Counter"] = {cls, 1, "active", 1024};
  manifest.databases["data"] = {{db, 1, "active", 1}, std::nullopt};
  manifest.databases["copy"] = {{restoring, 1, "restoring", 1},
      RestoreIntent{"Restore-00000001", db, int64_t{1234},
          {databaseRootId(db), 0, 8, 0x8000000000000063ull, std::string(64, 'e')}}};
  f.start();
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  s.registrations[cls] = {cls, "other", NamespaceRegistration::CLASS, 1024, 1};
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  s.registrations[cls].tenantId = "app";
  s.registrations[db] = {db, "other", NamespaceRegistration::DATABASE, 1, 1};
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  s.registrations[db].tenantId = "app";
  s.registrations[db].namespaceId = cls;
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  s.registrations[db].namespaceId = db;
  s.registrations[db].shards = 2;
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  s.registrations[db].shards = 1;
  s.registrations[db].kind = NamespaceRegistration::CLASS;
  error(f.get("app"), LookupError::STORAGE_UNAVAILABLE);
  s.registrations[db].kind = NamespaceRegistration::DATABASE;
  check(!s.calls["code:app"], "continued after a bad registration");

  auto gate = s.delay("registration:" + db);
  auto first = f.catalog.byId("app");
  check(!first.poll(wait), "database registration not checked");
  s.registrations.erase(db);
  s.put("app", 2).databases.at("data").status = "deleting";
  f.refresh({{{writer, 2}}, {Change{{}, {db}, {}}}, false});
  gate->fulfill();
  auto held = expect(first.wait(wait), "app", 2);
  check(held->manifest.databases.at("data").status == "deleting", "late registration reactivated database");
  auto calls = s.total;
  s.registrations.erase(cls);
  s.put("app", 3).workers.at("worker").namespaces.clear();
  f.refresh({{{writer, 3}}, {Change{{}, {cls}, {}}}, false});
  expect(f.get("app"), "app", 3);
  check(s.total == calls + 2 && !s.calls["registration:" + restoring] && s.calls["read:default"] == 1,
      "checked an inactive namespace or unrelated tenant");
}

void gapInvalidation(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("a", "owned.test", "/");
  s.put("a").hostnames["owned.test"] = {"one", 1};
  s.claim("a", "owned.test", "one");
  const std::string ns(64, 'a');
  s.put("a").databases["db"] = {{ns, 1, "active", 1}, std::nullopt};
  s.registrations[ns] = {ns, "a", NamespaceRegistration::DATABASE, 1, 1};
  f.start();
  auto old = expect(f.route("owned.test", "/"), "a");
  error(f.route("empty.test", "/"), LookupError::NOT_FOUND);
  auto gate = s.delay("read:a");
  auto gap = f.catalog.refresh({{{writer, 10}}, {}, true});
  check(!gap.poll(wait), "gap did not check the resident");
  for (std::string host : {"owned.test", "empty.test"}) {
    s.errors.insert("claim:" + host);
    error(f.route(host, "/"), LookupError::STORAGE_UNAVAILABLE);
    s.errors.clear();
  }
  check(old->verified.size() == 1 && expect(f.get("a"), "a")->verified.empty(),
      "gap retained a cached proof or changed a held snapshot");
  s.errors.insert("registration:" + ns);
  gate->fulfill();
  rejects(kj::mv(gap), wait);
  check(f.catalog.applied() == Cursor{{writer, 1}} && s.calls["registration:" + ns] == 2,
      "gap skipped an active registration or acknowledged its failure");
  s.errors.clear();
  f.refresh({{{writer, 10}}, {}, true});
  expect(f.route("owned.test", "/"), "a");
  check(f.catalog.applied() == Cursor{{writer, 10}} && s.calls["registration:" + ns] == 3,
      "recovery omitted a resident registration");
}

void reconciliation(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  f.start();
  s.put("a");
  auto gate = s.delay("read:a");
  auto one = f.catalog.byId("a");
  auto two = f.catalog.byId("a");
  check(!one.poll(wait) && !two.poll(wait) && s.calls["read:a"] == 1, "cold reads not shared");
  s.put("a", 2);
  s.put("cold");
  auto batch = changed("a", 2);
  batch.entries.front().revisions["cold"] = 1;
  f.refresh(batch);
  gate->fulfill();
  auto current = expect(one.wait(wait), "a", 2);
  check(expect(two.wait(wait), "a", 2) == current && s.calls["read:a"] == 2, "load race not reconciled");
  check(s.calls["read:cold"] == 0, "loaded unrelated tenant");
  error(f.get("later"), LookupError::NOT_FOUND);
  s.put("later");
  s.put("a", 3);
  auto before = s.total;
  f.refresh({{{writer, 50}, {otherWriter, 8}}, {}, true});
  // One manifest each, and content only for the edited tenant.
  check(s.total == before + 3 && s.calls["read:cold"] == 0, "gap did not recheck exactly the resident set");
  check(f.catalog.applied() == Cursor{{writer, 50}, {otherWriter, 8}}, "lost a writer");
  expect(f.get("a"), "a", 3);
  expect(f.get("later"), "later");
  before = s.total;
  s.now = 199;
  f.catalog.recheckDue().wait(wait);
  check(s.total == before, "premature periodic read");
  s.put("a", 4);
  s.now = 200;
  f.catalog.recheckDue().wait(wait);
  check(s.total == before + 4 && s.calls["read:cold"] == 0, "wrong periodic read set");
  expect(f.get("a"), "a", 4);
  f.catalog.recheckDue().wait(wait);
  check(s.total == before + 4, "periodic check not rescheduled");
}
void failedBatch(kj::WaitScope& wait) {
  Fixture f(wait, {6 * 4096, 8, 100, 100, 1000, 200});
  auto& s = f.store;
  f.catalog.start({{writer, 17}}).wait(wait);
  for (auto id : {"a", "b", "other", "untouched"}) {
    s.put(id);
    expect(f.get(id), id);
  }
  s.put("a", 2);
  s.errors.insert("code:a");
  rejects(f.catalog.refresh(changed("a", 2, 18)), wait);
  expect(f.get("a"), "a");
  check(f.catalog.applied().at(writer) == 17, "reported failed entry");

  s.put("other", 2);
  f.refresh({{{writer, 17}, {otherWriter, 1}}, {Change{{{"other", 2}}, {}, {}}}, false, {{otherWriter, 1}}});
  expect(f.get("other"), "other", 2);
  check(f.catalog.applied() == Cursor{{writer, 17}, {otherWriter, 1}} && s.calls["read:a"] == 2,
      "independent writer retried another writer's failed entry");

  // Changes has no lower bound. A caller can supply the next batch alone.
  s.errors.clear();
  s.put("b", 2);
  f.refresh(changed("b", 2, 19));
  check(f.catalog.applied().at(writer) == 19 && s.calls["read:a"] == 3, "writer skipped failed tenant");
  expect(f.get("a"), "a", 2);
  expect(f.get("b"), "b", 2);
  f.refresh(changed("b", 2, 20));
  check(s.calls["read:a"] == 3 && s.calls["read:untouched"] == 1 && s.calls["read:default"] == 1,
      "recovery did not retire or rechecked unrelated tenants");

  // The later batch can finish even before the earlier failure arrives.
  s.put("a", 3);
  s.errors.insert("code:a");
  auto gate = s.delay("code:a");
  auto earlier = f.catalog.refresh(changed("a", 3, 21));
  check(!earlier.poll(wait), "expected a suspended refresh");
  s.put("b", 3);
  f.refresh(changed("b", 3, 22));
  expect(f.get("b"), "b", 3);
  gate->fulfill();
  rejects(kj::mv(earlier), wait);
  s.errors.clear();
  check(f.catalog.applied().at(writer) == 20, "overlap skipped earlier failure");
  s.tenants.at("a").erase(3);
  rejects(f.catalog.refresh(changed("b", 3, 23)), wait);
  check(f.catalog.applied().at(writer) == 20, "retry forgot the minimum revision");
  s.put("a", 3);
  f.refresh(changed("b", 3, 23));
  expect(f.get("a"), "a", 3);
  check(f.catalog.applied().at(writer) == 23, "failed batch never recovered");
}

void retireWriters(kj::WaitScope& wait) {
  Fixture f(wait);
  const auto a = writer, b = otherWriter, c = "0000000000000003";
  f.catalog.start({{a, 7}, {b, 2}, {c, 4}}).wait(wait);
  Cursor live{{a, 7}, {c, 4}};
  f.refresh({f.catalog.applied(), {}, true});
  check(f.catalog.applied().contains(b), "timer retired a writer");
  f.refresh({f.catalog.applied(), {}, true, {}, live});
  check(f.catalog.applied() == live, "discovery retained b's unchanged cursor");

  for (uint64_t i = 10; i < 110; ++i) {
    auto id = std::format("{:016x}", i);
    Cursor next{{id, 1}};
    f.refresh({next, {}, true, {}, next});
    check(f.catalog.applied() == next, "writer turnover grew the cursor");
  }
  f.refresh({{}, {}, true, {}, Cursor{}});
  check(f.catalog.applied().empty(), "empty discovery kept a writer");
}

void exactDuringAbsence(kj::WaitScope& wait) {
  // LIST captured the empty prefix before entry 8 arrived. Its reply
  // and the exact GET can complete in either order in this delivery.
  struct Replies final: ChangeBucket {
    kj::Promise<ObjectListingPage>& listed;
    kj::Promise<std::optional<std::string>>& got;
    Replies(kj::Promise<ObjectListingPage>& listed, kj::Promise<std::optional<std::string>>& got)
        : listed(listed), got(got) {}
    kj::Promise<bool> createOnce(std::string, std::string) override { KJ_UNREACHABLE; }
    kj::Promise<void> remove(std::string) override { KJ_UNREACHABLE; }
    kj::Promise<ObjectListingPage> listPage(std::string p, uint32_t, std::string, std::string) override {
      check(p == changesPrefix(), "wrong discovery prefix");
      return kj::mv(listed);
    }
    kj::Promise<std::optional<std::string>> read(std::string name) override {
      check(name == key(ChangeKey{writer, 8}), "wrong exact position");
      return kj::mv(got);
    }
  };
  for (bool listingFirst: {false, true}) {
    Fixture f(wait);
    f.catalog.start({{writer, 7}}).wait(wait);
    auto& s = f.store;
    s.errors.insert("read:default");
    rejects(f.catalog.refresh({{}, {}, true, {}, Cursor{}}), wait);
    check(f.catalog.applied() == Cursor{{writer, 7}}, "failed recheck retired a writer");
    s.errors.clear();
    auto listed = kj::newPromiseAndFulfiller<ObjectListingPage>();
    auto got = kj::newPromiseAndFulfiller<std::optional<std::string>>();
    Replies replies(listed.promise, got.promise);
    PagedChangeStore store(replies, 1);
    auto listing = store.heads();
    auto read = store.read({writer, 8});
    auto reply = [&] { got.fulfiller->fulfill(encodeChange(Change{{{"cold", 1}}, {}, {}})); };
    if (listingFirst) {
      listed.fulfiller->fulfill({});
      check(listing.poll(wait) && !read.poll(wait), "GET did not wait for LIST");
      reply();
    } else {
      reply();
      check(read.poll(wait) && !listing.poll(wait), "LIST did not wait for GET");
      listed.fulfiller->fulfill({});
    }
    f.refresh({{{writer, 8}}, {read.wait(wait).value()}, true, {{writer, 8}}, listing.wait(wait)});
    check(f.catalog.applied() == Cursor{{writer, 8}}, "second absence lost the exact advance");
    f.refresh({{}, {}, true, {}, Cursor{}});
    check(f.catalog.applied().empty(), "exact advance outlived the next discovery");
  }
}

void retireRetries(kj::WaitScope& wait) {
  Fixture f(wait);
  f.catalog.start({}).wait(wait);
  auto& s = f.store;
  s.put("a");
  expect(f.get("a"), "a");
  s.put("a", 2);
  s.errors.insert("code:a");
  rejects(f.catalog.refresh(changed("a", 2, 1)), wait);
  s.errors.clear();
  s.tenants.at("a").erase(2);
  f.refresh({{}, {}, true, {}, Cursor{{writer, 2}}});
  check(f.catalog.applied().empty(), "listing credited a failed first refresh");
  rejects(f.catalog.refresh(changed("cold", 1, 2)), wait);
  f.refresh({{}, {}, true, {}, Cursor{}});
  auto reads = s.calls["read:a"];
  f.refresh(changed("cold", 1, 3));
  check(s.calls["read:a"] == reads && f.catalog.applied() == Cursor{{writer, 3}},
      "retired retry floor survived rediscovery");
}

void busyRetirement(kj::WaitScope& wait) {
  for (bool reappears: {false, true}) {
    Fixture f(wait);
    auto& s = f.store;
    f.start();
    s.put("a");
    expect(f.get("a"), "a");
    s.put("a", 2);
    auto gate = s.delay("read:a");
    auto retirement = f.catalog.refresh({{}, {}, true, {}, Cursor{}});
    check(!retirement.poll(wait), "retirement did not start a full recheck");
    auto reads = s.calls["read:default"];
    for (uint64_t n = 1; n <= 16; ++n) {
      Cursor heads{{otherWriter, n}};
      if (reappears) heads[writer] = 9;
      auto next = f.catalog.refresh({{{otherWriter, n}}, {Change{{{"cold", n}}, {}, {}}},
          false, {{otherWriter, n}}, heads});
      check(next.poll(wait), "ordinary discovery restarted a busy retirement");
      next.wait(wait);
      check(f.catalog.applied().at(otherWriter) == n, "unrelated writer waited behind retirement");
    }
    gate->fulfill();
    retirement.wait(wait);
    expect(f.get("a"), "a", 2);
    check(s.calls["read:a"] == 2 && s.calls["read:default"] == reads, "resident read restarted");
    Cursor expected{{otherWriter, 16}};
    if (reappears) expected[writer] = 1;
    check(f.catalog.applied() == expected, "late retirement ignored the latest writer set");
  }
}

void lateAfterRetirement(kj::WaitScope& wait) {
  for (bool returns: {false, true}) {
    Fixture f(wait);
    f.start();
    auto& s = f.store;
    s.put("a");
    expect(f.get("a"), "a");
    s.put("a", 2);
    auto gate = s.delay("code:a");
    auto old = f.catalog.refresh(changed("a", 2, 8));
    check(!old.poll(wait), "old delivery did not wait");
    f.catalog.evict();
    f.refresh({{}, {}, true, {}, Cursor{}});
    if (returns) f.refresh(changed("cold", 1, 9));
    gate->fulfill();
    old.wait(wait);
    check(f.catalog.applied() == (returns ? Cursor{{writer, 9}} : Cursor{}),
        "late completion revived or rewound a writer");
  }
}

void independentWriters(kj::WaitScope& wait) {
  for (bool delayFailure : {true, false}) {
    Fixture f(wait);
    auto& s = f.store;
    f.start();
    for (auto id : {"a", "b"}) {
      s.put(id);
      expect(f.get(id), id);
      s.put(id, 2);
    }
    // Entry order is deliberately opposite to cursor order.
    Changes batch{{{writer, 2}, {otherWriter, 1}},
        {Change{{{"b", 2}}, {}, {}}, Change{{{"a", 2}}, {}, {}}}, false,
        {{otherWriter, 1}, {writer, 2}}};
    s.errors.insert("code:a");
    auto gate = s.delay(delayFailure ? "code:a" : "code:b");
    auto applying = f.catalog.refresh(batch);
    check(!applying.poll(wait), "mixed batch abandoned a pending writer");
    if (delayFailure)
      check(f.catalog.applied() == Cursor{{writer, 1}, {otherWriter, 1}}, "healthy writer waited for A");
    gate->fulfill();
    rejects(kj::mv(applying), wait);
    check(f.catalog.applied() == Cursor{{writer, 1}, {otherWriter, 1}}, "mixed batch coupled progress");
    expect(f.get("a"), "a");
    expect(f.get("b"), "b", 2);

    auto reads = s.calls["read:a"];
    s.put("b", 3);
    f.refresh({{{otherWriter, 2}}, {Change{{{"b", 3}}, {}, {}}}, false, {{otherWriter, 2}}});
    expect(f.get("b"), "b", 3);
    check(s.calls["read:a"] == reads && f.catalog.applied() == Cursor{{writer, 1}, {otherWriter, 2}},
        "B's writer inherited A's retry");
    s.errors.clear();
    f.refresh(changed("cold", 1, 3));
    expect(f.get("a"), "a", 2);
    check(s.calls["read:a"] == reads + 1 && f.catalog.applied() == Cursor{{writer, 3}, {otherWriter, 2}},
        "A's writer lost its own retry");
  }
}

void missingAttribution(kj::WaitScope& wait) {
  Fixture f(wait);
  f.store.put("a");
  f.start();
  expect(f.get("a"), "a");
  auto before = f.store.total;
  Changes batch{{{writer, 2}, {otherWriter, 1}}, {Change{{{"a", 1}}, {}, {}}}, false};
  rejects(f.catalog.refresh(batch), wait);
  batch.entryKeys = {{otherWriter, 2}};
  rejects(f.catalog.refresh(batch), wait);
  check(f.store.total == before && f.catalog.applied() == Cursor{{writer, 1}}, "guessed a change writer");
}

void overlap(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  f.start();
  s.put("a");
  s.put("b");
  auto gate = s.delay("read:a");
  std::optional<kj::Promise<Lookup>> first(f.catalog.byId("a"));
  auto second = f.catalog.byId("a");
  check(!second.poll(wait), "second load did not join the first");
  first.reset();
  auto third = f.catalog.byId("a");
  check(!third.poll(wait) && s.calls["read:a"] == 1, "canceled leader dropped the shared load");
  gate->fulfill();
  check(expect(second.wait(wait), "a") == expect(third.wait(wait), "a"), "shared load split after cancellation");
  expect(f.get("b"), "b");
  s.put("a", 2);
  s.put("b", 2);
  auto delayed = s.delay("code:a");
  auto earlier = f.catalog.refresh(changed("a", 2, 2));
  check(!earlier.poll(wait), "refresh was not delayed");
  f.refresh(changed("b", 2, 3));
  f.refresh({{{otherWriter, 1}}, {}, false});
  check(f.catalog.applied() == Cursor{{writer, 1}, {otherWriter, 1}}, "cursor jumped a pending batch");
  f.catalog.evict();
  delayed->fulfill();
  earlier.wait(wait);
  check(f.catalog.applied().at(writer) == 3, "finished batch lost its progress");
  check(f.catalog.loadedIds() == std::vector<std::string>{"b", "default"}, "refresh undid an eviction");

  // Invalidate a cold read while content is outstanding and cursor history
  // has disappeared. No surviving entry identifies the tenant.
  auto code = s.delay("code:a");
  auto cold = f.catalog.byId("a");
  check(!cold.poll(wait), "cold load did not stop at content");
  s.deleted.insert("a");
  f.refresh({{{writer, 50}}, {}, true});
  code->fulfill();
  error(cold.wait(wait), LookupError::NOT_FOUND);
  error(f.get("a"), LookupError::NOT_FOUND);
  check(f.catalog.applied().at(writer) == 50, "gap lost its new head");
}

// These entries carry no tenant revision. The affected writer cannot
// advance past an old first load while a different writer can still apply.
void invalidationProgress(kj::WaitScope& wait) {
  for (bool claimOnly : {true, false}) {
    Fixture f(wait);
    auto& s = f.store;
    const std::string ns(64, 'd');
    s.put("a").hostnames["site.test"] = {"old", 1};
    s.claim("a", "site.test", "old");
    s.put("a").databases["db"] = {{ns, 1, "active", 1024}, std::nullopt};
    s.registrations[ns] = {ns, "a", NamespaceRegistration::DATABASE, 1024, 1};
    s.put("b");
    s.put("cold");
    f.start();
    expect(f.get("b"), "b");
    auto late = s.delay("code:a");
    auto first = f.catalog.byId("a");
    check(!first.poll(wait), "first load did not suspend after validation");

    Change entry;
    auto& next = s.put("a", 2);
    if (claimOnly) {
      next.hostnames.clear();
      s.put("cold").hostnames["site.test"] = {"new", 2};
      s.claim("cold", "site.test");
      entry.claimedHostnames.push_back("site.test");
    } else {
      next.databases.at("db").status = "deleting";
      s.registrations.erase(ns);
      entry.deletedNamespaces.push_back(ns);
    }
    auto latest = s.delay("read:a");
    auto applying = f.catalog.refresh({{{writer, 2}}, {entry}, false});
    check(!applying.poll(wait), "advanced past an unresolved invalidation");
    s.put("b", 2);
    f.refresh({{{otherWriter, 1}}, {Change{{{"b", 2}}, {}, {}}}, false});
    expect(f.get("b"), "b", 2);
    late->fulfill();
    check(!first.poll(wait) && f.catalog.applied() == Cursor{{writer, 1}, {otherWriter, 1}},
        "old answer escaped the invalidation or progress blocked both writers");
    latest->fulfill();
    applying.wait(wait);
    auto current = expect(first.wait(wait), "a", 2);
    check(f.catalog.applied() == Cursor{{writer, 2}, {otherWriter, 1}} && !s.calls["read:cold"],
        "incorrect invalidation progress or loaded an unrelated tenant");
    if (claimOnly) check(current->verified.empty(), "late load restored an owner");
    else check(current->manifest.databases.at("db").status == "deleting", "late load restored a database");
  }
}

void lateChanges(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("app", "*", "/app");
  s.route("holder", "site.test", "/");
  s.put("holder").hostnames["site.test"] = {"new", 1};
  f.start();
  auto gate = s.delay("code:app");
  auto request = f.catalog.route("site.test", "/app");
  check(!request.poll(wait), "fallback was not pending");
  s.claim("holder", "site.test");
  f.refresh(claimed("site.test"));
  gate->fulfill();
  expect(request.wait(wait), "holder");
  check(s.candidates == std::vector<std::string>{"holder"}, "used an obsolete fallback");
  s.errors.insert("claim:site.test");
  s.errors.insert("read:holder");
  expect(f.route("site.test", "/app"), "holder");

  Fixture full(wait, {2 * 4096, 0, 0, 10, 10, 100});
  full.store.put("a");
  full.store.put("b");
  full.start();
  auto a = expect(full.get("a"), "a");
  auto slow = full.store.delay("code:b");
  auto b = full.catalog.byId("b");
  check(!b.poll(wait), "could not pause admission");
  full.catalog.pin(a);
  slow->fulfill();
  error(b.wait(wait), LookupError::CACHE_FULL);
  check(full.catalog.loadedIds() == std::vector<std::string>{"a", "default"}, "pin lost at publication");
  full.catalog.unpin("a");
  expect(full.get("b"), "b");
}

// Enumerate schedules with a real suspended read. A second request can
// join it, hit the installed result, or start after removal. The two shard
// releases are ordered, but eviction is free to land on either side.
void schedules(kj::WaitScope& wait) {
  enum Event { FIRST, SECOND, EVICT, ACQUIRE, DROP_ONE, DROP_LAST, DELETE_ID, REPLY };
  std::array events{FIRST, SECOND, EVICT, ACQUIRE, DROP_ONE, DROP_LAST, DELETE_ID, REPLY};
  unsigned tested = 0;
  do {
    auto before = [&](Event a, Event b) { return std::ranges::find(events, a) < std::ranges::find(events, b); };
    if (!before(FIRST, SECOND) || !before(FIRST, REPLY) || !before(FIRST, DELETE_ID) ||
        !before(ACQUIRE, DROP_ONE) || !before(DROP_ONE, DROP_LAST)) continue;
    Fixture f(wait);
    auto& s = f.store;
    s.put("owned");
    s.put("a");
    f.start();
    auto late = s.delay("read:a");
    std::optional<kj::Promise<Lookup>> one, two;
    unsigned pins = 0;
    bool deleted = false, replied = false;
    auto contains = [&](const std::string& id) {
      auto ids = f.catalog.loadedIds();
      return std::ranges::find(ids, id) != ids.end();
    };
    for (auto event : events) {
      auto calls = s.total;
      switch (event) {
        case FIRST:
          one.emplace(f.catalog.byId("a"));
          check(!one->poll(wait) && s.total == calls + 1, "first load did not stop at read");
          break;
        case SECOND:
          two.emplace(f.catalog.byId("a"));
          if (!deleted && !replied) {
            check(!two->poll(wait) && s.total == calls, "second request raced the shared load");
          } else {
            if (deleted) error(two->wait(wait), LookupError::NOT_FOUND);
            else expect(two->wait(wait), "a");
            two.reset();
          }
          break;
        case EVICT:
          f.catalog.evict();
          check(s.total == calls, "eviction read storage");
          break;
        case ACQUIRE: {
          auto owned = expect(f.get("owned"), "owned");
          f.catalog.pin(owned);
          f.catalog.pin(owned);
          pins = 2;
          break;
        }
        case DROP_ONE:
        case DROP_LAST:
          f.catalog.unpin("owned");
          --pins;
          break;
        case DELETE_ID: {
          deleted = true;
          s.deleted.insert("a");
          auto needed = contains("a") || !replied;
          f.refresh(changed("a", 2));
          check(s.total == calls + needed, "deletion read outside the affected set");
          break;
        }
        case REPLY:
          late->fulfill();
          replied = true;
          for (auto* request : {&one, &two}) {
            if (!*request) continue;
            if (deleted) error((*request)->wait(wait), LookupError::NOT_FOUND);
            else expect((*request)->wait(wait), "a");
          }
          break;
      }
      check(contains("default") && (!pins || contains("owned")), "eviction while owned");
      check(!deleted || !contains("a"), "stale completion resurrected tenant");
    }
    error(f.get("a"), LookupError::NOT_FOUND);
    ++tested;
  } while (std::next_permutation(events.begin(), events.end()));
  check(tested == 1680, "incomplete load schedules");
}

// A miss can finish before the claim, race it, or start after it. With a
// preloaded pending pair, claiming the host changes no manifest revision.
void claimSchedules(kj::WaitScope& wait) {
  enum Event { START, JOIN, CLAIM, REPLY };
  for (bool warm : {false, true}) {
    std::array events{START, JOIN, CLAIM, REPLY};
    unsigned tested = 0;
    do {
      auto start = std::ranges::find(events, START);
      if (start > std::ranges::find(events, JOIN) || start > std::ranges::find(events, REPLY)) continue;
      Fixture f(wait);
      auto& s = f.store;
      s.route("app", "site.test", "/");
      s.tenants.at("app").at(1).hostnames["site.test"] = {"new", 1};
      f.start();
      if (warm) expect(f.get("app"), "app");
      kj::Own<kj::PromiseFulfiller<void>> late;
      std::optional<kj::Promise<Lookup>> one, two;
      bool claimedAlready = false, replied = false;
      for (auto event : events) {
        switch (event) {
          case START:
            if (!claimedAlready) late = s.delay("claim:site.test");
            one.emplace(f.catalog.route("site.test", "/"));
            if (!claimedAlready) check(!one->poll(wait), "miss did not stop before claim");
            break;
          case JOIN: {
            auto calls = s.total;
            two.emplace(f.catalog.route("site.test", "/"));
            if (!claimedAlready && !replied) {
              check(!two->poll(wait) && s.total == calls, "claim reads not shared");
            } else {
              if (claimedAlready) expect(two->wait(wait), "app");
              else error(two->wait(wait), LookupError::NOT_FOUND);
              two.reset();
            }
            break;
          }
          case CLAIM:
            s.claim("app", "site.test");
            f.refresh(claimed("site.test"));
            claimedAlready = true;
            break;
          case REPLY:
            if (late) late->fulfill();
            for (auto* request : {&one, &two}) {
              if (!*request) continue;
              if (claimedAlready) expect((*request)->wait(wait), "app");
              else error((*request)->wait(wait), LookupError::NOT_FOUND);
            }
            replied = true;
            break;
        }
      }
      expect(f.route("site.test", "/"), "app");
      auto calls = s.total;
      expect(f.route("site.test", "/"), "app");
      auto arrival = std::ranges::find(events, CLAIM);
      bool probing = warm && start < arrival && arrival < std::ranges::find(events, REPLY);
      check(s.total == calls && s.calls["read:app"] == 1u + 2u * warm + probing &&
          s.calls["code:app"] == 1u, "owner not installed exactly once");
      ++tested;
    } while (std::next_permutation(events.begin(), events.end()));
    check(tested == 8, "incomplete claim schedules");
  }
}
void coldBounds(kj::WaitScope& wait) {
  for (auto available : {false, true}) {
    Fixture f(wait);
    if (available) f.store.errors.insert("read:default");
    else f.store.tenants.erase("default");
    rejects(f.catalog.start({}), wait);
    check(f.catalog.loadedIds().empty(), "started without default");
  }
  Fixture f(wait, {10 * 1024, 1, 10, 1, 10, 0});
  auto& s = f.store;
  f.start();
  s.route("one", "site.test", "/");
  s.put("one").hostnames["site.test"] = {"new", 1};
  s.claim("one", "site.test");
  expect(f.route("site.test", "/"), "one");
  auto before = s.total;
  error(f.get("new"), LookupError::MISS_LIMIT);
  check(s.total == before, "one route spent more than its reservation");
  s.now += 10;
  s.route("two", "*", "/two");
  expect(f.route("empty.test", "/two"), "two");
  s.now += 10;
  error(f.get("lost"), LookupError::NOT_FOUND);
  s.now += 10;
  error(f.route("empty.test", "/"), LookupError::NOT_FOUND);
  check(s.calls["claim:empty.test"] == 2, "host miss survived expiry");
  before = s.total;
  f.catalog.recheckDue().wait(wait);
  check(s.total > before, "zero recheck interval did not recheck");
  Fixture none(wait, {2 * 4096, 0, 0, 0, 1, 1});
  none.start();
  before = none.store.total;
  error(none.get("a"), LookupError::MISS_LIMIT);
  error(none.route("h.test", "/a"), LookupError::MISS_LIMIT);
  check(none.store.total == before, "zero miss allowance read storage");

  Fixture fifo(wait, {2 * 4096, 2, 20, 50, 100, 100});
  fifo.start();
  error(fifo.route("old.test", "/"), LookupError::NOT_FOUND);
  error(fifo.get("a"), LookupError::NOT_FOUND);
  error(fifo.get("b"), LookupError::NOT_FOUND);
  error(fifo.route("old.test", "/"), LookupError::NOT_FOUND);
  error(fifo.get("a"), LookupError::NOT_FOUND);
  check(fifo.store.calls["claim:old.test"] == 2 && fifo.store.calls["read:a"] == 2,
      "host and id misses did not share FIFO capacity");
  fifo.store.now = 19;
  error(fifo.route("old.test", "/"), LookupError::NOT_FOUND);
  check(fifo.store.calls["claim:old.test"] == 2, "host miss expired early");
  fifo.store.now = 20;
  error(fifo.route("old.test", "/"), LookupError::NOT_FOUND);
  wait.poll();
  check(fifo.store.calls["claim:old.test"] == 3, "host hit extended its TTL");
}

// A request never waits for a second look at a name that nobody owned. The
// look runs beside it and covers the writer that stopped before announcing
// its change. An announced change ends the miss at once.
void oldMisses(kj::WaitScope& wait) {
  for (bool host: {true, false}) {
    // Four lookups for each window of 100 ms. A miss is old after 10 ms.
    Fixture f(wait, {6 * 4096, 8, 10, 4, 100, 1000});
    auto& s = f.store;
    f.start();
    const auto read = std::string(host ? "claim:site.test" : "read:late");
    auto request = [&] { return f.catalog.route(host ? "site.test" : "other", host ? "/" : "/late"); };
    auto answered = [&](const char* what) {
      auto next = request();
      check(next.poll(wait), what);
      error(next.wait(wait), LookupError::NOT_FOUND);
    };
    error(request().wait(wait), LookupError::NOT_FOUND);
    check(s.calls[read] == 1, "wrong first lookup");

    // The store does not answer. Every request does, and one look is under way at most.
    s.now = 10;
    auto gate = s.delay(read);
    answered("waited for the store at an old miss");
    s.now = 25;
    answered("waited for a look under way");
    check(s.calls[read] == 2, "started a second look beside the first");
    gate->fulfill();
    wait.poll();
    answered("lost the miss that was confirmed");
    check(s.calls[read] == 2, "a confirmed miss was looked up at once");

    // The look fails. The miss stays, and the next look waits its turn.
    s.now = 40;
    s.errors.insert(read);
    answered("waited for a failing store");
    wait.poll();
    answered("a failed look ended the miss");
    check(s.calls[read] == 3, "a failed look was repeated at once");
    s.errors.clear();

    // A writer committed and stopped. One request still gets the old answer.
    s.route("late", host ? "site.test" : "*", host ? "/" : "/late");
    if (host) {
      s.put("late").hostnames["site.test"] = {"new", 1};
      s.claim("late", "site.test");
    }
    s.now = 60;
    gate = s.delay(read);
    answered("waited for an unannounced change");
    gate->fulfill();
    wait.poll();
    expect(request().wait(wait), "late");
    check(f.catalog.missRetryAfterMs() == 40, "a look beside a request was free");
  }

  // Without allowance no look starts, and the answer stays.
  Fixture spent(wait, {6 * 4096, 8, 10, 1, 1000, 1000});
  spent.start();
  error(spent.get("a"), LookupError::NOT_FOUND);
  spent.store.now = 500;
  error(spent.get("a"), LookupError::NOT_FOUND);
  wait.poll();
  check(spent.store.calls["read:a"] == 1, "a look exceeded the allowance");
  spent.store.now = 1000;
  error(spent.get("a"), LookupError::NOT_FOUND);
  wait.poll();
  check(spent.store.calls["read:a"] == 2, "no look after the window");

  // Announced: the next request reads the change. So it does after a gap, which may have hidden any name.
  for (auto notice: {claimed("site.test"), Changes{{{writer, 9}}, {}, true}}) {
    Fixture f(wait);
    auto& s = f.store;
    s.route("late", "site.test", "/");
    f.start();
    error(f.route("site.test", "/"), LookupError::NOT_FOUND);
    s.put("late").hostnames["site.test"] = {"new", 1};
    s.claim("late", "site.test");
    f.refresh(std::move(notice));
    expect(f.route("site.test", "/"), "late");
  }

  // The catalog goes while a look is under way.
  {
    Fixture f(wait, {6 * 4096, 8, 10, 4, 100, 1000});
    f.start();
    error(f.get("a"), LookupError::NOT_FOUND);
    f.store.now = 10;
    auto gate = f.store.delay("read:a");
    error(f.get("a"), LookupError::NOT_FOUND);
    wait.poll();
    check(f.store.calls["read:a"] == 2, "no look to cancel");
  }
}

void pendingBounds(kj::WaitScope& wait) {
  Fixture f(wait, {64 * 4096, 0, 0, 10, 10, 100, 2, 2});
  auto& s = f.store;
  f.start();
  for (auto id : {"a", "b", "c"}) s.put(id);
  auto gate = s.delay("code:a");
  std::optional<kj::Promise<Lookup>> a(f.catalog.byId("a"));
  check(!a->poll(wait), "first load did not stall");
  s.now = 10;
  auto gateB = s.delay("code:b");
  auto b = f.catalog.byId("b");
  check(!b.poll(wait), "second load did not stall");
  s.now = 20;
  auto calls = s.total;
  error(f.get("c"), LookupError::CACHE_FULL);
  check(s.total == calls, "new window bypassed pending load capacity");
  a.reset();
  check(!gate->isWaiting(), "last waiter left a pending load alive");
  expect(f.get("c"), "c");
  gateB->fulfill();
  expect(b.wait(wait), "b");
  auto first = s.delay("claim:first.test");
  auto second = s.delay("claim:second.test");
  auto x = f.catalog.route("first.test", "/");
  auto y = f.catalog.route("second.test", "/");
  auto same = f.catalog.route("first.test", "/");
  check(!x.poll(wait) && !y.poll(wait) && !same.poll(wait), "claim waiters did not share");
  s.now = 30;
  calls = s.total;
  error(f.route("third.test", "/"), LookupError::CACHE_FULL);
  check(s.total == calls && s.calls["claim:first.test"] == 1, "unbounded hostname work");
  first->fulfill();
  second->fulfill();
  for (auto request : {&x, &y, &same}) error(request->wait(wait), LookupError::NOT_FOUND);

  // A negative hit finishes the route decision immediately, but the
  // asynchronous recheck still holds a hostname read slot until it ends.
  Fixture misses(wait, {64 * 4096, 8, 10, 10, 10, 100, 2, 2});
  misses.start();
  for (auto host : {"first.test", "second.test"}) error(misses.route(host, "/"), LookupError::NOT_FOUND);
  misses.store.now += 10;
  auto one = misses.store.delay("claim:first.test");
  auto two = misses.store.delay("claim:second.test");
  for (auto host : {"first.test", "second.test"}) error(misses.route(host, "/"), LookupError::NOT_FOUND);
  wait.poll();
  error(misses.route("third.test", "/"), LookupError::CACHE_FULL);
  check(!misses.store.calls["claim:third.test"], "a cold hostname bypassed pending negative rechecks");
  one->fulfill();
  wait.poll();
  error(misses.route("third.test", "/"), LookupError::NOT_FOUND);
  two->fulfill();
  wait.poll();
}

void failedRechecks(kj::WaitScope& wait) {
  for (bool gap : {false, true}) {
    Fixture f(wait);
    auto& s = f.store;
    f.start();
    for (auto id : {"a", "z"}) {
      s.put(id);
      expect(f.get(id), id);
    }
    s.now = 200;
    s.put("z", 2);
    s.errors.insert("read:a");
    auto late = s.delay("read:z");
    auto checkAll = gap ? f.catalog.refresh({{{writer, 12}}, {}, true}) : f.catalog.recheckDue();
    check(!checkAll.poll(wait), "first error canceled a later recheck");
    late->fulfill();
    rejects(kj::mv(checkAll), wait);
    expect(f.get("z"), "z", 2);
    check(f.catalog.applied().at(writer) == 1, "failed recheck advanced cursor");
  }
}

// Learning about the winning claim revokes its predecessor even if the
// winner cannot publish. Check both a resident and an unpublished proof.
void failedWinner(kj::WaitScope& wait) {
  enum Prior { LOADING, RESIDENT, MISS };
  for (auto prior : {LOADING, RESIDENT, MISS}) {
    Fixture f(wait);
    auto& s = f.store;
    s.route("default", "*", "/");
    for (auto id : {"a", "b"}) s.route(id, "site.test", "/");
    if (prior != MISS) {
      s.put("a").hostnames["site.test"] = {"old", 1};
      s.claim("a", "site.test", "old");
    }
    f.start();
    Tenant held;
    kj::Own<kj::PromiseFulfiller<void>> gate;
    std::optional<kj::Promise<Lookup>> old;
    if (prior == LOADING) {
      gate = s.delay("code:a");
      old.emplace(f.catalog.byId("a"));
      check(!old->poll(wait), "older proof did not suspend");
    } else if (prior == RESIDENT) {
      held = expect(f.route("site.test", "/"), "a");
    } else {
      expect(f.route("site.test", "/"), "default");
    }
    if (prior != MISS) s.put("a", 2).hostnames.clear();
    s.put("b").hostnames["site.test"] = {"new", prior == MISS ? 1u : 2u};
    s.claim("b", "site.test");
    s.errors.insert("code:b");
    error(f.get("b"), LookupError::STORAGE_UNAVAILABLE);
    if (held) check(held->verified.size() == 1 && expect(f.get("a"), "a")->verified.empty(),
        "earlier resident still supplied a superseded proof");
    if (old) {
      gate->fulfill();
      check(expect(old->wait(wait), "a", 2)->verified.empty(), "older proof published");
    }
    error(f.route("site.test", "/"), LookupError::STORAGE_UNAVAILABLE);
    s.errors.clear();
    expect(f.route("site.test", "/"), "b");
  }
}

// The hostname probe has queued A with a supplied pair, but its deferred
// ID read has not started yet. A second caller can keep that fork alive.
void queuedProof(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  for (auto id : {"a", "b"}) s.route(id, "site.test", "/");
  s.put("a").hostnames["site.test"] = {"old", 1};
  s.claim("a", "site.test", "old");
  f.start();
  auto manifest = s.delay("read:a");
  std::optional<kj::Promise<Lookup>> host(f.catalog.route("site.test", "/"));
  check(!host->poll(wait), "old manifest did not suspend");
  s.put("a", 2).hostnames.clear();
  s.put("b").hostnames["site.test"] = {"new", 2};
  s.claim("b", "site.test");
  auto claim = s.delay("claim:site.test");
  auto winner = f.catalog.byId("b");
  check(!winner.poll(wait) && s.calls["claim:site.test"] == 2, "winner did not reach claim");
  manifest->fulfill();
  kj::evalLater([] {}).wait(wait);
  auto follower = f.catalog.byId("a");
  // B reads its manifest again after observing the winning claim.
  // Cancel H right there, before a retry can see B a second time.
  bool queued = false;
  s.afterRead = [&](uint64_t) {
    if (host && s.manifestReads.back() == key(ManifestKey{"b", 1})) {
      queued = !s.calls["code:a"] && s.calls["read:a"] == 1;
      host.reset();
    }
  };
  s.errors.insert("code:b");
  claim->fulfill();
  error(winner.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  s.afterRead = {};
  check(queued && s.calls["code:b"] == 1 && s.calls["claim:site.test"] == 2, "missed the queued ID load");
  check(expect(follower.wait(wait), "a", 2)->verified.empty(), "queued proof survived its successor");
  check(s.calls["read:a"] == 2 && expect(f.get("a"), "a", 2)->verified.empty(), "stale ID cache");
  error(f.route("site.test", "/"), LookupError::STORAGE_UNAVAILABLE);
}

// The final deletion check takes precedence over a revision observed
// through a different lookup while the listing was in flight.
void deletionWithMinimum(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("a", "live.test", "/");
  s.put("a").hostnames["former.test"] = {"old", 1};
  s.claim("a", "former.test", "old");
  f.start();
  auto listing = s.delay("list:a");
  auto old = f.catalog.route("former.test", "/");
  check(!old.poll(wait), "former hostname listing did not suspend");
  auto& current = s.put("a", 2);
  current.hostnames.clear();
  current.hostnames["live.test"] = {"new", 1};
  s.claim("a", "live.test");
  auto held = expect(f.get("a"), "a", 2);
  expect(f.route("live.test", "/"), "a", 2);
  s.deleted.insert("a");
  s.errors.insert("claim:former.test");
  listing->fulfill();
  error(old.wait(wait), LookupError::NOT_FOUND);
  check(s.calls["claim:former.test"] == 1, "retried a confirmed deletion");
  error(f.get("a"), LookupError::NOT_FOUND);
  error(f.route("live.test", "/"), LookupError::NOT_FOUND);
  check(held->verified.size() == 1, "changed an already selected snapshot");
}

// A lost the race for the slot and stopped before removing its pair.
// Its rechecks can raise a floor but cannot cancel an equal claim read.
void winningClaimDuringRecheck(kj::WaitScope& wait) {
  enum Reply { CURRENT, MISSING, OLDER };
  for (auto reply : {CURRENT, MISSING, OLDER}) {
    Fixture f(wait);
    auto& s = f.store;
    auto slot = reply == OLDER ? 2u : 1u;
    if (reply == OLDER) {
      s.put("former").hostnames["site.test"] = {"old", 1};
      s.claim("former", "site.test", "old");
      s.put("former", 2).hostnames.clear();
    }
    s.put("a").hostnames["site.test"] = {"loser", slot};
    s.route("b", "site.test", "/");
    s.put("b").hostnames["site.test"] = {"new", slot};
    f.start();
    expect(f.get("a"), "a");
    if (reply == CURRENT) s.claim("b", "site.test");
    auto gate = s.delay("claim:site.test");
    auto request = f.catalog.route("site.test", "/");
    check(!request.poll(wait), "winner claim did not suspend");
    if (reply != CURRENT) s.claim("b", "site.test");
    for (unsigned i = 0; i < 4; ++i) {
      s.now += standard.recheckMs;
      f.catalog.recheckDue().wait(wait);
      check(!request.poll(wait) && s.calls["claim:site.test"] == i + 3,
          "loser's recheck restarted the winning claim");
    }
    gate->fulfill();
    expect(request.wait(wait), "b");
    check(!s.calls["read:former"] && s.calls["claim:site.test"] == (reply == CURRENT ? 6u : 7u),
        "did not enforce the observed slot");
  }
}

// A finished miss does not let a new caller borrow the waiting request's
// reservation. A later claim, however, must fence that request immediately.
void firstClaimDuringFallback(kj::WaitScope& wait) {
  enum Step { REFUSED, UNOWNED, VERIFYING, CANCELLED, WRONG_SLOT, WRONG_NUMBER, REPEATED_ADD };
  for (auto step : {REFUSED, UNOWNED, VERIFYING, CANCELLED, WRONG_SLOT, WRONG_NUMBER, REPEATED_ADD}) {
    Fixture f(wait, {4 * 4096, 0, 0, step == REFUSED || step == REPEATED_ADD ? 1u : 2u, 2500, 200});
    auto& s = f.store;
    s.route("blue", "*", "/blue");
    s.route("red", "site.test", "/");
    f.start();
    auto blue = s.delay("list:blue");
    auto a = f.catalog.route("site.test", "/blue");
    check(!a.poll(wait) && s.calls["claim:site.test"] == 1 && s.calls["list:blue"] == 1,
        "first miss did not reach blue's listing");

    if (step == REFUSED || step == UNOWNED) {
      auto before = s.total;
      auto b = f.catalog.route("site.test", "/blue");
      if (step == REFUSED) {
        check(b.poll(wait), "unadmitted caller joined a completed hostname miss");
        error(b.wait(wait), LookupError::MISS_LIMIT);
        check(s.total == before, "completed miss shared its reservation");
      } else {
        check(!b.poll(wait) && s.total == before + 1 && s.calls["claim:site.test"] == 2,
            "independent claim read did not join blue");
      }
      blue->fulfill();
      expect(a.wait(wait), "blue");
      if (step == UNOWNED) expect(b.wait(wait), "blue");
    } else {
      s.put("red").hostnames["site.test"] =
          {step == WRONG_NUMBER ? "other" : "new", step == WRONG_SLOT ? 2u : 1u};
      s.claim("red", "site.test");
      auto red = s.delay("read:red");
      if (step == REPEATED_ADD) {
        f.refresh(claimed("site.test", 1));
        blue->fulfill();
        check(!a.poll(wait) && s.calls["claim:site.test"] == 2 && s.calls["read:red"] == 1,
            "first announcement did not recheck ownership");
        f.refresh(claimed("site.test", 2));
        check(a.poll(wait) && !red->isWaiting(), "repeated announcement kept the stale manifest read");
        expect(a.wait(wait), "red");
      } else {
        std::optional<kj::Promise<Lookup>> b(f.catalog.route("site.test", "/blue"));
        check(!b->poll(wait) && s.calls["claim:site.test"] == 2 && s.calls["read:red"] == 1,
            "second request did not see the first claim");
        if (step != VERIFYING) {
          b.reset();
          check(!red->isWaiting(), "cancelled observer retained the ownership read");
          // B's charge stands (§7.2). Checked before A rechecks, so a refund to B
          // cannot hide a second charge to A.
          check(f.catalog.missRetryAfterMs() == 2500, "cancelled observer refunded its reservation");
        }
        s.now = 1;
        blue->fulfill();
        if (b) {
          check(!a.poll(wait), "returned blue before red's manifest was verified");
          red->fulfill();
          expect(b->wait(wait), "red");
        }
        auto selected = a.wait(wait);
        if (step == WRONG_SLOT || step == WRONG_NUMBER) expect(selected, "blue");
        else expect(selected, "red");
      }
      check(s.calls["claim:site.test"] == (step == VERIFYING ? 2u : 3u) &&
          s.calls["read:red"] == (step == VERIFYING ? 1u : 2u), "wrong number of ownership checks");
    }
    check(s.calls["read:blue"] == 1 && s.calls["code:blue"] == 1, "loaded blue more than once");
    auto before = s.total;
    error(f.route("other.test", "/blue"), LookupError::MISS_LIMIT);
    check(s.total == before, "started a cold read after exhausting the window");
  }
}

void firstClaimById(kj::WaitScope& wait) {
  enum Order { SUCCESS, DURING_FAILURE, AFTER_FAILURE, CACHED_ONLY };
  for (auto order : {SUCCESS, DURING_FAILURE, AFTER_FAILURE, CACHED_ONLY}) {
    Fixture f(wait);
    auto& s = f.store;
    s.route("blue", "*", "/blue");
    s.route("red", "site.test", "/");
    f.start();
    auto blue = s.delay("list:blue");
    auto a = f.catalog.route("site.test", "/blue");
    check(!a.poll(wait) && s.calls["list:blue"] == 1, "blue did not stall after a cached miss");
    if (order == CACHED_ONLY) {
      blue->fulfill();
      expect(a.wait(wait), "blue");
    }

    s.put("red").hostnames["site.test"] = {"new", 1};
    s.claim("red", "site.test");
    auto claim = s.delay("claim:site.test");
    auto owner = f.catalog.byId("red");
    check(!owner.poll(wait) && s.calls["claim:site.test"] == 2, "by-id claim did not stall");
    auto confirmation = s.delay("read:red");
    claim->fulfill();
    check(!owner.poll(wait) && s.calls["read:red"] == 2, "by-id confirmation did not stall");
    auto fail = [&] {
      s.errors.insert("read:red");
      confirmation->fulfill();
      error(owner.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    };
    if (order == CACHED_ONLY) {
      // No pending decision remains to guard this negative cache entry.
      fail();
      error(f.route("site.test", "/blue"), LookupError::STORAGE_UNAVAILABLE);
      check(s.calls["claim:site.test"] == 3, "stale miss outlived its last waiter");
      continue;
    }
    if (order == AFTER_FAILURE) fail();

    auto reread = s.delay("claim:site.test");
    blue->fulfill();
    check(!a.poll(wait) && s.calls["claim:site.test"] == 3, "pending fallback reused the stale miss");
    auto fresh = f.catalog.route("site.test", "/blue");
    check(!fresh.poll(wait) && s.calls["claim:site.test"] == 3, "fresh caller did not join the recheck");
    reread->fulfill();
    if (order != AFTER_FAILURE) {
      check(!a.poll(wait) && !fresh.poll(wait), "dispatched before confirmation");
      if (order == SUCCESS) {
        confirmation->fulfill();
        expect(owner.wait(wait), "red");
        expect(a.wait(wait), "red");
        expect(fresh.wait(wait), "red");
        continue;
      }
      fail();
    }
    error(a.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    error(fresh.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    error(f.route("site.test", "/blue"), LookupError::STORAGE_UNAVAILABLE);
    check(s.calls["claim:site.test"] == 4, "failed confirmation revived the cached miss");
    s.errors.clear();
    expect(f.route("site.test", "/blue"), "red");
  }
}

void firstClaimFollower(kj::WaitScope& wait) {
  for (auto allowance : {1u, 2u, 3u}) {
    Fixture f(wait, {4 * 4096, 0, 0, allowance, 2500, 200});
    auto& s = f.store;
    s.route("blue", "*", "/blue");
    s.route("green", "*", "/green");
    s.route("red", "site.test", "/");
    f.start();
    auto first = s.delay("claim:site.test");
    auto blue = s.delay("list:blue");
    auto green = s.delay("list:green");
    auto a = f.catalog.route("site.test", "/blue");
    auto follower = f.catalog.route("site.test", "/green");
    check(!a.poll(wait) && !follower.poll(wait) && s.calls["claim:site.test"] == 1, "claim was not shared");
    first->fulfill();
    check(!a.poll(wait) && s.calls["list:blue"] == 1, "first caller did not start blue");
    if (allowance == 1) {
      check(follower.poll(wait), "free join started a new path read without admission");
      error(follower.wait(wait), LookupError::MISS_LIMIT);
      check(!s.calls["list:green"] && !s.calls["read:green"], "free join paid for independent work");
    } else {
      check(!follower.poll(wait) && s.calls["list:green"] == 1, "admitted follower did not start green");
    }
    if (allowance == 3) {
      // The follower paid for green. It now has its own reservation for
      // the recheck, even though it joined the original hostname read.
      s.put("red").hostnames["site.test"] = {"new", 1};
      s.claim("red", "site.test");
      auto gate = s.delay("read:red");
      {
        auto b = f.catalog.route("site.test", "/blue");
        check(!b.poll(wait) && s.calls["read:red"] == 1, "last reservation did not reach red");
      }
      check(!gate->isWaiting(), "observer was not cancelled");
    }
    if (allowance > 1) {
      green->fulfill();
      expect(follower.wait(wait), allowance == 3 ? "red" : "green");
    }
    blue->fulfill();
    expect(a.wait(wait), allowance == 3 ? "red" : "blue");
    check(s.calls["claim:site.test"] == (allowance == 3 ? 3u : 1u), "repeated a shared read or valid hit");
    auto before = s.total;
    error(f.get("cold"), LookupError::MISS_LIMIT);
    check(s.total == before, "free join lent a reservation to another read");
  }
}

// A past claim whose pair is absent from the active manifest proves an
// unowned host. Seeing that same immutable slot must not spend another read.
void newerClaimDuringFallback(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("blue", "*", "/blue");
  s.route("red", "site.test", "/");
  s.put("former");
  s.claim("former", "site.test", "past");
  s.put("loser").hostnames["site.test"] = {"lost", 1};
  f.start();
  error(f.route("site.test", "/"), LookupError::NOT_FOUND);
  auto blue = s.delay("list:blue");
  auto a = f.catalog.route("site.test", "/blue");
  check(!a.poll(wait) && s.calls["claim:site.test"] == 1, "did not reuse the checked miss");
  expect(f.get("loser"), "loser");
  auto before = s.total;
  error(f.route("site.test", "/"), LookupError::NOT_FOUND);
  check(s.total == before, "same slot discarded a valid cached miss");

  s.put("red").hostnames["site.test"] = {"new", 2};
  s.claim("red", "site.test");
  auto gate = s.delay("claim:site.test");
  auto owner = f.catalog.byId("red");
  check(!owner.poll(wait), "owner did not reach the later slot");
  s.errors.insert("read:red");
  gate->fulfill();
  error(owner.wait(wait), LookupError::STORAGE_UNAVAILABLE);
  s.errors.clear();
  blue->fulfill();
  expect(a.wait(wait), "red");
  check(s.calls["claim:site.test"] == 4, "did not recheck the superseded slot exactly once");
}

// A first claim seen by an ID load discards a finished request's cached miss
// at once, before the claimant's manifest confirms the pair (§5).
void firstClaimAfterFinishedMiss(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("blue", "*", "/blue");
  s.route("red", "site.test", "/");
  f.start();
  expect(f.route("site.test", "/blue"), "blue");
  // Finishing the fallback keeps the miss: a repeat reads nothing.
  auto cached = s.total;
  expect(f.route("site.test", "/blue"), "blue");
  check(s.total == cached && s.calls["claim:site.test"] == 1, "finished fallback discarded the miss");
  s.put("red").hostnames["site.test"] = {"new", 1};
  s.claim("red", "site.test");
  auto claim = s.delay("claim:site.test");
  auto owner = f.catalog.byId("red");
  check(!owner.poll(wait) && s.calls["claim:site.test"] == 2, "by-id claim did not stall");
  auto confirmation = s.delay("read:red");
  claim->fulfill();
  check(!owner.poll(wait) && s.calls["read:red"] == 2, "by-id confirmation did not stall");
  auto fresh = f.catalog.route("site.test", "/blue");
  check(!fresh.poll(wait) && s.calls["claim:site.test"] == 3, "fresh request used the discarded miss");
  confirmation->fulfill();
  expect(owner.wait(wait), "red");
  expect(fresh.wait(wait), "red");
  check(s.calls["read:blue"] == 1 && s.calls["read:red"] == 3, "wrong reads after the first claim");
}

// A losing tenant's lookup can see the first claim inside latest()
// (winningClaimDuringRecheck), between the empty reply and run()'s check
// (firstClaimBeforeEmptyCheck) or, as here, once the miss is cached. Then
// the pending fallback must read the hostname again and verify the
// claimant (§§5, 7.2).
void firstClaimSeenByLoser(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("blue", "*", "/blue");
  s.route("red", "site.test", "/");
  s.put("loser").hostnames["site.test"] = {"lost", 1};
  f.start();
  auto blue = s.delay("list:blue");
  auto a = f.catalog.route("site.test", "/blue");
  check(!a.poll(wait) && s.calls["claim:site.test"] == 1 && s.calls["list:blue"] == 1,
      "empty hostname read did not reach blue");
  s.put("red").hostnames["site.test"] = {"new", 1};
  s.claim("red", "site.test");
  check(expect(f.get("loser"), "loser")->verified.empty() && s.calls["claim:site.test"] == 2,
      "losing tenant did not observe the first claim");
  blue->fulfill();
  check(expect(a.wait(wait), "red")->verified.size() == 1, "red was not verified");
  check(s.calls["claim:site.test"] == 3 && s.calls["read:red"] == 1 && s.calls["read:blue"] == 1,
      "did not read the hostname again exactly once");
}

// KJ starts each turn from the front of its queue. A reply released
// between turns runs before an event queued in an earlier turn, so the
// loser can observe the first claim after readOwner() returns the empty
// reply and before run() checks the observed slot. run() must not cache
// that reply as having checked the claim (§5 rule 3, §7.2).
void firstClaimBeforeEmptyCheck(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("blue", "*", "/blue");
  s.route("red", "site.test", "/");
  s.put("loser").hostnames["site.test"] = {"lost", 1};
  f.start();
  auto empty = s.delay("claim:site.test");
  auto a = f.catalog.route("site.test", "/blue");
  check(!a.poll(wait) && s.calls["claim:site.test"] == 1, "empty hostname read did not stall");
  s.put("red").hostnames["site.test"] = {"new", 1};
  s.claim("red", "site.test");
  auto observed = s.delay("claim:site.test");
  auto loser = f.catalog.byId("loser");
  check(!loser.poll(wait) && s.calls["claim:site.test"] == 2, "losing tenant did not read the first claim");
  empty->fulfill();
  // Resume step(), latest() and readOwner(); the join stays queued.
  wait.poll(3);
  observed->fulfill();
  check(expect(loser.wait(wait), "loser")->verified.empty(), "loser verified the hostname");
  check(expect(a.wait(wait), "red")->verified.size() == 1, "red was not verified");
  check(s.calls["claim:site.test"] == 3 && s.calls["read:red"] == 1 && s.calls["read:blue"] == 0,
      "cached the empty reply as having checked the first claim");
}

// A follower that joined both the hostname read and another request's load
// paid for neither. After a first claim it has no reservation for the
// recheck, while the request that paid keeps its own (§7.2).
void firstClaimFreeFollower(kj::WaitScope& wait) {
  Fixture f(wait, {4 * 4096, 0, 0, 3, 2500, 200});
  auto& s = f.store;
  s.route("blue", "*", "/blue");
  s.route("green", "*", "/green");
  s.route("red", "site.test", "/");
  f.start();
  auto first = s.delay("claim:site.test");
  auto blue = s.delay("list:blue");
  auto green = s.delay("list:green");
  auto a = f.catalog.route("site.test", "/blue");
  auto follower = f.catalog.route("site.test", "/green");
  auto third = f.catalog.byId("green");
  check(!a.poll(wait) && !follower.poll(wait) && !third.poll(wait) && s.calls["claim:site.test"] == 1 &&
      s.calls["list:green"] == 1, "reads were not shared");
  first->fulfill();
  check(!a.poll(wait) && !follower.poll(wait) && s.calls["list:blue"] == 1 && s.calls["list:green"] == 1,
      "follower did not join green");
  s.put("red").hostnames["site.test"] = {"new", 1};
  s.claim("red", "site.test");
  auto gate = s.delay("read:red");
  {
    auto b = f.catalog.route("site.test", "/blue");
    check(!b.poll(wait) && s.calls["claim:site.test"] == 2 && s.calls["read:red"] == 1,
        "observer did not reach red");
  }
  check(!gate->isWaiting(), "observer was not cancelled");
  check(f.catalog.missRetryAfterMs() == 2500, "the three reads did not exhaust the window");
  auto before = s.total;
  green->fulfill();
  error(follower.wait(wait), LookupError::MISS_LIMIT);
  check(s.calls["claim:site.test"] == 2, "free follower read the hostname again");
  expect(third.wait(wait), "green");
  // The refusal itself reads nothing: only green's manifest and code.
  check(s.total == before + 2 && s.calls["read:green"] == 1 && s.calls["code:green"] == 1,
      "refusal read the store");
  blue->fulfill();
  expect(a.wait(wait), "red");
  check(s.calls["claim:site.test"] == 3 && s.calls["read:red"] == 2, "paid request did not recheck the hostname");
}

// The same requests with blue finished first: the paid request's hostname
// recheck is pending when green finishes, so the free follower joins it
// and spends no miss allowance (§7.2).
void firstClaimFollowerJoinsRecheck(kj::WaitScope& wait) {
  Fixture f(wait, {4 * 4096, 0, 0, 3, 2500, 200});
  auto& s = f.store;
  s.route("blue", "*", "/blue");
  s.route("green", "*", "/green");
  s.route("red", "site.test", "/");
  f.start();
  auto first = s.delay("claim:site.test");
  auto blue = s.delay("list:blue");
  auto green = s.delay("list:green");
  auto a = f.catalog.route("site.test", "/blue");
  auto follower = f.catalog.route("site.test", "/green");
  auto third = f.catalog.byId("green");
  check(!a.poll(wait) && !follower.poll(wait) && !third.poll(wait) && s.calls["claim:site.test"] == 1 &&
      s.calls["list:green"] == 1, "reads were not shared");
  first->fulfill();
  check(!a.poll(wait) && !follower.poll(wait) && s.calls["list:blue"] == 1 && s.calls["list:green"] == 1,
      "follower did not join green");
  s.put("red").hostnames["site.test"] = {"new", 1};
  s.claim("red", "site.test");
  auto gate = s.delay("read:red");
  {
    auto b = f.catalog.route("site.test", "/blue");
    check(!b.poll(wait) && s.calls["claim:site.test"] == 2 && s.calls["read:red"] == 1,
        "observer did not reach red");
  }
  check(!gate->isWaiting(), "observer was not cancelled");
  check(f.catalog.missRetryAfterMs() == 2500, "the three reads did not exhaust the window");
  auto recheck = s.delay("claim:site.test");
  blue->fulfill();
  check(!a.poll(wait) && s.calls["claim:site.test"] == 3, "paid request did not recheck the hostname");
  green->fulfill();
  expect(third.wait(wait), "green");
  check(!follower.poll(wait) && s.calls["claim:site.test"] == 3, "free follower did not join the recheck");
  recheck->fulfill();
  expect(a.wait(wait), "red");
  expect(follower.wait(wait), "red");
  check(s.calls["claim:site.test"] == 3 && s.calls["read:red"] == 2, "wrong reads after the recheck");
}

// Without a cached miss the request keeps the slot its own hostname read
// checked. Seeing that same immutable slot again is not a new claim.
void sameSlotWithoutNegativeCache(kj::WaitScope& wait) {
  Fixture f(wait, {4 * 4096, 0, 0, 100, 1000, 200});
  auto& s = f.store;
  s.route("blue", "*", "/blue");
  s.put("former");
  s.claim("former", "site.test", "past");
  s.put("loser").hostnames["site.test"] = {"lost", 1};
  f.start();
  auto first = s.delay("claim:site.test");
  auto blue = s.delay("list:blue");
  auto a = f.catalog.route("site.test", "/blue");
  check(!a.poll(wait) && s.calls["claim:site.test"] == 1, "hostname read did not stall");
  // A second hostname read by the request would stop here.
  auto reread = s.delay("claim:site.test");
  first->fulfill();
  check(!a.poll(wait) && s.calls["claim:site.test"] == 1 && s.calls["read:former"] == 1 &&
      s.calls["list:blue"] == 1, "request did not keep the slot its hostname read checked");
  reread->fulfill();
  expect(f.get("loser"), "loser");
  check(s.calls["claim:site.test"] == 2, "losing tenant did not observe slot 1");
  auto last = s.delay("claim:site.test");
  blue->fulfill();
  check(a.poll(wait) && s.calls["claim:site.test"] == 2, "same slot restarted the hostname read");
  expect(a.wait(wait), "blue");
  check(last->isWaiting() && s.calls["read:former"] == 1, "read the former claimant again");
}

void ownershipBeforeOtherClaims(kj::WaitScope& wait) {
  for (bool byId : {false, true}) {
    Fixture f(wait, {4 * 4096, 0, 0, 100, 1000, 200});
    auto& s = f.store;
    s.put("a");
    s.route("b", "site.test", "/");
    f.start();
    auto listing = s.delay("list:a");
    auto request = f.catalog.route("site.test", "/a");
    check(!request.poll(wait) && s.calls["list:a"] == 1, "fallback listing did not suspend");
    s.put("b").hostnames["site.test"] = {"new", 1};
    if (!byId) s.put("b").hostnames["other.test"] = {"other", 1};
    s.claim("b", "site.test");
    s.errors.insert("claim:other.test");
    if (byId) {
      // The confirmation read still proves ownership even when the
      // next revision adds another hostname whose lookup fails.
      auto claim = s.delay("claim:site.test");
      auto owner = f.catalog.byId("b");
      check(!owner.poll(wait), "ID claim did not suspend");
      s.put("b", 2).hostnames["other.test"] = {"other", 1};
      claim->fulfill();
      error(owner.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    } else {
      error(f.route("site.test", "/a"), LookupError::STORAGE_UNAVAILABLE);
    }
    // The path first exists after B's ownership has been confirmed.
    s.put("a", 2).workers["worker"].routes.push_back({"*", "/a"});
    listing->fulfill();
    error(request.wait(wait), LookupError::STORAGE_UNAVAILABLE);
    s.errors.clear();
    expect(f.route("site.test", "/a"), "b", byId ? 2 : 1);
  }
}

void joinedRevision(kj::WaitScope& wait) {
  for (bool absent : {true, false}) {
    Fixture f(wait);
    auto& s = f.store;
    const std::string ns(64, 'a');
    s.route("default", "*", "/");
    if (!absent) {
      s.route("a", "site.test", "/");
      s.put("a").hostnames["site.test"] = {"new", 1};
      s.claim("a", "site.test");
      s.put("a").databases["db"] = {{ns, 1, "active", 1024}, std::nullopt};
      s.registrations[ns] = {ns, "a", NamespaceRegistration::DATABASE, 1024, 1};
    }
    f.start();
    auto gate = s.delay(absent ? "read:a" : "code:a");
    auto old = f.catalog.byId("a");
    check(!old.poll(wait), "older ID request did not suspend");
    if (absent) {
      s.route("a", "site.test", "/");
      s.put("a").hostnames["site.test"] = {"new", 1};
      s.claim("a", "site.test");
    } else {
      check(s.calls["registration:" + ns] == 1, "did not check the original database");
      s.put("a", 2).databases.at("db").status = "deleting";
    }
    auto newer = s.delay("code:a");
    auto route = f.catalog.route("site.test", "/");
    check(!route.poll(wait), "newer content was not awaited");
    gate->fulfill();
    newer->fulfill();
    auto current = expect(route.wait(wait), "a", absent ? 1 : 2);
    check(expect(old.wait(wait), "a", absent ? 1 : 2) == current, "older ID escaped the shared load");
    if (!absent) check(current->manifest.databases.at("db").status == "deleting", "active database restored");
    auto calls = s.total;
    check(expect(f.route("site.test", "/"), "a", absent ? 1 : 2) == current &&
        expect(f.get("a"), "a", absent ? 1 : 2) == current && calls == s.total, "cached a stale miss or view");
  }
}

void releaseAfterProbe(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("a", "site.test", "/");
  s.route("default", "*", "/");
  s.put("a").hostnames["site.test"] = {"new", 1};
  s.claim("a", "site.test");
  f.start();
  auto gate = s.delay("read:a");
  auto old = f.catalog.route("site.test", "/");
  check(!old.poll(wait), "hostname manifest probe did not suspend");
  s.put("a", 2).hostnames.clear();
  expect(f.get("a"), "a", 2);
  f.catalog.evict();
  gate->fulfill();
  expect(old.wait(wait), "default");
  expect(f.route("site.test", "/"), "default");
  check(expect(f.get("a"), "a", 2)->verified.empty(), "released proof restored after eviction");
}

void historicalDeletion(kj::WaitScope& wait) {
  enum State { RESIDENT, PENDING_ID, PENDING_HOST };
  for (bool permanent : {false, true}) {
    for (auto state : {RESIDENT, PENDING_ID, PENDING_HOST}) {
      Fixture f(wait);
      auto& s = f.store;
      s.route("a", "live.test", "/");
      s.put("a").hostnames["live.test"] = {"new", 1};
      s.put("a").hostnames["former.test"] = {"new", 1};
      s.claim("a", "live.test");
      s.claim("a", "former.test");
      s.put("a", 2).hostnames.erase("former.test");
      f.start();
      Tenant held;
      kj::Own<kj::PromiseFulfiller<void>> gate;
      std::optional<kj::Promise<Lookup>> old;
      if (state == RESIDENT) {
        held = expect(f.get("a"), "a", 2);
      } else {
        gate = s.delay(state == PENDING_ID ? "code:a" : "read:a");
        old.emplace(state == PENDING_ID ? f.catalog.byId("a") : f.catalog.route("live.test", "/"));
        check(!old->poll(wait), "old request did not suspend before deletion");
      }
      if (permanent) s.deleted.insert("a");
      else s.put("a", 3).status = "deleting";
      error(f.route("former.test", "/"), LookupError::NOT_FOUND);
      if (old) {
        gate->fulfill();
        error(old->wait(wait), LookupError::NOT_FOUND);
      }
      error(f.get("a"), LookupError::NOT_FOUND);
      error(f.route("live.test", "/"), LookupError::NOT_FOUND);
      if (held) check(held->verified.size() == 1 && held->manifest.status == "active", "changed selected request");
    }
  }
}

void deletionAfterEviction(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("a", "live.test", "/");
  s.put("a").hostnames["live.test"] = {"new", 1};
  s.claim("a", "live.test");
  f.start();
  auto late = s.delay("read:a");
  auto probe = f.catalog.route("live.test", "/");
  check(!probe.poll(wait), "hostname probe did not suspend");
  expect(f.get("a"), "a");
  s.deleted.insert("a");
  s.now = standard.recheckMs;
  auto mark = s.delay("read:a");
  auto refresh = f.catalog.recheckDue();
  check(!refresh.poll(wait), "deletion check did not suspend");
  f.catalog.evict();
  mark->fulfill();
  refresh.wait(wait);
  late->fulfill();
  error(probe.wait(wait), LookupError::NOT_FOUND);
  error(f.get("a"), LookupError::NOT_FOUND);
}

void releaseDuringRecheck(kj::WaitScope& wait) {
  Fixture f(wait, {4 * 4096, 0, 0, 100, 1000, 200});
  auto& s = f.store;
  s.route("b", "*", "/b");
  s.put("a");
  s.claim("a", "former.test");
  f.start();
  expect(f.get("a"), "a");
  s.put("a", 2);
  s.now = standard.recheckMs;
  auto gate = s.delay("code:a");
  auto refresh = f.catalog.recheckDue();
  check(!refresh.poll(wait), "recheck did not suspend");
  for (unsigned i = 0; i < 4; ++i) {
    expect(f.route("former.test", "/b"), "b");
    check(!refresh.poll(wait) && s.calls["code:a"] == 2, "former host restarted same-revision work");
  }
  check(s.calls["claim:former.test"] == 4, "miss caching hid repeated probes");
  gate->fulfill();
  refresh.wait(wait);
  expect(f.get("a"), "a", 2);
}

// The former owner may already have a new pending attempt. Repeated
// probes observing the same old claim must not starve its claim read.
void pendingAttemptDuringRecheck(kj::WaitScope& wait) {
  Fixture f(wait, {4 * 4096, 0, 0, 100, 1000, 200});
  auto& s = f.store;
  s.route("b", "*", "/b");
  s.put("a");
  s.claim("a", "former.test", "old");
  f.start();
  expect(f.get("a"), "a");
  s.put("a", 2).hostnames["former.test"] = {"next", 2};
  s.now = standard.recheckMs;
  auto gate = s.delay("claim:former.test");
  auto refresh = f.catalog.recheckDue();
  check(!refresh.poll(wait), "claim recheck did not suspend");
  for (unsigned i = 0; i < 4; ++i) {
    expect(f.route("former.test", "/b"), "b");
    check(!refresh.poll(wait) && s.calls["claim:former.test"] == i + 2, "restarted pending claim check");
  }
  gate->fulfill();
  refresh.wait(wait);
  check(expect(f.get("a"), "a", 2)->verified.empty(), "pending attempt gained ownership");
}

void sameSlotContenders(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  for (auto id : {"a", "b"}) {
    s.route(id, "site.test", "/");
    s.put(id).hostnames["site.test"] = {"same", 1};
  }
  s.claim("b", "site.test", "same");
  f.start();
  auto loser = expect(f.get("a"), "a");
  check(loser->verified.empty() && loser->manifest.hostnames.contains("site.test"),
      "loser used another tenant's identical claim pair");
  expect(f.route("site.test", "/"), "b");
}

void delayedProofs(kj::WaitScope& wait) {
  // A late create cannot authorize the pair the reader held before it.
  Fixture f(wait);
  auto& s = f.store;
  s.route("a", "site.test", "/");
  s.route("default", "*", "/");
  s.put("a").hostnames["site.test"] = {"old", 1};
  f.start();
  auto late = s.delay("read:a");
  auto a = f.catalog.byId("a");
  check(!a.poll(wait), "manifest was not suspended");
  s.put("a", 2).hostnames.clear();
  s.claim("a", "site.test", "old");
  late->fulfill();
  check(expect(a.wait(wait), "a", 2)->verified.empty(), "authorized a removed pending pair");
  expect(f.route("site.test", "/"), "default");

  // A newer owner can finish before an older load publishes, then be evicted.
  for (bool evictWinner : {false, true}) {
    Fixture g(wait);
    auto& t = g.store;
    for (auto id : {"a", "b"}) {
      t.route(id, "site.test", "/");
      t.put(id).hostnames["site.test"] = {"same", id == std::string_view("a") ? 1u : 2u};
    }
    t.claim("a", "site.test", "same");
    g.start();
    auto delayed = t.delay("code:a");
    auto old = g.catalog.byId("a");
    check(!old.poll(wait), "content was not suspended");
    t.put("a", 2).hostnames.clear();
    t.claim("b", "site.test", "same");
    auto current = expect(g.get("b"), "b");
    if (evictWinner) g.catalog.evict();
    delayed->fulfill();
    check(std::get<Tenant>(old.wait(wait))->verified.empty(), "stale owner published");
    auto winner = expect(g.route("site.test", "/"), "b");
    if (!evictWinner) check(winner == current, "older proof replaced the winner");
  }
}

void publicationDuringMiss(kj::WaitScope& wait) {
  for (bool duringFallback : {false, true}) {
    // The two-tenant budget includes a route and a verified host.
    Fixture f(wait, {10 * 1024, 8, 100, 20, 1000, 200});
    auto& s = f.store;
    s.route("a", "*", "/a");
    s.route("b", "site.test", "/");
    s.put("b").hostnames["site.test"] = {"new", 1};
    f.start();
    auto late = s.delay(duringFallback ? "code:a" : "claim:site.test");
    auto request = f.catalog.route("site.test", "/a");
    check(!request.poll(wait), "miss did not suspend");
    s.claim("b", "site.test");
    expect(f.get("b"), "b");
    late->fulfill();
    expect(request.wait(wait), "b");
    f.catalog.evict();
    expect(f.route("site.test", "/a"), "b");
  }
}

// Evict after publication at successive turns of the pending hostname
// request. An already obtained proof must not turn into a cached miss.
void evictDuringOwnerLookup(kj::WaitScope& wait) {
  for (unsigned turns = 0; turns < 6; ++turns) {
    Fixture f(wait);
    auto& s = f.store;
    s.route("default", "*", "/");
    s.route("b", "site.test", "/");
    f.start();
    expect(f.get("b"), "b");
    auto gate = s.delay("claim:site.test");
    auto old = f.catalog.route("site.test", "/");
    check(!old.poll(wait), "claim miss did not suspend");
    s.put("b", 2).hostnames["site.test"] = {"new", 1};
    s.claim("b", "site.test");
    f.refresh(changed("b", 2));
    for (unsigned turn = 0; turn < turns; ++turn) kj::evalLater([] {}).wait(wait);
    f.catalog.evict();
    gate->fulfill();
    expect(old.wait(wait), "b", 2);
    expect(f.route("site.test", "/"), "b", 2);
  }
}

void releaseBeforeContent(kj::WaitScope& wait) {
  for (bool warm : {true, false}) {
    Fixture f(wait);
    auto& s = f.store;
    s.route("a", "site.test", "/");
    s.route("b", "*", "/b");
    s.put("a").hostnames["site.test"] = {"new", 1};
    s.claim("a", "site.test");
    f.start();
    Tenant held;
    if (warm) held = expect(f.route("site.test", "/b"), "a");
    s.put("a", 2).hostnames.clear();
    s.errors.insert("code:a");
    if (warm) rejects(f.catalog.refresh(changed("a", 2)), wait);
    auto before = s.calls["code:a"];
    expect(f.route("site.test", "/b"), "b");
    check(s.calls["code:a"] == before, "former holder required content");
    if (held) check(held->verified.size() == 1 && expect(f.get("a"), "a")->verified.empty(),
        "withdrawal changed the old request or left the proof usable");
  }
}

void invalidatedResources(kj::WaitScope& wait) {
  for (bool database : {true, false}) {
    Fixture f(wait);
    auto& s = f.store;
    auto& m = s.put("a");
    auto& worker = m.workers["app"];
    auto hash = sha256Hex("definition");
    s.identities[hash] = {"app", "v"};
    worker.versions["v"] = {hash, 1};
    worker.active = ManifestPointer{"v", hash, {}};
    const std::string ns(64, 'b');
    if (database) m.databases["db"] = {{ns, 1, "active", 1}, std::nullopt};
    else worker.namespaces["Class"] = {ns, 1, "active", 1};
    s.registrations[ns] = {ns, "a", database ? NamespaceRegistration::DATABASE : NamespaceRegistration::CLASS, 1, 1};
    s.objects["a"] = {{{"a", CodeKey::DEFINITION, hash}, "definition"}};
    f.start();
    Errors errors;
    auto held = expect(f.get("a"), "a");
    f.catalog.pin(held);
    s.errors.insert("registration:" + ns);
    rejects(f.catalog.refresh(changed("a", 1)), wait);
    check(expect(f.get("a"), "a") == held && errors.messages.empty(), "uncertain registration revoked a view");
    s.errors.clear();
    auto registration = s.registrations.extract(ns);
    rejects(f.catalog.refresh(changed("a", 1)), wait);
    error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
    check(errors.messages.find("a/app@v") != std::string::npos, "absent registration did not name version");
    errors.messages.clear();
    s.registrations.insert(std::move(registration));
    f.refresh(changed("a", 1));
    s.registrations.at(ns).tenantId = "other";
    rejects(f.catalog.refresh(changed("a", 1)), wait);
    error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
    check(errors.messages.find("a/app@v") != std::string::npos, "bad registration did not name version");
    s.registrations.at(ns).tenantId = "a";
    f.refresh(changed("a", 1));
    expect(f.get("a"), "a");
    auto& next = s.put("a", 2);
    if (database) next.databases.at("db").status = "deleting";
    else next.workers.at("app").namespaces.clear();
    s.registrations.erase(ns);
    s.errors.insert("code:a");
    // Delay the first read on a named deletion. A timer can also see the
    // removal before the entry arrives, then fail to fetch replacement code.
    auto gate = s.delay(database ? "read:a" : "code:a");
    s.now = 200;
    auto deleting = database ? f.catalog.refresh({{{writer, 3}}, {Change{{{"a", 2}}, {ns}, {}}}, false})
                             : f.catalog.recheckDue();
    check(!deleting.poll(wait), "deleting view not delayed");
    error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
    gate->fulfill();
    rejects(kj::mv(deleting), wait);
    error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
    check(held->manifest.revision == 1 && f.catalog.applied().at(writer) == 2,
        "changed in-flight view or advanced failed deletion");
    s.errors.clear();
    f.refresh(changed("a", 2, 3));
    expect(f.get("a"), "a", 2);
    f.catalog.unpin("a");
  }
}

void brokenResident(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  Errors errors;
  s.route("a", "site.test", "/");
  auto& m = s.put("a");
  m.hostnames["site.test"] = {"new", 1};
  s.claim("a", "site.test");
  auto hash = sha256Hex("definition");
  auto& worker = m.workers["worker"];
  s.identities[hash] = {"worker", "v"};
  worker.versions["v"] = {hash, 1};
  worker.active = ManifestPointer{"v", hash, {}};
  s.children["definition"] = {{"a", CodeKey::PACKAGE, sha256Hex("package")}};
  s.children["package"] = {{"a", CodeKey::MODULE, sha256Hex("module")}};
  s.objects["a"] = {{{"a", CodeKey::DEFINITION, hash}, "definition"},
      {{"a", CodeKey::PACKAGE, sha256Hex("package")}, "package"},
      {{"a", CodeKey::MODULE, sha256Hex("module")}, "module"}};
  f.start();
  auto held = expect(f.route("site.test", "/"), "a");
  // The bucket loses a module of a tenant in service. The periodic check
  // reads no content, and the tenant keeps serving what it has verified.
  s.now = 200;
  s.objects["a"].pop_back();
  f.catalog.recheckDue().wait(wait);
  check(expect(f.route("site.test", "/"), "a") == held && s.calls["code:a"] == 1 && errors.messages.empty(),
      "an unchanged tenant was read again");
  // Nor does an edit that cannot be loaded take away the earlier view.
  s.put("a", 2);
  rejects(f.catalog.refresh(changed("a", 2)), wait);
  check(errors.messages.find("a/worker@v") != std::string::npos, "missing active version was silent");
  check(expect(f.get("a"), "a") == held && expect(f.route("site.test", "/"), "a") == held,
      "an incomplete edit withdrew the serving view");
  s.objects["a"].push_back({{"a", CodeKey::MODULE, sha256Hex("module")}, "module"});
  f.refresh(changed("a", 2));
  expect(f.route("site.test", "/"), "a", 2);
}

// A load can take longer than the interval of the periodic check. Only
// evidence of a lost entry starts it again.
void checkDuringLoad(kj::WaitScope& wait) {
  for (bool host : {false, true}) {
    for (bool gap : {false, true}) {
      Fixture f(wait);
      auto& s = f.store;
      s.route("a", "site.test", "/");
      s.put("a").hostnames["site.test"] = {"new", 1};
      s.claim("a", "site.test");
      f.start();
      auto code = s.delay("code:a");
      auto cold = host ? f.catalog.route("site.test", "/") : f.catalog.byId("a");
      check(!cold.poll(wait) && s.calls["code:a"] == 1, "the load did not reach its content");
      for (int round = 0; round < 3; ++round) {
        auto changes = Changes{{{writer, 1}}, {}, true};
        changes.routine = !gap;
        f.refresh(std::move(changes));
      }
      check(cold.poll(wait) == gap, gap ? "a gap left a load on its old evidence" : "a check ended a running load");
      code->fulfill();
      expect(cold.wait(wait), "a");
      check((s.calls["code:a"] == 1) != gap, gap ? "a gap did not start the load again" : "a check started it again");
    }
  }
}

void rejectedInputs(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  f.start();
  Errors errors;
  auto& worker = s.put("a").workers["worker"];
  auto hash = sha256Hex("definition");
  worker.active = ManifestPointer{"v", hash, {}};
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.identities[hash] = {"worker", "v"};
  worker.versions["v"] = {hash, 1};
  s.objects["a"] = {{{"a", CodeKey::DEFINITION, hash}, "definition"}};
  worker.active->definitionHash = sha256Hex("wrong");
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  worker.active->definitionHash = hash;
  s.objects["a"].push_back(s.objects["a"].front());
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.objects["a"].back() = {{"a", CodeKey::MODULE, sha256Hex("extra")}, "extra"};
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.objects["a"].pop_back();
  s.identities[hash] = {"wrong", "v"};
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.identities[hash] = {"worker", "wrong"};
  error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
  s.identities[hash] = {"worker", "v"};
  for (auto reason : {"registration-read:a", "unknown-format:a", "unknown-feature:a"}) {
    s.errors.insert(reason);
    error(f.get("a"), LookupError::STORAGE_UNAVAILABLE);
    s.errors.clear();
  }
  expect(f.get("a"), "a");
}

void pendingFormerClaimant(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("a", "site.test", "/");
  s.route("b", "*", "/b");
  s.put("a").hostnames["site.test"] = {"first", 1};
  s.claim("a", "site.test", "first");
  f.start();
  auto stalled = s.delay("code:a");
  auto loading = f.catalog.byId("a");
  check(!loading.poll(wait), "former claimant content did not stall");
  s.put("a", 2).hostnames.clear();
  auto path = f.catalog.route("site.test", "/b");
  check(path.poll(wait), "released hostname waited for unrelated in-flight code");
  expect(path.wait(wait), "b");
  stalled->fulfill();
  check(expect(loading.wait(wait), "a", 2)->verified.empty(), "old in-flight proof survived release");
  expect(f.route("site.test", "/b"), "b");
}

void joinClaimSlot(kj::WaitScope& wait) {
  Fixture f(wait);
  auto& s = f.store;
  s.route("app", "site.test", "/");
  s.put("app").hostnames["site.test"] = {"same", 1};
  s.claim("app", "site.test", "same");
  f.start();
  auto stalled = s.delay("code:app");
  auto first = f.catalog.byId("app");
  check(!first.poll(wait), "old slot did not suspend");
  // A copied number cannot make a proof from a different slot reusable.
  s.put("app", 2).hostnames["site.test"] = {"same", 2};
  s.claim("app", "site.test", "same");
  auto fresh = s.delay("code:app");
  auto request = f.catalog.route("site.test", "/");
  check(!request.poll(wait), "new slot did not join pending content");
  stalled->fulfill();
  check(!first.poll(wait), "superseded proof escaped the pending load");
  fresh->fulfill();
  auto current = expect(request.wait(wait), "app", 2);
  check(expect(first.wait(wait), "app", 2) == current && current->verified.at(0).sequence == 2 &&
      expect(f.route("site.test", "/"), "app", 2) == current, "reused an old slot");
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  failedWinner(wait);
  queuedProof(wait);
  deletionWithMinimum(wait);
  winningClaimDuringRecheck(wait);
  firstClaimDuringFallback(wait);
  firstClaimById(wait);
  firstClaimFollower(wait);
  newerClaimDuringFallback(wait);
  firstClaimAfterFinishedMiss(wait);
  firstClaimSeenByLoser(wait);
  firstClaimBeforeEmptyCheck(wait);
  firstClaimFreeFollower(wait);
  firstClaimFollowerJoinsRecheck(wait);
  sameSlotWithoutNegativeCache(wait);
  ownershipBeforeOtherClaims(wait);
  joinedRevision(wait);
  releaseAfterProbe(wait);
  historicalDeletion(wait);
  deletionAfterEviction(wait);
  releaseDuringRecheck(wait);
  pendingAttemptDuringRecheck(wait);
  sameSlotContenders(wait);
  histories(wait);
  readRaces(wait);
  readBudgets(wait);
  oversizedResident(wait);
  oversizedProbeDuringRefresh(wait);
  lateOversizedCheck(wait);
  installedRoutes(wait);
  routing(wait);
  claimSlots(wait);
  hostChanges(wait);
  claimBeforeNotification(wait);
  invalidTrialManifest(wait);
  misses(wait);
  oldMisses(wait);
  capacity(wait);
  byteCapacity(wait);
  boundedRefresh(wait);
  evictedRefresh(wait);
  retryFloorAfterEviction(wait);
  publication(wait);
  missingVersion(wait);
  registrations(wait);
  gapInvalidation(wait);
  reconciliation(wait);
  failedBatch(wait);
  retireWriters(wait);
  exactDuringAbsence(wait);
  retireRetries(wait);
  busyRetirement(wait);
  lateAfterRetirement(wait);
  independentWriters(wait);
  missingAttribution(wait);
  overlap(wait);
  invalidationProgress(wait);
  lateChanges(wait);
  schedules(wait);
  claimSchedules(wait);
  joinClaimSlot(wait);

  pendingFormerClaimant(wait);

  invalidatedResources(wait);
  brokenResident(wait);
  checkDuringLoad(wait);
  rejectedInputs(wait);

  delayedProofs(wait);
  publicationDuringMiss(wait);
  evictDuringOwnerLookup(wait);
  releaseBeforeContent(wait);

  coldBounds(wait);
  pendingBounds(wait);
  failedRechecks(wait);

}
