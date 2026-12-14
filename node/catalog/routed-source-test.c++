#include "routed-source.h"

#include <kj/debug.h>

#include <array>
#include <stdexcept>

namespace {
using namespace coworkerd::catalog;
using namespace coworkerd::state;

constexpr auto ENTRY = "entry.example";
constexpr auto SITE = "site.example";

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

struct Source final: RoutedSource {
  using RoutedSource::RoutedSource;
#ifdef COWORKERD_TEST_REAL_CATALOG
  bool matchesDefinition(const Manifest&, const CodeObject&) const override {
    KJ_FAIL_REQUIRE("unexpected definition read");
  }
#endif
  uint64_t monotonicMs() const override { KJ_FAIL_REQUIRE("unexpected clock read"); }
  kj::Promise<std::optional<Claim>> latest(std::string) override { KJ_FAIL_REQUIRE("unexpected claim read"); }
  kj::Promise<std::optional<Manifest>> read(std::string) override { KJ_FAIL_REQUIRE("unexpected tenant read"); }
  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string) override {
    KJ_FAIL_REQUIRE("unexpected registration read");
  }
  kj::Promise<std::vector<CodeObject>> content(const Manifest&) override { KJ_FAIL_REQUIRE("unexpected code read"); }
};

std::shared_ptr<LoadedTenant> loaded(std::string id) {
  auto t = std::make_shared<LoadedTenant>();
  t->manifest.tenantId = std::move(id);
  t->manifest.revision = 1;
  t->manifest.status = "active";
  return t;
}

void paths() {
  auto a = loaded("a"), system = loaded("default");
  a->manifest.workers["exact"].routes = {{ENTRY, "/a"}};
  a->manifest.workers["deep"].routes = {{"*", "/a/b"}};
  system->manifest.workers["root"].routes = {{"*", "/"}, {"*", "/a"}, {"*", "/a/b/c"}};
  Source source(ENTRY);
  std::array<Tenant, 2> candidates{a, system};
  auto verify = [&](const Source& reader) {
    auto route = [&](const char* path, const Tenant& expected, const char* worker) {
      auto selected = reader.selectRoute(ENTRY, path, candidates);
      check(selected == expected, "wrong snapshot");
      check(reader.selectWorker(ENTRY, path, selected) == worker, "wrong worker");
    };
    for (int order = 0; order < 2; ++order) {
      route("/a", a, "exact");
      route("/a/b", a, "deep");
      route("/a/b/c", system, "root");
      route("/a/b/cd", a, "deep");
      route("/ab", system, "root");
      std::swap(candidates[0], candidates[1]);
    }
  };
  verify(source);
  // Rebuild both the reader and the snapshots from persisted routes.
  a = std::make_shared<LoadedTenant>(*a);
  system = std::make_shared<LoadedTenant>(*system);
  candidates = {a, system};
  verify(Source(ENTRY));
  a->manifest.workers["slash"].routes = {{"*", "/a/start/"}};
  check(source.selectWorker(ENTRY, "/a/start/next", a) == "slash", "slash prefix lost");
  check(source.selectWorker(ENTRY, "/a/start", a) == "exact", "slash prefix matched a shorter path");
  auto tied = std::make_shared<LoadedTenant>(*system);
  tied->manifest.workers["tie"].routes = {{ENTRY, "/a"}};
  candidates[1] = tied;
  check(source.selectRoute(ENTRY, "/a", candidates) == tied, "system tie lost");
  check(source.selectRoute(SITE, "/a/b", candidates) == a, "unowned host ignored path tenant");
  check(!source.selectRoute(SITE, "/", {}), "selected from no candidates");
  candidates = {a, std::make_shared<LoadedTenant>(*a)};
  bool rejected = false;
  try { source.selectRoute(ENTRY, "/a", candidates); }
  catch (const kj::Exception&) { rejected = true; }
  check(rejected, "ambiguous snapshots selected by arrival order");
}

void ownership() {
  Source source(ENTRY);
  auto owner = loaded("a");
  owner->manifest.hostnames[SITE] = {"second", 2};
  owner->verified = {{SITE, "a", "second", 2}, {SITE, "a", "first", 1}};
  owner->manifest.workers["old"].routes = {{SITE, "/app"}};
  auto system = loaded("default");
  system->manifest.workers["fallback"].routes = {{"*", "/"}};
  std::array<Tenant, 2> candidates{system, owner};
  auto selected = source.selectRoute(SITE, "/app", candidates);
  check(selected == owner, "lost latest proof");
  check(!source.selectRoute(SITE, "/other", candidates), "claimed host fell through");
  check(!source.selectWorker(SITE, "/other", {}), "dispatched a miss");

  auto refreshed = std::make_shared<LoadedTenant>(*owner);
  refreshed->manifest.revision++;
  refreshed->manifest.workers.clear();
  refreshed->manifest.workers["new"].routes = {{SITE, "/app"}};
  candidates[1] = refreshed;
  owner.reset();
  auto current = source.selectRoute(SITE, "/app", candidates);
  check(current == refreshed && source.selectWorker(SITE, "/app", current) == "new", "stale selection");
  check(selected->manifest.revision == 1 && source.selectWorker(SITE, "/app", selected) == "old",
      "dispatch changed a request's snapshot");

  auto revoked = std::make_shared<LoadedTenant>(*refreshed);
  revoked->verified.clear();
  candidates[1] = revoked;
  check(source.selectRoute(SITE, "/app", candidates) == system, "manifest pair acted as proof");
  check(!source.selectWorker(SITE, "/app", revoked), "dispatch revived an invalidated hostname");
  auto replaced = std::make_shared<LoadedTenant>(*refreshed);
  replaced->manifest.hostnames[SITE] = {"second", 3};
  candidates[1] = replaced;
  check(source.selectRoute(SITE, "/app", candidates) == system, "stale slot retained ownership");
}
}  // namespace

int main() {
  paths();
  ownership();
}
