#include "route-rule.h"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <vector>

namespace {
using namespace coworkerd::state;
using coworkerd::ManifestRoute;
constexpr auto HOST = "entry.example";
constexpr auto CUSTOM = "site.example";

void check(bool ok, const char* rule) {
  if (!ok) throw std::runtime_error(rule);
}

Manifest tenant(std::string id) {
  Manifest m{};
  m.tenantId = std::move(id);
  m.status = "active";
  return m;
}

void writers() {
  auto a = tenant("a");
  a.hostnames[CUSTOM] = {"one", 1};
  const Claim owner{CUSTOM, "a", "one", 1};
  struct Row {
    ManifestRoute route;
    bool enabled;
    std::vector<Claim> claims;
    std::optional<RouteError> error;
  };
  using enum RouteError;
  for (const auto& row : std::vector<Row>{
      {{"*", "/a"}, true, {}, {}},
      {{HOST, "/a/nested"}, true, {}, {}},
      {{"*", "/ab"}, true, {}, WRONG_PREFIX},
      {{HOST, "/ab/x"}, true, {}, WRONG_PREFIX},
      {{"*", "/a"}, false, {}, WRONG_PREFIX},
      {{HOST, "/a/"}, false, {}, WRONG_PREFIX},
      {{"*", "/a%2fb"}, true, {}, WRONG_PREFIX},
      {{CUSTOM, "/"}, false, {owner}, {}},
      {{CUSTOM, "/"}, true, {}, UNCLAIMED_HOST},
      {{CUSTOM, "/a"}, true, {{CUSTOM, "ab", "one", 1}}, UNCLAIMED_HOST},
      {{CUSTOM, "/"}, true, {{CUSTOM, "a", "other", 1}}, UNCLAIMED_HOST},
      {{CUSTOM, "/"}, true, {{CUSTOM, "a", "one", 2}}, UNCLAIMED_HOST},
      {{CUSTOM, "/"}, true, {{"other.example", "a", "one", 1}}, UNCLAIMED_HOST},
      {{CUSTOM, "/"}, true, {owner, {CUSTOM, "b", "two", 2}}, UNCLAIMED_HOST},
      {{CUSTOM, "/"}, true, {{CUSTOM, "b", "two", 2}, owner}, UNCLAIMED_HOST},
      {{"*", "a"}, true, {}, INVALID_ROUTE},
      {{"bad/name", "/"}, true, {}, INVALID_ROUTE},
  }) {
    for (auto writer : {RouteWriter::API, RouteWriter::TOOL}) {
      check(checkRoute(writer, a, row.route, HOST, row.claims, row.enabled) == row.error, "write rule");
    }
    check(activeRoute(a, row.route, HOST, row.claims, row.enabled) == !row.error, "installation rule");
  }
  auto system = tenant("default");
  check(checkRoutes(RouteWriter::API, system, HOST, {}) == RESERVED_TENANT, "empty system write");
  system.workers["one"].routes = {{"*", "/"}};
  check(checkRoute(RouteWriter::API, system, {"*", "/"}, HOST, {}) == RESERVED_TENANT, "API system route");
  check(!checkRoutes(RouteWriter::TOOL, system, HOST, {}, false), "internal system write");
  system.workers["two"].routes = {{"*", "/"}};
  check(checkRoutes(RouteWriter::TOOL, system, HOST, {}) == DUPLICATE_ROUTE, "duplicate within tenant");
  a.status = "deleting";
  check(!activeRoute(a, {"*", "/a"}, HOST, {}, true), "deleting tenant");
  for (auto path : {"", "/", "//a", "/-a", "/a-", "/A", "/a.b", "a/b", "/a%2Fb"})
    check(!pathTenant(path), "invalid tenant segment");
  check(!pathTenant("/" + std::string(64, 'a')), "oversized tenant");
  check(pathTenant("/ab/x") == "ab" && pathTenant("/a") == "a", "whole segment");
}

void selection() {
  auto a = tenant("a"), ab = tenant("ab"), system = tenant("default");
  a.workers["short"].routes = {{"*", "/a"}};
  a.workers["nested"].routes = {{"*", "/a/x"}};
  a.workers["exact"].routes = {{HOST, "/a/x"}};
  ab.workers["other"].routes = {{"*", "/ab"}};
  system.workers["fallback"].routes = {{"*", "/"}, {"*", "/a"}, {HOST, "/a"}};
  system.workers["tie"].routes = {{"*", "/a/x"}};
  std::array candidates{RouteCandidate{a, {}}, RouteCandidate{system, {}}};
  for (int order = 0; order < 2; ++order) {
    const std::array reverse{candidates[1], candidates[0]};
    const auto& views = order ? reverse : candidates;
    check(selectRoute(HOST, "/a/x/z", views, HOST) == RouteMatch{"a", "exact"}, "exact before wildcard");
    check(selectRoute(CUSTOM, "/a/x/z", views, HOST) == RouteMatch{"default", "tie"}, "system on equal match");
    check(selectRoute(HOST, "/a/xyz", views, HOST) == RouteMatch{"default", "fallback"}, "prefix boundary");
    check(selectRoute(HOST, "/a/x", views, HOST, false) == RouteMatch{"default", "tie"}, "disabled path");
  }
  const std::array justA{RouteCandidate{a, {}}};
  check(!selectRoute(CUSTOM, "/ab", justA, HOST), "unrelated tenant");
  check(selectRoute(CUSTOM, "/a/x", justA, HOST) == RouteMatch{"a", "nested"}, "longest on unclaimed host");
  const std::array justSystem{RouteCandidate{system, {}}};
  check(selectRoute(CUSTOM, "/missing", justSystem, HOST) == RouteMatch{"default", "fallback"}, "absent tenant");
  check(!selectRoute(CUSTOM, "/missing", {}, HOST), "empty catalog");
  const std::array claims{Claim{CUSTOM, "ab", "claim", 3}};
  ab.hostnames[CUSTOM] = {"claim", 3};
  const std::array held{RouteCandidate{ab, claims}, RouteCandidate{system, {}}};
  check(!selectRoute(CUSTOM, "/a", held, HOST), "claimed miss cannot reach system");
  ab.workers["held"].routes = {{CUSTOM, "/a"}};
  check(selectRoute(CUSTOM, "/a", held, HOST, false) == RouteMatch{"ab", "held"}, "holder alone");
  ab.hostnames.clear();
  check(selectRoute(CUSTOM, "/a", held, HOST) == RouteMatch{"default", "fallback"}, "removed claim");
}
}  // namespace

int main() {
  writers();
  selection();
}
