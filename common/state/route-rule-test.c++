#include "route-rule.h"

#include <algorithm>
#include <array>
#include <iostream>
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
  size_t index = 0;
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
    const auto context = " row " + std::to_string(++index) + " " + row.route.host + row.route.pathPrefix;
    for (auto writer : {RouteWriter::API, RouteWriter::TOOL}) {
      if (checkRoute(writer, a, row.route, HOST, row.claims, row.enabled) != row.error)
        throw std::runtime_error((writer == RouteWriter::API ? "API" : "tool") + context);
    }
    if (activeRoute(a, row.route, HOST, row.claims, row.enabled) != !row.error)
      throw std::runtime_error("installation" + context);
  }
  auto system = tenant("default");
  check(checkRoutes(RouteWriter::API, system, HOST, {}) == RESERVED_TENANT, "empty system write");
  system.workers["one"].routes = {{"*", "/"}};
  check(checkRoute(RouteWriter::API, system, {"*", "/"}, HOST, {}) == RESERVED_TENANT, "API system route");
  check(!checkRoutes(RouteWriter::TOOL, system, HOST, {}, false), "internal system write");
  system.workers["two"].routes = {{"*", "/"}};
  check(checkRoutes(RouteWriter::TOOL, system, HOST, {}) == DUPLICATE_ROUTE, "duplicate within tenant");
  a.workers["one"].routes = {{"*", "/a"}};
  a.workers["two"].routes = {{"*", "/a"}};
  check(checkRoutes(RouteWriter::API, a, HOST, {}) == DUPLICATE_ROUTE, "per-tenant slot");
  a.workers["two"].routes = {{"*", "/ab"}};
  check(checkRoutes(RouteWriter::TOOL, a, HOST, {}) == WRONG_PREFIX, "ordinary tool replacement");
  a.status = "deleting";
  check(!activeRoute(a, {"*", "/a"}, HOST, {}, true), "deleting tenant");
  for (auto path : {"", "/", "//a", "/-a", "/a-", "/A", "/a.b", "a/b", "/a%2Fb"})
    check(!pathTenant(path), "invalid tenant segment");
  check(!pathTenant("/" + std::string(64, 'a')), "oversized tenant");
  check(pathTenant("/ab/x") == "ab" && pathTenant("/a") == "a", "whole segment");
}

// A pair that agrees byte for byte still needs to be a valid, live claim.
void invalidClaims() {
  auto system = tenant("default");
  system.workers["fallback"].routes = {{"*", "/"}};
  struct Row {
    Claim claim;
    std::string status = "active";
  };
  for (const auto& [claim, status] : std::vector<Row>{
      {{CUSTOM, "a", "", 1}}, {{CUSTOM, "a", "one", 0}},
      {{CUSTOM, "a", std::string("x\0y", 3), 1}}, {{CUSTOM, "A", "one", 1}},
      {{"bad.host.", "a", "one", 1}}, {{CUSTOM, "a", "one", 1}, "deleting"}}) {
    auto m = tenant(claim.tenantId);
    m.status = status;
    m.hostnames[claim.hostname] = {claim.number, claim.sequence};
    m.workers["app"].routes = {{claim.hostname, "/"}};
    const std::array claims{claim};
    for (auto writer : {RouteWriter::API, RouteWriter::TOOL})
      check(checkRoutes(writer, m, HOST, claims) == RouteError::UNCLAIMED_HOST, "invalid pair");
    const std::array views{RouteCandidate{m, claims}, RouteCandidate{system, {}}};
    check(selectRoute(claim.hostname, "/", views, HOST) == RouteMatch{"default", "fallback"},
        "invalid pair cannot suppress system routes");
  }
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
  check(selectRoute(HOST, "/a/x", justA, HOST) == RouteMatch{"a", "exact"}, "exact in a tenant");
  check(selectRoute(HOST, "/a/xy", justA, HOST) == RouteMatch{"a", "short"}, "whole prefix");
  check(!selectRoute(HOST, "/a", justA, HOST, false), "disabled ordinary selection");
  check(selectRoute(HOST, "/a", justA, HOST) == RouteMatch{"a", "short"}, "bare first segment");
  a.workers["deep"].routes = {{"*", "/a/x/y/"}};
  check(selectRoute(HOST, "/a/x/y/z", candidates, HOST) == RouteMatch{"a", "deep"},
      "longer wildcard beats shorter exact host");
  check(selectRoute(HOST, "/a/x/y", candidates, HOST) == RouteMatch{"a", "exact"},
      "trailing slash in prefix");
  const std::array both{RouteCandidate{a, {}}, RouteCandidate{ab, {}}};
  check(selectRoute(HOST, "/ab/x", both, HOST) == RouteMatch{"ab", "other"}, "distinct tenant ids");
  check(!selectRoute(CUSTOM, "/ab", justA, HOST), "unrelated tenant");
  check(selectRoute(CUSTOM, "/a/x", justA, HOST) == RouteMatch{"a", "nested"}, "longest on unclaimed host");
  check(!selectRoute("bad/name", "/a", candidates, HOST), "invalid request host");
  const std::array justSystem{RouteCandidate{system, {}}};
  check(selectRoute(CUSTOM, "/missing", justSystem, HOST) == RouteMatch{"default", "fallback"}, "absent tenant");
  check(!selectRoute(CUSTOM, "/missing", {}, HOST), "empty catalog");
  const std::array claims{Claim{CUSTOM, "ab", "claim", 3}};
  ab.hostnames[CUSTOM] = {"claim", 3};
  const std::array held{RouteCandidate{ab, claims}, RouteCandidate{system, {}}};
  check(!selectRoute(CUSTOM, "/a", held, HOST), "claimed miss cannot reach system");
  ab.workers["held"].routes = {{CUSTOM, "/a"}};
  check(selectRoute(CUSTOM, "/a", held, HOST, false) == RouteMatch{"ab", "held"}, "holder alone");
  const std::array justHolder{RouteCandidate{ab, claims}};
  check(selectRoute(CUSTOM, "/a", justHolder, HOST) == RouteMatch{"ab", "held"}, "cold holder");
  check(selectRoute(CUSTOM, "/ab", held, HOST) == RouteMatch{"ab", "other"}, "holder wildcard");
  check(!selectRoute(CUSTOM, "/missing", justHolder, HOST), "no matching route");
  const std::array newer{Claim{CUSTOM, "other", "next", 4}};
  const std::array stale{RouteCandidate{ab, claims}, RouteCandidate{system, newer}};
  ab.workers["held"].routes.push_back({CUSTOM, "/ab"});
  check(selectRoute(CUSTOM, "/ab", stale, HOST) == RouteMatch{"ab", "other"},
      "a stale exact route must not beat the path route");
  const std::array swapped{stale[1], stale[0]};
  check(selectRoute(CUSTOM, "/ab", swapped, HOST) == RouteMatch{"ab", "other"}, "latest across candidates");
  ab.hostnames.clear();
  check(selectRoute(CUSTOM, "/a", held, HOST) == RouteMatch{"default", "fallback"}, "removed claim");
}

// A release precedes a new manifest pair and then its claim. Both
// publication of a route and completion of the old read can occur at any
// step. Inspect the decision after every event, including while pending.
void interleavings() {
  enum Event { RELEASE, READD, CLAIM, PUBLISH, LATE_READ };
  std::array order{RELEASE, READD, CLAIM, PUBLISH, LATE_READ};
  size_t tested = 0;
  do {
    if (std::ranges::find(order, RELEASE) > std::ranges::find(order, READD) ||
        std::ranges::find(order, READD) > std::ranges::find(order, CLAIM)) continue;
    ++tested;
    auto a = tenant("a"), system = tenant("default");
    system.workers["fallback"].routes = {{"*", "/"}};
    const Claim old{CUSTOM, "a", "old", 1};
    std::vector<Claim> reads{old};
    a.hostnames[CUSTOM] = {"old", 1};
    const ManifestRoute route{CUSTOM, "/a"};
    bool owns = true, published = false;
    for (auto event : order) {
      switch (event) {
        case RELEASE:
          a.hostnames.clear();
          owns = false;
          break;
        case READD:
          a.hostnames[CUSTOM] = {"new", 2};
          break;
        case CLAIM:
          reads.push_back({CUSTOM, "a", "new", 2});
          owns = true;
          break;
        case PUBLISH:
          a.workers["app"].routes = {route};
          published = true;
          break;
        case LATE_READ:
          reads.push_back(old);
          break;
      }
      for (auto writer : {RouteWriter::API, RouteWriter::TOOL}) {
        check(!checkRoute(writer, a, route, HOST, reads) == owns, "claim at write time");
      }
      check(activeRoute(a, route, HOST, reads) == owns, "claim at installation");
      std::optional<RouteMatch> expected;
      if (!owns) expected = RouteMatch{"default", "fallback"};
      else if (published) expected = RouteMatch{"a", "app"};
      const std::array views{RouteCandidate{a, reads}, RouteCandidate{system, {}}};
      auto permitted = std::span(views).first(owns ? 1 : 2);
      check(selectRoute(CUSTOM, "/a", permitted, HOST) == expected, "permitted candidates");
      check(selectRoute(CUSTOM, "/a", views, HOST) == expected, "late read or claimed miss");
    }
  } while (std::next_permutation(order.begin(), order.end()));
  check(tested == 20, "all legal orders");
}
}  // namespace

int main() {
  try {
    writers();
    invalidClaims();
    selection();
    interleavings();
  } catch (const std::exception& e) {
    std::cerr << "route rule failed: " << e.what() << '\n';
    return 1;
  }
}
