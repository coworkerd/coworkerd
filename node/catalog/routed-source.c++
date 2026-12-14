#include "routed-source.h"

#include "state/route-rule.h"

#include <kj/debug.h>

namespace coworkerd::catalog {

Tenant RoutedSource::selectRoute(std::string_view host, std::string_view path,
    std::span<const Tenant> candidates) const {
  std::vector<state::RouteCandidate> views;
  views.reserve(candidates.size());
  for (const auto& tenant: candidates) {
    KJ_REQUIRE(tenant != nullptr, "missing route candidate");
    views.push_back({tenant->manifest, tenant->verified});
  }
  auto match = state::selectRoute(host, path, views, defaultHost, pathRouting);
  if (!match) return {};
  Tenant winner;
  for (const auto& tenant: candidates) {
    if (tenant->manifest.tenantId != match->tenantId) continue;
    KJ_REQUIRE(winner == nullptr, "two snapshots for the same route tenant");
    winner = tenant;
  }
  KJ_REQUIRE(winner != nullptr, "route matched a tenant outside the request");
  return winner;
}

std::optional<std::string> RoutedSource::selectWorker(
    std::string_view host, std::string_view path, const Tenant& selected) const {
  if (!selected) return std::nullopt;
  state::RouteCandidate view{selected->manifest, selected->verified};
  auto match = state::selectRoute(host, path, {&view, 1}, defaultHost, pathRouting);
  if (!match) return std::nullopt;
  return std::move(match->worker);
}

}  // namespace coworkerd::catalog
