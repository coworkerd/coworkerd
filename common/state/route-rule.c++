#include "route-rule.h"

#include "tenancy.h"

#include <set>
#include <tuple>

namespace coworkerd::state {
namespace {
const Claim* latest(std::string_view host, std::span<const Claim> claims) {
  const Claim* result = nullptr;
  for (const auto& claim : claims) {
    if (claim.hostname == host && (!result || result->sequence < claim.sequence)) result = &claim;
  }
  return result;
}

bool matches(const Manifest& tenant, const Claim& claim) {
  if (tenant.status != "active" || claim.tenantId != tenant.tenantId || !validTenantId(claim.tenantId) ||
      !hostnameValid(claim.hostname) || claim.number.empty() || claim.number.contains('\0') ||
      claim.sequence == 0) return false;
  auto it = tenant.hostnames.find(claim.hostname);
  return it != tenant.hostnames.end() && it->second.number == claim.number &&
      it->second.sequence == claim.sequence;
}

bool matchesPrefix(std::string_view path, std::string_view prefix) {
  return path.starts_with(prefix) &&
      (path.size() == prefix.size() || prefix.ends_with('/') || path[prefix.size()] == '/');
}
}  // namespace

std::optional<std::string> pathTenant(std::string_view path) {
  if (!path.starts_with('/')) return std::nullopt;
  path.remove_prefix(1);
  auto id = path.substr(0, path.find('/'));
  if (!validTenantId(id)) return std::nullopt;
  return std::string(id);
}

std::optional<RouteError> checkRoute(RouteWriter writer, const Manifest& tenant,
    const ManifestRoute& route, std::string_view defaultHost, std::span<const Claim> verified,
    bool pathRouting) {
  if (writer == RouteWriter::API && tenant.tenantId == DEFAULT_TENANT) return RouteError::RESERVED_TENANT;
  if (!route.pathPrefix.starts_with('/') || route.host.empty() || route.host.contains('/'))
    return RouteError::INVALID_ROUTE;
  if (tenant.tenantId == DEFAULT_TENANT) return std::nullopt;
  if (route.host == "*" || route.host == defaultHost) {
    if (!pathRouting || pathTenant(route.pathPrefix) != tenant.tenantId) return RouteError::WRONG_PREFIX;
  } else {
    auto claim = latest(route.host, verified);
    if (!claim || !matches(tenant, *claim)) return RouteError::UNCLAIMED_HOST;
  }
  return std::nullopt;
}

std::optional<RouteError> checkRoutes(RouteWriter writer, const Manifest& tenant, std::string_view defaultHost,
    std::span<const Claim> verified, bool pathRouting) {
  // Even an empty replacement writes the reserved tenant.
  if (writer == RouteWriter::API && tenant.tenantId == DEFAULT_TENANT) return RouteError::RESERVED_TENANT;
  std::set<std::pair<std::string_view, std::string_view>> slots;
  for (const auto& [name, worker] : tenant.workers) {
    for (const auto& route : worker.routes) {
      if (auto error = checkRoute(writer, tenant, route, defaultHost, verified, pathRouting)) return error;
      if (!slots.emplace(route.host, route.pathPrefix).second) return RouteError::DUPLICATE_ROUTE;
    }
  }
  return std::nullopt;
}

bool activeRoute(const Manifest& tenant, const ManifestRoute& route, std::string_view defaultHost,
    std::span<const Claim> verified, bool pathRouting) {
  return tenant.status == "active" &&
      !checkRoute(RouteWriter::TOOL, tenant, route, defaultHost, verified, pathRouting);
}

std::optional<RouteMatch> selectRoute(std::string_view host, std::string_view path,
    std::span<const RouteCandidate> candidates, std::string_view defaultHost, bool pathRouting) {
  if (host.contains('/')) return std::nullopt;
  // Decide ownership before looking for any matching prefix. A miss on
  // a claimed host must never fall through to the system tenant.
  const Claim* claim = nullptr;
  if (host != defaultHost) {
    for (const auto& candidate : candidates) {
      auto found = latest(host, candidate.verified);
      if (found && (!claim || found->sequence > claim->sequence)) claim = found;
    }
  }
  const Manifest* holder = nullptr;
  if (claim) {
    for (const auto& candidate : candidates) {
      if (matches(candidate.manifest, *claim)) holder = &candidate.manifest;
    }
  }
  const auto current = claim ? std::span(claim, 1) : std::span<const Claim>();
  const auto id = pathTenant(path);
  std::optional<RouteMatch> result;
  std::tuple<size_t, bool, bool> best{};
  for (const auto& candidate : candidates) {
    const auto& tenant = candidate.manifest;
    const bool system = tenant.tenantId == DEFAULT_TENANT;
    if (holder ? &tenant != holder : (!system && tenant.tenantId != id)) continue;
    for (const auto& [name, worker] : tenant.workers) {
      for (const auto& route : worker.routes) {
        if (route.host != host && route.host != "*") continue;
        if (!matchesPrefix(path, route.pathPrefix) ||
            !activeRoute(tenant, route, defaultHost, current, pathRouting)) continue;
        // RoutingView::select orders by length, then exact host. Only
        // an equal slot needs the system tie-break from §7.2.
        auto rank = std::tuple(route.pathPrefix.size(), route.host == host, system);
        if (rank > best) {
          best = rank;
          result = RouteMatch{tenant.tenantId, name};
        }
      }
    }
  }
  return result;
}
}  // namespace coworkerd::state
