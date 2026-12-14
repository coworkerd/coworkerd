#pragma once

#include "hostname-claims.h"

#include <optional>
#include <span>
#include <string>
#include <string_view>

// docs/bucket-format.md §§5, 6.2, 7.2, 8. Validate only this tenant's
// routes and verified claims. Both the API and the internal tool obey the
// rule. Only the tool can write the reserved system tenant, default.
namespace coworkerd::state {

enum class RouteWriter { API, TOOL };
enum class RouteError { RESERVED_TENANT, UNCLAIMED_HOST, WRONG_PREFIX, INVALID_ROUTE, DUPLICATE_ROUTE };

// Paths are the path component, without the query. Hosts are canonical
// (bucket format §4). Supply the latest claims, never manifest entries
// presented as claims. A late read cannot supersede a larger sequence.
std::optional<std::string> pathTenant(std::string_view path);
std::optional<RouteError> checkRoute(RouteWriter, const Manifest&, const ManifestRoute&,
    std::string_view defaultHost, std::span<const Claim> verified, bool pathRouting = true);
std::optional<RouteError> checkRoutes(RouteWriter, const Manifest&, std::string_view defaultHost,
    std::span<const Claim> verified, bool pathRouting = true);
bool activeRoute(const Manifest&, const ManifestRoute&, std::string_view defaultHost,
    std::span<const Claim> verified, bool pathRouting = true);

// The catalog supplies the holder, or the path tenant and default. A
// missing tenant contributes no candidate. Re-evaluate against the current
// snapshot on publication or invalidation. No global route table is needed.
struct RouteCandidate {
  const Manifest& manifest;
  std::span<const Claim> verified;
};
struct RouteMatch {
  std::string tenantId, worker;
  bool operator==(const RouteMatch&) const = default;
};
std::optional<RouteMatch> selectRoute(std::string_view host, std::string_view path,
    std::span<const RouteCandidate> candidates, std::string_view defaultHost, bool pathRouting = true);

}  // namespace coworkerd::state
