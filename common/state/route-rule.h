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
enum class RouteError { RESERVED_TENANT, UNCLAIMED_HOST, WRONG_PREFIX };

// Supply fake latest claims, including a stale pair and a pending add.
// A manifest entry alone cannot route a request. On the default host match
// a complete first path segment, so /app2 cannot stand in for /app.
std::optional<std::string> pathTenant(std::string_view path);
std::optional<RouteError> checkRoute(RouteWriter, const Manifest&, const ManifestRoute&,
    std::string_view defaultHost, std::span<const Claim> verified);
bool activeRoute(const Manifest&, const ManifestRoute&, std::string_view defaultHost,
    std::span<const Claim> verified);

}  // namespace coworkerd::state
