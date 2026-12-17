#include "route-edit.h"

#include "tenancy.h"

#include <kj/debug.h>

#include <set>

namespace coworkerd::control {

kj::Promise<Edit> prepareRouteEdit(state::ClaimStore& claims, state::RouteWriter writer, std::string tenantId,
    std::string defaultHost, bool pathRouting, Edit edit,
    std::optional<std::set<std::string>> submittedWorkers,
    std::optional<state::RouteError>* rejected) {
  if (rejected) rejected->reset();
  KJ_REQUIRE(state::validTenantId(tenantId), "invalid route tenant");
  KJ_REQUIRE(tenantId != DEFAULT_TENANT || writer == state::RouteWriter::TOOL,
      "only the internal tool can edit the system tenant");

  // Discover names from this tenant only. This read cannot establish
  // ownership. A new pair in the proposal cannot authorize its own route.
  std::vector<state::Claim> latest;
  if (tenantId != DEFAULT_TENANT) {
    auto tenant = co_await claims.current(tenantId);
    requireStorage(!tenant || tenant->tenantId == tenantId, "wrong tenant in route lookup");
    KJ_REQUIRE(tenant.has_value() && tenant->status == "active", "no active tenant for route edit");
    for (const auto& [host, pair]: tenant->hostnames) {
      if (host == defaultHost) continue;
      auto claim = co_await claims.largest(host);
      if (!claim) continue;
      requireStorage(claim->hostname == host, "wrong hostname in claim response");
      latest.push_back(std::move(*claim));
    }
  }

  co_return Edit([writer, tenantId = std::move(tenantId), defaultHost = std::move(defaultHost),
      pathRouting, rejected, submittedWorkers = std::move(submittedWorkers),
      latest = std::move(latest), edit = std::move(edit)](const state::Manifest& base) {
    if (rejected) rejected->reset();
    // Each computation sees a fresh base after the claim reads. A proof
    // survives a conflict only while the exact pair remains listed (§5).
    KJ_REQUIRE(base.tenantId == tenantId, "route edit for a different tenant");
    KJ_REQUIRE(!base.readOnly, "cannot rewrite a tenant with unknown fields");
    KJ_REQUIRE(base.status == "active" || (tenantId == DEFAULT_TENANT && !base.revision),
        "cannot route a tenant being deleted");
    std::vector<state::Claim> verified;
    for (const auto& claim: latest) {
      if (state::ownsHostname(claim, base)) verified.push_back(claim);
    }
    auto result = edit(base);
    auto& next = result.manifest;
    KJ_REQUIRE(next.tenantId == tenantId, "route edit changed tenant");
    KJ_REQUIRE(next.status == "active", "cannot delete a tenant through a route edit");
    // A partial update must still reject collisions with stored
    // routes. Recheck any additional change made by the edit, even if
    // the caller didn't identify that Worker as part of the submission.
    auto validate = [&]() -> std::optional<state::RouteError> {
      if (!submittedWorkers) return state::checkRoutes(writer, next, defaultHost, verified, pathRouting);
      std::set<std::pair<std::string_view, std::string_view>> slots;
      for (const auto& [name, worker]: next.workers) {
        auto old = base.workers.find(name);
        bool changed = submittedWorkers->contains(name) || old == base.workers.end() ||
            old->second.routes != worker.routes || old->second.active != worker.active;
        for (const auto& route: worker.routes) {
          if (changed) {
            if (auto problem = state::checkRoute(writer, next, route, defaultHost, verified, pathRouting))
              return problem;
          }
          if (!slots.emplace(route.host, route.pathPrefix).second) return state::RouteError::DUPLICATE_ROUTE;
        }
      }
      return std::nullopt;
    };
    auto error = validate();
    if (error) {
      if (rejected) *rejected = *error;
      switch (*error) {
        case state::RouteError::RESERVED_TENANT: KJ_FAIL_REQUIRE("reserved route tenant");
        case state::RouteError::UNCLAIMED_HOST: KJ_FAIL_REQUIRE("tenant does not hold the route hostname");
        case state::RouteError::WRONG_PREFIX: KJ_FAIL_REQUIRE("path routing disabled or prefix outside tenant");
        case state::RouteError::INVALID_ROUTE: KJ_FAIL_REQUIRE("invalid route host or path");
        case state::RouteError::DUPLICATE_ROUTE: KJ_FAIL_REQUIRE("duplicate tenant route");
      }
      KJ_FAIL_REQUIRE("tenant route refused");
    }
    return result;
  });
}

}  // namespace coworkerd::control
