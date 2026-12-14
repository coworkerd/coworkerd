#include "runtime-consumers.h"

#include "deployment.h"
#include "state/route-rule.h"

#include <kj/debug.h>

#include <utility>

namespace coworkerd::catalog {

std::string runtimeHostname(std::string authority) {
  const auto colon = authority.find(':');
  if (colon != std::string::npos && colon + 1 < authority.size() &&
      authority.find_first_not_of("0123456789", colon + 1) == std::string::npos)
    authority.resize(colon);
  return requestHost(authority);
}

kj::Promise<RuntimeSelection> selectRuntimeRoute(std::string authority, std::string path,
    std::string defaultHost, std::optional<Lookup> checked, RouteLookup lookup) {
  Lookup result;
  if (checked) result = std::move(*checked);
  else result = co_await lookup(authority, path);
  if (auto error = std::get_if<LookupError>(&result)) co_return *error;

  auto tenant = std::get<Tenant>(std::move(result));
  if (!tenant) co_return LookupError::STORAGE_UNAVAILABLE;
  const auto host = runtimeHostname(std::move(authority));
  if (checked) {
    // A stale retained proof must not expose even a wildcard path on
    // this tenant. Never retry a rejected proof through the path lookup.
    const state::Claim* latest = nullptr;
    for (const auto& claim : tenant->verified)
      if (claim.hostname == host && (!latest || claim.sequence > latest->sequence)) latest = &claim;
    if (!latest || !state::ownsHostname(*latest, tenant->manifest)) co_return LookupError::NOT_FOUND;
  }

  // TenantCatalog already ranked the candidates. Resolve the Worker
  // against just the winner, without looking up its id again.
  if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
  const state::RouteCandidate candidate{tenant->manifest, tenant->verified};
  auto hit = state::selectRoute(host, path, {&candidate, 1}, runtimeHostname(std::move(defaultHost)));
  if (!hit) co_return LookupError::NOT_FOUND;
  co_return RuntimeRoute{std::move(tenant), std::move(hit->worker)};
}

RuntimeRequest::RuntimeRequest(RuntimeRoute selected, RequestTenants resolved)
    : pair(std::move(resolved)), name(std::move(selected.worker)) {
  KJ_REQUIRE(pair.source != nullptr && pair.source == selected.source, "source changed during resolution");
  const auto& source = pair.source->manifest;
  KJ_REQUIRE(source.workers.contains(name), "missing selected Worker");
  KJ_REQUIRE(source.outbound.has_value() == pair.outbound.has_value(), "incomplete policy resolution");
  if (source.outbound) {
    const auto& target = *pair.outbound;
    KJ_REQUIRE(target != nullptr && target->manifest.tenantId == tenantOf(source.outbound->worker),
        "wrong outbound tenant");
    KJ_REQUIRE(target->manifest.tenantId != source.tenantId || target == pair.source,
        "mixed revisions of one tenant");
  }
}

}  // namespace coworkerd::catalog
