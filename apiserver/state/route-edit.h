#pragma once

#include "state/route-rule.h"
#include "tenant-store.h"

#include <set>

namespace coworkerd::control {

// Prepare once for a route-changing request, before TenantStore::commit
// reads the base. Pass the returned edit to commit. The entry point supplies
// the writer, never the request body. Do not start a new edit to reconcile
// a publication whose outcome is still unknown. Name all Workers whose
// routes were submitted or activated, even on an identical resubmission.
// Omit the set for a whole-tenant replacement. Unrelated edits go to commit
// directly and never reapply path admission to stored routes.
// If supplied, rejected must outlive the edit. A storage error leaves it empty.
kj::Promise<Edit> prepareRouteEdit(state::ClaimStore&, state::RouteWriter, std::string tenantId,
    std::string defaultHost, bool pathRouting, Edit,
    std::optional<std::set<std::string>> submittedWorkers = std::nullopt,
    std::optional<state::RouteError>* rejected = nullptr);

}  // namespace coworkerd::control
