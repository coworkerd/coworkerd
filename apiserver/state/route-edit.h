#pragma once

#include "state/route-rule.h"
#include "tenant-store.h"

namespace coworkerd::control {

// Prepare once for a route-changing request, before TenantStore::commit
// reads the base. Pass the returned edit to commit. The entry point supplies
// the writer, never the request body. Do not start a new edit to reconcile
// a publication whose outcome is still unknown.
kj::Promise<Edit> prepareRouteEdit(state::ClaimStore&, state::RouteWriter, std::string tenantId,
    std::string defaultHost, bool pathRouting, Edit);

}  // namespace coworkerd::control
