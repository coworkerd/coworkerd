#pragma once

#include "tenant-store.h"

#include <cstddef>

// docs/bucket-format.md §§5, 6.1, 6.3, 7.2 and 9. TenantMaintenance and its
// adapter TenantMaintenanceStorage are declared in tenant-store.h and
// implemented in tenant-maintenance.c++. None of it runs on the request path.
//
// Each repair, sweep or prune page first checks the tenant under §5. A
// deleting revision or a permanent mark ends ordinary work for that tenant.
// The deletion flows of §§6.3 and 9 run separately and are never blocked.
//
// What the adapter binds:
// - scan(tenantId) pages the objects below tenants/<tenant id>/ and the
//   namespace registrations whose record names that tenant, each with its
//   store age, in one opaque continuation order. Unknown names are skipped.
//   A registration entry is only a candidate: the sweep reads it again.
// - reportMissing is called once per version and missing or corrupt object
//   in the latest revision's content graph, on every sweep pass.
// - reportDeleted is called for every mapping of the latest revision whose
//   registration is missing, mismatched or marked, on every sweep pass.
// - reportUnreferenced is the only outcome for old unreferenced content.
//   Nothing here deletes content. removeRevision is used by prune alone.
// - The namespace store supplies permanentlyDeleted for the §9 flow that an
//   orphan mark starts.
namespace coworkerd::control {

// A sweep pass keeps its listing guard between calls. Beyond this many open
// passes the least recently used one is dropped, and resuming it seeds a new
// guard with its token. Ordinary traffic reaches this bound when more than
// 64 tenant passes are left open at once, for example when the caller stops
// paging tenants that began deletion.
inline constexpr size_t MAINTENANCE_OPEN_SCANS = 64;

// Orphan registrations observed and waiting for a later tenant revision.
// Dropping one only means the next sweep needs fresh evidence. Ordinary
// traffic reaches this bound when more than 4,096 interrupted namespace
// introductions wait at once for a later revision of their tenants.
inline constexpr size_t MAINTENANCE_ORPHAN_CANDIDATES = 4096;

// A repair rereads the tenant after writing its hint and corrects a hint
// that a concurrent publication overtook. Ordinary traffic reaches this
// bound when a tenant commits a new revision during each of four rounds.
inline constexpr unsigned MAINTENANCE_HINT_ROUNDS = 4;

}  // namespace coworkerd::control
