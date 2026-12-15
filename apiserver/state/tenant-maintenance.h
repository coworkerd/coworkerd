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
//   in the latest revision's content graph, on every sweep pass. Every
//   object is read and verified, leaves included.
// - reportDeleted is called for every mapping of the latest revision whose
//   registration is missing, mismatched or marked, deleting mappings
//   included, on every sweep pass.
// - reportUnreferenced follows an age check, a reference check and a second
//   age check that shows the object was not replaced in between.
// - reportUnreferenced is the only outcome for old unreferenced content.
//   Nothing here deletes content. removeRevision is used by prune alone.
// - The namespace store supplies permanentlyDeleted for the §9 flow that an
//   orphan mark starts.
namespace coworkerd::control {

// The listing guards are ListingProgress from common/object-store.h.
// - The §5 read lists the revisions above its hint under a bulk guard of
//   99,999 further pages. Ordinary traffic does not reach it, because
//   pruning keeps few revisions.
// - A sweep pass and a prune each keep one incremental guard, which fails
//   after 131,072 continuations. A sweep reaches it when one tenant holds
//   more than 131,072 pages of objects and registrations at the caller's
//   limit, so callers page with a limit near the store's listing page.
//
// A sweep pass keeps its listing guard between calls. Beyond this many open
// passes the least recently used one is dropped, and resuming it seeds a new
// guard with its token. Ordinary traffic reaches this bound when more than
// 64 tenant passes are left open at once, for example when the caller stops
// paging tenants that began deletion.
inline constexpr size_t MAINTENANCE_OPEN_SCANS = 64;

// Orphan registrations observed and waiting for a later tenant revision.
// When the table is full, a new registration displaces only a candidate
// that was already revisited, and otherwise waits for a later sweep. A
// candidate whose tenant advances before its first revisit is therefore
// checked whatever other tenants hold. A candidate dropped later is
// observed again, which delays its cleanup to a later revision.
// Ordinary traffic reaches this bound when more than 4,096 interrupted
// namespace introductions wait at once for a later revision of their tenants.
inline constexpr size_t MAINTENANCE_ORPHAN_CANDIDATES = 4096;

// A repair rereads the tenant after writing its hint and corrects a hint
// that a concurrent publication overtook. Ordinary traffic reaches this
// bound when a tenant commits a new revision during each of four rounds.
inline constexpr unsigned MAINTENANCE_HINT_ROUNDS = 4;

}  // namespace coworkerd::control
