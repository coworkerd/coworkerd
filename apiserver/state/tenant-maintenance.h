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
// - Old content in the graph walked at the start of a pass is skipped on a
//   page only while a §5 read after that page's listing still finds the
//   walked revision. Otherwise it goes through the checks below.
// - reportUnreferenced follows an age check, a reference check and a second
//   age read. That read must show that the copy present then was written at
//   least the minimum before the reference check began: its age covers the
//   minimum, MAINTENANCE_AGE_RESOLUTION_MS and the growth of the tenant
//   registration's age from before the reference check until after the
//   second read. ageMs must therefore answer for tenant-ids/<tenant id>,
//   which is created once and never rewritten (§6.3). Only store ages are
//   compared; the local clock plays no part.
// - reportUnreferenced is the only outcome for old unreferenced content.
//   Nothing here deletes content. removeRevision is used by prune alone.
// - The namespace store supplies permanentlyDeleted for the §9 flow that an
//   orphan mark starts.
namespace coworkerd::control {

// One serial cursor per pruning. Retain a validated page until every
// removal is confirmed, including across cancellation or a lost reply.
class RevisionPrune {
public:
  RevisionPrune(std::string tenant, uint64_t keep): tenant(std::move(tenant)), keep(keep) {}
  KJ_DISALLOW_COPY_AND_MOVE(RevisionPrune);

private:
  friend class TenantMaintenance;
  const std::string tenant;
  const uint64_t keep;
  uint64_t keepFrom = 0, removed = 0;
  bool attempted = false;
  ListingProgress progress{ListingProgress::Scope::INCREMENTAL};
  std::optional<ObjectListingPage> page;
  size_t index = 0;
  std::string token;
};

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
// When the table is full, a tenant takes a candidate from the tenant holding
// the most if that one holds at least two more. Otherwise it may only replace
// one of its own candidates that was already revisited, or its registration
// waits for a later sweep. A tenant's last candidate is never taken by
// another tenant, so one tenant's orphans cannot keep another's from being
// checked. Orphans of a permanently deleted tenant need no evidence and take
// no slot (§6.3). A candidate that is dropped is observed again, which delays
// its cleanup to a later revision of its tenant. Ordinary traffic reaches this
// bound when more than 4,096 interrupted namespace introductions wait at once
// for later revisions. A tenant without a candidate waits only while 4,096
// other tenants each hold one.
inline constexpr size_t MAINTENANCE_ORPHAN_CANDIDATES = 4096;

// Store ages are differences of whole-second HTTP dates (Date minus
// Last-Modified), so a reported age can exceed the true age by up to this
// much. It delays an unreferenced-content report by at most this long plus
// the store time the reference check takes.
inline constexpr uint64_t MAINTENANCE_AGE_RESOLUTION_MS = 1000;

// A repair rereads the tenant after writing its hint and corrects a hint
// that a concurrent publication overtook. Ordinary traffic reaches this
// bound when a tenant commits a new revision during each of four rounds.
inline constexpr unsigned MAINTENANCE_HINT_ROUNDS = 4;

}  // namespace coworkerd::control
