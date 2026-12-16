#pragma once

#include "keys.h"
#include "namespaces.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

// docs/bucket-format.md §§5, 6.3, 8, 13. Keep both records permanently.
// A deleted mark overrides a late manifest. Only an internal system writer
// may create default. A tenant note is never an identity or a lookup key.
namespace coworkerd::state {

struct TenantRegistration {
  std::string tenantId;
  uint64_t createdUnixMs;
};
struct TenantDeletion {
  std::string tenantId;
  uint64_t deletedUnixMs;
};
std::string encodeRegistration(const TenantRegistration&);
std::optional<TenantRegistration> decodeTenantRegistration(std::string_view);
std::string encodeDeletion(const TenantDeletion&);
std::optional<TenantDeletion> decodeTenantDeletion(std::string_view);

enum class Creation { CREATED, ALREADY_EXISTS, DELETED, INVALID_ID };
enum class InitialState { ACTIVE, DELETING };
struct CreatedTenant {
  std::string tenantId;
  Creation result;
};

// An unknown outcome needs a read of this id, including for generated
// ids. A missing revision means only the reservation was attempted.
struct TenantWriteAttempt {
  std::string tenantId;
  std::optional<uint64_t> revision;
};
std::optional<TenantWriteAttempt> tenantWriteAttempt(const kj::Exception&);
// Preserve the original storage or conflict detail. The revision identifies
// the proposal for a fresh read, never proof that it was published.
void markTenantRevisionUnknown(kj::Exception&, ManifestKey attempted);

struct DeletedTenantPage {
  std::vector<std::string> tenantIds;
  std::string continuation;
};
struct TenantNamespacePage {
  std::vector<NamespaceRegistration> registrations;
  std::string continuation;
};

struct Manifest;
// The edit passed to the manifest writer by markDeleting(). Namespace
// entries stay until their individual deletion flows finish.
void markTenantDeleting(Manifest&);

// In-memory fakes schedule conditional creates independently of replies,
// replay requests after loss, or interrupt any deletion step. A caller may
// finish a live registration that lacks a manifest. Only the conditional
// creator of revision one wins. Other callers observe ALREADY_EXISTS.
class TenantRegistry {
public:
  virtual ~TenantRegistry() = default;
  virtual std::string randomId();
  // Conditional creates return false on collision. Only a failure marked
  // with markWriteOutcomeUnknown calls for read-back. Other errors propagate.
  virtual kj::Promise<bool> registerOnce(TenantRegistration) = 0;
  // Only confirmed absence returns nullopt. Reject malformed bodies.
  // registered() and deleted() verify the returned record against its key.
  virtual kj::Promise<std::optional<TenantRegistration>> registration(std::string tenantId) = 0;
  virtual kj::Promise<std::optional<TenantDeletion>> deletion(std::string tenantId) = 0;
  kj::Promise<bool> registered(std::string tenantId);
  kj::Promise<bool> deleted(std::string tenantId);
  // Count distinct revisions strictly above after, through all pages or
  // until two are seen. Zero starts before all retained revisions.
  virtual kj::Promise<unsigned> successors(std::string tenantId, uint64_t after) = 0;
  // One conditional create, no publication. Keep the exact proposal
  // (including writer and computation) for read-back within this request.
  // Both states compete for the same slot. DELETING is an empty tenant
  // that cannot serve or accept new namespaces, even before the mark.
  virtual kj::Promise<bool> initialManifest(std::string tenantId, InitialState) = 0;
  // True for our bytes, false for another writer's, nullopt for absence.
  virtual kj::Promise<std::optional<bool>> readInitialManifest(std::string tenantId) = 0;
  // Only after confirmation. Complete claims, current and the change entry.
  virtual kj::Promise<void> publish(ManifestKey) = 0;
  // Commit markTenantDeleting against the latest revision. Recompute on
  // contention. Only return once deletion is effective.
  virtual kj::Promise<void> markDeleting(std::string tenantId) = 0;
  // Run §9 for every class and database, including restores. Resume from
  // the remaining mappings on retry. Do not delete hostname claims.
  virtual kj::Promise<void> deleteNamespaces(std::string tenantId) = 0;
  virtual kj::Promise<void> removeCredentials(std::string tenantId) = 0;
  virtual kj::Promise<void> markDeletedOnce(TenantDeletion) = 0;
  virtual kj::Promise<void> removeDirectory(std::string tenantId) = 0;
  // Page the permanent marks, independently of any live tenant listing.
  virtual kj::Promise<DeletedTenantPage> listDeleted(std::string continuation, uint32_t limit) = 0;
  // Independently page namespace registrations, checking each body against
  // its key. Resume §9 at step 2 for a mark, data or unfinished uploads.
  // Empty unmarked orphans still follow §6.1.
  virtual kj::Promise<TenantNamespacePage> listNamespaces(std::string continuation, uint32_t limit) = 0;
  virtual kj::Promise<void> revisitNamespace(NamespaceRegistration) = 0;

private:
  friend kj::Promise<CreatedTenant> createTenant(TenantRegistry&, std::optional<std::string>, uint64_t);
  // Only after a confirmed reservation. A store that supports initial
  // hostname claims uses its ordinary conditional writer with an empty
  // base requirement. It must never update the winner on contention.
  virtual kj::Promise<Creation> createActive(std::string tenantId);
};

// For a successful conditional create or a matching read-back. A mark
// returns false. Two successors signal both isWriteConflict (read again)
// and isWriteOutcomeUnknown (do not recompute). Neither publishes anything.
kj::Promise<bool> publishTenantRevision(TenantRegistry&, ManifestKey);
kj::Promise<CreatedTenant> createTenant(TenantRegistry&, std::optional<std::string> requestedId,
    uint64_t nowUnixMs);
// On a bare registration compete for revision one in the deleting state.
// Finish namespaces, remove credentials, persist the mark and purge the
// directory. Each step tolerates retries. Times are request timestamps.
kj::Promise<void> deleteTenant(TenantRegistry&, std::string tenantId, uint64_t nowUnixMs);
// Return the next page token. Start again at the beginning on every pass,
// including after a restart. An empty token ends only this pass. The
// adapter owns a separate cursor history for each scan and rejects any
// repeat before returning the page. Use the usual object store page size.
kj::Promise<std::string> revisitDeletedTenants(TenantRegistry&, std::string continuation, uint32_t limit = 1000);
// One independent scan across namespaces, never one scan per deleted id.
kj::Promise<std::string> revisitTenantNamespaces(TenantRegistry&, std::string continuation, uint32_t limit = 1000);

}  // namespace coworkerd::state
