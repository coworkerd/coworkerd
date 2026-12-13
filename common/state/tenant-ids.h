#pragma once

#include "keys.h"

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
struct CreatedTenant {
  std::string tenantId;
  Creation result;
};

struct DeletedTenantPage {
  std::vector<std::string> tenantIds;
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
  virtual kj::Promise<bool> registered(std::string tenantId) = 0;
  virtual kj::Promise<bool> deleted(std::string tenantId) = 0;
  // Count distinct revisions strictly above after, through all pages or
  // until two are seen. Zero starts before all retained revisions.
  virtual kj::Promise<unsigned> successors(std::string tenantId, uint64_t after) = 0;
  // One conditional create, no publication. Keep the exact proposal
  // (including writer and computation) for read-back within this request.
  virtual kj::Promise<bool> initialManifest(std::string tenantId) = 0;
  // True for our bytes, false for another writer's, nullopt for absence.
  virtual kj::Promise<std::optional<bool>> readInitialManifest(std::string tenantId) = 0;
  // Only after confirmation. Complete claims, current and the change entry.
  virtual kj::Promise<void> publish(ManifestKey) = 0;
  // Commit markTenantDeleting against the latest revision, if present.
  virtual kj::Promise<void> markDeleting(std::string tenantId) = 0;
  // Run §9 for every class and database, including restores. Resume from
  // the remaining mappings on retry. Do not delete hostname claims.
  virtual kj::Promise<void> deleteNamespaces(std::string tenantId) = 0;
  virtual kj::Promise<void> removeCredentials(std::string tenantId) = 0;
  virtual kj::Promise<void> markDeletedOnce(TenantDeletion) = 0;
  virtual kj::Promise<void> removeDirectory(std::string tenantId) = 0;
  // Page the permanent marks, independently of any live tenant listing.
  virtual kj::Promise<DeletedTenantPage> listDeleted(std::string continuation, uint32_t limit) = 0;
};

// For a successful conditional create or a matching read-back. A mark
// returns false. Two successors fail with isWriteOutcomeUnknown, never a
// retryable write conflict. Neither outcome publishes anything.
kj::Promise<bool> publishTenantRevision(TenantRegistry&, ManifestKey);
kj::Promise<CreatedTenant> createTenant(TenantRegistry&, std::optional<std::string> requestedId,
    uint64_t nowUnixMs);
// Mark deleting if a manifest exists. Finish namespaces, remove credentials,
// persist the deleted mark and purge the directory. Each step tolerates retries.
kj::Promise<void> deleteTenant(TenantRegistry&, std::string tenantId, uint64_t nowUnixMs);
// Return the next page token. Start again at the beginning on every pass,
// including after a restart. An empty token ends only this pass.
kj::Promise<std::string> revisitDeletedTenants(TenantRegistry&, std::string continuation, uint32_t limit);

}  // namespace coworkerd::state
