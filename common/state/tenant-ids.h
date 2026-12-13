#pragma once

#include "keys.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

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

// In-memory fakes schedule conditional creates independently of replies,
// replay requests after loss, or interrupt any deletion step. An existing
// caller-supplied id is reported without replacing an existing manifest.
class TenantRegistry {
public:
  virtual ~TenantRegistry() = default;
  virtual std::string randomId() = 0;
  virtual kj::Promise<bool> registerOnce(TenantRegistration) = 0;
  virtual kj::Promise<bool> deleted(std::string tenantId) = 0;
  virtual kj::Promise<void> initialManifest(std::string tenantId) = 0;
  virtual kj::Promise<void> markDeleting(std::string tenantId) = 0;
  virtual kj::Promise<void> deleteNamespaces(std::string tenantId) = 0;
  virtual kj::Promise<void> removeCredentials(std::string tenantId) = 0;
  virtual kj::Promise<void> markDeletedOnce(TenantDeletion) = 0;
  virtual kj::Promise<void> removeDirectory(std::string tenantId) = 0;
};

kj::Promise<CreatedTenant> createTenant(TenantRegistry&, std::optional<std::string> requestedId,
    uint64_t nowUnixMs);
// Mark deleting, finish namespaces, remove credentials, persist the deleted
// mark, then purge the tenant directory. Each step tolerates retries.
kj::Promise<void> deleteTenant(TenantRegistry&, std::string tenantId, uint64_t nowUnixMs);

}  // namespace coworkerd::state
