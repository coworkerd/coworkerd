#pragma once

#include "tenant-inventory.h"

namespace coworkerd::control {

// XW parses the other create fields and binds this request to the registry
// that writes revision one. A note is data, never a key or a reservation.
struct TenantCreation {
  std::optional<std::string> id, note;
  kj::Promise<state::CreatedTenant> start(state::TenantRegistry&, uint64_t nowUnixMs) const;
  void initialize(state::Manifest&) const;
};
TenantCreation tenantCreation(json::Json::Reader);
// Pass the original quotas object from the request. Decoding into a
// JsonValue first would lose the spelling of numbers near a limit.
void applyManifestQuotas(state::ManifestQuotas&, std::string_view quotaJson);
std::string tenantApiJson(const state::Manifest&, const InventoryAccess&);

// Pass decoded query values. Only the empty output cursor ends a scan.
kj::Promise<std::string> tenantListJson(TenantInventory&, InventoryAdmin,
    std::optional<std::string> limit = {}, std::string cursor = {});

struct TenantRefusal {
  unsigned status;
  std::string code, reason;
};
std::optional<TenantRefusal> tenantRefusal(const kj::Exception&);

// API and tool writers use this on the final revision (also for revision one).
// TenantStore can reject during staging before the writer gets to encode.
std::string encodeTenantWrite(const state::Manifest&, state::ManifestLimits);
// Also check during staging, before registration or a custom storage encoder.
void checkDeletionSize(const state::Manifest&, state::ManifestLimits);
// Only a store with the actual predecessor can authorize the first
// deletion mark against the read budget. Standalone encoders stay strict.
state::ManifestLimits tenantWriteLimits(const state::Manifest& base, const state::Manifest& next,
    state::ManifestLimits limits, uint64_t readBudget);
void reportTenantLimit(state::ManifestError, const state::Manifest&, state::ManifestLimits);

}  // namespace coworkerd::control
