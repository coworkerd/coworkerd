#pragma once

#include "../catalog/tenant-catalog.h"

#include <atomic>
#include <map>
#include <memory>
#include <kj/debug.h>

namespace coworkerd::data {

// One subscription on CONTROL. Only the numeric limit crosses to LOG.
// A held namespace pins the tenant slot, but an edit can replace its
// manifest without replacing any SQLite connection.
class WriterQuotas final: private catalog::TenantAccess::WithdrawalObserver {
public:
  explicit WriterQuotas(catalog::TenantAccess& tenants): WithdrawalObserver(tenants) {}

  std::shared_ptr<const std::atomic<uint64_t>> bind(const catalog::Tenant& owner,
      const std::string& tenant) {
    KJ_REQUIRE(bool(owner) && owner->manifest.tenantId == tenant && catalog.isCurrent(owner),
        "missing current storage quota");
    auto& slot = limits[tenant];
    auto limit = slot.lock();
    if (!limit) {
      limit = std::make_shared<std::atomic<uint64_t>>();
      slot = limit;
    }
    limit->store(owner->manifest.quotas.durableObjectBytes);
    return limit;
  }

private:
  std::map<std::string, std::weak_ptr<std::atomic<uint64_t>>> limits;

  void replaced(const state::Manifest& current) noexcept override {
    auto it = limits.find(current.tenantId);
    if (it == limits.end()) return;
    if (auto limit = it->second.lock()) limit->store(current.quotas.durableObjectBytes);
    else limits.erase(it);
  }

  void withdrawn(const std::string& id) noexcept override {
    // Dispatch blocks new requests. Retain the last verified limit for
    // admitted operations until their writers leave or a refresh succeeds.
    auto it = limits.find(id);
    if (it != limits.end() && it->second.expired()) limits.erase(it);
  }
};

}  // namespace coworkerd::data
