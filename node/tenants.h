#pragma once

#include "config.h"
#include "outbound-policy.h"
#include "tenancy.h"

#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>

namespace coworkerd {

// A file deployment uses node defaults and has no tenant records. The
// routing publication can also pair a selection with an immutable view
// of host ownership and admission. Store deployments resolve each tenant
// through the catalog and hold the selected revision for the request.
class TenantView final {
public:
  using HostOwners = std::map<std::string, std::string>;
  // Called for every tenant whose log quota a record sets or changed, and with (tenant, 0, 0) when it no longer does.
  void onQuota(std::function<void(const std::string&, uint64_t linesPerSecond, uint64_t bufferBytes)> callback);
  // The tenants the desired state names at `revision`, each with its record or none; `records` false: a backend
  // without records.
  void update(const std::map<std::string, std::optional<TenantRecord>>& tenants, uint64_t revision, bool records);
  const TenantRecord* tenant(const std::string& name) const;
  std::shared_ptr<const OutboundPolicyAttachment> outbound(const std::string& name) const;
  bool outboundUnavailable(const std::string& name) const {
    return requiredOutbound.contains(name) && !outboundPolicies.contains(name);
  }
  bool deleting(const std::string& name) const;
  uint64_t epoch() const { return epochValue; }
  bool removedFromCatalog(const std::string& name) const { return removedTenants.contains(name); }
  // Why the tenant's Workers are not served here ("" when they are): its record says deleting, or it has none.
  std::string unavailable(const std::string& name) const;
  // A hostname that several records list has the empty owner, which matches
  // no route's tenant. An absent key means the hostname is unregistered.
  std::shared_ptr<const HostOwners> hostOwners() const { return owners; }
  struct IngressView {
    std::shared_ptr<const HostOwners> owners;
    // Null when the backend has no records. Otherwise this is the set of
    // tenants that may serve roots, including the implicit default tenant.
    std::shared_ptr<const std::set<std::string>> available;
    friend bool operator==(const IngressView&, const IngressView&) = default;
  };
  IngressView ingressView() const { return {owners, available}; }
  // The durableObjectBytes of every tenant that has a record; any other tenant has the default.
  using StorageQuotas = std::unordered_map<std::string, uint64_t>;
  std::shared_ptr<const StorageQuotas> storageQuotas() const { return storage; }
  std::string json() const;

private:
  bool hasRecords = false;
  std::map<std::string, TenantRecord> tenants;
  std::map<std::string, std::shared_ptr<const OutboundPolicyAttachment>> outboundPolicies;
  std::shared_ptr<const HostOwners> owners = std::make_shared<const HostOwners>();
  std::shared_ptr<const StorageQuotas> storage = std::make_shared<const StorageQuotas>();
  std::shared_ptr<const std::set<std::string>> available;
  uint64_t sharedHostnames = 0;
  std::map<std::string, std::pair<uint64_t, uint64_t>> quotas;  // tenant -> (lines per second, buffer bytes) handed over
  std::function<void(const std::string&, uint64_t, uint64_t)> quota;
  uint64_t revision = 0, withoutRecord = 0;
  uint64_t epochValue = 0;
  std::set<std::string> catalogTenants, removedTenants, requiredOutbound;
};

}  // namespace coworkerd
