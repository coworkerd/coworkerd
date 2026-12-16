#pragma once

#include "package-assets.h"
#include "state/node-bucket.h"
#include "state/route-rule.h"

#include <mutex>

namespace coworkerd::catalog {

// CONTROL publishes only after binding a complete request. A path tenant
// needs both contenders and a live proof that no hostname claim takes
// precedence. Claims, policy dependencies and cold lookups stay on CONTROL.
class ResidentAssets {
public:
  struct Selection {
    std::shared_ptr<const VersionDefinition> version;
    std::shared_ptr<PackageAssets> reader;
  };

  ResidentAssets(const state::integration::NodeBucket& bucket, std::string defaultHost)
      : bucket(bucket), defaultHost(runtimeHostname(std::move(defaultHost))) {}

  void publish(const Tenant& tenant, Tenant fallback, std::string host,
      TenantCatalog::PathProof proof, Selection asset) {
    std::lock_guard lock(mutex);
    auto& entry = entries[tenant->manifest.tenantId];
    entry.tenant = tenant;
    entry.fallback = std::move(fallback);
    entry.host = std::move(host);
    entry.proof = std::move(proof);
    auto name = workerNameOf(asset.version->workerId);
    entry.workers.insert_or_assign(std::move(name), std::move(asset));
  }

  void forget(const std::string& id) {
    std::lock_guard lock(mutex);
    if (id == DEFAULT_TENANT) entries.clear();
    else entries.erase(id);
  }

  // Accepting loops take immutable views. Never hold the publication lock
  // across route ranking, file verification or HTTP writes.
  std::optional<Selection> select(const std::string& host, const std::string& path, uint64_t now) const {
    auto id = state::pathTenant(path);
    if (!id) return {};
    Tenant tenant, fallback;
    {
      std::lock_guard lock(mutex);
      auto it = entries.find(*id);
      if (it == entries.end() || it->second.host != host) return {};
      tenant = it->second.tenant;
      fallback = it->second.fallback;
    }
    const state::RouteCandidate candidates[] = {
      {tenant->manifest, tenant->verified}, {fallback->manifest, fallback->verified}};
    auto route = state::selectRoute(host, path, candidates, defaultHost);
    if (!route || route->tenantId != *id) return {};
    std::lock_guard lock(mutex);
    auto it = entries.find(*id);
    if (it == entries.end()) return {};
    const auto& entry = it->second;
    if (entry.tenant != tenant || entry.fallback != fallback || entry.host != host ||
        !entry.proof.valid(now) || bucket.stopped()) return {};
    auto worker = entry.workers.find(route->worker);
    if (worker == entry.workers.end()) return {};
    return worker->second;
  }

private:
  const state::integration::NodeBucket& bucket;
  const std::string defaultHost;
  struct Entry {
    Tenant tenant, fallback;
    std::string host;
    TenantCatalog::PathProof proof;
    std::map<std::string, Selection> workers;
  };
  mutable std::mutex mutex;
  std::map<std::string, Entry> entries;
};

}  // namespace coworkerd::catalog
