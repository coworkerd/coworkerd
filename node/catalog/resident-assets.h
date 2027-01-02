#pragma once

#include "package-assets.h"
#include "state/node-bucket.h"
#include "state/route-rule.h"

#include <mutex>

namespace coworkerd::catalog {
class WorkerSource;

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

  // Only CONTROL can publish a local grant.
  // Never export a mutable tenant, policy or execution lease.
  void localMember(std::string epoch) {
    std::lock_guard lock(mutex);
    if (localEpoch != epoch) direct.clear();
    localEpoch = std::move(epoch);
  }

  void publishGet(std::string host, std::string path, std::string route,
      TenantCatalog::PathProof hostname, TenantCatalog::PathProof pathTenant,
      uint32_t subrequests, uint64_t ttl, std::shared_ptr<const WorkerSource> admitted) {
    std::lock_guard lock(mutex);
    if (localEpoch.empty() || route.empty()) return;
    Key key{std::move(host), std::move(path)};
    if (!direct.contains(key) && direct.size() >= 1024) direct.erase(direct.begin());
    direct.insert_or_assign(std::move(key),
        std::make_shared<const Direct>(Direct{std::move(route), hostname, pathTenant, subrequests, ttl, std::move(admitted)}));
  }

  struct Direct {
    std::string route;
    TenantCatalog::PathProof hostname, pathTenant;
    uint32_t subrequests;
    uint64_t ttl;
    std::shared_ptr<const WorkerSource> admitted;
  };

  std::shared_ptr<const Direct> matchGet(std::string_view authority, std::string_view path,
      uint64_t now, bool& expired) const {
    std::lock_guard lock(mutex);
    auto found = direct.find(Less::View{authority, path});
    if (found == direct.end() || bucket.stopped()) return {};
    const auto& item = found->second;
    if (!item->hostname.valid(now) || !item->pathTenant.valid(now)) {
      expired = true;
      return {};
    }
    return item;
  }

  void forget(const std::string& id) {
    std::lock_guard lock(mutex);
    direct.clear();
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
  using Key = std::pair<std::string, std::string>;
  struct Less {
    using is_transparent = void;
    using View = std::pair<std::string_view, std::string_view>;
    bool operator()(View a, View b) const { return a < b; }
  };
  std::map<Key, std::shared_ptr<const Direct>, Less> direct;
  std::string localEpoch;
  mutable std::mutex mutex;
  std::map<std::string, Entry> entries;
};

}  // namespace coworkerd::catalog
