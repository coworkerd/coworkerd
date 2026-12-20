#pragma once

#include "tenant-identity.h"
#include "tenant-store.h"

namespace coworkerd::control {

// Keep the name and quota while a mapping is deleting. A staged rename
// reserves its source, but only activation moves the name. New ids in a
// trial are placeholders. TenantStore draws and registers each real id
// before it conditionally creates the tenant revision.
inline std::optional<TenantRefusal> workerNamespaces(Revision& edit, const VersionDefinition& version,
    bool activate) {
  if (!version.hasDurableObjects()) return {};
  auto& tenant = edit.manifest;
  KJ_REQUIRE(tenantOf(version.workerId) == tenant.tenantId && tenant.revision < state::MAX_COUNTER,
      "invalid namespace target");
  auto& entries = tenant.workers.at(workerNameOf(version.workerId)).namespaces;
  auto refused = [](std::string reason) { return TenantRefusal{422, "DEPLOYMENT_REFUSED", std::move(reason)}; };

  // Follow a sequence of renames in order, even if the intermediate
  // names do not appear among the final declared classes.
  auto planned = entries;
  for (auto& rename: version.renamedClasses) {
    auto from = planned.find(rename.from);
    if (from == planned.end() || planned.contains(rename.to)) continue;
    if (from->second.status != "active") return refused("cannot rename a deleting class");
    auto entry = planned.extract(from);
    entry.key() = rename.to;
    planned.insert(std::move(entry));
  }
  if (activate) {
    entries = std::move(planned);
    for (auto& name: version.deletedClasses) {
      auto it = entries.find(name);
      if (it != entries.end()) it->second.status = "deleting";
    }
  }

  size_t count = tenant.databases.size();
  for (auto& [name, worker]: tenant.workers) count += worker.namespaces.size();
  for (auto& name: version.declaredClasses) {
    auto& effective = activate ? entries : planned;
    if (auto it = effective.find(name); it != effective.end()) {
      if (it->second.status != "active") return refused("cannot declare a deleting class");
      continue;
    }
    if (++count > tenant.quotas.durableObjectNamespaces)
      return TenantRefusal{422, "QUOTA_EXCEEDED", "durableObjectNamespaces: attempted " + std::to_string(count) +
          ", limit " + std::to_string(tenant.quotas.durableObjectNamespaces)};
    auto id = state::randomNamespaceId();
    auto [it, inserted] = entries.emplace(name, ManifestNamespace{id, tenant.revision + 1, "active", 1024});
    KJ_REQUIRE(inserted, "duplicate class namespace");
    edit.registrations.push_back({id, tenant.tenantId, state::NamespaceRegistration::CLASS, it->second.shards, 0});
  }
  if (activate) {
    for (auto& binding: version.durableObjects) {
      if (!binding.database.empty()) {
        auto db = tenant.databases.find(binding.database);
        if (db == tenant.databases.end() || db->second.status != "active")
          return refused("database Binding requires an active database");
      } else {
        auto mapping = entries.find(binding.className);
        if (mapping == entries.end() || mapping->second.status != "active")
          return refused("Durable Object Binding requires an active class");
      }
    }
  }
  return {};
}

}  // namespace coworkerd::control
