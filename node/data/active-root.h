#pragma once

#include "../catalog/worker-source.h"
#include "../durable-shards.h"

namespace coworkerd::data {

// The child echoes the descriptor's module manifest hash. The tree
// pins the stored package. Require both identities on the same source.
inline bool matchesObjectCaller(const catalog::WorkerSource& source, const VersionPins& pins,
    const VersionPin& caller) {
  auto stored = pins.find(caller.workerId);
  return caller == source.loaderPin() && stored != pins.end() && stored->second == source.bound().pin;
}

// ObjectInvocation has no version table. Select the owner's active pins
// from one installed revision, including the services its Worker binds.
// The catalog still admits the closure, limits, secrets and outbound policy.
inline SharedVersionPins forwardedRootPins(const catalog::RuntimeConsumers& runtime,
    const catalog::NamespaceOwner& owner, const std::string& workerId, const std::string& className) {
  if (!owner.version || owner.worker != workerId || owner.classOrDatabase != className) return {};
  const auto& view = owner.tenant->manifest;
  auto ticket = runtime.current(view.tenantId);
  if (!ticket || ticket->revision != runtime.retain(owner.tenant)) return {};
  auto pins = std::make_shared<VersionPins>();
  std::vector<std::string> pending{workerId};
  while (!pending.empty()) {
    auto id = std::move(pending.back());
    pending.pop_back();
    if (pins->contains(id)) continue;
    if (pins->size() >= MAX_DEPLOYMENT_CLOSURE || tenantOf(id) != view.tenantId) return {};
    auto name = workerNameOf(id);
    auto worker = view.workers.find(name);
    if (worker == view.workers.end() || !worker->second.active) return {};
    auto version = ticket->revision->version(name, worker->second.active->versionId);
    if (!version) return {};
    pins->emplace(id, versionPin(*version));
    for (const auto& edge: version->bindings)
      if (!edge.assets) pending.push_back(edge.workerId);
  }
  if (pins->at(workerId) != *owner.version) return {};
  return pins;
}

// Opening a shard and waiting for admission can span a catalog refresh.
// Resolve through the pinned namespace again, keeping the caller's exact
// binding. A newer revision must start a new admission.
inline kj::Promise<bool> reselectRoot(catalog::NamespaceDispatch& dispatch, catalog::NamespaceOwner& original) {
  auto lookup = co_await dispatch.resolve(original.registration.namespaceId);
  auto current = std::get_if<catalog::NamespaceOwner>(&lookup);
  if (!current || current->registration != original.registration || current->worker != original.worker ||
      current->classOrDatabase != original.classOrDatabase || current->version != original.version ||
      current->tenant->manifest.revision != original.tenant->manifest.revision ||
      current->tenant->manifest.computation != original.tenant->manifest.computation) co_return false;
  original.tenant = std::move(current->tenant);
  co_return true;
}

// The relay and a D1 Binding both carry the original namespace id.
// A replacement under the same name must never receive a delayed statement.
inline std::optional<uint32_t> activeDatabaseShards(const catalog::RuntimeConsumers& runtime,
    const std::string& tenant, const std::string& database, const std::string& ns, const std::string& object) {
  auto ticket = runtime.current(tenant);
  if (!ticket) return {};
  const auto& current = ticket->revision->view()->manifest;
  auto it = current.databases.find(database);
  if (current.tenantId != tenant || current.status != "active" || it == current.databases.end() ||
      it->second.status != "active" || it->second.restore || it->second.id != ns || !it->second.shards ||
      object != durableObjectIdFromName(ns, DATABASE_OBJECT_NAME)) return {};
  return it->second.shards;
}

inline bool bindsDatabase(const catalog::WorkerSource& source,
    const std::string& tenant, const std::string& database, const std::string& ns) {
  const auto& view = source.tenant()->manifest;
  auto it = view.databases.find(database);
  if (view.tenantId != tenant || it == view.databases.end() || it->second.id != ns) return false;
  for (const auto& binding: source.version().durableObjects)
    if (binding.database == database && binding.className == DATABASE_CLASS_NAME) return true;
  return false;
}

// A local namespace binding names the caller's own class. A pinned
// caller can outlive activation, so check the installed view before
// routing and again when handing the reservation to the child.
inline std::optional<DeploymentState::NamespaceOwner> activeRootOwner(const catalog::RuntimeConsumers& runtime,
    const catalog::WorkerSource& source, const std::string& workerId,
    const std::string& className, const std::string& namespaceId) {
  const auto& version = source.version();
  if (version.workerId != workerId || !version.declares(className)) return {};
  auto ticket = runtime.current(tenantOf(workerId));
  if (!ticket) return {};
  const auto& current = ticket->revision->view()->manifest;
  const auto& admitted = source.tenant()->manifest;
  if (current.tenantId != admitted.tenantId || current.revision != admitted.revision ||
      current.computation != admitted.computation) return {};
  auto worker = current.workers.find(workerNameOf(workerId));
  if (worker == current.workers.end()) return {};
  const auto& active = worker->second.active;
  if (!active || active->versionId != version.versionId || active->definitionHash != version.definitionHash)
    return {};
  auto space = worker->second.namespaces.find(className);
  if (space == worker->second.namespaces.end() || space->second.id != namespaceId ||
      space->second.status != "active" || !space->second.shards) return {};
  return DeploymentState::NamespaceOwner{current.tenantId, workerId, className, {}, "active", space->second.shards};
}

}  // namespace coworkerd::data
