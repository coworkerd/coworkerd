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

// Select the active pins from one installed revision, including services.
// The catalog still admits the closure, limits, secrets and outbound policy.
inline SharedVersionPins activeRootPins(const catalog::RuntimeConsumers& runtime,
    const catalog::Tenant& tenant, const VersionPin& root) {
  const auto& workerId = root.workerId;
  const auto& view = tenant->manifest;
  auto ticket = runtime.current(view.tenantId);
  if (!ticket || ticket->revision != runtime.retain(tenant)) return {};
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
  if (pins->at(workerId) != root) return {};
  return pins;
}

// ObjectInvocation has no version table. Select the exact namespace owner.
inline SharedVersionPins forwardedRootPins(const catalog::RuntimeConsumers& runtime,
    const catalog::NamespaceOwner& owner, const std::string& workerId, const std::string& className) {
  if (!owner.version || owner.worker != workerId || owner.classOrDatabase != className ||
      owner.version->workerId != workerId) return {};
  return activeRootPins(runtime, owner.tenant, *owner.version);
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

// A periodic catalog recheck can replace a tenant while its first
// database image is being installed. Only an identical binding on the
// still held term may use the caller's one pre-dispatch retry.
inline kj::Promise<bool> refreshedOpening(catalog::TenantAccess& tenants, catalog::NamespaceDispatch& dispatch,
    catalog::NamespaceOwner& original, Shard shard, Term term, Object object) {
  if (tenants.isCurrent(original.tenant) || !co_await reselectRoot(dispatch, original)) co_return false;
  co_return dispatch.alarm(original, shard, term, object, original.registration.tenantId);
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

// A tenant's record is one file. Another Worker's deployment, a secret or
// a new database makes a new revision of it too. What a Worker's objects
// are made of is less: the CPU and memory limits it runs with, its active
// version, its namespaces, the secrets that version declares and the
// databases it binds. While these are as a call was admitted with, the
// objects' definition has the same fingerprint in both revisions. A
// tenant's default limit counts only where the Worker sets none itself.
inline bool sameObjectDefinition(const state::Manifest& admitted, const state::Manifest& current,
    const VersionDefinition& version) {
  const auto name = workerNameOf(version.workerId);
  auto before = admitted.workers.find(name);
  auto after = current.workers.find(name);
  if (before == admitted.workers.end() || after == current.workers.end() ||
      before->second.active != after->second.active ||
      before->second.namespaces != after->second.namespaces) return false;
  const auto own = before->second.active ? before->second.active->limits : WorkerLimits{};
  if ((!own.cpuMs && admitted.defaultLimits.cpuMs != current.defaultLimits.cpuMs) ||
      (!own.memoryMiB && admitted.defaultLimits.memoryMiB != current.defaultLimits.memoryMiB)) return false;
  for (const auto& secret: version.secrets) {
    auto was = before->second.secrets.find(secret);
    auto is = after->second.secrets.find(secret);
    if (was == before->second.secrets.end() || is == after->second.secrets.end() ||
        was->second != is->second) return false;
  }
  for (const auto& binding: version.durableObjects) {
    if (binding.database.empty()) continue;
    auto was = admitted.databases.find(binding.database);
    auto is = current.databases.find(binding.database);
    if ((was == admitted.databases.end()) != (is == current.databases.end())) return false;
    if (was != admitted.databases.end() && static_cast<const ManifestNamespace&>(was->second) !=
        static_cast<const ManifestNamespace&>(is->second)) return false;
  }
  return true;
}

// What an event may spend is no part of what its objects are made of. A
// call that is already running can be older than the tenant's last change
// of these defaults, so each new event reads them from the record as it
// is now, by the rule a call admitted now is bound with.
inline void currentAllowance(const catalog::RuntimeConsumers& runtime, const catalog::WorkerSource& source,
    uint32_t nodeSubrequests, WorkerLimits& limits) {
  const auto& admitted = source.tenant()->manifest;
  auto ticket = runtime.current(admitted.tenantId);
  if (!ticket) return;
  const auto& current = ticket->revision->view()->manifest;
  if (current.tenantId != admitted.tenantId || current.revision < admitted.revision ||
      (current.revision == admitted.revision && current.computation == admitted.computation)) return;
  catalog::eventAllowance(limits, current.defaultLimits, source.version(), nodeSubrequests);
}

// A local namespace binding names the caller's own class. A pinned
// caller can outlive activation, so check the installed view before
// routing and again when handing the reservation to the child. A call
// that is already running stays with its objects through revisions that
// leave their definition alone.
inline std::optional<DeploymentState::NamespaceOwner> activeRootOwner(const catalog::RuntimeConsumers& runtime,
    const catalog::WorkerSource& source, const std::string& workerId,
    const std::string& className, const std::string& namespaceId) {
  const auto& version = source.version();
  if (version.workerId != workerId || !version.declares(className)) return {};
  auto ticket = runtime.current(tenantOf(workerId));
  if (!ticket) return {};
  const auto& current = ticket->revision->view()->manifest;
  const auto& admitted = source.tenant()->manifest;
  if (current.tenantId != admitted.tenantId || current.status != "active") return {};
  if ((current.revision != admitted.revision || current.computation != admitted.computation) &&
      !sameObjectDefinition(admitted, current, version)) return {};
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

// An idle timer has no event pins. Its calling object must still belong
// to this active Worker, independently of the target namespace check.
inline SharedVersionPins idleActorPins(const catalog::RuntimeConsumers& runtime,
    const catalog::WorkerSource& source, const std::string& callerNamespace) {
  const auto& version = source.version();
  for (const auto& name: version.declaredClasses) {
    if (source.namespaceId(name) == callerNamespace &&
        activeRootOwner(runtime, source, version.workerId, name, callerNamespace))
      return activeRootPins(runtime, source.tenant(), source.bound().pin);
  }
  return {};
}

}  // namespace coworkerd::data
