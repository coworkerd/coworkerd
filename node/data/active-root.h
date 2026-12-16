#pragma once

#include "../catalog/worker-source.h"

namespace coworkerd::data {

// The child echoes the descriptor's module manifest hash. The tree
// pins the stored package. Require both identities on the same source.
inline bool matchesObjectCaller(const catalog::WorkerSource& source, const VersionPins& pins,
    const VersionPin& caller) {
  auto stored = pins.find(caller.workerId);
  return caller == source.loaderPin() && stored != pins.end() && stored->second == source.bound().pin;
}

// A local namespace binding names the caller's own class. A pinned
// caller can outlive activation, so check the installed view before
// routing and again when handing the reservation to the child.
inline std::optional<uint32_t> activeRootShards(const catalog::RuntimeConsumers& runtime,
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
  return space->second.shards;
}

}  // namespace coworkerd::data
