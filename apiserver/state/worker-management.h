#pragma once

#include "../control.h"
#include "tenant-store.h"

#include <span>

namespace coworkerd::control {

// One verified tenant read. Supply the definition objects under their
// manifest hashes. Inspection needs the requested versions and the active
// closure. Removal needs the other active definitions, secret deletion
// only the selected active definition. Never fetch inside a ConditionalEdit.
struct WorkerSnapshot {
  state::Manifest manifest{};
  std::map<std::string, state::CodeObject> definitions;
};

struct WorkerRoutes {
  std::string defaultHost;
  std::span<const state::Claim> verified;
  bool pathRouting = true;
};

// The handler authenticates and scopes the request before reading the
// tenant. An omitted name projects the collection. Responses contain
// secret metadata only.
ApiAnswer inspectWorkers(const WorkerSnapshot&, std::span<const SecretsKey>, const WorkerRoutes&,
    std::optional<std::string> worker = {});
ApiAnswer inspectSecrets(const state::Manifest&, std::span<const SecretsKey>, std::string worker,
    std::optional<std::string> secret = {});

struct WorkerTarget {
  std::string tenant, worker;
  uint64_t nowUnixMs;
};

// Keep the refusal, changedBase and any borrowed immutable snapshot alive
// through publish(). On rejection the edit sets refusal and throws. If
// changedBase is set, re-read the manifest and definitions before rebuilding.
// A settled no-op leaves both clear. Storage errors propagate.
ConditionalEdit removeWorker(WorkerTarget, const WorkerSnapshot&,
    std::optional<ApiAnswer>& refusal, bool& changedBase);
ConditionalEdit deleteWorkerVersion(WorkerTarget, std::string version, std::optional<ApiAnswer>& refusal);
ConditionalEdit setWorkerLimits(WorkerTarget, WorkerLimits, std::optional<ApiAnswer>& refusal);
ConditionalEdit putWorkerSecret(WorkerTarget, std::string name, const SecretsKey&, std::string value,
    std::optional<ApiAnswer>& refusal);
ConditionalEdit deleteWorkerSecret(WorkerTarget, std::string name, const WorkerSnapshot&,
    std::optional<ApiAnswer>& refusal, bool& changedBase);

}  // namespace coworkerd::control
