#pragma once

#include "state/manifest.h"

namespace coworkerd {

// An omitted limit preserves the current pointer's settings. An explicit
// object replaces both fields and must fit the winning tenant's ceilings.
inline std::string activateWorker(state::Manifest& manifest, const VersionPin& pin,
    std::optional<WorkerLimits> requested) {
  if (requested) {
    TenantRecord policy;
    policy.name = manifest.tenantId;
    policy.quotas = manifest.quotas;
    auto reason = workerLimitsRefusal(policy, *requested);
    if (!reason.empty()) return reason;
  }
  auto& entry = manifest.workers.at(workerNameOf(pin.workerId));
  auto limits = requested.value_or(entry.active ? entry.active->limits : WorkerLimits{});
  entry.active = ManifestPointer{pin.versionId, pin.definitionHash, limits};
  return {};
}

inline WorkerLimits activationTrialLimits(const state::Manifest& manifest, const std::string& worker) {
  auto limits = manifest.workers.at(workerNameOf(worker)).active->limits;
  if (!limits.cpuMs) limits.cpuMs = manifest.defaultLimits.cpuMs;
  if (!limits.memoryMiB) limits.memoryMiB = manifest.defaultLimits.memoryMiB;
  return limits;
}

}  // namespace coworkerd
