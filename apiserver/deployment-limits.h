#pragma once

#include "tenant-manifest.h"

namespace coworkerd {

// Pointer and limits are one change to the tenant manifest. A missing object preserves the Worker's
// current limits; an explicit object replaces both, including fields reset to inheritance.
void activateWorker(TenantManifest& manifest, const std::string& worker,
    const VersionPin& pin, std::optional<WorkerLimits> requested);

// Fully resolve Worker/tenant inheritance before a trial. Zero still selects the node default.
inline WorkerLimits activationTrialLimits(const TenantManifest& manifest, const std::string& worker) {
  WorkerLimits limits;
  if (manifest.record) {
    limits.cpuMs = manifest.record->defaultLimits.cpuMs;
    limits.memoryMiB = manifest.record->defaultLimits.memoryMiB;
  }
  const auto& active = manifest.workers.at(workerNameOf(worker)).active;
  if (active) {
    if (active->limits.cpuMs) limits.cpuMs = active->limits.cpuMs;
    if (active->limits.memoryMiB) limits.memoryMiB = active->limits.memoryMiB;
  }
  return limits;
}

}  // namespace coworkerd
