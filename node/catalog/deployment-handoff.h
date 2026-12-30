#pragma once

#include "deployment-progress.h"
#include "namespace-owner.h"
#include "object-state.h"
#include "state/bucket-marker.h"

namespace coworkerd::catalog {

// Same event loop as the catalog and ownership checks. These callbacks
// synchronously forget hits and misses and fence fills already in flight.
// False holds this writer for retry. No callback waits or reenters.
class DeploymentInvalidation {
public:
  virtual ~DeploymentInvalidation() = default;
  virtual bool gap() noexcept = 0;
  virtual bool hostname(const std::string&) noexcept = 0;
  virtual bool binding(const std::string&) noexcept = 0;
  // Withdraw the local grant and start release. Idempotent on retry.
  virtual void release(const std::string& namespaceId) noexcept = 0;
};

// Capture progress.batchVersion() before reading. Deliver one writer at
// a time. Null means retry from the last processed position. Discovery
// is present only after a complete scan, including a proven empty one.
inline std::optional<std::vector<RefreshTicket>> deliverChanges(DeploymentProgress& progress,
    NamespaceDispatch& dispatch, DeploymentInvalidation& cache, uint64_t version,
    const std::optional<state::Changes>& complete) {
  if (!complete) return std::nullopt;
  if (complete->recovered) {
    if (!complete->through.empty() || !complete->entryKeys.empty() || complete->observedHeads) return std::nullopt;
  } else if (complete->entries.size() != complete->entryKeys.size()) return std::nullopt;
  return progress.apply(version, complete, complete->observedHeads, [&](const state::Changes& changes) {
    bool ready = !changes.recheckLoaded || cache.gap();
    for (const auto& entry: changes.entries) {
      // A stall must not suppress the remaining fences in this batch.
      for (const auto& host: entry.claimedHostnames) if (!cache.hostname(host)) ready = false;
      for (const auto& id: entry.deletedNamespaces) if (!cache.binding(id)) ready = false;
    }
    return ready;
  }, [&](const std::string& id) {
    // apply calls this even when the cache needs another pass. The same
    // reader can have a term confirmation suspended on its last GET.
    dispatch.noticeDeletion(id);
    cache.release(id);
  });
}

// bytesUsed includes every other part of the envelope and its delimiters.
std::optional<ProgressSummary> deploymentSummary(const DeploymentProgress&, size_t maxPending,
    size_t bytesUsed, const LoadedStats&);

}  // namespace coworkerd::catalog
