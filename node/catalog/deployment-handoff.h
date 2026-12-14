#pragma once

#include "deployment-progress.h"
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
std::optional<std::vector<RefreshTicket>> deliverChanges(DeploymentProgress& progress,
    state::NamespaceReader& registrations, DeploymentInvalidation& cache, uint64_t version,
    const std::optional<state::Changes>& complete);

// bytesUsed includes every other part of the envelope and its delimiters.
std::optional<ProgressSummary> deploymentSummary(const DeploymentProgress&, size_t maxPending,
    size_t bytesUsed, const LoadedStats&);

// A valid observation is bound to the exact incarnation that published
// it. Retain the store age at the listing and advance it monotonically,
// including when reusing a cached body. Never date it by the writer clock.
struct ObservedProgress {
  state::NodeRegistration source;
  bool draining;
  uint64_t ageAtListMs, listedAtMonotonicMs;
  ProgressSummary progress;
};

// Pass the current membership each time. Omit unreadable summaries from
// observations, never the corresponding members. An incomplete listing
// cannot establish deployment even if all the visible members confirm.
WaitDecision checkDeployment(const state::ChangeKey&, const std::string& tenant,
    std::span<const MemberRecord> members, bool membershipComplete,
    const std::map<std::string, ObservedProgress>& observations,
    uint64_t nowMonotonicMs, uint64_t lossWindowMs, bool timedOut);

}  // namespace coworkerd::catalog
