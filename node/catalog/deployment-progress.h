#pragma once

#include "state/change-list.h"
#include "tenant-catalog.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <vector>

namespace coworkerd::catalog {

// Only the node's loaded set contributes to these values.
struct LoadedStats {
  uint64_t workers;
  std::string digest;
};

struct ProgressSummary {
  state::Cursor through;
  std::vector<std::string> pending;
  bool pendingCut = false;
  bool writersCut = false;
  uint64_t loadedTenants = 0;
  std::optional<LoadedStats> local;

  std::string json() const;
  bool took(const state::ChangeKey&, const std::string& tenant) const;
};

// XW pairs each current member with its own incarnation's summary and
// age at evaluation time. Missing or unreadable summaries are null.
struct MemberProgress {
  std::string node;
  bool draining;
  std::optional<uint64_t> ageMs;
  std::optional<ProgressSummary> summary;
};
struct WaitDecision {
  bool confirmed, keepWaiting;
  std::vector<std::string> unconfirmed;
};
WaitDecision deploymentWait(const state::ChangeKey&, const std::string& tenant,
    std::span<const MemberProgress> members, bool membershipComplete, uint64_t lossWindowMs, bool timedOut);

// Single event loop. Register even a first load before starting its read.
// Keep the verified candidate private until finish. A newer ticket
// supersedes earlier active replies, never a verified newer deletion.
// After an abandoned first load start a fresh latest-state read on retry.
// A failed refresh of an installed tenant retains its pending requirement.
struct RefreshTicket {
  std::string tenant;
  uint64_t serial;
};

class DeploymentProgress {
public:
  explicit DeploymentProgress(state::Cursor heads = {});
  const state::Cursor& through() const { return positions; }
  RefreshTicket begin(const std::string& tenant);
  // Use current for each new admission. The adapter owns the live slot.
  // Already admitted requests keep a snapshot across changes and eviction.
  Tenant current(const std::string& tenant) const;
  // Once the manifest arrives, register its dependencies BEFORE starting
  // claim or namespace checks. Omit only for a dependency-free candidate.
  // Never reuse results checked before registration.
  bool track(const RefreshTicket&, const state::Manifest&);
  // Pass a verified result, or null on failure. Only an active installation
  // returns true. Publication and bookkeeping cannot yield or call out.
  // A newer same-tenant deletion is terminal even on a superseded read.
  // For a permanent deletion mark call evict directly. Retry a failed
  // load, including one with stale dependencies, with a fresh begin.
  // Recheck a contested name independently. Pass any immutable winning
  // records for losing manifest pairs in winners. Even another notification
  // cannot make a pair that lost its exact sequence slot become the owner.
  bool finish(const RefreshTicket&, Tenant candidate, std::span<const state::Claim> winners = {});
  void evict(const std::string& tenant);

  // Capture before a read. A revision of the local cursor, including
  // retirements, distinguishes a late reply even if the cursor repeats.
  uint64_t batchVersion() const { return batch; }
  // Supply null for a truncated or failed read, never a partial Changes.
  // An empty result vector means
  // the batch was processed without reads. Null means retry from through().
  // Each delivery can cover just one writer. Only pass observedHeads
  // with a complete writer discovery. Its values are never progress.
  // A writer absent from discovery retires unless the same delivery
  // establishes a new position for it by reading changes.
  // Deliver each writer separately when invalidation may stall. For
  // claims, namespace deletions and gaps, invalidate must synchronously
  // forget affected answers (including misses) and fence cache fills
  // outside this adapter. The hook may inspect the pre-apply state
  // (including summary) but must not mutate this adapter. False leaves
  // the cursor in place. Retry from through() while other writers continue.
  // Before advancing, forget checked claims and fence returning candidates
  // by their dependencies. Gaps require a full recheck. For namespace
  // deletions supply an idempotent, nonthrowing release hook. It runs
  // even when cache invalidation stalls and must synchronously
  // cancel grants and start shard release, without waiting or reentering.
  // Admissions must reject non-active class and database bindings.
  std::optional<std::vector<RefreshTicket>> apply(
      uint64_t version, const std::optional<state::Changes>& complete,
      const std::optional<state::Cursor>& observedHeads = std::nullopt,
      const std::function<bool(const state::Changes&)>& invalidate = {},
      const std::function<void(const std::string&)>& release = {});

  bool trialReady(const std::string& tenant, uint64_t revision) const;
  uint64_t planVersion() const { return plan; }
  // finish calls localChange for changed verified hostname claims even
  // at the same revision. Call it for policy or binding changes outside
  // the serving slot.
  void localChange() { ++plan; }

  // Pass the byte budget remaining after the rest of the node summary.
  // Ordinary traffic reaches the pending bound during an outage with many
  // loaded deployments, and the byte bound with many Worker limits/errors.
  // No space for the envelope means no summary, never an empty success.
  std::optional<ProgressSummary> summary(
      size_t maxPending, size_t remainingBytes, const LoadedStats& stats) const;

private:
  struct HostCheck {
    state::HostnamePair pair;
    bool stale = false, lost = false;
  };
  struct Dependencies {
    std::map<std::string, HostCheck> hosts;
    std::set<std::string> namespaces;
    bool registered = false;
    void observe(const state::Claim&, const std::string& tenant);
    bool accepts(const LoadedTenant&) const;
  };
  struct Entry {
    Tenant serving;
    Dependencies checks;
    uint64_t installed = 0, required = 0, ticket = 0;
    bool pending = true;
  };
  void publishClaims(const LoadedTenant&);
  std::map<std::string, Entry> loaded;
  state::Cursor positions;
  uint64_t lastTicket = 0, plan = 0, batch = 0;
};

}  // namespace coworkerd::catalog
