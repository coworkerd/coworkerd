#pragma once

#include "state/deployment-status.h"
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

// XW pairs each current member with its own incarnation's summary and
// age at evaluation time. Missing or unreadable summaries are null.
struct MemberProgress {
  std::string node;
  bool draining;
  std::optional<uint64_t> ageMs;
  std::optional<ProgressSummary> summary;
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
  // Local read cursor. Only summary() reports positions to other nodes.
  const state::Cursor& through() const { return positions; }
  RefreshTicket begin(const std::string& tenant);
  // By-id admissions keep the tenant but cannot reuse unchecked bindings.
  // Already admitted requests keep a snapshot across changes and eviction.
  Tenant current(const std::string& tenant, uint64_t nowMs = UINT64_MAX) const;
  // Use before every hostname admission, including cached routes. Supply a
  // canonical name and monotonic time. Nullopt requires ordinary resolution,
  // never a cached miss. STORAGE_UNAVAILABLE forbids fallback to a path.
  std::optional<Lookup> hostname(const std::string& name, uint64_t nowMs) const;
  // Once the manifest arrives, register its dependencies BEFORE starting
  // claim or namespace checks. Omit only for a dependency-free candidate.
  // Never reuse results checked before registration. A hostname-first
  // probe must stay registered with the catalog from before its read
  // through transfer to the ID fork and this ticket's own checks.
  bool track(const RefreshTicket&, const state::Manifest&);
  // Pass a verified result, or null on failure. Only an active installation
  // returns true. Publication and bookkeeping cannot yield or call out.
  // A newer same-tenant deletion is terminal even on a superseded read.
  // For a permanent deletion mark call evict directly. Retry a failed
  // load, including one with stale dependencies, with a fresh begin.
  // Recheck a contested name independently. Pass any immutable winning
  // records for losing manifest pairs in winners. Even another notification
  // cannot make a pair that lost its exact sequence slot become the owner.
  // Provide each verified binding's next scheduled monotonic recheck time.
  // An omitted deadline gives no grace during a gap. Only a successful
  // verification can replace the deadlines.
  using Deadlines = std::map<std::string, uint64_t>;
  bool finish(const RefreshTicket&, Tenant candidate, std::span<const state::Claim> winners = {},
      const Deadlines& recheckAt = {});
  // Evidence found by a cold lookup or recheck can precede the change
  // entry. Revoke immediately, even during the grace period of a gap.
  void observe(const state::Claim&);
  void observe(const state::Manifest&);
  void forgotten(const std::string& host);
  void withdraw(const std::string& tenant);
  bool pending(const RefreshTicket&) const;
  bool resident(const std::string& tenant) const;
  std::optional<RefreshTicket> lastResidentRead(const std::string& tenant) const;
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
  // drop cached misses at gap detection, forget explicitly invalidated
  // names and fence older cache fills even if further work stalls. Use
  // hostname() for retained owners. The hook may inspect the pre-apply state
  // (including summary) but must not mutate this adapter. False leaves
  // the cursor in place. Retry from through() while other writers continue.
  // Gaps require a full recheck before reporting the captured positions.
  // Explicit claim changes still revoke ownership immediately. For namespace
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
  // Private preparation may overlap one check of the installed revision.
  // Keep the same observation across reads. Before admission the caller
  // must also await verification and recheck the current base.
  struct TrialRefresh {
    uint64_t serial;
    kj::Promise<bool> verified;
  };
  bool mayPrepareTrial(const std::string& tenant, uint64_t revision, std::optional<TrialRefresh>& refresh);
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
    Deadlines deadlines;
    uint64_t firstGap = 0;
    bool expired(const std::string& host, uint64_t nowMs) const;
    uint64_t installed = 0, required = 0, ticket = 0, latest = 0;
    bool pending = true, sameRevision = false;
    kj::Own<kj::PromiseFulfiller<bool>> notifyTrials;
    kj::ForkedPromise<bool> trials = nullptr;
    void settleTrials(bool verified = false);
  };
  // A later gap may also cover tenants loaded after an earlier one.
  // One barrier per writer, one oldest outstanding gap per live slot.
  struct Barrier {
    uint64_t batch;
    std::optional<uint64_t> previous;
  };
  std::map<std::string, Barrier> barriers;
  std::map<uint64_t, size_t> gaps;  // live slots by first outstanding gap
  void recovered(Entry&);
  void releaseRecovered();
  // Keep verified proofs through a gap until their deadlines. Pending
  // checks and absent hostnames never acquire a place in this index.
  std::map<std::string, state::Claim> owners;
  std::set<std::string> checkingHosts;  // tenants with in-flight hostname checks
  void removeClaims(const Tenant&);
  std::map<std::string, Entry> loaded;
  state::Cursor positions;
  uint64_t lastTicket = 0, plan = 0, batch = 0;
};

}  // namespace coworkerd::catalog
