#pragma once

#include "log-cleaning.h"

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <vector>

namespace coworkerd {

// What the forked log writers' shared dictionary (common/log-cleaning.h) holds on
// this node, and which calls with secrets the node may start. A value goes into
// it before the first descriptor that carries it is built, and leaves it when
// nothing on this node can still print it, after a grace for output still
// queued. What holds a value:
//   - an admitted call, until the end of its reservation;
//   - a descriptor sent to a process generation for a plan revision, while that
//     generation lives and either its native snapshot lists the revision among
//     its resident isolates (loading and retired ones included), the snapshot
//     cannot be read (any other process: kept until the generation is gone), or
//     the call's deadline has not passed.
// So a value of the current view that no call here needs is not in it, a value
// that left the view while no isolate here had it is gone at once, and one that
// a still-running isolate holds stays until that isolate is gone.
//
// Three bounds, each refusing a call here with SECRET_UNAVAILABLE (nothing
// executed, another node may take it). The dictionary's total (nodeBytes,
// nodePatterns) is the node's safety limit. A tenant's share -- its current and
// earlier values, at their actual size with the escaped forms -- is at most a
// quarter of the total, so no tenant fills the node alone. A tenant's earlier
// values -- held, no longer in its current view -- are bounded by
// tenantEarlierBytes: past it, that tenant's calls with secrets are refused here
// until the isolates that hold them are gone.
//
// A process that names no isolates keeps what it got until its generation is
// gone; when one tenant's earlier values pinned there pass recoveryThresholdBytes,
// that generation (if it is its slot's current one) is drained and stopped by the
// supervisor, at most once every recoveryIntervalMs per slot, so a
// tenant that changes its secrets is never refused on that node for good. A
// tenant that triggers it again within tenantRecoveryCooldownMs causes
// no restart: its Durable Object calls with secrets are refused here instead
// until the cooldown has passed (its earlier values grow too fast).
//
// Used on the node's event loop only.
class SecretDictionary {
public:
  struct Limits {
    size_t nodeBytes = size_t(16) << 20;
    size_t nodePatterns = 65536;
    size_t tenantEarlierBytes = size_t(1) << 20;
    size_t recoveryThresholdBytes = size_t(512) << 10;
    double recoveryIntervalMs = 600000;
    double tenantRecoveryCooldownMs = 3600000;
    double graceMs = SECRET_RELEASE_GRACE_MS;
    // The native processes evict an isolate after this long without a call (0: never).
    double idleEvictMs = 300000;
    double compactEveryMs = 1000;
  };
  // The shared dictionary: append adds needles, replace rebuilds it as exactly
  // the given ones; both false when the region cannot take them. recover asks
  // the node to retire that process generation.
  struct Sink {
    std::function<bool(const std::vector<std::string>&)> append, replace;
    std::function<void(const std::string& processId, uint64_t generation, const std::string& reason)> recover;
  };
  // One live process generation: whether its resident isolates are known (a
  // native snapshot was read), and their plan revisions.
  struct Residents {
    std::string processId;
    uint64_t generation = 0;
    bool known = false;
    std::set<std::string> revisions;
    bool current = false;  // its slot's current generation
  };

  SecretDictionary(Limits limits, Sink sink);

  using Current = std::map<std::string, std::set<std::string>>;
  // File deployments replace their entire view. A catalog updates the
  // resident sets in place on CONTROL and outlives this dictionary.
  void setCurrent(Current values);
  void useCatalog(const Current& values);
  void useCatalog(Current&&) = delete;
  // Before a call of `tenant` that carries `values` starts here: nullopt (the
  // values are held until `untilMs`), or why it is refused on this node.
  // `durable`: a Durable Object call (its process names no isolates).
  std::optional<std::string> admit(const std::string& tenant, const std::set<std::string>& values,
      double nowMs, double untilMs, bool durable = false);
  // A descriptor that carries `values` is about to go to (processId, generation)
  // for plan `revision`; `native`: a native server, whose isolates are idle-evicted.
  // False when the tenant's share or the node's total cannot take values not
  // held yet (they changed since the call was admitted), or the shared
  // dictionary cannot hold them: the descriptor must not be sent.
  bool sent(const std::string& tenant, const std::set<std::string>& values, const std::string& processId,
      uint64_t generation, const std::string& revision, bool native, double nowMs, double untilMs);
  // Releases what nothing has held for the grace, and rebuilds the shared
  // dictionary without it (at most every compactEveryMs).
  void collect(double nowMs, const std::vector<Residents>& residents);
  // Read the process snapshots only when a sent descriptor or an outstanding
  // recovery depends on them. Reservations and compaction use the same clock.
  void collectFrom(double nowMs, const std::function<std::vector<Residents>()>& readResidents);

  // Held values that are no longer current, for the in-process cleaning, and a
  // number that changes whenever they may have.
  std::vector<std::string> earlierValues() const;
  uint64_t earlierRevision() const { return revision; }
  bool holds(const std::string& value) const;
  size_t bytes() const { return liveBytes; }
  size_t earlierBytes(const std::string& tenant) const;
  size_t tenantBytes(const std::string& tenant) const;
  size_t shareBytes() const { return limits.nodeBytes / 4; }
  std::string json(double nowMs) const;

private:
  struct Holder {
    std::string tenant;
    std::set<std::string> values;
    std::string processId;  // empty: the tenant's admitted calls
    uint64_t generation = 0;
    std::string revision;
    bool native = false;
    double untilMs = 0, lastMs = 0;
    std::optional<double> releasedMs;
  };
  using Key = std::tuple<std::string, std::string, uint64_t, std::string>;
  // Adds `values` to the holder; false (and nothing added) when they cannot be published.
  bool hold(Holder& holder, const std::set<std::string>& values, double nowMs);
  void unhold(const std::string& tenant, const std::string& value);
  bool pruneReservation(Holder& holder, double nowMs);
  const Current& currentView() const { return catalog ? *catalog : current; }
  bool publish(const std::vector<std::string>& needles, double nowMs);
  bool compact(double nowMs);
  std::string recovery(const std::string& tenant, double nowMs) const;
  enum class Refusal { FULL, SHARE, EARLIER, COOLED };
  std::optional<std::string> capacityRefusal(const std::string& tenant, const std::set<std::string>& values);
  void countRefusal(const std::string& tenant, Refusal kind);
  void recoverPinned(double nowMs, const std::vector<Residents>& residents);

  Limits limits;
  Sink sink;
  Current current;
  const Current* catalog = nullptr;
  std::map<Key, Holder> holders;
  struct Held {
    uint32_t holders = 0;
    size_t bytes = 0;  // its needles' size in the shared dictionary
    // A later reservation of a different value cannot extend this one.
    double reservedUntilMs = 0;
  };
  std::map<std::pair<std::string, std::string>, Held> held;  // (tenant, value)
  std::map<std::string, uint32_t> needleRefs;                     // needle -> held pairs needing it
  std::set<std::string> published;                                // in the shared dictionary, garbage included
  size_t liveBytes = 0, livePatterns = 0, publishedBytes = 0;
  double lastCompactMs = -1e300;
  uint64_t revision = 0, compactions = 0, refusedFull = 0, refusedShare = 0, refusedEarlier = 0, refusedCooled = 0;
  uint64_t sinkFailures = 0, recoveriesRequested = 0, recoveriesSuppressed = 0;
  struct Refused { uint64_t full = 0, share = 0, earlier = 0, cooled = 0; };
  std::map<std::string, Refused> refusedByTenant;  // at most 256 tenants
  std::map<std::pair<std::string, uint64_t>, double> recovering;  // generation -> when its recovery was asked
  std::map<std::string, double> lastRecoveryMs;                // slot -> the last time one of its was asked
  std::map<std::string, double> tenantRecoveryMs;              // tenant -> the last recovery it caused
  std::map<std::string, double> cooledUntilMs;                 // tenant -> its Durable Object calls refused until
  std::map<std::string, size_t> pinnedUnknown;                 // tenant -> earlier bytes in current unknown generations
};

}  // namespace coworkerd
