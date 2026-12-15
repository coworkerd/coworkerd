#pragma once

#include "state/keys.h"
#include "tenancy.h"

#include <kj/async.h>

#include <compare>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace coworkerd::catalog {

// §12. Ordinary traffic reaches this bound when many tenants each run once in
// the same hour. Each replacement object has one node, hour, tenant and a
// fixed set of counters. Freeze legacy hours on writer upgrade. Revision 1
// includes this tenant's legacy baseline. Later revisions are absolute too.
struct UsageId {
  std::string node, hour, tenant;
  auto operator<=>(const UsageId&) const = default;
};
struct HourlyRow {
  UsageId id;
  uint64_t revision;
  UsageCounts counts;
};
struct UsageQuery {
  std::string tenant, firstHour, lastHour;  // inclusive UTC
  std::optional<std::string> node;          // absent includes departed nodes
};
struct UsagePage {
  std::vector<NodeUsageHour> legacy;
  std::vector<HourlyRow> rows;
  std::string next;  // empty only at end
};

class AccountingSource {
public:
  virtual ~AccountingSource() noexcept(false) = default;
  // Stream both forms. Exclude prior writers and settle or fence their
  // uploads before seeding. Prove misses as well, including on restart.
  // Return nullopt for any incomplete page or uncertain baseline.
  virtual kj::Promise<std::optional<UsagePage>> page(UsageQuery query, std::string after) = 0;
  // XW supplies evidence for the selected legacy counts after paging.
  // Every acknowledged charge must be represented exactly once. Neither
  // settled uploads nor the last reply or final object alone proves this.
  virtual bool confirmsLegacy(const UsageId&, const UsageCounts&) const = 0;
  // Serialize publication under the node writer fence. Advance one revision,
  // accept an identical retry and reject stale writes. This is a logical
  // operation, not a requirement for conditional overwrite in the bucket.
  // False or a failed promise leaves delivery uncertain.
  virtual kj::Promise<bool> replace(HourlyRow row) = 0;
  // At startup only, supply the bound preloaded under the writer fence.
  // Fail startup on uncertainty. An empty string proves no marker exists.
  virtual std::string sealedBefore(const std::string& node) const = 0;
  // List all retention markers again after paging, including for departed
  // nodes. Return the greatest confirmed hour, empty for a complete listing
  // without a marker, or nullopt on uncertainty.
  virtual kj::Promise<std::optional<std::string>> readBound(std::string node) = 0;
  // After paging, list every node with a `usage-retention/` prefix, live,
  // offline or retired, with or without usage rows. Extra node ids are
  // harmless. Return nullopt unless the listing is complete.
  virtual kj::Promise<std::optional<std::vector<std::string>>> retentionNodes() = 0;
  // One authoritative read of a legacy hour after paging, for a tie at the
  // latest timestamp. Return nullopt if the read fails or finds no object.
  virtual kj::Promise<std::optional<NodeUsageHour>> rereadLegacy(state::HourlyUsageKey) = 0;
  // Synchronous notification for each nonzero charge rejected by retention,
  // including deltas from logs(). The default writes a node diagnostic.
  // An override must log without reentering the ledger or retaining references.
  virtual void outsideRetention(const UsageId&, const std::string& firstRetainedHour) noexcept;
  // Under the writer fence, refresh the bound and publish and verify any
  // required advance before deletion. Fence older puts including cancelled
  // ones across restart. Return the confirmed hour (possibly later than
  // requested) or nullopt on uncertainty. An empty request still needs a read.
  virtual kj::Promise<std::optional<std::string>> sealBefore(
      std::string node, std::string cutoff) = 0;
};

// One UTC hour of a tenant's history. Each node contributes as observed
// during the query, so a sum can mix observation times. The total is
// incomplete if the hour precedes the first retained hour of any node read
// in the query, including a node whose usage-retention/ prefix holds only
// its marker. An hour with no delivered count is left out: no zero and no
// incomplete mark (§12, decisions 62 and 63).
struct HourlyTotal {
  std::string hour;
  UsageCounts counts;
  bool complete;
};

// One slot per node and hour of the queried tenant, about 20 MiB in all.
// Ordinary traffic reaches this bound when one tenant runs on 88 or more
// nodes in every hour of a 745-hour query. A larger selection is reported
// incomplete. Continuations keep one 32-byte digest each, at most 131,072.
constexpr size_t USAGE_SCAN_LIMIT = 65536;

// No membership filter. Hours in order. An incomplete read, a failed bound
// check, an unresolved tie or a legacy count without proof in a retained
// hour produces no history at all.
kj::Promise<std::optional<std::vector<HourlyTotal>>> historicalUsage(
    AccountingSource&, UsageQuery, size_t limit = USAGE_SCAN_LIMIT);

// A complete page from one stable listing of both representations.
struct UsageListing {
  std::vector<state::HourlyUsageKey> legacy;
  std::vector<UsageId> rows;
};

// Begin the listing only after acquiring a sweep. Reuse it for every
// page through end of list. XW deletes only the returned keys. A failed
// page needs a retry, never a successful end of list.
class UsageSweep {
public:
  std::optional<UsageListing> expiredUsage(const std::optional<UsageListing>& page) const;

private:
  friend class TenantAccounting;
  UsageSweep(const std::string& node, const std::string& cutoff): node(node), cutoff(cutoff) {}
  std::string node, cutoff;
};

// One cursor per cumulative log source and tenant, owned by the sampler,
// independent of catalog residency. Epochs increase on producer restart.
struct LogCursor {
  uint64_t sequence = 0, epoch = 0, kept = 0;
};

// Ordinary traffic reaches this bound only while writes fail: a node serving
// 1,000 tenants each hour fills it after about 65 hours. Each dirty
// tenant-hour holds under 1 KiB, about 64 MiB at the limit.
constexpr size_t DIRTY_LIMIT = 65536;

// Node lifetime, one event loop. Never holds a catalog entry. Pass deltas
// tagged with their tenant and accounting hour even after request teardown.
// Drain before clean shutdown. Restart seeds only a touched row on demand.
class TenantAccounting {
public:
  // Supply store time at startup, also on restart. Zero and settings above
  // the format limit use the maximum retention of 31 days.
  TenantAccounting(AccountingSource&, std::string node, uint64_t nowMs, uint32_t retentionHours,
      size_t dirtyLimit = DIRTY_LIMIT);
  // Admission policy. charge() and logs() never drop an accepted delta, so
  // check the current hour before accepting new work for a tenant. A tenant
  // already dirty in that hour is admitted. A new one waits until flushes
  // bring the dirty tenant-hours below the limit. Work admitted earlier can
  // exceed the limit by its own charges.
  bool admits(const std::string& tenant, const std::string& hour) const;
  uint32_t retentionHours() const { return keepMs / 3600000; }
  // Advance the ledger cutoff and establish the writer fence before
  // starting any listing. On failure retry before reading page one.
  kj::Promise<std::optional<UsageSweep>> beginSweep(uint64_t nowMs);
  void charge(std::string tenant, std::string hour, UsageCounts delta);
  // Assign consecutive numbers from 1 at sampling time, across epochs.
  // On a gap, retain the reply at the sampler and retry it in order.
  [[nodiscard]] bool logs(std::string tenant, std::string hour, LogCursor&,
      uint64_t sequence, uint64_t epoch, uint64_t kept);
  // Snapshot at most `limit` dirty identities after `after`, oldest hour
  // first. Continue the next pass from the last one returned and start
  // again from the beginning on an empty result, so one failing row cannot
  // starve the others. Concurrent charges remain dirty. Retry false or
  // failed calls on a later pass.
  std::vector<UsageId> dirty(size_t limit = SIZE_MAX, const std::optional<UsageId>& after = {}) const;
  kj::Promise<bool> flush(UsageId id);

private:
  struct Pending {
    UsageCounts delta;
    std::optional<HourlyRow> sending;
    bool busy = false;
  };
  AccountingSource& source;
  std::string node;
  uint64_t keepMs;
  size_t dirtyLimit;
  std::string cutoff;
  std::map<UsageId, Pending> pending;
};

struct OwnerSample {
  uint64_t epoch, sequence, bytes;
};
struct OwnerFact {
  std::string node;
  bool retired;
  std::optional<OwnerSample> sample;  // missing or failed refresh
};
struct StorageFacts {
  std::string tenant;
  uint64_t discovery;  // monotonic read ticket assigned before I/O
  bool complete;
  std::vector<OwnerFact> owners;
};
struct StorageTotal {
  uint64_t bytes;
  bool complete;
  bool overflow;
  bool allows(uint64_t growth, uint64_t limit) const;
};

// One tenant per view. Inject membership and publications independently of
// tenant loads. Retain the last sample until positive retirement, including
// across a failed read. Rehydrate from published facts on process start.
// The source assigns tickets in read order, reports a node retired once its
// retirement record exists and never reports a sample for a retired node.
// Retirement drops the sample at once and keeps only the node id. The id
// is reclaimed when a complete refresh with a later ticket no longer lists
// the node. A refresh older than that one, or older than one that reported
// an unknown node retired, cannot add a node. So a delayed publication
// cannot restore a retired contribution, before or after a restart.
class StorageContributions {
public:
  StorageContributions(std::string tenant, std::string local);
  void refresh(const StorageFacts&);
  // Supply live local bytes at commit. Remote values reserve nothing.
  StorageTotal atCommit(uint64_t localBytes) const;
  // Live peers, peers not yet positively retired and retired ids awaiting
  // reclamation.
  size_t peerCount() const { return peers.size(); }

private:
  struct Peer {
    OwnerFact fact;
    uint64_t retiredAt = 0;
  };
  std::string tenant, local;
  uint64_t discovery = 0, reclaimedAt = 0;
  bool complete = false;
  std::map<std::string, Peer> peers;
};

}  // namespace coworkerd::catalog
