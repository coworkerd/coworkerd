#pragma once

#include "state/keys.h"
#include "tenancy.h"

#include <kj/async.h>

#include <compare>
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

// No membership filter. Incomplete reads produce no authoritative total.
kj::Promise<std::optional<UsageCounts>> historicalUsage(AccountingSource&, UsageQuery);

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

// Node lifetime, one event loop. Never holds a catalog entry. Pass deltas
// tagged with their tenant and accounting hour even after request teardown.
// Drain before clean shutdown. Restart seeds only a touched row on demand.
class TenantAccounting {
public:
  // Supply store time at startup, also on restart. Zero and settings above
  // the format limit use the maximum retention of 31 days.
  TenantAccounting(AccountingSource&, std::string node, uint64_t nowMs, uint32_t retentionHours);
  uint32_t retentionHours() const { return keepMs / 3600000; }
  // Advance the ledger cutoff and establish the writer fence before
  // starting any listing. On failure retry before reading page one.
  kj::Promise<std::optional<UsageSweep>> beginSweep(uint64_t nowMs);
  void charge(std::string tenant, std::string hour, UsageCounts delta);
  // Assign consecutive numbers from 1 at sampling time, across epochs.
  // On a gap, retain the reply at the sampler and retry it in order.
  [[nodiscard]] bool logs(std::string tenant, std::string hour, LogCursor&,
      uint64_t sequence, uint64_t epoch, uint64_t kept);
  // Snapshot dirty identities for a flush pass. Concurrent charges remain
  // dirty. Retry false or failed calls on a later pass.
  std::vector<UsageId> dirty() const;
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
class StorageContributions {
public:
  StorageContributions(std::string tenant, std::string local);
  void refresh(const StorageFacts&);
  // Supply live local bytes at commit. Remote values reserve nothing.
  StorageTotal atCommit(uint64_t localBytes) const;

private:
  std::string tenant, local;
  uint64_t discovery = 0;
  bool complete = false;
  std::map<std::string, OwnerFact> peers;
};

}  // namespace coworkerd::catalog
