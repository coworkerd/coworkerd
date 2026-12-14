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
  // Stream both forms. Reject uncertain reads, return nullopt on an
  // incomplete page. A confirmed miss is an empty complete page.
  virtual kj::Promise<std::optional<UsagePage>> page(UsageQuery query, std::string after) = 0;
  // Single fenced writer per node. Conditionally replace revision N-1
  // (absent for N=1), accept an identical retry, reject stale writes.
  // False or a failed promise leaves delivery uncertain.
  virtual kj::Promise<bool> replace(HourlyRow row) = 0;
};

// No membership filter. Incomplete reads produce no authoritative total.
kj::Promise<std::optional<UsageCounts>> historicalUsage(AccountingSource&, UsageQuery);

// Apply to complete listing pages with a stable continuation. XW removes
// only returned objects. Do not declare the pass finished until end of list.
struct UsageListing {
  std::vector<state::HourlyUsageKey> legacy;
  std::vector<UsageId> rows;
};
std::optional<UsageListing> expiredUsage(const std::string& node, uint64_t nowMs,
    uint32_t retentionHours, const std::optional<UsageListing>& page);

// One cursor per cumulative log source and tenant, owned by the sampler,
// independent of catalog residency. Epochs increase on producer restart.
struct LogCursor {
  uint64_t epoch = 0, kept = 0;
};

// Node lifetime, one event loop. Never holds a catalog entry. Pass deltas
// tagged with their tenant and accounting hour even after request teardown.
// Drain before clean shutdown. Restart seeds only a touched row on demand.
class TenantAccounting {
public:
  TenantAccounting(AccountingSource&, std::string node);
  void charge(std::string tenant, std::string hour, UsageCounts delta);
  void logs(std::string tenant, std::string hour, LogCursor&, uint64_t epoch, uint64_t kept);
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
