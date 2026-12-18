#pragma once

#include "state/keys.h"
#include "tenancy.h"

#include <kj/async.h>

#include <compare>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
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
  // Only for a complete, single-identity local seed read. The store
  // answered but the baseline is unproven. Keep this charge dirty
  // without counting it against admission (§7.2).
  bool unprovenSeed = false;
};

struct NodeListing {
  std::vector<std::string> nodes;
  std::string next;
};
struct LegacyReread {
  std::optional<NodeUsageHour> hour;
};

class AccountingSource {
public:
  virtual ~AccountingSource() noexcept(false) = default;
  // Stream both forms. Exclude prior writers and settle or fence their
  // uploads before seeding. Prove misses as well, including on restart.
  // Return nullopt for an incomplete read. A completed local read
  // without independent evidence returns an unproven seed instead.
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
  // offline or retired, with or without usage rows, one bounded page after
  // `after` (empty for the first). An empty `next` ends the listing. Extra
  // node ids are harmless. Return nullopt unless the page is complete.
  virtual kj::Promise<std::optional<NodeListing>> retentionNodes(std::string after) = 0;
  // One authoritative read of a legacy hour after paging, for a tie at the
  // latest timestamp. Return nullopt if the read fails, which fails the
  // query, and an empty `hour` if the store confirms the object absent.
  virtual kj::Promise<std::optional<LegacyReread>> rereadLegacy(state::HourlyUsageKey) = 0;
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
  // The sum of the proven node contributions. Absent when the hour has
  // contributions and none of them is proven (decision 105). Neither a zero
  // nor an unproven count takes the place of a missing contribution.
  std::optional<UsageCounts> counts;
  // False when a contribution may be missing: a node read in the query
  // sealed the hour (decision 62), or a node's count lacks proof (§12 step 3).
  bool complete;
};

// One slot per node and hour of the queried tenant, about 35 MiB in all
// with 255-byte node ids and 63-byte tenant ids. Ordinary traffic reaches
// this bound when one tenant runs on 88 or more nodes in every hour of a
// 745-hour query. A larger selection produces no history, the same result
// as a failed read. Each listing keeps one 32-byte digest per continuation,
// at most 131,072. Nodes with only a retention marker are read one listing
// page at a time.
constexpr size_t USAGE_SCAN_LIMIT = 65536;

// No membership filter. Hours in order. An incomplete read, a failed reread
// or a failed bound check produces no history at all. A node's legacy count
// without proof in a retained hour, or its tie that no reread resolved, is
// left out of that hour's sum and marks the hour incomplete; an hour with
// no proven contribution is returned without counts. Other hours are
// returned as usual (§12 step 3, decision 105). An expired or empty hour
// is left out.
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

// Dirty tenant-hours at which new tenant loads are refused, under 1 KiB
// each. Loaded tenants keep serving and accepted charges are kept, so work
// of tenants admitted earlier, including log deltas that arrive after an
// eviction, can exceed the bound. The flush pass after a sweep attempt drops
// hours before the retention cutoff. Rows that wait only for proof of a
// legacy baseline do not count: they exist only for hours that hold legacy
// rows of this node, which current writers never create, and they leave
// with retention. Ordinary traffic reaches the bound when 65,536
// tenant-hours wait for their writes at once: while writes fail (a node
// serving 1,000 tenants each hour fills it after about 65 hours), or with
// working writes when that many tenant-hours are charged before a flush
// completes, for example 65,536 tenants in one hour, or 32,768 tenants on
// both sides of an hour rollover while a flush is delayed.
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
  // Admission policy (bucket-format §7.2). A loaded tenant is never refused
  // for usage: charge() and logs() keep every delta, also across an outage
  // and an hour rollover. Before loading a tenant that is not loaded, check
  // admitsLoad() and refuse the load with the store-unavailable answer when
  // it returns false. Rows waiting for proof of a legacy baseline do not
  // count, so they never block loads while the store is healthy.
  bool admitsLoad() const { return pending.size() - proofWaits < dirtyLimit; }
  uint32_t retentionHours() const { return keepMs / 3600000; }
  // Advance the ledger cutoff and establish the writer fence before
  // starting any listing. On failure retry before reading page one.
  kj::Promise<std::optional<UsageSweep>> beginSweep(uint64_t nowMs);
  void charge(std::string tenant, std::string hour, UsageCounts delta);
  // Assign consecutive numbers from 1 at sampling time, across epochs.
  // On a gap, retain the reply at the sampler and retry it in order.
  [[nodiscard]] bool logs(std::string tenant, std::string hour, LogCursor&,
      uint64_t sequence, uint64_t epoch, uint64_t kept);
  // Dirty tenant-hours, including rows whose write is in flight.
  size_t dirtyCount() const { return pending.size(); }
  bool isDirty(const UsageId& id) const { return pending.contains(id); }
  // The next identities of the current flush pass, at most `limit`, oldest
  // hour first. A pass covers exactly the rows dirty when it started; rows
  // that become dirty later, wherever they sort, wait for the next pass,
  // which starts once this one has returned all of its rows. So a row
  // dirtied again behind the cursor, or one that failed, waits only for the
  // current pass, however many new identities arrive. Concurrent charges
  // remain dirty. Retry false or failed calls on a later pass. Empty when
  // nothing is dirty.
  std::vector<UsageId> flushBatch(size_t limit);
  kj::Promise<bool> flush(UsageId id);

private:
  struct Pending {
    UsageCounts delta;
    std::optional<HourlyRow> sending;
    uint64_t arrival = 0;  // a pass covers rows that arrived before it started
    bool busy = false, waitsForProof = false;
  };
  void drop(std::map<UsageId, Pending>::iterator);
  AccountingSource& source;
  std::string node;
  uint64_t keepMs;
  size_t dirtyLimit;
  std::string cutoff;
  std::map<UsageId, Pending> pending;
  size_t proofWaits = 0;
  uint64_t arrivals = 0, passStart = 0;
  std::optional<UsageId> passCursor;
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
  uint64_t discovery;  // ticket from StorageContributions::startRead()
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
// The source reports a node retired once its retirement record exists and
// never reports a sample for a retired node. A read that started before the
// view learned of a retirement can still carry the node's earlier sample.
// So retirement drops the sample at once and keeps the node id until every
// such read has been delivered, then reclaims it.
class StorageContributions {
public:
  StorageContributions(std::string tenant, std::string local);
  // Take a ticket immediately before a read's first I/O and deliver it to
  // refresh() exactly once, a failed read as an incomplete refresh without
  // owners. A reply is the result of a read that this process started, so
  // it never reaches a view in another process: a process restart drops
  // every outstanding read. Tickets are unique in the process, so refresh()
  // refuses a reply meant for a view that it replaced. A refresh that
  // throws on a malformed reply keeps its ticket outstanding: deliver it
  // again as a failed read.
  uint64_t startRead();
  void refresh(const StorageFacts&);
  // Supply live local bytes at commit. Remote values reserve nothing.
  StorageTotal atCommit(uint64_t localBytes) const;
  // Live peers, peers not yet positively retired and retired ids awaiting
  // reclamation.
  size_t peerCount() const { return peers.size(); }

private:
  struct Peer {
    OwnerFact fact;
    uint64_t retiredBefore = 0;  // the first ticket started after learning of it
  };
  std::string tenant, local;
  uint64_t discovery = 0;
  bool complete = false;
  std::set<uint64_t> outstanding;
  std::map<std::string, Peer> peers;
};

}  // namespace coworkerd::catalog
