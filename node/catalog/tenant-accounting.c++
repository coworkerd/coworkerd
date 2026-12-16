#include "tenant-accounting.h"

#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <set>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace coworkerd::catalog {
namespace {
constexpr auto MAX_COUNT = std::numeric_limits<uint64_t>::max();

void checkTenant(const std::string& tenant) {
  if (!state::validTenantId(tenant)) throw std::invalid_argument("invalid accounting tenant");
}

UsageCounts plus(UsageCounts a, const UsageCounts& b) {
  if (b.requests > MAX_COUNT - a.requests || b.egressBytes > MAX_COUNT - a.egressBytes ||
      b.logLines > MAX_COUNT - a.logLines || b.cpuMs < 0 || b.isolateMs < 0 ||
      !std::isfinite(a.cpuMs + b.cpuMs) || !std::isfinite(a.isolateMs + b.isolateMs))
    throw std::overflow_error("invalid usage counters");
  a.add(b);
  return a;
}

bool empty(const UsageCounts& c) {
  return !c.requests && !c.logLines && !c.egressBytes && !c.cpuMs && !c.isolateMs;
}

struct Latest {
  uint64_t revision = 0, legacyTime = 0;
  UsageCounts counts;
  bool conflict = false, expired = false, unproven = false;
};
bool equalCounts(const UsageCounts& a, const UsageCounts& b) {
  return std::tie(a.requests, a.logLines, a.egressBytes, a.cpuMs, a.isolateMs) ==
      std::tie(b.requests, b.logLines, b.egressBytes, b.cpuMs, b.isolateMs);
}
using Selection = std::map<UsageId, Latest>;
struct Selected {
  Selection rows;
  std::string bound;  // greatest first retained hour of any node read
};

// Restart and historical queries must agree even if a listing repeats a row
// or returns the legacy object last. Retain only the queried tenant's rows.
kj::Promise<std::optional<Selected>> selectUsage(AccountingSource& source, UsageQuery query,
    size_t limit, std::string* writerCutoff = nullptr) {
  checkTenant(query.tenant);
  if (query.node) state::nodePrefix(*query.node);
  usageHourStartMs(query.firstHour);
  usageHourStartMs(query.lastHour);
  KJ_REQUIRE(query.firstHour <= query.lastHour);
  auto matches = [&](const UsageId& id) {
    return (!query.node || *query.node == id.node) && id.tenant == query.tenant &&
        id.hour >= query.firstHour && id.hour <= query.lastHour;
  };
  Selected result;
  auto& selected = result.rows;
  // Too many node-hours for one tenant produce no result.
  auto slot = [&](const UsageId& id) -> Latest* {
    auto it = selected.find(id);
    if (it != selected.end()) return &it->second;
    if (selected.size() >= limit) return nullptr;
    return &selected.try_emplace(id).first->second;
  };
  std::string after;
  // One digest per continuation catches a repeat anywhere in the walk.
  ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
  do {
    auto page = co_await source.page(query, after);
    if (!page) co_return std::nullopt;
    progress.advance(page->next);
    if (page->unprovenSeed) {
      if (!writerCutoff || !query.node || query.firstHour != query.lastHour ||
          !after.empty() || !page->next.empty() || !page->legacy.empty() || !page->rows.empty())
        co_return std::nullopt;
      auto seed = slot({*query.node, query.firstHour, query.tenant});
      if (!seed) co_return std::nullopt;
      seed->unproven = true;
    }
    for (const auto& legacy : page->legacy) {
      UsageId id{legacy.nodeId, legacy.hour, query.tenant};
      auto it = legacy.tenants.find(query.tenant);
      if (!matches(id) || it == legacy.tenants.end()) continue;
      state::key(state::HourlyUsageKey{id.node, id.hour});
      bool first = !selected.contains(id);
      auto best = slot(id);
      if (!best) co_return std::nullopt;
      if (best->revision) continue;
      if (first || legacy.updatedAtUnixMs > best->legacyTime) {
        *best = {0, legacy.updatedAtUnixMs, it->second};
      } else if (legacy.updatedAtUnixMs == best->legacyTime && !equalCounts(it->second, best->counts)) {
        best->conflict = true;
      }
    }
    for (const auto& row : page->rows) {
      if (!matches(row.id)) continue;
      state::key(state::HourlyUsageKey{row.id.node, row.id.hour});
      KJ_REQUIRE(row.revision != 0);
      auto best = slot(row.id);
      if (!best) co_return std::nullopt;
      if (row.revision > best->revision) *best = {row.revision, 0, row.counts};
    }
    after = std::move(page->next);
  } while (!after.empty());

  // §12 step 1. Read the authoritative hour again for a tie that no
  // replacement resolved. Proof is still required for the reread count.
  for (auto& [id, best] : selected) {
    if (best.revision || !best.conflict) continue;
    auto exact = co_await source.rereadLegacy(state::HourlyUsageKey{id.node, id.hour});
    if (!exact) co_return std::nullopt;
    if (!exact->hour || exact->hour->nodeId != id.node || exact->hour->hour != id.hour) continue;
    auto it = exact->hour->tenants.find(id.tenant);
    if (it == exact->hour->tenants.end()) continue;
    best = {0, exact->hour->updatedAtUnixMs, it->second};
  }

  // Read the durable cutoff after the last page and every reread. A sweep
  // can seal an hour between reading its legacy value and looking up its
  // replacement. Both forms expire at that seal, independent of physical
  // deletion order. Check an explicit owner even on an empty page.
  auto observe = [&](const std::string& owner, const std::string& bound) {
    if (!bound.empty()) state::key(state::HourlyUsageKey{owner, bound});
    if (writerCutoff) *writerCutoff = std::max(*writerCutoff, bound);
    result.bound = std::max(result.bound, bound);
  };
  // UsageId sorts by node first, so one read covers all hours of a node.
  // Mark expired rows and remove them only after discovery below, which
  // skips the nodes read here.
  auto it = selected.begin();
  while (query.node || it != selected.end()) {
    const auto owner = query.node ? *query.node : it->first.node;
    auto bound = co_await source.readBound(owner);
    if (!bound) co_return std::nullopt;
    observe(owner, *bound);
    for (; it != selected.end() && it->first.node == owner; ++it) {
      if (it->first.hour < *bound) it->second.expired = true;
    }
    if (query.node) break;
  }
  // Count every other node whose retention prefix is listed, even one whose
  // rows cleanup already removed, one listing page at a time.
  if (!query.node) {
    ListingProgress nodeProgress(ListingProgress::Scope::INCREMENTAL);
    std::string next;
    do {
      auto listed = co_await source.retentionNodes(next);
      if (!listed) co_return std::nullopt;
      nodeProgress.advance(listed->next);
      for (const auto& owner : listed->nodes) {
        state::nodePrefix(owner);
        auto found = selected.lower_bound(UsageId{owner, {}, {}});
        if (found != selected.end() && found->first.node == owner) continue;
        auto bound = co_await source.readBound(owner);
        if (!bound) co_return std::nullopt;
        observe(owner, *bound);
      }
      next = std::move(listed->next);
    } while (!next.empty());
  }
  std::erase_if(selected, [](const auto& entry) { return entry.second.expired; });

  // A replacement or a strictly newer observation can resolve a tie
  // on a later page. Require independent proof for any remaining legacy
  // row. Proof covers one node and one hour (decision 105).
  for (auto& [id, best] : selected) {
    if (!best.revision && (best.conflict || !source.confirmsLegacy(id, best.counts)))
      best.unproven = true;
  }
  co_return result;
}
}  // namespace

kj::Promise<std::optional<std::vector<HourlyTotal>>> historicalUsage(
    AccountingSource& source, UsageQuery query, size_t limit) {
  auto selected = co_await selectUsage(source, std::move(query), limit);
  if (!selected) co_return std::nullopt;
  // §12: proof, expiry and completeness apply per node and hour.
  struct Hour {
    std::optional<UsageCounts> proven;
    bool unproven = false;
  };
  std::map<std::string, Hour> hours;
  for (const auto& [id, best] : selected->rows) {
    auto& total = hours[id.hour];
    if (best.unproven) {
      total.unproven = true;
    } else {
      total.proven = plus(total.proven.value_or(UsageCounts{}), best.counts);
    }
  }
  std::vector<HourlyTotal> history;
  for (auto& [hour, total] : hours) {
    // A node read in this query sealed the hour, or a node's count lacks
    // proof: a share may be missing.
    bool complete = hour >= selected->bound && !total.unproven;
    history.push_back({hour, total.proven, complete});
  }
  co_return history;
}

kj::Promise<std::optional<UsageSweep>> TenantAccounting::beginSweep(uint64_t nowMs) {
  if (nowMs > keepMs) cutoff = std::max(cutoff, usageHour(nowMs - keepMs));
  auto confirmed = co_await source.sealBefore(node, cutoff);
  // A newer sweep or seed may have advanced the ledger during the listing.
  if (!confirmed || *confirmed < cutoff) co_return std::nullopt;
  if (!confirmed->empty()) state::key(state::HourlyUsageKey{node, *confirmed});
  cutoff = *confirmed;
  co_return UsageSweep(node, cutoff);
}

std::optional<UsageListing> UsageSweep::expiredUsage(const std::optional<UsageListing>& page) const {
  if (!page) return std::nullopt;
  UsageListing remove;
  if (cutoff.empty()) return remove;
  for (const auto& key : page->legacy) {
    state::key(key);
    if (key.nodeId == node && key.hour < cutoff) remove.legacy.push_back(key);
  }
  for (const auto& id : page->rows) {
    state::key(state::HourlyUsageKey{id.node, id.hour});
    checkTenant(id.tenant);
    if (id.node == node && id.hour < cutoff) remove.rows.push_back(id);
  }
  return remove;
}

namespace {
// Process-wide, so that a view refuses a reply for a view it replaced.
std::atomic<uint64_t> readTickets{0};
}  // namespace

TenantAccounting::TenantAccounting(AccountingSource& source, std::string node,
    uint64_t nowMs, uint32_t retentionHours, size_t dirtyLimit)
    : source(source), node(std::move(node)), dirtyLimit(dirtyLimit) {
  state::nodePrefix(this->node);
  constexpr uint32_t maxHours = 31 * 24;
  if (!retentionHours || retentionHours > maxHours) retentionHours = maxHours;
  keepMs = uint64_t(retentionHours) * 3600000;
  cutoff = source.sealedBefore(this->node);
  if (!cutoff.empty()) state::key(state::HourlyUsageKey{this->node, cutoff});
  if (nowMs > keepMs) cutoff = std::max(cutoff, usageHour(nowMs - keepMs));
}

void AccountingSource::outsideRetention(const UsageId& id, const std::string& firstRetainedHour) noexcept {
  KJ_LOG(WARNING, "usage charge outside retention", id.node.c_str(), id.tenant.c_str(),
      id.hour.c_str(), firstRetainedHour.c_str());
}

void TenantAccounting::charge(std::string tenant, std::string hour, UsageCounts delta) {
  checkTenant(tenant);
  state::key(state::HourlyUsageKey{node, hour});
  if (empty(delta)) return;
  UsageId id{node, std::move(hour), std::move(tenant)};
  if (id.hour < cutoff) {
    source.outsideRetention(id, cutoff);
    return;
  }
  auto it = pending.find(id);
  auto sum = plus(it == pending.end() ? UsageCounts{} : it->second.delta, delta);
  if (it == pending.end()) it = pending.try_emplace(id, Pending{.arrival = ++arrivals}).first;
  it->second.delta = sum;
}

void TenantAccounting::drop(std::map<UsageId, Pending>::iterator it) {
  if (it->second.waitsForProof) --proofWaits;
  pending.erase(it);
}

bool TenantAccounting::logs(std::string tenant, std::string hour, LogCursor& cursor,
    uint64_t sequence, uint64_t epoch, uint64_t kept) {
  if (!sequence) throw std::invalid_argument("invalid log sequence");
  if (sequence <= cursor.sequence) return true;
  if (sequence - cursor.sequence != 1) return false;
  if (epoch < cursor.epoch || (epoch == cursor.epoch && kept <= cursor.kept)) {
    cursor.sequence = sequence;
    return true;
  }
  auto delta = epoch == cursor.epoch ? kept - cursor.kept : kept;
  charge(std::move(tenant), std::move(hour), {.logLines = delta});
  cursor = {sequence, epoch, kept};
  return true;
}

std::vector<UsageId> TenantAccounting::flushBatch(size_t limit) {
  std::vector<UsageId> rows;
  if (!limit || pending.empty()) return rows;
  auto member = [&](const auto& entry) { return entry.second.arrival <= passStart; };
  auto it = passCursor ? pending.upper_bound(*passCursor) : pending.end();
  it = std::find_if(it, pending.end(), member);
  if (it == pending.end()) {
    // The pass is over. Rows that arrive from now on wait for the next one.
    passStart = arrivals;
    it = pending.begin();
  }
  // Each row that arrived during the pass is skipped at most once.
  for (; it != pending.end() && rows.size() < limit; ++it) {
    if (member(*it)) rows.push_back(it->first);
  }
  passCursor = rows.back();
  return rows;
}

kj::Promise<bool> TenantAccounting::flush(UsageId id) {
  auto it = pending.find(id);
  if (it == pending.end()) co_return true;
  auto& entry = it->second;
  if (entry.busy) co_return false;
  if (id.hour < cutoff) {
    drop(it);
    co_return true;
  }
  {
    entry.busy = true;
    // A sweep can advance while a read or put is suspended. Only the
    // active flush may release its entry, including on cancellation.
    KJ_DEFER({
      entry.busy = false;
      if (id.hour < cutoff) drop(it);
    });
    if (!entry.sending) {
      UsageQuery query{id.tenant, id.hour, id.hour, node};
      auto previous = co_await selectUsage(source, std::move(query), USAGE_SCAN_LIMIT, &cutoff);
      if (id.hour < cutoff) co_return true;
      if (!previous) co_return false;
      auto& base = previous->rows[id];
      if (base.unproven) {
        // Retried on every pass, but blocks no load (DIRTY_LIMIT).
        if (!std::exchange(entry.waitsForProof, true)) ++proofWaits;
        co_return false;
      }
      if (std::exchange(entry.waitsForProof, false)) --proofWaits;
      KJ_REQUIRE(base.revision != MAX_COUNT);
      entry.sending = HourlyRow{id, base.revision + 1, plus(plus({}, base.counts), entry.delta)};
      entry.delta = {};
    }
    // Freeze the exact replacement across cancellation or lost replies.
    // Charges arriving during the put belong to a subsequent revision.
    bool applied = co_await source.replace(*entry.sending);
    if (id.hour < cutoff) co_return true;
    if (!applied) co_return false;
    entry.sending.reset();
  }
  if (empty(entry.delta)) drop(it);
  co_return true;
}

StorageContributions::StorageContributions(std::string tenant, std::string local)
    : tenant(std::move(tenant)), local(std::move(local)) {
  checkTenant(this->tenant);
  state::nodePrefix(this->local);
}

uint64_t StorageContributions::startRead() {
  auto ticket = ++readTickets;
  outstanding.insert(ticket);
  return ticket;
}

void StorageContributions::refresh(const StorageFacts& facts) {
  if (facts.tenant != tenant) throw std::invalid_argument("wrong storage tenant");
  for (const auto& fact : facts.owners) state::nodePrefix(fact.node);
  if (!outstanding.erase(facts.discovery)) throw std::invalid_argument("unknown storage read");
  if (facts.discovery >= discovery) {
    discovery = facts.discovery;
    complete = facts.complete;
  }
  for (const auto& fact : facts.owners) {
    if (fact.node == local && !fact.retired) continue;
    auto& peer = peers.try_emplace(fact.node, Peer{OwnerFact{fact.node, false, {}}}).first->second;
    if (fact.retired && !peer.fact.retired) {
      peer.fact.retired = true;
      peer.fact.sample.reset();
      // Any read started so far may have observed the node before.
      peer.retiredBefore = readTickets + 1;
    }
    if (peer.fact.retired || !fact.sample) continue;
    const auto& s = *fact.sample;
    auto& sample = peer.fact.sample;
    if (!sample || std::tie(s.epoch, s.sequence) > std::tie(sample->epoch, sample->sequence))
      sample = s;
  }
  // Reclaim a retired id once no read started before the view learned of
  // the retirement is outstanding. The local node stays retired for good.
  const uint64_t oldest = outstanding.empty() ? UINT64_MAX : *outstanding.begin();
  std::erase_if(peers, [&](const auto& entry) {
    const auto& [node, peer] = entry;
    return node != local && peer.fact.retired && oldest >= peer.retiredBefore;
  });
}

StorageTotal StorageContributions::atCommit(uint64_t localBytes) const {
  StorageTotal result{localBytes, complete, false};
  for (const auto& [node, peer] : peers) {
    if (node == local) throw std::logic_error("retired owner");
    if (peer.fact.retired) continue;
    if (!peer.fact.sample) {
      result.complete = false;
      continue;
    }
    if (peer.fact.sample->bytes > MAX_COUNT - result.bytes) {
      result.bytes = MAX_COUNT;
      result.overflow = true;
      result.complete = false;
    } else {
      result.bytes += peer.fact.sample->bytes;
    }
  }
  return result;
}

bool StorageTotal::allows(uint64_t growth, uint64_t limit) const {
  if (!growth) return true;
  return !overflow && growth <= MAX_COUNT - bytes && (!limit || bytes + growth <= limit);
}

}  // namespace coworkerd::catalog
