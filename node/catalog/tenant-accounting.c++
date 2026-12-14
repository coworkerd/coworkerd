#include "tenant-accounting.h"

#include <kj/debug.h>

#include <algorithm>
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
  bool conflict = false;
};
bool equalCounts(const UsageCounts& a, const UsageCounts& b) {
  return std::tie(a.requests, a.logLines, a.egressBytes, a.cpuMs, a.isolateMs) ==
      std::tie(b.requests, b.logLines, b.egressBytes, b.cpuMs, b.isolateMs);
}
using Selection = std::map<UsageId, Latest>;

// Restart and historical queries must agree even if a listing repeats a row
// or returns the legacy object last. Retain only the queried tenant's rows.
kj::Promise<std::optional<Selection>> selectUsage(
    AccountingSource& source, UsageQuery query, std::string* writerCutoff = nullptr) {
  checkTenant(query.tenant);
  if (query.node) state::nodePrefix(*query.node);
  usageHourStartMs(query.firstHour);
  usageHourStartMs(query.lastHour);
  KJ_REQUIRE(query.firstHour <= query.lastHour);
  auto matches = [&](const UsageId& id) {
    return (!query.node || *query.node == id.node) && id.tenant == query.tenant &&
        id.hour >= query.firstHour && id.hour <= query.lastHour;
  };
  Selection selected;
  std::string after;
  std::set<std::string> seen;
  do {
    auto page = co_await source.page(query, after);
    if (!page) co_return std::nullopt;
    for (const auto& legacy : page->legacy) {
      UsageId id{legacy.nodeId, legacy.hour, query.tenant};
      auto it = legacy.tenants.find(query.tenant);
      if (!matches(id) || it == legacy.tenants.end()) continue;
      state::key(state::HourlyUsageKey{id.node, id.hour});
      auto [pos, first] = selected.try_emplace(id);
      auto& best = pos->second;
      if (best.revision) continue;
      if (first || legacy.updatedAtUnixMs > best.legacyTime) {
        best = {0, legacy.updatedAtUnixMs, it->second};
      } else if (legacy.updatedAtUnixMs == best.legacyTime && !equalCounts(it->second, best.counts)) {
        best.conflict = true;
      }
    }
    for (const auto& row : page->rows) {
      if (!matches(row.id)) continue;
      state::key(state::HourlyUsageKey{row.id.node, row.id.hour});
      KJ_REQUIRE(row.revision != 0);
      auto& best = selected[row.id];
      if (row.revision > best.revision) best = {row.revision, 0, row.counts};
    }
    KJ_REQUIRE(page->next.empty() || seen.insert(page->next).second,
        "repeated usage continuation");
    after = std::move(page->next);
  } while (!after.empty());
  // Read the durable cutoff after the last page. A sweep can seal an
  // hour between reading its legacy value and looking up its replacement.
  // Both forms expire at that seal, independent of physical deletion order.
  // UsageId sorts by node first, so one lookup covers all its hours.
  // Check an explicit owner even on an empty page. A sweep may have
  // deleted the last row while the writer was reading its baseline.
  auto it = selected.begin();
  while (query.node || it != selected.end()) {
    const auto owner = query.node ? *query.node : it->first.node;
    auto bound = co_await source.readBound(owner);
    if (!bound) co_return std::nullopt;
    if (!bound->empty()) state::key(state::HourlyUsageKey{owner, *bound});
    if (writerCutoff) *writerCutoff = std::max(*writerCutoff, *bound);
    while (it != selected.end() && it->first.node == owner) {
      if (it->first.hour < *bound) it = selected.erase(it);
      else ++it;
    }
    if (query.node) break;
  }

  // A replacement or a strictly newer observation can resolve a tie
  // on a later page. Require independent proof for any remaining legacy row.
  for (const auto& [id, best] : selected) {
    if (!best.revision && (best.conflict || !source.confirmsLegacy(id, best.counts)))
      co_return std::nullopt;
  }
  co_return selected;
}
}  // namespace

kj::Promise<std::optional<UsageCounts>> historicalUsage(AccountingSource& source, UsageQuery query) {
  auto selected = co_await selectUsage(source, std::move(query));
  if (!selected) co_return std::nullopt;
  UsageCounts total;
  for (const auto& [id, best] : *selected) total = plus(total, best.counts);
  co_return total;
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

TenantAccounting::TenantAccounting(AccountingSource& source, std::string node,
    uint64_t nowMs, uint32_t retentionHours)
    : source(source), node(std::move(node)) {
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
  pending[id].delta = sum;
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

std::vector<UsageId> TenantAccounting::dirty() const {
  std::vector<UsageId> rows;
  for (const auto& [id, entry] : pending) rows.push_back(id);
  return rows;
}

kj::Promise<bool> TenantAccounting::flush(UsageId id) {
  auto it = pending.find(id);
  if (it == pending.end()) co_return true;
  auto& entry = it->second;
  if (entry.busy) co_return false;
  if (id.hour < cutoff) {
    pending.erase(it);
    co_return true;
  }
  {
    entry.busy = true;
    // A sweep can advance while a read or put is suspended. Only the
    // active flush may release its entry, including on cancellation.
    KJ_DEFER({
      entry.busy = false;
      if (id.hour < cutoff) pending.erase(it);
    });
    if (!entry.sending) {
      UsageQuery query{id.tenant, id.hour, id.hour, node};
      auto previous = co_await selectUsage(source, std::move(query), &cutoff);
      if (id.hour < cutoff) co_return true;
      if (!previous) co_return false;
      auto& base = (*previous)[id];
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
  if (empty(entry.delta)) pending.erase(it);
  co_return true;
}

StorageContributions::StorageContributions(std::string tenant, std::string local)
    : tenant(std::move(tenant)), local(std::move(local)) {
  checkTenant(this->tenant);
  state::nodePrefix(this->local);
}

void StorageContributions::refresh(const StorageFacts& facts) {
  if (facts.tenant != tenant) throw std::invalid_argument("wrong storage tenant");
  for (const auto& fact : facts.owners) state::nodePrefix(fact.node);
  if (facts.discovery >= discovery) {
    discovery = facts.discovery;
    complete = facts.complete;
  }
  for (const auto& fact : facts.owners) {
    if (fact.node == local && !fact.retired) continue;
    auto& peer = peers.try_emplace(fact.node, OwnerFact{fact.node, false, {}}).first->second;
    if (fact.retired) {
      peer.retired = true;
      peer.sample.reset();
    }
    if (peer.retired || !fact.sample) continue;
    const auto& s = *fact.sample;
    if (!peer.sample || std::tie(s.epoch, s.sequence) > std::tie(peer.sample->epoch, peer.sample->sequence))
      peer.sample = s;
  }
}

StorageTotal StorageContributions::atCommit(uint64_t localBytes) const {
  StorageTotal result{localBytes, complete, false};
  for (const auto& [node, peer] : peers) {
    if (node == local) throw std::logic_error("retired owner");
    if (peer.retired) continue;
    if (!peer.sample) {
      result.complete = false;
      continue;
    }
    if (peer.sample->bytes > MAX_COUNT - result.bytes) {
      result.bytes = MAX_COUNT;
      result.overflow = true;
      result.complete = false;
    } else {
      result.bytes += peer.sample->bytes;
    }
  }
  return result;
}

bool StorageTotal::allows(uint64_t growth, uint64_t limit) const {
  if (!growth) return true;
  return !overflow && growth <= MAX_COUNT - bytes && (!limit || bytes + growth <= limit);
}

}  // namespace coworkerd::catalog
