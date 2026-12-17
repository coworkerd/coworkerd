#pragma once

#include "bucket-inventory.h"

namespace coworkerd::control {

// One request's access to the verified bucket. The inventory decides
// scope before starting discovery. The reporter receives no raw counts.
template <typename Objects, typename Reports>
class BucketInventoryStorage {
public:
  BucketInventoryStorage(Objects& objects, TenantStorage& content, Reports& reports)
      : objects(objects), content(content), reports(reports) {}

  Objects& usageObjects() { return objects; }
  auto fetch(state::CodeKey id) { return content.fetch(std::move(id)); }
  auto ageMs(state::CodeKey id) { return content.ageMs(std::move(id)); }
  void reportUnreferenced(state::CodeKey id, uint64_t age) { reports.reportUnreferenced(std::move(id), age); }
  void unprovenUsage(const state::HourlyUsageKey& id, const std::string& tenant) {
    reports.unprovenUsage(id, tenant);
  }

  kj::Promise<std::optional<LegacyUsageProof>> legacyProof(state::HourlyUsageKey id, std::string tenant) {
    state::UsageProofKey name{id.nodeId, tenant, id.hour};
    auto counts = co_await state::readUsageProof(objects, std::move(name));
    if (!counts) co_return std::nullopt;
    co_return LegacyUsageProof{std::move(id), std::move(tenant), *counts};
  }

  // No synthetic continuation spans multiple directories. A pass keeps
  // one node page, one tenant page, one key page and at most one decoded
  // object at a time.
  template <typename Batch>
  kj::Promise<void> scanHours(const std::optional<std::string>& filter, uint32_t limit,
      const UsageResponse* range, Batch& batch) {
    auto observe = [&](state::UsageRowKey id) -> kj::Promise<void> {
      if (range && !range->includes(id.hour)) co_return;
      batch.observe({id.nodeId, id.hour}, id.tenantId, id.revision, 0, std::nullopt);
    };
    ListingProgress discovery(ListingProgress::Scope::INCREMENTAL);
    std::string token;
    do {
      auto page = co_await state::readUsageNodes(objects, std::move(token));
      discovery.advance(page.next);
      for (const auto& node: page.nodes) {
        if (filter) {
          co_await state::scanUsageKeys<state::UsageRowKey>(objects, state::usageRowsPrefix(node, *filter), limit,
              observe);
        } else {
          co_await state::scanNodeUsageRows(objects, node, limit, observe);
        }
      }
      token = std::move(page.next);
    } while (!token.empty());
  }

  // Pruning can win the race between LIST and GET. Only NoSuchKey
  // permits another scan. A missing share stays unresolved until the
  // final retention check, even when a lower revision still exists.
  kj::Promise<std::optional<UsageCounts>> readHighest(state::UsageRowKey id, uint32_t limit) {
    auto counts = co_await state::readUsageRow(objects, id);
    for (unsigned fresh = 0; !counts && fresh < 2; ++fresh) {
      auto prefix = state::usageRevisionsPrefix(id.nodeId, id.tenantId, id.hour);
      uint64_t highest = 0;
      co_await state::scanUsageKeys<state::UsageRowKey>(objects, std::move(prefix), limit,
          [&](const state::UsageRowKey& row) -> kj::Promise<void> {
        highest = std::max(highest, row.revision);
        return kj::READY_NOW;
      });
      if (highest < id.revision) co_return std::nullopt;
      id.revision = highest;
      counts = co_await state::readUsageRow(objects, id);
    }
    co_return counts;
  }

private:
  Objects& objects;
  TenantStorage& content;
  Reports& reports;
};

}  // namespace coworkerd::control
