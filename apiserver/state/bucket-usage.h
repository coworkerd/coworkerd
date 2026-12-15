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
  // one node page, one key page and at most one decoded object at a time.
  template <typename Batch>
  kj::Promise<void> scanHours(const std::optional<std::string>& filter, uint32_t limit,
      const UsageResponse* range, Batch& batch) {
    ListingProgress discovery(ListingProgress::Scope::INCREMENTAL);
    std::string token;
    do {
      auto page = co_await state::readUsageNodes(objects, std::move(token));
      discovery.advance(page.next);
      for (const auto& node: page.nodes) {
        co_await state::scanUsageKeys<state::HourlyUsageKey>(objects, state::usagePrefix(node), limit,
            [&](state::HourlyUsageKey id) -> kj::Promise<void> {
          if (range && !range->includes(id.hour)) co_return;
          auto hour = co_await state::readLegacyHour(objects, id);
          requireStorage(hour.has_value(), "listed legacy usage disappeared");
          for (const auto& [tenant, counts]: hour->tenants) {
            if (!filter || tenant == *filter) batch.observe(id, tenant, 0, hour->updatedAtUnixMs, counts);
          }
        });
        auto prefix = filter ? state::usageRowsPrefix(node, *filter) : state::usageRowsPrefix(node);
        co_await state::scanUsageKeys<state::UsageRowKey>(objects, std::move(prefix), limit,
            [&](state::UsageRowKey id) -> kj::Promise<void> {
          if (range && !range->includes(id.hour)) co_return;
          auto counts = co_await state::readUsageRow(objects, id);
          batch.observe({id.nodeId, id.hour}, id.tenantId, id.revision, 0, counts);
        });
      }
      token = std::move(page.next);
    } while (!token.empty());
  }

private:
  Objects& objects;
  TenantStorage& content;
  Reports& reports;
};

}  // namespace coworkerd::control
