#pragma once

#include "tenant-inventory.h"

#include <set>
#include <stdexcept>
#include <utility>

namespace coworkerd::control {

// One source per inventory operation. Discard it on failure. The reader
// supplies §5 reads and each maintenance job owns its inner scans. Bind
// TenantStorage, TenantMaintenanceStorage and hourly usage to the same bucket.
template <typename Storage, typename Reader = TenantStore, typename Jobs = TenantMaintenance>
class BucketInventory final: public InventorySource {
public:
  BucketInventory(Storage& storage, Reader& reader, Jobs& jobs)
      : storage(storage), reader(reader), jobs(jobs) {}
  KJ_DISALLOW_COPY_AND_MOVE(BucketInventory);

  kj::Promise<std::optional<state::Manifest>> read(std::string id) override {
    return reader.read(std::move(id));
  }

  kj::Promise<TenantPage> list(std::string continuation, uint32_t limit) override {
    auto& progress = resume(tenants, continuation);
    auto page = co_await reader.list(std::move(continuation), limit);
    progress.advance(page.continuation);
    co_return page;
  }

  kj::Promise<UsagePage> usage(std::optional<std::string> filter,
      std::string continuation, uint32_t limit) override {
    auto& progress = resume(hours, continuation);
    auto page = co_await storage.usage(std::move(filter), std::move(continuation), limit);
    progress.advance(page.continuation);
    co_return page;
  }

  kj::Promise<void> repairSystemHint(uint64_t revision) override {
    co_await storage.checkWriter();
    state::ManifestKey hint{DEFAULT_TENANT, revision};
    co_await storage.publishCurrent(std::move(hint));
  }

  kj::Promise<std::string> maintain(InventoryJob job, std::string id,
      std::string continuation, uint32_t limit) override {
    // Each job checks its own page before performing any side effects.
    if (job == InventoryJob::REPAIR)
      return jobs.repair(std::move(id), std::move(continuation), limit);
    return jobs.sweep(std::move(id), std::move(continuation), limit);
  }

  kj::Promise<bool> references(const state::Manifest& view, const state::CodeKey& candidate) override {
    requireStorage(candidate.tenantId == view.tenantId, "foreign inventory candidate");
    // Retain only names while checking this revision. A missing or corrupt
    // branch cannot establish that a deferred candidate is unreferenced.
    state::ManifestContentGraph graph;
    auto pending = graph.references(view);
    std::set<std::string> seen;
    while (!pending.empty()) {
      auto ref = std::move(pending.back());
      pending.pop_back();
      auto name = state::key(ref);
      requireStorage(ref.tenantId == view.tenantId && ObjectStore::stateKey(name, false),
          "invalid tenant content key");
      if (!seen.insert(std::move(name)).second) continue;
      auto stored = co_await storage.fetch(ref);
      requireStorage(stored && stored->content.key == ref, "missing or mismatched tenant content");
      auto& object = stored->content;
      if (ref.kind == state::CodeKey::DEFINITION)
        requireStorage(state::matchesDefinition(view, object), "wrong tenant definition");
      // The graph verifies the digest even for terminal modules and assets.
      try {
        for (auto& child: graph.references(object)) pending.push_back(std::move(child));
      } catch (const std::invalid_argument&) {
        failStorage("corrupt tenant content");
      }
    }
    co_return seen.contains(state::key(candidate));
  }

  kj::Promise<std::optional<uint64_t>> ageMs(state::CodeKey key) override {
    return storage.ageMs(std::move(key));
  }

  void reportUnreferenced(state::CodeKey key, uint64_t age) override {
    storage.reportUnreferenced(std::move(key), age);
  }

private:
  Storage& storage;
  Reader& reader;
  Jobs& jobs;
  std::optional<ListingProgress> tenants, hours;

  static ListingProgress& resume(std::optional<ListingProgress>& scan, const std::string& start) {
    if (!scan) {
      scan.emplace();
      if (!start.empty()) scan->advance(start);
    }
    return *scan;
  }
};

}  // namespace coworkerd::control
