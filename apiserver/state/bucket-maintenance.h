#pragma once

#include "bucket-content.h"
#include "bucket-namespaces.h"
#include "tenant-maintenance.h"

namespace coworkerd::control {

// Keep this binding, including jobs, alive across serial background passes.
// The request path does not own sweep cursors or orphan observations.
template <typename Objects, typename Reports>
class BucketMaintenance final: public TenantMaintenanceStorage {
  BucketNamespaces<Objects>& names;
  TenantStorage& storage;
  Reports& reports;
  const uint64_t window;
  const state::ManifestContentGraph graph{};
  const std::function<void(const std::string&)> checkPage;

public:
  BucketMaintenance(BucketNamespaces<Objects>& names, Reports& reports, uint64_t windowMs,
      std::function<void(const std::string&)> checkPage = {})
      : names(names), storage(names.io.storage), reports(reports), window(windowMs),
        checkPage(std::move(checkPage)), jobs(storage, *this, names, graph) {
    KJ_REQUIRE(window, "invalid namespace sweep window");
  }
  KJ_DISALLOW_COPY_AND_MOVE(BucketMaintenance);

  TenantMaintenance jobs;
  uint64_t sweepWindowMs() const override { return window; }

  // T and N distinguish opaque store cursors in the two directories.
  // N alone starts the second listing. The job checks the tagged cursor
  // before processing any candidates, including across a resumed sweep.
  kj::Promise<MaintenancePage> scan(std::string id, std::string cursor, uint32_t limit) override {
    KJ_REQUIRE(state::validTenantId(id) && limit && limit <= 1000, "invalid sweep page");
    bool registrations = cursor.starts_with('N');
    requireStorage(cursor.empty() || registrations || (cursor.starts_with('T') && cursor.size() > 1),
        "invalid sweep cursor");
    auto prefix = registrations ? state::namespacesPrefix() : state::tenantPrefix(id);
    auto page = co_await names.io.objects.listPage(prefix, limit, cursor.empty() ? "" : cursor.substr(1));
    requireStorage(page.commonPrefixes.empty() && page.objects.size() <= limit, "invalid sweep listing");
    MaintenancePage result;
    if (!page.nextToken.empty()) result.continuation = (registrations ? "N" : "T") + page.nextToken;
    else if (!registrations) result.continuation = "N";
    // A driver keeps its guard across an interrupted page. Reject cycles
    // before issuing even the candidate registration and age reads.
    if (checkPage) checkPage(result.continuation);
    for (const auto& entry: page.objects) {
      requireStorage(entry.key.starts_with(prefix), "foreign sweep entry");
      auto key = state::parseKey(entry.key);
      if (!key) continue;
      if (registrations) {
        auto ns = std::get_if<state::NamespaceKey>(&*key);
        if (!ns || ns->deleted) continue;
        auto record = co_await names.registration(ns->namespaceId);
        if (!record || record->tenantId != id) continue;
      }
      auto age = co_await storage.ageMs(*key);
      if (age) result.entries.push_back({std::move(*key), *age});
    }
    co_return std::move(result);
  }

  kj::Promise<bool> latestReferences(state::CodeKey key) override {
    auto head = co_await names.tenants.read(key.tenantId);
    // Losing the tenant during the walk cannot authorize a report.
    requireStorage(head && head->status == "active", "tenant changed during content scan");
    co_return co_await contentReferences(storage, *head, key);
  }

  kj::Promise<bool> retainedReferences(std::string id) override {
    auto record = co_await names.registration(id);
    requireStorage(record.has_value(), "lost namespace during reference scan");
    auto& tenant = record->tenantId;
    ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
    std::string token;
    do {
      auto page = co_await storage.listRevisions(tenant, 0, std::move(token));
      progress.advance(page.nextToken);
      for (const auto& entry: page.objects) {
        auto parsed = state::parseKey(entry.key);
        auto key = parsed ? std::get_if<state::ManifestKey>(&*parsed) : nullptr;
        if (!key || !key->revision) continue;
        requireStorage(key->tenantId == tenant, "foreign retained manifest");
        auto stored = co_await storage.read(*key);
        requireStorage(stored.has_value(), "retained manifest disappeared");
        for (const auto& [name, db]: stored->manifest.databases) {
          if (db.id == id || (db.restore && db.restore->sourceNamespaceId == id)) co_return true;
        }
        for (const auto& [name, worker]: stored->manifest.workers) {
          for (const auto& [cls, entry]: worker.namespaces)
            if (entry.id == id) co_return true;
        }
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    co_return false;
  }

  kj::Promise<bool> dataEmpty(std::string id) override {
    co_return !co_await names.hasDataOrUploads(std::move(id));
  }

  void reportMissing(std::string tenant, std::string worker, std::string version, state::CodeKey key) override {
    reports.reportMissing(std::move(tenant), std::move(worker), std::move(version), std::move(key));
  }
  void reportDeleted(std::string tenant, std::string id) override {
    reports.reportDeleted(std::move(tenant), std::move(id));
  }
  void reportUnreferenced(state::CodeKey key, uint64_t age) override {
    reports.reportUnreferenced(std::move(key), age);
  }

  kj::Promise<void> removeRevision(std::string tenant, uint64_t revision) override {
    KJ_REQUIRE(revision, "pruning requires a numbered revision");
    auto name = state::key(state::ManifestKey{std::move(tenant), revision});
    co_await storage.checkWriter();
    auto reply = co_await names.io.objects.remove(std::move(name));
    requireStorage(((reply.status == 200 || reply.status == 204) && reply.bytes.empty()) ||
        (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey"), "tenant prune failed");
    // TenantMaintenance checks absence before attempting the next key.
  }
};

}  // namespace coworkerd::control
