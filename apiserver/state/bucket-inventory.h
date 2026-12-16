#pragma once

#include "bucket-content.h"
#include "tenant-inventory.h"
#include "usage-response.h"
#include "state/usage-history.h"
#include "state/usage-retention.h"

#include <algorithm>
#include <deque>
#include <iterator>
#include <map>
#include <set>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <variant>

namespace coworkerd::control {

// Keep the evidence independently of node membership through retention.
// Only a verified guarantee covering every acknowledged write allows the
// ordered case. Otherwise supply the durable acknowledged total.
struct LegacyUsageProof {
  struct OrderedPublication {};
  state::HourlyUsageKey key;
  std::string tenant;
  std::variant<std::monostate, OrderedPublication, UsageCounts> evidence;
};

// One source per inventory operation. Discard it on failure. The reader
// supplies §5 reads and each maintenance job owns its inner scans. Bind
// TenantStorage, TenantMaintenanceStorage and hourly usage to the same bucket.
// Keep unprovenUsage marks and visitor sums in the same request-local
// result. Discard both on any failed page. A mark without a sum means
// unavailable. A mark with a sum means the proven total is incomplete.
template <typename Storage, typename Reader = TenantStore, typename Jobs = TenantMaintenance>
class BucketInventory final: public InventorySource {
public:
  // One slot per (node, hour, tenant), even across repeated observations.
  // 64 nodes serving 1,024 tenants each fill the default batch. Defer
  // whole hours to the next pass. If 65,537 tenants each run once on
  // the same node in an hour, that hour cannot fit even by itself.
  // Ask for a tenant-scoped read, which needs one slot per node-hour.
  // After selection, one node can span batches. Its provisional output
  // needs one slot per tenant-hour in range on that node (24 per tenant
  // for 24 hours of continuous use). Keep one node page, one key page
  // or reread, one proof and the listing histories. Release the raw
  // scan before listing retention markers.
  BucketInventory(Storage& storage, Reader& reader, Jobs& jobs, size_t usageSlots = 65536)
      : storage(storage), reader(reader), jobs(jobs), usageSlots(usageSlots) {}
  KJ_DISALLOW_COPY_AND_MOVE(BucketInventory);

  // Propagate this selection limit through the async history visitor
  // separately from failed reads. Retrying the same scan cannot help.
  static constexpr kj::Exception::DetailTypeId TENANT_REQUIRED = 0x636f776b2d757367ull;

  // Run one authorized pass. Never expose earlier sums if a later page,
  // exact reread or retention check fails. The caller supplies member IDs
  // for the response only. Membership does not restrict the bucket walk.
  kj::Promise<ApiAnswer> usageAnswer(InventoryAccess access, std::optional<std::string> tenant,
      uint64_t from, uint64_t to, std::set<std::string> members, uint32_t limit = 1000,
      UsageView view = UsageView::RANGE) {
    if (to <= from || to - from > 366ull * 24 * 3600 * 1000)
      co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid usage range");
    KJ_REQUIRE(!answer && !hours, "inventory pass already started");
    UsageResponse result(tenant, from, to, std::move(members));
    answer = &result;
    KJ_DEFER(answer = nullptr);
    try {
      TenantInventory inventory(*this, limit);
      co_await inventory.history(std::move(access), tenant, [&](const NodeUsageHour& hour) {
        result.add(hour);
        return kj::READY_NOW;
      });
      // Do not reclassify an already checked node using a later seal.
      auto& objects = storage.usageObjects();
      state::UsageRetention retention(objects);
      ListingProgress guard(ListingProgress::Scope::INCREMENTAL);
      std::string token;
      do {
        auto page = co_await state::readUsageNodes(objects, std::move(token));
        guard.advance(page.next);
        for (const auto& node: page.nodes) {
          if (!result.checked(node)) result.bound(node, co_await retention.read(node));
        }
        token = std::move(page.next);
      } while (!token.empty());
      co_return result.finish(view);
    } catch (const kj::Exception& e) {
      // Tenant details need the distinction before deciding whether to emit null.
      if (view == UsageView::TOTAL && e.getDetail(UsageResponse::COUNTER_OVERFLOW_DETAIL) != kj::none) throw;
      if (isStorageFailure(e))
        co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "cannot read usage history");
      if (!tenant && e.getDetail(TENANT_REQUIRED) != kj::none)
        co_return ApiAnswer::error(422, "USAGE_TENANT_REQUIRED",
            "More than " + std::to_string(usageSlots) + " tenants used one node in an hour. "
            "Request one tenant at a time with GET /v1/tenants/{t}/usage.");
      throw;
    }
  }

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
    requireStorage(limit && limit <= 1000 && usageSlots, "invalid usage page budget");
    if (!hours) {
      cursor = continuation;
      scope = filter;
    } else {
      requireStorage(filter == scope && !cursor.empty() && cursor == continuation, "invalid usage continuation");
    }
    auto& progress = resume(hours, continuation);
    // Selection may run ahead of delivery when a node spans batches.
    // Finish its reads once. Page the retained hours without rescanning.
    while (ready.empty()) {
      co_await readBatch(filter, limit, progress);
      if (nextBatch.empty()) break;
    }
    UsagePage page;
    while (!ready.empty() && page.hours.size() < limit) {
      page.hours.push_back(std::move(ready.front()));
      ready.pop_front();
    }
    cursor.clear();
    if (!ready.empty() || !nextBatch.empty()) {
      const auto& last = page.hours.back();
      cursor = usageName({last.nodeId, last.hour});
    }
    page.continuation = cursor;
    co_return page;
  }

private:
  kj::Promise<void> readBatch(const std::optional<std::string>& filter, uint32_t limit,
      ListingProgress& progress) {
    // Resume at the first deferred hour. A fresh scan must not reopen
    // an already completed node if a new row has appeared behind it.
    UsageBatch batch{cursor, nextBatch, filter, limit, usageSlots};
    co_await scanHours(filter, limit, batch);
    nextBatch = batch.deferred;
    progress.advance(nextBatch);

    // One exact reread can resolve several tenants. Preserve unresolved
    // conflicts until we know which hours survived the last reread.
    for (auto& [name, hour]: batch.selected) {
      if (std::none_of(hour.tenants.begin(), hour.tenants.end(), [](const auto& entry) {
        return entry.second.conflict && !entry.second.revision;
      })) continue;
      auto exact = co_await state::readLegacyHour(storage.usageObjects(), hour.key);
      if (!exact) continue;
      for (auto& [tenant, best]: hour.tenants) {
        if (!best.conflict || best.revision) continue;
        auto found = exact->tenants.find(tenant);
        if (found != exact->tenants.end()) {
          best.counts = found->second;
          best.time = exact->updatedAtUnixMs;
          best.conflict = false;
        }
      }
    }

    // Proof lookups can themselves cross a sweep. Collect them before
    // checking retention. Missing proof matters only for a retained hour.
    for (auto& [name, hour]: batch.selected) {
      for (auto& [tenant, best]: hour.tenants) {
        if (best.revision || best.conflict) continue;
        auto proof = co_await storage.legacyProof(hour.key, tenant);
        if (!proof || proof->key != hour.key || proof->tenant != tenant) continue;
        auto total = std::get_if<UsageCounts>(&proof->evidence);
        best.proven = std::holds_alternative<LegacyUsageProof::OrderedPublication>(proof->evidence) ||
            (total && UsageBatch::same(*total, best.counts));
      }
    }

    // In key order only the last node can continue into the next
    // batch. Carry its observations, including unresolved shares. They
    // already spent their read budgets, so merge only after all rereads.
    if (!pending.empty() && nextBatch.starts_with(state::usagePrefix(pending.begin()->second.key.nodeId))) {
      // A middle batch on the same node. Move just the new hours.
      pending.merge(batch.selected);
      requireStorage(batch.selected.empty(), "repeated usage selection");
      co_return;
    }
    batch.selected.merge(pending);
    requireStorage(pending.empty(), "repeated usage selection");
    if (!nextBatch.empty()) {
      const auto& last = batch.selected.rbegin()->second.key;
      auto prefix = state::usagePrefix(last.nodeId);
      if (nextBatch.starts_with(prefix)) {
        for (auto it = batch.selected.lower_bound(prefix); it != batch.selected.end();)
          pending.insert(batch.selected.extract(it++));
      }
    }
    state::UsageRetention retention(storage.usageObjects());
    std::string node, cutoff;
    for (auto& [name, hour]: batch.selected) {
      if (node != hour.key.nodeId) {
        node = hour.key.nodeId;
        cutoff = co_await retention.read(node);
        if (answer) answer->bound(node, cutoff);
      }
      hour.expired = hour.key.hour < cutoff;
    }
    // No unproven marks escape a page whose last retention read failed.
    for (const auto& [name, hour]: batch.selected) {
      if (hour.expired) continue;
      NodeUsageHour resolved{hour.key.nodeId, hour.key.hour, 0, {}};
      for (const auto& [tenant, best]: hour.tenants) {
        requireStorage(!best.revision || !best.conflict, "missing or conflicting usage revision");
        if (!best.revision && !best.proven) {
          if (answer) answer->unproven(hour.key.hour, tenant);
          else storage.unprovenUsage(hour.key, tenant);
          continue;
        }
        resolved.updatedAtUnixMs = std::max(resolved.updatedAtUnixMs, best.time);
        resolved.tenants.emplace(tenant, best.counts);
      }
      if (!resolved.tenants.empty()) ready.push_back(std::move(resolved));
    }
  }

public:
  kj::Promise<void> repairSystemHint(uint64_t revision) override {
    KJ_REQUIRE(revision, "unverified system hint");
    // The admitted view can be overtaken while we wait. Repair rereads
    // the authoritative head and corrects a stale publication.
    auto token = co_await jobs.repair(DEFAULT_TENANT, {}, 1000);
    requireStorage(token.empty(), "unfinished system hint repair");
  }

  // Run one administrative pass with the same maintenance instance. The
  // live inventory deliberately hides permanent marks, so walk those
  // separately even when there are no live tenants left.
  template <typename Registry>
  kj::Promise<void> sweepAll(InventoryAccess access, Registry& registry, uint32_t limit) {
    TenantInventory live(*this, limit);
    co_await live.maintain(std::move(access), InventoryJob::SWEEP);
    co_await registry.sweepDeletedOrphans(jobs, limit);
  }

  kj::Promise<std::string> maintain(InventoryJob job, std::string id,
      std::string continuation, uint32_t limit) override {
    if (job == InventoryJob::REPAIR)
      co_return co_await jobs.repair(std::move(id), std::move(continuation), limit);
    if (continuation.empty()) {
      // §6.1 keeps the latest two revisions. Prune once per live visit,
      // then renew the §5 check before starting the first sweep page.
      co_await jobs.prune(id, 2);
      auto current = co_await reader.read(id);
      if (!current) co_return std::string();
      requireStorage(current->tenantId == id && current->revision &&
          (current->status == "active" || current->status == "deleting"),
          "invalid tenant after pruning");
      if (current->status == "deleting") co_return std::string();
    }
    co_return co_await jobs.sweep(std::move(id), std::move(continuation), limit);
  }

  kj::Promise<bool> references(const state::Manifest& view, const state::CodeKey& candidate) override {
    return contentReferences(storage, view, candidate);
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
  size_t usageSlots;
  UsageResponse* answer = nullptr;
  std::optional<ListingProgress> tenants, hours;

  static std::string usageName(const state::HourlyUsageKey& key) {
    try {
      return state::key(key);
    } catch (const std::invalid_argument&) {
      failStorage("invalid usage identity");
    }
  }

  struct Observation {
    uint64_t revision, time;
    UsageCounts counts;
    bool conflict = false, proven = false;
  };
  struct Hour {
    state::HourlyUsageKey key;
    std::map<std::string, Observation> tenants;
    bool expired = false;
  };
  // The selection limit still applies to each scan. In addition to the
  // output keep at most one split node's observations across scans, one
  // per requested tenant-hour on that node. Drain ready before scanning.
  std::map<std::string, Hour> pending;
  std::deque<NodeUsageHour> ready;
  std::optional<std::string> scope;
  std::string nextBatch, cursor;

  struct UsageBatch {
    const std::string& after;
    const std::string& first;
    const std::optional<std::string>& filter;
    uint32_t limit;
    size_t slots;
    size_t used = 0;
    std::map<std::string, Hour> selected{};
    std::string deferred{};

    void observe(state::HourlyUsageKey key, const std::string& tenant,
        uint64_t revision, uint64_t time, std::optional<UsageCounts> counts) {
      if (filter && *filter != tenant) return;
      requireStorage(state::validTenantId(tenant), "invalid usage tenant");
      auto name = usageName(key);
      if (name <= after || name < first || (!deferred.empty() && name >= deferred)) return;
      auto& hour = selected.try_emplace(name, Hour{std::move(key), {}}).first->second;
      // A listed row keeps its position until its share is resolved.
      // An earlier count cannot fill a gap at the highest revision.
      Observation candidate{revision, time, counts.value_or(UsageCounts{}), !counts};
      auto [it, inserted] = hour.tenants.try_emplace(tenant, candidate);
      auto& best = it->second;
      if (!inserted) {
        if (std::tie(revision, time) > std::tie(best.revision, best.time)) {
          best = candidate;
        } else if (revision == best.revision && time == best.time && (!counts || !same(*counts, best.counts))) {
          best.conflict = true;
        }
        return;
      }
      if (++used > slots || selected.size() > limit) {
        // Keep a prefix of whole node-hours. Once we drop an hour we
        // cannot reintroduce it on this pass, even if space opens up.
        if (selected.size() == 1) {
          auto error = KJ_EXCEPTION(FAILED, "usage hour exceeds inventory budget");
          error.setDetail(TENANT_REQUIRED, kj::heapArray<kj::byte>(0));
          kj::throwFatalException(kj::mv(error));
        }
        auto last = std::prev(selected.end());
        deferred = last->first;
        used -= last->second.tenants.size();
        selected.erase(last);
      }
    }

    static bool same(const UsageCounts& a, const UsageCounts& b) {
      return std::tie(a.requests, a.logLines, a.egressBytes, a.cpuMs, a.isolateMs) ==
          std::tie(b.requests, b.logLines, b.egressBytes, b.cpuMs, b.isolateMs);
    }
  };

  kj::Promise<void> scanHours(const std::optional<std::string>& filter, uint32_t limit, UsageBatch& batch) {
    if constexpr (requires { storage.scanHours(filter, limit, answer, batch); }) {
      co_await storage.scanHours(filter, limit, answer, batch);
      // Resolve just the selected shares, once each after all pages.
      // A deferred hour gets its own budget when its batch is selected.
      for (auto& [name, hour]: batch.selected) {
        for (auto& [tenant, best]: hour.tenants) {
          state::UsageRowKey id{hour.key.nodeId, tenant, hour.key.hour, best.revision};
          if (auto counts = co_await storage.readHighest(std::move(id), limit)) {
            best.counts = *counts;
            best.conflict = false;
          }
        }
      }
    } else {
      // A source that already supplies decoded pages owns its inner
      // listings. Check its page cursor across the entire selection.
      ListingProgress raw;
      std::string token;
      do {
        // Stream both forms (catalog::UsagePage) including departed nodes.
        // The reader decodes at most one multi-tenant legacy object per
        // page. Other objects each carry one fixed set of counters.
        auto page = co_await storage.usage(filter, std::move(token), limit);
        requireStorage(page && page->legacy.size() <= 1 && page->legacy.size() + page->rows.size() <= limit,
            "incomplete or oversized usage page");
        raw.advance(page->next);
        for (auto& hour: page->legacy) {
          if (answer && !answer->includes(hour.hour)) continue;
          for (auto& [id, counts]: hour.tenants) {
            batch.observe({hour.nodeId, hour.hour}, id, 0, hour.updatedAtUnixMs, counts);
          }
        }
        for (auto& row: page->rows) {
          if (answer && !answer->includes(row.id.hour)) continue;
          requireStorage(row.revision != 0, "invalid usage revision");
          batch.observe({row.id.node, row.id.hour}, row.id.tenant, row.revision, 0, row.counts);
        }
        token = std::move(page->next);
      } while (!token.empty());
    }
  }

  static ListingProgress& resume(std::optional<ListingProgress>& scan, const std::string& start) {
    if (!scan) {
      scan.emplace();
      if (!start.empty()) scan->advance(start);
    }
    return *scan;
  }
};

}  // namespace coworkerd::control
