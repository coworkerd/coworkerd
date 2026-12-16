#pragma once

#include "bucket-accounting.h"
#include "state/usage-writer.h"

#include <memory>

namespace coworkerd::catalog {

// Only the local ledger may ask this source to seed a row. Inventory
// readers have their own request-scoped scans, including departed nodes.
// The fence owns the node identity and all writes through settlement.
template <typename Objects, typename Fence>
class NodeUsage final: private BucketAccounting<Objects> {
public:
  // Proof readback and legacy admission use the same numeric equality.
  static bool same(const UsageCounts& a, const UsageCounts& b) {
    auto fields = [](const UsageCounts& c) {
      return std::tie(c.requests, c.logLines, c.egressBytes, c.cpuMs, c.isolateMs);
    };
    return fields(a) == fields(b);
  }

  static kj::Promise<std::unique_ptr<NodeUsage>> open(Objects& objects, Fence& fence,
      std::string node, uint64_t nowMs, uint32_t retentionHours) {
    state::nodePrefix(node);
    // Election, timeout and a final GET are insufficient. Exclude old
    // writers and settle outstanding creates and deletes across restarts.
    co_await fence.excludePrior(node);
    requireStorage(fence.held(node), "cannot acquire usage writer");
    std::string first;
    if constexpr (requires { fence.restoredHour(); }) {
      first = fence.restoredHour();
    } else {
      state::UsageRetention retention(objects);
      first = co_await retention.read(node);
      requireStorage(fence.held(node), "lost usage writer at startup");
      if (!first.empty()) {
        co_await fence.excludeBefore(node, first);
        requireStorage(fence.held(node), "lost usage writer restoring retention");
      }
    }
    co_return std::unique_ptr<NodeUsage>(
        new NodeUsage(objects, fence, std::move(node), std::move(first), nowMs, retentionHours));
  }
  KJ_DISALLOW_COPY_AND_MOVE(NodeUsage);

  TenantAccounting& ledger() { return accounting; }

  // Capture the confirmed seal once for the row scan. No page may
  // authorize deletion by itself. Failed or late deletes are repeatable
  // because sealed hours cannot reopen.
  kj::Promise<void> sweep(uint64_t nowMs, uint32_t limit = 1000) {
    auto pass = co_await accounting.beginSweep(nowMs);
    requireStorage(pass.has_value(), "unconfirmed usage sweep");
    auto remove = [&](state::UsageRowKey id) -> kj::Promise<void> {
      UsageListing candidate;
      candidate.rows.push_back({id.nodeId, id.hour, id.tenantId});
      auto expired = pass->expiredUsage(std::move(candidate));
      requireStorage(expired.has_value(), "incomplete usage sweep");
      if (expired->rows.empty()) co_return;
      requireStorage(fence.held(node), "lost usage writer during sweep");
      auto response = co_await objects.remove(state::key(id));
      if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return;
      requireStorage((response.status == 200 || response.status == 204) && response.bytes.empty(),
          "cannot remove expired usage");
    };
    co_await state::scanUsageKeys<state::UsageRowKey>(objects, state::usageRowsPrefix(node), limit, remove);
    state::UsageRetention retention(objects);
    co_await retention.prune(node, fence);
    requireStorage(fence.held(node), "lost usage writer after sweep");
  }

private:
  Objects& objects;
  Fence& fence;
  const std::string node, start;
  state::UsageWriter<Objects> writer;
  TenantAccounting accounting;

  NodeUsage(Objects& objects, Fence& fence, std::string node, std::string start,
      uint64_t nowMs, uint32_t retentionHours)
      : BucketAccounting<Objects>(objects), objects(objects), fence(fence),
        node(std::move(node)), start(std::move(start)), writer(objects),
        accounting(*this, this->node, nowMs, retentionHours) {}

  std::string sealedBefore(const std::string& owner) const override {
    KJ_REQUIRE(owner == node, "wrong usage owner");
    return start;
  }

  kj::Promise<std::optional<std::string>> sealBefore(std::string owner, std::string cutoff) override {
    KJ_REQUIRE(owner == node, "wrong usage owner");
    state::UsageRetention retention(objects);
    auto confirmed = co_await retention.prepare(node, std::move(cutoff), fence);
    if constexpr (requires { fence.confirmedHour(confirmed); }) fence.confirmedHour(confirmed);
    co_return confirmed;
  }

  kj::Promise<std::optional<UsagePage>> page(UsageQuery query, std::string after) override {
    KJ_REQUIRE(query.node == node && query.firstHour == query.lastHour && after.empty(), "unexpected seed query");
    requireStorage(fence.held(node), "usage writer stopped");
    UsageId id{node, query.firstHour, query.tenant};
    UsagePage result;
    // No more than one revision survives selection for the local seed.
    auto prefix = state::usageRevisionsPrefix(node, id.tenant, id.hour);
    std::optional<state::UsageRowKey> latest;
    co_await state::scanUsageKeys<state::UsageRowKey>(objects, std::move(prefix), 1000,
        [&](state::UsageRowKey row) -> kj::Promise<void> {
      if (!latest || latest->revision < row.revision) latest = std::move(row);
      return kj::READY_NOW;
    });
    if (latest) {
      auto counts = co_await state::readUsageRow(objects, *latest);
      if (!counts) co_return std::nullopt;
      result.rows.push_back({id, latest->revision, *counts});
    }
    // A complete empty listing under the writer fence starts this share
    // at revision 1 with the local charges alone.
    requireStorage(fence.held(node), "lost usage writer while seeding");
    co_return std::move(result);
  }

  bool confirmsLegacy(const UsageId&, const UsageCounts&) const override { return false; }

  kj::Promise<bool> replace(HourlyRow row) override {
    KJ_REQUIRE(row.id.node == node, "wrong usage owner");
    state::UsageRowKey id{node, row.id.tenant, row.id.hour, row.revision};
    co_return co_await writer.replace(std::move(id), row.counts, fence);
  }
};

}  // namespace coworkerd::catalog
