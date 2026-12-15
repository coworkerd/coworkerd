#pragma once

#include "state/usage-history.h"
#include "state/usage-retention.h"
#include "tenant-accounting.h"

#include <kj/debug.h>

#include <utility>

namespace coworkerd::catalog {

// Reads shared by the history reader and the node writer. The writer
// supplies its own fence, row stream and independent legacy proof.
template <typename Objects>
class BucketAccounting: public AccountingSource {
public:
  explicit BucketAccounting(Objects& objects): objects(objects), retention(objects) {}

  kj::Promise<std::optional<std::string>> readBound(std::string node) final {
    try {
      co_return co_await retention.read(std::move(node));
    } catch (const kj::Exception&) {
      co_return std::nullopt;
    }
  }

  // historicalUsage owns the continuation guard across all pages. Keep
  // just this page, even when retired nodes outnumber selected rows.
  kj::Promise<std::optional<NodeListing>> retentionNodes(std::string after) final {
    const auto root = state::nodesPrefix();
    try {
      auto page = co_await objects.listPage(root, 1000, std::move(after), "/");
      if (page.objects.size() + page.commonPrefixes.size() > 1000) co_return std::nullopt;
      for (const auto& entry: page.objects) {
        if (!entry.key.starts_with(root) || entry.key.find('/', root.size()) != std::string::npos)
          co_return std::nullopt;
      }
      NodeListing result;
      result.nodes.reserve(page.commonPrefixes.size());
      for (const auto& prefix: page.commonPrefixes) {
        auto id = state::parseNodePrefix(prefix);
        if (!id) co_return std::nullopt;
        result.nodes.push_back(std::move(*id));
      }
      result.next = std::move(page.nextToken);
      co_return std::move(result);
    } catch (const kj::Exception&) {
      co_return std::nullopt;
    }
  }

  kj::Promise<std::optional<LegacyReread>> rereadLegacy(state::HourlyUsageKey id) final {
    try {
      co_return LegacyReread{co_await state::readLegacyHour(objects, std::move(id))};
    } catch (const kj::Exception&) {
      co_return std::nullopt;
    }
  }

private:
  Objects& objects;
  state::UsageRetention<Objects> retention;
};

// One bounded step per tick. A failed row stays dirty for the next pass
// without blocking its siblings. A successful step can still leave work.
inline kj::Promise<bool> flushUsageBatch(TenantAccounting& ledger, size_t limit) {
  bool ok = true;
  for (auto& id: ledger.flushBatch(limit)) {
    try {
      if (!co_await ledger.flush(std::move(id))) ok = false;
    } catch (const kj::Exception&) {
      ok = false;
    }
  }
  co_return ok;
}

// One per tenant on the control loop. Cancel reads before dropping this
// view. The reader starts discovery on invocation and returns the same
// tenant and ticket with the membership, retirement and publication facts.
class StorageUsageReader {
public:
  StorageUsageReader(std::string tenant, std::string local)
      : tenant(std::move(tenant)), view(this->tenant, std::move(local)) {}
  KJ_DISALLOW_COPY_AND_MOVE(StorageUsageReader);

  template <typename Read>
  kj::Promise<void> refresh(Read read) {
    StorageFacts failed{tenant, 0, false, {}};
    bool delivered = false;
    failed.discovery = view.startRead();
    // Cancellation and malformed replies must also release the ticket.
    // Never apply the peer list of a failed read.
    KJ_DEFER(if (!delivered) view.refresh(failed));
    auto facts = co_await read(tenant, failed.discovery);
    requireStorage(facts.tenant == tenant && facts.discovery == failed.discovery,
        "wrong storage usage read");
    for (const auto& owner: facts.owners)
      requireStorage(!owner.retired || !owner.sample, "retired node reported a sample");
    view.refresh(facts);
    delivered = true;
  }

  const StorageContributions& contributions() const { return view; }

private:
  const std::string tenant;
  StorageContributions view;
};

}  // namespace coworkerd::catalog
