#pragma once

#include "state/usage-history.h"
#include "state/usage-retention.h"
#include "tenant-accounting.h"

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

}  // namespace coworkerd::catalog
