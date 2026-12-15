#pragma once

#include "keys.h"
#include "object-store.h"
#include "tenancy.h"

#include <set>
#include <utility>
#include <vector>

namespace coworkerd::state {

// §12. A tied legacy value needs a new GET after paging. A missing,
// unreadable or mismatched object cannot break the tie. The caller still
// needs proof of the selected counts and a subsequent retention check.
template <typename Objects>
kj::Promise<std::optional<NodeUsageHour>> readLegacyHour(Objects& objects, HourlyUsageKey id) {
  auto name = key(id);
  try {
    auto reply = co_await objects.get(std::move(name));
    if (reply.status != 200) co_return std::nullopt;
    auto hour = decodeNodeUsageHour(reply.bytes);
    if (hour.nodeId != id.nodeId || hour.hour != id.hour) co_return std::nullopt;
    co_return std::move(hour);
  } catch (const kj::Exception&) {
    co_return std::nullopt;
  }
}

// Discover every node whose bound must be read, including a retired node
// with only its last marker left. Extra directories need an empty bound
// check. Never use membership or the selected rows as the directory list.
// Keep one page, the cursor guard and at most 65,536 distinct node ids
// (16 MiB of id bytes at maximum length, plus container overhead). At
// 1,024 new nodes a day, retaining one usage marker per node fills this
// budget in 64 days.
template <typename Objects>
kj::Promise<std::optional<std::vector<std::string>>> usageNodes(Objects& objects) {
  constexpr size_t NODE_LIMIT = 65536;
  std::set<std::string> ids;
  ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
  const auto root = nodesPrefix();
  std::string token;
  try {
    do {
      auto page = co_await objects.listPage(root, 1000, std::move(token), "/");
      progress.advance(page.nextToken);
      // A direct child cannot carry a node's marker. A nested key in
      // Contents means the delimiter listing cannot prove completeness.
      for (auto& entry: page.objects)
        if (entry.key.find('/', root.size()) != std::string::npos) co_return std::nullopt;
      for (auto& prefix: page.commonPrefixes) {
        auto id = parseNodePrefix(prefix);
        if (!id) co_return std::nullopt;
        if (ids.size() == NODE_LIMIT && !ids.contains(*id)) co_return std::nullopt;
        ids.insert(std::move(*id));
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  } catch (const kj::Exception&) {
    co_return std::nullopt;
  }
  std::vector<std::string> result;
  result.reserve(ids.size());
  while (!ids.empty()) result.push_back(std::move(ids.extract(ids.begin()).value()));
  co_return std::move(result);
}

}  // namespace coworkerd::state
