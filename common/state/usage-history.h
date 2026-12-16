#pragma once

#include "keys.h"
#include "object-store.h"
#include "tenancy.h"
#include "usage-records.h"

#include <utility>
#include <vector>

namespace coworkerd::state {

struct UsageNodePage {
  std::vector<std::string> nodes;
  std::string next;
};

// The caller guards the continuation for the entire scan and checks it
// before acting on any entry. Include nodes with only a retention marker.
template <typename Objects>
kj::Promise<UsageNodePage> readUsageNodes(Objects& objects, std::string after) {
  const auto root = nodesPrefix();
  auto page = co_await objects.listPage(root, 1000, std::move(after), "/");
  requireStorage(page.objects.size() + page.commonPrefixes.size() <= 1000, "oversized usage node page");
  for (const auto& entry: page.objects)
    requireStorage(entry.key.starts_with(root) && entry.key.find('/', root.size()) == std::string::npos,
        "invalid usage directory entry");
  UsageNodePage result;
  result.nodes.reserve(page.commonPrefixes.size());
  for (const auto& prefix: page.commonPrefixes) {
    auto id = parseNodePrefix(prefix);
    requireStorage(id.has_value(), "invalid usage node prefix");
    result.nodes.push_back(std::move(*id));
  }
  result.next = std::move(page.nextToken);
  co_return std::move(result);
}

// §12, decision 116. Only a confirmed miss leaves a tie unresolved.
// A failed read invalidates the query, even if a later sweep would
// expire this hour. A successful read still needs independent proof.
template <typename Objects>
kj::Promise<std::optional<NodeUsageHour>> readLegacyHour(Objects& objects, HourlyUsageKey id) {
  auto reply = co_await objects.get(key(id));
  if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return std::nullopt;
  requireStorage(reply.status == 200, "cannot read legacy usage");
  try {
    auto hour = decodeNodeUsageHour(reply.bytes);
    requireStorage(hour.nodeId == id.nodeId && hour.hour == id.hour, "wrong legacy usage identity");
    co_return std::move(hour);
  } catch (const kj::Exception&) {
    failStorage("invalid legacy usage response");
  }
}

template <typename Objects>
kj::Promise<std::optional<UsageCounts>> readUsageProof(Objects& objects, UsageProofKey id) {
  auto reply = co_await objects.get(key(id));
  if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return std::nullopt;
  requireStorage(reply.status == 200, "cannot read usage proof");
  co_return decodeUsageRecord(id, reply.bytes);
}

// A listed revision may disappear after its successor or the retention
// marker lands. An exact miss needs one of those observations. It can
// never authorize a lower row, a legacy share or an empty seed.
template <typename Objects>
kj::Promise<std::optional<UsageCounts>> readUsageRow(Objects& objects, UsageRowKey id) {
  auto reply = co_await objects.get(key(id));
  if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return std::nullopt;
  requireStorage(reply.status == 200, "cannot read listed usage row");
  co_return decodeUsageRecord(id, reply.bytes);
}

// Each prefix owns one continuation history. Validate a page before
// invoking any consumer. Consumers must not publish partial results.
template <typename Id, typename Objects, typename Visit>
kj::Promise<void> scanUsageKeys(Objects& objects, std::string prefix, uint32_t limit, Visit visit) {
  requireStorage(limit && limit <= 1000, "invalid usage page size");
  ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
  std::string token;
  do {
    auto page = co_await objects.listPage(prefix, limit, std::move(token));
    progress.advance(page.nextToken);
    requireStorage(page.commonPrefixes.empty() && page.objects.size() <= limit, "invalid usage listing");
    for (const auto& entry: page.objects) {
      auto parsed = parseKey(entry.key);
      auto id = parsed ? std::get_if<Id>(&*parsed) : nullptr;
      requireStorage(id && entry.key.starts_with(prefix), "foreign usage key");
      co_await visit(std::move(*id));
    }
    token = std::move(page.nextToken);
  } while (!token.empty());
}

}  // namespace coworkerd::state
