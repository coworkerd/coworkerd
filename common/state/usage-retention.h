#pragma once

#include "bucket-marker.h"
#include "object-store.h"

#include <algorithm>
#include <utility>

namespace coworkerd::state {

// §12. The startup report and the first retained UTC hour use the same
// window. The hour containing the cutoff is kept in full.
constexpr uint32_t effectiveUsageRetentionHours(uint32_t configured) {
  constexpr uint32_t maximum = 31 * 24;
  return configured && configured <= maximum ? configured : maximum;
}

// §12. There is no membership lookup. A complete empty listing is the
// only evidence for an empty bound. Keep one raw page and one S1 guard
// per scan. A late create can add an older marker after a sweep.
template <typename Objects>
class UsageRetention {
public:
  explicit UsageRetention(Objects& objects): objects(objects) {}

  kj::Promise<std::string> read(std::string node) {
    std::string latest;
    co_await scan(node, [&](UsageRetentionKey marker) -> kj::Promise<void> {
      if (marker.firstHour > latest) latest = std::move(marker.firstHour);
      return kj::READY_NOW;
    });
    co_return latest;
  }

  // The caller holds the node writer fence across this operation and
  // the sweep. excludeBefore must settle or fence outstanding writes,
  // including cancelled ones. Check ownership again after every wait.
  template <typename Fence>
  kj::Promise<std::string> prepare(std::string node, std::string configured, Fence& fence) {
    if (!configured.empty()) key(UsageRetentionKey{node, configured});
    auto recorded = co_await read(node);
    auto target = std::max(recorded, configured);
    requireStorage(fence.held(node), "lost usage writer");
    if (target.empty()) co_return target;
    co_await fence.excludeBefore(node, target);
    requireStorage(fence.held(node), "lost usage writer");
    if (recorded == target) co_return recorded;

    auto name = key(UsageRetentionKey{node, target});
    try {
      co_await objects.createOnce(std::move(name), formatOnlyBody(fence.bucket().format));
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
    }
    // Neither a successful reply nor a conflict establishes the bound.
    // A single complete listing must confirm this marker or a later one.
    auto confirmed = co_await read(node);
    requireStorage(fence.held(node) && confirmed >= target, "unconfirmed usage retention");
    if (confirmed > target) {
      co_await fence.excludeBefore(node, confirmed);
      requireStorage(fence.held(node), "lost usage writer");
    }
    co_return confirmed;
  }

  // A separate pass may retire obsolete markers. Only the preceding
  // complete scan authorizes deletion, never a partial pruning page.
  template <typename Fence>
  kj::Promise<void> prune(std::string node, Fence& fence) {
    auto latest = co_await read(node);
    if (latest.empty()) co_return;
    co_await scan(node, [&](UsageRetentionKey marker) -> kj::Promise<void> {
      if (marker.firstHour >= latest) co_return;
      requireStorage(fence.held(node), "lost usage writer");
      auto reply = co_await objects.remove(key(marker));
      if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return;
      requireStorage((reply.status == 200 || reply.status == 204) && reply.bytes.empty(),
          "cannot prune usage marker");
    });
  }

private:
  Objects& objects;

  template <typename Visit>
  kj::Promise<void> scan(const std::string& node, Visit visit) {
    auto prefix = usageRetentionPrefix(node);
    ListingProgress progress;
    std::string token;
    do {
      auto page = co_await objects.listPage(prefix, 1000, std::move(token));
      progress.advance(page.nextToken);
      requireStorage(page.commonPrefixes.empty() && page.objects.size() <= 1000, "invalid retention page");
      for (auto& entry: page.objects) {
        auto parsed = parseKey(entry.key);
        auto marker = parsed ? std::get_if<UsageRetentionKey>(&*parsed) : nullptr;
        requireStorage(marker && marker->nodeId == node, "invalid usage retention marker");
        co_await visit(std::move(*marker));
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  }
};

}  // namespace coworkerd::state
