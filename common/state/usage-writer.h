#pragma once

#include "usage-records.h"
#include "usage-retention.h"

#include <kj/debug.h>

namespace coworkerd::state {

// The caller serializes each node/tenant/hour and holds the node fence
// through completion. Its outstanding-write set includes deletes, even on
// cancellation. A sweep excludes writers for the hours it seals.
template <typename Objects>
class UsageWriter {
public:
  explicit UsageWriter(Objects& objects): objects(objects) {}

  template <typename Fence>
  kj::Promise<bool> replace(UsageRowKey id, UsageCounts counts, Fence& fence) {
    auto body = encodeUsageRecord(id, counts);
    auto prefix = usageRevisionsPrefix(id.nodeId, id.tenantId, id.hour);
    ListingProgress progress;
    uint64_t latest = 0;
    std::string token;
    do {
      auto page = co_await objects.listPage(prefix, 1000, std::move(token));
      progress.advance(page.nextToken);
      requireStorage(page.objects.size() <= 1000 && page.commonPrefixes.empty(), "invalid usage row page");
      for (const auto& entry: page.objects) {
        auto parsed = parseKey(entry.key);
        auto row = parsed ? std::get_if<UsageRowKey>(&*parsed) : nullptr;
        requireStorage(row && entry.key.starts_with(prefix), "wrong usage row prefix");
        latest = std::max(latest, row->revision);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    if (latest > id.revision || latest < id.revision - 1) co_return false;
    if (!(co_await writable(id, fence))) co_return false;
    if (latest == id.revision) {
      if (!(co_await matches(id, counts))) co_return false;
    } else if (!(co_await publish(id, counts, std::move(body), fence))) {
      co_return false;
    }
    if (!fence.held(id.nodeId)) co_return false;
    // A lower row is harmless. A failed prune cannot undo publication.
    if (id.revision > 1) {
      --id.revision;
      try {
        auto reply = co_await objects.remove(key(id));
        if (reply.status != 200 && reply.status != 204 &&
            !(reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey"))
          KJ_LOG(WARNING, "could not prune prior usage row");
      } catch (const kj::Exception& error) {
        if (!isStorageFailure(error) && !isWriteOutcomeUnknown(error)) throw;
        KJ_LOG(WARNING, "could not prune prior usage row");
      }
    }
    co_return fence.held(id.nodeId);
  }

  // Only publish the durable acknowledged total supplied by the fence.
  // No read of the legacy object can establish this evidence.
  template <typename Fence>
  kj::Promise<bool> prove(UsageProofKey id, Fence& fence) {
    if (!(co_await writable(id, fence))) co_return false;
    auto total = fence.acknowledged(id);
    if (!total) co_return false;
    auto confirmed = co_await publish(id, *total, encodeUsageRecord(id, *total), fence);
    co_return confirmed && fence.held(id.nodeId);
  }

private:
  Objects& objects;

  template <typename Id, typename Fence>
  kj::Promise<bool> writable(const Id& id, Fence& fence) {
    UsageRetention retention(objects);
    auto bound = co_await retention.read(id.nodeId);
    co_return id.hour >= bound && fence.held(id.nodeId);
  }

  template <typename Id>
  kj::Promise<bool> matches(const Id& id, const UsageCounts& counts) {
    auto reply = co_await objects.get(key(id));
    if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return false;
    requireStorage(reply.status == 200, "cannot confirm usage record");
    auto found = decodeUsageRecord(id, reply.bytes);
    co_return found.requests == counts.requests && found.logLines == counts.logLines &&
        found.egressBytes == counts.egressBytes && found.cpuMs == counts.cpuMs && found.isolateMs == counts.isolateMs;
  }

  template <typename Id, typename Fence>
  kj::Promise<bool> publish(const Id& id, const UsageCounts& counts, std::string body, Fence& fence) {
    if (!fence.held(id.nodeId)) co_return false;
    try {
      if ((co_await objects.createOnce(key(id), std::move(body))).created) co_return true;
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
    }
    co_return co_await matches(id, counts);
  }
};

}  // namespace coworkerd::state
