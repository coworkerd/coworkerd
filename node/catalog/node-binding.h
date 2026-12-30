#pragma once

#include "state/node-bucket.h"
#include "state/change-recovery.h"
#include "support.h"

#include <kj/timer.h>

namespace coworkerd::catalog {

template <typename Objects> class LiveCatalog;

// The control loop owns this binding from before membership and usage
// startup until after both have stopped. They use the same cluster id as
// the catalog, even if the store changes while admission is suspended.
template <typename Objects>
class NodeBinding final {
public:
  NodeBinding(Objects& objects, std::string node, std::filesystem::path directory)
      : objects(objects), markers(objects), directory(std::move(directory)),
        local{std::move(node), {}, {state::RECOVERY_FEATURE}, state::MemberFeatures::NODE} {
    KJ_REQUIRE(nodeIdName(local.memberId), "invalid node id");
  }
  KJ_DISALLOW_COPY_AND_MOVE(NodeBinding);

  // Read the candidate once. Keep it across transient failures and
  // cancellation. NodeBucket independently verifies the marker and the
  // full feature listing before flushing cluster-id to the directory.
  kj::Promise<void> bind(kj::Timer& timer, uint32_t retryMs, uint32_t timeoutMs) {
    KJ_REQUIRE(retryMs && timeoutMs && !binding, "invalid or concurrent node binding");
    binding = true;
    KJ_DEFER(binding = false);
    co_await timer.timeoutAfter(timeoutMs * kj::MILLISECONDS, connect(timer, retryMs));
  }

  const state::Bucket& checked() const {
    KJ_REQUIRE(bucket.has_value(), "unbound node");
    return bucket->checked();
  }
  const state::MemberFeatures& member() const {
    checked();
    return local;
  }

private:
  friend class LiveCatalog<Objects>;
  Objects& objects;
  state::integration::SetupStore<Objects> markers;
  const std::filesystem::path directory;
  state::MemberFeatures local;
  std::optional<state::integration::NodeBucket> bucket;
  bool binding = false;

  kj::Promise<void> connect(kj::Timer& timer, uint32_t retryMs) {
    for (;;) {
      try {
        if (!bucket) {
          auto candidate = co_await markers.read();
          KJ_REQUIRE(candidate.has_value(), "missing bucket marker");
          local.clusterId = candidate->clusterId;
          bucket.emplace(markers, *candidate, local, directory);
        }
        co_await bucket->checkMarker();
        co_return;
      } catch (const kj::Exception& e) {
        if (!isStorageFailure(e)) throw;
      }
      co_await timer.afterDelay(retryMs * kj::MILLISECONDS);
    }
  }
};

}  // namespace coworkerd::catalog
