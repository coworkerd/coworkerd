#include "fresh-bucket.h"

namespace coworkerd::state::integration {
namespace {
constexpr size_t ID_BYTES = 16;

bool validId(const std::string& id) {
  return id.size() == 2 * ID_BYTES && id.find_first_not_of("0123456789abcdef") == std::string::npos;
}
}  // namespace

kj::Promise<std::optional<BucketError>> check(MarkerStore& store, Access access, MemberFeatures local) {
  if (!validId(local.clusterId)) co_return BucketError::WRONG_CLUSTER;
  Bucket expected{FORMAT, local.clusterId};
  co_return co_await checkBucket(store, FORMAT, std::move(expected), access, std::move(local));
}

kj::Promise<std::optional<BucketError>> setup(MarkerStore& store, MemberFeatures local) {
  if (!validId(local.clusterId)) co_return BucketError::WRONG_CLUSTER;
  if (auto pinned = store.localClusterId(); pinned && *pinned != local.clusterId)
    co_return BucketError::WRONG_CLUSTER;
  if (auto error = co_await initialize(store, Bucket{FORMAT, local.clusterId})) co_return error;
  // A create alone says nothing about a late legacy marker or feature.
  co_return co_await check(store, Access::REWRITE, std::move(local));
}

// Compile the same adapter for the tool as for the test store.
template class SetupStore<ObjectStore>;

}  // namespace coworkerd::state::integration
