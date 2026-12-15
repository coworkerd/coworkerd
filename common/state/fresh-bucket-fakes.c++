// Only the isolated test links these marker collaborators. Opaque strings
// make it possible to test the store adapter without a second JSON codec.
#include "fresh-bucket.h"

#include <map>

namespace coworkerd::state {
namespace {
std::map<std::string, Bucket> markers;
std::map<std::string, Feature> registry;
}  // namespace

std::string encodeBucket(const Bucket& bucket) {
  auto bytes = std::to_string(bucket.format) + "/" + bucket.clusterId;
  markers.emplace(bytes, bucket);
  return bytes;
}
std::optional<Bucket> decodeBucket(std::string_view bytes) {
  auto it = markers.find(std::string(bytes));
  if (it == markers.end()) return std::nullopt;
  return it->second;
}
std::string encodeFeature(const Feature& feature) {
  auto bytes = std::to_string(feature.format) + "/" + std::to_string(feature.kind) + "/" + feature.name;
  registry.emplace(bytes, feature);
  return bytes;
}
std::optional<Feature> decodeFeature(std::string_view bytes) {
  auto it = registry.find(std::string(bytes));
  if (it == registry.end()) return std::nullopt;
  return it->second;
}

kj::Promise<std::optional<BucketError>> initialize(MarkerStore& store, Bucket bucket) {
  if (!(co_await store.clusterEmpty())) co_return BucketError::NONEMPTY;
  if (!(co_await store.createOnce(bucket))) co_return BucketError::NONEMPTY;
  co_return std::nullopt;
}

kj::Promise<std::optional<BucketError>> checkBucket(MarkerStore& store, uint64_t supported,
    std::optional<Bucket> previous, Access access, MemberFeatures local) {
  auto marker = co_await store.read();
  if (!marker) co_return BucketError::MISSING;
  if (marker->format != supported) co_return BucketError::FORMAT;
  if (previous && (previous->format != marker->format || previous->clusterId != marker->clusterId))
    co_return BucketError::CHANGED;
  if (auto pinned = store.localClusterId(); pinned && *pinned != marker->clusterId)
    co_return BucketError::WRONG_CLUSTER;
  if (co_await store.exists(Marker::LEGACY_CLUSTER)) co_return BucketError::LEGACY_MARKER;
  if (co_await store.exists(Marker::LEGACY_ROOT)) co_return BucketError::LEGACY_MARKER;
  std::optional<BucketError> error;
  co_await store.visitFeatures([&](const Feature& feature) {
    if (error) return;
    if (feature.format != marker->format) error = BucketError::FORMAT;
    else if (!local.known.contains(feature.name) &&
        (access == Access::REWRITE || feature.kind == Feature::MUST_UNDERSTAND))
      error = BucketError::UNKNOWN_FEATURE;
  });
  if (error) co_return error;
  store.rememberClusterId(marker->clusterId);
  co_return std::nullopt;
}
}  // namespace coworkerd::state
