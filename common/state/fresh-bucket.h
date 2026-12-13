#pragma once

#include "bucket-marker.h"
#include "object-store.h"

#include <kj/debug.h>

#include <functional>
#include <utility>

namespace coworkerd {
class ListingProgress;
}

namespace coworkerd::state::integration {

// Only for disposable integration buckets. Discard them before replacing
// this value in setup and both readers together. Never upgrade one in place.
inline constexpr uint64_t FORMAT = 0x70000001;

// Draw newBucket(FORMAT) once per empty bucket. Keep the id outside the
// store and pass it in MemberFeatures::clusterId to setup and every check.
// After a lost setup reply, use check with REWRITE and that same id. Never
// retry by adopting the id found in a bucket or by setting it up again.
kj::Promise<std::optional<BucketError>> setup(MarkerStore&, MemberFeatures);
kj::Promise<std::optional<BucketError>> check(MarkerStore&, Access, MemberFeatures);

// Isolate this bucket and drain prior writes before setup starts. Allow
// only competing initializers until every outstanding PUT is settled,
// including after cancellation or a lost answer. If that cannot be proved,
// keep the bucket isolated and discard it. The owner lives outside all
// setup calls. No LIST plus conditional PUT can lock a whole prefix.
template <typename Objects>
class SetupExclusion {
public:
  virtual ~SetupExclusion() = default;
  virtual bool heldFor(const Objects&) const = 0;
};

// For the setup tool, with ObjectStore or an in-memory store. It can write
// exactly one kind of object and has no node data directory. Nodes supply
// their own MarkerStore with a durable local binding to check().
template <typename Objects, typename Progress = ListingProgress>
class SetupStore final: public MarkerStore {
public:
  // A reader has no authority to initialize a bucket.
  explicit SetupStore(Objects& objects): objects(objects) {}
  SetupStore(Objects& objects, SetupExclusion<Objects>& exclusion)
      : objects(objects), exclusion(&exclusion) {}

  kj::Promise<bool> clusterEmpty() override {
    requireExclusion();
    co_return !(co_await objects.hasAny(clusterPrefix()));
  }
  kj::Promise<bool> createOnce(Bucket bucket) override {
    // Recheck at dispatch in case another entry appeared while suspended.
    // Only external isolation protects the interval through completion.
    if (!(co_await clusterEmpty())) co_return false;
    requireExclusion();
    // Preserve the transport's write-outcome detail for the marker reader.
    auto result = co_await objects.createOnce(key(Marker::BUCKET), encodeBucket(bucket));
    co_return result.created;
  }
  kj::Promise<std::optional<Bucket>> read() override {
    auto response = co_await objects.get(key(Marker::BUCKET));
    if (response.status == 404) co_return std::nullopt;
    requireStorage(response.status == 200, "cannot read bucket marker");
    auto marker = decodeBucket(response.bytes);
    KJ_REQUIRE(marker.has_value(), "invalid bucket marker");
    co_return marker;
  }
  kj::Promise<bool> exists(Marker legacy) override {
    return objects.exists(key(legacy));
  }
  kj::Promise<void> visitFeatures(std::function<void(const Feature&)> visit) override {
    Progress progress;
    std::string token;
    do {
      auto page = co_await objects.listPage(featuresPrefix(), 1000, std::move(token));
      progress.advance(page.nextToken);
      for (const auto& entry: page.objects) {
        auto parsed = parseKey(entry.key);
        KJ_REQUIRE(parsed.has_value() && std::holds_alternative<FeatureKey>(*parsed), "invalid feature key");
        auto response = co_await objects.get(entry.key);
        requireStorage(response.status == 200, "cannot read registered feature");
        auto feature = decodeFeature(response.bytes);
        KJ_REQUIRE(feature.has_value() && feature->name == std::get<FeatureKey>(*parsed).name, "invalid feature record");
        visit(*feature);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  }
  kj::Promise<std::optional<BucketError>> registerOnce(
      Bucket, Feature, std::vector<MemberFeatures>) override {
    return KJ_EXCEPTION(FAILED, "bucket setup cannot register features");
  }
  std::optional<std::string> localClusterId() override { return pinned; }
  void rememberClusterId(std::string id) override {
    KJ_REQUIRE(!pinned || *pinned == id, "setup changed clusters");
    pinned = std::move(id);
  }

private:
  Objects& objects;
  const SetupExclusion<Objects>* exclusion = nullptr;
  std::optional<std::string> pinned;

  void requireExclusion() const {
    requireStorage(exclusion && exclusion->heldFor(objects), "bucket setup requires exclusive access");
  }
};

}  // namespace coworkerd::state::integration
