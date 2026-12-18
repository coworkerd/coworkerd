#pragma once

#include "current-hint.h"
#include "hostname-claims.h"

#include <utility>

namespace coworkerd::state {

// Only the immutable fact. The caller verifies the named tenant against
// its current manifest. largestClaim owns the guard across the whole scan.
template <typename Objects>
class BucketClaimDirectory final: public ClaimDirectory {
public:
  explicit BucketClaimDirectory(Objects& objects): objects(objects) {}

  kj::Promise<std::optional<uint64_t>> hint(std::string host) override {
    HostnameKey name{std::move(host), {}};
    auto bytes = co_await get(std::move(name));
    if (!bytes) co_return std::nullopt;
    co_return decodeCurrentHint(CurrentHint::HOSTNAME, *bytes);
  }

  kj::Promise<ObjectListingPage> listPage(std::string prefix, std::string startAfter,
      std::string token) override {
    auto page = co_await objects.listPage(prefix, 1000, std::move(token), {}, startAfter);
    requireStorage(page.commonPrefixes.empty() && page.objects.size() <= 1000, "invalid hostname listing");
    std::string_view previous = startAfter;
    for (const auto& item: page.objects) {
      requireStorage(item.key.starts_with(prefix) && item.key > previous, "unexpected hostname key");
      previous = item.key;
    }
    co_return page;
  }

  kj::Promise<std::optional<Claim>> readClaim(std::string host, uint64_t sequence) override {
    HostnameKey name{std::move(host), sequence};
    auto bytes = co_await get(name);
    if (!bytes) co_return std::nullopt;
    auto claim = decodeClaim(name, *bytes);
    requireStorage(claim.has_value(), "invalid hostname claim");
    co_return claim;
  }

private:
  Objects& objects;
  kj::Promise<std::optional<std::string>> get(HostnameKey name) {
    auto response = co_await objects.get(key(name));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "cannot read hostname record");
    co_return std::move(response.bytes);
  }
};

}  // namespace coworkerd::state
