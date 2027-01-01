#pragma once

#include "change-list.h"

#include <kj/debug.h>

#include <functional>
#include <utility>

namespace coworkerd::state {

// One per verified bucket. A catalog needs only read access. Writers
// supply their REWRITE and conditional-creation check at each dispatch.
// PagedChangeStore retains the guard across pages and discovery ticks.
template <typename Objects>
class BucketChanges final: public ChangeBucket {
public:
  explicit BucketChanges(Objects& objects, std::function<kj::Promise<void>()> checkWriter = {})
      : objects(objects), checkWriter(std::move(checkWriter)) {}

  uint64_t storeTime() const override { return date; }
  kj::Promise<bool> createOnce(std::string name, std::string bytes) override {
    requireEntry(name);
    KJ_REQUIRE(bool(checkWriter), "read-only change store");
    co_await checkWriter();
    auto reply = co_await objects.createOnce(std::move(name), std::move(bytes));
    date = reply.dateUnixMs;
    // A read-back of identical bytes can belong to a competing publisher.
    // Publish another invalidation in that case instead of sharing a receipt.
    co_return reply.created && !reply.readBack;
  }

  kj::Promise<std::optional<std::string>> read(std::string name) override {
    requireEntry(name);
    auto response = co_await objects.get(std::move(name));
    date = response.dateUnixMs;
    if (onDate) onDate(date);
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "cannot read change entry");
    co_return std::move(response.bytes);
  }

  // A discovery step can span several pages. A later Date must not
  // hide an expiry or a clock reversal on an earlier page.
  std::function<void(uint64_t)> onDate;

  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit,
      std::string token, std::string startAfter) override {
    KJ_REQUIRE(prefix == changesPrefix() || parseWriterPrefix(prefix).has_value(), "invalid change prefix");
    KJ_REQUIRE(startAfter.empty() || (token.empty() && startAfter.starts_with(prefix)), "invalid change range");
    auto page = co_await objects.listPage(prefix, limit, std::move(token), {}, startAfter);
    requireStorage(page.commonPrefixes.empty() && page.objects.size() <= limit, "invalid change listing");
    std::string_view previous = startAfter;
    for (const auto& object: page.objects) {
      requireStorage(object.key.starts_with(prefix) && object.key > previous, "unexpected change key");
      previous = object.key;
    }
    date = page.dateUnixMs;
    if (onDate) onDate(date);
    co_return page;
  }

  kj::Promise<void> remove(std::string name) override {
    requireEntry(name);
    KJ_REQUIRE(bool(checkWriter), "read-only change store");
    co_await checkWriter();
    auto reply = co_await objects.remove(std::move(name));
    if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return;
    requireStorage((reply.status == 200 || reply.status == 204) && reply.bytes.empty(), "change removal failed");
  }

private:
  Objects& objects;
  uint64_t date = 0;
  std::function<kj::Promise<void>()> checkWriter;

  static void requireEntry(const std::string& name) {
    auto parsed = parseKey(name);
    KJ_REQUIRE(parsed.has_value() && std::holds_alternative<ChangeKey>(*parsed), "invalid change key");
  }
};

}  // namespace coworkerd::state
