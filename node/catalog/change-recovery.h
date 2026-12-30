#pragma once

#include "manifest-recovery.h"
#include "state/bucket-marker.h"
#include "state/fresh-bucket.h"

#include <kj/timer.h>
#include <set>

namespace coworkerd::catalog {

struct RecoveryOptions {
  std::filesystem::path directory;
  uint64_t maxBytes = 512ull << 20;
  kj::Timer* timer = nullptr;
  uint32_t timeoutMs = 2000;
};

// Counts wake a reader quickly, but a writer can start, write and disappear
// between two membership listings. Independently walk the durable outbox
// and the ordinary streams. Nobody lists the tenant directory.
template <typename Objects>
class ChangeRecovery final {
public:
  static constexpr uint64_t INTERVAL_MS = 15000;
  explicit ChangeRecovery(Objects& objects): objects(objects) {}

  kj::Promise<state::Cursor> open(state::ChangeStore& changes, RecoveryOptions options,
      std::string clusterId, uint64_t now) {
    state::Feature feature{state::RECOVERY_FEATURE, state::Feature::MAY_IGNORE, state::integration::FORMAT};
    auto name = state::key(state::FeatureKey{feature.name});
    auto response = co_await objects.get(name);
    if (response.status == 200) {
      requireStorage(state::decodeFeature(response.bytes) == feature, "incompatible change recovery feature");
      protectedWrites = true;
    } else {
      requireStorage(response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey",
          "change recovery capability unavailable");
    }
    last = now;
    coveredFrom = response.dateUnixMs;
    bool persist = protectedWrites && !options.directory.empty() && options.maxBytes;
    ManifestRecovery::Floors pending;
    if (persist) {
      ListingProgress progress;
      std::string token;
      do {
        auto page = co_await state::pendingPage(objects, std::move(token));
        progress.advance(page.nextToken);
        for (const auto& item: page.objects)
          ManifestRecovery::collect(pending, *state::pendingChange(item.key));
        if (pending.size() > 65536) { coveredFrom = 0; break; }
        token = std::move(page.nextToken);
      } while (!token.empty());
    }

    auto heads = co_await state::startAtHeads(changes);
    if (persist && coveredFrom) {
      try {
        auto disk = std::make_unique<ManifestRecovery>(std::move(options.directory), std::move(clusterId), options.maxBytes);
        auto end = co_await objects.get(name);
        requireStorage(end.status == 200 && state::decodeFeature(end.bytes) == feature,
            "change recovery capability changed");
        if (ManifestRecovery::covered(coveredFrom, end.dateUnixMs)) {
          auto replay = disk->resume(changes, heads, std::move(pending), coveredFrom, end.dateUnixMs);
          if (options.timer) {
            replay = options.timer->timeoutAfter(options.timeoutMs * kj::MILLISECONDS, kj::mv(replay));
          }
          co_await replay;
          manifests = std::move(disk);
        }
      } catch (const kj::Exception& error) {
        // No resumed rows are visible. Normal cold reads start at heads.
        KJ_LOG(WARNING, "skipping manifest recovery", error);
      }
    }
    co_return std::move(heads);
  }

  bool due(uint64_t now) const { return now - last >= INTERVAL_MS; }
  bool reliable() const { return protectedWrites; }
  ManifestRecovery* disk() const { return manifests.get(); }

  // Run before starting a fresh discovery. A fact may be committed long
  // after its intent. Check it by name on every pass until confirmed. A
  // repair carries no writer position and grants no acknowledgement.
  template <typename Deliver>
  kj::Promise<void> inspect(uint64_t now, Deliver deliver) {
    ListingProgress progress;
    std::string token;
    uint64_t start = 0;
    std::set<std::string> seen;
    do {
      bool first = token.empty();
      auto page = co_await state::pendingPage(objects, std::move(token));
      progress.advance(page.nextToken);
      if (first) {
        start = page.dateUnixMs;
        if (!ManifestRecovery::covered(coveredFrom, start)) {
          state::Changes gap;
          gap.recheckLoaded = true;
          co_await deliver(std::move(gap));
        }
      }
      state::Changes recovered;
      for (auto& item: page.objects) {
        if (!confirmed.contains(item.key)) {
          auto fact = item.key.substr(state::pendingPrefix().size());
          if (!(co_await state::confirmedChange(objects, fact))) continue;
          recovered.entries.push_back(*state::pendingChange(item.key));
        }
        // This is only duplicate suppression. Overflow can recheck a
        // named tenant, never discard an outstanding change.
        if (seen.size() < 65536) seen.insert(std::move(item.key));
      }
      if (!recovered.entries.empty()) co_await deliver(std::move(recovered));
      token = std::move(page.nextToken);
    } while (!token.empty());
    confirmed = std::move(seen);
    started = start;
    last = now;
  }

  kj::Promise<void> completed(const state::Cursor& cursor) {
    if (!started) co_return;
    coveredFrom = std::exchange(started, 0);
    if (manifests) co_await manifests->advance(cursor, coveredFrom);
  }

private:
  Objects& objects;
  std::unique_ptr<ManifestRecovery> manifests;
  bool protectedWrites = false;
  uint64_t last = 0, coveredFrom = 0, started = 0;
  std::set<std::string> confirmed;
};

}  // namespace coworkerd::catalog
