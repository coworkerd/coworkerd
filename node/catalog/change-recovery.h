#pragma once

#include "manifest-recovery.h"
#include "state/bucket-marker.h"
#include "state/fresh-bucket.h"

#include <kj/timer.h>
#include <algorithm>
#include <exception>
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

  void observe(uint64_t date) {
    if (date < latest) reversed = true;
    latest = date;
  }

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
    coveredAt = last = now;
    coveredFrom = latest = response.dateUnixMs;
    bool persist = protectedWrites && !options.directory.empty() && options.maxBytes;
    ManifestRecovery::Floors pending;
    if (persist) {
      try {
        ListingProgress progress;
        std::string token;
        do {
          auto page = co_await state::pendingPage(objects, std::move(token));
          observe(page.dateUnixMs);
          progress.advance(page.nextToken);
          for (const auto& item: page.objects)
            ManifestRecovery::collect(pending, state::checkedPendingChange(item.key));
          if (pending.size() > 65536) { coveredFrom = 0; break; }
          token = std::move(page.nextToken);
        } while (!token.empty());
      } catch (const kj::Exception& error) {
        if (!isStorageFailure(error)) throw;
        // The extra listing is needed only for reusing disk rows. Current
        // heads and a fresh load of default still allow a cold start.
        persist = false;
        KJ_LOG(WARNING, "skipping manifest recovery", error);
      }
    }

    auto heads = co_await state::startAtHeads(changes);
    if (persist && coveredFrom && !reversed) {
      try {
        auto disk = std::make_unique<ManifestRecovery>(std::move(options.directory), std::move(clusterId), options.maxBytes);
        auto end = co_await objects.get(name);
        requireStorage(end.status == 200 && state::decodeFeature(end.bytes) == feature,
            "change recovery capability changed");
        observe(end.dateUnixMs);
        if (!reversed && ManifestRecovery::covered(coveredFrom, end.dateUnixMs)) {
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
    // A failed walk must not leave a previous sample available for a
    // later continuation to checkpoint.
    checkpoint = false;
    std::exception_ptr failure;
    ListingProgress progress;
    std::string token;
    std::set<std::string> seen;
    do {
      bool first = token.empty();
      auto page = co_await state::pendingPage(objects, std::move(token));
      observe(page.dateUnixMs);
      if (first) co_await checkWindow(now, true, deliver);
      progress.advance(page.nextToken);
      state::Changes recovered;
      for (auto& item: page.objects) {
        if (!confirmed.contains(item.key)) {
          try {
            auto change = state::checkedPendingChange(item.key);
            auto fact = item.key.substr(state::pendingPrefix().size());
            if (!(co_await state::confirmedChange(objects, fact))) continue;
            recovered.entries.push_back(std::move(change));
          } catch (const kj::Exception& error) {
            // Keep the unread fact eligible for retry while delivering
            // independent facts on this page and the following pages.
            if (!isStorageFailure(error)) throw;
            if (!failure) failure = std::current_exception();
            continue;
          }
        }
        // This is only duplicate suppression. Overflow can recheck a
        // named tenant, never discard an outstanding change.
        if (seen.size() < 65536) seen.insert(std::move(item.key));
      }
      if (!recovered.entries.empty()) co_await deliver(std::move(recovered));
      token = std::move(page.nextToken);
    } while (!token.empty());
    confirmed = std::move(seen);
    if (failure) std::rethrow_exception(failure);
    checkpoint = true;
    last = now;
  }

  // Check every discovery step, even a count-triggered walk between
  // inspections or a poll with a failed pending LIST. The store clock
  // can advance while this machine is suspended. Reuse the LIST Date.
  template <typename Deliver>
  kj::Promise<void> afterDiscovery(uint64_t now, Deliver deliver) {
    co_await checkWindow(now, false, deliver);
  }

  kj::Promise<void> completed(const state::Cursor& cursor) {
    if (!std::exchange(checkpoint, false) || !coveredFrom) co_return;
    remaining = state::RECOVERY_WINDOW_MS;
    if (manifests) co_await manifests->advance(cursor, coveredFrom);
  }

private:
  template <typename Deliver>
  kj::Promise<void> checkWindow(uint64_t now, bool firstPage, Deliver& deliver) {
    // Charge the larger clock delta before and during inspection. The
    // first page establishes the new timing boundary even if a later
    // fact fails. Only a complete walk can replenish the time budget.
    auto elapsed = std::max(now - coveredAt, latest - coveredFrom);
    if (!reversed && now >= coveredAt && latest >= coveredFrom && elapsed < remaining) {
      if (firstPage) {
        remaining -= elapsed;
        coveredAt = now;
        coveredFrom = latest;
      }
      co_return;
    }

    // The gap clears disk rows and fences old in-flight reads. Remember
    // that local boundary even if a fact is still unreadable. Repeating
    // the same gap every tick would keep cancelling healthy refreshes.
    // The disk checkpoint stays empty until a later complete inspection.
    checkpoint = false;
    state::Changes gap;
    gap.recheckLoaded = true;
    co_await deliver(std::move(gap));
    coveredAt = now;
    coveredFrom = latest;
    reversed = false;
    remaining = state::RECOVERY_WINDOW_MS;
  }

  Objects& objects;
  std::unique_ptr<ManifestRecovery> manifests;
  bool protectedWrites = false;
  bool reversed = false, checkpoint = false;
  uint64_t last = 0, latest = 0, coveredFrom = 0, coveredAt = 0;
  uint64_t remaining = state::RECOVERY_WINDOW_MS;
  std::set<std::string> confirmed;
};

}  // namespace coworkerd::catalog
