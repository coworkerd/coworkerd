#pragma once

#include "manifest-recovery.h"
#include "support.h"

#include <kj/timer.h>
#include <algorithm>
#include <functional>
#include <optional>

namespace coworkerd::catalog {

struct RecoveryOptions {
  std::filesystem::path directory;
  uint64_t maxBytes = 512ull << 20;
  uint64_t windowMs = state::CHANGE_RETENTION_MS / 2;
};

// The checkpoint is a cursor, never a copy of the log. An exact GET of
// the next absent key is the only ordinary end-of-round observation.
class ChangeRecovery final {
public:
  ChangeRecovery(state::GlobalChangeLog& log, const kj::MonotonicClock& clock, uint64_t window)
      : log(log), clock(clock), window(window), remaining(window), last(clock.now()), lease(leaseClockMs()) {}

  // Use CLOCK_BOOTTIME during startup. Once attached, the membership
  // lease also accounts for pauses detected by other store clients.
  void useLeaseClock(std::function<double()> read) {
    auto elapsed = leaseNow() - lease;
    leaseNow = std::move(read);
    lease = leaseNow() - elapsed;
  }

  void observe(uint64_t date) {
    dated = date != 0;
    // A baseline with any undated page cannot certify disk rows.
    if (!firstDate || !dated) firstDate = date;
    checkTime(date);
  }

  kj::Promise<state::Cursor> open(RecoveryOptions options, std::string clusterId) {
    if (options.maxBytes && !options.directory.empty()) {
      try {
        manifests = std::make_unique<ManifestRecovery>(options.directory, std::move(clusterId), options.maxBytes);
        auto old = co_await manifests->checkpoint();
        latest = old.dateUnixMs;
        if (latest && (old.cursor.empty() ||
            (old.cursor.size() == 1 && old.cursor.contains(state::GLOBAL_WRITER)))) {
          for (;;) {
            auto batch = co_await log.readBatch(old.cursor, 128);
            if (expired || !dated || batch.changes.recheckLoaded) break;
            if (!batch.changes.entries.empty()) {
              co_await manifests->replay(batch.changes, old.dateUnixMs);
              old.cursor = std::move(batch.changes.through);
            }
            if (batch.failure) kj::throwFatalException(kj::mv(*batch.failure));
            if (batch.caughtUp) {
              co_await completed(old.cursor);
              co_return std::move(old.cursor);
            }
          }
        }
      } catch (const kj::Exception& error) {
        // Never serve an unverified row. A fresh baseline remains possible.
        manifests.reset();
        KJ_LOG(WARNING, "skipping manifest recovery", error);
      }
    }
    auto heads = co_await baseline();
    if (manifests) {
      try {
        if (firstDate.value_or(0)) {
          co_await manifests->reset(heads, *firstDate);
          manifests->resume();
        } else {
          manifests.reset();
        }
      } catch (const kj::Exception& error) {
        manifests.reset();
        KJ_LOG(WARNING, "cannot reset manifest cache", error);
      }
    }
    expired = false;
    co_return std::move(heads);
  }

  kj::Promise<void> poll(state::ChangeReader& reader, uint32_t limit) {
    std::exception_ptr failure;
    checkTime();
    if (!expired) {
      try {
        co_await reader.consume(log, limit);
      } catch (...) {
        failure = std::current_exception();
      }
      checkTime();
    }
    if (expired) {
      // Invalidate once before waiting for the baseline. A failed LIST
      // must not cancel resident verification on every subsequent tick.
      auto invalidation = fenced ? kj::Promise<void>(kj::READY_NOW) : reader.reset(reader.applied());
      auto search = baseline().eagerlyEvaluate(nullptr);
      co_await invalidation;
      fenced = true;
      auto fresh = co_await search;
      // An edit during the search can postdate the first recheck.
      if (fresh != reader.applied()) co_await reader.reset(std::move(fresh));
      checkTime();
      KJ_REQUIRE(remaining > 0, "change baseline expired during invalidation");
      if (manifests) {
        if (!failure && firstDate.value_or(0)) co_await manifests->advance(reader.applied(), *firstDate);
        manifests->resume();
      }
      fenced = expired = false;
    } else if (!failure && reader.reach().complete && dated) {
      co_await completed(reader.applied());
    }
    if (failure) std::rethrow_exception(failure);
  }

  ManifestRecovery* disk() const { return manifests.get(); }

private:
  state::GlobalChangeLog& log;
  const kj::MonotonicClock& clock;
  const uint64_t window;
  double remaining;
  kj::TimePoint last;
  double lease;
  std::function<double()> leaseNow = leaseClockMs;
  uint64_t latest = 0;
  std::optional<uint64_t> firstDate;
  bool dated = false, expired = false, fenced = false;
  std::unique_ptr<ManifestRecovery> manifests;

  void expire() {
    if (!expired && manifests) manifests->suspend();
    expired = true;
  }

  // Until a real Date arrives, all clocks measure from the same anchor.
  // An undated NoSuchKey can exhaust the window, but cannot charge part
  // of an interval that the next Date will account for in full.
  void checkTime(uint64_t date = 0) {
    auto now = clock.now();
    auto current = leaseNow();
    double elapsed = std::max<double>((now - last) / kj::MILLISECONDS, current - lease);
    if (date && latest && date >= latest) elapsed = std::max<double>(elapsed, date - latest);
    if (now < last || !(current >= 0 && current >= lease) ||
        (date && date < latest) || elapsed >= remaining) {
      remaining = 0;
      expire();
    } else if (date) {
      remaining -= elapsed;
      latest = date;
      last = now;
      lease = current;
    }
  }

  // The last page may describe an empty range above a tail observed
  // much earlier. Keep the first Date on disk and the spent time in
  // memory. Retry an over-age search once, without reopening the cache.
  kj::Promise<state::Cursor> baseline() {
    for (unsigned attempt = 0; attempt < 2; ++attempt) {
      remaining = window;
      last = clock.now();
      lease = leaseNow();
      latest = 0;
      firstDate.reset();
      auto heads = co_await log.heads();
      checkTime();
      if (remaining > 0) co_return std::move(heads);
    }
    KJ_FAIL_REQUIRE("change baseline exceeded the recovery window");
  }

  kj::Promise<void> completed(const state::Cursor& cursor) {
    remaining = window;
    if (manifests) co_await manifests->advance(cursor, latest);
  }
};

}  // namespace coworkerd::catalog
