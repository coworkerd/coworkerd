#pragma once

#include "manifest-recovery.h"

#include <kj/timer.h>
#include <algorithm>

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
      : log(log), clock(clock), window(window), remaining(window), last(clock.now()) {}

  void observe(uint64_t date) {
    // Keep every boundary, including failures and a clock reversal in a
    // later response. Sleeping machines can advance only the store clock.
    const auto now = clock.now();
    if (now < last || (latest && date < latest)) expired = true;
    uint64_t elapsed = std::max<uint64_t>((now - last) / kj::MILLISECONDS,
        latest && date >= latest ? date - latest : 0);
    if (elapsed >= remaining) expired = true;
    remaining -= std::min(remaining, elapsed);
    latest = date;
    last = now;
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
            if (expired || !latest || batch.changes.recheckLoaded) break;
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
    auto heads = co_await log.heads();
    if (manifests) {
      try {
        if (latest) co_await manifests->reset(heads, latest);
        else manifests.reset();
      } catch (const kj::Exception& error) {
        manifests.reset();
        KJ_LOG(WARNING, "cannot reset manifest cache", error);
      }
    }
    remaining = window;
    expired = false;
    co_return std::move(heads);
  }

  kj::Promise<void> poll(state::ChangeReader& reader, uint32_t limit) {
    std::exception_ptr failure;
    try {
      co_await reader.consume(log, limit);
    } catch (...) {
      failure = std::current_exception();
    }
    if (clock.now() - last >= remaining * kj::MILLISECONDS) expired = true;
    if (expired) {
      // A 404 outside the window may be a pruned prefix. Drop mutable
      // state and re-establish the tail before certifying another round.
      std::optional<state::Cursor> fresh;
      try {
        fresh = co_await log.heads();
      } catch (...) {
        failure = std::current_exception();
      }
      // A failed baseline search must still fence unverified rows.
      // Keep the old position and retry the baseline at the next poll.
      if (fresh) {
        co_await reader.reset(std::move(*fresh));
        expired = false;
        remaining = window;
      } else {
        co_await reader.reset(reader.applied());
      }
    }
    if (failure) std::rethrow_exception(failure);
    if (reader.reach().complete) co_await completed(reader.applied());
  }

  ManifestRecovery* disk() const { return manifests.get(); }

private:
  state::GlobalChangeLog& log;
  const kj::MonotonicClock& clock;
  const uint64_t window;
  uint64_t remaining, latest = 0;
  kj::TimePoint last;
  bool expired = false;
  std::unique_ptr<ManifestRecovery> manifests;

  kj::Promise<void> completed(const state::Cursor& cursor) {
    remaining = window;
    if (manifests) co_await manifests->advance(cursor, latest);
  }
};

}  // namespace coworkerd::catalog
