#pragma once

#include "owner-publication.h"

#include <kj/timer.h>

namespace coworkerd::data {

// One LOG event loop and one timer per open stream. Stopping wakes only
// the timer. In particular, it cannot cancel an uncertain PUT or let drain
// overtake a coverage receipt that is still going to disk.
class OwnerMaintenance final: private kj::TaskSet::ErrorHandler {
public:
  using Report = std::function<void(kj::Exception&&)>;

  OwnerMaintenance(OwnerPublication& source, Uploader& writer, UploadPolicy policy)
      : source(source), writer(writer), policy(policy) {}
  KJ_DISALLOW_COPY_AND_MOVE(OwnerMaintenance);

  OwnerMaintenance& start(kj::Timer& timer, Report report) {
    KJ_REQUIRE(!stopped && !clock && report && policy.intervalMs &&
        policy.intervalMs <= INT64_MAX / 1000000, "invalid owner maintenance start");
    this->report = std::move(report);
    cleaned = source.monotonicMs();
    auto wake = kj::newPromiseAndFulfiller<void>();
    cancel = kj::mv(wake.fulfiller);
    clock.emplace(run(timer).exclusiveJoin(kj::mv(wake.promise)).fork());
    return *this;
  }

  void stop() {
    if (std::exchange(stopped, true)) return;
    if (cancel) cancel->fulfill();
  }

  kj::Promise<void> join() {
    KJ_REQUIRE(stopped, "join before maintenance stop");
    if (clock) co_await clock->addBranch();
    if (explicitDone) co_await explicitDone->addBranch();
    co_await idle();
  }

  bool busy() const { return maintaining || uploading || explicitDone.has_value(); }
  bool settled() { return stopped && !explicitDone && jobs.isEmpty(); }
  bool active(const MultipartCandidate& candidate) const { return writer.active(candidate); }

  // Claim the next turn synchronously, then wait for both background
  // operations. No further timer work can jump ahead of this call.
  kj::Promise<void> exclusive(std::function<kj::Promise<void>()> publish) {
    KJ_REQUIRE(!stopped && !explicitDone, "overlapping or stopped owner publication");
    auto done = kj::newPromiseAndFulfiller<void>();
    explicitDone.emplace(kj::mv(done.promise).fork());
    KJ_DEFER(explicitDone.reset(); done.fulfiller->fulfill());
    co_await idle();
    KJ_REQUIRE(!stopped, "stopped while waiting to publish");
    co_await publish();
  }

private:
  OwnerPublication& source;
  Uploader& writer;
  UploadPolicy policy;
  Report report;
  uint64_t cleaned = 0;
  bool stopped = false, maintaining = false, uploading = false;
  kj::Own<kj::PromiseFulfiller<void>> cancel;
  std::optional<kj::ForkedPromise<void>> clock, explicitDone, waiting;
  kj::TaskSet jobs{*this};

  void taskFailed(kj::Exception&& error) override { report(kj::mv(error)); }

  kj::Promise<void> idle() {
    if (jobs.isEmpty()) return kj::READY_NOW;
    if (!waiting) waiting.emplace(jobs.onEmpty().fork());
    return waiting->addBranch();
  }

  kj::Promise<void> run(kj::Timer& timer) {
    auto interval = int64_t(policy.intervalMs) * kj::MILLISECONDS;
    while (!stopped) {
      co_await timer.afterDelay(interval);
      if (stopped || explicitDone || uploading) continue;
      if (jobs.isEmpty()) waiting.reset();
      // While a snapshot, listing or expiry is waiting on I/O the
      // uploader still allows one small PUT. Never queue missed ticks.
      jobs.add(pass(maintaining));
    }
  }

  kj::Promise<void> pass(bool smallOnly) {
    auto& busy = smallOnly ? uploading : maintaining;
    busy = true;
    KJ_DEFER(busy = false);
    auto started = source.monotonicMs();
    co_await source.saveCoverage();
    if (stopped) co_return;
    if (!co_await source.ensureReady() || stopped) co_return;
    auto state = source.publication();
    bool cleanup = !smallOnly &&
        started - std::min(started, cleaned) >= std::max(policy.intervalMs, policy.idleMs);
    // Charge the attempt even if a listing fails. Ordinary upload ticks
    // must not become full cleanup retries until the next idle interval.
    if (cleanup) cleaned = started;
    if (!cleanup && !writer.due(state.databaseBytes, state.released, state.lastWriteMs)) {
      if (!smallOnly) co_await source.reconcileAlarms();
      co_return;
    }
    KJ_REQUIRE(co_await source.current(), "superseded owner before maintenance");
    if (stopped || !source.ready()) co_return;
    state = source.publication();
    auto trigger = cleanup ? Uploader::Trigger::CLEANUP : Uploader::Trigger::INTERVAL;
    if (smallOnly) {
      co_await writer.uploadDue(state.released, trigger);
    } else {
      co_await writer.tick(state.databaseBytes, state.released, state.lastWriteMs, trigger);
    }
    co_await source.saveCoverage();
    if (!smallOnly && !stopped) co_await source.reconcileAlarms();
    if (!cleanup || stopped || !source.ready()) co_return;

    // Revisit aged replacements and late partner objects even on an
    // idle stream. A monotonic deadline starts a pass. Only the store
    // timestamps in a fresh listing can establish retention or expiry.
    if (source.cleanupEnabled()) co_await writer.expire();
  }
};

}  // namespace coworkerd::data
