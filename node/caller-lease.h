#pragma once

#include "coworkerd.capnp.h"
#include <kj/debug.h>
#include "request-lease.h"
#include <cmath>
#include <algorithm>
#include <memory>

namespace coworkerd {

// Scalar snapshot taken on CONTROL before its node-local open handoff. Apply
// it before registering any cancellation wait on the receiving loop: a call
// started during abandonment is allowed to use the remaining tree drain.
struct CallerLeaseSnapshot {
  bool closing = false, abandoned = false;
  int64_t deadlineNanos = 0;
};

inline CallerLeaseSnapshot snapshotCallerLease(kj::Timer& timer, const RequestLease& lease) {
  if (!lease.isClosing()) return {};
  return {true, lease.wasAbandoned(), (timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS +
      static_cast<int64_t>(std::clamp(lease.remainingMs(), 0.0, 30000.0) * 1000000)};
}

class CallerLeaseServer final: public v1::rpc::CallerLease::Server {
public:
  explicit CallerLeaseServer(std::shared_ptr<coworkerd::RequestLease> lease): lease(std::move(lease)) {}
  kj::Promise<void> waitForDrain(WaitForDrainContext context) override {
    return lease->whenClosing().then([context = kj::mv(context), lease = lease]() mutable {
      context.getResults().setRemainingMs(std::clamp(lease->remainingMs(), 0.0, 30000.0));
      context.getResults().setAbandoned(lease->wasAbandoned());
    });
  }
  kj::Promise<void> waitForEnd(WaitForEndContext) override { return lease->whenClosed(); }
private:
  std::shared_ptr<coworkerd::RequestLease> lease;
};

inline std::shared_ptr<coworkerd::RequestLease> watchCallerLease(kj::Timer& timer, v1::rpc::CallerLease::Client caller,
    CallerLeaseSnapshot initial = {}) {
  auto lease = std::make_shared<coworkerd::RequestLease>(timer);
  KJ_REQUIRE(initial.closing || (!initial.abandoned && initial.deadlineNanos == 0), "invalid initial caller lease");
  if (initial.closing) {
    KJ_REQUIRE(initial.deadlineNanos >= 0, "invalid initial caller deadline");
    // Each loop caches timer.now(); the receiving loop may still be behind
    // CONTROL's current turn. Preserve the captured absolute stop time using
    // the same producer-time API as native completion reports.
    const auto stopAt = kj::origin<kj::TimePoint>() + initial.deadlineNanos * kj::NANOSECONDS;
    if (initial.abandoned) lease->abandonAt(stopAt - REQUEST_DRAIN_LIMIT, REQUEST_DRAIN_LIMIT);
    else lease->beginDrainAt(stopAt - REQUEST_DRAIN_LIMIT, REQUEST_DRAIN_LIMIT);
  }
  std::weak_ptr<coworkerd::RequestLease> weak = lease;
  auto drain = caller.waitForDrainRequest().send().then([weak](auto result) {
    if (auto current = weak.lock()) {
      const auto remaining = result.getRemainingMs();
      KJ_REQUIRE(std::isfinite(remaining) && remaining >= 0 && remaining <= 30000, "invalid caller drain time");
      const auto duration = static_cast<int64_t>(remaining * 1000000) * kj::NANOSECONDS;
      if (result.getAbandoned()) current->abandon(duration);
      else current->beginDrain(duration);
    }
  });
  auto ended = caller.waitForEndRequest().send().ignoreResult().then([weak]() {
    if (auto current = weak.lock()) current->close();
  });
  lease->watchCaller(kj::joinPromisesFailFast(kj::arr(kj::mv(drain), kj::mv(ended))).catch_([weak](kj::Exception&&) {
    if (auto current = weak.lock()) current->close();
  }));
  return lease;
}

}  // namespace coworkerd
