#pragma once

#include "coworkerd.capnp.h"
#include <kj/debug.h>
#include "request-lease.h"
#include <cmath>
#include <memory>

namespace coworkerd {

class CallerLeaseServer final: public v1::rpc::CallerLease::Server {
public:
  explicit CallerLeaseServer(std::shared_ptr<coworkerd::RequestLease> lease): lease(std::move(lease)) {}
  kj::Promise<void> waitForDrain(WaitForDrainContext context) override {
    return lease->whenClosing().then([context = kj::mv(context), lease = lease]() mutable {
      context.getResults().setRemainingMs(lease->remainingMs());
      context.getResults().setAbandoned(lease->wasAbandoned());
    });
  }
  kj::Promise<void> waitForEnd(WaitForEndContext) override { return lease->whenClosed(); }
private:
  std::shared_ptr<coworkerd::RequestLease> lease;
};

inline std::shared_ptr<coworkerd::RequestLease> watchCallerLease(kj::Timer& timer, v1::rpc::CallerLease::Client caller) {
  auto lease = std::make_shared<coworkerd::RequestLease>(timer);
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
