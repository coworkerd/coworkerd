#pragma once

#include "request-lease.h"
#include <cstdint>

namespace coworkerd {

// Owned cumulative facts from one HTTP owner. A request scope is released on
// cancellation/disconnect or normal return after its response. Preserve that
// producer order even when both facts arrive in one coalesced update, including
// equal timer timestamps. This value contains no lease or cross-loop callback.
struct RequestLeaseEvents {
  bool responseEnded = false, requestReleased = false, releaseBeforeResponse = false;
  int64_t responseEndedAtNanos = 0, requestReleasedAtNanos = 0;

  bool responseEnd(int64_t observedAtNanos) {
    if (responseEnded) return false;
    responseEnded = true;
    responseEndedAtNanos = observedAtNanos;
    return true;
  }
  bool requestRelease(int64_t observedAtNanos) {
    if (requestReleased) return false;
    requestReleased = true;
    releaseBeforeResponse = !responseEnded;
    requestReleasedAtNanos = observedAtNanos;
    return true;
  }

  // Only the lease's owner calls this. The prior consumed snapshot suppresses
  // duplicates; original timestamps, never receipt time, set any new deadline.
  void apply(RequestLease& lease, const RequestLeaseEvents& prior) const {
    auto release = [&] {
      if (requestReleased && !prior.requestReleased)
        lease.abandonAt(kj::origin<kj::TimePoint>() + requestReleasedAtNanos * kj::NANOSECONDS);
    };
    if (releaseBeforeResponse) release();
    if (responseEnded && !prior.responseEnded)
      lease.beginDrainAt(kj::origin<kj::TimePoint>() + responseEndedAtNanos * kj::NANOSECONDS);
    if (!releaseBeforeResponse) release();
  }
};

}  // namespace coworkerd
