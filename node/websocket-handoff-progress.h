#pragma once

#include <kj/async.h>
#include <optional>

namespace coworkerd {

// A relay has one handoff attempt. Its losing exclusiveJoin branch may cancel
// a wait; the next boundary check replaces that canceled subscription.
class WebSocketHandoffProgress {
public:
  ~WebSocketHandoffProgress() noexcept(false) { notify(); }
  kj::Promise<void> wait() {
    pending.emplace(kj::newPromiseAndFulfiller<void>());
    return kj::mv(pending->promise);
  }
  void notify() {
    if (!pending) return;
    auto current = std::move(*pending);
    pending.reset();
    if (current.fulfiller->isWaiting()) current.fulfiller->fulfill();
  }
private:
  std::optional<kj::PromiseFulfillerPair<void>> pending;
};

}  // namespace coworkerd
