#pragma once

#include <kj/async.h>
#include <kj/debug.h>
#include <cstdint>
#include <optional>

namespace coworkerd {

struct WebSocketHandoffWatermark {
  uint64_t toWorker = 0, toClient = 0;
  bool operator==(const WebSocketHandoffWatermark&) const = default;
};

inline bool matchingWebSocketHandoff(const std::optional<WebSocketHandoffWatermark>& first,
    const std::optional<WebSocketHandoffWatermark>& second) {
  return first && second && *first == *second;
}

// A relay has one handoff attempt. Its losing exclusiveJoin branch may cancel
// a wait; the next boundary check replaces that canceled subscription.
class WebSocketHandoffProgress {
public:
  ~WebSocketHandoffProgress() noexcept(false) { notify(); }
  void beganWrite() { ++writes; }
  void finishedWrite() {
    KJ_ASSERT(writes > 0);
    --writes;
    notify();
  }
  bool writePending() const { return writes != 0; }
  std::optional<WebSocketHandoffWatermark> atBoundary(WebSocketHandoffWatermark watermark) const {
    if (fenced || writePending()) return {};
    return watermark;
  }
  void fence() {
    fenced = true;
    notify();
  }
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
  uint64_t writes = 0;
  bool fenced = false;
  std::optional<kj::PromiseFulfillerPair<void>> pending;
};

}  // namespace coworkerd
