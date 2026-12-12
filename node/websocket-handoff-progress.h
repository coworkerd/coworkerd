#pragma once

#include <kj/async.h>
#include <kj/debug.h>
#include <kj/time.h>
#include <cstdint>
#include <optional>
#include <string_view>

namespace coworkerd {

inline constexpr auto WEBSOCKET_HANDOFF_OFFER_LIFETIME = 2 * kj::SECONDS;
inline constexpr const char* MANAGED_WEBSOCKET_HEADER = "x-coworkerd-managed-socket";
inline constexpr std::string_view WEBSOCKET_HANDOFF_PREFIX = "handoff:";
inline constexpr size_t WEBSOCKET_HANDOFF_NONCE_SIZE = 32;

inline bool validWebSocketHandoffNonce(std::string_view nonce) {
  return nonce.size() == WEBSOCKET_HANDOFF_NONCE_SIZE &&
      nonce.find_first_not_of("0123456789abcdef") == std::string_view::npos;
}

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
  bool isFenced() const { return fenced; }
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
