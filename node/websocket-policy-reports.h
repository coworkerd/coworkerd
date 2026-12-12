#pragma once

#include "native-resource-plan.h"
#include <kj/timer.h>
#include <array>
#include <map>
#include <optional>
#include <string_view>

namespace coworkerd {

struct WebSocketFrameObservation {
  uint64_t sequence = 0;
  kj::TimePoint observedAt = kj::origin<kj::TimePoint>();
};

// One reservation belongs to one prepared WebSocket. The accepting owner
// publishes before it sends the frame into workerd. Publication only replaces
// the latest cumulative observation, regardless of how long CONTROL takes.
class WebSocketPolicyReports final {
public:
  struct Terminal {
    kj::TimePoint observedAt;
    bool abandoned;
    uint16_t code = 1006;
    uint64_t toWorker = 0, toClient = 0;
    std::array<char, 32> cause{};
    std::array<char, 16> direction{};
    std::array<char, 124> reason{};
  };
  struct Progress {
    WebSocketFrameObservation latest;
    bool closed = false;
  };

  static std::shared_ptr<WebSocketPolicyReports> reserve(std::shared_ptr<NativeExecutionByteBudget> budget) {
    auto credit = std::make_unique<NativeExecutionByteCredit>(
        std::move(budget), NativeExecutionBytes::INGRESS, sizeof(WebSocketPolicyReports) + 256);
    if (!credit->isAcquired()) return {};
    return std::shared_ptr<WebSocketPolicyReports>(new WebSocketPolicyReports(std::move(credit)));
  }

  bool publish(WebSocketFrameObservation frame) {
    std::lock_guard lock(mutex);
    if (progress.closed || frame.sequence <= progress.latest.sequence) return false;
    progress.latest = frame;
    return true;
  }

  // Terminal delivery has its own slot. A duplicate close or late frame
  // cannot cause a second lease transition.
  bool close(Terminal terminal) {
    std::lock_guard lock(mutex);
    if (progress.closed) return false;
    pendingTerminal = terminal;
    progress.closed = true;
    return true;
  }

  Progress snapshot() const {
    std::lock_guard lock(mutex);
    return progress;
  }

  std::optional<Terminal> takeTerminal() {
    std::lock_guard lock(mutex);
    return std::exchange(pendingTerminal, std::nullopt);
  }

private:
  explicit WebSocketPolicyReports(std::unique_ptr<NativeExecutionByteCredit> credit): credit(std::move(credit)) {}
  std::unique_ptr<NativeExecutionByteCredit> credit;
  mutable std::mutex mutex;
  Progress progress;
  std::optional<Terminal> pendingTerminal;
};

// Each Binding carries the observation at its enqueue point. The shared
// source identifies the registration without trusting an invocation ID alone.
struct WebSocketBindingObservation {
  std::shared_ptr<const WebSocketPolicyReports> source;
  WebSocketFrameObservation through;
};

// Accessed only by the accepting loop that owns both the socket and its
// Worker's Binding connection.
class AcceptingWebSocketReports {
public:
  void open(const std::string& invocation, std::shared_ptr<WebSocketPolicyReports> reports) {
    KJ_REQUIRE(sockets.emplace(invocation, std::move(reports)).second, "duplicate socket invocation");
  }

  void close(const std::string& invocation) { sockets.erase(invocation); }
  bool empty() const { return sockets.empty(); }

  std::optional<WebSocketBindingObservation> capture(std::string_view invocation) const {
    auto found = sockets.find(invocation);
    if (found == sockets.end()) return {};
    const auto progress = found->second->snapshot();
    if (progress.closed || progress.latest.sequence == 0) return {};
    return WebSocketBindingObservation{found->second, progress.latest};
  }

private:
  std::map<std::string, std::shared_ptr<WebSocketPolicyReports>, std::less<>> sockets;
};

}  // namespace coworkerd
