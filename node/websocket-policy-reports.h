#pragma once

#include "native-resource-plan.h"
#include <kj/timer.h>
#include <array>
#include <optional>

namespace coworkerd {

struct WebSocketFrameObservation {
  uint64_t sequence = 0;
  kj::TimePoint observedAt = kj::origin<kj::TimePoint>();
};

// One reservation belongs to one prepared WebSocket. The accepting owner
// publishes before it sends the frame into workerd. CONTROL takes the copied
// observations without holding the mailbox lock while applying policy.
class WebSocketPolicyReports final {
public:
  static constexpr size_t FRAME_CAPACITY = 64;
  enum class Publish { ACCEPTED, FULL, CLOSED };
  struct Terminal {
    kj::TimePoint observedAt;
    bool abandoned;
    uint16_t code = 1006;
    uint64_t toWorker = 0, toClient = 0;
    std::array<char, 32> cause{};
    std::array<char, 16> direction{};
    std::array<char, 124> reason{};
  };
  struct Batch {
    std::array<WebSocketFrameObservation, FRAME_CAPACITY> frames{};
    size_t size = 0;
    std::optional<Terminal> terminal;
  };

  static std::shared_ptr<WebSocketPolicyReports> reserve(std::shared_ptr<NativeExecutionByteBudget> budget) {
    auto credit = std::make_unique<NativeExecutionByteCredit>(
        std::move(budget), NativeExecutionBytes::INGRESS, sizeof(WebSocketPolicyReports) + 256);
    if (!credit->isAcquired()) return {};
    return std::shared_ptr<WebSocketPolicyReports>(new WebSocketPolicyReports(std::move(credit)));
  }

  Publish publish(WebSocketFrameObservation frame) {
    std::lock_guard lock(mutex);
    if (sealed) return Publish::CLOSED;
    if (pending.size == FRAME_CAPACITY) return Publish::FULL;
    pending.frames[pending.size++] = frame;
    return Publish::ACCEPTED;
  }

  // Terminal delivery has its own slot. A full window, a duplicate close or
  // a late frame cannot cause a second lease transition.
  bool close(Terminal terminal) {
    std::lock_guard lock(mutex);
    if (sealed) return false;
    pending.terminal = terminal;
    sealed = true;
    return true;
  }

  Batch take() {
    std::lock_guard lock(mutex);
    auto batch = pending;
    pending.size = 0;
    pending.terminal.reset();
    return batch;
  }

private:
  explicit WebSocketPolicyReports(std::unique_ptr<NativeExecutionByteCredit> credit): credit(std::move(credit)) {}
  std::unique_ptr<NativeExecutionByteCredit> credit;
  std::mutex mutex;
  Batch pending;
  bool sealed = false;
};

}  // namespace coworkerd
