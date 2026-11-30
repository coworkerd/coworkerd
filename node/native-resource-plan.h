#pragma once

#include "ingress-descriptors.h"
#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <mutex>
#include <utility>

namespace coworkerd {

inline constexpr uint64_t NATIVE_PRECONNECTS_PER_GENERATION = 32;

inline constexpr uint64_t remainingBudget(uint64_t budget, uint64_t used) {
  return budget - std::min(budget, used);
}

struct DurableHomePlan {
  uint32_t requested, ceiling, threadsPerGeneration;
};

// Match the child's one-eighth admission pool and 256 KiB home reservation.
// Memory already bounds the count in the child. Only a smaller task budget
// needs to lower its ceiling.
inline constexpr DurableHomePlan planDurableHomes(uint64_t processMemory,
    uint32_t configured, uint64_t tasksPerGeneration) {
  const auto requested = configured != 0 ? configured : static_cast<uint32_t>(
      std::clamp<uint64_t>(processMemory >> 20, 512, 16384));
  const auto reachable = std::min<uint64_t>(requested, processMemory / 8 / (256u << 10));
  if (tasksPerGeneration < reachable) {
    const auto ceiling = static_cast<uint32_t>(tasksPerGeneration);
    return {requested, ceiling, ceiling};
  }
  return {requested, requested, static_cast<uint32_t>(reachable)};
}

// Extra raw calls can hold completed replies through transport teardown. Pay
// for each at the same rate as an active call and preserve the fixed reserve.
inline constexpr uint32_t durableRawCallLimit(uint32_t slots) {
  return slots == 0 ? 0 : std::min<uint64_t>(
      uint64_t(slots) + std::clamp(slots / 16, 1u, 32u), UINT32_MAX);
}

inline constexpr uint64_t durableProcessDescriptors(uint32_t slots) {
  return uint64_t(durableRawCallLimit(slots)) * 4 + 128;
}

inline constexpr uint64_t poolDescriptors(uint64_t nativeGenerations, uint64_t durableProcesses,
    uint32_t durableSlots) {
  return 256 + nativeGenerations * 128 + durableProcesses * durableProcessDescriptors(durableSlots);
}

inline constexpr uint64_t invocationSocketLimit(uint64_t softLimit, uint64_t fixed) {
  return remainingBudget(softLimit, fixed);
}

// Native channels and accepted streams share a process descriptor budget.
// The forwarding loops can own accepted streams on their own threads.
enum class InvocationSocket : uint8_t { NATIVE, INGRESS, BINDING };
struct InvocationSocketBudget {
  struct Snapshot {
    std::array<uint64_t, 3> counts;
    uint64_t remaining;
    uint64_t owned(InvocationSocket kind) const { return counts[static_cast<uint8_t>(kind)]; }
  };

  explicit InvocationSocketBudget(uint64_t limit, uint64_t demandReserve = 0)
      : limit(limit), demandReserve(demandReserve) {}

  Snapshot snapshot() const {
    std::lock_guard lock(mutex);
    return {counts, remainingLocked()};
  }
  bool open(InvocationSocket kind, bool speculative = false) {
    std::lock_guard lock(mutex);
    if (kind == InvocationSocket::NATIVE &&
        remainingLocked() <= (speculative ? std::max<uint64_t>(1, demandReserve) : 0)) return false;
    // Accepted ingress and Binding streams already own their descriptors.
    ++counts[static_cast<uint8_t>(kind)];
    return true;
  }
  void close(InvocationSocket kind) {
    std::lock_guard lock(mutex);
    --counts[static_cast<uint8_t>(kind)];
  }

  const uint64_t limit;
  const uint64_t demandReserve;
private:
  uint64_t remainingLocked() const {
    return remainingBudget(limit, counts[0] + counts[1] + counts[2]);
  }
  mutable std::mutex mutex;
  std::array<uint64_t, 3> counts{};
};

class InvocationSocketCredit {
public:
  InvocationSocketCredit(std::shared_ptr<InvocationSocketBudget> budget, InvocationSocket kind,
      bool speculative = false)
      : budget(std::move(budget)), kind(kind), acquired(this->budget->open(kind, speculative)) {}
  InvocationSocketCredit(const InvocationSocketCredit&) = delete;
  InvocationSocketCredit& operator=(const InvocationSocketCredit&) = delete;
  ~InvocationSocketCredit() {
    if (acquired) budget->close(kind);
  }
  bool isAcquired() const { return acquired; }

private:
  const std::shared_ptr<InvocationSocketBudget> budget;
  const InvocationSocket kind;
  const bool acquired;
};

}  // namespace coworkerd
