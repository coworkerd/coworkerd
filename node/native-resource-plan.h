#pragma once

#include "ingress-descriptors.h"
#include <kj/debug.h>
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
enum class InvocationSocket : uint8_t { NATIVE, INGRESS, BINDING, EGRESS_CLIENT, EGRESS_UPSTREAM };
struct InvocationSocketBudget {
  struct Snapshot {
    std::array<uint64_t, 5> counts;
    uint64_t remaining;
    uint64_t acceptedFromReserve;
    uint64_t owned(InvocationSocket kind) const { return counts[static_cast<uint8_t>(kind)]; }
  };

  explicit InvocationSocketBudget(uint64_t limit, uint64_t demandReserve = 0,
      uint64_t acceptedStreamReserve = 0)
      : limit(limit), demandReserve(demandReserve), acceptedStreamReserve(acceptedStreamReserve) {}

  Snapshot snapshot() const {
    std::lock_guard lock(mutex);
    const auto accepted = acceptedFromReserveLocked();
    return {counts, remainingLocked(accepted), accepted};
  }
  bool open(InvocationSocket kind, bool speculative = false) {
    std::lock_guard lock(mutex);
    if (kind == InvocationSocket::NATIVE || kind == InvocationSocket::EGRESS_UPSTREAM) {
      // Idle native sockets keep the original speculation boundary. Only
      // actual accepted streams draw on their part of the fixed reserve.
      const auto accepted = speculative ? 0 : acceptedFromReserveLocked();
      const auto minimum = speculative ? std::max<uint64_t>(1, demandReserve) : 0;
      if (remainingLocked(accepted) <= minimum) return false;
    }
    // Accepted ingress and Binding streams already own their descriptors.
    ++counts[static_cast<uint8_t>(kind)];
    return true;
  }
  bool acceptedOverBudget() const {
    std::lock_guard lock(mutex);
    return usedLocked(acceptedFromReserveLocked()) > limit;
  }
  void close(InvocationSocket kind) {
    std::lock_guard lock(mutex);
    --counts[static_cast<uint8_t>(kind)];
  }

  const uint64_t limit;
  const uint64_t demandReserve;
  const uint64_t acceptedStreamReserve;
private:
  uint64_t acceptedFromReserveLocked() const {
    return std::min(acceptedStreamReserve, counts[1] + counts[2] + counts[3]);
  }
  uint64_t remainingLocked(uint64_t acceptedFromReserve) const {
    return remainingBudget(limit, usedLocked(acceptedFromReserve));
  }
  uint64_t usedLocked(uint64_t acceptedFromReserve) const {
    return counts[0] + counts[1] + counts[2] + counts[3] + counts[4] - acceptedFromReserve;
  }
  mutable std::mutex mutex;
  std::array<uint64_t, 5> counts{};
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

enum class NativeExecutionBytes : uint8_t {
  REGISTRATION, WAITER, SESSION, OPEN, ATTEMPT, BULK_SEND, BULK_RECEIVE,
  INGRESS, BINDING, EGRESS, COUNT
};

class NativeExecutionByteBudget {
public:
  using Totals = std::array<uint64_t, static_cast<size_t>(NativeExecutionBytes::COUNT)>;
  explicit NativeExecutionByteBudget(uint64_t limit): limit(limit) {}

  Totals snapshot() const { return byKind; }
  Totals peak() const { return peakByKind; }
  bool reserve(NativeExecutionBytes kind, uint64_t bytes) {
    if (bytes > limit - used) return false;
    used += bytes;
    byKind[static_cast<size_t>(kind)] += bytes;
    peakByKind[static_cast<size_t>(kind)] =
        std::max(peakByKind[static_cast<size_t>(kind)], byKind[static_cast<size_t>(kind)]);
    return true;
  }
  void release(NativeExecutionBytes kind, uint64_t bytes) {
    auto& reserved = byKind[static_cast<size_t>(kind)];
    KJ_ASSERT(bytes <= reserved && bytes <= used);
    reserved -= bytes;
    used -= bytes;
  }

  const uint64_t limit;
private:
  // All owners of this ledger run on the process pool's node loop.
  uint64_t used = 0;
  Totals byKind{};
  Totals peakByKind{};
};

class NativeExecutionByteCredit {
public:
  NativeExecutionByteCredit(std::shared_ptr<NativeExecutionByteBudget> budget,
      NativeExecutionBytes kind, uint64_t bytes)
      : budget(std::move(budget)), kind(kind), bytes(bytes), acquired(this->budget->reserve(kind, bytes)) {}
  NativeExecutionByteCredit(const NativeExecutionByteCredit&) = delete;
  NativeExecutionByteCredit& operator=(const NativeExecutionByteCredit&) = delete;
  ~NativeExecutionByteCredit() {
    if (acquired) budget->release(kind, bytes);
  }
  bool isAcquired() const { return acquired; }
private:
  const std::shared_ptr<NativeExecutionByteBudget> budget;
  const NativeExecutionBytes kind;
  const uint64_t bytes;
  const bool acquired;
};

}  // namespace coworkerd
