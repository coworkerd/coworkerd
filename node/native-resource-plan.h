#pragma once

#include "ingress-descriptors.h"
#include <kj/debug.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <functional>
#include <mutex>
#include <utility>

namespace coworkerd {

inline constexpr uint64_t remainingBudget(uint64_t budget, uint64_t used) {
  return budget - std::min(budget, used);
}

struct ExecutionSlots {
  uint64_t ordinary, durable;  // ordinary includes quarantine
  constexpr uint64_t count() const { return ordinary + durable; }
  constexpr uint64_t fixedThreads() const { return 32 + ordinary * 27 + durable * 32; }
};

struct DurableHomePlan {
  uint32_t requested, ceiling, threadsPerGeneration;
};

// Explicitly capped children dedicate one eighth to admission metadata.
// In automatic mode the node pressure policy leaves the full shared service
// ceiling available. The task limit still bounds how many homes can run.
inline constexpr DurableHomePlan planDurableHomes(uint64_t processMemory,
    uint32_t configured, uint64_t tasksPerGeneration, bool sharedService = false) {
  const auto requested = configured != 0 ? configured : static_cast<uint32_t>(
      std::clamp<uint64_t>(processMemory >> 20, 512, 16384));
  const auto auxiliary = sharedService ? processMemory : processMemory / 8;
  const auto reachable = std::min<uint64_t>(requested, auxiliary / (256u << 10));
  if (tasksPerGeneration < reachable) {
    const auto ceiling = static_cast<uint32_t>(tasksPerGeneration);
    return {requested, ceiling, ceiling};
  }
  return {requested, requested, static_cast<uint32_t>(reachable)};
}

// Reserve only fixed process infrastructure. Actual execution sockets are
// charged to the invocation descriptor budget when they are created.
inline constexpr uint64_t poolDescriptors(uint64_t ordinaryGenerations, uint64_t durableGenerations) {
  // Each durable parent writer also has a two-descriptor cross-owner wake pipe.
  return 256 + (ordinaryGenerations + durableGenerations) * 128 + durableGenerations * 2;
}

inline constexpr uint64_t invocationSocketLimit(uint64_t softLimit, uint64_t fixed) {
  return remainingBudget(softLimit, fixed);
}

// Native channels, peer sessions, and accepted streams share a process descriptor budget.
// Forwarding loops and purpose owners can own streams on their own threads.
enum class InvocationSocket : uint8_t {
  NATIVE, INGRESS, BINDING, EGRESS_CLIENT, EGRESS_UPSTREAM, PEER_INBOUND, PEER_OUTBOUND
};
struct InvocationSocketBudget {
  struct Snapshot {
    std::array<uint64_t, 7> counts;
    uint64_t remaining;
    uint64_t acceptedFromReserve;
    uint64_t peerFromReserve;
    uint64_t owned(InvocationSocket kind) const { return counts[static_cast<uint8_t>(kind)]; }
  };

  explicit InvocationSocketBudget(uint64_t limit, uint64_t acceptedStreamReserve = 0,
      uint64_t peerSessionReserve = 0)
      : limit(limit), acceptedStreamReserve(acceptedStreamReserve),
        peerSessionReserve(peerSessionReserve) {}

  Snapshot snapshot() const {
    std::lock_guard lock(mutex);
    const auto accepted = acceptedFromReserveLocked();
    const auto peer = peerFromReserveLocked();
    return {counts, remainingLocked(accepted, peer), accepted, peer};
  }
  bool open(InvocationSocket kind) {
    std::lock_guard lock(mutex);
    if ((kind == InvocationSocket::NATIVE || kind == InvocationSocket::EGRESS_UPSTREAM) &&
        remainingLocked(acceptedFromReserveLocked(), peerFromReserveLocked()) == 0) return false;
    // Accepted streams already own their descriptors, and peer sessions are
    // bounded separately by loop/peer ceilings so a locally saturated ingress
    // can still forward or collect capacity refusals from peers while reducing
    // remaining capacity for tenant work once beyond the peer reserve.
    ++counts[static_cast<uint8_t>(kind)];
    return true;
  }
  bool acceptedOverBudget() const {
    std::lock_guard lock(mutex);
    return usedLocked(acceptedFromReserveLocked(), peerFromReserveLocked()) > limit;
  }
  // Leave room to answer overload and management requests even when all
  // execution descriptors are busy. Bound public accepts separately so a
  // peer session or a Binding stream cannot stop the public listener.
  bool pauseIngressAccept() const {
    std::lock_guard lock(mutex);
    const auto ingress = counts[static_cast<uint8_t>(InvocationSocket::INGRESS)];
    return ingress > limit && ingress - limit >= acceptedStreamReserve + INGRESS_REFUSAL_DESCRIPTORS;
  }
  // Publish the wait in the same critical section as the descriptor check.
  // Once CONTROL starts draining, new arrivals can only receive a refusal and
  // must not keep the pre-drain count alive.
  enum class IngressDecision { OVER_BUDGET, WAITING, DRAINING };
  IngressDecision beginIngressWait() {
    std::lock_guard lock(mutex);
    return beginIngressWaitLocked();
  }
  // Move between CONTROL wait and local service under the same lock that
  // drain uses to take its in-flight snapshot.
  bool startIngressAsset() {
    std::lock_guard lock(mutex);
    if (draining) return false;
    --waiting;
    ++servingAssets;
    return true;
  }
  IngressDecision handoffIngressAsset() {
    std::lock_guard lock(mutex);
    --servingAssets;
    return beginIngressWaitLocked();
  }
  void endIngressAsset() {
    std::lock_guard lock(mutex);
    --servingAssets;
  }
  uint64_t forwardingIngressInFlight() const {
    std::lock_guard lock(mutex);
    return waiting + servingAssets;
  }
  void countIngressAssetCut() {
    std::lock_guard lock(mutex);
    ++cutAssets;
  }
  uint64_t ingressAssetsCut() const {
    std::lock_guard lock(mutex);
    return cutAssets;
  }
  void endIngressWait() {
    std::lock_guard lock(mutex);
    --waiting;
  }
  void beginIngressDrain() {
    std::lock_guard lock(mutex);
    draining = true;
  }
  uint64_t waitingIngress() const {
    std::lock_guard lock(mutex);
    return waiting;
  }
  void close(InvocationSocket kind) {
    std::lock_guard lock(mutex);
    --counts[static_cast<uint8_t>(kind)];
  }

  const uint64_t limit;
  const uint64_t acceptedStreamReserve;
  const uint64_t peerSessionReserve;
private:
  IngressDecision beginIngressWaitLocked() {
    if (usedLocked(acceptedFromReserveLocked(), peerFromReserveLocked()) > limit)
      return IngressDecision::OVER_BUDGET;
    if (draining) return IngressDecision::DRAINING;
    ++waiting;
    return IngressDecision::WAITING;
  }
  uint64_t acceptedFromReserveLocked() const {
    return std::min(acceptedStreamReserve, counts[1] + counts[2] + counts[3]);
  }
  uint64_t peerFromReserveLocked() const {
    return std::min(peerSessionReserve, counts[5] + counts[6]);
  }
  uint64_t remainingLocked(uint64_t acceptedFromReserve, uint64_t peerFromReserve) const {
    return remainingBudget(limit, usedLocked(acceptedFromReserve, peerFromReserve));
  }
  uint64_t usedLocked(uint64_t acceptedFromReserve, uint64_t peerFromReserve) const {
    return counts[0] + counts[1] + counts[2] + counts[3] + counts[4] + counts[5] + counts[6] -
        acceptedFromReserve - peerFromReserve;
  }
  mutable std::mutex mutex;
  std::array<uint64_t, 7> counts{};
  uint64_t waiting = 0, servingAssets = 0, cutAssets = 0;
  bool draining = false;
};

class InvocationSocketCredit {
public:
  InvocationSocketCredit(std::shared_ptr<InvocationSocketBudget> budget, InvocationSocket kind)
      : budget(std::move(budget)), kind(kind), acquired(this->budget->open(kind)) {}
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
  INGRESS, BINDING, EGRESS, SQL_CANCEL, COUNT
};

class NativeExecutionByteBudget {
public:
  using Totals = std::array<uint64_t, static_cast<size_t>(NativeExecutionBytes::COUNT)>;
  explicit NativeExecutionByteBudget(uint64_t limit): limit(limit) {}

  // Installed once before any transport starts. A charge is visible to
  // execution owners before a competing allocation can claim the same space.
  std::function<bool(uint64_t, uint64_t)> grow;
  Totals snapshot() const { std::lock_guard lock(mutex); return byKind; }
  Totals peak() const { std::lock_guard lock(mutex); return peakByKind; }
  bool reserve(NativeExecutionBytes kind, uint64_t bytes) {
    std::lock_guard lock(mutex);
    if (bytes > limit - used || (grow && !grow(used, used + bytes))) return false;
    used += bytes;
    byKind[static_cast<size_t>(kind)] += bytes;
    peakByKind[static_cast<size_t>(kind)] =
        std::max(peakByKind[static_cast<size_t>(kind)], byKind[static_cast<size_t>(kind)]);
    return true;
  }
  void release(NativeExecutionBytes kind, uint64_t bytes) {
    std::lock_guard lock(mutex);
    auto& reserved = byKind[static_cast<size_t>(kind)];
    KJ_ASSERT(bytes <= reserved && bytes <= used);
    if (grow) grow(used, used - bytes);
    reserved -= bytes;
    used -= bytes;
  }

  const uint64_t limit;
private:
  // Forwarding requests reserve before crossing to the control owner.
  mutable std::mutex mutex;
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
