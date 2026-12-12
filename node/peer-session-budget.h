#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>

namespace coworkerd {

// Largest forwarding loop count a node in the cluster may run. The receiver's
// inbound session allowance must be sized for the largest sender in the
// cluster (plus control and durable-log sessions, doubled for key/epoch
// rotation drain), never by the receiver's own loop count.
inline constexpr uint32_t MAX_NODE_FORWARDING_LOOPS = 16;
inline constexpr uint32_t PEER_INBOUND_STEADY_PER_PEER = MAX_NODE_FORWARDING_LOOPS + 2;
inline constexpr uint32_t PEER_INBOUND_MAX_PER_PEER = PEER_INBOUND_STEADY_PER_PEER * 2;
inline constexpr uint32_t PEER_PENDING_HANDSHAKES_MAX = 128;
inline constexpr uint32_t PEER_INBOUND_MINIMUM_PEERS = 4;

// Extra fixed descriptors needed when forwarding loops own listeners and
// private control channels: extra ingress/peer listeners, loop<->CONTROL
// socketpairs, per-loop Binding listeners, and event loop / wake FDs.
// Returns 0 when disabled.
inline constexpr uint64_t forwardingFixedDescriptors(unsigned forwardingLoops) {
  if (forwardingLoops == 0) return 0;
  const uint64_t extraListeners = 2 * uint64_t(forwardingLoops - 1);
  const uint64_t controlChannels = 2 * uint64_t(forwardingLoops);
  const uint64_t bindingListeners = forwardingLoops;
  const uint64_t loopOverhead = 4 * uint64_t(forwardingLoops);
  return extraListeners + controlChannels + bindingListeners + loopOverhead;
}

inline constexpr uint64_t peerInboundSessionCapacity(size_t remotePeers) {
  const uint64_t peers = std::max<uint64_t>(remotePeers, PEER_INBOUND_MINIMUM_PEERS);
  return peers * PEER_INBOUND_MAX_PER_PEER;
}

// Node-wide inbound peer CONNECT allowance shared across all accepting loops
// and purpose owners. Pre-auth handshakes and active sessions share the global
// ceiling while pending handshakes also obey their own cap.
class PeerInboundSessionBudget: public std::enable_shared_from_this<PeerInboundSessionBudget> {
public:
  struct Snapshot {
    uint64_t pendingHandshakes = 0;
    uint64_t activeSessions = 0;
    uint64_t maxPendingHandshakes = 0;
    uint64_t maxTotalSessions = 0;
    uint64_t refused = 0;
  };

  class Slot {
  public:
    Slot(std::shared_ptr<PeerInboundSessionBudget> budget): budget(std::move(budget)) {}
    Slot(const Slot&) = delete;
    Slot& operator=(const Slot&) = delete;
    ~Slot() { release(); }

    void promote() {
      if (!budget || promoted) return;
      budget->promotePending();
      promoted = true;
    }

    void release() {
      if (!budget) return;
      auto owner = std::move(budget);
      owner->releaseSlot(promoted);
    }

  private:
    std::shared_ptr<PeerInboundSessionBudget> budget;
    bool promoted = false;
  };

  explicit PeerInboundSessionBudget(size_t initialRemotePeers = PEER_INBOUND_MINIMUM_PEERS,
      uint64_t maxPending = PEER_PENDING_HANDSHAKES_MAX,
      uint64_t maxTotalOverride = 0)
      : maxPendingHandshakes(maxPending),
        maxTotalOverride(maxTotalOverride),
        maxTotalSessions(maxTotalOverride ? maxTotalOverride : peerInboundSessionCapacity(initialRemotePeers)) {}

  void setRemotePeerCount(size_t remotePeers) {
    if (maxTotalOverride != 0) return;
    std::lock_guard lock(mutex);
    maxTotalSessions = peerInboundSessionCapacity(remotePeers);
  }

  std::unique_ptr<Slot> tryAcquirePending() {
    std::lock_guard lock(mutex);
    if (pendingHandshakes >= maxPendingHandshakes ||
        pendingHandshakes + activeSessions >= maxTotalSessions) {
      ++refusedCount;
      return nullptr;
    }
    ++pendingHandshakes;
    return std::make_unique<Slot>(shared_from_this());
  }

  Snapshot snapshot() const {
    std::lock_guard lock(mutex);
    return {pendingHandshakes, activeSessions, maxPendingHandshakes, maxTotalSessions, refusedCount};
  }

private:
  void promotePending() {
    std::lock_guard lock(mutex);
    if (pendingHandshakes > 0) --pendingHandshakes;
    ++activeSessions;
  }

  void releaseSlot(bool wasPromoted) {
    std::lock_guard lock(mutex);
    if (wasPromoted) {
      if (activeSessions > 0) --activeSessions;
    } else if (pendingHandshakes > 0) {
      --pendingHandshakes;
    }
  }

  mutable std::mutex mutex;
  const uint64_t maxPendingHandshakes;
  const uint64_t maxTotalOverride;
  uint64_t maxTotalSessions;
  uint64_t pendingHandshakes = 0;
  uint64_t activeSessions = 0;
  uint64_t refusedCount = 0;
};

}  // namespace coworkerd
