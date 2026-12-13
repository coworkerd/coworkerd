#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace coworkerd {

inline constexpr std::size_t WEBSOCKET_CLOSE_REASON_BYTES = 123;

struct DurableSocketRefusal {
  uint16_t code;
  const char* reason;
  const char* cause;
};

constexpr std::optional<DurableSocketRefusal> durableSocketRefusal(
    std::size_t closeReasonBytes, bool hasReservation) {
  if (closeReasonBytes > WEBSOCKET_CLOSE_REASON_BYTES) {
    return DurableSocketRefusal{1002, "WebSocket close reason too long", "protocol-error"};
  }
  if (!hasReservation) {
    return DurableSocketRefusal{1013, "Durable Object socket frame capacity", "frame-capacity"};
  }
  return std::nullopt;
}

// One budget for all home deliveries on this node. A reservation owns the
// charge through an upload or a transport handoff, including across loops.
class DurableSocketFrameBudget {
  struct State {
    explicit State(uint64_t limit): limit(limit) {}
    const uint64_t limit;
    std::atomic<uint64_t> used{0}, refused{0};
  };

public:
  class Reservation {
  public:
    Reservation(Reservation&&) noexcept = default;
    ~Reservation() {
      if (state) state->used.fetch_sub(bytes, std::memory_order_relaxed);
    }

  private:
    friend class DurableSocketFrameBudget;
    Reservation(std::shared_ptr<State> state, uint64_t bytes): state(std::move(state)), bytes(bytes) {}

    std::shared_ptr<State> state;
    uint64_t bytes;
  };

  explicit DurableSocketFrameBudget(uint64_t limit): state(std::make_shared<State>(limit)) {}
  DurableSocketFrameBudget(const DurableSocketFrameBudget&) = delete;
  DurableSocketFrameBudget& operator=(const DurableSocketFrameBudget&) = delete;

  std::optional<Reservation> tryReserve(uint64_t payloadBytes) {
    auto used = state->used.load(std::memory_order_relaxed);
    for (;;) {
      // Charge the received payload and room for its HTTP-over-Cap'n Proto
      // copy. Check the available space before multiplication.
      if (payloadBytes > (state->limit - used) / 2) {
        state->refused.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
      }
      const auto bytes = payloadBytes * 2;
      if (state->used.compare_exchange_weak(used, used + bytes, std::memory_order_relaxed)) {
        return Reservation(state, bytes);
      }
    }
  }

  uint64_t limitBytes() const { return state->limit; }
  uint64_t usedBytes() const { return state->used.load(std::memory_order_relaxed); }
  uint64_t refusals() const { return state->refused.load(std::memory_order_relaxed); }

private:
  const std::shared_ptr<State> state;
};

// Each relay owns this state on the node's event loop. The transport continues
// to belong to the relay while the attached home and its open are replaced.
class ParkedWebSocket {
public:
  struct Owner {
    uint64_t nodeEpoch, shardEpoch;
    bool operator==(const Owner&) const = default;
  };
  struct Home {
    std::string invocationId;
    uint64_t generation;
    bool operator==(const Home&) const = default;
  };
  struct Snapshot {
    std::vector<std::string> tags;
    std::optional<std::string> attachment;
    std::optional<uint64_t> autoResponseTime;
    uint64_t lastFrame = 0;
    bool closedOutgoing = false;
  };
  struct Frame {
    enum class Action { FORWARD, ANSWER, WAKE, BACKPRESSURE, REFUSE };
    Action action;
    uint64_t position;
    std::string_view answer;
  };

  ParkedWebSocket(Owner owner, Home home): owner(owner), home(std::move(home)) {}

  bool alive(Owner expected) const { return expected == owner && !closed; }

  bool authorized(Owner expected, const Home& from) const {
    return alive(expected) && home == from;
  }

  bool canPark(Owner expected, const Home& from, uint64_t position) const {
    return authorized(expected, from) && position == lastApplicationFrame && !pendingApplication;
  }

  bool canParkOpen(Owner expected, uint64_t generation, uint64_t position) const {
    return home && home->generation == generation && canPark(expected, *home, position);
  }

  std::optional<uint64_t> handoffPosition(Owner expected, uint64_t generation) const {
    if (!home || home->generation != generation || !alive(expected) || pendingApplication || pendingAnswer) {
      return std::nullopt;
    }
    return lastFrame;
  }

  bool park(Owner expected, const Home& from, uint64_t position, Snapshot snapshot) {
    if (!canPark(expected, from, position)) return false;
    snapshot.lastFrame = position;
    if (this->snapshot.autoResponseTime > snapshot.autoResponseTime)
      snapshot.autoResponseTime = this->snapshot.autoResponseTime;
    this->snapshot = std::move(snapshot);
    home.reset();
    adopted = false;
    return true;
  }

  void parkOpen(Owner expected, uint64_t generation, Snapshot saved) {
    if (canParkOpen(expected, generation, saved.lastFrame)) {
      auto from = *home;
      const auto position = saved.lastFrame;
      park(expected, from, position, std::move(saved));
    }
  }

  const Snapshot* parked(Owner expected) const {
    return expected == owner && !home && !closed ? &snapshot : nullptr;
  }

  const Snapshot* adoptable(Owner expected, const Home& replacement) const {
    return alive(expected) && (!home || (adopted && home == replacement)) ? &snapshot : nullptr;
  }

  void adopt(Owner expected, Home replacement) {
    if (parked(expected)) {
      home = std::move(replacement);
      adopted = true;
    }
  }

  const auto& automatic() const { return automaticResponse; }
  std::optional<uint64_t> autoResponseTime() const { return snapshot.autoResponseTime; }

  bool configure(Owner expected, const Home& from,
      std::optional<std::pair<std::string, std::string>> response) {
    if (!authorized(expected, from)) return false;
    if (automaticResponse == response) return true;
    if (automaticRevision == UINT64_MAX) return false;
    ++automaticRevision;
    automaticResponse = std::move(response);
    return true;
  }

  uint64_t responseRevision() const { return automaticRevision; }

  Frame receive(Owner expected, std::optional<std::string_view> text) {
    return receiveMatched(expected, text && automaticResponse && *text == automaticResponse->first);
  }

  // Called on CONTROL after the input owner has matched the current rule.
  Frame receiveMatched(Owner expected, bool matched) {
    using Action = Frame::Action;
    if (expected != owner || closed) return {Action::REFUSE, lastFrame, {}};
    // A relay awaits completion before reading again. Follow the same rule
    // when a caller gets here while the earlier frame is still in flight.
    if (pendingApplication || pendingAnswer) return {Action::BACKPRESSURE, lastFrame, {}};
    const auto position = ++lastFrame;
    if (matched && automaticResponse) {
      pendingAnswer = position;
      return {Action::ANSWER, position, automaticResponse->second};
    }
    pendingApplication = lastApplicationFrame = position;
    return {home ? Action::FORWARD : Action::WAKE, position, {}};
  }

  bool answered(Owner expected, uint64_t position, std::optional<uint64_t> unixMs) {
    if (expected != owner || pendingAnswer != position || closed) return false;
    if (unixMs) snapshot.autoResponseTime = unixMs;
    pendingAnswer.reset();
    return true;
  }

  // Claim once before admission. A retry of an unopened process stays inside
  // that admission and cannot claim the same frame a second time.
  bool beginDelivery(Owner expected, uint64_t position) {
    if (!alive(expected) || pendingApplication != position || delivering) return false;
    delivering = true;
    return true;
  }

  bool complete(Owner expected, uint64_t position) {
    if (!alive(expected) || pendingApplication != position || !delivering) return false;
    delivering = false;
    pendingApplication.reset();
    return true;
  }

  void fence(Owner expected) {
    if (expected != owner) return;
    closed = true;
    delivering = false;
    home.reset();
    pendingApplication.reset();
    pendingAnswer.reset();
  }

private:
  Owner owner;
  std::optional<Home> home;
  Snapshot snapshot;
  std::optional<std::pair<std::string, std::string>> automaticResponse;
  uint64_t automaticRevision = 0;
  uint64_t lastFrame = 0, lastApplicationFrame = 0;
  std::optional<uint64_t> pendingApplication, pendingAnswer;
  bool delivering = false;
  bool closed = false;
  bool adopted = false;
};

}  // namespace coworkerd
