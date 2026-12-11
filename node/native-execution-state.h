#pragma once

#include "coworkerd.capnp.h"
#include "execution-client-state.h"
#include <array>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>

namespace coworkerd {

struct NativeOpenAttempt {
  enum class Outcome { QUEUED, NOT_SENT, PENDING_RECEIPT, REFUSED, PREPARED, UNCERTAIN };
  Outcome outcome = Outcome::QUEUED;
  v1::rpc::NativeExecutionRefusal refusal = v1::rpc::NativeExecutionRefusal::UNSPECIFIED;
  uint64_t owner = 0, ownerIncarnation = 0, session = 0, sequence = 0;
  uint64_t reservedOpenBytes = 0;
  // Node-side transport owner from the confirmed registration endpoint. The
  // `owner` above identifies the kernel execution owner, not this event loop.
  uint64_t nodeOwner = 0;
};

// Transport-owned diagnostics. HTTP status/uncertainty belong to the response
// owner and are deliberately excluded from snapshots sent by receipt observers.
struct NativeOpenSnapshot {
  // A matching FENCED receipt permits one more open in this generation.
  // A retiring generation's replacement has its own execution record.
  std::array<NativeOpenAttempt, 2> opens;
  size_t openCount = 0;
};

struct NativeInvocationOutcomes: NativeOpenSnapshot {
  unsigned httpStatus = 0;
  bool resultUncertain = false;
};

// Owned by one event loop, including when a prepared send has returned but
// cancellation is still waiting. Ordinary transport owns an independent
// instance and reads the synchronized client state. Durable/load adapters
// retain their control-local storage; SQL callbacks never cross owners.
struct NativeExecutionLifetime {
  explicit NativeExecutionLifetime(std::shared_ptr<const ExecutionClientState> clientState = {})
      : clientState(std::move(clientState)) {}
  bool isWebSocketUpgraded() const {
    return clientState ? clientState->isWebSocketUpgraded() : upgradedToWebSocket;
  }
  bool upgradedToWebSocket = false;
  bool sqlClientGone = false;
  std::function<void()> closeSqlInput;

  void sqlClientDisconnected() noexcept {
    sqlClientGone = true;
    if (closeSqlInput) closeSqlInput();
  }
private:
  const std::shared_ptr<const ExecutionClientState> clientState;
};

// Mutable state belongs to the loop that owns the native RPC session. This is
// not a grant and must not be shared across loops. Ordinary execution supplies
// a separate diagnostic copy and publishes bounded snapshots; the durable/load
// adapter still supplies its original control-local outcomes. Lifecycle flags
// and callbacks also remain local to their constructing owner.
// In particular the native send does not borrow a ProcessCall to read flags.
struct NativeExecutionState {
  NativeExecutionState(std::string invocationId, uint64_t generation,
      std::shared_ptr<NativeInvocationOutcomes> outcomes, bool ordinaryCpuHeadroom,
      std::shared_ptr<NativeExecutionLifetime> lifetime, std::function<void()> admitted,
      std::function<void(const NativeOpenSnapshot&)> outcomesChanged = {},
      std::function<void()> neverSent = {})
      : invocationId(std::move(invocationId)), generation(generation), nativeOutcomes(std::move(outcomes)),
        ordinaryCpuHeadroom(ordinaryCpuHeadroom), lifetime(std::move(lifetime)),
        admitted(std::move(admitted)), outcomesChanged(std::move(outcomesChanged)),
        neverSent(std::move(neverSent)) {}

  const std::string invocationId;
  const uint64_t generation;
  const std::shared_ptr<NativeInvocationOutcomes> nativeOutcomes;
  const bool ordinaryCpuHeadroom;
  const std::shared_ptr<NativeExecutionLifetime> lifetime;
  void noteNativeAdmitted() const { if (admitted) admitted(); }
  // The open ended before any of it was submitted to the process.
  void noteNeverSent() const { if (neverSent) neverSent(); }
  // Receipt observation may outlive the waiting request/operation. Retain only
  // owner-local diagnostic storage and its value publisher, not lifecycle state
  // or a ProcessCall. Both creation and use remain on the transport owner.
  std::function<void()> outcomeReporter() const {
    return [outcomes = nativeOutcomes, publish = outcomesChanged] {
      if (outcomes && publish) publish(*outcomes);
    };
  }
private:
  const std::function<void()> admitted;
  const std::function<void(const NativeOpenSnapshot&)> outcomesChanged;
  const std::function<void()> neverSent;
};

}  // namespace coworkerd
