#pragma once

#include "coworkerd.capnp.h"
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
};

struct NativeInvocationOutcomes {
  // A matching FENCED receipt permits one more open in this generation.
  // A retiring generation's replacement has its own execution record.
  std::array<NativeOpenAttempt, 2> opens;
  size_t openCount = 0;
  unsigned httpStatus = 0;
  bool resultUncertain = false;
};

// Owned by one event loop, including when a prepared send has returned but
// cancellation is still waiting. The control adapter aliases its ProcessCall's
// storage; an accepting loop owns its own instance. Neither crosses threads.
struct NativeExecutionLifetime {
  bool upgradedToWebSocket = false;
  bool sqlClientGone = false;
  std::function<void()> closeSqlInput;

  void sqlClientDisconnected() noexcept {
    sqlClientGone = true;
    if (closeSqlInput) closeSqlInput();
  }
};

// Mutable state belongs to the loop that owns the native RPC session. This is
// not a grant and must not be shared across loops. The existing control path
// supplies control-local outcomes and callbacks; a forwarding transport must
// supply its own local outcomes and publish bounded reports to the control owner.
// In particular the native send does not borrow a ProcessCall to read flags.
struct NativeExecutionState {
  NativeExecutionState(std::string invocationId, uint64_t generation,
      std::shared_ptr<NativeInvocationOutcomes> outcomes, bool ordinaryCpuHeadroom,
      std::shared_ptr<NativeExecutionLifetime> lifetime, std::function<void()> admitted)
      : invocationId(std::move(invocationId)), generation(generation), nativeOutcomes(std::move(outcomes)),
        ordinaryCpuHeadroom(ordinaryCpuHeadroom), lifetime(std::move(lifetime)),
        admitted(std::move(admitted)) {}

  const std::string invocationId;
  const uint64_t generation;
  const std::shared_ptr<NativeInvocationOutcomes> nativeOutcomes;
  const bool ordinaryCpuHeadroom;
  const std::shared_ptr<NativeExecutionLifetime> lifetime;
  void noteNativeAdmitted() const { if (admitted) admitted(); }
private:
  const std::function<void()> admitted;
};

}  // namespace coworkerd
