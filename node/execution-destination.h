#pragma once

#include "native-session-idle.h"
#include <atomic>
#include <cstdint>
#include <string>
#include <utility>

namespace coworkerd {

// A generation's published dial target. Readers own only immutable values and
// an atomic retirement bit, never the ProcessGeneration or its KJ transport.
// A successor always publishes a new instance; an old grant cannot follow it.
class ExecutionDestination final {
public:
  ExecutionDestination(std::string processId, uint64_t generation, std::string address)
      : processId(std::move(processId)), generation(generation), address(std::move(address)),
        identity(this->processId + ":" + std::to_string(generation)) {}

  const std::string processId;
  const uint64_t generation;
  const std::string address;
  const std::string identity;
  const std::shared_ptr<NativeSessionIdleBudget> idleSessions = std::make_shared<NativeSessionIdleBudget>();

  // Called by the control owner before rotation, death, or teardown. Retirement
  // is irreversible. Existing submitted work still uses its receipt protocol;
  // this flag must never turn a possibly submitted operation into a safe retry.
  void retire() noexcept { retired.store(true, std::memory_order_release); }
  bool isRetired() const noexcept { return retired.load(std::memory_order_acquire); }

private:
  std::atomic<bool> retired{false};
};

}  // namespace coworkerd
