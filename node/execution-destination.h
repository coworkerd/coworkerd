#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

namespace coworkerd {
class DurableParentControl;

// A generation's published dial target. Readers own only immutable values and
// an atomic retirement bit, never the ProcessGeneration or its KJ transport.
// A successor always publishes a new instance; an old grant cannot follow it.
class ExecutionDestination final {
public:
  ExecutionDestination(std::string processId, uint64_t generation, std::string address,
      std::shared_ptr<DurableParentControl> durableControl = {})
      : processId(std::move(processId)), generation(generation), address(std::move(address)),
        identity(this->processId + ":" + std::to_string(generation)), durableControl(std::move(durableControl)) {}

  const std::string processId;
  const uint64_t generation;
  const std::string address;
  const std::string identity;
  // A durable generation's synchronized value queue, never its parent socket
  // or CONTROL capability table. Its identity cannot change under a grant.
  const std::shared_ptr<DurableParentControl> durableControl;

  // Called by the control owner before rotation, death, or teardown. Retirement
  // is irreversible. Existing submitted work still uses its receipt protocol;
  // this flag must never turn a possibly submitted operation into a safe retry.
  void retire() noexcept { retired.store(true, std::memory_order_release); }
  bool isRetired() const noexcept { return retired.load(std::memory_order_acquire); }

private:
  std::atomic<bool> retired{false};
};

}  // namespace coworkerd
