#pragma once

#include "execution-grant.h"
#include <memory>
#include <mutex>
#include <optional>

namespace coworkerd {

// A single owned result between CONTROL preparation and its accepting loop.
// Neither endpoint contains a promise, capability, stream or CONTROL callback.
// The private RPC supplies notification; this record supplies ownership.
class ExecutionGrantHandoff {
public:
  enum class Published { ACCEPTED, CANCELLED, ALREADY_SETTLED, NO_MEMORY };
  struct Delivery {
    ExecutionGrant grant;
    std::unique_ptr<NativeExecutionByteCredit> memory;
  };
private:
  enum class Phase { WAITING, READY, TAKEN, CANCELLED };
  struct State {
    State(std::shared_ptr<NativeExecutionByteBudget> budget,
        std::shared_ptr<NativeExecutionByteCredit> memory)
        : budget(std::move(budget)), memory(std::move(memory)) {}
    std::mutex mutex;
    Phase phase = Phase::WAITING;
    std::optional<Delivery> delivery;
    const std::shared_ptr<NativeExecutionByteBudget> budget;
    const std::shared_ptr<NativeExecutionByteCredit> memory;
  };
public:
  static constexpr uint64_t RECORD_BYTES = sizeof(State);
  // A placement attempt already has a ticketed mailbox. It needs the
  // same charge for the queued grant, without a second waiting receiver.
  static std::unique_ptr<NativeExecutionByteCredit> chargeDelivery(
      const std::shared_ptr<NativeExecutionByteBudget>& budget, const ExecutionGrant& grant) {
    uint64_t bytes = sizeof(Delivery);
    for (const auto* text: {&grant.invocationId, &grant.processId,
        &grant.definitionHash, &grant.descriptor}) {
      KJ_REQUIRE(text->capacity() < UINT64_MAX - bytes, "grant handoff size overflow");
      bytes += text->capacity() + 1;
    }
    // Charge even a shared definition while queued. A grant can be its
    // last owner after an eviction, including across a version switch.
    if (auto* durable = std::get_if<DurableOpen>(&grant.load)) {
      bytes += durable->key.capacity() + 1;
      if (const auto& definition = durable->fallback.definition)
        bytes += definition->capacity() + 1;
    } else if (const auto& load = std::get<OrdinaryLoad>(grant.load); load.definition) {
      bytes += load.definition->capacity() + load.secrets.capacity() + load.route.capacity() + 3;
    }
    return std::make_unique<NativeExecutionByteCredit>(
        budget, NativeExecutionBytes::INGRESS, bytes);
  }

  class Sender {
  public:
    bool isWaiting() const {
      auto shared = state.lock();
      if (!shared) return false;
      std::lock_guard lock(shared->mutex);
      return shared->phase == Phase::WAITING;
    }
    // Failure consumes the grant too: reserved returns must settle even if the
    // receiver disappeared during preparation. Destruction is outside the lock.
    Published publish(ExecutionGrant grant) const {
      KJ_REQUIRE(!grant.direct, "CONTROL-local execution cannot cross owners");
      auto shared = state.lock();
      if (!shared) return Published::CANCELLED;
      auto memory = chargeDelivery(shared->budget, grant);
      std::lock_guard lock(shared->mutex);
      if (shared->phase == Phase::CANCELLED) return Published::CANCELLED;
      if (shared->phase != Phase::WAITING) return Published::ALREADY_SETTLED;
      if (!memory->isAcquired()) {
        shared->phase = Phase::CANCELLED;
        return Published::NO_MEMORY;
      }
      shared->delivery.emplace(Delivery{std::move(grant), std::move(memory)});
      shared->phase = Phase::READY;
      return Published::ACCEPTED;
    }
  private:
    friend class ExecutionGrantHandoff;
    Sender(std::weak_ptr<State> state, std::shared_ptr<NativeExecutionByteCredit> memory)
        : memory(std::move(memory)), state(std::move(state)) {}
    // A weak reference still retains its shared allocation/control block after
    // State destruction. Keep that charge until the weak endpoint also dies.
    std::shared_ptr<NativeExecutionByteCredit> memory;
    std::weak_ptr<State> state;
  };

  class Receiver {
  public:
    Receiver(Receiver&&) noexcept = default;
    Receiver& operator=(Receiver&& other) noexcept {
      if (this != &other) { cancel(); state = std::move(other.state); }
      return *this;
    }
    Receiver(const Receiver&) = delete;
    Receiver& operator=(const Receiver&) = delete;
    ~Receiver() { cancel(); }
    Sender sender() const { return Sender(state, state ? state->memory : nullptr); }
    std::optional<Delivery> take() {
      if (!state) return {};
      std::lock_guard lock(state->mutex);
      if (state->phase != Phase::READY) return {};
      auto result = std::move(state->delivery);
      state->delivery.reset();
      state->phase = Phase::TAKEN;
      return result;
    }
    void cancel() noexcept {
      if (!state) return;
      std::optional<Delivery> abandoned;
      {
        std::lock_guard lock(state->mutex);
        if (state->phase == Phase::TAKEN) return;
        state->phase = Phase::CANCELLED;
        abandoned = std::move(state->delivery);
        state->delivery.reset();
      }
      // Publishing budget/start returns may take their own channel locks.
      // Never release an unclaimed grant under the handoff mutex.
    }
  private:
    friend class ExecutionGrantHandoff;
    explicit Receiver(std::shared_ptr<State> state): state(std::move(state)) {}
    std::shared_ptr<State> state;
  };

  static std::optional<Receiver> reserve(std::shared_ptr<NativeExecutionByteBudget> budget) {
    auto memory = std::make_shared<NativeExecutionByteCredit>(
        budget, NativeExecutionBytes::INGRESS, RECORD_BYTES);
    if (!memory->isAcquired()) return {};
    return Receiver(std::make_shared<State>(std::move(budget), std::move(memory)));
  }
};

}  // namespace coworkerd
