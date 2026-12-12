#pragma once

#include "execution-completions.h"
#include <atomic>

namespace coworkerd {

// CONTROL publishes the upgrade decision for this exact grant. Transport
// readers hold only this synchronized value, never a ProcessCall or callback.
// Clearing the bit preserves the existing managed-socket handoff behavior.
class ExecutionClientState final {
public:
  static std::shared_ptr<ExecutionClientState> reserve(
      std::shared_ptr<NativeExecutionByteBudget> memory, ExecutionReturnId identity) {
    auto credit = std::make_unique<NativeExecutionByteCredit>(
        std::move(memory), NativeExecutionBytes::ATTEMPT, recordBytes());
    if (!credit->isAcquired()) return {};
    return std::shared_ptr<ExecutionClientState>(new ExecutionClientState(identity, std::move(credit)));
  }
  static constexpr uint64_t recordBytes() {
    // Shared control block, allocation overhead, and the transport-local
    // NativeExecutionLifetime/control block. All readers retain this charge.
    return sizeof(ExecutionClientState) + sizeof(NativeExecutionByteCredit) + 256;
  }
  ExecutionReturnId identity() const { return id; }
  enum class HttpOwner { RECEIVING, CANCELLED, CONTROL };
  // Exactly one side wins the upgrade/cancellation race. This is only the
  // ownership of an already-open HTTP execution, never another admission.
  bool handoffHttpToControl() const noexcept {
    auto expected = HttpOwner::RECEIVING;
    return httpOwner.compare_exchange_strong(expected, HttpOwner::CONTROL, std::memory_order_acq_rel);
  }
  HttpOwner withdrawReceivingHttp() const noexcept {
    auto expected = HttpOwner::RECEIVING;
    if (httpOwner.compare_exchange_strong(expected, HttpOwner::CANCELLED, std::memory_order_acq_rel))
      return HttpOwner::CANCELLED;
    return expected;
  }
  bool controlOwnsHttp() const noexcept { return httpOwner.load(std::memory_order_acquire) == HttpOwner::CONTROL; }
  void setWebSocketUpgraded(bool value) noexcept { upgraded.store(value, std::memory_order_release); }
  bool isWebSocketUpgraded() const noexcept { return upgraded.load(std::memory_order_acquire); }
private:
  ExecutionClientState(ExecutionReturnId id, std::unique_ptr<NativeExecutionByteCredit> credit)
      : id(id), credit(std::move(credit)) {}
  const ExecutionReturnId id;
  const std::unique_ptr<NativeExecutionByteCredit> credit;
  std::atomic<bool> upgraded{false};
  mutable std::atomic<HttpOwner> httpOwner{HttpOwner::RECEIVING};
};

}  // namespace coworkerd
