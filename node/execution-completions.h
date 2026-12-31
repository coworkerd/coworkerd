#pragma once

#include "native-resource-plan.h"
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>

namespace coworkerd {

struct ExecutionReturnId {
  uint64_t ticket, invocationSequence, leaseGeneration, processGeneration;
  bool operator==(const ExecutionReturnId&) const = default;
};

// One control owner reserves before issuing each grant. Forwarding owners only
// publish into those existing records; even when every byte is reserved and the
// control loop is paused, reporting needs no allocation or additional capacity.
// Report must contain bounded values, never a capability, callback or borrowed
// buffer. The ready list is intrusive so publishing cannot grow a second queue.
template <typename Report>
class ExecutionCompletions {
  static_assert(std::is_trivially_copyable_v<Report>);
  static_assert(std::is_nothrow_default_constructible_v<Report>);
  static_assert(std::is_nothrow_copy_assignable_v<Report>);
  static_assert(std::is_nothrow_copy_constructible_v<Report>);
  struct Entry {
    ExecutionReturnId id;
    std::unique_ptr<NativeExecutionByteCredit> credit;
    // Copied before publication, moved out by CONTROL. Producers only see id.
    std::string invocation;
    Report report{};
    Entry* next = nullptr;
    bool ready = false;
  };
public:
  struct Completion { ExecutionReturnId id; Report report; std::string invocation; };
  static constexpr uint64_t RECORD_BYTES = sizeof(Entry) + sizeof(NativeExecutionByteCredit);

  explicit ExecutionCompletions(std::shared_ptr<NativeExecutionByteBudget> memory)
      : memory(std::move(memory)) {}
  ExecutionCompletions(const ExecutionCompletions&) = delete;
  ExecutionCompletions& operator=(const ExecutionCompletions&) = delete;

  std::optional<ExecutionReturnId> reserve(uint64_t sequence, uint64_t lease, uint64_t generation,
      uint64_t ownerBytes = 0, std::string_view invocation = {}) {
    if (ownerBytes > UINT64_MAX - RECORD_BYTES) return {};
    auto bytes = RECORD_BYTES + ownerBytes;
    if (!invocation.empty()) {
      if (invocation.size() >= UINT64_MAX - bytes) return {};
      bytes += invocation.size() + 1;
    }
    auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::ATTEMPT, bytes);
    if (!credit->isAcquired()) return {};
    auto entry = std::make_unique<Entry>();
    entry->credit = std::move(credit);
    entry->invocation = invocation;
    std::lock_guard lock(mutex);
    KJ_REQUIRE(nextTicket != UINT64_MAX, "execution completion ticket exhausted");
    entry->id = {++nextTicket, sequence, lease, generation};
    const auto id = entry->id;
    pending.emplace(id.ticket, std::move(entry));
    return id;
  }

  // Roll back an issuance that failed before its sender escaped. Never discard
  // a published result: a consumer must still account for that operation.
  bool withdraw(ExecutionReturnId id) {
    std::unique_ptr<Entry> entry;
    {
      std::lock_guard lock(mutex);
      const auto found = pending.find(id.ticket);
      if (found == pending.end() || found->second->id != id || found->second->ready) return false;
      entry = std::move(found->second);
      pending.erase(found);
    }
    return true;
  }

  // A duplicate/stale report cannot replace a result or settle a new operation.
  // The mutex only protects fixed local bookkeeping, never a wait for an owner.
  bool publish(ExecutionReturnId id, Report report) {
    std::lock_guard lock(mutex);
    const auto found = pending.find(id.ticket);
    if (found == pending.end()) return false;
    auto& entry = *found->second;
    if (entry.id != id || entry.ready) return false;
    entry.report = report;
    entry.ready = true;
    if (tail != nullptr) tail->next = &entry;
    else head = &entry;
    tail = &entry;
    return true;
  }

  // Only the control loop consumes and applies accounting effects. The reserved
  // metadata charge is released here, independently of the admission credit it
  // will settle. Callers must drain all grants before destroying the mailbox.
  std::optional<Completion> take() {
    std::unique_ptr<Entry> entry;
    {
      std::lock_guard lock(mutex);
      if (head == nullptr) return {};
      const auto found = pending.find(head->id.ticket);
      entry = std::move(found->second);
      pending.erase(found);
      head = entry->next;
      if (head == nullptr) tail = nullptr;
    }
    return Completion{entry->id, entry->report, std::move(entry->invocation)};
  }

  size_t size() const { std::lock_guard lock(mutex); return pending.size(); }

private:
  const std::shared_ptr<NativeExecutionByteBudget> memory;
  mutable std::mutex mutex;
  uint64_t nextTicket = 0;
  std::map<uint64_t, std::unique_ptr<Entry>> pending;
  Entry* head = nullptr;
  Entry* tail = nullptr;
};

}  // namespace coworkerd
