#pragma once

#include "execution-completions.h"

namespace coworkerd {

// A reserved, cumulative snapshot channel for one operation's distinct stages.
// Unlike a completion, consuming an intermediate update retains its reservation.
// One producer supplies monotonically increasing revisions and cumulative values
// (for example, response-ended remains set when backend-ended is later set).
// Slow consumers see the newest snapshot, never an unbounded history of events.
// No report may contain a capability, callback, pointer or borrowed storage.
template <typename Report>
class ExecutionProgress {
  static_assert(std::is_trivially_copyable_v<Report>);
  static_assert(std::is_nothrow_default_constructible_v<Report>);
  static_assert(std::is_nothrow_copy_assignable_v<Report>);
  static_assert(std::is_nothrow_copy_constructible_v<Report>);
  struct Entry {
    ExecutionReturnId id;
    std::unique_ptr<NativeExecutionByteCredit> credit;
    Report report{};
    uint64_t revision = 0;
    Entry* next = nullptr;
    bool queued = false, terminal = false;
  };
public:
  struct Update {
    ExecutionReturnId id;
    Report report;
    uint64_t revision;
    bool terminal;
  };
  static constexpr uint64_t RECORD_BYTES = sizeof(Entry) + sizeof(NativeExecutionByteCredit) + 256;

  explicit ExecutionProgress(std::shared_ptr<NativeExecutionByteBudget> memory): memory(std::move(memory)) {}
  ExecutionProgress(const ExecutionProgress&) = delete;
  ExecutionProgress& operator=(const ExecutionProgress&) = delete;

  std::optional<ExecutionReturnId> reserve(uint64_t sequence, uint64_t lease, uint64_t generation,
      uint64_t ownerBytes = 0) {
    if (ownerBytes > UINT64_MAX - RECORD_BYTES) return {};
    auto credit = std::make_unique<NativeExecutionByteCredit>(
        memory, NativeExecutionBytes::ATTEMPT, RECORD_BYTES + ownerBytes);
    if (!credit->isAcquired()) return {};
    auto entry = std::make_unique<Entry>();
    entry->credit = std::move(credit);
    std::lock_guard lock(mutex);
    KJ_REQUIRE(nextTicket != UINT64_MAX, "execution progress ticket exhausted");
    entry->id = {++nextTicket, sequence, lease, generation};
    const auto id = entry->id;
    entries.emplace(id.ticket, std::move(entry));
    return id;
  }

  // Rollback only before any publication. Consumed intermediate updates still
  // represent a live operation; a later terminal update must settle that record.
  bool withdraw(ExecutionReturnId id) {
    std::unique_ptr<Entry> removed;
    {
      std::lock_guard lock(mutex);
      auto found = entries.find(id.ticket);
      if (found == entries.end() || found->second->id != id || found->second->revision != 0) return false;
      removed = std::move(found->second);
      entries.erase(found);
    }
    return true;
  }

  // Publishes only into precharged storage. A queued record is overwritten, not
  // queued again; terminal publication seals it against stale or later writes.
  bool publish(ExecutionReturnId id, uint64_t revision, Report report, bool terminal = false) {
    std::lock_guard lock(mutex);
    auto found = entries.find(id.ticket);
    if (found == entries.end() || found->second->id != id) return false;
    auto& entry = *found->second;
    if (entry.terminal || revision <= entry.revision) return false;
    entry.report = report;
    entry.revision = revision;
    entry.terminal = terminal;
    if (!entry.queued) {
      entry.queued = true;
      if (tail != nullptr) tail->next = &entry;
      else head = &entry;
      tail = &entry;
    }
    return true;
  }

  // Only control consumes. An intermediate snapshot can immediately be queued
  // again by its producer, but retains the same ticket and charged storage.
  std::optional<Update> take() {
    std::unique_ptr<Entry> removed;
    std::optional<Update> result;
    {
      std::lock_guard lock(mutex);
      if (head == nullptr) return {};
      auto* entry = head;
      result.emplace(Update{entry->id, entry->report, entry->revision, entry->terminal});
      head = entry->next;
      if (head == nullptr) tail = nullptr;
      entry->next = nullptr;
      entry->queued = false;
      if (entry->terminal) {
        auto found = entries.find(entry->id.ticket);
        removed = std::move(found->second);
        entries.erase(found);
      }
    }
    return result;
  }

  size_t size() const { std::lock_guard lock(mutex); return entries.size(); }

private:
  const std::shared_ptr<NativeExecutionByteBudget> memory;
  mutable std::mutex mutex;
  uint64_t nextTicket = 0;
  std::map<uint64_t, std::unique_ptr<Entry>> entries;
  Entry* head = nullptr;
  Entry* tail = nullptr;
};

}  // namespace coworkerd
