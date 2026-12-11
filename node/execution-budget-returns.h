#pragma once

#include "execution-completions.h"
#include <string>
#include <utility>

namespace coworkerd {

// Control owns invocation names and the lease table. A transport gets only a
// move-only sender and its identity. Destroying its budget capability publishes
// into space reserved before the grant; it never calls back into control state.
class ExecutionBudgetReturns {
  struct Report {};
  using Queue = ExecutionCompletions<Report>;
  struct Pending { ExecutionReturnId id; std::string invocation; };
public:
  class Token {
  public:
    Token(Token&& other) noexcept: queue(std::move(other.queue)), id(other.id) {}
    Token& operator=(Token&& other) noexcept {
      if (this != &other) { release(); queue = std::move(other.queue); id = other.id; }
      return *this;
    }
    Token(const Token&) = delete;
    Token& operator=(const Token&) = delete;
    ~Token() noexcept { release(); }

    bool release() noexcept {
      auto owner = std::move(queue);
      return owner && owner->publish(id, {});
    }
    ExecutionReturnId identity() const { return id; }
  private:
    friend class ExecutionBudgetReturns;
    Token(std::shared_ptr<Queue> queue, ExecutionReturnId id): queue(std::move(queue)), id(id) {}
    std::shared_ptr<Queue> queue;
    ExecutionReturnId id;
  };
  struct Returned { ExecutionReturnId id; std::string invocation; };
  // Pending's string, map node and allocator overhead are charged alongside the
  // queue record. Only reserve()/take() touch this control-owned map.
  static constexpr uint64_t OWNER_BYTES = sizeof(Pending) + 256;
  static constexpr uint64_t RECORD_BYTES = Queue::RECORD_BYTES + OWNER_BYTES;

  explicit ExecutionBudgetReturns(std::shared_ptr<NativeExecutionByteBudget> memory)
      : queue(std::make_shared<Queue>(std::move(memory))) {}
  ExecutionBudgetReturns(const ExecutionBudgetReturns&) = delete;
  ExecutionBudgetReturns& operator=(const ExecutionBudgetReturns&) = delete;

  std::optional<Token> reserve(const std::string& invocation, uint64_t sequence,
      uint64_t lease, uint64_t generation) {
    if (invocation.size() >= UINT64_MAX - OWNER_BYTES) return {};
    auto id = queue->reserve(sequence, lease, generation, OWNER_BYTES + invocation.size() + 1);
    if (!id) return {};
    try {
      pending.emplace(id->ticket, Pending{*id, invocation});
    } catch (...) {
      queue->withdraw(*id);
      throw;
    }
    return Token(queue, *id);
  }

  std::optional<Returned> take() {
    auto report = queue->take();
    if (!report) return {};
    const auto found = pending.find(report->id.ticket);
    KJ_ASSERT(found != pending.end() && found->second.id == report->id);
    auto invocation = std::move(found->second.invocation);
    pending.erase(found);
    return Returned{report->id, std::move(invocation)};
  }
  size_t size() const { return pending.size(); }
private:
  const std::shared_ptr<Queue> queue;
  std::map<uint64_t, Pending> pending;
};

}  // namespace coworkerd
