#pragma once

#include <algorithm>
#include <atomic>
#include <mutex>
#include <memory>
#include <optional>
#include <cstdint>
#include <iomanip>
#include <ostream>
#include <string>

namespace coworkerd {

inline std::ostream& exactDeadlinePrecision(std::ostream& out) { return out << std::setprecision(17); }

inline double remainingLeaseMs(double deadline, double now) {
  const auto remaining = deadline - now;
  return remaining > 0 ? remaining : 0;
}

inline bool presentsLease(double value, double deadline, double originallyPresented) {
  return value == (originallyPresented > 0 ? originallyPresented : deadline);
}

struct InheritedLease {
  double deadline;
  const std::string& ingressServerId;
};

template<class Parent>
InheritedLease inheritLease(const Parent& parent) {
  return {parent.expiresAtMonotonicMs, parent.ingressServerId};
}

inline std::string invocationName(const std::string& node, const std::string& epoch, const char* kind,
    uint64_t sequence) {
  return node + "." + epoch + kind + std::to_string(sequence);
}

enum class BudgetDebit { charged, subrequestsExhausted, d1Exhausted };

// Both counters must change together. A failed D1 reservation never spends
// a subrequest, even if a message starts concurrently.
struct ExecutionBalance {
  uint32_t subrequests, d1;
  BudgetDebit debit(bool database, bool count) {
    if (database && d1 == 0) return BudgetDebit::d1Exhausted;
    if (count && subrequests == 0) return BudgetDebit::subrequestsExhausted;
    if (count) --subrequests;
    if (database) --d1;
    return BudgetDebit::charged;
  }
};

struct ExecutionDebit {
  BudgetDebit result;
  uint32_t remaining;
};

// One account per live endpoint. Publication, reservation and cancellation
// only touch this endpoint's counters. No callbacks, allocation or I/O under
// this lock. Ordinary HTTP without a shared endpoint keeps its inline budget.
class ExecutionAccount {
public:
  ExecutionAccount(ExecutionBalance limits, ExecutionBalance initial)
      : limits(limits), current(initial) {}
  ExecutionBalance balance() const {
    std::lock_guard lock(mutex);
    return window == published.load(std::memory_order_relaxed) ? current : limits;
  }

  // The accepting loop is the only publisher. It never waits on a lock
  // held by CONTROL. No per-message allocation, and an echo-only connection
  // never enters the counters below. Consumers linearize at their load.
  void onMessage() {
    published.store(published.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
  }

  ExecutionDebit debit(bool database, bool count = true) {
    std::lock_guard lock(mutex);
    refresh();
    return {current.debit(database, count), current.subrequests};
  }

private:
  friend class EnqueuedDebit;
  const ExecutionBalance limits;
  std::atomic<uint64_t> published{0};
  mutable std::mutex mutex;
  uint64_t window = 0;
  ExecutionBalance current;

  void refresh() {
    const auto latest = published.load(std::memory_order_relaxed);
    if (window != latest) {
      current = limits;
      window = latest;
    }
  }

  ExecutionDebit reserve(bool database, uint64_t& at) {
    std::lock_guard lock(mutex);
    refresh();
    at = window;
    return {current.debit(database, true), current.subrequests};
  }

  void release(bool database, uint64_t at) {
    std::lock_guard lock(mutex);
    if (at != published.load(std::memory_order_relaxed)) return;
    ++current.subrequests;
    if (database) ++current.d1;
  }
};

// Reserve at submission, commit exactly once at the original admission
// point. Dropping an unclaimed ticket releases its reservation. A late
// refusal can never credit a later message, even if both balances match.
class EnqueuedDebit {
public:
  EnqueuedDebit(std::shared_ptr<ExecutionAccount> account, bool database)
      : account(std::move(account)), database(database), decision(this->account->reserve(database, window)) {}
  EnqueuedDebit(const EnqueuedDebit&) = delete;
  EnqueuedDebit& operator=(const EnqueuedDebit&) = delete;
  ~EnqueuedDebit() { cancel(); }

  std::optional<ExecutionDebit> take(const ExecutionAccount* expected, bool isDatabase) const {
    if (account.get() != expected || database != isDatabase || settled) return {};
    settled = true;  // CONTROL is the single consumer.
    return decision;
  }

  void cancel() const {
    if (settled) return;
    settled = true;
    if (decision.result == BudgetDebit::charged) account->release(database, window);
  }

private:
  std::shared_ptr<ExecutionAccount> account;
  uint64_t window = 0;
  bool database;
  ExecutionDebit decision;
  mutable bool settled = false;
};

struct InvocationBudget {
  uint32_t subrequestLimit, remaining;
  uint32_t d1Limit, d1Remaining;
  std::shared_ptr<ExecutionAccount> account;

  ExecutionBalance balance() const {
    return account ? account->balance() : ExecutionBalance{remaining, d1Remaining};
  }
  std::shared_ptr<ExecutionAccount> share() {
    if (!account) account = std::make_shared<ExecutionAccount>(ExecutionBalance{subrequestLimit, d1Limit}, balance());
    return account;
  }

  InvocationBudget(uint32_t subrequestLimit, uint32_t d1Limit)
      : subrequestLimit(subrequestLimit), remaining(subrequestLimit), d1Limit(d1Limit), d1Remaining(d1Limit) {}

  BudgetDebit debit(bool database, bool countSubrequest = true) {
    if (account) return account->debit(database, countSubrequest).result;
    ExecutionBalance next{remaining, d1Remaining};
    auto result = next.debit(database, countSubrequest);
    remaining = next.subrequests;
    d1Remaining = next.d1;
    return result;
  }

  void refill() {
    // For shared accounts a delayed progress notification only advances
    // lease and log cursors. The publisher already refilled the account.
    if (account) return;
    remaining = subrequestLimit;
    d1Remaining = d1Limit;
  }
};

enum class PreExecutionRefusal {
  NONE, CAPACITY, STORAGE_CLOSE_UNCONFIRMED, UNAVAILABLE, RETIRING, LEASE_EXPIRED,
  LOAD_PACKAGE_UNAVAILABLE, LOAD_EVALUATION_FAILED, LOAD_LIMIT_EXCEEDED, WAL_UNAVAILABLE, INVALID_DURABLE_ROUTE
};

struct DurableStartRefusal {
  uint32_t status;
  const char* code;
  const char* reason;
  bool notExecuted;
  bool retryable;
  const char* category = "";
};

inline constexpr DurableStartRefusal durableStartRefusalContract(PreExecutionRefusal refusal) {
  if (refusal == PreExecutionRefusal::STORAGE_CLOSE_UNCONFIRMED) {
    return {503, "DO_UNAVAILABLE",
        "The previous storage connection did not confirm close. The object is unavailable in this process generation.",
        true, true};
  }
  if (refusal == PreExecutionRefusal::CAPACITY) {
    return {503, "OVERLOADED",
        "The durable process refused the call before it started. The operation did not execute and can be retried.",
        true, true};
  }
  if (refusal == PreExecutionRefusal::UNAVAILABLE) {
    return {503, "DO_UNAVAILABLE", "The durable execution owner was unavailable before the operation started.",
        true, true};
  }
  if (refusal == PreExecutionRefusal::RETIRING) {
    return {503, "DO_UNAVAILABLE", "The process generation is retiring. The operation did not execute.", true, true};
  }
  if (refusal == PreExecutionRefusal::LEASE_EXPIRED) {
    return {503, "LEASE_EXPIRED", "The durable routing lease expired before the operation started.", true, false};
  }
  if (refusal == PreExecutionRefusal::LOAD_PACKAGE_UNAVAILABLE) {
    return {503, "LOAD_FAILED", "The Worker code package could not be fetched or verified.",
        true, true, "package-unavailable"};
  }
  if (refusal == PreExecutionRefusal::LOAD_EVALUATION_FAILED) {
    return {503, "LOAD_FAILED", "The Worker could not be loaded or its Durable Object class was missing.",
        true, false, "evaluation"};
  }
  if (refusal == PreExecutionRefusal::LOAD_LIMIT_EXCEEDED) {
    return {503, "LOAD_FAILED", "The Worker exceeded its resource limit while loading.",
        true, false, "limit"};
  }
  if (refusal == PreExecutionRefusal::WAL_UNAVAILABLE) {
    return {503, "DO_UNAVAILABLE", "The durable WAL channel was unavailable before the operation started.",
        true, true};
  }
  if (refusal == PreExecutionRefusal::INVALID_DURABLE_ROUTE) {
    return {503, "DO_UNAVAILABLE", "The durable routing descriptor did not match the selected object.",
        true, false};
  }
  return {503, "RESULT_UNCERTAIN", "execution result uncertain", false, false};
}

// An alarm answer that counts against the alarm's retries: its handler failed, or the Worker's own code cannot be
// loaded (evaluation, limit). A code package that could not be fetched or verified, like every other refusal before
// the handler, counts against nothing.
inline bool alarmAnswerFailed(uint32_t status, const std::string& code, const std::string& category) {
  if (status == 500 && code == "EXECUTION_FAILED") return true;
  return code == "LOAD_FAILED" && (category == "evaluation" || category == "limit");
}

// A Durable Object call nothing was sent for: SECRET_UNAVAILABLE when the node's secret dictionary could not take
// its values -- the code its admission gives when the values do not fit, whichever of the two finds it -- and
// DO_UNAVAILABLE when the durable process is not ready.
inline const char* durableNotSentCode(bool secretDictionary) {
  return secretDictionary ? "SECRET_UNAVAILABLE" : "DO_UNAVAILABLE";
}

// The persistent threaded owner must reserve and validate its own alarm token.
inline bool acceptsForwardedAlarm(uint64_t alarmAtUnixMs) {
  return alarmAtUnixMs == 0;
}

}  // namespace coworkerd
