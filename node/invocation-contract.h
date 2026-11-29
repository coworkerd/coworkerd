#pragma once

#include <algorithm>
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

struct InvocationBudget {
  uint32_t subrequestLimit, remaining;
  uint32_t d1Limit, d1Remaining;

  InvocationBudget(uint32_t subrequestLimit, uint32_t d1Limit)
      : subrequestLimit(subrequestLimit), remaining(subrequestLimit), d1Limit(d1Limit), d1Remaining(d1Limit) {}

  BudgetDebit debit(bool database, bool countSubrequest = true) {
    if (database && d1Remaining == 0) return BudgetDebit::d1Exhausted;
    if (countSubrequest) {
      if (remaining == 0) return BudgetDebit::subrequestsExhausted;
      --remaining;
    }
    if (database) --d1Remaining;
    return BudgetDebit::charged;
  }

  void refill() {
    remaining = subrequestLimit;
    d1Remaining = d1Limit;
  }
};

struct TenantAdmissionCounts {
  uint32_t roots = 0, nested = 0;
  uint64_t rootRejections = 0, nestedRejections = 0;
  uint64_t rootBusyRejections = 0, nestedBusyRejections = 0;
  uint32_t& active(bool root) { return root ? roots : nested; }
  uint32_t active(bool root) const { return root ? roots : nested; }
  uint32_t borrowed(bool root, uint32_t limit) const {
    const auto count = active(root);
    return limit != 0 && count > limit ? count - limit : 0;
  }
  bool empty() const { return roots == 0 && nested == 0 && rootRejections == 0 && nestedRejections == 0; }
};

enum class TenantAdmission { Allowed, Borrowed, Refused };
inline TenantAdmission tenantAdmission(uint32_t count, uint32_t limit, bool reserved, uint32_t nodeRoots,
    uint32_t nodeNested, uint32_t nodeLimit, uint32_t borrowBelowPercent) {
  if (limit == 0 || reserved || count < limit) return TenantAdmission::Allowed;
  // Use the same shared occupancy as the node-wide placement guard. Compare before reserving without rounding.
  if ((uint64_t{nodeRoots} + nodeNested) * 100 < uint64_t{nodeLimit} * borrowBelowPercent)
    return TenantAdmission::Borrowed;
  return TenantAdmission::Refused;
}

enum class PreExecutionRefusal { NONE, CAPACITY, STORAGE_CLOSE_UNCONFIRMED, UNAVAILABLE };

struct DurableStartRefusal {
  uint32_t status;
  const char* code;
  const char* reason;
  bool notExecuted;
  bool retryable;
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
  return {503, "RESULT_UNCERTAIN", "execution result uncertain", false, false};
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
