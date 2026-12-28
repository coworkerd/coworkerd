#pragma once

#include "egress.h"
#include "invocation-leases.h"

namespace coworkerd {

// A durable event can retain its budget record after its deadline without
// authorizing another policy invocation. An ordinary held socket stays active.
inline EgressDebit debitEgressEvent(const EgressInvocation& invocation, InvocationLeaseState* lease,
    bool attached, bool unavailable, double now, const EnqueuedDebit* submitted = nullptr) {
  if (invocation.actorOwned || (lease && !lease->matchesExecution(invocation.execution)))
    return EgressDebit::unknownSource;
  if (!lease || !lease->hasActiveBudget(now) || (attached && invocation.durable && !lease->live(now)) ||
      (lease->requestLease && lease->requestLease->isClosed())) {
    return invocation.durable && !attached ? EgressDebit::charged : EgressDebit::expired;
  }
  if (unavailable) return EgressDebit::outboundUnavailable;
  if (submitted) {
    const auto decision = submitted->take(lease->budget.account.get(), false);
    if (!decision) return EgressDebit::expired;
    return decision->result == BudgetDebit::charged ? EgressDebit::charged : EgressDebit::exhausted;
  }
  return lease->budget.debit(false) == BudgetDebit::subrequestsExhausted
      ? EgressDebit::exhausted : EgressDebit::charged;
}

struct OutboundDeadlines {
  double preparation;
  double headers;
};

inline OutboundDeadlines outboundDeadlines(const EgressInvocation& invocation,
    const InvocationLeaseState& parent, double now, double preparationLimitMs, double egressDeadline) {
  auto headers = egressDeadline;
  // An actor operation and an ordinary held socket have their own operation
  // lifetime. A fixed event or draining request still bounds event-owned work.
  if (!invocation.actorOwned && (invocation.durable || !parent.held)) {
    const auto callerDeadline = parent.requestLease
        ? now + parent.requestLease->remainingMs() : parent.expiresAtMonotonicMs;
    headers = std::min(headers, callerDeadline);
  }
  return {std::min(headers, now + preparationLimitMs), headers};
}

// Answered-event work belongs to the actor, but a live governing event still
// pays for its fetch. The returned root budget is immutable admission evidence.
inline EgressCharge debitEgressActor(const EgressInvocation& invocation, InvocationLeaseState* lease,
    bool attached, bool unavailable, double now, std::optional<InvocationBudget> rootBudget) {
  if (!invocation.actorOwned || !invocation.durable ||
      (lease && !lease->matchesExecution(invocation.execution))) return EgressDebit::unknownSource;
  if (unavailable || (attached && !rootBudget)) return EgressDebit::outboundUnavailable;
  if (lease && lease->live(now) && (!lease->requestLease || !lease->requestLease->isClosed())) {
    if (lease->budget.debit(false) == BudgetDebit::subrequestsExhausted) return EgressDebit::exhausted;
  } else if (attached && rootBudget->debit(false) == BudgetDebit::subrequestsExhausted) {
    return EgressDebit::exhausted;
  }
  return {EgressDebit::charged, attached ? rootBudget : std::nullopt};
}

}  // namespace coworkerd
