#pragma once

#include "egress.h"
#include "invocation-leases.h"

namespace coworkerd {

// An event can retain its budget record after its deadline. That retention
// never authorizes a new policy invocation under an expired event.
inline EgressDebit debitEgressEvent(const EgressInvocation& invocation, InvocationLeaseState* lease,
    bool attached, bool unavailable, double now) {
  if (invocation.actorOwned || (lease && !lease->matchesExecution(invocation.execution)))
    return EgressDebit::unknownSource;
  if (!lease || !lease->hasActiveBudget(now) || (attached && !lease->live(now)) ||
      (lease->requestLease && lease->requestLease->isClosed())) {
    return invocation.durable && !attached ? EgressDebit::charged : EgressDebit::expired;
  }
  if (unavailable) return EgressDebit::outboundUnavailable;
  return lease->budget.debit(false) == BudgetDebit::subrequestsExhausted
      ? EgressDebit::exhausted : EgressDebit::charged;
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
