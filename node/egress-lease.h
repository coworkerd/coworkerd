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

}  // namespace coworkerd
