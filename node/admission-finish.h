#pragma once

#include <utility>

namespace coworkerd {

// Shared by AdmissionSlot and the ordering regression. All participants remain
// on the control loop. In particular, returning admission must not let new work
// overtake the old process/durable completion, and objectEnd may observe the
// returned credits. Repeated finish calls rely on each participant's idempotence.
template <typename Slot>
void finishAdmissionSlot(Slot& slot) {
  slot.decide(!slot.process || slot.process->dispatched);
  if (slot.closeLeaseOnFinish && slot.requestLease) slot.requestLease->close();
  if (slot.process) slot.process->finish();
  // Object activity stays with the transport and ends on teardown.
  auto activity = std::exchange(slot.objectActivity, {});
  slot.objectHold.finish();
  slot.credit.release();
  if (activity) slot.server->objectEnd(activity->key, activity->hops);
}

}  // namespace coworkerd
