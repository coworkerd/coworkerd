import assert from 'node:assert/strict';

// Test-side counterpart of node/peer-session-budget.h. Keep forwarding-loop
// fixed costs here so descriptor-limit fixtures change together with the node.
// Include one Binding listener per loop, as well as ingress/peer listeners,
// CONTROL socketpairs, and event-loop/wake descriptors.
export function forwardingFixedDescriptors(loops) {
  assert.ok(Number.isInteger(loops) && loops >= 0 && loops <= 16);
  return loops === 0 ? 0 : 2 * (loops - 1) + 2 * loops + loops + 4 * loops;
}
