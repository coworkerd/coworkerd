import assert from 'node:assert/strict';

// Test-side counterpart of node/peer-session-budget.h. Keep forwarding-loop
// fixed costs here so descriptor-limit fixtures change together with the node.
export function forwardingFixedDescriptors(loops) {
  assert.ok(Number.isInteger(loops) && loops >= 0 && loops <= 16);
  return loops === 0 ? 0 : 2 * (loops - 1) + 2 * loops + 4 * loops;
}
