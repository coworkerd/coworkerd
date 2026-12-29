import assert from 'node:assert/strict';

// Test-side counterpart of node/peer-session-budget.h. Keep forwarding-loop
// fixed costs here so descriptor-limit fixtures change together with the node.
// Include one Binding listener per loop, as well as ingress/peer listeners,
// CONTROL socketpairs, and event-loop/wake descriptors. Each fixture runs
// inside Linux and reserves one TCP port each for ingress and the peer server.
export function forwardingFixedDescriptors(loops) {
  assert.ok(Number.isInteger(loops) && loops >= 0 && loops <= 16);
  const portReservations = 2;
  return portReservations + (loops === 0 ? 0 : 2 * (loops - 1) + 2 * loops + loops + 4 * loops);
}

// The process pool reserves one share for each configured child. Durable
// writers also own both ends of a wake pipe. Ingress keeps its own margin.
export function fixedNodeDescriptors(loops, { count, quarantineProcesses = 0, durableProcesses = 0 }) {
  const pool = 256 + 128 * (count + quarantineProcesses + durableProcesses) + 2 * durableProcesses;
  return pool + 256 + forwardingFixedDescriptors(loops);
}
