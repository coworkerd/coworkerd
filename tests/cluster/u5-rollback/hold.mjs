import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { candidate } from './proof.mjs';

export const holdMs = 10 * 60 * 1000;

export async function reasons(cluster) {
  return Object.fromEntries(await Promise.all(cluster.nodes.map(async node => {
    assert.equal(cluster.versions[node], candidate, node + ' still on old release');
    const value = (await cluster.state(node)).durableLog?.compactionWait;
    assert.equal(typeof value, 'string', node + ' missing compactionWait');
    return [node, value];
  })));
}

export function holdState(messages, now, lastOld) {
  const values = Object.values(messages);
  assert.equal(values.length, 3);
  assert.ok(values.every(v => typeof v === 'string'));
  if (values.some(reason => reason.includes('(older version)'))) lastOld = now;
  return { lastOld, elapsedMs: Math.floor(now - lastOld),
    ready: now - lastOld >= holdMs && values.every(v => v === '') };
}

// Start a fresh ten minutes *after* the entire first roll and full readback.
// Any further sighting restarts the minute count. Also require the product's
// own monotonic gate to open on every node. No clock or policy substitutions.
export async function waitForCompaction(cluster, emit, keepOpen) {
  const start = performance.now();
  assert.ok(start >= cluster.lastReleaseStop);
  let lastOld = start, previous;
  for (;;) {
    const status = await reasons(cluster);
    const now = performance.now();
    const state = holdState(status, now, lastOld);
    lastOld = state.lastOld;
    const signature = JSON.stringify(status).replace(/\d{13}/g, 'deadline');
    if (state.ready || previous !== signature) {
      emit('compaction-gate', { status, ...state,
        sinceStopMs: Math.floor(now - cluster.lastReleaseStop) });
      previous = signature;
    }
    if (state.ready) return;
    assert.ok(now - start < 20 * 60 * 1000, 'compaction gate stayed closed');
    // Ordinary reads throughout the hold keep the snapshot source in
    // use. Record their actual times even if the product resumes mid-read.
    await keepOpen();
    await delay(3000);
  }
}
