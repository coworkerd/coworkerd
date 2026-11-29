import { monitorEventLoopDelay } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';

async function waitUntil(target, now, sleep) {
  for (let remaining = target - now(); remaining > 0; remaining = target - now()) {
    await sleep(Math.ceil(remaining));
  }
}

export async function scheduleWindows(rounds, intervalMs, run, { now = () => performance.now(), sleep = delay } = {}) {
  const histogram = monitorEventLoopDelay({ resolution: 20 });
  histogram.enable();
  const start = now();
  try {
    const windows = await Promise.all(Array.from({ length: rounds }, async (_, index) => {
      const plannedMs = index * intervalMs;
      const deadlineMs = plannedMs + intervalMs;
      await waitUntil(start + plannedMs, now, sleep);
      const timerMs = now() - start;
      if (timerMs >= deadlineMs) {
        return { round: index + 1, plannedMs, deadlineMs, timerMs, samples: [],
          scheduleFailures: ['timer missed the dispatch window'], targetFailures: [] };
      }
      let result;
      try {
        result = await run(index, start);
      } catch (error) {
        return { round: index + 1, plannedMs, deadlineMs, timerMs, samples: [], scheduleFailures: [], targetFailures: [],
          failures: [`window execution failed: ${error.message}`] };
      }
      const scheduleFailures = [];
      if (result.samples.some(({ dispatchMs }) => !Number.isFinite(dispatchMs) || dispatchMs < plannedMs || dispatchMs >= deadlineMs)) {
        scheduleFailures.push('a PUT has no dispatch within the window');
      }
      if (result.samples.some(({ dispatchMs, socketMs }) => dispatchMs + socketMs >= deadlineMs)) {
        scheduleFailures.push('a PUT acquired its socket after the dispatch window');
      }
      if (result.samples.some(({ agentQueued }) => agentQueued === true)) {
        scheduleFailures.push('a PUT waited in the HTTP Agent request queue');
      }
      if (result.samples.some(({ dispatchMs, sentMs }) => dispatchMs + sentMs >= deadlineMs)) {
        scheduleFailures.push('a PUT reached the socket after the dispatch window');
      }
      const targetFailures = [];
      if (result.putsSettledMs >= deadlineMs) targetFailures.push('PUT completion observed after the window');
      if (result.primaryCheckFinishedMs >= deadlineMs) targetFailures.push('primary verification finished after the window');
      return { round: index + 1, plannedMs, deadlineMs, timerMs, ...result, scheduleFailures, targetFailures };
    }));
    await waitUntil(start + rounds * intervalMs, now, sleep);
    return { windows, eventLoopDelayMaxMs: histogram.max / 1e6 };
  } finally {
    histogram.disable();
  }
}
