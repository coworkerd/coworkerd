import { monitorEventLoopDelay } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';

async function waitUntil(target) {
  for (let remaining = target - performance.now(); remaining > 0; remaining = target - performance.now()) {
    await delay(Math.ceil(remaining));
  }
}

export async function scheduleWindows(rounds, intervalMs, run) {
  const histogram = monitorEventLoopDelay({ resolution: 20 });
  histogram.enable();
  const start = performance.now();
  try {
    const windows = await Promise.all(Array.from({ length: rounds }, async (_, index) => {
      const plannedMs = index * intervalMs;
      const deadlineMs = plannedMs + intervalMs;
      await waitUntil(start + plannedMs);
      const timerMs = performance.now() - start;
      if (timerMs >= deadlineMs) {
        return { round: index + 1, plannedMs, deadlineMs, timerMs, samples: [],
          scheduleFailures: ['timer missed the dispatch window'] };
      }
      let result;
      try {
        result = await run(index, start);
      } catch (error) {
        return { round: index + 1, plannedMs, deadlineMs, timerMs, samples: [], scheduleFailures: [],
          failures: [`window execution failed: ${error.message}`] };
      }
      const scheduleFailures = [];
      if (result.samples.some(sample => sample.dispatchMs >= deadlineMs)) {
        scheduleFailures.push('a PUT was dispatched after the window');
      }
      if (result.putsSettledMs >= deadlineMs) scheduleFailures.push('PUT completion observed after the window');
      if (result.primaryCheckFinishedMs >= deadlineMs) scheduleFailures.push('primary verification finished after the window');
      return { round: index + 1, plannedMs, deadlineMs, timerMs, ...result, scheduleFailures };
    }));
    await waitUntil(start + rounds * intervalMs);
    return { windows, eventLoopDelayMaxMs: histogram.max / 1e6 };
  } finally {
    histogram.disable();
  }
}
