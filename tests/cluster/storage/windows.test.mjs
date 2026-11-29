import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { scheduleWindows } from './windows.mjs';

test('slow verification cannot delay the next PUT window', async () => {
  const secondRound = Promise.withResolvers();
  const { windows } = await scheduleWindows(2, 150, async (index, start) => {
    const dispatchMs = performance.now() - start;
    if (index === 0) {
      await Promise.race([secondRound.promise, delay(500, undefined, { ref: false })]);
    } else {
      secondRound.resolve();
    }
    const finishedMs = performance.now() - start;
    return { samples: [{ dispatchMs, status: 200 }], putsSettledMs: dispatchMs, primaryCheckFinishedMs: finishedMs };
  });
  assert.equal(windows.length, 2);
  assert.equal(windows[0].samples[0].status, 200);
  assert.deepEqual(windows[0].scheduleFailures, ['primary verification finished after the window']);
  assert.deepEqual(windows[1].scheduleFailures, []);
  assert.ok(windows[1].samples[0].dispatchMs <= windows[0].primaryCheckFinishedMs);
});

test('a missed timer retains the window and sends no catch-up PUT', async () => {
  const called = [];
  const { windows } = await scheduleWindows(3, 150, (index, start) => {
    called.push(index);
    const dispatchMs = performance.now() - start;
    if (index === 0) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 360);
    const finishedMs = performance.now() - start;
    return { samples: [{ dispatchMs, status: 200 }], putsSettledMs: finishedMs, primaryCheckFinishedMs: finishedMs };
  });
  assert.equal(windows.length, 3);
  assert.equal(windows[0].samples[0].status, 200);
  assert.ok(windows[0].scheduleFailures.includes('PUT completion observed after the window'));
  assert.equal(windows[1].plannedMs, 150);
  assert.ok(windows[1].timerMs >= windows[1].deadlineMs);
  assert.deepEqual(windows[1].samples, []);
  assert.deepEqual(windows[1].scheduleFailures, ['timer missed the dispatch window']);
  assert.ok(!called.includes(1));
});
