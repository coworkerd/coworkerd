import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { storageCorrectness, summarizeBenchmark } from './benchmark.mjs';
import { scheduleWindows } from './windows.mjs';

const intervalMs = 6000;

function fakeClock() {
  let time = 0;
  let timers = [];
  return {
    now: () => time,
    sleep: ms => new Promise(resolve => timers.push({ at: time + ms, resolve })),
    async advanceTo(at) {
      assert.ok(at >= time);
      time = at;
      const ready = timers.filter(timer => timer.at <= at);
      timers = timers.filter(timer => timer.at > at);
      ready.forEach(timer => timer.resolve());
      await setImmediate();
    },
  };
}

function response(dispatchMs, putsSettledMs, primaryCheckFinishedMs = putsSettledMs) {
  return { samples: [{ writer: 0, dispatchMs, agentQueued: false, socketMs: 0, sentMs: 0,
    totalMs: putsSettledMs - dispatchMs, status: 200 }],
    putsSettledMs, primaryCheckFinishedMs };
}

function storageRecord(windows, failure) {
  return { groups: [{ name: 'create-alone', width: 1, rounds: windows.length, intervalMs, windows, failure }] };
}

test('late replies retain valid samples and fail only the completion target', async () => {
  const clock = fakeClock();
  const submitted = [];
  const run = scheduleWindows(2, intervalMs, async (index, start) => {
    const dispatchMs = clock.now() - start;
    submitted.push(dispatchMs);
    if (index === 0) {
      await clock.sleep(6500);
      return response(dispatchMs, clock.now() - start, clock.now() - start + 1);
    }
    return response(dispatchMs, dispatchMs + 2);
  }, clock);
  await clock.advanceTo(0);
  await clock.advanceTo(6000);
  assert.deepEqual(submitted, [0, 6000]);
  await clock.advanceTo(6500);
  await clock.advanceTo(12000);
  const { windows } = await run;

  assert.deepEqual(windows[0].scheduleFailures, []);
  assert.deepEqual(windows[0].targetFailures, [
    'PUT completion observed after the window', 'primary verification finished after the window',
  ]);
  assert.equal(windows[0].samples[0].totalMs, 6500);
  assert.deepEqual(windows[1].targetFailures, []);
  const report = summarizeBenchmark(storageRecord(windows));
  assert.equal(report.sampling.status, 'pass');
  assert.equal(report.correctness.status, 'pass');
  assert.equal(report.completionTarget.status, 'fail');
  const [group] = report.groups;
  assert.equal(group.validSamples, 2);
  assert.equal(group.onTimeResponses, 1);
  assert.equal(group.windowsMeetingTarget, 1);
  assert.equal(group.completionTarget.windowMs, 6000);
});

test('a missed dispatch window fails sampling and preserves the empty window', async () => {
  const clock = fakeClock();
  const submitted = [];
  const run = scheduleWindows(3, intervalMs, (index, start) => {
    const dispatchMs = clock.now() - start;
    submitted.push(index);
    return response(dispatchMs, dispatchMs + 1);
  }, clock);
  await clock.advanceTo(0);
  await clock.advanceTo(12001);
  await clock.advanceTo(18000);
  const { windows } = await run;

  assert.deepEqual(submitted, [0, 2]);
  assert.equal(windows.length, 3);
  assert.deepEqual(windows[1].samples, []);
  assert.deepEqual(windows[1].scheduleFailures, ['timer missed the dispatch window']);
  const report = summarizeBenchmark(storageRecord(windows));
  assert.equal(report.sampling.status, 'fail');
  assert.match(report.sampling.failures[0], /timer missed the dispatch window/);
  const [group] = report.groups;
  assert.equal(group.scheduledRequests, 3);
  assert.equal(group.validSamples, 2);
  assert.equal(report.completionTarget.status, 'incomplete');
});

test('a wrong read-back fails correctness despite on-time sampling and completion', async () => {
  const clock = fakeClock();
  const run = scheduleWindows(1, intervalMs, () => response(0, 1), clock);
  await clock.advanceTo(0);
  await clock.advanceTo(6000);
  const { windows } = await run;
  const s3 = storageRecord(windows, 'round 1: acknowledged ETag differed on read-back');
  const report = summarizeBenchmark(s3);

  assert.equal(report.sampling.status, 'pass');
  assert.equal(report.completionTarget.status, 'pass');
  assert.equal(report.correctness.status, 'fail');
  assert.deepEqual(report.correctness, storageCorrectness(s3));
  assert.match(report.correctness.failures[0], /acknowledged ETag/);
});

test('duplicate writer records fail sampling even when the record count matches', () => {
  const window = {
    ...response(0, 1),
    round: 1, plannedMs: 0, deadlineMs: intervalMs, scheduleFailures: [], targetFailures: [],
    samples: [{ writer: 0, dispatchMs: 0, status: 200, totalMs: 1 },
      { writer: 0, dispatchMs: 0, status: 412, totalMs: 1 }],
  };
  const s3 = { groups: [{ name: 'create-contended', width: 2, rounds: 1, intervalMs, windows: [window] }] };
  const report = summarizeBenchmark(s3);
  assert.match(report.sampling.failures[0], /each of 2 writers/);
  assert.equal(report.groups[0].validSamples, 0);
});

test('a queued PUT that acquires a socket after its window is invalid sampling', async () => {
  const clock = fakeClock();
  const run = scheduleWindows(1, intervalMs, () => {
    const result = response(0, 6501);
    result.samples[0].socketMs = 6500;
    return result;
  }, clock);
  await clock.advanceTo(0);
  await clock.advanceTo(6000);
  const { windows } = await run;
  const report = summarizeBenchmark(storageRecord(windows));
  assert.equal(report.sampling.status, 'fail');
  assert.equal(report.groups[0].validSamples, 0);
  assert.equal(report.groups[0].observedResponses, 1);
  assert.equal(report.completionTarget.status, 'fail');
});

test('Agent queuing invalidates an otherwise on-time request without dropping the response', async () => {
  const clock = fakeClock();
  const run = scheduleWindows(1, intervalMs, () => {
    const result = response(0, 10);
    Object.assign(result.samples[0], { agentQueued: true, socketMs: 5, sentMs: 6 });
    return result;
  }, clock);
  await clock.advanceTo(0);
  await clock.advanceTo(intervalMs);
  const report = summarizeBenchmark(storageRecord((await run).windows));
  assert.match(report.sampling.failures[0], /Agent request queue/);
  assert.equal(report.correctness.status, 'pass');
  assert.equal(report.groups[0].agentQueuedRequests, 1);
  assert.equal(report.groups[0].observedResponses, 1);
  assert.equal(report.groups[0].validSamples, 0);
});

test('a PUT handed to its socket after the deadline fails sampling', async () => {
  const clock = fakeClock();
  const run = scheduleWindows(1, intervalMs, () => {
    const result = response(0, 6501);
    Object.assign(result.samples[0], { socketMs: 2, sentMs: 6500 });
    return result;
  }, clock);
  await clock.advanceTo(0);
  await clock.advanceTo(intervalMs);
  const report = summarizeBenchmark(storageRecord((await run).windows));
  assert.match(report.sampling.failures[0], /reached the socket after/);
  assert.equal(report.groups[0].validSamples, 0);
});
