export function storageCorrectness({ identityFailure, groups }) {
  const failures = [identityFailure, ...groups.map(group => group.failure)].filter(Boolean);
  return { status: failures.length ? 'fail' : 'pass', failures };
}

function summarizeGroup({ name, width, rounds, intervalMs, windows = [] }) {
  const samplingFailures = [];
  const missedWindows = [];
  let submittedRequests = 0;
  let observedResponses = 0;
  let agentQueuedRequests = 0;
  let maxDispatchToSocketMs = 0;
  let validSamples = 0;
  let onTimeResponses = 0;
  let observedWindows = 0;
  let windowsMeetingTarget = 0;
  if (windows.length !== rounds) samplingFailures.push('incomplete window record');

  for (const [index, window] of windows.entries()) {
    const { round, plannedMs, deadlineMs, samples } = window;
    const failures = [...window.scheduleFailures];
    if (round !== index + 1 || plannedMs !== index * intervalMs || deadlineMs !== plannedMs + intervalMs) {
      failures.push('incorrect window bounds');
    }
    const writers = new Map();
    for (const { writer } of samples) writers.set(writer, (writers.get(writer) ?? 0) + 1);
    const isWriter = writer => Number.isInteger(writer) && writer >= 0 && writer < width;
    if (samples.length !== width || writers.size !== width || [...writers.keys()].some(writer => !isWriter(writer))) {
      failures.push(`expected one dispatch record for each of ${width} writers`);
    }
    const submitted = samples.filter(({ dispatchMs }) => Number.isFinite(dispatchMs));
    const responses = submitted.filter(sample => Number.isInteger(sample.status) && Number.isFinite(sample.totalMs));
    agentQueuedRequests += samples.filter(sample => sample.agentQueued === true).length;
    maxDispatchToSocketMs = Math.max(maxDispatchToSocketMs,
      ...samples.map(sample => sample.socketMs).filter(Number.isFinite));
    if (submitted.length !== samples.length) failures.push('a PUT has no dispatch timestamp');
    if (samples.some(sample => typeof sample.agentQueued !== 'boolean')) failures.push('a PUT has no HTTP Agent queue observation');
    if (samples.some(sample => !Number.isInteger(sample.status) && !sample.transportFailure)) {
      failures.push('a PUT has no recorded outcome');
    }
    if (samples.some(sample => Number.isInteger(sample.status) && !Number.isFinite(sample.totalMs))) {
      failures.push('an HTTP response has no elapsed time');
    }
    if (responses.some(({ socketMs, sentMs }) => !Number.isFinite(socketMs) || !Number.isFinite(sentMs))) {
      failures.push('an HTTP response has no socket or request-send timestamp');
    }
    const validResponses = responses.filter(({ writer, dispatchMs, socketMs, sentMs, agentQueued }) =>
      isWriter(writer) && writers.get(writer) === 1 && agentQueued === false &&
      dispatchMs >= plannedMs && dispatchMs < deadlineMs &&
      dispatchMs + socketMs < deadlineMs && dispatchMs + sentMs < deadlineMs);
    submittedRequests += submitted.length;
    observedResponses += responses.length;
    validSamples += validResponses.length;
    onTimeResponses += validResponses.filter(({ dispatchMs, totalMs }) => dispatchMs + totalMs < deadlineMs).length;
    if (failures.length) samplingFailures.push(...failures.map(failure => `round ${round}: ${failure}`));

    if (window.targetFailures.length) {
      missedWindows.push({ round, reasons: window.targetFailures });
    }
    if (!failures.length && validResponses.length === width &&
        Number.isFinite(window.putsSettledMs) && Number.isFinite(window.primaryCheckFinishedMs)) {
      observedWindows++;
      if (!window.targetFailures.length) windowsMeetingTarget++;
    } else if (!failures.length && validResponses.length === width) {
      samplingFailures.push(`round ${round}: incomplete completion timestamps`);
    }
  }

  return {
    name, scheduledWindows: rounds, scheduledRequests: rounds * width, submittedRequests,
    observedResponses, agentQueuedRequests, maxDispatchToSocketMs, validSamples, onTimeResponses,
    windowsMeetingTarget, samplingFailures,
    completionTarget: {
      windowMs: intervalMs, observedWindows, missedWindows,
      status: missedWindows.length ? 'fail' : observedWindows === rounds ? 'pass' : 'incomplete',
    },
  };
}

export function summarizeBenchmark(s3) {
  const groups = s3.groups.map(summarizeGroup);
  const failures = groups.flatMap(group => group.samplingFailures.map(failure => `${group.name}: ${failure}`));
  if (!groups.length) failures.push('no conditional write patterns recorded');
  const targetStatuses = groups.map(group => group.completionTarget.status);
  let targetStatus = 'incomplete';
  if (targetStatuses.includes('fail')) targetStatus = 'fail';
  else if (targetStatuses.length && targetStatuses.every(status => status === 'pass')) targetStatus = 'pass';
  return {
    sampling: { status: failures.length ? 'fail' : 'pass', failures },
    correctness: storageCorrectness(s3),
    completionTarget: { status: targetStatus },
    groups,
  };
}
