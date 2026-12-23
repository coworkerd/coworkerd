import assert from 'node:assert/strict';

export function deploymentPuts(log) {
  return log.split('\n').flatMap(line => {
    const match = /\[control\] (\{.*\})$/.exec(line);
    if (!match) return [];
    const row = JSON.parse(match[1]);
    if (row.event !== 'request' || row.method !== 'PUT' ||
        row.path !== '/v1/tenants/alfa/workers/probe/versions/v1') return [];
    const { observedAtUnixMs, elapsedMs, status, code } = row;
    assert.ok(Number.isFinite(observedAtUnixMs) && elapsedMs > 0 && Number.isInteger(status));
    return [{ observedAtUnixMs, elapsedMs, status, code }];
  });
}

// Both clocks are wall times from the same VM. Restrict the counts to GETs
// that began in the trial. Response here means first byte from upstream.
export function reads(trace, trial) {
  const { startedAtUnixMs: start, observedAtUnixMs: end } = trial;
  assert.ok(Number.isFinite(start) && end >= start);
  const gets = trace.filter(r=>r.from==='node' && r.method==='GET' && r.type==='modules'
    && start<=r.at && r.at<end);
  const ok = gets.filter(r=>r.status===200 && r.at+r.reply<=end);
  return { started:gets.length, distinct:new Set(gets.map(r=>r.id)).size, okByEnd:ok.length,
    okTotal:gets.filter(r=>r.status===200).length, failed:gets.filter(r=>r.failed).length };
}

export function trialEvidence(state, previous, trace) {
  const { recentTrials, trialLoads } = state;
  assert.ok(Number.isSafeInteger(trialLoads) && previous <= trialLoads && recentTrials.length===trialLoads);
  return recentTrials.slice(previous).map(r=>{
    assert.equal(r.workerId,'alfa/probe');
    assert.equal(r.versionId,'v1');
    assert.match(r.definitionHash,/^[0-9a-f]{64}$/);
    const { definitionHash, ok, category, message, dispatched, processId, timeoutMs, elapsedMs,
      waitMs, codeMs, probeMs, loadMs, startedAtUnixMs, observedAtUnixMs } = r;
    return { definitionHash, ok, category, message, dispatched, processId, timeoutMs, elapsedMs,
      waitMs, codeMs, probeMs, loadMs, startedAtUnixMs, observedAtUnixMs, reads:reads(trace,r) };
  });
}
