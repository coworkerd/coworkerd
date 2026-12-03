import assert from 'node:assert/strict';
export function accountProbes(log, before, startMs, endMs) {
  const executions = new Map(), probes = [], rejected = [];
  for (const line of log.split('\n')) {
    const execution = line.match(/\[execution\] (\{.*\})$/);
    if (execution) {
      const row = JSON.parse(execution[1]);
      const key = row.nodeId + '/' + row.invocationId;
      const list = executions.get(key) ?? []; list.push(row); executions.set(key, list);
    }
    const probe = line.match(/\[load-check\] (\{.*\})$/);
    if (probe) probes.push(JSON.parse(probe[1]));
  }
  const linked = [], seen = new Set();
  for (const p of probes) {
    // A strict interior excludes clock-resolution ambiguity at either boundary.
    if (!(p.observedAtUnixMs > startMs + 10 && p.observedAtUnixMs < endMs - 10)) continue;
    const apps = executions.get(p.nodeId + '/' + p.forInvocationId) ?? [];
    const identity = before[p.nodeId]?.identity;
    const app = apps[0];
    const epoch = p.invocationId.match(/^(.*)-load-[0-9]+$/)?.[1];
    const valid = p.ok === true && apps.length === 1 && identity &&
      p.processId === identity.processId && p.processGeneration === identity.generation &&
      app.processId === p.processId && app.processGeneration === p.processGeneration &&
      app.target === p.target && app.definitionHash === p.definitionHash &&
      epoch && p.forInvocationId.startsWith(epoch + '-invocation-') &&
      app.observedAtUnixMs > startMs + 10 && app.observedAtUnixMs < endMs - 10;
    const key = p.nodeId + '/' + p.invocationId;
    if (!valid || seen.has(key)) { rejected.push({probe:p, reason:'identity, uniqueness, success or boundary not proved'}); continue; }
    seen.add(key); linked.push({probe:p, application:app});
  }
  // Duplicate identities invalidate subtraction, rather than selecting a convenient row.
  for (const p of linked) assert.equal(probes.filter(x => x.nodeId === p.probe.nodeId && x.invocationId === p.probe.invocationId).length, 1);
  return {definition:'one ProcessPool::open per named successful loadProbe; not wire Open count', startMs, endMs, linked, rejected,
    counts:Object.fromEntries(Object.keys(before).map(node => [node, linked.filter(x => x.probe.nodeId === node).length]))};
}
