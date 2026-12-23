import assert from 'node:assert/strict';

export function check({ name, firstDue, period, history }, result, windows) {
  assert.deepEqual(result.history, history, name + ' acknowledged history');
  assert.deepEqual(result.schedule, { firstDue, period }, name + ' original schedule');
  let due = firstDue;
  const lateness = [];
  for (const [i, tick] of result.ticks.entries()) {
    assert.equal(tick.n, i + 1, name + ' sequence');
    assert.equal(tick.due, due, name + ' due time');
    assert.ok(Number.isSafeInteger(tick.fired) && tick.fired >= due, name + ' premature or duplicate dispatch');
    lateness.push(tick.fired - due);
    due = tick.fired + period;
    assert.equal(tick.nextDue, due, name + ' reschedule');
  }
  assert.equal(result.pending, due, name + ' pending alarm');
  const counts = {};
  for (const { phase, start, end } of windows) {
    counts[phase] = result.ticks.filter(t => t.fired >= start && t.fired < end).length;
    assert.ok(counts[phase] > 0, name + ' no autonomous tick during ' + phase);
  }
  return { name, rows: history.length, ticks: lateness.length, counts, maxLateMs: Math.max(...lateness),
    pending: due, lateness };
}

// A reopened object can report the same alarm again. Retain only the highest
// scheduled time across owners. Final verification still uses SQL, never logs.
export function latestSchedules(streams) {
  const latest = new Map();
  for (const stream of streams) {
    for (const line of stream.split('\n')) {
      if (!line.startsWith('[do-log] {"event":"alarm-set",')) continue;
      const record = JSON.parse(line.slice('[do-log] '.length));
      if (record.facet !== 0 || !Number.isSafeInteger(record.atUnixMs)) continue;
      const key = record.object.slice(0, record.object.lastIndexOf('/'));
      latest.set(key, Math.max(record.atUnixMs, latest.get(key) ?? 0));
    }
  }
  return latest;
}
