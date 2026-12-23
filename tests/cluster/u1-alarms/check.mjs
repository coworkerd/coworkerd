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
