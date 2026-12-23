import assert from 'node:assert/strict';
import { test } from 'node:test';
import { check, latestSchedules } from './check.mjs';

const object = { name: 'self-test', firstDue: 50, period: 10, history: [{ n: 1, value: 'saved' }] };
const windows = [{ phase: 'old', start: 40, end: 120 }, { phase: 'new', start: 130, end: 200 }];
const read = {
  history: object.history, schedule: { firstDue: 50, period: 10 },
  ticks: [{ n: 1, due: 50, fired: 80, nextDue: 90 }, { n: 2, due: 90, fired: 170, nextDue: 180 }],
  pending: 180,
};

test('a late alarm still continues the due-time chain', () => {
  const result = check(object, read, windows);
  assert.deepEqual(result.lateness, [30, 80]);
  assert.equal(result.maxLateMs, 80);
  assert.deepEqual(result.counts, { old: 1, new: 1 });
});

for (const [problem, change] of [
  ['changed history', r => { r.history[0].value = 'other'; }],
  ['changed schedule', r => { r.schedule.firstDue++; }],
  ['missing tick', r => { r.ticks.shift(); }],
  ['duplicate tick', r => { r.ticks.push(r.ticks.at(-1)); }],
  ['missed reschedule', r => { r.ticks[1].due++; }],
  ['premature dispatch', r => { r.ticks[0].fired = 49; }],
  ['cleared pending alarm', r => { r.pending = null; }],
  ['stalled after rolling', r => { r.ticks.pop(); r.pending = 90; }],
]) {
  test('reject ' + problem, () => {
    const result = structuredClone(read);
    change(result);
    assert.throws(() => check(object, result, windows), assert.AssertionError);
  });
}

test('a stale schedule, another namespace or a facet cannot establish new root progress', () => {
  const row = (object, atUnixMs, facet = 0) =>
    '[do-log] ' + JSON.stringify({ event: 'alarm-set', object, facet, atUnixMs });
  const latest = latestSchedules([
    [row('ns/id/9', 130), row('ns/id/9', 150), row('ns/id/9', 180, 1)].join('\n'),
    [row('other/id/3', 200), row('ns/id/5', 110)].join('\n'),
  ]);
  assert.equal(latest.get('ns/id'), 150);
  assert.equal(latest.get('other/id'), 200);
});

test('completion events cannot establish a new alarm time', () => {
  const rows = ['alarm-done', 'alarm-completion-superseded'].map(event =>
    '[do-log] ' + JSON.stringify({ event, object: 'ns/id/1', facet: 0, atUnixMs: 500 }));
  assert.equal(latestSchedules(rows).size, 0);
});
