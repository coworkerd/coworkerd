import assert from 'node:assert/strict';
import test from 'node:test';
import { advanced, checkRelay } from './takeover-isolated.mjs';

test('both returned members must keep reading, writing and refreshing the same peer', () => {
  const first = { epoch: '2', instance: 'first', changes: 7, lists: 2, puts: 5, readFailures: 1,
    writeFailures: 2, peerEpoch: '3', heartbeat: 500 };
  const second = { ...first, epoch: '3', instance: 'second', peerEpoch: '2' };
  const baseline = [first, second];
  const done = baseline.map(row => ({ ...row, lists: 5, puts: 8, heartbeat: 900 }));
  assert.equal(advanced(baseline, done), true);
  assert.throws(() => advanced(baseline, [done[0]]), assert.AssertionError);
  // Agreement on a new registration cannot stand in for continuity.
  assert.throws(() => advanced(baseline, [
    { ...done[0], epoch: '4' }, { ...done[1], peerEpoch: '4' },
  ]), assert.AssertionError);
  for (const index of [0, 1]) {
    const alter = change => done.map((row, i) => i === index ? { ...row, ...change } : row);
    for (const change of [{ lists: 4 }, { puts: 7 }, { heartbeat: 500 }]) {
      assert.equal(advanced(baseline, alter(change)), false);
    }
    for (const change of [{ instance: 'third' }, { epoch: '4' }, { changes: 8 },
      { readFailures: 2 }, { writeFailures: 3 }, { peerEpoch: '4' }]) {
      assert.throws(() => advanced(baseline, alter(change)), assert.AssertionError);
    }
  }
});

test('isolation requires the same relay and an actual refusal towards the successor', () => {
  const cut = { state: 'isolated', instance: 'one', left: 'a', right: 'b', attempt: 1 };
  const restored = { ...cut, state: 'connected', attempt: 2, previousDrops: { a: 0, b: 1 } };
  checkRelay(cut, cut, 'isolated');
  checkRelay(cut, restored, 'connected');
  for (const row of [cut, restored]) {
    for (const change of [{ left: 'b' }, { right: 'c' }, { instance: 'two' }, { attempt: 3 }, { state: 'other' }]) {
      assert.throws(() => checkRelay(cut, { ...row, ...change }, row.state), assert.AssertionError);
    }
  }
  for (const previousDrops of [{ a: 1, b: 0 }, { a: 0, b: 0 }, {}]) {
    assert.throws(() => checkRelay(cut, { ...restored, previousDrops }, 'connected'), assert.AssertionError);
  }
});
