import assert from 'node:assert/strict';
import test from 'node:test';
import { classifyNativeProbe } from './native-probe.mjs';

const records = [
  { probe: '100-1', round: 0, method: 'PUT', writer: 0, status: 200 },
  { probe: '100-1', round: 0, method: 'PUT', writer: 1, status: 412, code: 'PreconditionFailed' },
];

test('the native create path names non-contract HTTP answers and does not retry them', () => {
  const result = classifyNativeProbe({ writers: 2, rounds: 1, statuses: { 200: 1, error: 1 } }, [
    records[0], { ...records[1], status: 503, code: 'SlowDown' },
  ]);
  assert.equal(result.unattributedErrors, 0);
  assert.deepEqual(result.namedErrors, [{ round: 0, writer: 1, status: 503, code: 'SlowDown', retryAfterReply: false }]);
});

test('a relay transport symptom alone leaves the native exception unattributed', () => {
  const result = classifyNativeProbe({ writers: 2, rounds: 1, statuses: { 200: 1, error: 1 } }, [
    records[0], { ...records[1], status: undefined, code: undefined, cause: 'upstream-request-error' },
  ]);
  assert.equal(result.observedWriters, 2);
  assert.equal(result.unattributedErrors, 1);
  assert.equal(result.unexpectedResponseCountMatches, false);
});
