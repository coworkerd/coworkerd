import assert from 'node:assert/strict';
import test from 'node:test';
import { checkNativeProbe, classifyNativeProbe, readNativeProbeOutput, summarizeDirectProbe, summarizeProbeLogs }
  from './native-probe.mjs';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { writeOverlay } from './topology.mjs';

const records = [
  { probe: '100-1', round: 0, method: 'PUT', writer: 0, status: 200 },
  { probe: '100-1', round: 0, method: 'PUT', writer: 1, status: 412, code: 'PreconditionFailed' },
];

test('the direct native probe is gated on the released binary’s opaque error count', () => {
  const read = statuses => {
    const contract = { ok: true, conditionalPutAtomic: true, policy: { ok: true },
      concurrency: { writers: 8, rounds: 20, statuses }, readIdentityLists: { reason: 'private detail' } };
    const native = readNativeProbeOutput('init | [init] ' + JSON.stringify({ contract }));
    assert.equal(JSON.stringify(native).includes('private detail'), false);
    return { ...native, mode: 'direct', endpointMatches: true, diagnosis: summarizeDirectProbe(native.concurrency) };
  };
  assert.doesNotThrow(() => checkNativeProbe(read({ 200: 20, 412: 140 })));
  const failure = read({ 200: 20, 412: 134, error: 6 });
  assert.equal(failure.diagnosis.unattributedErrors, 6);
  assert.throws(() => checkNativeProbe(failure), /direct native probe reported 6 unattributed errors/);
  assert.throws(() => checkNativeProbe(read({ 200: 20, 412: 133 })), /incomplete or unexpected status counts/);
});

test('startup diagnostics keep only known categories and numeric HTTP statuses', () => {
  const diagnosis = summarizeProbeLogs('init | request timeout HTTP 503 on http://test/?X-Amz-Credential=private\n' +
    'storage | unrelated message with another private value\n');
  assert.deepEqual(diagnosis, { lines: 2, httpErrors: { 503: 1 }, categories: { 'request-timeout': 1 } });
});

test('a timed-out direct init retains redacted native terminal diagnostics', () => {
  const contract = { ok: false, conditionalPutAtomic: false, policy: { ok: true },
    concurrency: { writers: 2, rounds: 1, statuses: { 200: 1, error: 1 }, errors: [
      { round: 0, writer: 1, phase: 'read-back', status: 503, code: 'SlowDown', message: 'private detail' },
    ] } };
  const parsed = readNativeProbeOutput('init | ' + JSON.stringify({ contract }));
  const diagnosis = summarizeDirectProbe(parsed.concurrency);
  assert.deepEqual(diagnosis, { reportedErrors: 1, unattributedErrors: 0 });
  assert.deepEqual(parsed.concurrency.errors, [{ round: 0, writer: 1, phase: 'read-back', status: 503, code: 'SlowDown' }]);
  assert.throws(() => checkNativeProbe({ ...parsed, mode: 'direct', endpointMatches: true, diagnosis }), /terminal create failures/);
});

for (const backend of ['rustfs', 'seaweedfs']) {
  test(`the direct ${backend} fixture has the gateway endpoint and no relay service`, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'coworkerd-storage-overlay-'));
    try {
      const direct = await readFile(await writeOverlay(directory, backend, false, 'direct'), 'utf8');
      assert.match(direct, /"COWORKERD_STORAGE_ENDPOINT":"http:\/\/storage:8333"/);
      assert.doesNotMatch(direct, /storage-probe/);
      const traced = await readFile(await writeOverlay(directory, backend, false, 'relay'), 'utf8');
      assert.match(traced, /"COWORKERD_STORAGE_ENDPOINT":"http:\/\/storage-probe:8333"/);
      assert.match(traced, /\n  storage-probe:\n/);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
}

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


test('the relay retains intermediate 503s and validates the product’s terminal outcomes', () => {
  const relay = [records[0], { ...records[1], status: 503, code: 'SlowDown' },
    { ...records[1], status: 412, code: 'PreconditionFailed' }];
  const read = (statuses, errors) => {
    const contract = { ok: true, conditionalPutAtomic: true, policy: { ok: true },
      concurrency: { writers: 2, rounds: 1, statuses, errors, retriedCreates: 1,
        retryAttempts: 1, retriedStatuses: { 412: 1 }, confirmedAfter503: 1 } };
    const probe = readNativeProbeOutput('[init] ' + JSON.stringify({ contract }));
    return { ...probe, mode: 'relay', endpointMatches: true, diagnosis: classifyNativeProbe(probe.concurrency, relay) };
  };
  const recovered = read({ 200: 1, 412: 1 }, []);
  assert.deepEqual(recovered.concurrency.retriedStatuses, { 412: 1 });
  assert.equal(recovered.concurrency.confirmedAfter503, 1);
  assert.equal(recovered.diagnosis.observedHttpErrors[0].status, 503);
  assert.deepEqual(recovered.diagnosis.namedErrors, []);
  assert.doesNotThrow(() => checkNativeProbe(recovered));
  const failure = read({ 200: 1, error: 1 }, [
    { round: 0, writer: 1, phase: 'read-back', status: 502, code: 'BadGateway', retries: 1, description: 'private' },
  ]);
  assert.deepEqual(failure.diagnosis.namedErrors, [
    { round: 0, writer: 1, phase: 'read-back', status: 502, code: 'BadGateway', retries: 1 },
  ]);
  assert.throws(() => checkNativeProbe(failure), /terminal create failures/);
});
