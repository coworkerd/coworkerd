import assert from 'node:assert/strict';

// The packaged probe collapses exceptions to "error". The relay can attribute
// an HTTP exception when ObjectStore::create received a non-contract reply.
// A transport symptom alone cannot identify the final exception after read-back.
export function classifyNativeProbe(concurrency, records) {
  const { writers, rounds, statuses } = concurrency;
  const newest = records.map(record => record.probe).sort((a, b) =>
    Number(a.split('-')[0]) - Number(b.split('-')[0])).at(-1);
  const requests = records.filter(record => record.probe === newest && record.method === 'PUT');
  const firstAttempts = new Set();
  const unexpectedResponses = new Map();
  for (const { round, writer, status, code, cause } of requests) {
    if (!Number.isInteger(round) || round < 0 || round >= rounds ||
        !Number.isInteger(writer) || writer < 0 || writer >= writers) continue;
    const attempt = `${round}/${writer}`;
    firstAttempts.add(attempt);
    if (Number.isInteger(status) && ![200, 409, 412].includes(status) && code && !cause) {
      unexpectedResponses.set(attempt, { round, writer, status, code, retryAfterReply: false });
    }
  }
  const reportedErrors = statuses.error ?? 0;
  const namedErrors = [...unexpectedResponses.values()];
  // An exact count with distinct writers is needed before attributing the
  // opaque aggregate errors to the captured HTTP replies.
  const unattributedErrors = namedErrors.length === reportedErrors ? 0 : reportedErrors;
  return { expectedWriters: rounds * writers, observedWriters: firstAttempts.size, reportedErrors,
    namedErrors, unattributedErrors, unexpectedResponseCountMatches: namedErrors.length === reportedErrors };
}

const diagnosticPatterns = {
  'connection-closed': /connection (?:closed|reset)|ECONNRESET|broken pipe|EPIPE/i,
  'connection-refused': /connection refused|ECONNREFUSED/i,
  'request-timeout': /timed out|timeout|deadline exceeded/i,
  'permission-denied': /AccessDenied|permission denied/i,
  'service-unavailable': /service unavailable|ServiceUnavailable|SlowDown/i,
  'internal-error': /InternalError|internal server error/i,
};
const integer = value => Number.isSafeInteger(value) ? value : undefined;
const boolean = value => typeof value === 'boolean' ? value : undefined;

// Preserve only counts and fixed categories. Init and gateway messages can
// contain storage targets, request IDs or other data outside the probe scope.
export function summarizeProbeLogs(logs) {
  const entries = logs.trim().split('\n').filter(Boolean);
  const httpErrors = {};
  for (const line of entries) {
    const status = line.match(/\b(?:HTTP(?:\/\d\.\d)?[ :]+|status(?:_code)?[=: ]+)([45]\d{2})\b/i)?.[1];
    if (status) httpErrors[status] = (httpErrors[status] ?? 0) + 1;
  }
  return { lines: entries.length, httpErrors, categories: Object.fromEntries(
    Object.entries(diagnosticPatterns).map(([label, match]) => [
      label, entries.filter(line => match.test(line)).length,
    ]).filter(([, count]) => count !== 0)) };
}

export function readNativeProbeOutput(logs) {
  const contractMarker = '[init] {"contract":';
  const startupMarker = '[init] {"event":"storage"';
  const lines = logs.split('\n');
  function read(marker) {
    const line = lines.find(line => line.includes(marker));
    if (!line) return null;
    try {
      return JSON.parse(line.slice(line.indexOf(marker) + '[init] '.length));
    } catch {
      return null;
    }
  }
  const contract = read(contractMarker)?.contract;
  const startup = read(startupMarker);
  const init = { attempts: integer(startup?.attempts), seconds: integer(startup?.seconds) };
  if (!contract) return { init };
  const { writers, rounds, elapsedMs, statuses, createdPerRound, roundsWithExactlyOneCreated,
    roundsWithMoreThanOne, roundsWithNone } = contract.concurrency ?? {};
  const known = new Set(['200', '409', '412', 'error']);
  const counts = Object.entries(statuses ?? {}).filter(([status, count]) =>
    (status === 'error' || /^[1-5][0-9]{2}$/.test(status)) && Number.isSafeInteger(count) && count >= 0);
  const statusCounts = Object.fromEntries(counts);
  const validCounts = counts.length === Object.keys(statuses ?? {}).length && counts.every(([status]) => known.has(status)) &&
    integer(writers) > 0 && integer(rounds) > 0 && Object.hasOwn(statusCounts, '200') &&
    counts.reduce((total, [, count]) => total + count, 0) === writers * rounds;
  return {
    init, ok: boolean(contract.ok), conditionalPutAtomic: boolean(contract.conditionalPutAtomic),
    policy: boolean(contract.policy?.ok),
    concurrency: { writers: integer(writers), rounds: integer(rounds), elapsedMs: integer(elapsedMs),
      statuses: statusCounts, createdPerRound: Array.isArray(createdPerRound) ? createdPerRound.map(integer) : undefined,
      roundsWithExactlyOneCreated: integer(roundsWithExactlyOneCreated),
      roundsWithMoreThanOne: integer(roundsWithMoreThanOne), roundsWithNone: integer(roundsWithNone), validCounts },
  };
}

export function checkNativeProbe(probe) {
  assert.ok(probe.concurrency, 'the packaged storage check did not report a readable contract');
  assert.equal(probe.endpointMatches, true, 'the packaged init did not use the expected storage endpoint');
  assert.equal(probe.concurrency.validCounts, true, 'the native probe returned incomplete or unexpected status counts');
  const { unattributedErrors } = probe.diagnosis;
  assert.equal(unattributedErrors, 0, `the ${probe.mode} native probe reported ${unattributedErrors} unattributed errors`);
  assert.equal(probe.ok, true);
  assert.equal(probe.conditionalPutAtomic, true);
  assert.equal(probe.policy, true);
  if (probe.mode === 'relay') {
    assert.equal(probe.diagnosis.observedWriters, probe.diagnosis.expectedWriters, 'incomplete redacted native probe responses');
    assert.ok(probe.diagnosis.unexpectedResponseCountMatches, 'native probe exceptions did not match the captured HTTP failures');
    assert.deepEqual(probe.diagnosis.namedErrors, [], 'the native probe reported unexpected S3 responses');
  }
}

export function summarizeDirectProbe(concurrency) {
  // The released binary only retains the aggregate "error" count on this path.
  const reportedErrors = concurrency?.statuses.error;
  return { reportedErrors: concurrency ? reportedErrors ?? 0 : null,
    unattributedErrors: concurrency ? reportedErrors ?? 0 : null };
}
