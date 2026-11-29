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
