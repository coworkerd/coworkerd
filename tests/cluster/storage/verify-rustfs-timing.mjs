import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const evidence = process.argv[2] ?? fileURLToPath(new URL(
  '../../../docs/object-storage-acceptance/rustfs-2026-11-30/', import.meta.url));
const read = name => JSON.parse(readFileSync(join(evidence, name), 'utf8'));
const client = read('client-redacted.json');
const server = read('rustfs-redacted.json');
const widths = new Map([['alone', 1], ['independent-two', 2], ['shared-two', 2]]);
const putSpan = 'put_object_with_old_current_size';
const spans = ['http-request', 'execute_put_object', putSpan];
const finite = value => Number.isFinite(value) && value >= 0;
const requestID = /^[a-f0-9]{64}$/;
const keysIn = (row, allowed) => assert.ok(Object.keys(row).every(key => allowed.includes(key)), 'unexpected receipt fields');

const serverByID = Map.groupBy(server, row => row.requestIdSha256);
const used = new Set();
const samples = [];
const rounds = Map.groupBy(client, row => `${row.mode}/${row.round}`);
assert.equal(rounds.size, widths.size * 9);
for (const [mode, width] of widths) {
  for (let round = 0; round <= 8; round++) {
    const rows = rounds.get(`${mode}/${round}`) ?? [];
    const puts = rows.filter(row => row.type === 'put');
    const checks = rows.filter(row => row.type === 'round');
    assert.equal(rows.length, width + 1);
    assert.equal(checks.length, 1);
    const [check] = checks;
    keysIn(check, ['type', 'mode', 'round', 'winners', 'onePerKey', 'statuses', 'cleanTimings', 'verified', 'expectedReadbacks']);
    assert.ok(check.onePerKey && check.statuses && check.cleanTimings);
    assert.deepEqual(puts.map(row => row.writer).sort(), Array.from({ length: width }, (_, writer) => writer));
    const winners = puts.filter(row => row.status === 200).length;
    assert.equal(winners, mode === 'shared-two' ? 1 : width);
    assert.equal(check.winners, winners);
    assert.equal(check.expectedReadbacks, winners * 4);
    assert.equal(check.verified, check.expectedReadbacks);

    for (const row of puts) {
      keysIn(row, ['type', 'mode', 'round', 'writer', 'status', 'code', 'agentQueued', 'bothRequestIdHeadersMatch',
        'connectMs', 'handoffMs', 'headersMs', 'socketMs', 'totalMs', 'reusedSocket', 'requestIdSha256']);
      assert.ok(row.status === 200 || row.status === 412 && row.code === 'PreconditionFailed');
      assert.equal(row.agentQueued, false);
      assert.equal(row.bothRequestIdHeadersMatch, true);
      assert.ok([row.socketMs, row.handoffMs, row.headersMs, row.totalMs].every(finite));
      assert.ok(row.socketMs <= row.handoffMs && row.handoffMs <= row.headersMs && row.headersMs <= row.totalMs);
      assert.match(row.requestIdSha256, requestID);
      assert.ok(!used.has(row.requestIdSha256), 'duplicate client request ID');
      used.add(row.requestIdSha256);

      const matched = serverByID.get(row.requestIdSha256) ?? [];
      const responses = matched.filter(event => event.kind === 'httpCompletion');
      const closes = matched.filter(event => event.kind === 'spanClose');
      assert.equal(responses.length, 1, 'one server response for each client request');
      assert.equal(matched.length, closes.length + 1);
      const [response] = responses;
      keysIn(response, ['kind', 'method', 'status', 'requestIdSha256', 'requestContextToResponseMs', 'serverLogTime']);
      assert.equal(response.method, 'PUT');
      assert.equal(response.status, row.status);
      assert.ok(finite(response.requestContextToResponseMs) && Number.isInteger(response.requestContextToResponseMs));
      assert.deepEqual(closes.map(event => event.span).sort(), [...spans].sort());
      for (const event of closes) {
        keysIn(event, ['kind', 'span', 'requestIdSha256', 'serverLogTime', 'busyMs', 'idleMs', 'elapsedMs']);
        assert.ok([event.busyMs, event.idleMs, event.elapsedMs].every(finite));
        assert.ok(Math.abs(event.elapsedMs - event.busyMs - event.idleMs) < 1e-6);
      }

      if (round > 0) {
        const store = closes.find(event => event.span === putSpan);
        samples.push({ mode, round, writer: row.writer, status: row.status, clientTotalMs: row.totalMs,
          clientHandoffToHeadersMs: row.headersMs - row.handoffMs, serverMs: response.requestContextToResponseMs,
          erasurePutMs: store.elapsedMs, erasureBusyMs: store.busyMs, erasureIdleMs: store.idleMs });
      }
    }
  }
}
assert.equal(serverByID.size, used.size, 'unmatched server request IDs');

function median(values) {
  values.sort((a, b) => a - b);
  const middle = Math.floor(values.length / 2);
  return values.length % 2 ? values[middle] : (values[middle - 1] + values[middle]) / 2;
}

const patterns = [...Map.groupBy(samples, row => `${row.mode}/${row.status}`)].map(([key, rows]) => ({
  case: key, replies: rows.length, clientP50Ms: median(rows.map(row => row.clientTotalMs)),
  serverP50Ms: median(rows.map(row => row.serverMs)), erasurePutP50Ms: median(rows.map(row => row.erasurePutMs)),
}));
const readbacks = client.filter(row => row.type === 'round' && row.round > 0).reduce((sum, row) => sum + row.verified, 0);
console.log(JSON.stringify({ timedPuts: samples.length, warmupPuts: used.size - samples.length,
  timedReadbacks: readbacks, patterns, slowReplies: samples.filter(row => row.clientTotalMs >= 1000) }, null, 2));
