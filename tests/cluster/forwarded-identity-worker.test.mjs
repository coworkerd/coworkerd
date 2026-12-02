import assert from 'node:assert/strict';
import test from 'node:test';
import worker from './forwarded-identity-worker.mjs';

let invocation = 0;
function send(id, operation = 'load', window = 'one') {
  const request = new Request('https://example.test/worker-only', { headers: {
    'x-diagnostic-id': id, 'x-diagnostic-window': window, 'x-diagnostic-operation': operation,
  } });
  request.cf = { nodeId: 'node-1', invocationId: 'invocation-' + (++invocation) };
  return worker.fetch(request);
}

test('the audit retains duplicate executions and repeated begin identities', async () => {
  await send('begin', 'begin');
  await send('call');
  const duplicate = await send('call');
  assert.equal(duplicate.headers.get('x-diagnostic-count'), '2');
  await send('begin', 'begin');
  const audit = await (await send('audit', 'audit')).json();
  assert.equal(audit.total, 5);
  assert.deepEqual(audit.records.filter(r => r.count > 1).map(r => [r.id, r.count]), [['begin', 2], ['call', 2]]);
  assert.equal(new Set(audit.records.find(r => r.id === 'call').invocations).size, 2);
});

test('a new bounded window resets the ledger but preserves its instance', async () => {
  const first = await send('begin-two', 'begin', 'two');
  const audit = await (await send('audit-two', 'audit', 'two')).json();
  assert.equal(audit.total, 2);
  assert.equal(audit.instance, first.headers.get('x-diagnostic-instance'));
  assert.deepEqual(audit.records.map(r => r.id), ['begin-two', 'audit-two']);
});
