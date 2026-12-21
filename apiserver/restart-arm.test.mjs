import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { promisify } from 'node:util';

test('restart requires an explicit arm and a positive reply from this endpoint', async t => {
  const token = 'restart-test-token';
  const confirmation = { armed: true, nodeId: 'west', epoch: '3', expiresAtUnixMs: Date.now() + 60000 };
  const requests = [];
  let status = 200;
  let reply = confirmation;
  const server = createServer((req, res) => {
    requests.push([req.method, req.url, req.headers.authorization]);
    res.writeHead(status, { 'content-type': 'application/json' });
    res.end(JSON.stringify(reply));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const url = 'http://127.0.0.1:' + server.address().port;
  const run = (args, credential = token) => promisify(execFile)(process.argv[2],
    ['tool', 'restart', '--server', url, ...args],
    { env: { ...process.env, COWORKERD_MANAGEMENT_TOKEN: credential } });
  await assert.rejects(run([]));
  await assert.rejects(run(['--arm'], ''));
  await assert.rejects(run(['--arm', '--wait']));
  assert.equal(requests.length, 0);
  assert.deepEqual(JSON.parse((await run(['--arm'])).stdout), confirmation);
  status = 409;
  await assert.rejects(run(['--arm']));
  status = 200;
  for (reply of [{}, { ...confirmation, armed: false }, { ...confirmation, epoch: '0' },
    { ...confirmation, expiresAtUnixMs: undefined }]) {
    await assert.rejects(run(['--arm']));
  }
  assert.deepEqual(requests, Array(6).fill(['POST', '/__coworkerd/restart', 'Bearer ' + token]));
});
