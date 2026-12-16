import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer, request } from 'node:http';
import { text } from 'node:stream/consumers';
import test from 'node:test';
import { observer } from './first-smoke-relay.mjs';

async function listen(t, server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  return server.address().port;
}

test('the relay preserves the signed target and records attempted reads, including misses and listings', async t => {
  const received = [];
  const port = await listen(t, createServer(async (req, res) => {
    received.push([req.method, req.url, req.headers.host, await text(req)]);
    res.writeHead(req.method === 'HEAD' ? 404 : 200).end('private result');
  }));
  const { relay, snapshot } = observer();
  const proxy = await listen(t, relay('node', '127.0.0.1', port));
  function send(method, path, body = '') {
    return new Promise((resolve, reject) => {
      request({ host: '127.0.0.1', port: proxy, method, path, headers: { host: 'signed', 'x-test': 'private' } },
        res => text(res).then(resolve, reject)).on('error', reject).end(body);
    });
  }
  const listing = '/coworkerd/?list-type=2&prefix=tenants%2Fother%2F&continuation-token=private';
  await send('GET', listing);
  await send('HEAD', '/coworkerd/tenant-ids/other.deleted');
  assert.equal(await send('PUT', '/coworkerd/cluster/bucket', 'private body'), 'private result');
  assert.deepEqual(received, [
    ['GET', listing, 'signed', ''],
    ['HEAD', '/coworkerd/tenant-ids/other.deleted', 'signed', ''],
    ['PUT', '/coworkerd/cluster/bucket', 'signed', 'private body'],
  ]);
  assert.deepEqual(snapshot().events, [
    { client: 'node', method: 'LIST', key: 'tenants/other/', status: 200, start: 1, end: 2 },
    { client: 'node', method: 'HEAD', key: 'tenant-ids/other.deleted', status: 404, start: 3, end: 4 },
    { client: 'node', method: 'PUT', key: 'cluster/bucket', status: 200, start: 5, end: 6 },
  ]);
});
