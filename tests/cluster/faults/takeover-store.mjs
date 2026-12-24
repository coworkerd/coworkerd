// Runs only in the backend of an isolated cluster case.
import assert from 'node:assert/strict';
import { ownershipRelay } from './ownership-relay.mjs';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { parseListing } from './storage/bucket-fill-client.mjs';
import { requestShape } from './storage/s3-request.mjs';

async function snapshot() {
  const credential = JSON.parse(await readFile('/store/server.json', 'utf8'));
  async function read(key, query) {
    const { path, headers } = requestShape('storage', 'GET', key, { credential, query });
    const response = await fetch('http://storage:8333' + path, { headers, signal: AbortSignal.timeout(5000) });
    assert.equal(response.status, 200, 'bucket read ' + key);
    if (key.endsWith('.ltx')) return Buffer.from(await response.arrayBuffer()).toString('base64');
    return response.text();
  }
  const marker = JSON.parse(await read('cluster/bucket'), (key, value, token) =>
    key === 'format' ? token.source : value);
  assert.equal(marker.format, '2', 'I1: expected bucket format 2');
  const { keys, truncated } = parseListing(await read('', { prefix: 'do/', 'list-type': '2' }));
  assert.ok(!truncated, 'two roots exceeded a page');
  const entries = [];
  for (const key of keys) entries.push({ key, body: await read(key) });
  const traffic = await (await fetch('http://127.0.0.1:8765')).json();
  assert.ok(!traffic.overflow);
  console.log(JSON.stringify({ entries, traffic }));
}

if (process.argv[2] === 'trace') {
  const response = await fetch('http://127.0.0.1:8765');
  console.log(await response.text());
} else if (process.argv[2] === 'snapshot') await snapshot();
else if (process.argv[2] === 'seed') {
  // Seed only a fresh ownership key in this isolated backend. The relay
  // records product traffic separately from these fixture writes.
  const [, , , key, body] = process.argv;
  assert.match(key, /^do\/[0-9a-f]{64}\/shards\/\d+\/terms\/[0-9a-f]{8}(\.end)?$/);
  const credential = JSON.parse(await readFile('/store/server.json', 'utf8'));
  const { path, headers } = requestShape('storage', 'PUT', key, { credential, body,
    condition: { name: 'if-none-match', value: '*' } });
  const reply = await fetch('http://storage:8333' + path, { method: 'PUT', headers, body,
    signal: AbortSignal.timeout(5000) });
  assert.equal(reply.status, 200, 'seed ' + key);
} else if (process.argv[2] === 'arm') {
  const query = new URLSearchParams({ key: process.argv[3], fault: process.argv[4] });
  if (process.argv[5]) query.set('body', process.argv[5]);
  const reply = await fetch('http://127.0.0.1:8765/?' + query, { method: 'POST' });
  assert.equal(reply.status, 204, 'failed to arm ownership fault');
} else {
  const relay = ownershipRelay({ host: 'storage', port: 8333 });
  for (const index of [1, 2, 3, 4]) {
    createServer(relay.listener('node-' + index)).listen(8334 + index);
  }
  createServer(relay.control).listen(8765, '127.0.0.1');
}
