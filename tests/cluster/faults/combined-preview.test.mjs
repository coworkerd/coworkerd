import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import test from 'node:test';
import { boundary, root } from './combined-preview.mjs';
import { orderedDigest, previewRelay } from './combined-preview-relay.mjs';
import { checksum } from './restart-replay.mjs';

test('the ordered digest detects a page exchange that preserves the aggregate checksum', () => {
  const pages = letters => Array.from(letters, label => Buffer.alloc(512, label));
  assert.equal(checksum(pages('HAB')), checksum(pages('HBA')));
  assert.equal(orderedDigest(pages('HAB')), 'ea6401b825a6b27f88f57b8db55e64068d0c4a2126a2a3182640f91ece599452');
  assert.equal(orderedDigest(pages('HBA')), '1a825f77c2cbdc7f060bcbe921e93f02f7cf720935a61dbcd3d7ce0cb07a967a');
});

test('the source file identifies the namespace, database zero, time and committed image', async t => {
  async function listen(server) {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => server.close());
    return server.address().port;
  }
  const bytes = readFileSync(new URL('../../../node/data/ltx-v0.5.2/snapshot.ltx', import.meta.url));
  let stored;
  const store = createServer(async (req, res) => {
    const parts = [];
    for await (const part of req) parts.push(part);
    stored = Buffer.concat(parts);
    res.end('ok');
  });
  const { node, state } = previewRelay('127.0.0.1', await listen(store));
  const url = 'http://127.0.0.1:' + await listen(node) + '/coworkerd/do/test';
  const upload = body => fetch(url, { method: 'PUT', body, headers: { 'if-none-match': '*' } });
  assert.equal((await upload(bytes)).status, 200);
  assert.deepEqual(stored, bytes);
  const [put] = state().events;
  const namespaceId = 'b'.repeat(64);
  const parsed = { kind: 'snapshot', namespaceId, objectId: root(namespaceId),
    number: 0, term: '1', first: '1', last: '1' };
  const check = (key = {}, event = {}) => boundary([{ ...put, parsed: { ...parsed, ...key }, ...event }], namespaceId);
  const digest = orderedDigest([Buffer.alloc(512, 'A'), Buffer.alloc(512, 'B')]);
  assert.deepEqual(check().point, { revision: '1', writtenAtUnixMs: '1700000000123',
    bookmark: 'cwk2_' + namespaceId + '.1.12478911493795164979.' + digest });
  for (const change of [{ kind: 'cut' }, { namespaceId: 'a'.repeat(64) }, { objectId: root('a'.repeat(64)) },
    { number: 1 }, { first: '2' }, { last: '3' }]) assert.throws(() => check(change));
  for (const change of [{ client: 'api' }, { method: 'GET' }, { status: 412 }, { conditional: false },
    { file: { ...put.file, time: '0' } }]) assert.throws(() => check({}, change));
  const damaged = Buffer.from(bytes);
  damaged[39] ^= 1;
  assert.equal((await upload(damaged)).status, 200);
  assert.throws(state, /incomplete database trace/);
});
