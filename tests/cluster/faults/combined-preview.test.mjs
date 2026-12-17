import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import test from 'node:test';
import { boundary, checkIsolation, publication, requireCold, root } from './combined-preview.mjs';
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
  const locatorUrl = url.replace('do/test', 'alarm-wake/by-owner/one/test');
  assert.equal((await fetch(locatorUrl, { method: 'PUT', body: 'ok' })).status, 200);
  assert.equal(state().events.at(-1).key, 'alarm-wake/by-owner/one/test');
  const namespaceId = 'b'.repeat(64);
  const parsed = { kind: 'snapshot', namespaceId, objectId: root(namespaceId),
    number: 0, generation: 1, term: '1', first: '1', last: '1' };
  const check = (key = {}, event = {}) => boundary([{ ...put, parsed: { ...parsed, ...key }, ...event }], namespaceId);
  const digest = orderedDigest([Buffer.alloc(512, 'A'), Buffer.alloc(512, 'B')]);
  assert.deepEqual(check().point, { revision: '1', writtenAtUnixMs: '1700000000123',
    bookmark: 'cwk2_' + namespaceId + '.1.12478911493795164979.' + digest });
  for (const change of [{ kind: 'cut' }, { namespaceId: 'a'.repeat(64) }, { objectId: root('a'.repeat(64)) },
    { number: 1 }, { generation: 2 }, { first: '2' }, { last: '3' }]) assert.throws(() => check(change));
  for (const change of [{ client: 'api' }, { method: 'GET' }, { status: 412 }, { conditional: false },
    { file: { ...put.file, time: '0' } }]) assert.throws(() => check({}, change));
  const damaged = Buffer.from(bytes);
  damaged[39] ^= 1;
  assert.equal((await upload(damaged)).status, 200);
  assert.throws(state, /incomplete database trace/);
});

test('both tenants must be cold before their first read after restart', () => {
  const check = (...residentTenants) => requireCold({ deployment: { residentTenants } }, ['alpha', 'beta']);
  check('default');
  assert.throws(() => check('default', 'alpha'));
  assert.throws(() => check('default', 'beta'));
  assert.throws(() => check());
});

test('the registered namespace and owner open must precede the conditional file', () => {
  const namespaceId = 'b'.repeat(64);
  const objectId = root(namespaceId);
  const shard = Number(BigInt('0x' + objectId.slice(0, 16)) % 1024n);
  const event = { method: 'PUT', client: 'node', status: 200, conditional: true };
  const locator = { kind: 'locator', namespaceId, shard, term: '1', nodeId: 'one', memberEpoch: '2' };
  const records = [
    { ...event, client: 'api', key: 'namespaces/' + namespaceId, start: 1, end: 2 },
    { ...event, parsed: locator, start: 3, end: 4 },
    { ...event, parsed: { kind: 'start', namespaceId, shard, term: '1' }, start: 5, end: 6 },
    { ...event, parsed: { kind: 'small-log', namespaceId, objectId, number: 0, generation: 1, term: '1', first: '1', last: '1' },
      file: { first: '1', last: '1', time: '12', checksum: '9223372036854775809', imageSha256: 'f'.repeat(64) },
      start: 7, end: 8 },
  ];
  const check = events => publication(events, namespaceId, 'one', '2');
  assert.equal(check(records).first, 8);
  for (const i of [0, 1, 2]) {
    assert.throws(() => check(records.with(i, { ...records[i], status: 412 })));
    assert.throws(() => check(records.with(i, { ...records[i], end: records[i + 1].start })));
  }
  for (const i of [0, 2]) assert.throws(() => check(records.with(i, { ...records[i], conditional: false })));
  for (const change of [{ nodeId: 'other' }, { memberEpoch: '1' }, { term: '2' }, { shard: shard + 1 }]) {
    assert.throws(() => check(records.with(1, { ...records[1], parsed: { ...locator, ...change } })));
  }
});

test('same-name databases must keep each tenant’s row and replayed image', () => {
  const sources = [{ id: 'a'.repeat(64), value: 'one' }, { id: 'b'.repeat(64), value: 'two' }];
  const points = sources.map(({ id }) => ({ revision: '1', writtenAtUnixMs: '21', bookmark: 'cwk2_' + id + '.1.2.' + id }));
  const results = sources.map(({ value }, i) => ({
    rows: [{ id: 1, value }], preview: { database: 'source', point: points[i] },
  }));
  checkIsolation(sources, points, results);
  assert.throws(() => checkIsolation([sources[0], { ...sources[1], id: sources[0].id }], points, results));
  assert.throws(() => checkIsolation([sources[0], { ...sources[1], value: 'one' }], points,
    [results[0], { ...results[1], rows: results[0].rows }]));
  assert.throws(() => checkIsolation(sources, [points[0], points[0]],
    [results[0], { ...results[1], preview: results[0].preview }]));
  for (const field of ['rows', 'preview']) {
    for (const i of [0, 1]) {
      assert.throws(() => checkIsolation(sources, points, results.with(i,
        { ...results[i], [field]: results[1 - i][field] })));
    }
  }
});
