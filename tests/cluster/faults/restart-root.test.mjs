import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { checkMembership } from './restart-root.case.mjs';
import { applyWal, digest, history, position } from './restart-root-files.mjs';

test('a returning owner cannot stand in for either partner’s membership view', () => {
  const epochs = { a: '1', b: '2', c: '1' };
  const views = Object.fromEntries(Object.keys(epochs).map(node => [node,
    Object.entries(epochs).map(([nodeId, epoch]) => ({ nodeId, epoch, durableProcesses: 1, state: 'active' }))]));
  checkMembership(views, epochs);
  for (const peer of ['a', 'c']) {
    const stale = structuredClone(views);
    stale[peer][1].epoch = '1';
    assert.throws(() => checkMembership(stale, epochs), /earlier epoch/);
  }
  assert.throws(() => checkMembership({ ...views, a: views.a.slice(1) }, epochs));
  views.c[0].state = 'draining';
  assert.throws(() => checkMembership(views, epochs));
});

test('the last committed WAL frame determines the result of the local write', () => {
  const main = Buffer.alloc(8192, 1);
  const wal = Buffer.alloc(32 + 24 + 4096);
  wal.writeUInt32BE(4096, 8);
  wal.writeUInt32BE(1, 32);
  wal.writeUInt32BE(1, 36);
  wal.fill(2, 56);
  assert.deepEqual(applyWal(main, wal), Buffer.alloc(4096, 2));
  assert.throws(() => applyWal(main, wal.subarray(0, -1)));
  wal[40] = 1;
  assert.throws(() => applyWal(main, wal), /salts/);
  wal[40] = 0;
  wal.writeUInt32BE(0, 36);
  assert.throws(() => applyWal(main, wal), /final committed frame/);
});

// Use the independent two-page reference bytes for the first transaction.
const bytes = readFileSync(new URL('../../../node/data/ltx-v0.5.2/snapshot.ltx', import.meta.url));
const scope = 'do/test/objects/one/00000000/';
const key = scope + 'log0-0000000000000001-0000000000000001-00000001-0000000000000001.ltx';
const put = { key, method: 'PUT', status: 200, etag: '"tag"', bytes: bytes.toString('base64') };

test('replay uses only confirmed files and checks actual conditional bytes', () => {
  const get = { key, method: 'GET', status: 206, etag: put.etag, match: put.etag,
    range: 'bytes=0-3', bytes: bytes.subarray(0, 4).toString('base64') };
  const conflict = { ...put, status: 412 };
  const { main } = history([put, conflict, get], scope, 1);
  assert.deepEqual(main, Buffer.concat([Buffer.alloc(512, 'A'), Buffer.alloc(512, 'B')]));
  assert.throws(() => history([conflict], scope, 1), /prefix/);
  assert.throws(() => history([put], scope, 2), /prefix/);
  assert.throws(() => history([put, { ...get, match: undefined }], scope, 1), /conditional read/);
  assert.throws(() => history([put, { ...get, bytes: 'AAAAAA==' }], scope, 1), /changed log bytes/);
});

test('a recomputed digest cannot hide the wrong identity or endpoint', () => {
  const { endpoint } = history([put], scope, 1);
  const expected = { node: 'a', epoch: '2', term: '7', scope, boot: 'boot', endpoint };
  const fields = ['COWPOS01', 'boot', '1', 'a'.repeat(32), 'a', '2', scope, '1', '7',
    key.slice(scope.length), 'tag', String(bytes.length), String(endpoint.after), '512', '2', ''];
  function receipt(lines) {
    const body = lines.join('\n');
    return Buffer.from(body + digest(body));
  }
  position(receipt(fields), expected);
  for (const index of [1, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]) {
    assert.throws(() => position(receipt(fields.with(index, fields[index] + '0')), expected), /verified endpoint/);
  }
  const bad = receipt(fields);
  bad[bad.length - 1] ^= 1;
  assert.throws(() => position(bad, expected), /digest/);
});
