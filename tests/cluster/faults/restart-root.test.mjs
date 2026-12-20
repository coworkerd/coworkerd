import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { afterRefusal, checkDisconnected, checkMembership, checkUnopened } from './restart-root.case.mjs';
import { applyWal, cursorState, digest, history, position, servingTerm } from './restart-root-files.mjs';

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

test('a refused restart records only its shard and root without the captured bytes', async () => {
  const root = { node: 'a', namespaceId: 'test', shard: 7, scope };
  const row = { namespaceId: 'test', shard: 7, lastOpenTerm: '1', candidateTerm: '2',
    requiredAnswers: 2, receivedAnswers: 1, missingPartners: ['c'] };
  const waiting = [row, { ...row, shard: 70 }, { ...row, namespaceId: 'other' }];
  const membership = { instance: 'new', epoch: '2' };
  const cluster = { state: async node => {
    assert.equal(node, 'a');
    return { membership, durableLog: { data: { waiting } } };
  } };
  const term = { key: 'do/test/shards/7/terms/00000001.end', method: 'PUT', status: 200 };
  const partner = { key, node: 'c', method: 'PUT', status: 412 };
  const trace = async () => [term, { ...partner, bytes: put.bytes }, { ...put, key: 'do/other' }];
  const owner = { ...membership, waiting: [row] };
  assert.deepEqual(await afterRefusal(cluster, root, trace), { owner, bucket: [term, partner] });
  waiting.shift();
  assert.deepEqual(await afterRefusal(cluster, root, async () => []), { owner: { ...membership, waiting: [] }, bucket: [] });
  waiting.unshift(row);
  const unavailable = async () => { throw new Error('unavailable'); };
  assert.deepEqual(await afterRefusal(cluster, root, unavailable), { owner, bucket: null });
  assert.deepEqual(await afterRefusal({ state: unavailable }, root, trace), { owner: null, bucket: [term, partner] });
});

test('only a proven wait before the new OPEN permits one more read', () => {
  const root = { node: 'a', namespaceId: 'test', shard: 7, scope };
  const current = { instance: 'new', epoch: '2' };
  const body = { code: 'DO_SHARD_WAITING', error: 'execution rejected before start',
    reason: 'waiting for the previous term to finish' };
  const waiting = { namespaceId: 'test', shard: 7, lastOpenTerm: '1', candidateTerm: '2',
    requiredAnswers: 2, receivedAnswers: 1, missingPartners: ['c'] };
  const term = { node: 'a', key: 'do/test/shards/7/terms/00000001.end', method: 'PUT', status: 200 };
  const check = ({ reply, owner, wait, bucket = [term] } = {}) => checkUnopened(
    { status: 503, text: JSON.stringify({ ...body, ...reply }) },
    { owner: { ...current, waiting: [{ ...waiting, ...wait }], ...owner }, bucket }, root, current);
  check();
  for (const bad of [
    { reply: { code: 'RESULT_UNCERTAIN' } }, { reply: { error: 'execution result uncertain' } },
    { reply: { reason: 'owner recovery is pending' } }, { owner: { instance: 'old' } },
    { owner: { waiting: [] } }, { wait: { shard: 8 } }, { wait: { candidateTerm: '3' } },
    { wait: { receivedAnswers: 2 } }, { bucket: null }, { bucket: [] },
    { bucket: [term, { ...term, key: term.key.replace('1.end', '2') }] },
    { bucket: [term, { key, method: 'GET' }] },
  ]) assert.throws(() => check(bad));
});

test('a missing finish answer requires observed session loss on the same returning node', () => {
  const current = { instance: 'new', epoch: '2' };
  const retired = { connected: false, connecting: false, disconnects: 1 };
  const active = { connected: true, connecting: false, disconnects: 0 };
  const state = { membership: current, durableLog: { nodeEpoch: '2', peerSessions: { b: active, c: retired } } };
  checkDisconnected(state, current, ['c']);
  const both = () => checkDisconnected(state, current, ['b', 'c']);
  for (const b of [undefined, active, { ...retired, disconnects: 0 },
    { ...retired, connected: true }, { ...retired, connecting: true }]) {
    state.durableLog.peerSessions.b = b;
    assert.throws(both);
  }
  state.durableLog.peerSessions.b = retired;
  both();
  state.membership = { ...current, instance: 'old' };
  assert.throws(both);
  state.membership = current;
  state.durableLog.nodeEpoch = '1';
  assert.throws(both);
});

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

test('a node returning at member epoch 9 can open shard term 2', () => {
  const root = { node: 'a', namespaceId: 'space', shard: 3 };
  const old = { epoch: '8', instance: 'old' };
  const current = { epoch: '9', instance: 'new' };
  const encode = value => Buffer.from(JSON.stringify(value)).toString('base64');
  const scope = { namespaceId: 'space', shard: 3, format: 2, nodeId: 'a' };
  const events = [old, current].flatMap((owner, i) => {
    const key = 'do/space/shards/3/terms/' + String(i + 1).padStart(8, '0');
    const common = { method: 'PUT', status: 200, node: root.node };
    const record = { ...scope, term: i + 1, nodeEpoch: owner.epoch, instance: owner.instance,
      nonce: String(i).repeat(32), partners: ['b', 'c'], confirmations: 1 };
    const put = { ...common, key, begin: i * 4 + 1, end: i * 4 + 2, bytes: encode(record) };
    if (i) return [put];
    return [put, { ...common, key: key + '.end', begin: 3, end: 4,
      bytes: encode({ ...scope, term: 1, nodeEpoch: current.epoch, kind: 'taken' }) }];
  });
  assert.equal(servingTerm(events, root, current, old), '2');
  assert.throws(() => servingTerm(events.slice(0, -1), root, current, old), /unexpected term/);
  assert.throws(() => servingTerm(events, root, { ...current, epoch: '10' }, old));
  events[1].bytes = encode({ ...scope, term: 1, nodeEpoch: current.epoch, kind: 'continued' });
  assert.throws(() => servingTerm(events, root, current, old));
});

test('a cursor for the old matching main must agree with its verified receipt', () => {
  const { endpoint } = history([put], scope, 1);
  const id = 'e'.repeat(64);
  const fields = ['boot', '1', 'a'.repeat(32), 'node-2', '9', scope, '1', '2'];
  const receipt = Buffer.from(['COWPOS01', ...fields, ''].join('\n'));
  const payload = Buffer.alloc(112);
  payload.write(id);
  payload.writeBigUInt64BE(7n, 64);
  payload.writeBigUInt64BE(endpoint.last, 72);
  payload.writeBigUInt64BE(endpoint.after, 80);
  payload.writeUInt32BE(endpoint.size, 88);
  function cursor() {
    const body = Buffer.concat([Buffer.from(['COWWAL01', ...fields, ''].join('\n')), payload]);
    return Buffer.concat([body, Buffer.from(digest(body))]);
  }
  const check = bytes => cursorState(bytes, receipt, endpoint, id);
  assert.equal(check(undefined), 'missing');
  assert.equal(check(cursor()), 'backfilled');
  assert.equal(check(cursor().subarray(1)), 'invalid');
  payload.writeUInt32BE(2, 92);
  assert.equal(check(cursor()), 'frames');
  payload.writeBigUInt64BE(endpoint.last + 1n, 72);
  assert.equal(check(cursor()), 'different');
});
