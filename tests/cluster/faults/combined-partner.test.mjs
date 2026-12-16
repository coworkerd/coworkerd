import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { text } from 'node:stream/consumers';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { checkClassDeletion, latePartner, requireHiddenBinding, requireTenantDeleted } from './combined-partner.mjs';
import { partnerRelay } from './combined-partner-relay.mjs';
import { deployBook, firstOwner, requireDeleted } from './combined-root.mjs';

const namespaceId = 'a'.repeat(64);
const peers = ['node-1', 'node-2'];
const node = 'node-3';
const id = '15cc97d18bc61f77977ac782c39a518f5b7d2c15825e32d52a204248ca4e6242';
const shard = 887;
const expected = { namespaceId, id, node, epoch: '4', peers, shard };

test('the first request goes directly to the predicted owner of the registered namespace', () => {
  for (const nodes of [[node, ...peers], [...peers, node]]) {
    assert.deepEqual(firstOwner(namespaceId, 1024, nodes), { node, id, shard });
  }
  assert.throws(() => firstOwner(namespaceId, 0, [node]));
});

test('the partner file already in flight may land after deletion, a new one may not', async t => {
  const writes = [];
  const store = createServer(async (req, res) => {
    writes.push(await text(req));
    res.end();
  });
  async function listen(server) {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => server.close());
    return 'http://127.0.0.1:' + server.address().port;
  }
  await listen(store);
  const relay = partnerRelay('127.0.0.1', store.address().port);
  const control = await listen(relay.control);
  const api = await listen(relay.api);
  const owner = await listen(relay.proxy(node));
  const peer = await listen(relay.proxy(peers[0]));
  const command = async op => (await fetch(control + '/' + op)).json();
  const put = async (address, key, body, status = 200) => {
    const result = await fetch(address + '/coworkerd/' + key, { method: 'PUT', body,
      headers: { 'if-none-match': '*' }, signal: AbortSignal.timeout(5000) });
    assert.equal(result.status, status);
    await result.text();
  };
  const registration = 'namespaces/' + namespaceId;
  const file = 'do/' + namespaceId + '/objects/' + id + '/00000000/log0-one';
  await put(api, registration, 'registered');
  await command('arm/' + node + '/' + namespaceId + '/' + id);
  await put(owner, 'locator', 'locator');
  await put(owner, 'start', 'start');
  await put(owner, file, 'owner', 503);
  await put(peer, 'hint', 'hint');
  const upload = put(peer, file, 'file');
  const held = await command('held');
  await put(api, registration + '.deleted', 'mark');
  assert.deepEqual(writes, ['registered', 'locator', 'start', 'hint', 'mark']);
  await put(api, 'tenant-ids/smoke.deleted', 'tenant');
  const release = await command('release');
  assert.deepEqual(release.held, [held]);
  await upload;
  assert.equal(writes.at(-1), 'file');
  const scope = { namespaceId, shard, term: '1' };
  const position = { ...scope, objectId: id, generation: 1 };
  const keys = {
    locator: { kind: 'locator', ...scope, nodeId: node, memberEpoch: '4' },
    start: { kind: 'start', ...scope },
    hint: { kind: 'hint', ...position, commit: '1', dueUnixMs: '0' },
    [file]: { kind: 'small-log', ...position, number: 0, first: '1', last: '1' },
  };
  const events = (await command('trace')).events.map(e => ({ ...e, parsed: keys[e.key] }));
  const check = rows => latePartner(rows, release, { ...expected, wholeTenant: true });
  const permanent = events.find(e => e.key === 'tenant-ids/smoke.deleted');
  const justClass = events.filter(e => e !== permanent);
  assert.equal(latePartner(justClass, release, expected).files[0].partner, peers[0]);
  assert.equal(check(events).tenantDeleted, permanent.end);
  const tenant = fields => check([...justClass, { ...permanent, ...fields }]);
  for (const changed of [{ client: node }, { start: 0 }, { end: release.boundary + 1 },
    { status: 412 }, { conditional: false }, { key: 'tenant-ids/other.deleted' }]) {
    assert.throws(() => tenant(changed), /tenant deletion/);
  }
  for (const row of events) assert.throws(() => check(events.filter(e => e !== row)));
  assert.throws(() => check(events.map(e => e.key === 'hint'
    ? { ...e, parsed: { ...e.parsed, dueUnixMs: '1' } } : e)), /due-now/);
  assert.throws(() => latePartner(events, { ...release, denied: [release.boundary] }, expected), /owner still/);
  const hint = events.find(e => e.key === 'hint');
  const duplicate = { ...hint, status: 412 };
  const conflict = events.map(e => e === hint ? duplicate : e);
  assert.throws(() => check(conflict), /absent at upload/);
  assert.throws(() => check([...conflict, { ...hint, client: peers[1], digest: 'different' }]), /absent at upload/);
  check([...conflict, { ...hint, client: peers[1] }]);
  assert.throws(() => check([...events, { ...hint, method: 'DELETE', start: held.order }]), /absent at upload/);
  const last = events.at(-1);
  const foreign = { ...last, parsed: { ...last.parsed, namespaceId: 'b'.repeat(64) } };
  assert.throws(() => check([...events.slice(0, -1), foreign]), /wrong partner file/);
  assert.throws(() => check([...events, last]), /new write/);
  assert.throws(() => check([...events.slice(0, -1), { ...last, client: node }]), /never reached/);
  assert.throws(() => check([...events.slice(0, -1), { ...last, status: 412 }]), /did not land/);
  assert.throws(() => latePartner(events, { ...release, held: [{ ...held, order: release.boundary }] }, expected),
    /new request/);
});

test('a lost response, generic failure or successful fetch cannot establish deletion', () => {
  for (const [status, code] of [[410, 'NO_BOOK_BINDING'], [409, 'DO_NAMESPACE_UNAVAILABLE'], [503, 'WORKER_INVALID']]) {
    requireDeleted({ status, code });
    assert.throws(() => requireDeleted({ status: 200, code }));
    assert.throws(() => requireDeleted({ status, code: 'RESULT_UNCERTAIN' }));
  }
  assert.throws(() => requireDeleted({ status: 503, code: 'STORAGE_UNAVAILABLE' }));
});

test('the missing tenant route must refuse the first call before dispatch', () => {
  const missing = { status: 404, code: 'ROUTE_NOT_FOUND', dispatched: false, retryable: false };
  requireTenantDeleted(missing);
  assert.throws(() => requireDeleted(missing));
  for (const fields of [{ status: 503 }, { code: 'TENANT_NOT_FOUND' }, { dispatched: true },
    { retryable: true }, { dispatched: undefined }, { retryable: undefined }]) {
    assert.throws(() => requireTenantDeleted({ ...missing, ...fields }));
  }
});

test('one non-owner receives both calls while ownership stays on the predicted shard', async t => {
  const cluster = { nodes: [...peers, node], urls: {}, deploy: async () => {},
    api: async () => ({ status: 'active', namespaceId, shards: 1024 }) };
  const calls = [];
  let value;
  for (const ingress of cluster.nodes) {
    const server = createServer(async (req, res) => {
      calls.push([ingress, req.method, req.url]);
      if (req.method === 'POST') value = JSON.parse(await text(req)).value;
      res.end(JSON.stringify({ id, value, due: null, fired: null }));
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => server.close());
    cluster.urls[ingress] = 'http://127.0.0.1:' + server.address().port;
  }
  for (const forwarded of [true, false]) {
    const ingress = forwarded ? peers[0] : node;
    await withBarriers('root', async b => {
      const book = await deployBook(cluster, { name: 'smoke', path: '/v1/tenants/smoke' }, b, { forwarded });
      assert.equal(book.node, node);
      assert.equal(book.ingress, ingress);
      await book.read(await book.write());
      assert.deepEqual(b.clientResults.map(e => e.step.node), [ingress, ingress]);
      assert.deepEqual(calls.splice(0), ['POST', 'GET'].map(m => [ingress, m, '/smoke/caller?root']));
    });
  }
});

test('the binding must disappear on all callers and after a cold ingress restart', () => {
  const nodes = [node, ...peers];
  const clean = [peers[0], node, peers[1]].map(peer => ({
    peer, phase: 'binding', status: 200, present: false, hasGetByName: false,
  }));
  clean.push({ ...clean[0], phase: 'fresh-binding' });
  const check = samples => requireHiddenBinding(samples, nodes, peers[0]);
  check(clean);
  assert.throws(() => check(clean.slice(0, -1)));
  for (const index of [0, 1, 2, 3]) {
    for (const change of [{ present: true }, { hasGetByName: true }, { status: 503 }]) {
      assert.throws(() => check(clean.with(index, { ...clean[index], ...change })));
    }
  }
  assert.throws(() => check(clean.with(3, clean[0])));
  assert.throws(() => check(clean.with(3, { ...clean[3], peer: node })));
  const missing = { status: 410, code: 'NO_BOOK_BINDING' };
  const uncertain = { status: 503, code: 'RESULT_UNCERTAIN' };
  const visible = clean.with(3, { ...clean[3], present: true });
  checkClassDeletion(missing, clean, nodes, peers[0]);
  assert.throws(() => checkClassDeletion(uncertain, clean, nodes, peers[0]), /unexpected response/);
  assert.throws(() => checkClassDeletion(missing, visible, nodes, peers[0]), /fresh one/);
  assert.throws(() => checkClassDeletion(uncertain, visible, nodes, peers[0]),
    error => error instanceof AggregateError && error.errors.length === 2);
});
