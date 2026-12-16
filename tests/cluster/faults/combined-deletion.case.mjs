import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { json, request } from '../cluster.mjs';
import { keys } from './first-smoke-relay.mjs';

const tenant = '/v1/tenants/smoke';
const created = event => event.method === 'PUT' && event.conditional && event.status === 200;

export function checkLateCreate({ events, overflow }, boundary, key, namespaces) {
  assert.ok(!overflow && Number.isSafeInteger(boundary), 'missing release boundary');
  const before = events.filter(e => e.end <= boundary);
  const after = events.filter(e => e.start > boundary);
  const mark = before.find(e => e.key === keys.deleted && created(e));
  assert.ok(mark, 'missing permanent tenant mark before release');
  for (const id of namespaces) {
    const registration = before.find(e => e.key === 'namespaces/' + id && created(e));
    const deletion = before.find(e => e.key === 'namespaces/' + id + '.deleted' && created(e));
    assert.ok(registration && deletion && registration.end < deletion.start && deletion.end < mark.start,
      'missing namespace registration or deletion before tenant mark');
  }
  const late = after.filter(e => e.key === key && created(e));
  assert.equal(late.length, 1, 'the delayed create must actually land');
  const [put] = late;
  const scan = after.find(e => e.method === 'LIST' && e.key === keys.manifests && e.after === key &&
    e.status === 200 && e.start > put.end);
  assert.ok(scan, 'missing successor scan for the delayed create');
  assert.ok(after.some(e => e.method === 'GET' && e.key === keys.deleted && e.start > scan.end &&
    [200, 206].includes(e.status)), 'missing final tenant mark check');
  assert.deepEqual(after.filter(e => e.method === 'PUT' && e !== put).map(e => e.key), [],
    'publication after permanent deletion');
  return { permanent: mark.end, release: boundary, stored: put.end, scanned: scan.end };
}

export function lateRefusal(reply) {
  const { code } = json(reply, reply.status, 'late PATCH');
  assert.ok((reply.status === 409 && code === 'CONFLICT') ||
    (reply.status === 503 && code === 'STORAGE_UNAVAILABLE'), 'late PATCH must fail definitively');
  return code;
}

async function run(cluster, barriers) {
  async function command(operation, cleanup = false) {
    return JSON.parse(await cluster.compose(['exec', '-T', 'combined-relay', 'node', '/combined-relay.mjs',
      operation], { cleanup, timeout: 20000 }));
  }

  await cluster.api('/v1/tenants', { method: 'POST', body: { id: 'smoke' } });
  const first = tenant + '/databases/first';
  const other = tenant + '/databases/other';
  const create = async path => (await cluster.api(path, { method: 'POST' })).database.namespaceId;
  const ids = [await create(first), await create(other)];
  ids.forEach(id => assert.match(id, /^[0-9a-f]{64}$/));
  assert.notEqual(ids[0], ids[1]);
  const removed = await cluster.api(first, { method: 'DELETE' });
  assert.equal(removed.database.namespaceId, ids[0]);
  assert.equal((await cluster.api(first, { status: 404 })).code, 'NOT_FOUND');
  assert.equal((await cluster.api(other)).database.namespaceId, ids[1]);

  const revision = String(BigInt(removed.revision) + 1n);
  const key = keys.manifest(revision);
  const step = barriers.step('apiserver', 'create-manifest', key, 1);
  const hold = barriers.hold(step);
  barriers.onCleanup(() => command('release', true));
  assert.equal((await command('arm/' + revision)).key, key);
  const edit = request(cluster.urls.apiserver, tenant, {
    method: 'PATCH', body: { defaultLimits: { cpuMs: 31 } }, token: cluster.admin, timeout: 30000,
  }).then(reply => {
    barriers.clientResult(step, { status: reply.status });
    return reply;
  });
  const pending = await Promise.race([command('held'), edit.then(() => assert.fail('edit returned before hold'))]);
  const wait = barriers.reach(step, pending);
  assert.deepEqual(await hold.reached, { key, conditional: true });
  const deleted = await cluster.api(tenant, { method: 'DELETE', timeout: 15000 });
  assert.equal(deleted.deleted, true);
  assert.deepEqual(barriers.clientResults, [], 'edit returned during deletion');
  hold.release();
  await wait;
  const release = await command('release');
  assert.equal(release.held, true);
  const reply = await edit;
  const code = lateRefusal(reply);
  // Capture before any subsequent API lookup could supply a missing check.
  const proof = checkLateCreate(await command('trace'), release.order, key, ids);
  barriers.observe(step, proof);
  assert.equal((await cluster.api(tenant, { status: 404 })).code, 'TENANT_NOT_FOUND');
  assert.equal((await cluster.api('/v1/tenants', {
    method: 'POST', body: { id: 'smoke' }, status: 409,
  })).code, 'CONFLICT');
  console.log('Late manifest', { revision, ...proof, status: reply.status, code });
}

export default {
  name: 'combined-deletion',
  options: { singleNode: true, composeOverlay: fileURLToPath(new URL('./combined-relay.yml', import.meta.url)) },
  run,
};
