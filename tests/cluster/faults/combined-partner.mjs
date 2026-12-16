import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { eventually } from '../cluster.mjs';
import { deployBook, requireCold, requireDeleted, restartCold, runProbe } from './combined-root.mjs';
import { keys as bucket } from './first-smoke-relay.mjs';
import { oxKeys } from './ox.mjs';
import { peerLink, peerLinkOptions } from './peer-link.mjs';

const put = e => e.method === 'PUT' && e.status === 200;

export function latePartner(events, { held, boundary, denied }, expected) {
  const { node, namespaceId, shard, id, epoch, peers, wholeTenant } = expected;
  assert.ok(Number.isSafeInteger(boundary) && held.length, 'no release boundary');
  const registered = 'namespaces/' + namespaceId;
  const registration = events.find(e => e.client === 'api' && e.key === registered && e.conditional && put(e));
  const mark = events.find(e => e.client === 'api' && e.key === registered + '.deleted' && e.conditional && put(e));
  assert.ok(registration && mark && mark.end <= boundary, 'missing permanent namespace mark');
  let tenantDeleted;
  if (wholeTenant) {
    const permanent = events.find(e => e.client === 'api' && e.key === bucket.deleted && e.conditional && put(e));
    assert.ok(permanent && mark.end < permanent.start && permanent.end <= boundary,
      'tenant deletion must follow namespace deletion before release');
    tenantDeleted = permanent.end;
  }
  assert.ok(denied.every(order => order < mark.end), 'owner still uploading after deletion');
  const writes = events.filter(e => put(e) && e.parsed?.namespaceId === namespaceId);
  const owner = kind => writes.find(e => e.client === node && e.parsed.kind === kind &&
    e.parsed.shard === shard && e.parsed.term === '1');
  const locator = owner('locator');
  const start = owner('start');
  assert.ok(locator && start && locator.parsed.nodeId === node && locator.parsed.memberEpoch === String(epoch) &&
    registration.end < locator.start && locator.end < start.start, 'wrong owner or start');
  const late = events.filter(e => e.method === 'PUT' && e.start > mark.end &&
    (e.key.startsWith('do/' + namespaceId + '/') || e.parsed?.namespaceId === namespaceId));
  const files = [];
  for (const item of held) {
    assert.ok(peers.includes(item.node) && item.conditional && item.order < mark.start, 'foreign or new request');
    const index = late.findIndex(e => e.client === item.node && e.key === item.key);
    assert.ok(index >= 0, 'held request never reached storage');
    const [file] = late.splice(index, 1);
    const p = file.parsed;
    assert.ok(file.start > boundary && file.conditional && [200, 412].includes(file.status) &&
      p?.kind === 'small-log' && p.namespaceId === namespaceId && p.objectId === id && p.number === 0 &&
      p.term === '1' && p.first === '1',
      'wrong partner file');
    // Two partners can race for the same immutable hint. A 412 proves
    // the second attempt only when the relay also saw the winning PUT.
    const hint = events.find(e => e.client === item.node && e.method === 'PUT' && e.conditional &&
      [200, 412].includes(e.status) && e.parsed?.kind === 'hint' && e.parsed.namespaceId === namespaceId &&
      e.parsed.dueUnixMs === '0' && e.parsed.objectId === id && e.parsed.shard === shard &&
      e.parsed.term === p.term && e.parsed.generation === p.generation && e.parsed.commit === p.last);
    assert.ok(hint && start.end < hint.start && hint.end <= item.order, 'missing due-now partner hint');
    const winner = writes.find(e => e.key === hint.key && peers.includes(e.client) &&
      e.digest && e.digest === hint.digest && e.end <= item.order);
    assert.ok(winner && !events.some(e => e.method === 'DELETE' && e.key === hint.key &&
      e.start >= winner.start && e.start <= item.order), 'partner hint absent at upload');
    files.push({ partner: item.node, hint: hint.end, received: item.order, stored: file.end, status: file.status });
  }
  assert.ok(files.some(f => f.status === 200), 'late upload did not land');
  assert.equal(late.length, 0, 'new write after namespace deletion');
  return { node, shard, epoch, start: start.end, deleted: mark.end, tenantDeleted, boundary, files };
}

export function requireTenantDeleted(outcome) {
  assert.deepEqual(outcome, { status: 404, code: 'ROUTE_NOT_FOUND', dispatched: false, retryable: false });
}

export function requireHiddenBinding(samples, nodes, ingress) {
  const expected = [ingress, ...nodes.filter(n => n !== ingress)].map(peer => ({
    peer, phase: 'binding', status: 200, present: false, hasGetByName: false,
  }));
  expected.push({ ...expected[0], phase: 'fresh-binding' });
  assert.deepEqual(samples, expected, 'the deleted class must be absent on every caller, including a fresh one');
}

export function checkClassDeletion(refused, samples, nodes, ingress) {
  const failures = [];
  try { requireDeleted(refused); } catch (error) { failures.push(error); }
  try { requireHiddenBinding(samples, nodes, ingress); } catch (error) { failures.push(error); }
  if (failures.length) throw new AggregateError(failures, failures.map(error => error.message).join('\n'));
}

async function run(cluster, barriers, parser, mode) {
  const wholeTenant = mode === '--tenant';
  const forwarded = wholeTenant || mode === '--forwarded';
  const command = async (operation, cleanup = false) => JSON.parse(await cluster.compose([
    'exec', '-T', 'partner-relay', 'node', '/combined-partner-relay.mjs', operation,
  ], { cleanup, timeout: 20000 }));
  const tenant = await cluster.tenant('smoke');
  const book = await deployBook(cluster, tenant, barriers, { forwarded });
  const { node, namespaceId, id, ingress } = book;
  assert.equal(ingress !== node, forwarded);
  const peers = cluster.nodes.filter(n => n !== node);
  assert.equal(peers.length, 2);
  // Trial loads may have warmed the destination. Change its registration
  // before first use, then wait for both peers to see the new identity.
  let cold;
  if (forwarded) {
    cold = await restartCold(cluster, barriers, [tenant.name], node);
    await eventually('both peers see the restarted owner', async () => {
      for (const peer of peers) {
        const { membership } = await cluster.state(peer);
        const seen = membership.members.find(m => m.nodeId === node);
        assert.equal(seen?.epoch, cold.membership.epoch);
        assert.equal(seen.state, 'active');
      }
    });
  }
  const link = await peerLink(cluster, barriers, ...peers);
  const initial = await cluster.state(node);
  const { epoch } = initial.membership;
  if (cold) {
    assert.equal(epoch, cold.membership.epoch);
    requireCold(initial, [tenant.name]);
    console.log('Cold destination before forwarded call', { node, epoch });
  }
  const step = barriers.step(node, 'partner-upload', namespaceId + '/' + id, 1);
  const gate = barriers.hold(step);
  barriers.onCleanup(() => command('release', true));
  assert.deepEqual(await command('arm/' + node + '/' + namespaceId + '/' + id), { owner: node });
  const row = await book.write();
  await book.read(row);
  if (forwarded) {
    const active = await cluster.state(node);
    assert.equal(active.membership.epoch, epoch);
    assert.ok(active.deployment.residentTenants.includes(tenant.name), 'forwarded call missed the cold owner');
  }
  console.log('Partnered root', { ingress, node, epoch, shard: book.shard, peers });
  const waiting = barriers.reach(step, await command('held'));
  const request = await gate.reached;
  assert.ok(peers.includes(request.node));
  let release;
  const remove = wholeTenant ? book.removeTenant : book.remove;
  const refused = await remove(async () => {
    gate.release();
    await waiting;
    release = await command('release');
  });
  await link.sample();
  assert.equal((await cluster.state(node)).membership.epoch, epoch);
  const trace = await command('trace');
  assert.ok(!trace.overflow);
  const keys = await oxKeys(parser, trace.events.map(e => e.key), { signal: barriers.signal });
  const evidence = latePartner(trace.events.map((e, i) => ({ ...e, parsed: keys[i].parsed })),
    release, { ...book, epoch, peers, wholeTenant });
  barriers.observe(step, evidence);
  console.log('Late partner upload', { refused, ...evidence });
  if (wholeTenant) return requireTenantDeleted(refused);
  // Preserve the original client result. A later environment check can
  // establish absence of the binding but cannot explain an uncertain call.
  if (!forwarded) return requireDeleted(refused);
  const samples = await book.inspectBinding();
  checkClassDeletion(refused, samples, cluster.nodes, ingress);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const mode = process.argv[3];
  const names = new Map([[undefined, 'combined-partner'], ['--forwarded', 'combined-forwarded'],
    ['--tenant', 'combined-tenant']]);
  assert.ok(names.has(mode) && process.argv.length <= 4, 'expected --forwarded, --tenant or no option');
  const peer = peerLinkOptions();
  const options = {
    ...peer, composeOverlay: fileURLToPath(new URL('./combined-partner.yml', import.meta.url)),
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3000, listIntervalMs: 200 },
    configureNode: node => ({
      ...peer.configureNode(node),
      storage: { endpoint: 'http://partner-relay:' + (8334 + Number(node.at(-1))),
        credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
      durableObjects: { segmentIntervalMs: 1000 },
    }),
  };
  await runProbe(names.get(mode), options, (cluster, barriers, parser) => run(cluster, barriers, parser, mode));
}
