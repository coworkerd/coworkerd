import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { checkTenantOutage } from './tenant-availability.mjs';
import { deployBook, requireDeleted, restartCold, runProbe } from './combined-root.mjs';

const policy = `export default { fetch(request, env) {
  return Response.json({ policy: 'guard-v1', source: env.COWORKERD_OUTBOUND_SOURCE });
} };`;

function lease({ membership }) {
  const { epoch, instance, leaseStatus, selfExpired, selfExpiries } = membership;
  assert.ok(epoch && instance);
  assert.equal(leaseStatus, 'active');
  assert.equal(selfExpired, false);
  assert.equal(selfExpiries, 0);
  return { epoch, instance };
}

async function run(cluster, barriers) {
  const warm = await cluster.tenant('warm');
  const cold = await cluster.tenant('cold');
  await cluster.deploy(warm, 'guard', policy);
  const books = [];
  for (const tenant of [warm, cold]) {
    await cluster.api(tenant.path, { method: 'PATCH', body: { outbound: { worker: 'warm/guard' } } });
    books.push(await deployBook(cluster, tenant, barriers));
  }
  const [loaded, other] = books;
  assert.notEqual(loaded.namespaceId, other.namespaceId);
  const before = lease(await restartCold(cluster, barriers, ['warm', 'cold']));
  const original = await loaded.write();

  // The shared check requires a real failed watch poll, a named cold refusal
  // without dispatch, continued warm service and the first cold success.
  await checkTenantOutage(cluster, barriers);
  const current = await cluster.state(loaded.node);
  const { epoch, leaseStatus, selfExpired, selfExpiries } = current.membership;
  barriers.observe(barriers.step(loaded.node, 'lease-after-outage', before.epoch, 1),
    { epoch, leaseStatus, selfExpired, selfExpiries });
  assert.deepEqual(lease(current), before, 'lost the original holder during the storage pause');
  console.log('Cold lookup recovered on the original lease', { epoch, selfExpiries });
  await loaded.read(original);
  const adjacent = await other.write();
  assert.notEqual(original.id, adjacent.id);
  const refused = await loaded.remove();
  await other.read(adjacent);
  console.log('Root recovered and adjacent class survived deletion', { refused });
  requireDeleted(refused);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  await runProbe('combined-outage', {
    singleNode: true, nodeComposeResources: { cpus: 2 },
    // A failed poll and cold lookup must fit inside the original lease.
    // Keep membership defaults and shorten only the node's storage waits.
    configureNode: () => ({
      storage: { endpoint: 'http://storage:8333', credentialsFile: '/var/lib/coworkerd-secrets/server.json',
        readTimeoutMs: 1000, max503Retries: 0 },
      egress: { defaultPolicy: 'deny', clusterAddresses: ['apiserver:8940'] },
    }),
  }, run);
}
