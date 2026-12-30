import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { hash } from '../storage/s3-request.mjs';
import { checkLoads, publication } from './tenant-availability.case.mjs';
import { withBarriers } from './barriers.mjs';
import { checkTenantOutage } from './tenant-availability.mjs';

// Use real HTTP for the client and a controlled status reader and storage
// process. Neither paused request gets a response until both arrive.
async function exercise(fault, priorFailures = 0) {
  let phase = 'ready', loaded = false;
  let warmAfterRecovery = false;
  // A pending sample describes the previous poll. Residency is current.
  let pendingPoll = false, staleSample = false;
  let clockOffset = 0;
  function transition(next, stale) {
    phase = next;
    pendingPoll = true;
    staleSample = stale;
  }
  const calls = [];
  const arrived = new Set();
  const paired = Promise.withResolvers();
  let warmDuringOutage = 0;
  const server = createServer(async (req, res) => {
    const tenant = req.url.split('/')[1];
    calls.push([pendingPoll ? 'before-poll' : phase, req.headers.host, req.url]);
    const cold = tenant === 'cold';
    const reply = (status, body) => res.writeHead(status, { 'content-type': 'application/json' })
      .end(JSON.stringify(body));
    if (phase === 'paused') {
      arrived.add(tenant);
      if (arrived.size === 2) paired.resolve();
      await paired.promise;
      if (cold) {
        if (fault === 'delay') res.setHeader('Retry-After', '1');
        return reply(fault === 'absent' ? 404 : 503, {
          code: fault === 'limited' ? 'MISS_LIMIT' : 'STORAGE_UNAVAILABLE',
          dispatched: fault === 'dispatch', retryable: fault !== 'permanent',
        });
      }
      ++warmDuringOutage;
    }
    if (cold) {
      const first = !loaded;
      loaded = true;
      if (first && fault === 'cached') return reply(404, { code: 'ROUTE_NOT_FOUND' });
    }
    const source = { tenant, worker: `${tenant}/caller`, version: 'v1' };
    if (!cold && phase === 'paused' && fault === 'warm-version') source.version = 'v2';
    if (!cold && phase === 'restored') {
      warmAfterRecovery = true;
      if (fault === 'warm-tenant') source.tenant = 'cold';
      if (fault === 'warm-worker') source.worker = 'warm/other';
    }
    if (cold && fault === 'source') source.tenant = 'warm';
    if (cold && fault === 'cold-worker') source.worker = 'cold/other';
    if (cold && fault === 'cold-version') source.version = 'v2';
    const wrongPolicy = (phase === 'ready' && fault === 'initial-policy') ||
      (phase === 'paused' && fault === `policy-${warmDuringOutage}`) || (cold && fault === 'cold-policy');
    reply(200, { policy: wrongPolicy ? 'other' : 'guard-v1', source });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const cluster = {
    nodes: ['node'],
    urls: { node: `http://127.0.0.1:${server.address().port}` },
    async state() {
      const stale = staleSample;
      staleSample = false;
      // Returning an old result does not complete the next poll.
      pendingPoll = stale;
      const down = stale ? phase === 'restored' : phase === 'paused';
      if (fault === 'delayed-' + phase) clockOffset += 30_001;
      const firstCold = loaded && !warmAfterRecovery;
      const residents = ['default', 'warm'];
      if (fault === 'lost-default' && down && !warmDuringOutage) residents.shift();
      if ((fault === 'clear' && down) || (fault === 'lost-on-restore' && stale && phase === 'restored')) {
        residents.pop();
      }
      const published = loaded && fault !== 'unpublished' && (fault !== 'late' || warmAfterRecovery) &&
        !(fault === 'evicted' && warmAfterRecovery);
      if (published || (fault === 'eager' && phase === 'ready') ||
          (fault === 'partial' && down && warmDuringOutage > 0) ||
          (fault === 'transient' && down && warmDuringOutage === 1) ||
          (fault === 'prefetch' && phase === 'restored') ||
          (fault === 'early-pause' && phase === 'paused' && stale) ||
          (fault === 'early-restore' && phase === 'restored' && stale) ||
          (fault === 'first-failure' && down && !warmDuringOutage)) {
        residents.push('cold');
      }
      const server = {
        pid: (down && fault === 'pid') || (firstCold && fault === 'cold-pid') ? 2 : 1,
        startedAtUnixMs: phase === 'restored' && fault === 'restart' ? 2 : 1,
      };
      if (fault === 'initial-pid') server.pid = 0;
      if (fault === 'initial-start') server.startedAtUnixMs = 0;
      const deployment = {
        watchConnected: !down, watchLastError: down ? 'unavailable' : '',
        pollFailures: phase === 'ready' || (stale && !down) ? 0 : 1,
        residentTenants: fault === 'missing' && down ? undefined : residents,
        failedRefreshes: down ? ['warm'] : [],
      };
      if (phase === 'ready' && fault === 'initial-watch') deployment.watchConnected = false;
      if (down && fault === 'reconnected-' + warmDuringOutage) deployment.watchConnected = true;
      // Hold just one field behind, with the other fields already current.
      if (stale && phase === 'paused') {
        if (fault === 'pause-watch') Object.assign(deployment, { pollFailures: 1, watchLastError: 'unavailable' });
        if (fault === 'count') Object.assign(deployment, { watchConnected: false, watchLastError: 'unavailable' });
        if (fault === 'error') Object.assign(deployment, { watchConnected: false, pollFailures: 1 });
      }
      if (down && fault === 'missing-error') delete deployment.watchLastError;
      if (stale && fault === 'recovery-watch') deployment.watchLastError = '';
      if (stale && fault === 'uncleared') deployment.watchConnected = true;
      deployment.pollFailures += priorFailures;
      return { server, deployment };
    },
  };
  const processes = new Map([['storage', {
    async stop(mode) {
      assert.equal(mode, 'pause');
      assert.equal(phase, 'ready');
      transition('paused', !fault || ['early-pause', 'pause-watch', 'count', 'error'].includes(fault));
    },
    async restore() {
      assert.equal(phase, 'paused');
      transition('restored', !fault || ['early-restore', 'lost-on-restore', 'recovery-watch', 'uncleared'].includes(fault));
    },
  }]]);
  try {
    const now = fault?.startsWith('delayed-') ? () => performance.now() + clockOffset : undefined;
    await withBarriers('tenant-availability', b => checkTenantOutage(cluster, b, now),
      { processes, timeoutMs: 5000 });
    return calls;
  } finally {
    paired.resolve();
    server.close();
    server.closeAllConnections();
    assert.equal(phase, fault === 'eager' || fault?.startsWith('initial-') ? 'ready' : 'restored');
  }
}

test('only the warm policy path serves while storage is paused, then cold succeeds once', async () => {
  const calls = await exercise();
  for (const [, host] of calls) assert.equal(host, 'localhost');
  const paths = phase => calls.filter(([at]) => at === phase).map(([, , path]) => path);
  assert.deepEqual(paths('before-poll'), []);
  assert.deepEqual(paths('ready'), ['/warm/caller']);
  assert.deepEqual(paths('paused').sort(), ['/cold/caller', '/warm/caller', '/warm/caller']);
  assert.deepEqual(paths('restored'), ['/cold/caller', '/warm/caller']);
});

test('reject other refusals, stale policy and a failed first cold retry', async () => {
  for (const [fault, expected] of [
    ['limited', /MISS_LIMIT/], ['delay', /unexpected miss delay/], ['absent', /HTTP 404/],
    ['dispatch', /cold request dispatched/], ['permanent', /non-retryable/],
    ['policy-1', /wrong outbound policy/], ['policy-2', /wrong outbound policy/],
    ['source', /wrong outbound policy/], ['cached', /cold: HTTP 404/],
  ]) await assert.rejects(exercise(fault), expected);
});

test('reject eager loading, partial publication, eviction and restarts', async () => {
  for (const [fault, expected] of [
    ['eager', /cold residency/], ['partial', /cold residency/], ['prefetch', /cold residency/],
    ['unpublished', /cold residency/], ['evicted', /cold residency/], ['clear', /warm tenant lost/],
    ['missing', /missing residentTenants array/],
    ['pid', /PID changed/], ['restart', /node restarted/],
  ]) await assert.rejects(exercise(fault), expected);
});

for (const [sample, expected] of [
  ['early-pause', /cold residency/], ['first-failure', /cold residency/],
  ['early-restore', /cold residency/], ['lost-on-restore', /warm tenant lost/],
]) {
  test('check residency on the ' + sample + ' sample', async () => {
    await assert.rejects(exercise(sample), expected);
  });
}

test('the first cold success must publish before warm runs again', async () => {
  await assert.rejects(exercise('late'), /cold residency/);
  await assert.rejects(exercise('cold-pid'), /node PID changed/);
});

test('check each warm caller field independently of the policy marker', async () => {
  for (const field of ['tenant', 'worker', 'version']) {
    await assert.rejects(exercise('warm-' + field), /wrong outbound policy or caller for warm/);
  }
});

test('reject cold publication withdrawn by the second warm request', async () => {
  await assert.rejects(exercise('transient'), /cold residency/);
});

test('check warm-up policy and each recovered cold field independently', async () => {
  await assert.rejects(exercise('initial-policy'), /wrong outbound policy or caller for warm/);
  for (const field of ['policy', 'worker', 'version']) {
    await assert.rejects(exercise('cold-' + field), /wrong outbound policy or caller for cold/);
  }
});

test('require initial process identity, connected watch and default residency', async () => {
  await assert.rejects(exercise('initial-pid'), /invalid node PID/);
  await assert.rejects(exercise('initial-start'), /invalid node start/);
  await assert.rejects(exercise('initial-watch'), /initial watch/);
  await assert.rejects(exercise('lost-default'), /default tenant lost/);
});

test('the watch stays disconnected across both paused observations', async () => {
  for (const n of [1, 2]) await assert.rejects(exercise('reconnected-' + n), /watch reconnected/);
});

test('wait for the failure count, error and recovery independently', async () => {
  await assert.rejects(exercise('missing-error'), /missing poll error/);
  for (const fault of ['pause-watch', 'count', 'error', 'recovery-watch', 'uncleared']) {
    const calls = await exercise(fault);
    assert.deepEqual(calls.filter(([at]) => at === 'before-poll'), [], fault);
  }
});

test('a disconnected watch with five past failures must wait for the sixth', async () => {
  // The first paused sample already reports the error, but the count is still five.
  const calls = await exercise('count', 5);
  assert.deepEqual(calls.filter(([at]) => at === 'before-poll'), []);
});

test('a successful poll returned after the fixture deadline is too late', async () => {
  await assert.rejects(exercise('delayed-paused'), /no failed storage poll/);
  await assert.rejects(exercise('delayed-restored'), /storage poll did not recover/);
});

test('confirmed tenant objects keep their keys and bytes through cold readback', () => {
  const change = { writer: '0123456789abcdef', sequence: '7' };
  const put = (key, body, start) => ({
    client: 'api', method: 'PUT', key, start, end: start + 1, status: 200, conditional: true, digest: hash(body),
  });
  const cold = put('tenants/cold/packages/' + hash('cold'), 'cold', 1);
  const manifest = put('tenants/cold/manifest/0000000003', 'cold manifest', 5);
  const intent = { ...put('cluster/changes/pending/' + manifest.key, '1', 3), conditional: false };
  const cleanup = { client: 'api', key: intent.key, method: 'DELETE', status: 204, start: 9, end: 10 };
  const position = put('cluster/changes/0123456789abcdef/0000000007',
    '{"format":2,"revisions":{"cold":"3"},"deletedNamespaces":[],"claimedHostnames":[]}', 7);
  const confirm = (object, pending = intent, removed = cleanup, ...extra) =>
    publication([object, pending, manifest, position, removed, ...extra],
      { tenant: 'cold', revision: '3', change, code: { packages: hash('cold') } });
  const result = confirm(cold);
  assert.throws(() => confirm(cold, { ...intent, key: intent.key + '0' }), /expected one write/);
  assert.throws(() => confirm(cold, { ...intent, digest: hash('2') }), /wrong bytes/);
  assert.throws(() => confirm(cold, { ...intent, end: manifest.start }), /preceded its intent/);
  assert.throws(() => confirm(cold, intent, { ...cleanup, key: manifest.key }), /expected one intent cleanup/);
  assert.throws(() => confirm(cold, intent, { ...cleanup, start: position.end }), /premature intent cleanup/);
  assert.throws(() => confirm(cold, intent, { ...cleanup, status: 503 }), /unconfirmed/);
  assert.throws(() => confirm(cold, intent, cleanup, cleanup), /expected one intent cleanup/);
  assert.throws(() => confirm(cold, intent, cleanup, { ...intent, key: 'unexpected' }), /unexpected bucket mutation/);
  assert.throws(() => confirm({ ...cold, digest: hash('warm') }), /wrong bytes/);
  assert.throws(() => confirm({ ...cold, key: 'tenants/warm/packages/' + cold.digest }), /expected one write/);

  const warm = put('tenants/warm/packages/' + hash('warm'), 'warm', 9);
  const read = (object, start) => ({ ...object, client: 'node', method: 'GET', start, end: start + 1 });
  function verify(...last) {
    checkLoads([read(warm, 11), read(manifest, 14), ...last], [warm], [result.manifest, ...result.objects], 13);
  }
  verify(read(cold, 16));
  assert.throws(() => verify(read(cold, 16), read(cold, 12)), /unexpected code read/);
  assert.throws(() => verify(read(cold, 16), read(warm, 18)), /unexpected code read/);
  assert.throws(() => verify(read(cold, 11)), /missing exact readback/);
  assert.throws(() => verify(read({ ...cold, digest: warm.digest }, 16)), /missing exact readback/);
});
