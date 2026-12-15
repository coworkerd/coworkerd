import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { checkTenantOutage } from './tenant-availability.mjs';

// Use real HTTP for the client and a controlled status reader and storage
// process. Hold the cold response until the warm request arrives.
async function exercise(fault) {
  let phase = 'ready', loaded = false;
  // On the successful path the first status after each transition still
  // describes the previous poll. Requests must wait for the new result.
  let pendingPoll = false;
  const calls = [];
  const warm = Promise.withResolvers();
  let warmDuringOutage = 0;
  const server = createServer(async (req, res) => {
    const tenant = req.url.split('/')[1];
    calls.push([pendingPoll ? 'before-poll' : phase, req.headers.host, req.url]);
    const cold = tenant === 'cold';
    const reply = (status, body) => res.writeHead(status, { 'content-type': 'application/json' })
      .end(JSON.stringify(body));
    if (phase === 'paused') {
      if (cold) {
        await warm.promise;
        if (fault === 'delay') res.setHeader('Retry-After', '1');
        return reply(fault === 'absent' ? 404 : 503, {
          code: fault === 'limited' ? 'MISS_LIMIT' : 'STORAGE_UNAVAILABLE',
          dispatched: fault === 'dispatch', retryable: fault !== 'permanent',
        });
      }
      ++warmDuringOutage;
      warm.resolve();
    }
    if (cold) {
      const first = !loaded;
      loaded = true;
      if (first && fault === 'cached') return reply(404, { code: 'ROUTE_NOT_FOUND' });
    }
    reply(200, {
      policy: phase === 'paused' && fault === `policy-${warmDuringOutage}` ? 'other' : 'guard-v1',
      source: { tenant: cold && fault === 'source' ? 'warm' : tenant, worker: `${tenant}/caller`, version: 'v1' },
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const cluster = {
    nodes: ['node'],
    urls: { node: `http://127.0.0.1:${server.address().port}` },
    async state() {
      const down = pendingPoll ? phase === 'restored' : phase === 'paused';
      pendingPoll = false;
      return {
        server: { pid: down && fault === 'pid' ? 2 : 1,
          startedAtUnixMs: phase === 'restored' && fault === 'restart' ? 2 : 1 },
        deployment: { watchConnected: !down, watchLastError: down ? 'unavailable' : '',
          pollFailures: phase === 'ready' ? 0 : 1 },
        warm: !(down && fault === 'clear'),
        cold: (loaded && fault !== 'unpublished') || (fault === 'eager' && phase === 'ready') ||
          (fault === 'partial' && down && warmDuringOutage > 0) ||
          (fault === 'prefetch' && phase === 'restored'),
      };
    },
  };
  const processes = new Map([['storage', {
    async stop(mode) {
      assert.equal(mode, 'pause');
      assert.equal(phase, 'ready');
      phase = 'paused';
      pendingPoll = !fault;
    },
    async restore() {
      assert.equal(phase, 'paused');
      phase = 'restored';
      pendingPoll = !fault;
    },
  }]]);
  try {
    await withBarriers('tenant-availability', b => checkTenantOutage(cluster, b, (s, name) => s[name]),
      { processes, timeoutMs: 5000 });
    return calls;
  } finally {
    warm.resolve();
    server.close();
    server.closeAllConnections();
    assert.equal(phase, fault === 'eager' ? 'ready' : 'restored');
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
    ['unpublished', /cold residency/], ['clear', /warm tenant lost/],
    ['pid', /PID changed/], ['restart', /node restarted/],
  ]) await assert.rejects(exercise(fault), expected);
});
