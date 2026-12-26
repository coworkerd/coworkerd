import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { durableGatedCases } from './cases.mjs';
import { eventually, json, notReady, request } from './cluster.mjs';
import endRace from './faults/ownership-end-race.case.mjs';
import { termName } from './faults/ownership-chain.mjs';
import { place } from './faults/takeover-live.mjs';
import { storePauseLeaseReturn } from './lease-return.mjs';

const owner = 'node-1';
const namespaceId = 'a'.repeat(64);
const urls = { [owner]: 'http://one.test', 'node-2': 'http://two.test', apiserver: 'http://api.test' };
const refusal = (code, extra = {}) => Response.json({ code, dispatched: false, retryable: true, ...extra }, { status: 503 });

test('only explicitly pending observations are polled, and timeouts keep the first observation', async () => {
  let calls = 0;
  assert.equal(await eventually('membership', () => {
    if (++calls === 1) notReady('one member');
    return 'two members';
  }, { interval: 0 }), 'two members');
  assert.equal(calls, 2);
  await assert.rejects(eventually('membership', () => notReady('one member'), { timeout: 0 }),
    /1 pending observations, first: one member/);
  const failure = new TypeError('broken probe');
  await assert.rejects(eventually('probe', () => {
    if (++calls === 3) throw failure;
  }), error => error.cause === failure);
  assert.equal(calls, 3);
});

for (const [name, first, error] of [
  ['stale 200', () => Response.json({ v: 'old' }), /old/],
  ['malformed 200', () => new Response('broken'), /broken/],
  ['500', () => new Response('server error', { status: 500 }), /HTTP 500/],
  ['uncertain 503', () => refusal('RESULT_UNCERTAIN'), /RESULT_UNCERTAIN/],
  ['non-retryable 503', () => refusal('DO_RECOVERING', { retryable: false }), /DO_RECOVERING/],
  ['dispatched 503', () => refusal('DO_RECOVERING', { dispatched: true }), /DO_RECOVERING/],
]) {
  test('eventually keeps the first ' + name, async t => {
    let calls = 0;
    t.mock.method(globalThis, 'fetch', async () => ++calls === 1 ? first() : Response.json({ v: 'right' }));
    await assert.rejects(eventually('read', async () => {
      const reply = await request(urls[owner], '/read');
      assert.equal(json(reply, 200, 'read').v, 'right');
    }), error);
    assert.equal(calls, 1);
  });

  test('ownership-end-race rejects the first ' + name, async t => {
    const probe = race(t, id => name === 'stale 200' ? Response.json({ id, value: 'old' }) : first());
    await assert.rejects(probe.run(), error);
    assert.equal(probe.calls(), 1);
  });
}

test('ownership-end-race waits for the previous term to finish', async t => {
  const probe = race(t, () => refusal('DO_SHARD_WAITING'));
  await probe.run();
  assert.equal(probe.calls(), 5);
});

const connectError = code => new TypeError('fetch failed', { cause: Object.assign(new Error(code), { code }) });

test('only a just-started partner waits for a refused connection, once per start', async t => {
  const log = t.mock.method(console, 'log', () => {});
  let attempts = 0;
  const probe = race(t, () => refusal('DO_SHARD_WAITING'), state => {
    if (++attempts === 1) throw connectError('ECONNREFUSED');
    return Response.json(state);
  });
  await probe.run();
  assert.equal(attempts, 3);
  assert.equal(log.mock.callCount(), 2);
  assert.match(log.mock.calls[0].arguments[0], /listener waits for ECONNREFUSED: 1$/);
  assert.match(log.mock.calls[1].arguments[0], /listener waits for ECONNREFUSED: 0$/);
});

for (const [name, answer, error] of [
  ['redirect', () => new Response(null, { status: 302, headers: { location: '/somewhere' } }), /HTTP 302/],
  ['503', () => refusal('DO_RECOVERING'), /HTTP 503.*DO_RECOVERING/s],
  ['malformed 200', () => new Response('broken'), /HTTP 200.*broken/s],
  ['wrong epoch', state => Response.json({ membership: { ...state.membership, epoch: 'wrong' } }), /wrong/],
  ['reset', () => { throw connectError('ECONNRESET'); }, error => error.cause.cause.code === 'ECONNRESET'],
]) {
  test('the first partner state stops on ' + name, async t => {
    let attempts = 0;
    const probe = race(t, assert.fail, state => ++attempts === 1 ? answer(state) : Response.json(state));
    await assert.rejects(probe.run(), error);
    assert.equal(attempts, 1);
    assert.equal(probe.calls(), 0);
  });
}

test('a pending membership reply ends the listener wait for good', async t => {
  let attempts = 0;
  const probe = race(t, assert.fail, state => {
    ++attempts;
    state.membership.leaseStatus = 'pending';
    return Response.json(state);
  }, () => { throw connectError('ECONNREFUSED'); });
  await assert.rejects(probe.run(), error => error.cause.cause.code === 'ECONNREFUSED');
  assert.equal(attempts, 1);
  assert.equal(probe.calls(), 0);
});

for (const phase of ['retry delay', 'in-flight request']) {
  test('the 30 s partner deadline reports elapsed time during the ' + phase, async t => {
    const deadline = new AbortController();
    const timeout = AbortSignal.timeout;
    t.mock.method(AbortSignal, 'timeout', ms => ms === 30000 ? deadline.signal : timeout(ms));
    let elapsed = 0;
    t.mock.method(performance, 'now', () => elapsed);
    let attempts = 0;
    const probe = race(t, assert.fail, async (_, signal) => {
      ++attempts;
      setImmediate().then(() => {
        elapsed = 30007;
        deadline.abort(new DOMException('Timed out', 'TimeoutError'));
      });
      if (phase === 'retry delay') throw connectError('ECONNREFUSED');
      await setImmediate();
      signal.throwIfAborted();
    });
    const waits = phase === 'retry delay' ? 1 : 0;
    await assert.rejects(probe.run(), error => {
      assert.match(error.message, new RegExp(`state timed out after 30007 ms .*waits: ${waits}`));
      if (phase === 'in-flight request') assert.equal(error.cause.cause, deadline.signal.reason);
      return true;
    });
    assert.equal(attempts, 1);
    assert.equal(probe.calls(), 0);
  });
}

function fixture(nodes = [owner]) {
  return {
    nodes, urls,
    tenant: async name => ({ name, path: '/tenants/' + name }),
    deploy: async () => {},
    waitForChange: async () => {},
    state: async () => ({
      membership: { members: nodes.map(nodeId => ({ nodeId, durableProcesses: 1, state: 'active' })) },
      durableLog: { writersEnding: null },
    }),
  };
}

// Exercise both end orders with the real case, including its upload, chain
// and competing PUT checks. Vary the state probe or the first durable read.
function race(t, first, listener = state => Response.json(state), later = state => state) {
  const cluster = fixture([owner, 'node-2']);
  const log = readFileSync(new URL('../../node/data/ltx-v0.5.2/snapshot.ltx', import.meta.url));
  const digest = createHash('sha256').update(log).digest('hex');
  let root, winner, value;
  let stopped = false;
  let calls = 0;
  cluster.api = async path => {
    winner = path.includes('race-taken') ? 'taken' : 'continued';
    root = place({ name: 'race-' + winner, namespaceId, shards: 1 }, winner, cluster.nodes);
    return root;
  };
  const state = () => ({ membership: {
    selfExpired: false, leaseStatus: 'active', epoch: '1',
    members: (stopped ? root.order.slice(1) : cluster.nodes).map(nodeId =>
      ({ nodeId, epoch: '1', state: 'active', durableProcesses: 1 })),
  } });
  cluster.state = async () => stopped ? later(state()) : state();
  cluster.refreshUrl = async () => {};
  cluster.compose = async args => {
    const [old, next] = root.order;
    const key = termName(root, 1) + '.end';
    const held = { key, node: old, method: 'PUT', digest, conditional: true, start: 4, end: 8, lost: true, fault: 'defer' };
    if (args.at(-1) === 'trace') return JSON.stringify({ events: [held] });
    if (args.at(-1) !== 'snapshot') return;
    const term = { format: 2, namespaceId, shard: 0, term: 1, nodeId: old, nodeEpoch: '1',
      instance: 'first', nonce: 'first', partners: [next], confirmations: 1 };
    const ltx = 'do/' + namespaceId + '/objects/' + root.object + '/00000000/log.ltx';
    const entries = [{ key: termName(root, 1), body: JSON.stringify(term) }, { key: ltx, body: log.toString('base64') }];
    const events = [{ key: ltx, method: 'PUT', status: 200, end: 3, digest }];
    if (stopped) {
      const taken = winner === 'taken';
      entries.push({ key, body: JSON.stringify({ ...term, kind: winner, nodeId: taken ? next : old }) },
        { key: termName(root, 2), body: JSON.stringify({ ...term, term: 2, nodeId: next, partners: [], confirmations: 0 }) });
      events.push({ ...held, status: taken ? 412 : 200 },
        { ...held, node: next, competitor: true, start: 6, status: taken ? 200 : 412 });
    }
    return JSON.stringify({ entries, traffic: { events } });
  };
  const barriers = {
    step() {}, clientResult() {}, reach() {},
    hold: () => ({ stop() { stopped = true; }, release() {}, restore() { stopped = false; } }),
  };
  t.mock.method(globalThis, 'fetch', async (url, { method, body, redirect, signal }) => {
    if (url.endsWith('/__coworkerd/state')) {
      assert.equal(stopped, true);
      assert.equal(url, urls[root.order[1]] + '/__coworkerd/state');
      assert.equal(redirect, 'manual');
      return listener(state(), signal);
    }
    if (method === 'POST') value = JSON.parse(body);
    else if (++calls === 1) return first(root.object);
    return Response.json({ id: root.object, value });
  });
  return { run: () => endRace.run(cluster, barriers), calls: () => calls };
}

// Simulate an ordinary lease change and give the actual case a valid chain
// to verify if it reaches the end. Only the first post-outage answer varies.
function lease(t, first, nodes) {
  const cluster = fixture(nodes);
  const via = cluster.nodes.at(-1);
  let resumed = false;
  let calls = 0;
  let v;
  const prefix = 'do/' + namespaceId + '/shards/0/terms/0000000';
  const keys = [prefix + '1', prefix + '1.end', prefix + '2'];
  const records = Object.fromEntries(keys.map((key, i) => [key, {
    format: 2, namespaceId, nodeId: owner, shard: 0, nodeEpoch: i === 0 ? 1 : 2, term: i === 2 ? 2 : 1,
    partners: [], kind: 'continued',
  }]));
  cluster.command = async () => JSON.stringify({ keys, records });
  cluster.api = async path => path === '/v1/status' ? { apiserver: { storageEndpoint: 'http://store.test' } } :
    { namespaceId, owners: [{ nodeId: owner, epoch: resumed ? 2 : 1, shard: 0 }] };
  cluster.compose = async ([command]) => {
    if (command === 'unpause') resumed = true;
    return '{"event":"re-registered"}';
  };
  t.mock.method(globalThis, 'fetch', async url => {
    if (url.includes('/put?')) v = new URL(url).searchParams.get('v');
    else if (resumed && url.startsWith(urls[via]) && ++calls === 1) return first();
    return Response.json({ v });
  });
  return { run: () => storePauseLeaseReturn(cluster, { ttlSeconds: 0, livenessGraceMs: 0 }), calls: () => calls };
}

test('lease return waits for recovery, then checks all reads and the next confirmed write', async t => {
  const probe = lease(t, () => refusal('DO_RECOVERING'));
  await probe.run();
  assert.equal(probe.calls(), 6);
});

for (const [nodes, first, error] of [
  [[owner], () => Response.json({ v: 'old' }), /node-1.*term 2.*old/],
  [[owner, 'node-2'], () => Response.json({ v: 'old' }), /node-2.*term 2.*old/],
  [[owner], () => new Response('bad', { status: 500 }), /node-1.*HTTP 500/],
  [[owner], () => refusal('RESULT_UNCERTAIN'), /node-1.*HTTP 503.*RESULT_UNCERTAIN/s],
]) {
  test('lease return fails immediately on ' + error, async t => {
    const probe = lease(t, first, nodes);
    await assert.rejects(probe.run(), error);
    assert.equal(probe.calls(), 1);
  });
}

const admitted = () => new Response('admitted');
const capacity = () => refusal('OVERLOADED', {
  reason: 'The durable process refused the call before it started. The operation did not execute and can be retried.',
});

async function mixed(t, compete) {
  const cluster = fixture();
  let queries = 0;
  cluster.api = async path => ({ database: { name: path.split('/').at(-1), namespaceId, shards: 1 } });
  cluster.state = async () => ({ processes: { entries: [{
    processClass: 'durable', state: 'ready', generation: 1, pid: 42,
    lifecycle: { durableAdmission: { residentRoots: 4, running: 0, admissionRetirements: 32 } },
  }] } });
  const attempts = new Map();
  t.mock.method(globalThis, 'fetch', async url => {
    await setImmediate();
    if (url.endsWith('/query')) {
      ++queries;
      return Response.json({ results: [{ value: 1 }] });
    }
    const worker = url.split('/').at(-1);
    const attempt = (attempts.get(worker) ?? 0) + 1;
    attempts.set(worker, attempt);
    return compete(worker, attempt);
  });
  await durableGatedCases['durable-threaded-database-admission-mixed'].test(cluster);
  assert.equal(queries, 36);
  assert.equal(attempts.size, 6);
}

test('all six Workers progress during the scan despite capacity refusals', async t => {
  await mixed(t, (_, n) => n <= 2 ? capacity() : admitted());
});

test('all competitor responses are 500', async t => {
  await assert.rejects(mixed(t, worker => new Response(worker, { status: 500 })),
    /6 unexpected mixed-load results, first: node-1 .*object-0: HTTP 500 object-0/);
});

test('a wrong 200 during the scan fails even with earlier successes', async t => {
  await assert.rejects(mixed(t, (name, n) => name === 'object-3' && n === 3 ? new Response('wrong') : admitted()),
    /object-3: HTTP 200 wrong/);
});

test('an unrelated 503 is not capacity', async t => {
  await assert.rejects(mixed(t, () => refusal('DO_UNAVAILABLE')), /HTTP 503.*DO_UNAVAILABLE/);
});

test('one active competitor cannot stand in for five missing Workers', async t => {
  await assert.rejects(mixed(t, name => {
    if (name !== 'object-0') throw new Error('no answer');
    return admitted();
  }), /5 unexpected mixed-load results.*object-1: no answer/);
});

test('one Worker making progress cannot stand in for five refused Workers', async t => {
  await assert.rejects(mixed(t, name => name === 'object-0' ? admitted() : capacity()),
    /no progress during SQL scan: .*object-1.*object-5/);
});

test('success only before the scan is insufficient', async t => {
  await assert.rejects(mixed(t, (_, n) => n === 1 ? admitted() : capacity()), /no progress during SQL scan/);
});

test('only legal refusals still means no progress', async t => {
  await assert.rejects(mixed(t, capacity), /no progress during SQL scan/);
});
