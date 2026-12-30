import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { beforeEach, test } from 'node:test';
import { cases, threadedDatabaseRelease, webSocketLocalPlacement } from './cases.mjs';
import { ingressPlacementDefault } from './ingress-placement.mjs';
import { heldSocketDrain } from './held-socket-drain.mjs';
import { idleReopen } from './idle-reopen.mjs';
import { assertReportedPosition } from './node-state-summary.mjs';
import { outboundWorker } from './outbound-worker.mjs';
import { Cluster, deploymentPosition } from './cluster.mjs';
import { directTrial } from './direct-trial.mjs';
import { divideProjects, main, runSuite } from './run.mjs';
import { bucketCensus, layouts, readPatterns } from './bucket-census.mjs';
import { mergeCensus } from './merge-census.mjs';
import projectSeconds from './project-seconds.mjs';
import { requestShape } from './storage/s3-request.mjs';
import { listPages, recorder } from './storage/census.mjs';
import { createServer } from 'node:http';
import { tenantLogDelivery } from './tenant-log-delivery.mjs';
import { frameReservationCheck } from './websocket-maximum-message.mjs';
import { warmPeerSessions } from './live-request-load.mjs';
import { waitForTrialSession } from './websocket-resource-admission.mjs';

const prefix = 'websocket-maximum-message-';
const local = prefix + 'local';
const forwarded = prefix + 'forwarded';
const twoPeers = prefix + 'two-peers';
const homePeer = prefix + 'home-peer';
const nodes = ['node-1', 'node-2', 'node-3'];

// The shard partition test calls main thousands of times. A method mock
// retains the arguments and stack of every log call until the test ends.
beforeEach(t => {
  const log = console.log;
  console.log = () => {};
  t.after(() => { console.log = log; });
});

test('cluster startup waits for a partner to list the owner before the first case', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'cluster-membership-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const [owner, partner, ingress] = nodes;
  const cluster = new Cluster(directory, '', undefined, {
    configureNode: node => node === ingress ? { durableObjects: { processes: 0 } } : {},
  });
  cluster.prepareImage = cluster.command = cluster.compose = cluster.refreshUrl = async () => {};
  cluster.api = async () => ({ nodes: nodes.map(nodeId => ({ nodeId })) });
  const members = nodes.map(nodeId => ({
    nodeId, state: 'active', durableProcesses: nodeId === ingress ? 0 : 1,
  }));
  let ownerListed = false;
  let partnerReads = 0;
  cluster.state = async node => {
    if (node === partner) {
      if (++partnerReads === 1) {
        return { membership: { members: members.filter(member => member.nodeId !== owner) } };
      }
      ownerListed = true;
    }
    return { membership: { members } };
  };
  await cluster.start();
  assert.ok(ownerListed, 'API registration and the owner’s own listing are insufficient');
});

test('lease capacity warms once and waits for the same requests to drain', async t => {
  const pair = nodes.slice(0, 2);
  const urls = pair.map(node => `http://${node}/lease-load/idle`);
  const requests = [0, 0];
  const reads = [0, 0];
  const output = [];
  t.mock.method(console, 'log', line => output.push(line));
  t.mock.method(globalThis, 'fetch', async url => {
    ++requests[urls.indexOf(url)];
    return { status: 200, text: async () => 'ready' };
  });
  const cluster = {
    forwardingLoopCount: async () => 2,
    state: async node => {
      const i = pair.indexOf(node);
      return {
        forwardingPeerConnections: { [pair[1 - i]]: { connected: 2, connecting: 0 } },
        placement: { proxyingIngress: ++reads[i] === 1 && i === 0 ? 32 : 0, inFlight: { roots: 0 } },
      };
    },
  };
  await warmPeerSessions(cluster, pair, urls);
  assert.deepEqual(requests, [64, 64]);
  assert.deepEqual(reads, [2, 2]);
  assert.equal(output.length, 1);
  const { firstSample, idleAfterReplyMs } = JSON.parse(output[0]).leaseWarmup;
  assert.deepEqual(firstSample.nodes.map(s => [s.node, s.placement.proxyingIngress, s.placement.inFlight.roots]),
    [['node-1', 32, 0], ['node-2', 0, 0]]);
  assert.ok(firstSample.afterReplyMs >= 0 && idleAfterReplyMs > firstSample.afterReplyMs);
});

test('lease capacity reports the blocked node, peer, counters and outstanding work', async t => {
  const response = t.mock.method(globalThis, 'fetch', async () => ({ status: 200, text: async () => 'ready' }));
  const pair = nodes.slice(0, 2);
  const urls = pair.map(node => `http://${node}/lease-load/idle`);
  const cluster = {
    forwardingLoopCount: async () => 2,
    state: async node => ({
      forwardingPeerConnections: { [node === 'node-1' ? 'node-2' : 'node-1']: { connected: 2, connecting: 0 } },
      placement: { proxyingIngress: 0, inFlight: { roots: node === 'node-2' ? 1 : 0 } },
      processes: { entries: [{ processId: 'p0', inFlight: node === 'node-2' ? 1 : 0 }] },
      leases: node === 'node-2' ? [{ treeId: 'tree-7', invocationId: 'call-8' }] : [],
    }),
  };
  await assert.rejects(warmPeerSessions(cluster, pair, urls, 0),
    /"node":"node-2","peer":"node-1".*"roots":1.*"processId":"p0","inFlight":1.*tree-7.*call-8/);

  const blocked = cluster.state;
  let reads = 0;
  cluster.state = async node => {
    if (node === 'node-1' && ++reads === 2) throw new Error('state unavailable');
    return blocked(node);
  };
  await assert.rejects(warmPeerSessions(cluster, pair, urls), /node-1 state failed: state unavailable.*tree-7.*call-8/);
  response.mock.mockImplementation(async () => ({ status: 503, text: async () => 'not ready' }));
  await assert.rejects(warmPeerSessions(cluster, pair, urls), /503/);
});

test('forwarding loops ignore only tasks that exited during enumeration', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'task-names-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const cluster = new Cluster(dir);
  cluster.state = async () => ({ server: { pid: 7 } });
  cluster.compose = async args => {
    assert.deepEqual(args.slice(0, 3), ['exec', '-T', 'node-1']);
    assert.equal(args.at(-2), '/proc/7/task');
    const result = spawnSync(args[3], [...args.slice(4, -2), dir, args.at(-1)], { encoding: 'utf8' });
    if (result.status !== 0) throw new Error('task scan failed');
    return result.stdout;
  };
  for (const [tid, name] of [[7, 'coworkerd'], [12, 'cow-ingress-0'], [14, 'cow-ingress-1']]) {
    mkdirSync(join(dir, String(tid)));
    writeFileSync(join(dir, String(tid), 'comm'), name + '\n');
  }
  // A listed name whose target is already gone at open time.
  symlinkSync('gone', join(dir, '13'));
  assert.equal(await cluster.forwardingLoopCount('node-1'), 2);
  rmSync(join(dir, '12', 'comm'));
  await assert.rejects(cluster.forwardingLoopCount('node-1'), /task scan failed/);
  rmSync(join(dir, '12'), { recursive: true });
  writeFileSync(join(dir, '14', 'comm'), 'cow-ingress-worker\n');
  assert.equal(await cluster.forwardingLoopCount('node-1'), 0);
  rmSync(join(dir, '7'), { recursive: true });
  await assert.rejects(cluster.forwardingLoopCount('node-1'), /task scan failed/);
});

test('direct trial proposes the selected version against one exact tenant revision', async t => {
  const revision = '9007199254740993';
  const definitionHash = 'a'.repeat(64);
  const contentHash = 'b'.repeat(64);
  const tenant = { name: 'shop', path: '/v1/tenants/shop' };
  const limits = { cpuMs: 100, memoryMiB: 128, subrequests: 0, d1Queries: 0 };
  const app = { active: null, versions: { v1: { definitionHash } } };
  const base = { tenantId: 'shop', revision, computation: 'a'.repeat(32), workers: { app } };
  const cluster = {
    urls: { threaded: 'http://threaded' },
    async api(path) {
      assert.equal(path, tenant.path + '/workers');
      return { revision, workers: [{ workerId: 'shop/app', versions: [{ versionId: 'v1', definitionHash, contentHash }] }] };
    },
    async command(program, args) {
      assert.deepEqual(args.slice(-2), ['shop', revision]);
      return JSON.stringify(base);
    },
  };
  t.mock.method(globalThis, 'fetch', async (url, { body, method, headers }) => {
    assert.equal(url, 'http://threaded/__coworkerd/trial-load');
    assert.equal(method, 'POST');
    assert.equal(headers['content-type'], 'application/x-ndjson');
    const active = { versionId: 'v1', definitionHash, limits };
    assert.equal(body, `{"workerId":"shop/app","contentHash":"${contentHash}","revision":9007199254740993,"timeoutMs":5000}\n` +
      JSON.stringify({ ...base, revision: '9007199254740994', workers: { app: { ...app, active } } }));
    return new Response('{}');
  });
  const send = await directTrial(cluster, 'threaded', tenant, 'app', 'v1');
  assert.equal((await send(limits)).status, 200);
  app.versions.v1.definitionHash = 'c'.repeat(64);
  await assert.rejects(directTrial(cluster, 'threaded', tenant, 'app', 'v1'), assert.AssertionError);
});

test('tenant change waits for the exact writer and the full fixture membership', async () => {
  const cluster = new Cluster(tmpdir());
  const path = '/v1/tenants/example';
  const change = { writer: '0123456789abcdef', sequence: '9007199254740993' };
  const complete = { confirmed: 3, unconfirmed: 0, complete: true, confirmedNodes: nodes.toReversed() };
  const replies = [
    { ...complete, complete: false },
    { ...complete, confirmed: 2, unconfirmed: 1 },
    { ...complete, confirmedNodes: ['node-1', 'node-2', 'other'] },
    complete,
  ];
  const calls = [];
  cluster.api = async (target, options) => {
    calls.push([target, options]);
    return options?.method === 'PATCH' ? { change } : replies.shift();
  };
  await cluster.grantPrivateNetwork({ path });
  assert.deepEqual(calls[0], [path, { method: 'PATCH', body: { egress: { privateNetwork: true } } }]);
  assert.deepEqual(calls.slice(1), Array(4).fill([path + '/deployment?writer=' + change.writer +
    '&sequence=' + change.sequence, undefined]));
  for (const bad of [null, { ...change, writer: 'wrong' }, { ...change, sequence: 1 },
    { ...change, sequence: '0' }, { ...change, sequence: '18446744073709551616' }]) {
    await assert.rejects(cluster.waitForChange(path, bad), { code: 'ERR_ASSERTION' });
  }
  assert.equal(calls.length, 5);
});

test('idle-reopen waits for the tenant creation receipt before the first trial', async () => {
  const cluster = new Cluster(tmpdir());
  const path = '/v1/tenants/idle-reopen';
  const change = { writer: '0123456789abcdef', sequence: '9007199254740993' };
  cluster.api = async (target, options) => {
    assert.equal(options.method, 'POST');
    if (target === '/v1/tenants') return { change };
    assert.equal(target, path + '/credentials');
    return { credential: 'test' };
  };
  const pending = new Error('creation still pending');
  cluster.waitForChange = async (target, receipt) => {
    assert.equal(target, path);
    assert.deepEqual(receipt, change);
    throw pending;
  };
  cluster.deploy = async () => assert.fail('deployed before creation was confirmed');
  await assert.rejects(idleReopen(cluster), error => error === pending);
});

test('outbound and socket setup wait for each edited tenant using the PATCH receipt', async () => {
  const cluster = new Cluster(tmpdir());
  cluster.tenant = async name => ({ name, path: '/v1/tenants/' + name });
  cluster.deploy = async () => {};
  const seen = [];
  const ready = new Error('setup finished before traffic');
  let last;
  cluster.api = async (path, { method }) => {
    assert.equal(method, 'PATCH');
    assert.equal(last, undefined, 'a second edit started before confirmation');
    last = { writer: '0123456789abcdef', sequence: String(seen.length + 1) };
    return { change: last };
  };
  cluster.waitForChange = async (path, change) => {
    assert.ok(last, 'expected an edit before the wait');
    assert.deepEqual(change, last);
    last = undefined;
    seen.push(path);
    if (path === '/v1/tenants/outbound-second' || path === '/v1/tenants/socket-drain-normal') throw ready;
  };
  await assert.rejects(outboundWorker(cluster), error => error === ready);
  await assert.rejects(heldSocketDrain(cluster, false), error => error === ready);
  assert.deepEqual(seen, ['outbound-platform', 'outbound-platform', 'outbound-first', 'outbound-second',
    'socket-drain-normal'].map(name => '/v1/tenants/' + name));
});

test('log delivery checks the limit receipt before the first request', async () => {
  const cluster = new Cluster(tmpdir());
  const path = '/v1/tenants/tenant-log-delivery';
  const change = { writer: '1234567890abcdef', sequence: '7' };
  cluster.tenant = async name => ({ name, path });
  cluster.deploy = async () => {};
  const stop = new Error('stop before the first request');
  cluster.api = async (target, options) => {
    assert.equal(target, path + '/workers/worker');
    assert.equal(options.method, 'PATCH');
    assert.equal(options.body.limits.cpuMs, 100);
    return { change };
  };
  cluster.waitForChange = async (target, receipt) => {
    assert.equal(target, path);
    assert.deepEqual(receipt, change);
    throw stop;
  };
  await assert.rejects(tenantLogDelivery(cluster), error => error === stop);
});

test('a bounded change wait still requires the whole fixture', async () => {
  const cluster = new Cluster(tmpdir());
  cluster.api = async () => ({ complete: true, confirmed: 2, unconfirmed: 0, confirmedNodes: nodes.slice(0, 2) });
  await assert.rejects(cluster.waitForChange('/v1/tenants/shop',
    { writer: '1234567890abcdef', sequence: '7' }, { timeout: 0, interval: 0 }), /within 0 ms/);
});

test('the last known summary must cover this writer even above the safe integer range', () => {
  const writer = '0123456789abcdef';
  const sequence = '9007199254740993';
  const check = through => assertReportedPosition({
    nodeId: 'node-1', storage: { appliedTenantsRevision: null },
    deployment: { progress: { coverage: 'loaded', through } },
  }, writer, sequence);
  check({ [writer]: sequence });
  check({ [writer]: '9007199254740994' });
  assert.throws(() => check({ [writer]: '9007199254740992' }), /behind/);
  assert.throws(() => check({ fedcba9876543210: sequence }), /missing position/);
});

test('a no-wait storage deployment retains its writer position without inferring confirmation', () => {
  assert.deepEqual(deploymentPosition('deployed beta/app v2 (active)\n  published (writer 0123456789abcdef, sequence 9007199254740993)\n'),
    { writer: '0123456789abcdef', sequence: '9007199254740993' });
  assert.equal(deploymentPosition('  published (writer 0123456789abcdef, sequence 0)'), undefined);
  assert.equal(deploymentPosition('  served by 3 nodes (tenant index revision 42)'), undefined);
});

test('tenant change uses the position confirmed by cowctl deploy', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'deployment-position-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const cluster = new Cluster(directory);
  const tenant = { name: 'example' };
  cluster.runCowctl = async () => 'deployed example/app v1 (active)\n' +
    '  confirmed by 1 node (writer 0123456789abcdef, sequence 42) in 0.2 s';
  assert.deepEqual(await cluster.deploy(tenant, 'app', 'export default {}'),
    { writer: '0123456789abcdef', sequence: '42' });
  cluster.runCowctl = async () => '  deployment unconfirmed after 15 s (the change is made)';
  assert.equal(await cluster.deploy(tenant, 'app', 'export default {}'), undefined);
});

// Record the real project selection and callbacks without starting any daemons.
// A single shard excludes archive-only repetitions.
function projects(...args) {
  return recordProjects(args.length ? args : ['--shard', '1/1']);
}

async function recordProjects(args) {
  const starts = [];
  await main(['kernel', ...args],
    async (selected, kernel, signal, options, freshAfterFailure) => {
      starts.push({ selected, options, freshAfterFailure, names: selected.map(([name]) => name) });
      return 0;
    });
  return starts;
}

test('the 50 ms drain load is named-only and uses the same fixture', async () => {
  const name = 'durable-drain-traffic-50ms';
  const all = await projects();
  const regular = all.find(p => p.names.includes('durable-drain-traffic'));
  assert.ok(!all.some(p => p.names.includes(name)));
  const named = await projects(name);
  assert.deepEqual(named.map(p => p.names), [[name]]);
  assert.deepEqual(named[0].options, regular.options);
});

test('the quorum partition leaves the third node and the bucket available', async () => {
  const name = 'partition-quorum';
  const selected = (await projects()).find(p => p.names.includes(name));
  assert.deepEqual(selected.names, [name]);
  const named = await projects(name);
  assert.deepEqual(named.map(p => p.names), [[name]]);
  const { options } = named[0];
  const cluster = new Cluster('project', 'kernel', new AbortController().signal, options);
  assert.deepEqual(cluster.nodes, nodes);
  assert.equal(options.nodeComposeResources.cpus, 2);
  const config = options.configureNode('node-1');
  assert.equal(config.advertisedAddress, 'peer-link:18001');
  assert.equal(config.durableObjects, undefined);
  assert.equal(config.storage, undefined);
  const args = cluster.composeArgs(['up']);
  const files = args.flatMap((arg, i) => arg === '-f' ? [args[i + 1]] : []);
  assert.match(files[1], /peer-link\.yml$/);
  assert.match(files[2], /partition-bucket\.yml$/);
  assert.equal(files[3], cluster.override);
});

test('database tenant takeover bounds execution homes on both nodes in a fresh project', async () => {
  const name = 'database-tenant-takeover';
  for (const starts of [await projects(), await projects(name)]) {
    const selected = starts.filter(p => p.names.includes(name));
    assert.deepEqual(selected.map(p => p.names), [[name]]);
    const cluster = new Cluster(tmpdir(), 'kernel', new AbortController().signal, selected[0].options);
    assert.deepEqual(cluster.nodes, ['node-1', 'node-2']);
    for (const node of cluster.nodes) assert.equal(cluster.configureNode(node).durableObjects.maxHomes, 32);
  }
});

test('first-smoke uses a single-node project with observed trial and storage', async () => {
  const selected = (await projects()).find(p => p.names.includes('first-smoke'));
  assert.deepEqual(selected.names, ['first-smoke']);
  const named = await projects('first-smoke');
  assert.deepEqual(named.map(p => p.names), [['first-smoke']]);
  const { options } = named[0];
  assert.equal(options.singleNode, true);
  assert.match(options.composeOverlay, /first-smoke\.yml$/);
  const config = options.configureNode('node-1');
  assert.equal(config.advertisedAddress, 'smoke-relay:8934');
  assert.equal(config.storage.endpoint, 'http://smoke-relay:8335');
});

test('the cold tenant projects restart with an empty cache', async () => {
  for (const name of ['first-smoke', 'tenant-availability']) {
    const [{ options }] = await projects(name);
    const { storage } = options.configureNode('node-1');
    assert.ok(options.nodeComposeResources.tmpfs.some(mount => mount.startsWith(storage.cacheDirectory + ':')));
  }
  for (const name of ['combined-preview', 'restart-foreign-cluster']) {
    const [{ options }] = await projects(name);
    assert.equal(options.nodeComposeResources.tmpfs, undefined);
    assert.equal(options.configureNode('node-1').storage.cacheDirectory, undefined);
  }
});

test('the regular project checks the database release before other SQL work and kills the owner last', async () => {
  const release = 'durable-threaded-database-release';
  const expected = [
    ['ingress-placement-default', ingressPlacementDefault],
    [release, threadedDatabaseRelease],
    ...Object.entries(cases),
  ];
  assert.ok(!Object.hasOwn(cases, release), 'the kernel profiler keeps its original workloads');
  assert.equal(expected.at(-1)[0], 'durable-takeover');
  for (const starts of [await recordProjects([]), await projects()]) {
    const regular = starts.filter(p => p.names.includes(release) || p.names.includes('ingress-placement-default'));
    assert.deepEqual(regular.map(p => p.selected), [expected]);
    assert.equal(regular[0].options, undefined);
  }
  const named = await projects(release);
  assert.deepEqual(named.map(p => p.selected), [[[release, threadedDatabaseRelease]]]);
  assert.equal(named[0].options, undefined);
});

test('WebSocket resource projects trace trial sessions and disable later load checks', async () => {
  for (const resource of ['memory', 'descriptors']) {
    const name = 'websocket-admission-' + resource;
    for (const starts of [await projects(), await projects(name)]) {
      const matching = starts.filter(p => p.names.includes(name));
      assert.deepEqual(matching.map(p => p.names), [[name]]);
      const { options } = matching[0];
      const config = options.configureNode(nodes[0]);
      assert.equal(config.loadCheck, false);
      assert.equal(config.processPool.ordinaryCopyLingerMs, 1000);
      assert.equal(options.nodeEnvironment(nodes[0]).COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST, '1');
    }
  }
});

test('trial drain charges the first read and all polls to the same deadline', async t => {
  const trace = '[native-shared-test] {"kind":"trial","session":7}';
  const drain = '[native-shared-drain-test] notified ordinary generation=1 session=7';
  const timeouts = [];
  t.mock.method(AbortSignal, 'timeout', ms => {
    timeouts.push(ms);
    return new AbortController().signal;
  });
  let read;
  t.mock.method(globalThis, 'fetch', async () => {
    const native = read();
    return Response.json({ processes: {
      configuration: { ordinaryCopyLingerMs: 1000 }, invocationDescriptors: { native },
    } });
  });

  async function check(replies, expected, failure, logsAvailable = true) {
    let time = 0;
    let logReads = 0;
    timeouts.length = 0;
    read = () => {
      const [elapsed, result] = replies.shift();
      time += elapsed;
      if (result instanceof Error) throw result;
      return result;
    };
    const cluster = Object.create(Cluster.prototype);
    cluster.urls = { 'node-1': 'http://node-1' };
    cluster.compose = async (_args, options) => {
      ++logReads;
      assert.equal(options.timeout, 2000);
      if (!logsAvailable) throw new Error('logs offline');
      return ['unrelated', trace, drain].join('\n');
    };
    const wait = waitForTrialSession(cluster, 'node-1', { now: () => time, sleep: ms => { time += ms; } });
    if (failure) {
      await assert.rejects(wait, error => {
        assert.match(error.message, failure);
        const sessions = JSON.parse(error.message.split('session trace: ')[1]);
        assert.deepEqual(sessions, logsAvailable ? [trace, drain] : ['session trace unavailable: logs offline']);
        return true;
      });
    } else {
      await wait;
    }
    assert.equal(logReads, failure ? 1 : 0);
    assert.deepEqual(timeouts, expected);
    assert.equal(replies.length, 0);
  }

  await check([[0, 0]], [3000]);
  await check([[10, 1], [20, 0]], [3000, 2940]);
  await check([[3250, 0]], [3000], /within 3000 ms.*native descriptors: 0/);
  await check([[2900, 1], [2000, 0]], [3000, 50], /within 3000 ms.*native descriptors: 0/);
  await check([[3000, new Error('read timeout')]], [3000], /read timeout.*native descriptors: unavailable/);
  await check([[2900, 1], [30, 1]], [3000, 50], /within 3000 ms.*native descriptors: 1/, false);
});

test('maximum messages share only the two ingress-placement routes', async () => {
  const routes = (await projects()).filter(({ names }) => names.some(name => name.startsWith(prefix)));
  assert.deepEqual(routes.map(p => p.names), [[local], [forwarded, twoPeers], [homePeer]]);
  for (const { names, options } of routes) {
    assert.equal(options.singleNode, names[0] === local);
    for (const node of nodes) {
      assert.deepEqual(options.configureNode(node), {
        ingressPlacement: names[0] === forwarded && node === 'node-1',
        placement: { homeProbability: 1 },
        processPool: { count: 1 },
        durableObjects: { processes: 1, peers: 0 },
      });
    }
    assert.deepEqual(options.nodeComposeResources, { cpus: 2, mem_limit: '4g', memswap_limit: '4g' });
  }
});

test('local placement runs first and log delivery runs last on one single-node project', async () => {
  const pair = [['websocket-local-placement', webSocketLocalPlacement], ['tenant-log-delivery', tenantLogDelivery]];
  const names = pair.map(([name]) => name);
  const shared = (await projects()).filter(p => p.names.some(name => names.includes(name)));
  assert.deepEqual(shared.map(p => p.selected), [pair]);
  assert.equal(shared[0].freshAfterFailure, true);
  const runs = [shared[0]];
  for (const entry of pair) {
    const named = await projects(entry[0]);
    assert.deepEqual(named.map(p => p.selected), [[entry]]);
    runs.push(named[0]);
  }
  for (const { options } of runs) {
    const { configureNode, ...rest } = options;
    assert.deepEqual(rest, { singleNode: true });
    assert.deepEqual(configureNode('node-1'), {
      ingressPlacement: true, processPool: { count: 1 }, durableObjects: { processes: 0, peers: 0 },
    });
  }
});

test('only forwarded and two-peers share a busy handoff project', async () => {
  const busy = 'websocket-parked-busy-';
  const starts = (await projects()).filter(p => p.names.some(name => name.startsWith(busy)));
  assert.deepEqual(starts.map(p => p.names.map(name => name.slice(busy.length))), [
    ['local'], ['forwarded', 'two-peers'], ['home-peer'], ['local-long'], ['home-peer-long'],
    ['local-park'], ['local-client'], ['local-object'], ['home-peer-client'], ['home-peer-object'],
    ['two-peers-lost-leg'],
  ]);
  for (const { names, options } of starts) {
    assert.equal(options.singleNode, names[0].startsWith(busy + 'local'));
    assert.equal(options.controlDurableLifecycle, true);
    assert.equal(options.writableDurableLifecycle, true);
    assert.deepEqual(options.durableFixtureNodes, nodes);
    const placed = names[0] === busy + 'forwarded' || names[0] === busy + 'two-peers-lost-leg';
    for (const node of nodes) {
      assert.deepEqual(options.nodeEnvironment(node), { COWORKERD_TIMING: '1' });
      assert.deepEqual(options.configureNode(node), {
        ingressPlacement: placed && node === 'node-1',
        placement: { homeProbability: 1 },
        processPool: { count: 1 },
        durableObjects: { processes: 1, peers: 0 },
      });
    }
  }
});

test('busy callbacks pass the expected route, delay, park flag and ending', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'handoff-options-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const calls = [];
  const stop = new Error('stop before network traffic');
  const fixture = {
    exercise(cluster, route, { holdMs = 0, park = false, ending }) {
      calls.push([route, holdMs, park, ending]);
      throw stop;
    },
  };
  for (const { selected } of await projects()) {
    for (const [name, run] of selected) {
      if (!name.startsWith('websocket-parked-busy-')) continue;
      await assert.rejects(run({ nodes, durableLifecycleGate: dir }, fixture), error => error === stop);
    }
  }
  assert.deepEqual(calls, [
    ['local', 0, false, undefined], ['forwarded', 0, false, undefined],
    ['two-peers', 0, false, undefined], ['home-peer', 0, false, undefined],
    ['local', 35000, false, undefined], ['home-peer', 35000, false, undefined],
    ['local', 0, true, undefined], ['local', 0, false, 'client'], ['local', 0, false, 'object'],
    ['home-peer', 0, false, 'client'], ['home-peer', 0, false, 'object'], ['two-peers', 0, false, 'lost-leg'],
  ]);
});

test('two-peers shares a clean project and runs once in a fresh one after a forwarded leak', async t => {
  const first = 'websocket-parked-busy-forwarded';
  const { selected, options, freshAfterFailure } = (await projects()).find(p => p.names.includes(first));
  const starts = [], calls = [], failures = [], releases = [];
  let leak = false;
  let home;
  t.mock.method(console, 'error', () => {});
  t.mock.method(Cluster.prototype, 'start', async function () {
    assert.ok(starts.every(path => !existsSync(path)), 'previous project closed before next start');
    starts.push(this.directory);
    mkdirSync(this.durableLifecycleGate);
    this.reserved = 0;
  });
  t.mock.method(Cluster.prototype, 'reportMemory', async () => {});
  t.mock.method(Cluster.prototype, 'diagnostics', async (name, error) =>
    failures.push([name, error.code, error.actual, error.expected]));
  t.mock.method(Cluster.prototype, 'state', async function (node) {
    return { webSockets: { inUse: 0, execution: { open: 0 },
      homeFrames: { reservedBytes: node === 'node-2' ? this.reserved : 0 } } };
  });
  t.mock.method(globalThis, 'fetch', async url => {
    releases.push(url.pathname);
    // A leak that lasts only until release must still fail the case.
    home.reserved = 0;
    return new Response(null, { status: 204 });
  });
  const fixture = {
    exercise(cluster, route) {
      home = cluster;
      calls.push([route, cluster.directory]);
      writeFileSync(join(cluster.durableLifecycleGate, 'socket-handoff-write-held'), '1');
      if (route === 'forwarded' && leak) cluster.reserved = 1;
      return new URL('ws://fixture.test/' + route + '/');
    },
    async check(description, check) { await check(); },
  };
  const cases = selected.map(([name, run]) => [name, cluster => run(cluster, fixture)]);
  const run = () => runSuite(cases, 'kernel', new AbortController().signal, options, freshAfterFailure);
  assert.equal(await run(), 0);
  assert.equal(starts.length, 1);
  assert.deepEqual(calls.splice(0), [['forwarded', starts[0]], ['two-peers', starts[0]]]);
  assert.deepEqual(releases.splice(0), ['/forwarded/release', '/two-peers/release']);
  leak = true;
  assert.equal(await run(), 1);
  assert.deepEqual(failures, [[first, 'ERR_ASSERTION', 1, 0]]);
  assert.equal(starts.length, 3);
  assert.deepEqual(calls, [['forwarded', starts[1]], ['two-peers', starts[2]]]);
  assert.deepEqual(releases, ['/forwarded/release', '/two-peers/release']);
  assert.ok(starts.every(path => !existsSync(path)));
});

test('busy handoffs check each charge before releasing the hold on either route', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'handoff-charges-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const { selected } = (await projects()).find(p => p.names.includes('websocket-parked-busy-forwarded'));
  let held = false;
  t.mock.method(globalThis, 'fetch', async () => {
    assert.equal(held, true);
    held = false;
    return new Response(null, { status: 204 });
  });
  const fixture = {
    exercise() { held = true; return new URL('ws://fixture.test/busy/'); },
    async check(description, check) { await check(); },
  };
  for (const [name, run] of selected) {
    const participants = name.endsWith('-forwarded') ? nodes.slice(0, 2) : nodes;
    for (const charged of participants) {
      for (const field of ['inUse', 'open', 'reservedBytes']) {
        const cluster = {
          nodes, durableLifecycleGate: dir, signal: new AbortController().signal,
          async state(node) {
            const value = key => held && node === charged && key === field ? 2 : 0;
            return { webSockets: { inUse: value('inUse'), execution: { open: value('open') },
              homeFrames: { reservedBytes: value('reservedBytes') } } };
          },
        };
        await assert.rejects(run(cluster, fixture), { code: 'ERR_ASSERTION', actual: 2, expected: 0 },
          `${name} ${charged} ${field}`);
        assert.equal(held, false, 'release the hold even when a charge remains');
      }
    }
  }
});

test('busy handoffs reject an unreleased hold and stale gates on either route at both boundaries', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'handoff-gates-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const cluster = {
    nodes, durableLifecycleGate: dir, signal: new AbortController().signal,
    async state() { return { webSockets: { inUse: 0, execution: { open: 0 }, homeFrames: { reservedBytes: 0 } } }; },
  };
  const { selected } = (await projects()).find(p => p.names.includes('websocket-parked-busy-forwarded'));
  let upgrades = 0, marker;
  const fixture = { exercise() { ++upgrades; return new URL('ws://fixture.test/busy/'); } };
  t.mock.method(globalThis, 'fetch', async () => {
    if (marker) writeFileSync(marker, '1');
    return new Response(null, { status: marker ? 204 : 409 });
  });
  for (const [, run] of selected) {
    marker = undefined;
    await assert.rejects(run(cluster, fixture), { code: 'ERR_ASSERTION', actual: 409, expected: 204 });
    for (const name of ['hold-socket-handoff-ack', 'hold-socket-handoff-write', 'socket-handoff-write-held',
      'signal-socket-handoff-write', 'hold-socket-handoff-client-write']) {
      const path = join(dir, name);
      const before = upgrades;
      symlinkSync('absent', path);
      await assert.rejects(run(cluster, fixture), /stale busy handoff gates/);
      assert.equal(upgrades, before, 'a stale gate must prevent the upgrade');
      rmSync(path);
      marker = path;
      await assert.rejects(run(cluster, fixture), /stale busy handoff gates/);
      assert.equal(upgrades, before + 1);
      rmSync(path);
    }
  }
});

test('busy project recovery preserves all outcomes and requires successful teardown', async t => {
  const { selected, options } = (await projects()).find(p => p.names.includes('websocket-parked-busy-forwarded'));
  const names = selected.map(([name]) => name);
  const events = [];
  const removal = new Error('image removal failed');
  let failRemoval = false;
  t.mock.method(console, 'error', () => {});
  t.mock.method(Cluster.prototype, 'start', async function () {
    events.push('start');
    this.started = this.built = true;
  });
  t.mock.method(Cluster.prototype, 'reportMemory', async () => {});
  t.mock.method(Cluster.prototype, 'diagnostics', async name => events.push('failed ' + name));
  t.mock.method(Cluster.prototype, 'compose', async args => {
    assert.equal(args[0], 'down');
    events.push('down');
  });
  t.mock.method(Cluster.prototype, 'command', async (command, args) => {
    assert.deepEqual(args.slice(0, 2), ['image', 'rm']);
    events.push('remove');
    if (failRemoval) throw removal;
  });
  const run = (fail, recover) => runSuite(names.map(name => [name, async () => {
    events.push(name);
    if (fail.includes(name)) throw new Error(name);
  }]), 'kernel', new AbortController().signal, options, recover);
  for (const recover of [false, true]) {
    for (const fail of [[], [names[0]], [names[1]], names]) {
      const expected = ['start', names[0]];
      if (fail.includes(names[0])) {
        expected.push('failed ' + names[0]);
        if (recover) expected.push('down', 'remove', 'start');
      }
      expected.push(names[1]);
      if (fail.includes(names[1])) expected.push('failed ' + names[1]);
      assert.equal(await run(fail, recover), fail.length);
      assert.deepEqual(events.splice(0), [...expected, 'down', 'remove']);
    }
  }
  failRemoval = true;
  await assert.rejects(run([names[0]], true), error => error === removal);
  assert.deepEqual(events, ['start', names[0], 'failed ' + names[0], 'down', 'remove']);
});

test('every shard count partitions whole projects in registration order', async () => {
  const all = (await projects()).map(p => p.names);
  const order = new Map(all.map((names, i) => [names[0], i]));
  const names = all.flat();
  assert.equal(new Set(names).size, names.length);
  for (const name of names) assert.deepEqual((await projects(name)).map(p => p.names), [[name]]);
  for (let count = 1; count <= all.length; ++count) {
    const assigned = new Map();
    for (let index = 1; index <= count; ++index) {
      const shard = await projects('--shard', index + '/' + count);
      assert.ok(shard.length);
      let previous = -1;
      for (const project of shard) {
        const position = order.get(project.names[0]);
        assert.ok(position > previous && !assigned.has(position));
        assert.deepEqual(project.names, all[position]);
        assigned.set(position, index);
        previous = position;
      }
    }
    assert.equal(assigned.size, all.length);
  }
});

test('no shard is longer than another one by more than its shortest project', () => {
  const measured = Object.values(projectSeconds);
  for (let count = 1; count <= measured.length; ++count) {
    const shards = Array.from({ length: count }, () => []);
    for (const [i, shard] of divideProjects(measured, count).entries()) shards[shard - 1].push(measured[i]);
    const loads = shards.map(shard => shard.reduce((sum, seconds) => sum + seconds, 0));
    for (const [i, shard] of shards.entries()) assert.ok(loads[i] - Math.min(...shard) <= Math.min(...loads));
  }
});

test('a symlinked runner lists the shared shard and rejects an extra shard', async t => {
  const all = await projects();
  const index = all.findIndex(p => p.names.includes(forwarded)) + 1;
  assert.ok(index > 0);
  const dir = mkdtempSync(join(tmpdir(), 'cluster-runner-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const link = join(dir, 'linked directory');
  symlinkSync(import.meta.dirname, link, 'dir');
  // Capture the complete list and usage even as the registry grows.
  const list = shard => {
    const result = spawnSync(process.execPath, [join(link, 'run.mjs'), '--list', '--shard', shard],
      { encoding: 'utf8', maxBuffer: Infinity });
    if (result.error) throw result.error;
    return result;
  };
  const shared = list(index + '/' + all.length);
  assert.equal(shared.status, 0, shared.stderr);
  assert.deepEqual(shared.stdout.trim().split('\n'), [forwarded, twoPeers]);
  const tooMany = list('1/' + (all.length + 1));
  assert.equal(tooMany.status, 2);
  assert.match(tooMany.stderr, /Usage:/);
});

test('main removes both signal listeners on success, failure and interruption', async () => {
  const counts = () => ['SIGINT', 'SIGTERM'].map(signal => process.listenerCount(signal));
  const before = counts();
  const args = ['kernel', forwarded];
  for (let i = 0; i < 2; ++i) {
    await main(args, async () => 0);
    assert.deepEqual(counts(), before);
    await assert.rejects(main(args, async () => { throw new Error('executor failed'); }), /executor failed/);
    assert.deepEqual(counts(), before);
    await assert.rejects(main(args, async (selected, kernel, signal) => {
      process.emit('SIGINT');
      signal.throwIfAborted();
    }), /Interrupted by SIGINT/);
    assert.deepEqual(counts(), before);
  }
});

function mockCluster() {
  const membership = { members: nodes.map(nodeId => ({ nodeId, state: 'active', durableProcesses: 1 })) };
  const sockets = new Map(nodes.map((node, i) => [node, {
    parked: 0, homeFrames: { limitBytes: 128 * 1024 * 1024, reservedBytes: 0, refused: i },
  }]));
  return {
    nodes, sockets,
    async state(node) { return { membership, webSockets: sockets.get(node) }; },
    async tenant(name) { return { name }; },
  };
}

test('a refusal during forwarded deployment fails only the first registered callback', async () => {
  const { selected } = (await projects()).find(p => p.names.includes(forwarded));
  const cluster = mockCluster();
  const deployments = [];
  cluster.deploy = async tenant => {
    deployments.push(tenant.name);
    if (tenant.name === 'maximum-forwarded') cluster.sockets.get('node-2').homeFrames.refused++;
  };
  // Keep deployment and the actual before/after checks. Only omit network
  // traffic and polling time on this synchronous fixture.
  const deliveries = [];
  const fixture = {
    async deliver(cluster, { route }) { deliveries.push(route); },
    async waitForCleanup(description, check) { await check(); },
  };
  const failures = [];
  for (const [name, run] of selected) {
    try {
      await run(cluster, fixture);
    } catch (error) {
      assert.equal(error.code, 'ERR_ASSERTION');
      assert.match(error.message, /node-2/);
      failures.push(name);
    }
  }
  assert.deepEqual(deployments, ['maximum-forwarded', 'maximum-two-peers']);
  assert.deepEqual(deliveries, ['forwarded', 'two-peers']);
  assert.deepEqual(failures, [forwarded]);
});

test('cleanup rejects parked sockets, reserved bytes and a changed frame limit independently', async () => {
  for (const change of [
    ws => { ws.parked = 1; },
    ws => { ws.homeFrames.reservedBytes = 1; },
    ws => { ws.homeFrames.limitBytes = 64 * 1024 * 1024; },
  ]) {
    const cluster = mockCluster();
    const check = await frameReservationCheck(cluster);
    await check();
    change(cluster.sockets.get('node-3'));
    await assert.rejects(check(), { code: 'ERR_ASSERTION' });
  }
});

test('initial refusal counts must be nonnegative safe integers', async () => {
  const cluster = mockCluster();
  const frames = cluster.sockets.get('node-2').homeFrames;
  for (const value of [-1, 0.5, 2 ** 53]) {
    frames.refused = value;
    await assert.rejects(frameReservationCheck(cluster), { code: 'ERR_ASSERTION' });
  }
  frames.refused = Number.MAX_SAFE_INTEGER;
  const check = await frameReservationCheck(cluster);
  await check();
});

test('publication cases require their own file kind in the bucket census', () => {
  const dir = 'do/' + 'a'.repeat(64) + '/objects/' + 'b'.repeat(64) + '/00000000/';
  const end = '0000000000000003-00000001.ltx';
  const image = dir + 'snapshot-' + end;
  const merge = dir + 'log1-0000000000000001-' + end;
  for (const [name, expected, other] of [
    ['publication-merges', merge, image], ['publication-snapshots', image, merge],
    ['publication-short-bursts', image, merge], ['publication-steady-writes', image, merge],
  ]) {
    const record = (census, key, test) => census.record({ writes: [[key, { node: [test] }]], final: [key] }, [test]);
    const missing = bucketCensus();
    record(missing, expected, 'other');
    missing.report();
    record(missing, other, name);
    assert.throws(() => missing.report(), new RegExp(name + ' wrote no'));
    const ok = bucketCensus();
    record(ok, expected, name);
    ok.report();
  }
});

test('short bursts must write their own snapshot and cannot prove the merged snapshot requirement', () => {
  const pattern = 'do/snapshot-1';
  const bursts = 'publication-short-bursts', snapshots = 'publication-snapshots';
  const check = writer => {
    const census = bucketCensus([pattern]);
    census.record({ writes: [[pattern, { node: [writer] }]], final: [] }, [bursts]);
    census.report();
    return census.coverage;
  };
  assert.throws(() => check(snapshots), /publication-short-bursts wrote no do\/snapshot-1/);
  const coverage = check(bursts);
  assert.throws(() => mergeCensus([{ shard: '1/1', coverage }], '', new Map([[pattern, ['layout']]])),
    /missing node write in publication-snapshots/);
});

test('the merged census requires each live publication even when restore wrote a snapshot', () => {
  const dir = 'do/' + 'a'.repeat(64) + '/objects/' + 'b'.repeat(64) + '/00000000/';
  const end = '0000000000000003-00000001.ltx';
  const docs = new Map([...layouts()].filter(([key]) => /\/(log1|snapshot)-/.test(key)));
  assert.equal(docs.size, 2);
  const first = bucketCensus();
  const snapshot = dir + 'snapshot-' + end;
  const merged = dir + 'log1-0000000000000001-' + end;
  first.record({ writes: [
    [snapshot, { node: ['threaded-sql-cli-parity'], fixture: ['publication-snapshots'] }],
    [merged, { node: ['other'], apiserver: ['publication-merges'] }],
  ], final: [] }, ['threaded-sql-cli-parity', 'publication-snapshots', 'other', 'publication-merges']);
  assert.throws(() => first.report(), error => ['publication-merges', 'publication-snapshots']
    .every(name => error.message.includes(name + ' wrote no')));

  const second = bucketCensus();
  const reports = [{ shard: '1/2', coverage: first.coverage }, { shard: '2/2', coverage: second.coverage }];
  const check = () => mergeCensus(reports, '', docs);
  assert.throws(check, error => ['publication-merges', 'publication-snapshots', 'docs/durable-data-format.md']
    .every(name => error.message.includes(name)));
  second.record({ writes: [[merged, { node: ['publication-merges'] }]], final: [] }, ['publication-merges']);
  assert.throws(check, /missing node write in publication-snapshots/);
  second.record({ writes: [[snapshot, { node: ['publication-snapshots'] }]], final: [] }, ['publication-snapshots']);
  check();
});

test('each lifetime must write every durable kind, including retired keys', () => {
  const kinds = ['do/a', 'do/b'];
  for (const name of ['lifetime-database', 'lifetime-tenant', 'lifetime-node']) {
    const check = writer => {
      const census = bucketCensus(kinds);
      census.record({ writes: [['do/b', { node: ['other'] }]], final: [] }, ['other']);
      census.record({ writes: [['do/a', { node: [name] }], ['do/b', writer]], final: ['do/a'] }, [name]);
      census.report();
    };
    check({ node: [name] });
    for (const writer of [{ node: ['other'] }, { fixture: [name] }, { apiserver: [name] }]) {
      assert.throws(() => check(writer), new RegExp(name + ' wrote no do/b'));
    }
  }
});

test('the census requires positive terms and locator epochs but permits an absent cut predecessor', () => {
  const ns = 'a'.repeat(64), object = 'b'.repeat(64);
  const shard = `do/${ns}/shards/0`;
  const db = `do/${ns}/objects/${object}/00000000`;
  const locator = epoch => `alarm-wake/node-1/${epoch}/${ns}/0/ffffffff-${'0'.repeat(32)}`;
  const census = bucketCensus();
  const good = [locator('0000000001'), `${shard}/terms/ffffffff`, `${shard}/terms/ffffffff.end`,
    `${shard}/alarms/${object}/00000001-0000000000000000-0000000000000000`,
    `${db}/cut-0000000000000001-00000001-00000000`];
  census.record({ writes: good.map(key => [key, { node: ['good'] }]), final: good }, ['good']);
  census.report();
  const bad = [locator('0000000000'), `${shard}/terms/00000000`, `${shard}/terms/00000000.end`,
    `${db}/cut-0000000000000001-00000000-00000000`, `${db}/snapshot-0000000000000001-00000000.ltx`];
  census.record({ writes: bad.map(key => [key, { node: ['bad'] }]), final: [] }, ['bad']);
  assert.throws(() => census.report(), error =>
    bad.every(key => error.message.includes(`undocumented key "${key}"`)));
});

test('the census checks temporary keys, keeps every writer and only reports gaps', () => {
  const census = bucketCensus();
  const probes = [
    'nodes/node-1/probe/abcd12345678-0',
    'members/node-1/probe/check-000001a292d65f06-20',
    'check/storage-000001a292d65f06-20/create',
    'check/storage-000001a292d65f06-20/concurrent-abcd12345678-19',
  ];
  const alarm = 'alarm-wake/node-1/check-000001a28f4aaf06-20';
  const writes = probes.map(key => [key, { node: ['setup'] }]);
  writes.push([alarm, { node: ['case-a'] }]);
  census.record({ writes, final: [] }, ['setup', 'case-a']);
  census.record({ writes: [['cluster/bucket', { node: ['case-b'] }]], final: ['cluster/bucket'] }, ['case-b']);
  const gaps = census.report();
  assert.ok(gaps.includes('members/tool-<id>'));
  assert.ok(!gaps.includes('cluster/bucket'));
  assert.ok(!gaps.includes('nodes/<node>/probe/<run:12>-<round>'));
  assert.ok(!gaps.includes('members/<node>/probe/check-<time:16>-<pid>'));
  assert.ok(!gaps.includes('alarm-wake/<node>/check-<time:16>-<pid>'));
  assert.equal(gaps.length, new Set(gaps).size);

  census.record({ writes: [['stray/tmp', { node: ['case-a', 'case-b'] }]], final: ['stray/final'] }, ['case-a', 'case-b']);
  assert.throws(() => census.report(), error => {
    assert.match(error.message, /undocumented key "stray\/tmp" written by case-a, case-b/);
    assert.match(error.message, /unrecorded final key "stray\/final" in case-a, case-b/);
    return true;
  });
});

test('the census covers the recovery feature and all three intents even after cleanup', () => {
  const patterns = [...layouts().keys()].filter(pattern =>
    pattern === 'cluster/features/<feature>' || pattern.startsWith('cluster/changes/pending/'));
  assert.equal(patterns.length, 4);
  const census = bucketCensus(patterns);
  const feature = 'cluster/features/change-recovery';
  const intents = ['tenants/acme/manifest/0000000001', 'hostnames/site.test/0000000002',
    'namespaces/' + 'd'.repeat(64) + '.deleted'].map(fact => 'cluster/changes/pending/' + fact);
  const writes = [feature, ...intents].map(key => [key, { apiserver: ['setup'] }]);
  census.record({ writes, final: [feature] }, ['setup']);
  assert.deepEqual(census.report(), []);
});

test('the control layouts exclude retired names, zero counters and the old counter width', () => {
  const census = bucketCensus();
  const old = [
    'members/node-1/probe/abcd12345678-0', 'nodes/node-1/check-1797700366086-20',
    'members/node-1/0000000001.restarting-00000000000000000042',
    'members/node-1/0000000000', 'tenants/acme/manifest/0000000000', 'hostnames/a.test/0000000000',
    'tenants/acme/current', 'tenants/acme/manifest/00000000000000000001',
    'cluster/changes/pending/tenants/acme/manifest/0000000000',
    'cluster/changes/pending/hostnames/site.test/0000000000',
    'cluster/changes/pending/hostnames/site.test/1',
    'cluster/changes/pending/namespaces/extra/' + 'd'.repeat(64) + '.deleted',
    'nodes/node-1/usage/2026-01-02T03', 'nodes/node-1/usage-proof/acme/2026-01-02T03',
  ];
  census.record({ writes: old.map(key => [key, { node: ['setup'] }]), final: [] }, ['setup']);
  assert.throws(() => census.report(), error => old.every(key =>
    error.message.includes('undocumented key "' + key + '" written by setup')));
});

test('the layouts supply complete keys and exact field spellings', () => {
  const patterns = readPatterns([
    '```bucket-keys', 'example/<tenant>/<epoch:10 decimal>/<term:8>.end  new key', '```',
    '<!-- bucket-keys -->', '', '| Key | Content |', '| --- | --- |', '| `other/<hour>`, `fixed` | ignored `note` |',
  ].join('\n'));
  const census = bucketCensus(patterns);
  const key = 'example/ab-2/0000000007/abcdef00.end';
  const record = key => census.record({ writes: [[key, { node: ['unit'] }]], final: [key] }, ['unit']);
  record(key);
  record('other/2026-01-02T03');
  assert.deepEqual(census.report(), ['fixed']);
  for (const bad of [key + '/extra', key.replace('.end', 'Xend'), key.toUpperCase(),
    key.replace('abcdef', 'ABCDEF'), key.replace('0000000007', '7'), 'other/2026-01-02T24']) record(bad);
  assert.throws(() => census.report(), error => error.message.split('undocumented key').length === 7);
  assert.throws(() => bucketCensus(['test/<typo>']), /unknown field/);
  assert.throws(() => readPatterns('ordinary prose'), /missing bucket-keys/);
});

test('overlapping writes keep their original case and multipart counts only on success', { timeout: 5000 }, async t => {
  const held = Promise.withResolvers();
  const origin = createServer((request, response) => {
    request.resume();
    assert.ok(!('x-census-fixture' in request.headers));
    if (request.url.endsWith('?slow')) return held.resolve(response);
    if (request.url.endsWith('?lost')) response.statusCode = 412;
    response.end(request.url.includes('good') ? '<CompleteMultipartUploadResult></CompleteMultipartUploadResult>' :
      '<Error>conflict</Error>');
  });
  await new Promise(resolve => origin.listen(0, '127.0.0.1', resolve));
  const capture = recorder('before', { host: '127.0.0.1', port: origin.address().port },
    new Map([['runner', 'node'], ['control', 'apiserver']]));
  t.after(() => { capture.relay.close(); origin.close(); });
  await new Promise(resolve => capture.relay.listen(0, '127.0.0.1', resolve));
  const send = async (path, method = 'PUT', headers = {}) =>
    (await fetch(`http://127.0.0.1:${capture.relay.address().port}/coworkerd/${path}`, { method, headers })).text();
  const signed = id => ({ authorization: `AWS4-HMAC-SHA256 Credential=${id}/scope` });
  const first = send('same%2Fkey?slow', 'PUT', signed('runner'));
  const reply = await held.promise;
  capture.select('after');
  await Promise.all([send('same/key', 'PUT', signed('control')),
    send('same/key', 'PUT', requestShape('storage', 'PUT', 'same/key', {
      credential: { accessKey: 'control', secretKey: 'unused' },
    }).headers), send('conflict?lost'), send('pending?uploads', 'POST'),
    send('part?partNumber=1&uploadId=one'), send('bad?uploadId=one', 'POST'),
    send('good?uploadId=two', 'POST', signed('unknown')), send('deleted', 'DELETE')]);
  reply.end();
  await first;
  const entries = new Map(await capture.finish());
  assert.deepEqual([...entries.keys()].sort(), ['good', 'same/key']);
  assert.deepEqual(entries.get('same/key'), { node: ['before'], apiserver: ['after'], fixture: ['after'] });
  assert.deepEqual(entries.get('good'), { fixture: ['after'] });
});

test('only daemon writes cover a pattern and the merge retains every case by role', () => {
  const docs = new Map([['fixed', ['one.md']], ['item/<id>', ['one.md', 'two.md']]]);
  const first = bucketCensus([...docs.keys()]);
  first.record({ writes: [['fixed', { node: ['start'] }], ['item/test', { fixture: ['seed'] }]], final: [] },
    ['start', 'seed']);
  assert.deepEqual(first.report(), ['item/<id>']);
  const reports = [
    { shard: '1/2', coverage: first.coverage },
    { shard: '2/2', coverage: { fixed: { node: ['start', 'later'] } } },
  ];
  const merge = exceptions => mergeCensus(reports, exceptions, docs, number => number === '12');
  assert.throws(() => merge(''), /unwritten: item\/<id> \(one.md, two.md\)/);
  assert.throws(() => merge('item/<id> #14'), /#14 is not an open issue/);
  assert.throws(() => merge('removed #12'), /obsolete bucket exception/);
  assert.throws(() => merge('item/<id> #12\nitem/<id> #12'), /duplicate bucket exception/);
  assert.throws(() => merge('item/<id> #12 #13'), /obsolete bucket exception/);
  assert.throws(() => merge('item/<id>'), /expected a bucket pattern and #issue/);
  assert.deepEqual(merge('item/<id> #12').fixed.node, ['later', 'start']);
  reports[1].coverage['item/<id>'] = { apiserver: ['revoke'] };
  assert.deepEqual(merge('')['item/<id>'], { fixture: ['seed'], apiserver: ['revoke'] });
  assert.throws(() => merge('item/<id> #12'), /stale exception: item\/<id> .*#12/);
  reports[1].shard = '1/2';
  assert.throws(() => merge(''), /expected 1\/2, 2\/2, found 1\/2, 1\/2/);
  reports.pop();
  assert.throws(() => merge(''), /expected 1\/1, found 1\/2/);
});

test('the final listing follows every page and rejects an incomplete scan', async () => {
  const first = '<Key>one</Key><IsTruncated>true</IsTruncated>';
  const next = first + '<NextContinuationToken>t&amp;1</NextContinuationToken>';
  assert.deepEqual(await listPages(async query => {
    if (!query['continuation-token']) return next;
    assert.equal(query['continuation-token'], 't&1');
    return '<Key>two</Key><IsTruncated>false</IsTruncated>';
  }), ['one', 'two']);
  for (const page of [first, next]) {
    await assert.rejects(listPages(async () => page), /missing or repeated continuation token/);
  }
});

test('a shared project switches writers before the case and checks before cleanup', async t => {
  const events = [];
  t.mock.method(Cluster.prototype, 'start', async function () { events.push(this.firstCase); });
  t.mock.method(Cluster.prototype, 'reportMemory', async () => {});
  t.mock.method(Cluster.prototype, 'compose', async args => {
    if (args[0] === 'stop') return events.push('stop');
    assert.deepEqual(args.slice(0, 5), ['exec', '-T', 'census', 'node', '/storage/census.mjs']);
    events.push(args.at(-1));
    return JSON.stringify({ writes: [['removed', { node: ['second'] }]], final: [] });
  });
  const visit = async () => events.push('visit');
  const census = bucketCensus(['known']);
  assert.equal(await runSuite([['first', visit], ['second', visit]], 'kernel', new AbortController().signal,
    {}, false, census), 0);
  assert.deepEqual(events, ['first', 'visit', 'second', 'visit', 'stop', 'finish']);
  assert.throws(() => census.report(), /undocumented key "removed" written by second/);
});
