import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { beforeEach, test } from 'node:test';
import { main } from './run.mjs';
import { frameReservationCheck } from './websocket-maximum-message.mjs';

const prefix = 'websocket-maximum-message-';
const local = prefix + 'local';
const forwarded = prefix + 'forwarded';
const twoPeers = prefix + 'two-peers';
const homePeer = prefix + 'home-peer';
const nodes = ['node-1', 'node-2', 'node-3'];

beforeEach(t => { t.mock.method(console, 'log', () => {}); });

// Record the real project selection and callbacks without starting any daemons.
// A single shard excludes archive-only repetitions.
async function projects(...args) {
  const starts = [];
  await main(['kernel', ...(args.length ? args : ['--shard', '1/1'])],
    async (selected, kernel, signal, options) => {
      starts.push({ selected, options, names: selected.map(([name]) => name) });
      return 0;
    });
  return starts;
}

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

test('the seven CI shards take the next project in order of load, then shard number', async () => {
  const weights = new Map([
    ['ingress-placement-default', 6], ['native-session-working-set', 4],
    ['outbound-worker', 4], ['live-request-lease', 9],
  ]);
  const loads = Array(7).fill(0);
  const assigned = new Map();
  for (let i = 0; i < loads.length; ++i) {
    for (const { names } of await projects('--shard', (i + 1) + '/7')) assigned.set(names[0], i);
  }
  for (const { names: [first] } of await projects()) {
    const actual = assigned.get(first);
    assert.equal(actual, loads.indexOf(Math.min(...loads)), first);
    loads[actual] += weights.get(first) ?? 1;
  }
});

test('every shard count partitions whole projects in registration order', async () => {
  const all = (await projects()).map(p => p.names);
  const order = new Map(all.map((names, i) => [names[0], i]));
  const names = all.flat();
  assert.equal(new Set(names).size, names.length);
  for (const name of names) assert.deepEqual((await projects(name)).map(p => p.names), [[name]]);
  for (let count = 1; count <= all.length; ++count) {
    const seen = new Set();
    for (let index = 1; index <= count; ++index) {
      const shard = await projects('--shard', index + '/' + count);
      assert.ok(shard.length);
      let previous = -1;
      for (const project of shard) {
        const position = order.get(project.names[0]);
        assert.ok(position > previous && !seen.has(position));
        assert.deepEqual(project.names, all[position]);
        seen.add(position);
        previous = position;
      }
    }
    assert.equal(seen.size, all.length);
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
