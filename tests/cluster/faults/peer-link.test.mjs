import assert from 'node:assert/strict';
import test from 'node:test';
import { peerLink, peerLinkOptions } from './peer-link.mjs';
import { PeerRelay } from './peer-relay.mjs';

const nodes = ['node-1', 'node-2', 'node-3', 'node-4'];
const [left, right, third, fourth] = nodes;
const addresses = ['first', 'second'];

test('close established channels and reject new ones only between the chosen members', () => {
  const relay = new PeerRelay();
  const closed = [];
  const open = (from, to) => relay.accept(from, to, () => closed.push([from, to]));
  const pair = [['first', right], ['second', left]];
  const controls = [['third', fourth], ['fourth', third], ['third', left], ['first', third]];
  for (const path of [...pair, ...controls]) open(...path);
  relay.change(left, right, 'isolated', 1, addresses);
  assert.deepEqual(closed, pair);
  for (const path of controls) assert.ok(open(...path));
  for (const path of pair) assert.equal(open(...path), undefined);
  assert.deepEqual(closed, pair.concat(pair));
  assert.deepEqual(relay.change(left, right, 'connected', 2).previousDrops, { [left]: 2, [right]: 2 });
  for (const path of pair) assert.ok(open(...path));
  relay.change(left, right, 'isolated', 3, addresses);
  assert.throws(() => relay.change(left, right, 'connected', 2), /stale/);
  for (const path of pair) assert.equal(open(...path), undefined);
  relay.change(left, right, 'connected', 4);
  assert.throws(() => relay.change(left, right, 'isolated', 3, addresses), /stale/);
  for (const path of pair) assert.ok(open(...path));
});

function fixture() {
  const relay = new PeerRelay();
  const observations = [];
  const counts = new Map(nodes.map(node => [node, 0]));
  const controller = new AbortController();
  let cleanup;
  const barriers = {
    signal: controller.signal,
    step: (node, operation, position, attempt) => ({ node, operation, position, attempt }),
    observe: (step, detail) => observations.push({ ...step, detail }),
    reach: async (step, detail) => observations.push({ ...step, detail }),
    onCleanup(fn) { cleanup = fn; },
  };
  const cluster = {
    nodes,
    async state(nodeId) {
      const tick = counts.get(nodeId) + 1;
      counts.set(nodeId, tick);
      const membership = {
        backend: 'objectStore', epoch: '1', instance: nodeId, leaseStatus: 'active', selfExpired: false,
        lists: 2 * tick, listFailures: 0, listConnected: true,
        heartbeatsWritten: tick, heartbeatFailures: 0, heartbeatConnected: true,
        members: nodes.map(peer => ({
          nodeId: peer, epoch: '1', state: 'active', address: peerLinkOptions().configureNode(peer).advertisedAddress,
          heartbeatUnixMs: tick * 1000,
        })),
      };
      return { nodeId, membership };
    },
    async compose(args, options) {
      assert.deepEqual(args.slice(0, 5), ['exec', '-T', 'peer-link', 'node', '/peer-relay.mjs']);
      if (controller.signal.aborted) assert.equal(options.cleanup, true);
      const [a, b, state, attempt] = args.slice(5);
      return JSON.stringify(relay.change(a, b, state, Number(attempt), addresses));
    },
  };
  return {
    cluster, relay, observations,
    async run(fn) {
      try {
        return await fn(await peerLink(cluster, barriers, left, right));
      } finally {
        controller.abort();
        await cleanup();
      }
    },
  };
}

test('advertise only peer ports and observe independent progress before, across and after a flap', async () => {
  const { configureNode } = peerLinkOptions();
  for (const [i, node] of nodes.entries()) {
    assert.deepEqual(configureNode(node), { advertisedAddress: 'peer-link:' + (18001 + i) });
  }
  const f = fixture();
  await f.run(async link => {
    for (const state of ['isolated', 'connected', 'isolated', 'connected']) {
      const result = await (state === 'isolated' ? link.isolate() : link.recover());
      assert.equal(result.state, state);
      assert.equal(Boolean(f.relay.accept('second', left, () => {})), state === 'connected');
      assert.deepEqual(result.evidence.map(row => row.node), [left, right]);
    }
    await link.sample();
  });
  const transitions = f.observations.filter(row => row.operation === 'peer-link');
  assert.deepEqual(transitions.map(row => [row.position, row.attempt]), [
    [right + '/isolated', 1], [right + '/connected', 2], [right + '/isolated', 3],
    [right + '/connected', 4], [right + '/connected', 5],
  ]);
  for (const { attempt, detail: { state } } of transitions.slice(0, 4)) {
    for (const node of [left, right]) {
      const peer = node === left ? right : left;
      for (const [operation, field] of [
        ['bucket-read', 'lists'], ['bucket-write', 'puts'], ['membership-refresh', 'heartbeatUnixMs'],
      ]) {
        const rows = f.observations.filter(row => row.node === node && row.attempt === attempt &&
          row.operation === operation && !row.position.includes('/initial/') && !row.position.includes('/sample/'));
        assert.deepEqual(rows.map(row => row.position),
          [peer + '/before-' + state, peer + '/' + state + '/begin', peer + '/' + state + '/end']);
        assert.ok(rows[2].detail[field] > rows[1].detail[field]);
      }
    }
  }
});

for (const node of [left, right]) {
  for (const [condition, change, error] of [
    ['shared result', row => { row.nodeId = node === left ? right : left; }, /wrong probe/],
    ['relabeled result', row => { row.membership.instance = node === left ? right : left; }, /shared membership/],
    ['lost reads', row => { row.membership.listConnected = false; }, /bucket read/],
    ['lost writes', row => { row.membership.heartbeatConnected = false; }, /bucket write/],
    ['transient outage', row => { row.membership.listFailures++; }, /failed read/],
    ['expired membership', row => { row.membership.leaseStatus = 'expired'; }, /lease/],
    ['missing peer', row => { row.membership.members = []; }, /lost node/],
    ['new peer epoch', row => { for (const m of row.membership.members) m.epoch = 'new'; }, /different epoch/],
  ]) {
    test(node + ' rejects ' + condition + ' and restores after failure', async () => {
      const f = fixture();
      await assert.rejects(f.run(async link => {
        await link.isolate();
        const original = f.cluster.state;
        f.cluster.state = async id => {
          const row = await original(id);
          if (id === node) change(row);
          return row;
        };
        await link.sample();
      }), error);
      assert.ok(f.relay.accept('first', right, () => {}));
      assert.ok(f.relay.accept('second', left, () => {}));
    });
  }
}

test('a lost change reply still restores both directions', async () => {
  const f = fixture();
  const compose = f.cluster.compose;
  f.cluster.compose = async (args, options) => {
    const result = await compose(args, options);
    if (!options.cleanup) throw new Error('lost reply');
    return result;
  };
  await assert.rejects(f.run(link => link.isolate()), /lost reply/);
  assert.ok(f.relay.accept('first', right, () => {}));
  assert.ok(f.relay.accept('second', left, () => {}));
});

for (const field of ['lists', 'heartbeatsWritten', 'heartbeatUnixMs']) {
  test('cached ' + field + ' on one side cannot complete a new sample', async () => {
    const f = fixture();
    await f.run(async link => {
      const original = f.cluster.state;
      let calls = 0;
      let cached;
      f.cluster.state = async id => {
        const row = await original(id);
        if (id === right) {
          const source = field === 'heartbeatUnixMs' ? row.membership.members[0] : row.membership;
          if (++calls === 1) cached = source[field];
          if (calls === 2) source[field] = cached;
        }
        return row;
      };
      await link.sample();
      assert.equal(calls, 3);
    });
  });
}

test('late recovery after another isolation cannot report the link as healed', async () => {
  const f = fixture();
  const compose = f.cluster.compose;
  const arrived = Promise.withResolvers();
  const resume = Promise.withResolvers();
  f.cluster.compose = async (args, options) => {
    const result = await compose(args, options);
    if (args.at(-1) === '2') {
      arrived.resolve();
      await resume.promise;
    }
    return result;
  };
  await f.run(async link => {
    await link.isolate();
    const recovery = link.recover();
    await arrived.promise;
    await link.isolate();
    resume.resolve();
    await assert.rejects(recovery, /superseded/);
    assert.equal(f.relay.accept('second', left, () => {}), undefined);
    assert.ok(!f.observations.some(row => row.operation === 'peer-link' && row.attempt === 2));
  });
});

test('a new change invalidates evidence still arriving for the previous change', async () => {
  const f = fixture();
  await f.run(async link => {
    const original = f.cluster.state;
    const started = Promise.withResolvers();
    const release = Promise.withResolvers();
    let calls = 0;
    f.cluster.state = async node => {
      if (node === left && ++calls === 3) {
        started.resolve();
        await release.promise;
      }
      return original(node);
    };
    const isolate = link.isolate();
    await started.promise;
    await link.recover();
    release.resolve();
    await assert.rejects(isolate, /superseded/);
    assert.ok(!f.observations.some(row => row.position.endsWith('/isolated/end')));
  });
});
