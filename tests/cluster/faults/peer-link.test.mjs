import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection, createServer } from 'node:net';
import test from 'node:test';
import timers from 'node:timers/promises';
import { peerLink, peerLinkOptions } from './peer-link.mjs';
import { forwardPeer, PeerRelay } from './peer-relay.mjs';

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
  let relay = new PeerRelay();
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
        listIntervalMs: 200, heartbeatIntervalMs: 200, memberChanges: 4,
        lists: 3 * tick, listFailures: 0, listConnected: true,
        heartbeatsWritten: 3 * tick, heartbeatFailures: 0, heartbeatConnected: true,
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
      if (state === 'status') return JSON.stringify(relay.status());
      return JSON.stringify(relay.change(a, b, state, Number(attempt), addresses));
    },
  };
  return {
    cluster, relay, observations, barriers,
    restart() { relay = new PeerRelay(); },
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
    ['transient write failure', row => { row.membership.heartbeatFailures++; }, /failed write/],
    ['self-expiry', row => { row.membership.selfExpired = true; }, /true !== false/],
    ['changed instance', row => { row.membership.instance += '-new'; }, /restarted/],
    ['wrong peer address', row => { for (const m of row.membership.members) m.address = 'direct'; }, /bypassing/],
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
    if (args[7] === 'isolated') throw new Error('lost reply');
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

test('sample identities are distinct and no sample starts while recovery is in flight', async () => {
  const f = fixture();
  await f.run(async link => {
    await link.sample();
    await link.isolate();
    await link.sample();
    await link.sample();
    const compose = f.cluster.compose;
    const pending = Promise.withResolvers();
    const deliver = Promise.withResolvers();
    f.cluster.compose = async (args, options) => {
      if (args[7] === 'connected' && !options.cleanup) {
        pending.resolve();
        await deliver.promise;
      }
      return compose(args, options);
    };
    const recovery = link.recover();
    await pending.promise;
    await assert.rejects(link.sample(), /not acknowledged/);
    deliver.resolve();
    await recovery;
  });
  const attempts = f.observations.filter(row => row.node === left && row.operation === 'bucket-read' &&
    row.position === right + '/sample/end').map(row => row.attempt);
  assert.deepEqual(attempts, [1, 2, 3]);
});

for (const [field, inFlight] of [['heartbeatsWritten', 2], ['lists', 1]]) {
  test('late pre-cut ' + field + ' completions cannot prove post-cut access', async () => {
    const f = fixture();
    await f.run(async link => {
      const original = f.cluster.state;
      const baseline = new Map();
      let polls = 0;
      f.cluster.state = async node => {
        const row = await original(node);
        if (f.relay.status().state === 'isolated') {
          if (node === left) polls++;
          if (!baseline.has(node)) baseline.set(node, row.membership[field]);
          if (polls === 2) row.membership[field] = baseline.get(node) + inFlight;
          if (polls === 3) throw new Error('no new operations');
        }
        return row;
      };
      await assert.rejects(link.isolate(), /no new operations/);
      assert.ok(!f.observations.some(row => row.position.endsWith('/isolated/end')));
    });
  });
}

test('removing and adding the peer in the same epoch during a hold invalidates the evidence', async () => {
  const f = fixture();
  const state = f.cluster.state;
  let changes = 0;
  f.cluster.state = async id => {
    const row = await state(id);
    if (id === right) row.membership.memberChanges += changes;
    return row;
  };
  f.barriers.reach = async () => { changes += 2; };
  await assert.rejects(f.run(link => link.isolate()), /membership changed/);
});

test('matching new epochs on both sides cannot establish continuity', async () => {
  const f = fixture();
  await f.run(async link => {
    const original = f.cluster.state;
    f.cluster.state = async node => {
      const row = await original(node);
      row.membership.epoch = '2';
      for (const m of row.membership.members) m.epoch = '2';
      return row;
    };
    await assert.rejects(link.sample(), /changed epoch/);
  });
});

test('a relay restart invalidates isolation evidence and the following recovery', async () => {
  const f = fixture();
  await f.run(async link => {
    await link.isolate();
    f.restart();
    await assert.rejects(link.sample(), /relay restarted/);
    await assert.rejects(link.recover(), /relay restarted/);
  });
});

test('a change applied outside this sample invalidates the evidence even on the same relay', async () => {
  const f = fixture();
  await f.run(async link => {
    await link.isolate();
    f.relay.change(left, right, 'connected', 2);
    await assert.rejects(link.sample(), /relay attempt changed/);
  });
});

test('the API server can see both members before their first mutual listing', async () => {
  const f = fixture();
  const state = f.cluster.state;
  let early = true;
  f.cluster.state = async node => {
    const row = await state(node);
    if (early && node === left) {
      row.membership.members = [];
      early = false;
    }
    return row;
  };
  await f.run(async link => assert.equal(link.initial.length, 2));
  assert.equal(early, false);
});

test('retry a lost cleanup command and fence it on late delivery', async () => {
  const f = fixture();
  const compose = f.cluster.compose;
  let delayed;
  f.cluster.compose = async (args, options) => {
    if (options.cleanup && !delayed) {
      delayed = () => compose(args, options);
      throw new Error('transient restore failure');
    }
    return compose(args, options);
  };
  await f.run(link => link.isolate());
  await assert.rejects(delayed(), /stale/);
  assert.equal(f.relay.status().attempt, 3);
  assert.ok(f.relay.accept('first', right, () => {}));
  assert.ok(f.relay.accept('second', left, () => {}));
});

test('deliver the original restore reply after its retry has completed', async t => {
  const f = fixture();
  const compose = f.cluster.compose;
  const timeout = Promise.withResolvers();
  const deliver = Promise.withResolvers();
  let original;
  t.mock.method(timers, 'setTimeout', () => original ? new Promise(() => {}) : timeout.promise);
  f.cluster.compose = async (args, options) => {
    if (!options.cleanup || original) return compose(args, options);
    assert.equal(options.timeout, 30000);
    const reply = await compose(args, options);
    original = deliver.promise.then(() => reply);
    timeout.resolve();
    return original;
  };
  await f.run(link => link.isolate());
  assert.equal(f.relay.status().attempt, 3);
  deliver.resolve();
  await original;
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(f.observations.filter(row => row.operation === 'peer-link').map(row => row.attempt), [1, 3]);
});

test('cleanup reads the applied attempt after another controller advances the relay', async () => {
  const f = fixture();
  await f.run(async link => {
    await link.isolate();
    f.relay.change(left, right, 'connected', 2);
    f.relay.change(left, right, 'isolated', 3, addresses);
  });
  assert.equal(f.relay.status().attempt, 4);
  assert.ok(f.relay.accept('first', right, () => {}));
  assert.ok(f.relay.accept('second', left, () => {}));
});

test('a late sample at 31 seconds fails even if both members advanced', async t => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const f = fixture();
  await f.run(async link => {
    const compose = f.cluster.compose;
    f.cluster.compose = async (args, options) => {
      if (args[7] === 'status') now += 31000;
      return compose(args, options);
    };
    await assert.rejects(link.sample(), /timed out/);
  });
});

test('reserve the last poll for serial 40-second LISTs after discovery', async t => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const f = fixture();
  const state = f.cluster.state;
  const sleep = timers.setTimeout;
  t.mock.method(timers, 'setTimeout', async (ms, ...args) => {
    if (ms === 30000) return sleep(ms, ...args);
    assert.equal(ms, 20000);
    now += ms;
  });
  f.cluster.state = async id => {
    const row = await state(id);
    const m = row.membership;
    m.listIntervalMs = 40000;
    m.heartbeatIntervalMs = 1000;
    m.lists = [39900, 80200, 120500, 160800].filter(time => time <= now).length;
    if (!m.lists) m.members = [];
    return row;
  };
  await f.run(async link => {
    assert.equal(link.initial.length, 2);
    assert.equal(now, 180000);
  });
});

test('wait for a third member before freezing either global change counter', async () => {
  const f = fixture();
  const state = f.cluster.state;
  let listings = 0;
  f.cluster.state = async id => {
    const row = await state(id);
    if (id === left && ++listings === 1) {
      row.membership.members = row.membership.members.filter(m => m.nodeId !== third);
      row.membership.memberChanges--;
    }
    return row;
  };
  await f.run(async link => assert.equal(link.initial[0].refresh.changes, 4));
  assert.equal(listings, 3);
});

test('a late LIST can publish an old heartbeat while the next LIST stalls on its GET', async () => {
  const f = fixture();
  await f.run(async link => {
    const state = f.cluster.state;
    const baseline = new Map();
    f.cluster.state = async id => {
      const row = await state(id);
      if (f.relay.status().state === 'isolated') {
        const m = row.membership;
        if (!baseline.has(id)) baseline.set(id, m.lists);
        const step = (m.lists - baseline.get(id)) / 3;
        // First a pre-cut LIST, then a new LIST counted before publication.
        // Repeat the stalled observation before delivering its failed GET.
        m.lists = baseline.get(id) + Math.min(step, 2);
        for (const member of m.members) member.heartbeatUnixMs -= Math.max(0, step - 1) * 1000;
        if (step === 4) m.listFailures++;
      }
      return row;
    };
    await assert.rejects(link.isolate(), /failed read/);
    assert.ok(!f.observations.some(row => row.position.endsWith('/isolated/end')));
  });
});

test('forward real sockets to both peer listeners while the other pair stays connected', async t => {
  const relay = new PeerRelay();
  const paths = [[left, right], [right, left], [third, fourth], [fourth, third]];
  const channels = [];
  for (const [from, to] of paths) {
    const host = from === left || from === third ? '127.0.0.1' : '::1';
    const echo = createServer(socket => socket.pipe(socket));
    t.after(() => echo.close());
    echo.listen(0, host);
    await once(echo, 'listening');
    const listener = createServer(client => forwardPeer(relay, client, to, (port, name) => {
      assert.equal(port, 8934);
      assert.equal(name, to + '-peer');
      return createConnection(echo.address().port, host);
    }));
    t.after(() => listener.close());
    listener.listen(0, host);
    await once(listener, 'listening');
    const socket = createConnection(listener.address().port, host);
    t.after(() => socket.destroy());
    await once(socket, 'connect');
    const ping = async () => {
      const reply = once(socket, 'data');
      socket.write(from);
      assert.equal((await reply)[0].toString(), from);
    };
    await ping();
    channels.push({ socket, ping });
  }
  const cut = channels.slice(0, 2).map(({ socket }) => once(socket, 'close'));
  relay.change(left, right, 'isolated', 1, ['127.0.0.1', '::1']);
  await Promise.all(cut);
  for (const { ping } of channels.slice(2)) await ping();
});

test('leaving during a held cut waits for the delayed restore', async () => {
  const f = fixture();
  const reached = Promise.withResolvers();
  const restoring = Promise.withResolvers();
  const deliver = Promise.withResolvers();
  const compose = f.cluster.compose;
  f.barriers.reach = async () => {
    reached.resolve();
    await once(f.barriers.signal, 'abort');
  };
  f.cluster.compose = async (args, options) => {
    if (options.cleanup) {
      restoring.resolve();
      await deliver.promise;
    }
    return compose(args, options);
  };
  let interrupted;
  let done = false;
  const run = f.run(async link => {
    interrupted = assert.rejects(link.isolate(), /superseded/);
    await reached.promise;
  }).finally(() => { done = true; });
  await restoring.promise;
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(done, false);
  assert.equal(f.relay.status().state, 'isolated');
  deliver.resolve();
  await run;
  await interrupted;
  assert.equal(f.relay.status().state, 'connected');
});
