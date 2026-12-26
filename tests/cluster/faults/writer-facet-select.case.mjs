import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { setTimeout as delay } from 'node:timers/promises';
import { durableAnswer, eventually, json, notReady, request } from '../cluster.mjs';
import lookup from './owner-lookup.case.mjs';
import { coldFacetWorker } from './ox-facets.mjs';
import { active, place, stop } from './takeover-live.mjs';

const { WebSocket } = createRequire(new URL('../../../cli/package.json', import.meta.url))('ws');
const values = ['root', 'left', 'right'];

async function run(cluster, barriers) {
  assert.equal(cluster.nodes.length, 1);
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('facetwait');
  const change = await cluster.deploy(tenant, 'probe', coldFacetWorker, { wrangler: {
    durable_objects: { bindings: [{ name: 'NOTES', class_name: 'Note' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Note'] }],
  } });
  await cluster.waitForChange(tenant.path, change);
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Note',
    { token: tenant.token });
  const store = (...args) => cluster.compose(['exec', '-T', 'takeover-store', 'node', '/takeover-store.mjs', ...args]);
  const call = (name, action) => request(cluster.urls[node], '/' + tenant.name + '/probe/' + name + '/' + action,
    { method: 'POST', timeout: 20000 });
  const read = async (name, action) => json(await call(name, action), 200, name + '/' + action).values;
  async function durable() {
    const { processes } = await cluster.state(node);
    const entries = processes.entries.filter(p => p.processClass === 'durable');
    assert.equal(entries.length, 1);
    const [{ generation, pid, state }] = entries;
    assert.equal(state, 'ready');
    return { generation, pid };
  }
  await active(cluster, node, [node]);
  for (const name of ['background', 'installed', 'write', 'delete', 'clear']) {
    assert.deepEqual(await read(name, 'seed'), values);
  }
  // Cold SQLite slots on the same disk and bucket. Open the root and a
  // neighbor before stalling the first numbered database.
  await cluster.compose(['stop', '--timeout', '45', node], { timeout: 65000 });
  await cluster.compose(['start', node]);
  await cluster.refreshUrl(node);
  await active(cluster, node, [node]);

  function connect(name, kind) {
    const url = new URL('/' + tenant.name + '/probe/' + name + '/' + kind, cluster.urls[node]);
    url.protocol = 'ws:';
    const ws = new WebSocket(url, { handshakeTimeout: 15000, perMessageDeflate: false });
    ws.on('error', () => {});  // once() reports errors to the current assertion.
    return ws;
  }
  async function echo(ws) {
    if (ws.readyState === WebSocket.CONNECTING) await once(ws, 'open', { signal: AbortSignal.timeout(15000) });
    assert.equal(ws.readyState, WebSocket.OPEN);
    const reply = once(ws, 'message', { signal: AbortSignal.timeout(5000) });
    ws.send('check');
    assert.equal((await reply)[0].toString(), 'check');
  }

  async function cold(name, action = 'read', socket) {
    const { object } = place({ namespaceId, shards }, name, [node]);
    const prefix = 'do/' + namespaceId + '/objects/' + object + '/00000001/';
    await eventually('warm root', async () => assert.equal(await read(name, 'root'), 'root'));
    assert.equal(await read('neighbor', 'root'), null);
    const before = await durable();
    let heldList = false, gate, affected, neighbor, closed;
    try {
      if (socket) {
        neighbor = connect('neighbor', 'ordinary');
        affected = connect(name, socket);
        await Promise.all([echo(affected), echo(neighbor)]);
        closed = once(affected, 'close').then(([code]) => code, () => -1);
        if (socket === 'park') {
          await eventually('socket parked', async () => {
            const { parked } = (await cluster.state(node)).webSockets;
            if (parked === 0) notReady('socket still active');
            assert.ok(parked >= 1);
          }, { timeout: 60000, interval: 1000 });
          // Parking evicts the home. Wake it before delaying the facet,
          // otherwise the hold can catch the root's own cold size scan.
          await eventually('wake parked home', async () => assert.equal(await read(name, 'root'), 'root'));
        }
      }
      if (name === 'write') assert.equal(await read(name, 'commit'), 'committed');
      await store('arm', prefix, 'hold-list');
      heldList = true;
      const start = performance.now();
      const caught = name === 'installed';
      const first = call(name, caught ? 'catch' : 'read');
      const held = await eventually('facet listing', async () => {
        const trace = JSON.parse(await store('trace'));
        assert.ok(!trace.overflow);
        const event = trace.events.find(e => e.node === node && e.key === prefix && e.held);
        if (!event) notReady('facet listing has not reached the barrier');
        return event;
      }, { timeout: 4500 });
      const probe = performance.now();
      const other = read('neighbor', 'root').then(value => {
        assert.equal(value, null);
        return performance.now() - probe;
      });
      const error = await first;
      const elapsed = performance.now() - start;
      const blocked = await other;
      console.log(name, 'refusal ms', Math.round(elapsed), 'neighbor ms', Math.round(blocked));
      let opened;
      if (caught) {
        const first = json(error, 200, 'Worker caught the refusal');
        assert.match(first.values[0], /STORAGE_UNAVAILABLE/);
        assert.equal(first.values[1], 'root', 'the running Worker could not finish');
        opened = first.opened;
      } else {
        assert.equal(error.status, 503, error.text);
        assert.equal(JSON.parse(error.text).code, 'RESULT_UNCERTAIN');
        assert.match(error.text, /STORAGE_UNAVAILABLE/);
      }
      assert.ok(elapsed >= 2900 && elapsed < 4500, 'expected the default 3 s SELECT limit');
      assert.ok(blocked < 3500, 'another object waited for the cold facet');
      assert.deepEqual(await durable(), before);
      if (name === 'background') {
        gate = await stop(barriers, node, 'opening', prefix, held);
      } else {
        if (socket) {
          assert.equal(await Promise.race([closed, delay(5000, 0)]), 1001);
          await echo(neighbor);
          affected = connect(name, socket);
        }
        let answered = false;
        // Keep the caller outside the durable process until the same open
        // installs. A retry that sees the failed startup again must fail here.
        const next = call(name, action).then(
          result => ({ result }), error => ({ error })).finally(() => { answered = true; });
        await delay(250);
        if (socket) assert.equal(affected.readyState, WebSocket.CONNECTING);
        assert.equal(answered, false, 'another request entered the process during the open');
        assert.equal(await read('neighbor', 'root'), null);
        await store('arm', prefix, 'release-list');
        heldList = false;
        const response = await next;
        if (response.error) throw response.error;
        const joined = json(response.result, 200, name + '/' + action);
        if (socket) await Promise.all([echo(affected), echo(neighbor)]);
        if (caught) assert.notEqual(joined.opened, opened, 'failed initialization was cached');
        const value = joined.values;
        assert.deepEqual(await durable(), before);
        if (name !== 'installed') return value;
        assert.deepEqual(value, values);
        gate = await stop(barriers, node, 'installed', prefix, before);
      }
    } finally {
      affected?.terminate();
      neighbor?.terminate();
      try {
        if (heldList) await store('arm', prefix, 'release-list');
      } finally {
        if (gate) await gate.restore();
      }
    }
    await active(cluster, node, [node]);
    const reply = await eventually(`restart after ${name} on ${node}`, async () =>
      durableAnswer(await call(name, 'read'), name, ['DO_RECOVERING', 'DO_SHARD_WAITING']));
    assert.deepEqual(reply.values, values);
  }

  await cold('background');
  await cold('installed', 'read', 'ordinary');
  assert.deepEqual(await cold('write'), ['committed', 'left', 'right']);
  assert.equal(await cold('delete', 'delete', 'park'), 'deleted');
  assert.deepEqual(await read('delete', 'read'), ['root', null, 'right']);
  assert.equal(await cold('clear', 'clear'), 'cleared');
  assert.deepEqual(await read('clear', 'read'), [null, null, null]);
}

export default {
  name: 'writer-facet-select',
  options: {
    ...lookup.options,
    singleNode: true,
    configureNode: node => ({ ...lookup.options.configureNode(node), durableObjects: { processes: 1, peers: 0 } }),
  },
  timeoutMs: 220000,
  run,
};
