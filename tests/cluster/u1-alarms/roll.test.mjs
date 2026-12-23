import assert from 'node:assert/strict';
import { test } from 'node:test';
import { overlapLines, shardRelease } from './log-audit.mjs';
import { rollNode, waitForCompaction, waitForPartners } from './roll.mjs';

test('count only the overlapping original diagnostic, once per raw line', () => {
  const text = 'unverified overlapping partner original';
  assert.equal(overlapLines('unverified partner layout\ntoo many outstanding partner finishes'), 0);
  assert.equal(overlapLines('warning: ' + text + ' ' + text + '\r\nother\n' + text), 2);
});

const nodes = ['node-1', 'node-2', 'node-3'];
const gap = { recordedPartners: 0, defaultPartners: 2 };
const step = { node: nodes[1], round: 2, when: 'after-start', instance: 'new-1' };

function fixture(change) {
  let ms = 0;
  const events = [];
  const cluster = {
    nodes,
    async state(node) {
      const i = nodes.indexOf(node);
      const state = {
        nodeId: node, server: { startedAtUnixMs: 1000 + i },
        membership: {
          instance: 'new-' + i, epoch: String(i + 1), leaseStatus: 'active',
          members: nodes.map((nodeId, j) => ({ nodeId, epoch: String(j + 1), state: 'active', durableProcesses: 1 })),
        },
        durableLog: { data: { shortfalls: [] } },
        durableShards: { held: { count: i } },
      };
      change(state, i, ms);
      return state;
    },
  };
  const emit = (phase, data) => events.push({ phase, ...data });
  const options = {
    now: () => ms, sleep: async interval => { ms += interval; }, timeout: 180000, uptime: new Map(),
  };
  const run = (input = step) => waitForPartners(cluster, input, emit, options);
  const roll = replace => rollNode(cluster, { round: 2, node: nodes[1], policy: 'merge' }, replace, emit, options);
  return { events, run, roll };
}

test('wait for the current member, then all peers clear in the same pass', async () => {
  const { events, run } = fixture((state, i, ms) => {
    if (ms === 0 && i === 2) state.membership.members[1].epoch = 'old';
    if (ms === 500 && i === 0) state.durableLog.data.shortfalls = [gap];
    if (ms === 1000 && i === 2) state.durableLog.data.shortfalls = [{ ...gap, recordedPartners: 1 }];
  });
  assert.deepEqual(await run(), { instance: step.instance, heldTotal: 3 });
  assert.deepEqual(events.map(e => e.shortfallWaitMs), [null, 0, 500, 1000]);
  assert.deepEqual(events.map(e => e.phase), ['partners-waiting', 'partners-waiting', 'partners-waiting', 'partners-ready']);
  assert.equal(events[2].counts['node-3'].shortfalls[0].recordedPartners, 1);
  assert.equal(events[3].membershipMs, 500);
  assert.equal(events[3].held, 1);
  assert.deepEqual(Object.values(events[3].counts).map(n => n.held), [0, 1, 2]);
});

test('report zero additional wait if already clear, then sample again before the next drain', async () => {
  let late = false;
  const { events, run } = fixture((state, i) => {
    if (late && i === 0) state.durableLog.data.shortfalls = [gap];
  });
  await run();
  assert.equal(events[0].shortfallWaitMs, 0);
  late = true;
  await assert.rejects(run(), /timed out/);
  assert.equal(events.at(-1).phase, 'partners-timeout');
  assert.equal(events.filter(e => e.phase === 'partners-ready').length, 1);
});

for (const [reason, change, error] of [
  ['missing shortfalls', s => { delete s.durableLog.data; }, /shortfalls/],
  ['non-array shortfalls', s => { s.durableLog.data.shortfalls = {}; }, /shortfalls/],
  ['invalid partner counts', s => { s.durableLog.data.shortfalls = [{ ...gap, recordedPartners: 2 }]; }, /invalid shortfall/],
  ['invalid held count', s => { s.durableShards.held.count = '1'; }, /held.count/],
  ['changed instance', s => { s.membership.instance = 'wrong'; }, /changed instance/],
  ['inactive lease', s => { s.membership.leaseStatus = 'lost'; }, /timed out/],
  ['missing member', s => { s.membership.members.pop(); }, /timed out/],
  ['unresponsive peer', () => { throw new Error('no reply'); }, /no reply/],
]) {
  test('do not proceed with ' + reason, async () => {
    const { events, run } = fixture((s, i) => { if (i === 1) change(s); });
    await assert.rejects(run(), error);
    assert.ok(!events.some(e => e.phase === 'partners-ready'));
  });
}

test('a replacement cannot start or finish until both sides of the roll have cleared', async () => {
  let started = false;
  const { events, roll } = fixture((s, i, ms) => {
    if (i === 1 && !started) s.membership.instance = 'old';
    if (i === 0 && ms <= 60000) s.durableLog.data.shortfalls = [gap];
    if (i === 2 && started && ms < 61500) s.durableLog.data.shortfalls = [gap];
  });
  await roll(async (node, policy, previous, round) => {
    assert.deepEqual([node, policy, previous, round], [nodes[1], 'merge', 'old', 2]);
    assert.equal(events.at(-1).uptimeWaitMs, 60000);
    assert.equal(events.at(-1).shortfallWaitMs, 500);
    assert.equal(events.at(-1).when, 'before-stop');
    started = true;
    return step.instance;
  });
  assert.equal(events.at(-2).when, 'after-start');
  assert.equal(events.at(-2).shortfallWaitMs, 1000);
  assert.equal(events.at(-1).phase, 'ready');
});

test('a persistent gap prevents drain, and an unchanged instance prevents completion', async () => {
  const blocked = fixture(s => { s.durableLog.data.shortfalls = [gap]; });
  await assert.rejects(blocked.roll(() => assert.fail('must not drain')), /timed out/);
  const stale = fixture(() => {});
  await assert.rejects(stale.roll(() => step.instance), /did not restart/);
  assert.ok(!stale.events.some(e => e.phase === 'ready'));
});

test('clear arrays cannot bypass one continuous minute on both surviving nodes', async () => {
  const { run, events } = fixture((s, i, ms) => {
    if (i === 0 && ms >= 59500) s.server.startedAtUnixMs++;
    if (i === 2 && ms >= 60000) s.membership.instance = 'restarted';
  });
  await run({ ...step, when: 'before-stop' });
  const ready = events.at(-1);
  assert.equal(ready.uptimeWaitMs, 120000);
  assert.deepEqual(Object.values(ready.upMs), [60500, 120000, 60000]);
  assert.equal(ready.shortfallWaitMs, 0);
  assert.ok(events.slice(0, -1).every(e => e.phase === 'partners-waiting'));
});

test('new member restarts the minute for the next stop, even with no shortfalls', async () => {
  let replaced = false;
  const { roll, run, events } = fixture((s, i) => {
    if (i === 1 && !replaced) s.membership.instance = 'old';
  });
  await roll(() => { replaced = true; return step.instance; });
  assert.equal(events.at(-2).upMs['node-2'], 0);
  await run({ node: nodes[2], when: 'before-stop' });
  assert.equal(events.at(-1).uptimeWaitMs, 60000);
  assert.deepEqual(Object.values(events.at(-1).upMs), [120000, 60000, 120000]);
});

test('record the direct release once, including failures, independently of the exit summary', () => {
  const event = (event, failed) => '2026-12-23T04:50:37.825Z [server-drain] ' + JSON.stringify({
    nodeId: nodes[0], event, durableObjects: { release: { written: 2, failed } },
  });
  const record = event('shards-released', 1);
  assert.deepEqual(shardRelease(record + '\n' + event('exit', 0), nodes[0]), { written: 2, failed: 1 });
  assert.throws(() => shardRelease('', nodes[0]));
  assert.throws(() => shardRelease(record + '\n' + record, nodes[0]));
  assert.throws(() => shardRelease(record, nodes[1]));
  assert.throws(() => shardRelease(event('shards-released', '0'), nodes[0]));
});

test('track exact pre-stop sum through a delayed recovery independently of partner readiness', async () => {
  let replaced = false;
  const { events, roll } = fixture((s, i, ms) => {
    if (!replaced && i === 1) s.membership.instance = 'old';
    if (replaced && i === 2 && ms < 62000) s.durableShards.held.count = 1;
    if (replaced && i === 0 && ms < 60500) s.durableLog.data.shortfalls = [gap];
  });
  const target = await roll(() => { replaced = true; return step.instance; });
  assert.equal(target, 3);
  assert.equal(events.at(-2).targetHeld, 3);
  assert.equal(events.at(-2).shortfallWaitMs, 500);
  assert.equal(events.at(-2).heldWaitMs, 1500);
  assert.equal(events.at(-1).stopToReadyMs, 2000);
});

test('lost or excess coverage before a subsequent stop blocks it even with empty shortfalls', async () => {
  for (const held of [1, 3]) {
    const { run, events } = fixture((s, i) => { if (i === 2) s.durableShards.held.count = held; });
    await assert.rejects(run({ ...step, when: 'before-stop', targetHeld: 3 }), /restored held count/);
    assert.equal(events.at(-1).heldTotal, 1 + held);
    assert.ok(!events.some(e => e.phase === 'partners-ready'));
  }
});

test('allow a full compatibility hold and require all clear in one sample', async () => {
  let ms = 0;
  const events = [];
  const cluster = { nodes, state(node) {
    const waiting = node === nodes[0] ? ms < 600000 : node === nodes[1] && ms === 600000;
    return { durableLog: { compactionWait: waiting ? 'waiting' : '' } };
  } };
  await waitForCompaction(cluster, (phase, row) => events.push({ phase, ...row }),
    { now: () => ms, sleep: async n => { ms += n; } });
  assert.deepEqual(events, [
    { phase: 'compaction-waiting', blocked: [nodes[0]], elapsedMs: 0 },
    { phase: 'compaction-waiting', blocked: [nodes[1]], elapsedMs: 600000 },
    { phase: 'compaction-eligible', elapsedMs: 605000 },
  ]);
});

test('a missing field or persistent hold cannot start the merge observation', async () => {
  const check = reason => waitForCompaction({ nodes, state: () => ({ durableLog: { compactionWait: reason } }) },
    () => {}, { timeout: 0 });
  await assert.rejects(check(), /missing durableLog.compactionWait/);
  await assert.rejects(check('still waiting'), /eligibility timed out/);
});
