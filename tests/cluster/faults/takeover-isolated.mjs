import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { json, request } from '../cluster.mjs';
import { peerLink, peerLinkOptions } from './peer-link.mjs';

export function advanced(baseline, rows) {
  assert.equal(baseline.length, 2);
  assert.equal(rows.length, 2);
  for (const [i, row] of rows.entries()) {
    for (const key of ['instance', 'epoch', 'changes', 'readFailures', 'writeFailures']) {
      assert.equal(row[key], baseline[i][key], 'unstable bucket or membership');
    }
    assert.equal(row.peerEpoch, rows[1 - i].epoch);
  }
  return rows.every((row, i) => row.lists - baseline[i].lists >= 3 && row.puts - baseline[i].puts >= 3 &&
    row.heartbeat > baseline[i].heartbeat);
}

export function checkRelay(cut, current, state) {
  assert.equal(cut.state, 'isolated');
  for (const key of ['instance', 'left', 'right']) assert.equal(current[key], cut[key]);
  assert.equal(current.state, state);
  assert.equal(current.attempt, cut.attempt + (state === 'connected' ? 1 : 0));
  if (state === 'connected') {
    assert.ok(current.previousDrops[cut.right] > 0, 'no refused connection to the successor');
  }
}

// The shared fixture samples fixed membership. Both members here restart.
// Keep the original cut and establish a fresh baseline at the new epochs.
export async function isolateReturn(cluster, barriers, owner, next) {
  const link = await peerLink(cluster, barriers, owner, next);
  const cut = await link.isolate();
  const members = [owner, next];
  async function verify() {
    const state = JSON.parse(await cluster.compose(['exec', '-T', 'peer-link', 'node',
      '/peer-relay.mjs', owner, next, 'status', String(cut.attempt)]));
    checkRelay(cut, state, 'isolated');
  }
  async function sample() {
    return Promise.all(members.map(async (node, i) => {
      const { membership: m } = await cluster.state(node);
      const peer = members[1 - i];
      const seen = m.members.find(member => member.nodeId === peer);
      assert.equal(m.leaseStatus, 'active');
      assert.equal(m.selfExpired, false);
      assert.equal(m.listConnected, true);
      assert.equal(m.heartbeatConnected, true);
      assert.equal(seen?.state, 'active');
      assert.equal(seen.address, peerLinkOptions().configureNode(peer).advertisedAddress);
      return { epoch: m.epoch, instance: m.instance, changes: m.memberChanges, lists: m.lists,
        puts: m.heartbeatsWritten, readFailures: m.listFailures, writeFailures: m.heartbeatFailures,
        peerEpoch: seen.epoch, heartbeat: seen.heartbeatUnixMs };
    }));
  }

  await verify();
  return {
    async baseline(returned, successor) {
      await verify();
      const rows = await sample();
      assert.deepEqual(rows.map(row => row.epoch), [returned.epoch, successor.epoch]);
      assert.deepEqual(rows.map(row => row.peerEpoch), [successor.epoch, returned.epoch]);
      return rows;
    },
    async confirm(baseline, call) {
      const deadline = performance.now() + 30000;
      let rows;
      while (!advanced(baseline, rows = await sample())) {
        assert.ok(performance.now() < deadline, 'both members must still reach the bucket');
        await delay(500, undefined, { signal: barriers.signal });
      }
      barriers.observe(barriers.step(owner, 'post-return-progress', next, 1), { baseline, rows });
      // Try forwarding only after the first direct read succeeded.
      const blocked = await call(owner, 'isolated-forward');
      assert.equal(json(blocked, 503, 'isolated forward').code, 'PEER_UNAVAILABLE');
      await verify();
    },
    async restored(expected) {
      const event = barriers.events.find(e => e.step?.operation === 'peer-link' && e.detail?.state === 'connected');
      assert.ok(event, 'missing peer restoration');
      checkRelay(cut, event.detail, 'connected');
      const result = await request(cluster.urls[owner], '/takeover/probe', { timeout: 20000 });
      assert.deepEqual(json(result, 200, 'forward after cleanup'), expected);
      console.log('Restored peer', { owner, next, drops: event.detail.previousDrops });
    },
  };
}
