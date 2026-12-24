import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { checkLog } from './takeover-publish.mjs';
import { durableAnswer, eventually, json, notReady, request } from '../cluster.mjs';
import { historyOf, readChains, termName } from './ownership-chain.mjs';
import { active, deploy, place, stop } from './takeover-live.mjs';
import lookup from './owner-lookup.case.mjs';

// A fresh object has exactly one confirmed transaction. Bind the stored
// first image to the exact successful upload that preceded the dispatch.
export function checkPublished(root, pending, held) {
  const prefix = 'do/' + root.namespaceId + '/objects/' + root.object + '/00000000/';
  const entry = pending.entries.find(e => e.key.startsWith(prefix) && e.key.endsWith('.ltx'));
  assert.ok(entry, 'E1: missing upload');
  const bytes = Buffer.from(entry.body, 'base64');
  checkLog(bytes);
  const digest = createHash('sha256').update(bytes).digest('hex');
  assert.ok(pending.traffic.events.some(e => e.method === 'PUT' && e.key === entry.key &&
    e.status === 200 && e.end < held.start && e.digest === digest), 'E1: no upload before end');
}

// Only the first state request after Compose starts the partner can race
// its listener. Give active() that very answer, even if membership still lags.
async function firstPartnerState(cluster, node) {
  const start = performance.now();
  const deadline = AbortSignal.timeout(30000);
  const headers = { authorization: `Bearer ${cluster.management}` };
  let waits = 0;
  try {
    for (;;) {
      deadline.throwIfAborted();
      let response;
      try {
        response = await fetch(cluster.urls[node] + '/__coworkerd/state', {
          headers, redirect: 'manual', signal: AbortSignal.any([deadline, AbortSignal.timeout(5000)]),
        });
      } catch (error) {
        if (error.cause?.code !== 'ECONNREFUSED') throw error;
        ++waits;
        await delay(200, undefined, { signal: deadline });
        continue;
      }
      return json({ status: response.status, text: await response.text() }, 200, `${node} state`);
    }
  } catch (error) {
    if (!deadline.aborted) throw error;
    throw new Error(`${node} state timed out after ${Math.round(performance.now() - start)} ms (waits: ${waits})`,
      { cause: error });
  } finally {
    console.log(`ownership-end-race: ${node} listener waits for ECONNREFUSED: ${waits}`);
  }
}

async function readAfterEnd(cluster, node, root, winner) {
  const label = `E2 ${winner} via ${node} after term 1`;
  await eventually(label, async () => {
    const reply = await request(cluster.urls[node], root.route, { timeout: 20000 });
    const body = durableAnswer(reply, label, ['DO_SHARD_WAITING', 'DO_RECOVERING']);
    assert.deepEqual(body, { id: root.object, value: root.value }, `${label}: HTTP 200 ${reply.text}, expected ${root.value}`);
  }, { timeout: 50000 });
}

// Both signed PUTs come from real daemons. Keep the first in the relay
// after its sender dies, and choose the store order only at the second.
async function run(cluster, barriers) {
  const hosts = cluster.nodes.slice(0, 2);
  const command = (...args) => cluster.compose(['exec', '-T', 'takeover-store', 'node',
    '/takeover-store.mjs', ...args]);
  const snapshot = async () => JSON.parse(await command('snapshot'));
  for (const winner of ['taken', 'continued']) {
    const root = place(await deploy(cluster, 'race-' + winner), winner, hosts);
    const [owner, partner] = root.order;
    for (const node of hosts) await active(cluster, node, hosts);
    const key = termName(root, 1) + '.end';
    await command('arm', key, 'defer');
    const expected = { id: root.object, value: root.value };
    const write = await request(cluster.urls[owner], root.route, { method: 'POST', body: root.value, timeout: 20000 });
    barriers.clientResult(barriers.step(owner, 'confirmed', winner, 1), write);
    assert.deepEqual(json(write, 200, 'E1 write'), expected);
    const initial = historyOf(readChains((await snapshot()).entries), root);
    assert.deepEqual(initial[0].record.partners, [partner]);
    assert.equal(initial[0].end, undefined);

    // Partner loss forces a live change of partners. The owner must
    // publish before dispatch, even though the end request cannot land.
    await cluster.compose(['stop', '--timeout', '45', partner], { timeout: 70000 });
    const held = await eventually('E1 pending continued', async () => {
      const { events } = JSON.parse(await command('trace'));
      const proposal = events.find(e => e.key === key && e.fault === 'defer');
      if (!proposal?.lost) notReady('deferred end has not lost its sender yet');
      return proposal;
    }, { timeout: 90000, interval: 500 });
    const pending = await snapshot();
    assert.equal(held.node, owner);
    assert.ok(!pending.entries.some(e => e.key === key));
    checkPublished(root, pending, held);

    const gate = await stop(barriers, owner, 'end', winner, { key });
    if (winner === 'continued') await command('arm', key, 'race');
    await cluster.compose(['start', partner]);
    await cluster.refreshUrl(partner);
    let first = true;
    await active({
      state(node) {
        if (!first) return cluster.state(node);
        first = false;
        return firstPartnerState(cluster, node);
      },
    }, partner, [partner]);
    await readAfterEnd(cluster, partner, root, winner);
    if (winner === 'taken') await command('arm', key, 'deliver');
    const after = await snapshot();
    const chain = historyOf(readChains(after.entries), root);
    assert.equal(chain[0].end.kind, winner);
    assert.equal(chain[1].record.nodeId, partner);
    const puts = after.traffic.events.filter(e => e.key === key && e.method === 'PUT');
    assert.ok(puts.every(e => e.conditional && (e.node !== owner || e.digest === held.digest)));
    assert.equal(puts.filter(e => e.status === 200).length, 1);
    const rival = puts.find(e => e.node === partner && e.competitor);
    assert.ok(rival && rival.start < puts[0].end, 'E2: no overlap');
    assert.deepEqual([puts[0].status, rival.status], winner === 'continued' ? [200, 412] : [412, 200]);
    await gate.restore();
    await active(cluster, owner, hosts);
    await readAfterEnd(cluster, owner, root, winner);
  }
}

export default { name: 'ownership-end-race', options: lookup.options, run, timeoutMs: 440000 };
