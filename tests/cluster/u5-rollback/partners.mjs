import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { fixtureStore } from '../fixture-store.mjs';
import { termName } from '../faults/ownership-chain.mjs';

// Keep only membership and shard fields needed to examine the wait.
export function sample({ membership, durableLog, durableShards }) {
  return {
    epoch: membership?.epoch, instance: membership?.instance,
    lease: membership?.leaseStatus, expired: membership?.selfExpired,
    members: membership?.members?.filter(m => m.durableProcesses > 0 && m.state === 'active')
      .map(m => ({ node: m.nodeId, epoch: m.epoch })),
    held: durableShards?.held, shortfalls: durableLog?.data?.shortfalls,
  };
}

// Active IDs can precede the new epoch in a peer's view. Wait for
// convergence before starting the independent shortfall timer.
export function currentMembership(views, nodes) {
  return nodes.every(n => {
    const v = views[n];
    return v.epoch && v.instance && v.lease === 'active' && v.expired === false &&
      v.members?.length === nodes.length && nodes.every(peer =>
        v.members.some(m => m.node === peer && m.epoch === views[peer].epoch));
  });
}

async function readViews(cluster) {
  return Object.fromEntries(await Promise.all(cluster.nodes.map(async node =>
    [node, sample(await cluster.state(node, { timeout: 5000 }))])));
}

export async function waitForCurrent(cluster, step, emit) {
  const start = performance.now();
  for (;;) {
    const views = await readViews(cluster);
    const elapsedMs = Math.ceil(performance.now() - start);
    if (currentMembership(views, cluster.nodes)) {
      checkViews(views, cluster.nodes);
      emit('members-current', { step, elapsedMs });
      return;
    }
    emit('membership-lag', { step, elapsedMs, views });
    assert.ok(elapsedMs < 60000, step + ' peers did not learn the new epoch');
    await delay(250);
  }
}

export function checkViews(views, nodes) {
  const counts = {}, gaps = [], held = [];
  for (const node of nodes) {
    const v = views[node];
    assert.equal(v.lease, 'active', node + ' lease');
    assert.equal(v.expired, false, node + ' expired');
    assert.ok(v.instance && v.epoch);
    assert.deepEqual(v.members.map(m => m.node).sort(), nodes.toSorted(), node + ' active membership');
    for (const m of v.members) assert.equal(m.epoch, views[m.node].epoch, node + ' peer generation');
    assert.ok(Array.isArray(v.shortfalls), node + ' missing durableLog.data.shortfalls');
    for (const gap of v.shortfalls) {
      assert.ok(Number.isInteger(gap.recordedPartners) && gap.recordedPartners >= 0 &&
        gap.recordedPartners < gap.defaultPartners && gap.defaultPartners <= nodes.length - 1);
      gaps.push({ node, ...gap });
    }
    assert.ok(Number.isInteger(v.held?.count) && v.held.count >= 0, node + ' missing held count');
    counts[node] = v.held.count;
    const prior = held.length;
    for (const [namespaceId, ns] of Object.entries(v.held.namespaces)) {
      assert.equal(ns.shards.length, ns.count);
      for (const { shard, epoch, nodeEpoch } of ns.shards) {
        assert.equal(nodeEpoch, v.epoch);
        held.push({ node, namespaceId, shard, epoch, nodeEpoch, instance: v.instance });
      }
    }
    assert.equal(held.length - prior, counts[node], node + ' inconsistent held count');
  }
  return { counts, gaps, held };
}

// Compare only matching live, installed terms. A concurrent handover can
// put a new term in the store between the state request and the listing.
export function checkTerms({ gaps, held }, records) {
  const checked = [];
  for (const item of held) {
    const { node, epoch, shard, namespaceId, nodeEpoch, instance } = item;
    const key = termName(item, Number(epoch));
    const term = records[key];
    if (!term || records[key + '.end']) return;
    assert.deepEqual([term.nodeId, term.nodeEpoch, term.instance], [node, nodeEpoch, instance]);
    assert.ok(Array.isArray(term.partners));
    const rows = gaps.filter(g => g.node === node && g.namespaceId === namespaceId &&
      g.shard === shard && g.openTerm === epoch);
    if (term.partners.length === 0) {
      assert.equal(rows.length, 1, 'partnerless OPEN missing from shortfalls');
    }
    for (const gap of rows) {
      assert.equal(gap.recordedPartners, term.partners.length, 'shortfall disagrees with OPEN');
    }
    checked.push({ node, shard, namespaceId, epoch, partners: term.partners });
  }
  return checked;
}

export function totalHeld(counts) {
  return Object.values(counts).reduce((total, count) => total + count, 0);
}

export function allowed(state, target) {
  return state.gaps.length === 0 && (target === undefined || totalHeld(state.counts) === target);
}

export async function waitForPartners(cluster, label, emit, probe = fixtureStore, target) {
  const started = performance.now();
  const deadline = started + 180000;
  const { nodes } = cluster;
  let polls = 0;
  for (;;) {
    const views = await readViews(cluster);
    const elapsedMs = Math.ceil(performance.now() - started);
    emit('partner-sample', { label, elapsedMs, views });
    const state = checkViews(views, nodes);
    ++polls;
    if (state.gaps.length) emit('partner-wait', { label, elapsedMs, gaps: state.gaps, counts: state.counts });
    const { records } = await probe(cluster, 'chains', 'do/');
    const installed = {};
    for (const row of state.held) {
      const key = termName(row, Number(row.epoch));
      for (const k of [key, key + '.end']) if (records[k]) installed[k] = records[k];
    }
    emit('partner-terms', { label, elapsedMs, installed });
    const checked = checkTerms(state, installed);
    if (checked && allowed(state, target)) {
      emit('partners-ready', { label, elapsedMs, polls, counts: state.counts,
        checkedMs: Math.ceil(performance.now() - started), partners: checked.map(t => t.partners.length) });
      return state.counts;
    }
    assert.ok(performance.now() < deadline, label + ' incomplete partner coverage');
    await delay(400);
  }
}

// Give every survivor a new, uninterrupted observation period for this
// stop. Generations and all three membership views must agree throughout.
export class Continuity {
  observe(now, generation) {
    const reason = !generation ? 'unavailable' :
      this.generation && generation !== this.generation ? 'new generation' :
      this.last !== undefined && now - this.last > 3000 ? 'missed sample' : undefined;
    if (!this.generation || reason) this.start = now;
    this.generation = generation;
    this.last = now;
    return { reason, onlineMs: now - this.start };
  }
}

export async function stablePeers(cluster, step, stopping, emit, target) {
  const nodes = cluster.nodes;
  const survivors = nodes.filter(n => n !== stopping);
  assert.equal(survivors.length, 2);
  const clock = new Continuity();
  const start = performance.now();
  let resets = 0;
  for (;;) {
    const results = await Promise.allSettled(nodes.map(node => cluster.state(node, { timeout: 3000 })));
    const views = Object.fromEntries(results.map((r, i) => [nodes[i],
      r.status === 'fulfilled' ? sample(r.value) : { error: String(r.reason).slice(0, 200) }]));
    const live = currentMembership(views, nodes);
    const generation = live && survivors.map(n => views[n].epoch + '/' + views[n].instance).join(',');
    const now = performance.now();
    const { reason, onlineMs } = clock.observe(now, generation);
    const elapsedMs = Math.ceil(now - start);
    emit('uptime-sample', { step, stopping, elapsedMs, views });
    if (reason) {
      emit('uptime-reset', { step, elapsedMs, reason });
      resets++;
    }
    const state = live && checkViews(views, nodes);
    if (state && onlineMs >= 60000 && allowed(state, target)) {
      const baseline = cluster.rates.recent(Date.now()-30000);
      emit('store-quiet', { phase:step, held:nodes.map(n=>state.counts[n]), baseline, peak:cluster.rates.peak });
      emit('uptime-ready', { step, stopping, survivors, elapsedMs, onlineMs: Math.floor(onlineMs), resets });
      emit('partners-ready', { label:step+'-before', elapsedMs, counts:state.counts, target });
      return state.counts;
    }
    assert.ok(elapsedMs < 240000, step + ' peers never continuously online');
    await delay(1000);
  }
}
