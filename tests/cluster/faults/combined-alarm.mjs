import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { eventually, json, request } from '../cluster.mjs';
import { deployBook, restartCold, runProbe } from './combined-root.mjs';
import { firstSmokeOptions } from './first-smoke.mjs';
import { oxKeys } from './ox.mjs';

export function publication(events, { namespaceId, id, node, epoch, due, shard }) {
  const writes = events.filter(e => e.client === 'node' && e.status === 200 && e.method === 'PUT' &&
    e.parsed?.namespaceId === namespaceId);
  const hint = writes.find(({ parsed: h }) => h.kind === 'hint' && h.objectId === id &&
    h.dueUnixMs === String(due) && BigInt(h.commit) > 0n);
  assert.ok(hint, 'missing durable alarm hint');
  assert.equal(hint.parsed.shard, shard, 'alarm on wrong shard');
  const { term, generation, commit } = hint.parsed;
  const same = p => p.shard === shard && p.term === term;
  const locator = writes.find(({ parsed: p }) => p.kind === 'locator' && same(p) &&
    p.nodeId === node && p.memberEpoch === String(epoch));
  const start = writes.find(({ parsed: p }) => p.kind === 'start' && same(p));
  assert.ok(locator && start && locator.end < start.start && start.end < hint.start,
    'missing owner locator before the start');
  const logs = writes.filter(({ parsed: p }) => ['small-log', 'merged-log', 'snapshot'].includes(p.kind) &&
    p.objectId === id && p.number === 0 && p.generation === generation && p.term === term &&
    BigInt(p.first) <= BigInt(commit) && BigInt(commit) <= BigInt(p.last));
  assert.ok(logs.length && logs.every(e => hint.end < e.start), 'file published without prior hint');
  assert.ok(!events.some(e => e.key === hint.key && e.method === 'DELETE' && e.start > hint.end &&
    e.start <= logs[0].end), 'hint dropped before publication');
  return { shard, term, commit, locator: locator.end, start: start.end, hint: hint.end, file: logs[0].end };
}

// Shutdown can precede the first upload. The returning owner must
// publish under the old term before the covering file, then open a
// new term for this shard without help from a routed read.
export function recovery(events, expected, stopped, epoch) {
  const proof = publication(events, expected);
  assert.ok(Number.isSafeInteger(stopped) && proof.start <= stopped, 'missing original open at shutdown');
  assert.ok(BigInt(epoch) > BigInt(expected.epoch), 'old member epoch');
  const next = events.filter(e => e.client === 'node' && e.method === 'PUT' && e.status === 200 &&
    e.start > stopped && e.parsed?.namespaceId === expected.namespaceId && e.parsed.shard === proof.shard &&
    ['locator', 'start'].includes(e.parsed.kind) && BigInt(e.parsed.term) > BigInt(proof.term));
  const locator = next.find(({ parsed: p }) => p.kind === 'locator' && p.nodeId === expected.node &&
    p.memberEpoch === String(epoch));
  const start = next.find(({ parsed: p }) => p.kind === 'start' && p.term === locator?.parsed.term);
  assert.ok(locator && start && locator.end < start.start, 'missing returning owner open');
  return { ...proof, stopped, uploadedBeforeStop: proof.hint <= stopped, epoch,
    nextTerm: start.parsed.term, nextLocator: locator.end, nextStart: start.end };
}

export function matchingFire(lines, { id, due, namespaceId }) {
  const prefix = '[do-log] ';
  return lines.split('\n').some(line => {
    if (!line.includes(prefix) || !line.includes('"alarm-fired"')) return false;
    const event = JSON.parse(line.slice(line.indexOf(prefix) + prefix.length));
    return event.event === 'alarm-fired' && event.namespaceId === namespaceId &&
      event.objectId === id.slice(0, 12) && event.atUnixMs === due && event.facet === 0;
  });
}

function durableSlot(state) {
  const entries = state.processes.entries.filter(e => e.processClass === 'durable');
  assert.equal(entries.length, 1);
  assert.equal(entries[0].state, 'ready');
  return entries[0];
}

export function checkRotation(state, current, report) {
  const before = durableSlot(state);
  const after = durableSlot(current);
  assert.equal(report.drainOutcome, 'drained');
  assert.equal(report.sigkill, false);
  assert.equal(report.oldGeneration, before.generation);
  assert.equal(report.newGeneration, after.generation);
  assert.equal(report.oldPid, before.pid);
  assert.equal(report.newPid, after.pid);
  assert.equal(after.generation, before.generation + 1);
  assert.notEqual(after.pid, before.pid);
  assert.equal(current.server.startedAtUnixMs, state.server.startedAtUnixMs);
  assert.equal(current.membership.epoch, state.membership.epoch);
  return { from: before.generation, to: after.generation };
}

// Process rotation releases the writer. On this path it takes one
// request in the new generation to drain the old stream. This is setup,
// before the node restart that begins the no-traffic observation.
async function drain(cluster, book, row) {
  const state = await cluster.state(book.node);
  const before = durableSlot(state);
  const call = async (path, method) => json(await request(cluster.urls[book.node], '/__coworkerd/' + path,
    { method, token: cluster.management }), 200, 'durable process rotation');
  const { requests: [change] } = await call('rotate?process=' + before.processId, 'POST');
  const report = await eventually('process drained', async () => {
    const result = await call('rotation?requests=' + change.requestId, 'GET');
    assert.equal(result.requests[0].status, 'completed');
    return result.records[0];
  }, { timeout: 45000 });
  const rotation = checkRotation(state, await cluster.state(book.node), report);
  await book.read(row, 'read-before-restart');
  console.log('Confirmed before node restart', rotation);
}

async function traceOf(cluster) {
  const trace = JSON.parse(await cluster.compose(['exec', '-T', 'smoke-relay', 'node',
    '/first-smoke-relay.mjs', 'read']));
  assert.ok(!trace.overflow, 'incomplete publication trace');
  return trace;
}

async function records(cluster, barriers, parser) {
  const trace = await traceOf(cluster);
  console.log('Alarm relay sample', { total: trace.total, mutations: trace.events.length });
  const names = await oxKeys(parser, trace.events.map(e => e.key), { signal: barriers.signal });
  return trace.events.map((e, i) => ({ ...e, parsed: names[i].parsed }));
}

async function run(cluster, barriers, parser, mode) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('smoke');
  const book = await deployBook(cluster, tenant, barriers);
  const { membership: { epoch } } = await cluster.state(node);
  const row = await book.write(Date.now() + (mode ? 60000 : 30000));
  const expected = { ...row, namespaceId: book.namespaceId, node, epoch, shard: book.shard };
  const logs = () => cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
  if (mode) {
    await drain(cluster, book, row);
    const before = publication(await records(cluster, barriers, parser), expected);
    assert.ok(Date.now() < row.due, 'alarm was due during setup');
    console.log('Publication before node restart', before);
    if (mode === '--publish-only') return;
  }
  let stopped;
  const cold = await restartCold(cluster, barriers, [tenant.name], node, async () => {
    stopped = (await traceOf(cluster)).order;
  });
  console.log('Cold interval before alarm', { stopped, epoch: cold.membership.epoch, due: row.due });
  assert.ok(Date.now() < row.due, 'alarm was already due on restart');
  assert.ok(!matchingFire(await logs(), expected), 'alarm fired before the cold interval');
  // No tenant traffic, API lookup or routed probe until the firing itself
  // has been observed. A read that wakes the object would mask the defect.
  const deadline = row.due + 90000;
  let fired;
  while (true) {
    fired = matchingFire(await logs(), expected);
    if (fired) break;
    if (Date.now() >= deadline) {
      const state = await cluster.state(node);
      console.error('Cold alarm deadline', { epoch: state.membership.epoch,
        resident: state.deployment.residentTenants.includes(tenant.name) });
      break;
    }
    await delay(1000, undefined, { signal: barriers.signal });
  }
  let events = [], failure;
  try {
    events = await records(cluster, barriers, parser);
    const proof = recovery(events, expected, stopped, cold.membership.epoch);
    barriers.observe(barriers.step(node, 'hint', row.id, 1), proof);
    console.log('Alarm publication', proof);
  } catch (error) {
    // Preserve the first-read result even when storage evidence is incomplete.
    failure = error;
    const writes = events.filter(e => ['PUT', 'DELETE'].includes(e.method) &&
      (e.parsed?.namespaceId === book.namespaceId || e.key.includes(book.namespaceId)));
    console.error(error.message, { due: row.due, epoch, shard: book.shard, writes: writes.map(e => ({
      client: e.client, method: e.method, start: e.start, end: e.end, status: e.status,
      kind: e.parsed?.kind, shard: e.parsed?.shard, term: e.parsed?.term, sameObject: e.parsed?.objectId === row.id,
      commit: e.parsed?.commit, due: e.parsed?.dueUnixMs, first: e.parsed?.first, last: e.parsed?.last,
    })) });
  }

  assert.ok(fired, 'cold alarm never fired before traffic');
  const active = await cluster.state(node);
  assert.equal(active.server.startedAtUnixMs, cold.server.startedAtUnixMs);
  assert.equal(active.membership.epoch, cold.membership.epoch);
  assert.ok(active.deployment.residentTenants.includes(tenant.name));
  console.log('Autonomous alarm on the cold node', { epoch: active.membership.epoch, due: row.due });
  await book.read({ ...row, due: null, fired: row.value });
  console.log('First routed read recovered the value and alarm effect with no alarm pending');
  if (failure) throw failure;
}

// The native key reader is built by check, separately from the daemons.
// Run this named probe with its path beside the test binaries.
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const mode = process.argv[3];
  const names = new Map([[undefined, 'combined-alarm'], ['--publish-only', 'combined-publication'],
    ['--published', 'combined-published-alarm']]);
  assert.ok(names.has(mode) && process.argv.length <= 4, 'expected --publish-only, --published or no option');
  const options = { ...firstSmokeOptions, composeOverlay: fileURLToPath(new URL('./combined-alarm.yml', import.meta.url)) };
  await runProbe(names.get(mode), options, (cluster, barriers, parser) => run(cluster, barriers, parser, mode));
}
