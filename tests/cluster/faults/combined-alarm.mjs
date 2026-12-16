import assert from 'node:assert/strict';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { withBarriers } from './barriers.mjs';
import { deployBook, restartCold } from './combined-root.mjs';
import { firstSmokeOptions } from './first-smoke.mjs';
import { oxKeys } from './ox.mjs';

export function publication(events, { namespaceId, id, node, epoch, due }) {
  const writes = events.filter(e => e.client === 'node' && e.status === 200 && e.method === 'PUT' &&
    e.parsed?.namespaceId === namespaceId);
  const hint = writes.find(({ parsed: h }) => h.kind === 'hint' && h.objectId === id &&
    h.dueUnixMs === String(due) && BigInt(h.commit) > 0n);
  assert.ok(hint, 'missing durable alarm hint');
  const { shard, term, generation, commit } = hint.parsed;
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

export function matchingFire(lines, { id, due, namespaceId }) {
  const prefix = '[do-log] ';
  return lines.split('\n').some(line => {
    if (!line.includes(prefix) || !line.includes('"alarm-fired"')) return false;
    const event = JSON.parse(line.slice(line.indexOf(prefix) + prefix.length));
    return event.event === 'alarm-fired' && event.namespaceId === namespaceId &&
      event.objectId === id.slice(0, 12) && event.atUnixMs === due && event.facet === 0;
  });
}

async function run(cluster, barriers, parser) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('smoke');
  const book = await deployBook(cluster, tenant, barriers);
  const { membership: { epoch } } = await cluster.state(node);
  const row = await book.write(Date.now() + 30000);
  const expected = { ...row, namespaceId: book.namespaceId, node, epoch };
  const logs = () => cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
  const cold = await restartCold(cluster, barriers, [tenant.name]);
  assert.ok(Date.now() < row.due, 'alarm was already due on restart');
  assert.ok(!matchingFire(await logs(), expected), 'alarm fired before the cold interval');
  const trace = JSON.parse(await cluster.compose(['exec', '-T', 'smoke-relay', 'node',
    '/first-smoke-relay.mjs', 'read']));
  assert.ok(!trace.overflow, 'incomplete publication trace');
  const names = await oxKeys(parser, trace.events.map(e => e.key), { signal: barriers.signal });
  const events = trace.events.map((e, i) => ({ ...e, parsed: names[i].parsed }));
  let failure;
  try {
    const proof = publication(events, expected);
    barriers.observe(barriers.step(node, 'hint', row.id, 1), proof);
    console.log('Alarm publication', proof);
  } catch (error) {
    // A missing publication must fail even if the alarm happens to fire
    // from another source. Keep observing through the no-traffic window.
    failure = error;
    const writes = events.filter(e => ['PUT', 'DELETE'].includes(e.method) &&
      (e.parsed?.namespaceId === book.namespaceId || e.key.includes(book.namespaceId)));
    console.error(error.message, { due: row.due, epoch, shard: book.shard, writes: writes.map(e => ({
      client: e.client, method: e.method, start: e.start, end: e.end, status: e.status,
      kind: e.parsed?.kind, shard: e.parsed?.shard, term: e.parsed?.term, sameObject: e.parsed?.objectId === row.id,
      commit: e.parsed?.commit, due: e.parsed?.dueUnixMs, first: e.parsed?.first, last: e.parsed?.last,
    })) });
  }

  // No tenant traffic, API lookup or routed probe until the firing itself
  // has been observed. A read that wakes the object would mask the defect.
  const deadline = row.due + 90000;
  while (!matchingFire(await logs(), expected)) {
    if (Date.now() >= deadline) {
      const state = await cluster.state(node);
      console.error('Cold alarm deadline', { epoch: state.membership.epoch,
        resident: state.deployment.residentTenants.includes(tenant.name) });
      assert.fail('cold alarm never fired before traffic');
    }
    await delay(1000, undefined, { signal: barriers.signal });
  }
  const active = await cluster.state(node);
  assert.equal(active.server.startedAtUnixMs, cold.server.startedAtUnixMs);
  assert.equal(active.membership.epoch, cold.membership.epoch);
  assert.ok(active.deployment.residentTenants.includes(tenant.name));
  console.log('Autonomous alarm on the cold node', { epoch: active.membership.epoch });
  await book.read({ ...row, due: null, fired: row.value });
  if (failure) throw failure;
}

// The native key reader is built by check, separately from the daemons.
// Run this named probe with its path beside the test binaries.
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { runSuite } = await import('../run.mjs');
  const directory = process.argv[2];
  const parser = join(process.env.COWORKERD_CLUSTER_BIN_DIR ?? 'build', 'coworkerd-data-ox-keys');
  const name = 'combined-alarm';
  const probe = cluster => withBarriers(name, b => run(cluster, b, parser), { signal: cluster.signal });
  process.exitCode = await runSuite([[name, probe]], directory, new AbortController().signal, firstSmokeOptions);
}
