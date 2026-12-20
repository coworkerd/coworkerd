import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { eventually } from '../cluster.mjs';
import { firstSmokeOptions } from './first-smoke.mjs';
import { withBarriers } from './barriers.mjs';
import { fixtureProcesses } from './register.mjs';
import { oxKeys } from './ox.mjs';

export function root(namespaceId) {
  return createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('namedatabase').digest('hex');
}

// Independently decode the first file of this single-write fixture.
// Derive the expected bookmark before consulting the public preview.
export function boundary(records, namespaceId) {
  const first = records.find(e => e.client === 'node' && e.status === 200 && e.method === 'PUT' &&
    ['small-log', 'merged-log', 'snapshot'].includes(e.parsed?.kind) && e.parsed.first === '1' &&
    e.parsed.namespaceId === namespaceId && e.parsed.objectId === root(namespaceId) && e.parsed.number === 0);
  assert.ok(first?.file, 'no published initial database image');
  const { file, parsed } = first;
  assert.ok(BigInt(parsed.term) > 0n && BigInt(parsed.term) <= 0xffffffffn);
  assert.equal(parsed.first, file.first);
  assert.equal(parsed.last, file.last);
  assert.ok(BigInt(file.time) > 0n);
  assert.ok(BigInt(file.checksum) >> 63n === 1n);
  assert.match(file.imageSha256, /^[a-f0-9]{64}$/);
  assert.equal(first.conditional, true);
  const bookmark = ['cwk2_' + namespaceId, file.last, file.checksum, file.imageSha256].join('.');
  return { point: { revision: file.last, writtenAtUnixMs: file.time, bookmark },
    first: first.end, term: parsed.term, kind: parsed.kind, start: first.start };
}

export function publication(events, namespaceId, node, epoch) {
  const file = boundary(events, namespaceId);
  const shard = Number(BigInt('0x' + root(namespaceId).slice(0, 16)) % 1024n);
  const registration = events.find(e => e.client === 'api' && e.method === 'PUT' && e.status === 200 &&
    e.conditional && e.key === 'namespaces/' + namespaceId);
  const writes = events.filter(e => e.method === 'PUT' && e.status === 200 && e.client === 'node' &&
    e.parsed?.namespaceId === namespaceId && e.parsed.shard === shard && e.parsed.term === file.term);
  const locator = writes.find(({ parsed: p }) => p.kind === 'locator' && p.nodeId === node &&
    p.memberEpoch === epoch);
  const term = writes.find(({ parsed: p }) => p.kind === 'term');
  assert.ok(registration && locator && term?.conditional && registration.end < term.start &&
    term.end < locator.start && locator.end < file.start, 'P1: expected registration, term, locator, then file');
  return { ...file, shard, registration: registration.end, locator: locator.end, open: term.end };
}

export function requireCold(state, tenants) {
  const residents = state.deployment.residentTenants;
  assert.ok(Array.isArray(residents) && residents.includes('default'), 'missing resident catalog');
  for (const tenant of tenants) assert.ok(!residents.includes(tenant), 'already resident ' + tenant);
}

export function checkIsolation(sources, points, results) {
  assert.equal(sources.length, 2);
  assert.notEqual(sources[0].id, sources[1].id);
  assert.notEqual(sources[0].value, sources[1].value);
  assert.notEqual(points[0].bookmark.split('.').at(-1), points[1].bookmark.split('.').at(-1),
    'two distinct rows must not yield the same ordered image');
  assert.deepEqual(results, sources.map(({ value }, i) => ({
    rows: [{ id: 1, value }], preview: { database: 'source', point: points[i] },
  })));
}

async function run(cluster, barriers, parser) {
  const [node] = cluster.nodes;
  const sources = [];
  const select = 'SELECT id, value FROM ledger ORDER BY id';
  // Use each tenant's own credential and the same database and table names
  // and the same row ID. A later write in the other tenant must leave this row intact.
  for (const name of ['alpha', 'beta']) {
    const tenant = await cluster.tenant(name);
    const path = tenant.path + '/databases/source';
    const api = (suffix, options = {}) => cluster.api(path + suffix, { ...options, token: tenant.token, timeout: 35000 });
    const { change, database } = await api('', { method: 'POST' });
    assert.equal(database.status, 'active');
    const id = database.namespaceId;
    assert.match(id, /^[0-9a-f]{64}$/);
    await cluster.waitForChange(tenant.path, change);
    const query = async (sql, params) => {
      const reply = await api('/query', { method: 'POST', body: { sql, params } });
      assert.equal(reply.success, true);
      return reply.results;
    };
    const value = randomUUID();
    await query('CREATE TABLE ledger AS SELECT 1 AS id, ? AS value', [value]);
    assert.deepEqual(await query(select), [{ id: 1, value }]);
    sources.push({ name, id, value, query, api });
    console.log('Confirmed tenant row', name);
  }
  const trace = async () => JSON.parse(await cluster.compose(['exec', '-T', 'smoke-relay', 'node',
    '/combined-preview-relay.mjs', 'read']));
  const before = await cluster.state(node);
  await cluster.compose(['stop', '-t', '45', node], { timeout: 90000 });
  const stopped = (await trace()).order;
  await cluster.compose(['start', node], { timeout: 90000 });
  await cluster.refreshUrl(node);
  const cold = await eventually('fresh node with connected watch', async () => {
    const state = await cluster.state(node);
    assert.ok(state.server.startedAtUnixMs > before.server.startedAtUnixMs);
    assert.equal(state.deployment.watchConnected, true);
    return state;
  });
  assert.ok(BigInt(cold.membership.epoch) > BigInt(before.membership.epoch));
  requireCold(cold, sources.map(s => s.name));
  console.log('Both tenants cold before first request', { stopped, epoch: cold.membership.epoch });
  const records = await eventually('both first files', async () => {
    const { events } = await trace();
    const names = await oxKeys(parser, events.map(e => e.key), { signal: barriers.signal });
    const parsed = events.map((e, i) => ({ ...e, parsed: names[i].parsed }));
    for (const { id, name } of sources) {
      assert.ok(parsed.some(e => e.status === 200 && e.parsed?.namespaceId === id && e.file?.first === '1'),
        'missing first file for ' + name);
    }
    return parsed;
  }, { timeout: 90000, interval: 1500 });
  const files = sources.map(({ id }) => publication(records, id, node, before.membership.epoch));
  const results = [];
  for (const [i, { name, id, query, api }] of sources.entries()) {
    const { point, ...evidence } = files[i];
    console.log('Source publication', { name, ...evidence, revision: point.revision });
    barriers.observe(barriers.step(node, 'source-file', id, 1), evidence);
    const rows = await query(select);
    const preview = await api('/time-travel/info');
    results.push({ rows, preview });
  }
  checkIsolation(sources, files.map(f => f.point), results);
  const after = await cluster.state(node);
  assert.equal(after.server.startedAtUnixMs, cold.server.startedAtUnixMs);
  assert.equal(after.membership.epoch, cold.membership.epoch);
  console.log('Both first SQL reads and public bookmarks matched the distinct source images');
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { runSuite } = await import('../run.mjs');
  const directory = process.argv[2];
  assert.ok(directory, 'expected a kernel directory');
  const parser = join(process.env.COWORKERD_CLUSTER_BIN_DIR ?? 'build', 'coworkerd-data-ox-keys');
  const name = 'combined-preview';
  const probe = cluster => withBarriers(name, barriers => run(cluster, barriers, parser),
    { signal: cluster.signal, processes: fixtureProcesses(cluster) });
  const options = { ...firstSmokeOptions,
    composeOverlay: fileURLToPath(new URL('./combined-preview.yml', import.meta.url)) };
  process.exitCode = await runSuite([[name, probe]], directory, new AbortController().signal, options);
}
