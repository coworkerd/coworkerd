import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { eventually } from '../cluster.mjs';
import { firstSmokeOptions } from './first-smoke.mjs';
import { restartCold, runProbe } from './combined-root.mjs';
import { oxKeys } from './ox.mjs';
import { createHash } from 'node:crypto';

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
  assert.equal(parsed.first, file.first);
  assert.equal(parsed.last, file.last);
  assert.ok(BigInt(file.time) > 0n);
  assert.ok(BigInt(file.checksum) >> 63n === 1n);
  assert.match(file.imageSha256, /^[a-f0-9]{64}$/);
  assert.equal(first.conditional, true);
  const bookmark = ['cwk2_' + namespaceId, file.last, file.checksum, file.imageSha256].join('.');
  return { point: { revision: file.last, writtenAtUnixMs: file.time, bookmark },
    first: first.end, term: parsed.term, kind: parsed.kind };
}

async function run(cluster, barriers, parser) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('smoke');
  const path = tenant.path + '/databases/source';
  const info = path + '/time-travel/info';
  const { change, database } = await cluster.api(path, { method: 'POST' });
  assert.equal(database.status, 'active');
  const source = database.namespaceId;
  assert.match(source, /^[0-9a-f]{64}$/);
  await cluster.waitForChange(tenant.path, change);
  const sql = async query => {
    const result = await cluster.api(path + '/query', { method: 'POST', body: { sql: query }, timeout: 35000 });
    assert.equal(result.success, true);
    return result.results;
  };
  const select = 'SELECT id, value FROM ledger ORDER BY id';
  const rows = [{ id: 1, value: 71 }];
  await sql('CREATE TABLE ledger AS SELECT 1 AS id, 71 AS value');
  assert.deepEqual(await sql(select), rows);
  console.log('Confirmed the original source row');
  let stopped;
  const trace = async () => JSON.parse(await cluster.compose(['exec', '-T', 'smoke-relay', 'node',
    '/combined-preview-relay.mjs', 'read']));
  const cold = await restartCold(cluster, barriers, [tenant.name], node, async () => {
    stopped = (await trace()).order;
  });
  console.log('Source cold after restart', { stopped, epoch: cold.membership.epoch });
  const observed = await eventually('source publication', async () => {
    const { events } = await trace();
    const names = await oxKeys(parser, events.map(e => e.key), { signal: barriers.signal });
    const records = events.map((e, i) => ({ ...e, parsed: names[i].parsed }));
    return boundary(records, source);
  }, { timeout: 90000, interval: 1500 });
  const { point, first, term, kind } = observed;
  const evidence = { first, term, kind, revision: point.revision, writtenAtUnixMs: point.writtenAtUnixMs };
  console.log('Independently decoded source publication', evidence);
  barriers.observe(barriers.step(node, 'source-file', source, 1), evidence);
  const expected = { database: 'source', point };
  const get = (suffix, status = 200) => cluster.api(info + suffix, { status, timeout: 35000 });
  const prior = await get('?timestamp=' + String(BigInt(point.writtenAtUnixMs) - 1n), 404);
  assert.equal(prior.code, 'RESTORE_POINT_NOT_FOUND');
  assert.deepEqual(await get(''), expected);
  assert.deepEqual(await get('?bookmark=' + encodeURIComponent(point.bookmark)), expected);
  assert.deepEqual(await get('?timestamp=' + point.writtenAtUnixMs), expected);
  assert.deepEqual(await sql(select), rows);
  const state = await cluster.state(node);
  assert.equal(state.server.startedAtUnixMs, cold.server.startedAtUnixMs);
  assert.equal(state.membership.epoch, cold.membership.epoch);
  console.log('Earlier time missed, latest, exact bookmark and inclusive time matched the image and SQL');
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const options = { ...firstSmokeOptions,
    composeOverlay: fileURLToPath(new URL('./combined-preview.yml', import.meta.url)) };
  await runProbe('combined-preview', options, run);
}
