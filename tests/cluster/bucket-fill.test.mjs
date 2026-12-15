import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parseDisk, parseMemory, planChunk, renderReport, reportWriter, runSeries, seriesSettings, slowSteps,
  unitsThatFit } from './bucket-fill.mjs';
import { bodyOf, databaseKeys, databasePrefix, objectsPrefix, parseListing, picker, Refused, storeClient, summary,
  tenantKeys, tenantPrefix } from './storage/bucket-fill-client.mjs';

const sha = text => createHash('sha256').update(text).digest('hex');
const gib = 1024 ** 3;

// A store kept in memory that answers like the S3 subset the client uses. `hook(request, pass)` can answer
// instead of it or change its answer.
function memoryStore({ pageSize = 1000, hook = (request, pass) => pass() } = {}) {
  const objects = new Map();
  const reply = (status, text = '') => ({ status, body: Buffer.from(text) });
  const escape = text => text.replace(/&/g, '&amp;').replace(/</g, '&lt;');
  const handle = (method, key, { query = {}, payload } = {}) => {
    if (!key && method === 'PUT') return reply(200);
    if (!key) {
      const names = [...objects.keys()].filter(name => name.startsWith(query.prefix)).sort();
      const rest = names.filter(name => name > (query['continuation-token'] ?? ''));
      const page = rest.slice(0, Math.min(Number(query['max-keys']), pageSize));
      const truncated = page.length < rest.length;
      return reply(200, `<ListBucketResult><IsTruncated>${truncated}</IsTruncated>` +
        page.map(name => `<Contents><Key>${escape(name)}</Key></Contents>`).join('') +
        (truncated ? `<NextContinuationToken>${escape(page.at(-1))}</NextContinuationToken>` : '') +
        '</ListBucketResult>');
    }
    if (method === 'PUT') return objects.set(key, Buffer.from(payload)) && reply(200);
    if (method === 'DELETE') return objects.delete(key) && reply(204) || reply(204);
    return objects.has(key) ? { status: 200, body: objects.get(key) } : reply(404, '<Code>NoSuchKey</Code>');
  };
  const requests = [];
  const send = async (method, key, options = {}) => {
    requests.push({ method, key, query: options.query ?? {} });
    return hook({ method, key, query: options.query ?? {} }, async () => handle(method, key, options));
  };
  return { objects, send, reply, requests };
}

const sleeps = [];
const changes = store => store.requests.filter(request => request.method !== 'GET');
const clientOf = (store, options) => storeClient(store.send, { sleep: async ms => { sleeps.push(ms); }, ...options });
const snapshot = store => [...store.objects].map(([key, body]) => key + ':' + body.toString('hex')).sort();

test('a database has the six files of the format in either layout, with complete names', () => {
  const prefix = `do/${sha('bucket-fill namespace')}/objects/${sha('object/7')}/00000000/`;
  const gt = '00000001-0000000000000001';
  const names = (snapshot, merged, small, cut) => [
    `${prefix}${snapshot}0000000000000064-${gt}.ltx`,
    `${prefix}${merged}0000000000000065-00000000000000a4-${gt}.ltx`,
    ...['a5', 'a6', 'a7'].map(commit => `${prefix}${small}00000000000000${commit}-00000000000000${commit}-${gt}.ltx`),
    `${prefix}${cut}0000000000000001-${gt}-00000000-0000000000000000`,
  ];
  assert.equal(databasePrefix(7), prefix);
  assert.deepEqual(databaseKeys(7, 'subdirs'), names('snapshot/', 'log/1/', 'log/0/', 'cut/'));
  assert.throws(() => databaseKeys(7, 'flat'), /unknown layout/);
});

test('the proposed layout writes the six literal names of its review for index 7, database 0, generation 1, term 1',
  () => {
    // Written out in full, not built: the namespace and the object are the SHA-256 of "bucket-fill namespace" and
    // "object/7" (section 4 of docs/bucket-format.md).
    const directory = 'do/949958e7f6fb0d19c93335377d8a71f474a972b6826623e15d640c6db1437e93/objects/' +
      'df6b43cdcd91eb12bc84851881ba9b1c9e4f537b75c7fee968e17c75b9796c7b/00000000/';
    assert.deepEqual(databaseKeys(7, 'prefixed'), [
      'snapshot-0000000000000064-00000001-0000000000000001.ltx',
      'log1-0000000000000065-00000000000000a4-00000001-0000000000000001.ltx',
      'log0-00000000000000a5-00000000000000a5-00000001-0000000000000001.ltx',
      'log0-00000000000000a6-00000000000000a6-00000001-0000000000000001.ltx',
      'log0-00000000000000a7-00000000000000a7-00000001-0000000000000001.ltx',
      'cut-0000000000000001-00000001-0000000000000001-00000000-0000000000000000',
    ].map(name => directory + name));
  });

test('a tenant has a flat entry and two objects of its own; exactly every tenth flat entry has a deletion mark', () => {
  for (let index = 0; index < 1000; index++) {
    const id = 't' + sha(`tenant/${index}`).slice(0, 16);
    assert.equal(tenantPrefix(index), `tenants/${id}/`);
    assert.deepEqual(tenantKeys(index), [`tenant-ids/${id}`, `tenants/${id}/manifest/00000000000000000001`,
      `tenants/${id}/current`, ...index % 10 === 9 ? [`tenant-ids/${id}.deleted`] : []]);
  }
});

test('a listing page yields its keys, truncation and the token, with named and numeric references decoded', () => {
  const page = parseListing('<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>a/b&amp;c</Key>' +
    '</Contents><Contents><Key>a/&#x63;ur&#114;ent&#X2F;</Key></Contents><CommonPrefixes><Prefix>a/e/</Prefix>' +
    '</CommonPrefixes><NextContinuationToken>x&lt;y&#47;&#x7a;</NextContinuationToken></ListBucketResult>');
  assert.deepEqual(page, { keys: ['a/b&c', 'a/current/'], truncated: true, token: 'x<y/z' });
  assert.deepEqual(parseListing('<IsTruncated>false</IsTruncated>'), { keys: [], truncated: false, token: undefined });
});

test('the timed samples are summarised by median and maximum; picks repeat per size and stay in range', () => {
  assert.deepEqual(summary([5, 1, 3]), { n: 3, median: 3, max: 5 });
  assert.deepEqual(summary([4, 1, 3, 2]), { n: 4, median: 2.5, max: 4 });
  assert.deepEqual(summary([2, 10, 11]), { n: 3, median: 10, max: 11 });
  assert.deepEqual(summary([]), { n: 0 });
  const draw = seed => { const next = picker(seed, 50); return Array.from({ length: 200 }, next); };
  assert.deepEqual(draw(50), draw(50));
  assert.ok(draw(50).every(value => Number.isInteger(value) && value >= 0 && value < 50));
  assert.ok(new Set(draw(50)).size > 25);
});

test('a step stops the series only when its median exceeds ten times the first size', () => {
  const at = (median, max = median * 2) => ({ n: 20, median, max });
  const first = { list: at(2), delete: at(10) };
  assert.deepEqual(slowSteps(first, { list: at(20), delete: at(99) }), []);
  assert.deepEqual(slowSteps(first, { list: at(20.5), delete: at(100) }), ['list']);
  assert.deepEqual(slowSteps(first, { list: at(25), delete: at(101) }), ['list', 'delete']);
  // The maximum grows elevenfold while the median stays: not slow.
  assert.deepEqual(slowSteps(first, { list: at(2, 44), delete: at(10, 220) }), []);
});

test('store memory is read from Docker and Podman statistics', () => {
  assert.equal(parseMemory('1.5GiB / 15.62GiB\n'), 1.5 * 1024 ** 3);
  assert.equal(parseMemory('312.4MB / 10.38GB'), 312_400_000);
  assert.equal(parseMemory('900KiB / 1GiB'), 900 * 1024);
  assert.throws(() => parseMemory('-- / --'), /unrecognised/);
});

test('disk usage comes from df lines; the remaining room keeps a reserve of bytes and inodes', () => {
  const disk = parseDisk('/dev/vda4 83873772 39845632 44028140 48% /data\n' +
    '/dev/vda4 41943040 900000 41043040 3% /data\nxfs\n');
  assert.deepEqual(disk, { type: 'xfs', totalBytes: 83873772 * 1024, usedBytes: 39845632 * 1024,
    freeBytes: 44028140 * 1024, totalInodes: 41943040, usedInodes: 900000, freeInodes: 41043040 });
  assert.throws(() => parseDisk('overlay - - - - /data\n- - - - - /data\next4'), /unrecognised/);
  const baseline = { usedBytes: 0, usedInodes: 0 };
  const free = (bytes, inodes = 1e9) => ({ freeBytes: bytes, freeInodes: inodes, totalInodes: 2e9 });
  // Before the first unit: no limit above the reserve, nothing at or below it.
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(10 * gib) }, baseline, 0), Infinity);
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(gib) }, baseline, 0), 0);
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(10 * gib, 1000) }, baseline, 0), 0);
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(2 * gib) }, baseline, 0), 0);
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(10 * gib, 200_000) }, baseline, 0), 0);
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(2 * gib + 1, 200_001) }, baseline, 0), Infinity);
  // 1,000 units took 1 GiB and 1,000 inodes: 10 GiB free minus the 2 GiB reserve fits 8,000 / 1.25 units.
  assert.equal(unitsThatFit({ usedBytes: gib, usedInodes: 1000, ...free(10 * gib) }, baseline, 1000), 6400);
  // Inodes are the limit when they run out first.
  assert.equal(unitsThatFit({ usedBytes: 1000, usedInodes: 19_000, ...free(100 * gib, 200_475) }, baseline, 1000), 20);
  // A file system without an inode count is limited by bytes only.
  assert.equal(unitsThatFit({ usedBytes: gib, usedInodes: 0, freeBytes: 10 * gib, freeInodes: 0, totalInodes: 0 },
    baseline, 1000), 6400);
});

test('a chunk is small until one has shown the pace, and is cut short by the disk or the time left', () => {
  const lastChunk = { from: 0, to: 1000, seconds: 10 };
  assert.deepEqual(planChunk({ filled: 0, target: 120_000, chunk: 50_000 }), { count: 1000, stop: undefined });
  assert.deepEqual(planChunk({ filled: 1000, target: 120_000, chunk: 50_000, lastChunk }),
    { count: 50_000, stop: undefined });
  assert.deepEqual(planChunk({ filled: 100_000, target: 120_000, chunk: 50_000, room: 1e9, secondsLeft: 1e9,
    lastChunk }), { count: 20_000, stop: undefined });
  assert.deepEqual(planChunk({ filled: 1000, target: 120_000, chunk: 50_000, room: 7000, lastChunk }),
    { count: 7000, stop: 'disk' });
  assert.deepEqual(planChunk({ filled: 0, target: 120_000, chunk: 50_000, room: 0 }), { count: 0, stop: 'disk' });
  // 10 ms per unit and a fifth to spare: 60 s leave room for 5,000 units.
  assert.deepEqual(planChunk({ filled: 1000, target: 120_000, chunk: 50_000, room: 7000, secondsLeft: 60, lastChunk }),
    { count: 5000, stop: 'time' });
  // No time left stops the series also before the first chunk.
  assert.deepEqual(planChunk({ filled: 0, target: 120_000, chunk: 50_000, secondsLeft: -5 }), { count: 0, stop: 'time' });
});

const sampleReport = () => {
  const step = (size, median) => ({ size, objects: 6 * size, written: 6 * size / 2, fillSeconds: 10, retries: 1,
    times: { create: { n: 2, median, max: median }, list: { n: 2, median: 1, max: 2 },
      delete: { n: 2, median: 3, max: 4 }, objectsPage: { n: 1, median: 200, max: 250 } },
    usage: { memoryBytes: 512 * 1024 ** 2, disk: { usedBytes: gib + size * 4096, usedInodes: 1000 + size * 19 } } });
  const report = { store: 'rustfs', series: 'databases', layout: 'subdirs', image: 'rustfs/rustfs:1',
    command: 'node tests/cluster/bucket-fill.mjs', started: 'start', concurrency: 64, samples: 2, pages: 100,
    machine: { cpus: 4, cpuModel: 'cpu', memoryBytes: 16 * gib, platform: 'linux', engine: 'docker' },
    baseline: { disk: { type: 'ext4', totalBytes: 100 * gib, freeBytes: 50 * gib, freeInodes: 1e6,
      usedBytes: gib, usedInodes: 1000 } },
    steps: [step(1000, 5), step(10000, 60)],
    stop: { size: 10000, incomplete: 2, partialObjects: 3, reasons: ['first reason', 'second reason'] } };
  report.steps[1].times.objectsPage = { n: 0 };
  report.steps[1].uncertain = ['database 3 lists 1 of its names again'];
  return report;
};

test('the report has one row per size with rates, medians, sample counts, usage per unit and the stop point', () => {
  const text = renderReport(sampleReport());
  const rows = text.split('\n').filter(line => /^\| [\d,]+ \|/.test(line));
  assert.equal(rows.length, 2);
  assert.equal(rows[1], '| 10,000 | 60,000 | 3,000 | 1 | 60.0 / 60.0 (2) | 1.00 / 2.00 (2) | 3.00 / 4.00 (2) | ' +
    'none (0) | 512.0 MiB | 39.1 MiB (4.0 KiB) | 190,000 (19.0) |');
  assert.match(text, /\nStopped at 10,000 complete databases \(2 more incomplete, with 3 objects written\): first reason; second reason\.\n/);
  assert.match(text, /\nAt 10,000 databases, not counted as store failures: database 3 lists 1 of its names again\.\n/);
  assert.match(text, /ext4, 100\.00 GiB, 50\.00 GiB and 1,000,000 inodes free/);
  assert.match(text, /up to 2 samples each; cells/);
  assert.match(renderReport({ ...sampleReport(), series: 'tenants', steps: [] }), new RegExp('up to 2 samples each, ' +
    'except pages: up to 100 pages of the flat prefix, of which only pages of exactly 1,000 names count; cells'));
});

test('a run claims its output directory, and each save replaces both report files whole', async () => {
  const out = await mkdtemp(join(tmpdir(), 'bucket-fill-'));
  try {
    const report = sampleReport();
    const save = await reportWriter(out, 'a', report);
    await assert.rejects(reportWriter(out, 'b', sampleReport()), /already holds a report/);
    report.finished = 'end';
    await save();
    assert.deepEqual((await readdir(out)).sort(), ['report.json', 'report.md']);
    assert.equal(JSON.parse(await readFile(join(out, 'report.json'), 'utf8')).finished, 'end');
    assert.equal(await readFile(join(out, 'report.md'), 'utf8'), renderReport(report));
  } finally {
    await rm(out, { recursive: true });
  }
});

test('a reader never finds report.json empty or partly written, also before the first save', async () => {
  const out = await mkdtemp(join(tmpdir(), 'bucket-fill-'));
  try {
    // Each write creates its file empty before the text arrives, and a reader opens report.json in between.
    const read = [];
    const write = async (path, text) => {
      await writeFile(path, '');
      read.push(await readFile(join(out, 'report.json'), 'utf8').catch(error => error.code));
      await writeFile(path, text);
    };
    const report = sampleReport();
    const save = await reportWriter(out, 'a', report, { write });
    report.finished = 'end';
    await save();
    assert.deepEqual(read.map(text => text === 'ENOENT' ? text : JSON.parse(text).finished ?? 'running'),
      ['ENOENT', 'running', 'end']);
  } finally {
    await rm(out, { recursive: true });
  }
});

test('the bucket is ready only when its whole listing is empty, also after an empty first page', async () => {
  // Two refusals of the bucket creation, then the bucket exists already.
  let creations = 0;
  const store = memoryStore({ hook: ({ method, key }, pass) => !key && method === 'PUT' && creations++ < 3
    ? store.reply(creations < 3 ? 503 : 409, creations < 3 ? '' : '<Code>BucketAlreadyOwnedByYou</Code>') : pass() });
  sleeps.length = 0;
  assert.deepEqual(await clientOf(store).prepare(), { ready: true });
  assert.deepEqual(sleeps, [1000, 1000]);

  // A truncated empty first page, then a page with a name.
  const hidden = memoryStore({ hook: ({ key, query }, pass) => !key && query.prefix === '' &&
    query['continuation-token'] === undefined ? hidden.reply(200, '<IsTruncated>true</IsTruncated>' +
      '<NextContinuationToken>a</NextContinuationToken>') : pass() });
  hidden.objects.set('do/left', Buffer.alloc(0));
  await assert.rejects(clientOf(hidden).prepare(), /the bucket is not empty \(it holds do\/left\)/);
  hidden.objects.clear();
  assert.deepEqual(await clientOf(hidden).prepare(), { ready: true });

  // Empty pages that repeat their token, and a truncated page without one.
  const cycle = memoryStore({ hook: ({ key, query }, pass) => key ? pass() : cycle.reply(200,
    '<IsTruncated>true</IsTruncated><NextContinuationToken>a</NextContinuationToken>') });
  await assert.rejects(clientOf(cycle).prepare(),
    /cannot be listed: the listing of the bucket repeated a continuation token/);
  const tokenless = memoryStore({ hook: ({ key }, pass) => key ? pass() : tokenless.reply(200,
    '<IsTruncated>true</IsTruncated>') });
  await assert.rejects(clientOf(tokenless).prepare(), /the listing of the bucket stopped without a token/);
});

test('a refused write stops the fill, which counts complete and incomplete units in either order', async () => {
  const refuse = (name, status) => memoryStore({ hook: ({ method, key }, pass) =>
    method === 'PUT' && key === name ? { status, body: Buffer.from('<Code>Refused</Code>') } : pass() });
  const options = { series: 'databases', layout: 'subdirs', from: 0, to: 4 };
  // One request in flight: database 0 is complete, database 1 refused at its first file, not sent again.
  let result = await clientOf(refuse(databaseKeys(1, 'subdirs')[0], 403)).fill({ ...options, concurrency: 1 });
  assert.deepEqual([result.to, result.completed, result.incomplete, result.partialObjects, result.objects,
    result.retries], [2, 1, 1, 0, 6, 0]);
  assert.deepEqual(result.failure, { unit: 1, error: `PUT ${databaseKeys(1, 'subdirs')[0]}: HTTP 403 Refused`,
    attempts: 1 });
  // Two in flight: database 0 is refused at its third file while database 1 completes.
  result = await clientOf(refuse(databaseKeys(0, 'subdirs')[2], 403)).fill({ ...options, concurrency: 2 });
  assert.deepEqual([result.completed, result.incomplete, result.partialObjects, result.objects], [1, 1, 2, 8]);
  // 503 is sent five more times, after 0.25 to 4 seconds, before it stops the fill.
  sleeps.length = 0;
  result = await clientOf(refuse(databaseKeys(0, 'subdirs')[0], 503)).fill({ ...options, concurrency: 1 });
  assert.deepEqual([result.failure.attempts, result.retries, result.completed, sleeps],
    [6, 5, 0, [250, 500, 1000, 2000, 4000]]);
  // One refusal followed by success is a retried write, not a failure.
  let refused = 0;
  const once = memoryStore({ hook: ({ method }, pass) => method === 'PUT' && !refused++ ? { status: 503,
    body: Buffer.alloc(0) } : pass() });
  result = await clientOf(once).fill({ ...options, concurrency: 1 });
  assert.deepEqual([result.failure, result.retries, result.completed, once.objects.size], [undefined, 1, 4, 24]);
});

test('the fill starts no unit, write or retry after the deadline', async () => {
  let now = 0;
  const store = memoryStore({ hook: ({ method }, pass) => { if (method === 'PUT') now++; return pass(); } });
  const options = { series: 'databases', layout: 'prefixed', from: 0, to: 10, concurrency: 1 };
  let result = await clientOf(store, { clock: () => now }).fill({ ...options, stopAt: 12 });
  assert.deepEqual([result.to, result.completed, result.incomplete, result.timeUp, store.objects.size],
    [2, 2, 0, true, 12]);

  // The first write of the last unit ends after the deadline: the unit's other five are not sent.
  now = 0;
  store.objects.clear();
  result = await clientOf(store, { clock: () => now }).fill({ ...options, to: 3, stopAt: 13 });
  assert.deepEqual([result.to, result.completed, result.incomplete, result.partialObjects, result.timeUp,
    store.objects.size], [3, 2, 1, 1, true, 13]);

  // A write refused as the deadline passes is not sent again.
  now = 0;
  const late = memoryStore({ hook: ({ method, key }, pass) => {
    if (method !== 'PUT') return pass();
    now++;
    return key === databaseKeys(1, 'prefixed')[2] ? late.reply(503) : pass();
  } });
  result = await clientOf(late, { clock: () => now }).fill({ ...options, stopAt: 9 });
  assert.deepEqual([result.to, result.completed, result.incomplete, result.partialObjects, result.retries,
    result.failure, result.timeUp], [2, 1, 1, 2, 0, undefined, true]);
  assert.equal(late.requests.filter(request => request.key === databaseKeys(1, 'prefixed')[2]).length, 1);

  // The sixth write of the only database ends after the deadline: no unit is left to check the clock before.
  now = 0;
  store.objects.clear();
  result = await clientOf(store, { clock: () => now }).fill({ ...options, to: 1, stopAt: 5.5 });
  assert.deepEqual([result.to, result.completed, result.incomplete, result.timeUp, store.objects.size],
    [1, 1, 0, true, 6]);
});

test('the probe starts no sample or page at or after the deadline, and ends the sample in progress', async () => {
  // The clock counts the requests sent; the deadline passes within the first sample.
  const store = memoryStore();
  let client = clientOf(store, { clock: () => store.requests.length });
  await client.fill({ series: 'databases', layout: 'subdirs', from: 0, to: 2, concurrency: 1 });
  const before = snapshot(store);
  let result = await client.probe({ series: 'databases', layout: 'subdirs', size: 2, samples: 3, pages: 1,
    stopAt: store.requests.length + 1 });
  assert.deepEqual([result.timeUp, result.times.create.n, result.times.delete.n, result.times.objectsPage.n],
    [true, 1, 1, 1]);
  assert.deepEqual(snapshot(store), before);

  const tenants = memoryStore();
  client = clientOf(tenants, { clock: () => tenants.requests.length });
  await client.fill({ series: 'tenants', from: 0, to: 1000, concurrency: 8 });
  result = await client.probe({ series: 'tenants', size: 1000, samples: 3, pages: 5,
    stopAt: tenants.requests.length + 1 });
  assert.deepEqual([result.timeUp, result.times.get.n, result.times.page.n], [true, 1, 0]);
  // A sample is seven requests; the deadline passes at the first of the two pages of the flat prefix.
  result = await client.probe({ series: 'tenants', size: 1000, samples: 1, pages: 5,
    stopAt: tenants.requests.length + 8 });
  assert.deepEqual([result.timeUp, result.times.get.n, result.times.page.n, result.wrong], [true, 1, 1, []]);
  result = await client.probe({ series: 'tenants', size: 1000, samples: 1, pages: 5 });
  assert.equal(result.timeUp, undefined);
});

test('the database probe reads listings across short and empty pages and leaves the store as it was', async () => {
  // Pages of three names, and an empty first page for every listing of a database. Before each creation of a
  // probe, the store's count and whether the new database's prefix holds a name are kept.
  let emptyPages = 0, size;
  const seen = [];
  const isDatabase = prefix => prefix.startsWith(objectsPrefix) && prefix.length === databasePrefix(0).length;
  const store = memoryStore({ pageSize: 3, hook: ({ method, key, query }, pass) => {
    const added = size === undefined ? -1 : [0, 1, 2].map(sample => size + sample)
      .findIndex(index => key === databaseKeys(index, 'subdirs')[0]);
    if (method === 'PUT' && added >= 0) {
      seen.push([store.objects.size,
        [...store.objects.keys()].some(name => name.startsWith(databasePrefix(size + added)))]);
    }
    if (!key && isDatabase(query.prefix) && query['continuation-token'] === undefined) {
      emptyPages++;
      return store.reply(200, `<IsTruncated>true</IsTruncated><NextContinuationToken>${query.prefix}` +
        '</NextContinuationToken>');
    }
    return pass();
  } });
  const client = clientOf(store);
  for (const [from, to] of [[0, 5], [5, 8]]) {
    size = undefined;
    await client.fill({ series: 'databases', layout: 'subdirs', from, to, concurrency: 2 });
    const before = snapshot(store);
    assert.equal(before.length, 6 * to);
    size = to;
    emptyPages = 0;
    seen.length = 0;
    const result = await client.probe({ series: 'databases', layout: 'subdirs', size, samples: 3, pages: 1 });
    assert.deepEqual([result.wrong, result.uncertain, result.refused], [[], [], undefined]);
    assert.deepEqual(Object.values(result.times).map(time => time.n), [3, 3, 3, 3]);
    assert.deepEqual(seen, Array(3).fill([6 * to, false]));
    // Per sample: the new database before and after its creation and after its deletion, one database, and the
    // deleted one before and after its deletion.
    assert.equal(emptyPages, 3 * 6);
    assert.deepEqual(snapshot(store), before);
  }
});

test('the database probe leaves alone a database prefix with names it did not write', async () => {
  // A name in the prefix of the next database, behind an empty first page: nothing is written or deleted.
  const store = memoryStore({ hook: ({ key, query }, pass) => !key && query.prefix === databasePrefix(5) &&
    query['continuation-token'] === undefined ? store.reply(200, '<IsTruncated>true</IsTruncated>' +
      `<NextContinuationToken>${databasePrefix(5)}</NextContinuationToken>`) : pass() });
  let client = clientOf(store);
  await client.fill({ series: 'databases', layout: 'subdirs', from: 0, to: 5, concurrency: 1 });
  store.objects.set(`${databasePrefix(5)}unknown`, Buffer.from('x'));
  let before = snapshot(store);
  store.requests.length = 0;
  let result = await client.probe({ series: 'databases', layout: 'subdirs', size: 5, samples: 3, pages: 1 });
  assert.deepEqual(result.wrong,
    [`database 5 lists ${databasePrefix(5)}unknown before its creation and is left alone`]);
  assert.deepEqual([changes(store), snapshot(store)], [[], before]);
  assert.deepEqual(Object.values(result.times).map(time => time.n), [0, 0, 0, 0]);

  // A name of no unit in every database: the probe lists one and does not delete the other.
  const other = memoryStore();
  client = clientOf(other);
  await client.fill({ series: 'databases', layout: 'subdirs', from: 0, to: 5, concurrency: 1 });
  for (let index = 0; index < 5; index++) other.objects.set(`${databasePrefix(index)}unknown`, Buffer.from('x'));
  before = snapshot(other);
  other.requests.length = 0;
  result = await client.probe({ series: 'databases', layout: 'subdirs', size: 5, samples: 3, pages: 1 });
  assert.equal(result.wrong.length, 2, result.wrong.join('\n'));
  assert.match(result.wrong[0], /^database \d lists 7 names, 6 of its 6$/);
  assert.match(result.wrong[1], /^database \d lists 7 names, 6 of its 6 before its deletion and is left alone$/);
  assert.deepEqual(changes(other).filter(request => !request.key.startsWith(databasePrefix(5))), []);
  assert.deepEqual(snapshot(other), before);

  // A listing of the next database that stops without a token.
  const tokenless = memoryStore({ hook: ({ key, query }, pass) => !key && query.prefix === databasePrefix(1)
    ? tokenless.reply(200, '<IsTruncated>true</IsTruncated>') : pass() });
  client = clientOf(tokenless);
  await client.fill({ series: 'databases', layout: 'subdirs', from: 0, to: 1, concurrency: 1 });
  tokenless.requests.length = 0;
  result = await client.probe({ series: 'databases', layout: 'subdirs', size: 1, samples: 1, pages: 1 });
  assert.deepEqual([result.wrong, changes(tokenless)],
    [[`the listing of ${databasePrefix(1)} stopped without a token`], []]);
});

test('a refusal in the probe says whether a timed request was refused and undoes the change in progress', async () => {
  // With one database, every pick is database 0. The first listing of it is the timed one.
  const refuseFirst = prefix => {
    let listings = 0;
    const store = memoryStore({ hook: ({ key, query }, pass) => !key && query.prefix === prefix && !listings++
      ? store.reply(503, '<Code>SlowDown</Code>') : pass() });
    return store;
  };
  const options = { series: 'databases', layout: 'subdirs', size: 1, samples: 1, pages: 1 };
  const run = async store => {
    const client = clientOf(store);
    await client.fill({ series: 'databases', layout: 'subdirs', from: 0, to: 1, concurrency: 1 });
    const before = snapshot(store);
    const result = await client.probe(options);
    return { result, before, after: snapshot(store) };
  };
  let { result, before, after } = await run(refuseFirst(databasePrefix(0)));
  assert.deepEqual([result.refused, result.cleanup, result.times.create.n, result.times.list.n],
    [{ error: 'GET bucket: HTTP 503 SlowDown', timed: true }, undefined, 1, 0]);
  assert.deepEqual(after, before);
  ({ result, before, after } = await run(refuseFirst(databasePrefix(1))));
  assert.deepEqual([result.refused, result.cleanup, result.times.create.n],
    [{ error: 'GET bucket: HTTP 503 SlowDown', timed: false }, undefined, 0]);
  assert.deepEqual(after, before);

  // The six files are deleted and the check after the deletion is refused: they are written again.
  const failAfterDeletion = refusePut => {
    let deletes = 0;
    const store = memoryStore({ hook: ({ method, key, query }, pass) => {
      if (method === 'DELETE' && key.startsWith(databasePrefix(0))) deletes++;
      if (deletes === 6 && (!key && query.prefix === databasePrefix(0) || refusePut && method === 'PUT')) {
        return store.reply(503, '<Code>SlowDown</Code>');
      }
      return pass();
    } });
    return store;
  };
  ({ result, before, after } = await run(failAfterDeletion(false)));
  assert.deepEqual([result.refused, result.cleanup, result.times.delete.n],
    [{ error: 'GET bucket: HTTP 503 SlowDown', timed: false }, 'database 0 written again', 1]);
  assert.deepEqual(after, before);
  sleeps.length = 0;
  ({ result, before, after } = await run(failAfterDeletion(true)));
  assert.equal(result.cleanup, `database 0 not written again: 6 of 6 requests refused (PUT ${databaseKeys(0,
    'subdirs')[0]}: HTTP 503 SlowDown)`);
  assert.deepEqual([after.length, sleeps.length], [before.length - 6, 6 * 5]);

  // The new database is written and the check of it is refused: it is deleted again.
  let created = 0;
  const store = memoryStore({ hook: ({ method, key, query }, pass) => {
    if (method === 'PUT' && key.startsWith(databasePrefix(1))) created++;
    return created === 6 && !key && query.prefix === databasePrefix(1) ? store.reply(503) : pass();
  } });
  ({ result, before, after } = await run(store));
  assert.deepEqual([result.refused.timed, result.cleanup, result.times.create.n],
    [false, 'database 1 deleted again', 1]);
  assert.deepEqual(after, before);

  // The first request of `method` for `name` gets no reply and arrives once the cleanup's request for the same
  // name was answered: the cleanup reports that name as uncertain.
  const arrivesLate = (method, name) => {
    let held;
    return memoryStore({ hook: async (request, pass) => {
      if (request.key !== name) return pass();
      if (request.method === method && held === undefined) {
        held = pass;
        throw new Refused(`${method} ${name}: no reply in 60 s`, { answered: false });
      }
      const response = await pass();
      if (held && request.method !== method) {
        await held();
        held = null;
      }
      return response;
    } });
  };
  const lostDelete = databaseKeys(0, 'subdirs')[2];
  ({ result, before, after } = await run(arrivesLate('DELETE', lostDelete)));
  assert.deepEqual([result.refused, result.cleanup], [{ error: `DELETE ${lostDelete}: no reply in 60 s`, timed: true },
    `database 0 written again except 1 of 6 names; uncertain: ${lostDelete}, as a DELETE of the probe that got no ` +
    'reply can still arrive']);
  assert.deepEqual(after, before.filter(entry => !entry.startsWith(`${lostDelete}:`)));
  const lostPut = databaseKeys(1, 'subdirs')[1];
  ({ result, before, after } = await run(arrivesLate('PUT', lostPut)));
  assert.deepEqual([result.refused, result.cleanup], [{ error: `PUT ${lostPut}: no reply in 60 s`, timed: true },
    `database 1 deleted again except 1 of 6 names; uncertain: ${lostPut}, as a PUT of the probe that got no reply ` +
    'can still arrive']);
  assert.deepEqual(after, [...before, `${lostPut}:${bodyOf(lostPut).toString('hex')}`].sort());
  // A refusal with a reply changed nothing: the name is written again, not uncertain.
  const answered = memoryStore({ hook: ({ method, key }, pass) => method === 'DELETE' && key === lostDelete
    ? answered.reply(503, '<Code>SlowDown</Code>') : pass() });
  ({ result, before, after } = await run(answered));
  assert.deepEqual([result.refused.error, result.cleanup], [`DELETE ${lostDelete}: HTTP 503 SlowDown`,
    'database 0 written again']);
  assert.deepEqual(after, before);
});

test('a name that a fill write without a reply brings back after a deletion is uncertain, not wrong', async () => {
  // Two requests of one write without a reply are one entry, by unit and index of the name.
  const late = databaseKeys(0, 'subdirs')[2];
  let lost = 0;
  const twice = memoryStore({ hook: ({ method, key }, pass) => {
    if (method === 'PUT' && key === late && lost++ < 2) throw new Refused('no reply', { answered: false });
    return pass();
  } });
  const filled = await clientOf(twice).fill({ series: 'databases', layout: 'subdirs', from: 0, to: 2, concurrency: 1 });
  assert.deepEqual([filled.unanswered, filled.retries], [[[0, 2]], 2]);

  // The first request for one file of database 0 gets no reply and is applied only after the probe deleted the
  // database (unless `apply` is false); its retry was acknowledged. The store acknowledges the deletion of `kept`
  // but keeps it.
  const scenario = async (unansweredFor, { apply = true, kept } = {}) => {
    let held, deletes = 0;
    const store = memoryStore({ hook: async ({ method, key, query }, pass) => {
      if (method === 'PUT' && key === late && !held) {
        held = pass;
        throw new Refused(`PUT ${late}: no reply in 60 s`, { answered: false });
      }
      if (method === 'DELETE' && key.startsWith(databasePrefix(0))) deletes++;
      if (method === 'DELETE' && key === kept) return store.reply(204);
      if (deletes === 6 && !key && query.prefix === databasePrefix(0) && held && apply) {
        await held();
        held = () => {};
      }
      return pass();
    } });
    const client = clientOf(store);
    const fill = await client.fill({ series: 'databases', layout: 'subdirs', from: 0, to: 1, concurrency: 1 });
    assert.deepEqual([fill.unanswered, fill.retries, fill.completed], [[[0, 2]], 1, 1]);
    const before = snapshot(store);
    const result = await client.probe({ series: 'databases', layout: 'subdirs', size: 1, samples: 1, pages: 1,
      unanswered: unansweredFor(fill) });
    assert.deepEqual(snapshot(store), before);
    return result;
  };
  let result = await scenario(fill => fill.unanswered);
  assert.deepEqual([result.wrong, result.uncertain], [[], ['database 0 lists 1 of its names again after its ' +
    'deletion, each written by a fill request that got no reply']]);
  result = await scenario(() => []);
  assert.deepEqual([result.wrong, result.uncertain], [['database 0 still lists 1 names after its deletion'], []]);
  // The write without a reply is of another name than the one the store kept: that name is wrong.
  result = await scenario(fill => fill.unanswered, { apply: false, kept: databaseKeys(0, 'subdirs')[4] });
  assert.deepEqual([result.wrong, result.uncertain], [['database 0 still lists 1 names after its deletion'], []]);
});

test('the database probe reports a listing with a name twice and one missing', async () => {
  const [, , , a6, a7] = databaseKeys(2, 'subdirs');
  const store = memoryStore({ hook: async (request, pass) => {
    const response = await pass();
    return request.query.prefix === databasePrefix(2)
      ? { status: 200, body: Buffer.from(response.body.toString().replace(a7, a6)) } : response;
  } });
  const client = clientOf(store);
  await client.fill({ series: 'databases', layout: 'subdirs', from: 0, to: 3, concurrency: 1 });
  const result = await client.probe({ series: 'databases', layout: 'subdirs', size: 3, samples: 4, pages: 1 });
  assert.ok(result.wrong.includes('database 2 lists 6 names, 5 of its 6'), result.wrong.join('\n'));
});

test('the tenant probe decodes listed names, checks the bytes read and reports a repeated token', async () => {
  // Listings write `current` with a hexadecimal reference.
  const escaped = memoryStore({ hook: async (request, pass) => {
    const response = await pass();
    return request.key ? response : { status: 200, body: Buffer.from(response.body.toString()
      .replaceAll('/current</Key>', '/&#x63;urrent</Key>')) };
  } });
  let client = clientOf(escaped);
  await client.fill({ series: 'tenants', from: 0, to: 1000, concurrency: 8 });
  const before = snapshot(escaped);
  assert.equal(before.length, 3100);
  // 1,100 flat names: one page does not end the listing, so nothing is claimed missing; five pages end it.
  let result = await client.probe({ series: 'tenants', size: 1000, samples: 5, pages: 1 });
  assert.deepEqual([result.wrong, result.times.page.n, result.times.get.n, result.times.delete.n], [[], 1, 5, 5]);
  result = await client.probe({ series: 'tenants', size: 1000, samples: 5, pages: 5 });
  assert.deepEqual([result.wrong, result.times.page.n], [[], 1]);
  assert.deepEqual(snapshot(escaped), before);
  result = await client.probe({ series: 'tenants', size: 1001, samples: 1, pages: 5 });
  assert.deepEqual(result.wrong, ['the flat prefix listed 1100 of 1101 names']);
  // Without a page of exactly 1,000 names the step has no sample, and says so.
  const small = clientOf(memoryStore());
  await small.fill({ series: 'tenants', from: 0, to: 500, concurrency: 8 });
  result = await small.probe({ series: 'tenants', size: 500, samples: 1, pages: 5 });
  assert.deepEqual([result.wrong, result.times.page], [[], { n: 0 }]);

  // A read with other bytes, and continuation tokens A, B, A across empty pages.
  const wrong = memoryStore({ hook: async (request, pass) => {
    if (request.method === 'GET' && request.key.startsWith('tenant-ids/')) return { status: 200, body: bodyOf('other') };
    if (request.query.prefix !== 'tenant-ids/') return pass();
    const token = request.query['continuation-token'];
    const text = token === undefined ? (await pass()).body.toString().replace(/<NextContinuationToken>[^<]*</,
      '<NextContinuationToken>A<') : `<IsTruncated>true</IsTruncated><NextContinuationToken>${token === 'A' ? 'B' : 'A'}` +
      '</NextContinuationToken>';
    return { status: 200, body: Buffer.from(text) };
  } });
  client = clientOf(wrong);
  await client.fill({ series: 'tenants', from: 0, to: 1000, concurrency: 8 });
  result = await client.probe({ series: 'tenants', size: 1000, samples: 1, pages: 5 });
  assert.equal(result.wrong.length, 2, result.wrong.join('\n'));
  assert.match(result.wrong[0], /^tenant-ids\/t[0-9a-f]{16} read back 300 other bytes$/);
  assert.equal(result.wrong[1], 'the listing of tenant-ids/ repeated a continuation token');

  // A truncated page of the flat prefix without a token.
  const tokenless = memoryStore({ hook: async (request, pass) => request.query.prefix !== 'tenant-ids/' ? pass()
    : { status: 200, body: Buffer.from((await pass()).body.toString().replace(/<NextContinuationToken>.*?</, '<')) } });
  client = clientOf(tokenless);
  await client.fill({ series: 'tenants', from: 0, to: 1000, concurrency: 8 });
  result = await client.probe({ series: 'tenants', size: 1000, samples: 1, pages: 5 });
  assert.deepEqual(result.wrong, ['the listing of tenant-ids/ stopped without a token']);
});

// The series over the store in memory, with a disk that the test sets. Every timed sample takes 0 ms, so no step
// is ever ten times slower.
function series({ store = memoryStore(), disk = () => ({}), sizes = [10], chunk = 10, deadline, clock = Date.now,
  failUsage } = {}) {
  const report = { series: 'databases', layout: 'subdirs', steps: [] };
  const saved = [];
  const usage = async () => {
    if (failUsage?.()) throw new Error('stats failed');
    const used = store.objects.size * 4096;
    return { memoryBytes: 1, disk: { usedBytes: used, freeBytes: 100 * gib, usedInodes: store.objects.size,
      freeInodes: 1e9, totalInodes: 2e9, ...disk(store) } };
  };
  const run = async () => {
    report.baseline = await usage();
    await runSeries({ report, settings: seriesSettings.databases, sizes, chunk, concurrency: 1, samples: 2, pages: 1,
      deadline, deadlineText: '5', clock, usage,
      client: (action, options) => clientOf(store, { clock, timer: () => 0 })[action](options),
      save: async () => { saved.push(structuredClone(report)); } });
    return { report, saved };
  };
  return { run, store };
}

const noRoom = 'the store\'s file system has no room for more databases above the run\'s reserve (the runner\'s ' +
  'disk, not a store failure)';

test('the series stops before writing when the disk is at its reserve or the time is up', async () => {
  let { report } = await series({ disk: () => ({ freeBytes: 2 * gib }) }).run();
  assert.deepEqual(report.stop, { size: 0, reasons: [noRoom] });
  ({ report } = await series({ deadline: 1000, clock: () => 2000 }).run());
  assert.deepEqual(report.stop, { size: 0, reasons: ['the time budget of 5 minutes ran out'] });
  assert.equal(report.steps.length, 0);
});

test('a deadline within a unit stops the series without measuring the size', async () => {
  let now = 0;
  const store = memoryStore({ hook: ({ method }, pass) => { if (method === 'PUT') now++; return pass(); } });
  const { report } = await series({ store, deadline: 9, clock: () => now }).run();
  assert.deepEqual(report.stop, { size: 1, incomplete: 1, partialObjects: 3,
    reasons: ['the time budget of 5 minutes ran out'] });
  assert.deepEqual([report.steps.length, store.objects.size], [0, 9]);
});

test('a size whose fill ends after the deadline is not measured, and its probe stops between samples', async () => {
  // Every write takes one tick of the clock. The last write of the tenth database ends after the deadline.
  let now = 0;
  const ticking = () => memoryStore({ hook: ({ method }, pass) => { if (method === 'PUT') now++; return pass(); } });
  let store = ticking();
  let { report } = await series({ store, deadline: 59.5, clock: () => now }).run();
  assert.deepEqual(report.stop, { size: 10, reasons: ['the time budget of 5 minutes ran out'] });
  assert.deepEqual([report.steps.length, store.requests.length], [0, 60]);
  // The fill ends before the deadline and the first of two samples passes it.
  now = 0;
  store = ticking();
  ({ report } = await series({ store, deadline: 61, clock: () => now }).run());
  assert.deepEqual([report.steps.length, report.steps[0].times.create.n], [1, 1]);
  assert.deepEqual(report.stop, { size: 10, reasons: ['the time budget of 5 minutes ran out'] });
});

test('the series stops before measuring a size once more fill writes got no reply than it keeps', async () => {
  // The first request of each of the first `count` writes gets no reply; its retry is answered.
  const losing = count => {
    const lost = new Set();
    return series({ sizes: [1000], chunk: 1000, store: memoryStore({ hook: ({ method, key }, pass) => {
      if (method !== 'PUT' || lost.size >= count || lost.has(key)) return pass();
      lost.add(key);
      throw new Refused(`PUT ${key}: no reply in 60 s`, { answered: false });
    } }) });
  };
  // All 5,000 are kept by name, and the size is measured.
  let { run, store } = losing(5000);
  let { report } = await run();
  assert.deepEqual([report.unanswered.length, report.steps.length, report.stop], [5000, 1, undefined]);
  // One more: no probe request starts, and the stop names the reason.
  ({ run, store } = losing(5001));
  ({ report } = await run());
  assert.deepEqual(report.stop, { size: 1000, reasons: ['more than 5,000 fill writes got no reply, so a name listed ' +
    'again after its deletion can no longer be told from a store error'] });
  assert.deepEqual([report.unanswered.length, report.steps.length,
    store.requests.filter(request => request.method !== 'PUT').length], [5000, 0, 0]);
});

test('a refusal in the first chunk is saved before the store is measured, and a full disk is named', async () => {
  let full = false;
  const store = memoryStore({ hook: ({ method }, pass) => method === 'PUT' && store.objects.size >= 30
    ? (full = true, { status: 507, body: Buffer.from('<Code>InsufficientStorage</Code>') }) : pass() });
  let { report, saved } = await series({ store, failUsage: () => full }).run();
  assert.equal(saved.length, 2);
  assert.deepEqual(saved[0].stop, { size: 5, incomplete: 1, partialObjects: 0, reasons: [`the store refused a write ` +
    `(PUT ${databaseKeys(5, 'subdirs')[0]}: HTTP 507 InsufficientStorage) at attempt 6 of 6`] });
  assert.deepEqual(report.stop.usage, { error: 'stats failed' });
  assert.equal(report.steps.length, 0);

  // A 403 on a full file system is the runner's limit; with 1 GiB free it is a refusal below the reserve; with
  // room above the reserve after a chunk the disk shortened, the disk's reason stays beside it.
  const refusedAt = free => {
    let refused = false;
    const filling = memoryStore({ hook: ({ method }, pass) => method === 'PUT' && filling.objects.size >= 30
      ? (refused = true, { status: 403, body: Buffer.alloc(0) }) : pass() });
    return series({ store: filling, disk: () => (refused ? { freeBytes: free } : {}) }).run();
  };
  const refusal = `the store refused a write (PUT ${databaseKeys(5, 'subdirs')[0]}: HTTP 403) at attempt 1`;
  ({ report } = await refusedAt(0));
  assert.deepEqual(report.stop.reasons, ['the store\'s file system filled (the runner\'s disk, not a store failure)',
    refusal]);
  ({ report } = await refusedAt(gib));
  assert.deepEqual(report.stop.reasons, ['the store\'s file system was below the run\'s reserve of 2.00 GiB and ' +
    '200,000 inodes when the store refused (1.00 GiB and 1,000,000,000 inodes free)', refusal]);
  ({ report } = await refusedAt(3 * gib));
  assert.deepEqual(report.stop.reasons, [refusal]);

  // The probe at 10 databases creates database 10 first; the fill's write of it is the second.
  let writes = 0;
  const shortened = memoryStore({ hook: ({ method, key }, pass) => method === 'PUT' &&
    key === databaseKeys(10, 'subdirs')[0] && ++writes === 2 ? { status: 403, body: Buffer.alloc(0) } : pass() });
  ({ report } = await series({ store: shortened, sizes: [10, 100], disk: () => ({ freeBytes: 2 * gib + 160_000 })
  }).run());
  assert.deepEqual(report.stop, { size: 10, incomplete: 1, partialObjects: 0, usage: report.stop.usage,
    reasons: [noRoom, `the store refused a write (PUT ${databaseKeys(10, 'subdirs')[0]}: HTTP 403) at attempt 1`] });
});

test('a size cut short by the disk still reports a refusal of its timed requests', async () => {
  // At 15 databases, the first listing of an existing database is the timed one.
  const existing = new Set(Array.from({ length: 15 }, (_, index) => databasePrefix(index)));
  const store = memoryStore({ hook: ({ key, query }, pass) => !key && store.objects.size >= 90 &&
    existing.has(query.prefix) && query['continuation-token'] === undefined
    ? { status: 503, body: Buffer.from('<Code>SlowDown</Code>') } : pass() });
  // 24 KiB per database and 160,000 bytes above the reserve: room for five more databases.
  const { report } = await series({ store, sizes: [10, 100], disk: () => ({ freeBytes: 2 * gib + 160_000 }) }).run();
  assert.deepEqual(report.steps.map(step => step.size), [10, 15]);
  assert.deepEqual([report.steps[1].refused, report.steps[1].times.create.n],
    [{ error: 'GET bucket: HTTP 503 SlowDown', timed: true }, 1]);
  assert.deepEqual(report.stop, { size: 15, reasons: [noRoom,
    'the store refused a timed request (GET bucket: HTTP 503 SlowDown)'] });

  // A refused check is named as one, with the outcome of undoing the change in progress.
  const checks = memoryStore({ hook: ({ key, query }, pass) => !key && checks.objects.size >= 90 &&
    query.prefix === databasePrefix(15) ? { status: 503, body: Buffer.from('<Code>SlowDown</Code>') } : pass() });
  const { report: checked } = await series({ store: checks, sizes: [10, 100],
    disk: () => ({ freeBytes: 2 * gib + 160_000 }) }).run();
  assert.deepEqual(checked.stop.reasons, [noRoom,
    'the store refused a check around the timed requests (GET bucket: HTTP 503 SlowDown)']);
});
