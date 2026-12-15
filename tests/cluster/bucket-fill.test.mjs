import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { parseDisk, parseMemory, planChunk, renderReport, runSeries, seriesSettings, slowSteps,
  unitsThatFit } from './bucket-fill.mjs';
import { bodyOf, databaseKeys, databasePrefix, parseListing, picker, storeClient, summary, tenantKeys,
  tenantPrefix } from './storage/bucket-fill-client.mjs';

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
  const send = async (method, key, options = {}) =>
    hook({ method, key, query: options.query ?? {} }, async () => handle(method, key, options));
  return { objects, send, reply };
}

const sleeps = [];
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
  assert.deepEqual(databaseKeys(7, 'prefixed'), names('snapshot-', 'log1-', 'log0-', 'cut-'));
  assert.throws(() => databaseKeys(7, 'flat'), /unknown layout/);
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
  assert.equal(summary([]), null);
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
  // Before the first unit: no limit above the reserve, nothing below it.
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(10 * gib) }, baseline, 0), Infinity);
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(gib) }, baseline, 0), 0);
  assert.equal(unitsThatFit({ usedBytes: 0, usedInodes: 0, ...free(10 * gib, 1000) }, baseline, 0), 0);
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

test('the report has one row per size with rates, medians, sample counts, usage per unit and the stop point', () => {
  const step = (size, median) => ({ size, objects: 6 * size, written: 6 * size / 2, fillSeconds: 10, retries: 1,
    times: { create: { n: 2, median, max: median }, list: { n: 2, median: 1, max: 2 },
      delete: { n: 2, median: 3, max: 4 }, objectsPage: { n: 1, median: 200, max: 250 } },
    usage: { memoryBytes: 512 * 1024 ** 2, disk: { usedBytes: gib + size * 4096, usedInodes: 1000 + size * 19 } } });
  const text = renderReport({ store: 'rustfs', series: 'databases', layout: 'subdirs', image: 'rustfs/rustfs:1',
    command: 'node tests/cluster/bucket-fill.mjs', started: 'start', concurrency: 64, samples: 2, pages: 100,
    machine: { cpus: 4, cpuModel: 'cpu', memoryBytes: 16 * gib, platform: 'linux', engine: 'docker' },
    baseline: { disk: { type: 'ext4', totalBytes: 100 * gib, freeBytes: 50 * gib, freeInodes: 1e6,
      usedBytes: gib, usedInodes: 1000 } },
    steps: [step(1000, 5), step(10000, 60)],
    stop: { size: 10000, incomplete: 2, partialObjects: 3, reasons: ['first reason', 'second reason'] } });
  const rows = text.split('\n').filter(line => /^\| [\d,]+ \|/.test(line));
  assert.equal(rows.length, 2);
  assert.equal(rows[1], '| 10,000 | 60,000 | 3,000 | 1 | 60.0 / 60.0 (2) | 1.00 / 2.00 (2) | 3.00 / 4.00 (2) | ' +
    '200 / 250 (1) | 512.0 MiB | 39.1 MiB (4.0 KiB) | 190,000 (19.0) |');
  assert.match(text, /\nStopped at 10,000 complete databases \(2 more incomplete, with 3 objects written\): first reason; second reason\.\n/);
  assert.match(text, /ext4, 100\.00 GiB, 50\.00 GiB and 1,000,000 inodes free/);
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

test('the fill starts no unit after the deadline', async () => {
  let now = 0;
  const store = memoryStore({ hook: ({ method }, pass) => { if (method === 'PUT') now++; return pass(); } });
  const result = await clientOf(store, { clock: () => now }).fill({ series: 'databases', layout: 'prefixed',
    from: 0, to: 10, concurrency: 1, stopAt: 12 });
  assert.deepEqual([result.to, result.completed, result.timeUp, store.objects.size], [2, 2, true, 12]);
});

test('the database probe reads listings across short and empty pages and leaves the store as it was', async () => {
  // Pages of three names, and an empty first page for every database.
  const store = memoryStore({ pageSize: 3, hook: ({ method, key, query }, pass) =>
    !key && method === 'GET' && query.prefix.length > 150 && query['continuation-token'] === undefined
      ? store.reply(200, `<IsTruncated>true</IsTruncated><NextContinuationToken>${query.prefix}` +
        '</NextContinuationToken>') : pass() });
  const client = clientOf(store);
  await client.fill({ series: 'databases', layout: 'subdirs', from: 0, to: 5, concurrency: 2 });
  const before = snapshot(store);
  assert.equal(before.length, 30);
  const result = await client.probe({ series: 'databases', layout: 'subdirs', size: 5, samples: 3, pages: 1 });
  assert.deepEqual(result.wrong, []);
  assert.equal(result.refused, undefined);
  assert.deepEqual(Object.values(result.times).map(time => time.n), [3, 3, 3, 3]);
  assert.deepEqual(snapshot(store), before);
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
});

// The series over the store in memory, with a disk that the test sets.
function series({ store = memoryStore(), disk = () => ({}), sizes = [10], chunk = 10, deadline, clock,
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
      deadline, deadlineText: '5', clock, client: (action, options) => clientOf(store)[action](options), usage,
      save: async () => { saved.push(structuredClone(report)); } });
    return { report, saved };
  };
  return { run, store };
}

test('the series stops before writing when the disk is below its reserve or the time is up', async () => {
  let { report } = await series({ disk: () => ({ freeBytes: gib }) }).run();
  assert.deepEqual(report.stop, { size: 0, reasons: ['the store\'s file system is nearly full (the runner\'s disk, ' +
    'not a store failure)'] });
  ({ report } = await series({ deadline: 1000, clock: () => 2000 }).run());
  assert.deepEqual(report.stop, { size: 0, reasons: ['the time budget of 5 minutes ran out'] });
  assert.equal(report.steps.length, 0);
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

  full = false;
  const filling = memoryStore({ hook: ({ method }, pass) => method === 'PUT' && filling.objects.size >= 30
    ? (full = true, { status: 403, body: Buffer.alloc(0) }) : pass() });
  ({ report } = await series({ store: filling, disk: () => (full ? { freeBytes: 0 } : {}) }).run());
  assert.deepEqual(report.stop.reasons, ['the store\'s file system filled (the runner\'s disk, not a store failure)',
    `the store refused a write (PUT ${databaseKeys(5, 'subdirs')[0]}: HTTP 403) at attempt 1`]);
});

test('a size cut short by the disk still reports a refusal of its timed requests', async () => {
  const store = memoryStore({ hook: ({ key }, pass) => !key && store.objects.size >= 90
    ? { status: 503, body: Buffer.from('<Code>SlowDown</Code>') } : pass() });
  // 24 KiB per database and 160,000 bytes above the reserve: room for five more databases.
  const { report } = await series({ store, sizes: [10, 100], disk: () => ({ freeBytes: 2 * gib + 160_000 }) }).run();
  assert.deepEqual(report.steps.map(step => step.size), [10, 15]);
  assert.equal(report.steps[1].refused.startsWith('GET bucket: HTTP 503 SlowDown'), true);
  assert.deepEqual(report.stop, { size: 15, reasons: ['the store\'s file system is nearly full (the runner\'s disk, ' +
    'not a store failure)', `the store refused a timed request (${report.steps[1].refused})`] });
});
