import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseDisk, parseMemory, planChunk, renderReport, slowSteps, unitsThatFit } from './bucket-fill.mjs';
import { databaseKeys, databasePrefix, namespaceId, parseListing, picker, summary, tenantKeys,
  tenantPrefix } from './storage/bucket-fill-client.mjs';

test('a database has the six files of the format in either layout, all under its own prefix', () => {
  const prefix = `do/${namespaceId}/objects/`;
  const subdirs = databaseKeys(7, 'subdirs');
  const prefixed = databaseKeys(7, 'prefixed');
  const tail = '0000000000000064-00000001-0000000000000001.ltx';
  assert.match(databasePrefix(7), new RegExp(`^${prefix}[0-9a-f]{64}/00000000/$`));
  assert.deepEqual(subdirs.map(key => key.slice(databasePrefix(7).length)), [
    `snapshot/${tail}`,
    'log/1/0000000000000065-00000000000000a4-00000001-0000000000000001.ltx',
    'log/0/00000000000000a5-00000000000000a5-00000001-0000000000000001.ltx',
    'log/0/00000000000000a6-00000000000000a6-00000001-0000000000000001.ltx',
    'log/0/00000000000000a7-00000000000000a7-00000001-0000000000000001.ltx',
    'cut/0000000000000001-00000001-0000000000000001-00000000-0000000000000000',
  ]);
  assert.deepEqual(prefixed.map(key => key.slice(databasePrefix(7).length)),
    subdirs.map(key => key.slice(databasePrefix(7).length).replace(/^(snapshot|cut)\//, '$1-')
      .replace(/^log\/([01])\//, 'log$1-')));
  assert.equal(prefixed.filter(key => key.slice(databasePrefix(7).length).includes('/')).length, 0);
  assert.notEqual(databasePrefix(8), databasePrefix(7));
  assert.throws(() => databaseKeys(7, 'flat'), /unknown layout/);
});

test('a tenant has a flat entry and two objects of its own; every tenth flat entry has a deletion mark', () => {
  const keys = Array.from({ length: 1000 }, (_, index) => tenantKeys(index));
  const marked = keys.filter(list => list.length === 4);
  assert.equal(marked.length, 100);
  for (const list of marked) assert.equal(list[3], list[0] + '.deleted');
  const [flat, manifest, current] = keys[3];
  assert.match(flat, /^tenant-ids\/t[0-9a-f]{16}$/);
  assert.equal(manifest, `${tenantPrefix(3)}manifest/00000000000000000001`);
  assert.equal(current, `${tenantPrefix(3)}current`);
  assert.equal(new Set(keys.map(list => list[0])).size, 1000);
});

test('a listing page yields its keys, truncation and the unescaped continuation token', () => {
  const page = parseListing('<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>a/b&amp;c</Key>' +
    '</Contents><Contents><Key>a/d</Key></Contents><CommonPrefixes><Prefix>a/e/</Prefix></CommonPrefixes>' +
    '<NextContinuationToken>x&lt;y</NextContinuationToken></ListBucketResult>');
  assert.deepEqual(page, { keys: ['a/b&c', 'a/d'], truncated: true, token: 'x<y' });
  assert.deepEqual(parseListing('<IsTruncated>false</IsTruncated>'), { keys: [], truncated: false, token: undefined });
});

test('the timed samples are summarised by median and maximum; picks repeat per size and stay in range', () => {
  assert.deepEqual(summary([5, 1, 3]), { n: 3, median: 3, max: 5 });
  assert.deepEqual(summary([4, 1, 3, 2]), { n: 4, median: 2.5, max: 4 });
  assert.equal(summary([]), null);
  const draw = seed => { const next = picker(seed, 50); return Array.from({ length: 200 }, next); };
  assert.deepEqual(draw(50), draw(50));
  assert.ok(draw(50).every(value => Number.isInteger(value) && value >= 0 && value < 50));
  assert.ok(new Set(draw(50)).size > 25);
});

test('a step stops the series only when its median exceeds ten times the first size', () => {
  const at = median => ({ n: 20, median, max: median * 2 });
  const first = { list: at(2), delete: at(10) };
  assert.deepEqual(slowSteps(first, { list: at(20), delete: at(99) }), []);
  assert.deepEqual(slowSteps(first, { list: at(20.5), delete: at(100) }), ['list']);
  assert.deepEqual(slowSteps(first, { list: at(25), delete: at(101) }), ['list', 'delete']);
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
  const gib = 1024 ** 3;
  assert.equal(unitsThatFit({ usedBytes: 1, usedInodes: 1, freeBytes: 0, freeInodes: 0 }, baseline, 0), Infinity);
  // 1,000 units took 1 GiB and 1,000 inodes: 10 GiB free minus the 2 GiB reserve fits 8,000 / 1.25 units.
  assert.equal(unitsThatFit({ usedBytes: gib, usedInodes: 1000, freeBytes: 10 * gib, freeInodes: 1e9 },
    baseline, 1000), 6400);
  // Inodes are the limit when they run out first.
  assert.equal(unitsThatFit({ usedBytes: 1000, usedInodes: 19_000, freeBytes: 100 * gib, freeInodes: 200_475 },
    baseline, 1000), 20);
  assert.equal(unitsThatFit({ usedBytes: gib, usedInodes: 0, freeBytes: gib, freeInodes: 0 }, baseline, 1000), 0);
});

test('a chunk is cut short by the room on the disk or by the time left, and says which', () => {
  const lastChunk = { from: 0, to: 1000, seconds: 10 };
  assert.deepEqual(planChunk({ filled: 0, target: 120_000, chunk: 50_000 }), { count: 50_000, stop: undefined });
  assert.deepEqual(planChunk({ filled: 100_000, target: 120_000, chunk: 50_000, room: 1e9, secondsLeft: 1e9,
    lastChunk }), { count: 20_000, stop: undefined });
  assert.deepEqual(planChunk({ filled: 1000, target: 120_000, chunk: 50_000, room: 7000 }), { count: 7000, stop: 'disk' });
  // 10 ms per unit and a fifth to spare: 60 s leave room for 5,000 units.
  assert.deepEqual(planChunk({ filled: 1000, target: 120_000, chunk: 50_000, room: 7000, secondsLeft: 60, lastChunk }),
    { count: 5000, stop: 'time' });
  assert.deepEqual(planChunk({ filled: 1000, target: 120_000, chunk: 50_000, secondsLeft: -5, lastChunk }),
    { count: 0, stop: 'time' });
});

test('the report has one row per size with rates, medians, usage per unit and the stop point', () => {
  const step = (size, median) => ({ size, objects: 6 * size, written: 6 * size / 2, fillSeconds: 10, retries: 1,
    times: { create: { n: 2, median, max: median }, list: { n: 2, median: 1, max: 2 },
      delete: { n: 2, median: 3, max: 4 }, objectsPage: { n: 2, median: 200, max: 250 } },
    usage: { memoryBytes: 512 * 1024 ** 2, disk: { usedBytes: 1024 ** 3 + size * 4096, usedInodes: 1000 + size * 19 } } });
  const text = renderReport({ store: 'rustfs', series: 'databases', layout: 'subdirs', image: 'rustfs/rustfs:1',
    command: 'node tests/cluster/bucket-fill.mjs', started: 'start', concurrency: 64, samples: 2,
    machine: { cpus: 4, cpuModel: 'cpu', memoryBytes: 16 * 1024 ** 3, platform: 'linux', engine: 'docker' },
    baseline: { disk: { type: 'ext4', totalBytes: 100 * 1024 ** 3, freeBytes: 50 * 1024 ** 3, freeInodes: 1e6,
      usedBytes: 1024 ** 3, usedInodes: 1000 } },
    steps: [step(1000, 5), step(10000, 60)], stop: { size: 10000, reason: 'Create one database took more' } });
  const rows = text.split('\n').filter(line => /^\| [\d,]+ \|/.test(line));
  assert.equal(rows.length, 2);
  assert.equal(rows[1], '| 10,000 | 60,000 | 3,000 | 1 | 60.0 / 60.0 | 1.00 / 2.00 | 3.00 / 4.00 | 200 / 250 | ' +
    '512.0 MiB | 39.1 MiB (4.0 KiB) | 190,000 (19.0) |');
  assert.match(text, /Stopped at 10,000 databases: Create one database took more/);
  assert.match(text, /ext4, 100\.00 GiB, 50\.00 GiB and 1,000,000 inodes free/);
});
