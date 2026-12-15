import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { checksum, readLtx, replay } from './restart-replay.mjs';

const samples = new URL('../../../node/data/ltx-v0.5.2/', import.meta.url);
const snapshot = readFileSync(new URL('snapshot.ltx', samples));
const log = readFileSync(new URL('log.ltx', samples));

const a = Buffer.alloc(512, 'A');
const b = Buffer.alloc(512, 'B');
const c = Buffer.alloc(512, 'C');
const base = { kind: 'snapshot', term: 7n, ...readLtx(snapshot) };
const shrink = { term: 7n, first: 2n, last: 2n, size: 512, count: 1,
  before: base.after, after: checksum([c]), changes: new Map([[1, c]]) };
const tail = { term: 7n, first: 3n, last: 3n, size: 512, count: 2,
  before: shrink.after, after: checksum([c, b]), changes: new Map([[2, b]]) };
const cut = { term: 8n, start: 3n };

test('reference pages, file integrity, gaps and empty history', () => {
  // Flip a timestamp byte. Keep the page encoding valid.
  const damaged = Buffer.from(snapshot);
  damaged[39] ^= 1;
  assert.throws(() => readLtx(damaged), /file checksum/);
  assert.deepEqual(replay([base]), { pages: [a, b], next: 2n,
    positions: [{ term: 7n, through: 1n, checksum: 0xad2dffe333333333n }] });
  const delta = { term: 7n, ...readLtx(log) };
  const expected = Buffer.from(Array.from({ length: 512 }, (_, i) => (i * i) >> 3));
  const after = replay([delta, base]);
  assert.deepEqual(after.pages, [a, expected]);
  assert.equal(after.next, 4n);
  assert.equal(after.positions[1].checksum, 0xdaae75b17a6d5ba6n);
  assert.deepEqual(replay([]), { pages: [], positions: [], next: 1n });
  assert.throws(() => replay([base, tail]), /broken restart history/);
  assert.throws(() => replay([base, { ...shrink, before: 0n }]), /pre-apply/);
  assert.throws(() => replay([base, { ...shrink, after: 0n }]), /post-apply/);
  assert.throws(() => replay([base, { ...shrink, size: 1024, changes: new Map() }]), /missing/);
});

test('a valid CRC cannot excuse a false index or invalid page headers', () => {
  // Fixed reference layout. Recompute the file CRC bit by bit over the
  // uncompressed pages without asking the reader to parse a corrupt index.
  function damaged(offset, byte) {
    const bytes = Buffer.from(snapshot);
    bytes[offset] = byte;
    // Keep the index consistent with a duplicate page number so that
    // the index comparison cannot mask a missing page order check.
    if (offset === 137) bytes[177] = byte;
    const mask = (1n << 64n) - 1n;
    let crc = mask;
    for (const value of Buffer.concat([bytes.subarray(0, 110), a, bytes.subarray(134, 144), b,
      bytes.subarray(168, -8)])) {
      crc ^= BigInt(value);
      for (let i = 0; i < 8; ++i) crc = (crc >> 1n) ^ ((crc & 1n) ? 0xd800000000000000n : 0n);
    }
    bytes.writeBigUInt64BE((crc ^ mask) | (1n << 63n), bytes.length - 8);
    return bytes;
  }
  assert.deepEqual(damaged(175, 100), snapshot);
  for (const [offset, byte] of [[0, 0], [7, 1], [137, 1], [15, 1]]) {
    assert.throws(() => readLtx(damaged(offset, byte)), assert.AssertionError);
  }
  // The first and last commit are independent uint64 fields. Keep
  // the page count intact while changing only one bound at a time.
  for (const [offset, byte] of [[23, 0], [23, 2], [31, 0]]) {
    assert.throws(() => readLtx(damaged(offset, byte)), assert.AssertionError);
  }
  for (const [offset, byte] of [[174, 2], [175, 101], [176, 35], [179, 2], [181, 1]]) {
    assert.throws(() => readLtx(damaged(offset, byte)), /page index/);
  }
});

test('only a counting snapshot excludes an older log past its end', () => {
  const late = { ...shrink, term: 6n };
  assert.deepEqual(replay([late, base]), replay([base]));
  assert.deepEqual(replay([late, { ...base, kind: 'small-log' }]).pages, [c]);
  assert.deepEqual(replay([late, base], { term: 8n, start: 1n }), replay([]));
});

test('retained logs through the snapshot endpoint do not restart replay', () => {
  const retained = { ...base, kind: 'small-log' };
  for (const term of [6n, 7n]) {
    const files = [{ ...retained, term }, shrink, base];
    assert.deepEqual(replay(files), replay([base, shrink]));
    assert.deepEqual(replay(files.reverse(), cut), replay([base, shrink]));
  }
});

test('shrink discards pages, and the cut excludes the late upload but allows the new write', () => {
  const history = replay([tail, shrink, base], cut);
  assert.deepEqual(history.pages, [c]);
  assert.equal(history.next, 3n);
  assert.deepEqual(replay([base, shrink, tail]).pages, [c, b]);
  const write = { ...tail, term: 8n, changes: new Map([[2, a]]), after: checksum([c, a]) };
  const after = replay([tail, write, base, shrink], cut);
  assert.deepEqual(after.pages, [c, a]);
  assert.equal(after.next, 4n);
});

// A confirmed-by-partner commit is in the WAL. Its local position write,
// confirmation receipt and checkpoint can race an unrecorded append.
// Reopen fixes the listing before the late upload, which can fall on
// either side of cut creation.
function* orders(done = []) {
  const pending = {
    persist: [], confirm: [], request: [], complete: ['request'], append: [],
    exit: [], reopen: ['exit'], cut: ['reopen'], upload: ['reopen', 'append'], serve: ['cut'],
  };
  if (done.length === Object.keys(pending).length) yield done;
  for (const [name, required] of Object.entries(pending)) {
    if (!done.includes(name) && required.every(step => done.includes(step))) yield* orders([...done, name]);
  }
}

function apply(pages, entry) {
  for (const [number, page] of entry.changes) pages[number - 1] = page;
  pages.length = entry.count;
}

test('exhaust short WAL orders against full replay, including completions after reopen', () => {
  const outcomes = new Set();
  let count = 0;
  const replaceSecond = { ...shrink, count: 2, changes: new Map([[2, c]]), after: checksum([a, c]) };
  const cases = [[shrink, [c]], [replaceSecond, [a, c]]].map(([entry, expected]) => ({
    entry, expected, late: { ...tail, before: entry.after, after: checksum([expected[0], b]) },
  }));
  for (const order of orders()) {
    const before = (x, y) => order.indexOf(x) < order.indexOf(y);
    const recordedAtExit = before('persist', 'exit') ? 2 : 1;
    const backfilled = before('request', 'exit') && before('persist', 'complete') && before('persist', 'exit') &&
      before('confirm', 'complete') && before('confirm', 'exit') &&
      before('complete', 'reopen') && (before('complete', 'append') || before('exit', 'append'));
    for (const { entry, expected, late } of cases) {
      let running = true, confirmed = false, recorded = 1, requested, opened;
      const disk = [a, b];
      const wal = [entry];
      const bucket = [base, entry];
      let through, boundary;
      for (const step of order) {
        switch (step) {
          case 'persist':
            if (running) recorded = 2;
            break;
          case 'confirm':
            if (running) confirmed = true;
            break;
          case 'request':
            if (running) requested = 2;
            break;
          case 'append':
            if (running) wal.push(late);
            break;
          case 'complete':
            // An outstanding disk write may land after exit. Only the old
            // process could reset its WAL. Reopen fences old completions.
            if (!opened && requested === recorded && confirmed && wal.length === 1) {
              apply(disk, wal[0]);
              if (running) wal.length = 0;
            }
            break;
          case 'exit':
            running = false;
            break;
          case 'reopen':
            opened = disk.slice();
            for (const frame of wal) {
              if (frame.last > BigInt(recorded)) break;
              apply(opened, frame);
            }
            assert.deepEqual(opened, recordedAtExit === 1 ? [a, b] : expected, order.join(' '));
            through = BigInt(recorded);
            for (const file of bucket) {
              if (file.last <= through) continue;
              assert.equal(file.first, through + 1n);
              apply(opened, file);
              through = file.last;
            }
            break;
          case 'cut':
            boundary = { term: 8n, start: through + 1n };
            break;
          case 'upload':
            if (wal.includes(late)) bucket.push(late);
            break;
          case 'serve':
            assert.deepEqual(boundary, cut);
            assert.deepEqual(opened, replay(bucket, boundary).pages, order.join(' '));
            break;
        }
      }
      assert.deepEqual(disk, backfilled ? expected : [a, b], order.join(' '));
      assert.equal(wal.includes(entry), !(backfilled && before('complete', 'exit')));
      assert.equal(recorded, recordedAtExit);
      assert.equal(bucket.length, before('append', 'exit') ? 3 : 2);
      assert.equal(replay(bucket, cut).next, 3n);
      if (bucket.length === 3) outcomes.add(before('upload', 'cut') ? 'before cut' : 'after cut');
      if (backfilled && before('exit', 'complete')) outcomes.add('late backfill');
      if (requested && confirmed && recorded === 2 && before('reopen', 'complete')) outcomes.add('fenced');
    }
    count++;
  }
  assert.deepEqual(outcomes, new Set(['before cut', 'after cut', 'late backfill', 'fenced']));
  assert.equal(count, 30240);
});
