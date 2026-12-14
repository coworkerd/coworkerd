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
const base = { term: 7n, ...readLtx(snapshot) };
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

// A commit shrinking the database is already in the WAL and will be
// published by a partner. Its position write and a checkpoint request can
// race one further append. The latter has no position. After exit only
// completions of old work can arrive, never new work from that process.
function* orders(done = []) {
  const pending = {
    persist: [], confirm: [], request: [], complete: ['request'], append: [],
    exit: [], reopen: ['exit'], cut: ['reopen'], upload: ['cut', 'append'], serve: ['cut'],
  };
  if (done.length === Object.keys(pending).length) yield done;
  for (const [name, required] of Object.entries(pending)) {
    if (!done.includes(name) && required.every(step => done.includes(step))) yield* orders([...done, name]);
  }
}

test('exhaust short WAL orders against full replay, including completions after reopen', () => {
  const outcomes = new Set();
  let count = 0;
  for (const order of orders()) {
    let running = true, confirmed = false, recorded = 1, requested, local, opened;
    let disk = [a, b];
    const wal = [shrink];
    const bucket = [base, shrink];
    for (const step of order) {
      switch (step) {
        case 'persist':
          if (running) recorded = 2;
          break;
        // A partner can publish even if its answer reaches the shipper
        // after exit. Saving a local position does not confirm the write.
        case 'confirm':
          if (running) confirmed = true;
          break;
        case 'request':
          if (running) requested = 2;
          break;
        case 'append':
          if (running) wal.push(tail);
          break;
        case 'complete':
          if (running && requested === recorded && confirmed && wal.length === 1) {
            disk = [c];
            wal.length = 0;
          }
          break;
        case 'exit':
          running = false;
          break;
        case 'reopen':
          local = disk.slice();
          for (const entry of wal) {
            if (entry.last > BigInt(recorded)) break;
            for (const [number, page] of entry.changes) local[number - 1] = page;
            local.length = entry.count;
          }
          assert.deepEqual(local, recorded === 1 ? [a, b] : [c], order.join(' '));
          opened = recorded === 1 ? [c] : local;
          break;
        case 'upload':
          if (wal.includes(tail)) bucket.push(tail);
          break;
        case 'serve':
          assert.deepEqual(opened, replay(bucket, cut).pages, order.join(' '));
          break;
      }
    }
    const before = (x, y) => order.indexOf(x) < order.indexOf(y);
    const backfilled = before('persist', 'complete') && before('confirm', 'complete') &&
      before('complete', 'exit') && before('complete', 'append');
    assert.deepEqual(disk, backfilled ? [c] : [a, b], order.join(' '));
    assert.equal(recorded, before('persist', 'exit') ? 2 : 1);
    assert.equal(bucket.length, before('append', 'exit') ? 3 : 2);
    assert.equal(replay(bucket, cut).next, 3n);
    outcomes.add([recorded, disk.length, wal.includes(tail), order.indexOf('complete') > order.indexOf('reopen')].join());
    count++;
  }
  assert.ok(outcomes.has('1,2,true,true'));
  assert.ok(outcomes.has('2,1,true,false'));
  assert.ok(outcomes.has('2,2,true,true'));
  assert.equal(count, 22680);
});
