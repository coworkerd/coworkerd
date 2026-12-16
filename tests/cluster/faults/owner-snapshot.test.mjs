import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { checkRows, replayOwner } from './owner-history.mjs';
import { checksum } from './restart-replay.mjs';

test('two writes while a SQLite snapshot reader pins the first position', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'owner-snapshot-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'ledger.sqlite');
  const writer = new DatabaseSync(path);
  writer.exec('PRAGMA page_size=512; PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0');
  writer.exec("BEGIN; CREATE TABLE writes(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO writes VALUES(1,'one'); COMMIT");
  writer.exec('PRAGMA wal_checkpoint(TRUNCATE)');
  const reader = new DatabaseSync(path, { readOnly: true });
  t.after(() => { reader.close(); writer.close(); });
  const read = db => db.prepare('SELECT id, value FROM writes ORDER BY id').all().map(row => ({ ...row }));
  await withBarriers('owner-snapshot', async b => {
    function confirmed(id, value) {
      b.clientResult(b.step('owner', 'write', id, 1), { database: 0, id, value, outcome: 'confirmed' });
    }
    confirmed(1, 'one');
    const step = b.step('owner', 'snapshot-before', 1, 1);
    const gate = b.hold(step);
    const pending = b.afterWrite(step, async () => {
      reader.exec('BEGIN');
      return read(reader);
    });
    const pinned = await gate.reached;
    checkRows(b.clientResults, 0, pinned);
    const first = await readFile(path);
    for (const [id, value] of [[2, 'two'], [3, 'three']]) {
      writer.prepare('INSERT INTO writes VALUES (?, ?)').run(id, value);
      confirmed(id, value);
    }
    checkRows(b.clientResults, 0, read(writer));
    assert.deepEqual(read(reader), pinned);
    assert.deepEqual(await readFile(path), first);
    const wal = await readFile(path + '-wal');
    gate.release();
    await pending;
    reader.exec('COMMIT');
    writer.exec('PRAGMA wal_checkpoint(TRUNCATE)');
    const final = await readFile(path);

    // Only these two commits follow the checkpoint. Compare
    // their last page images with the independently checkpointed end.
    const size = wal.readUInt32BE(8);
    assert.equal(size, 512);
    assert.equal((wal.length - 32) % (24 + size), 0);
    const pages = bytes => Array.from({ length: bytes.length / size }, (_, i) => bytes.subarray(i * size, (i + 1) * size));
    const base = pages(first);
    const snapshot = { key: 'snapshot-1', kind: 'snapshot', term: 1n, first: 1n, last: 1n,
      size, count: base.length, before: 0n, after: checksum(base), changes: new Map(base.map((p, i) => [i + 1, p])) };
    const changes = new Map();
    let commits = 0;
    for (let at = 32; at < wal.length; at += size + 24) {
      const count = wal.readUInt32BE(at + 4);
      if (count) {
        assert.equal(count, base.length);
        commits++;
      }
      changes.set(wal.readUInt32BE(at), wal.subarray(at + 24, at + 24 + size));
    }
    assert.equal(commits, 2);
    const merged = { key: 'merge-2-3', kind: 'merged-log', term: 1n, first: 2n, last: 3n,
      size, count: base.length, before: snapshot.after, after: checksum(pages(final)), changes };
    const mixed = { ...snapshot, changes: new Map([...snapshot.changes, ...changes]) };
    assert.throws(() => replayOwner([mixed, merged]), /post-apply checksum/);
    const image = replayOwner([merged, snapshot]);
    assert.deepEqual(Buffer.concat(image.pages), final);
    const copy = join(dir, 'copy.sqlite');
    await writeFile(copy, Buffer.concat(image.pages));
    const replay = new DatabaseSync(copy, { readOnly: true });
    try {
      checkRows(b.clientResults, 0, read(replay));
    } finally {
      replay.close();
    }
  });
});
