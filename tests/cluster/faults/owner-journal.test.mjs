import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { checkCommits } from './owner-history.mjs';
import { partnerRecords } from './owner-journal.mjs';
import { checksum } from './restart-replay.mjs';

const seal = data => Buffer.concat([Buffer.from(data), createHash('sha256').update(data).digest()]);

test('two retained partner commits agree with SQLite and with a repeat on another disk', t => {
  const directory = mkdtempSync(join(tmpdir(), 'partner-wal-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const path = join(directory, 'ledger.sqlite');
  const db = new DatabaseSync(path);
  t.after(() => db.close());
  db.exec('PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0');
  const namespaceId = 'b'.repeat(64), object = 'a'.repeat(64);
  const term = { namespaceId, shard: 7, number: '1' };
  const stem = namespaceId + '-7-1-1-' + object + '-0';
  const index = stem + '.head';
  const head = through => seal('COWPAR01\n' + index + '\n' + through + '\n0\n0\n0\n0\n0\n');
  const files = new Map();
  const read = () => partnerRecords(term, object, files);
  let before = 0n;
  for (let i = 1; i <= 2; i++) {
    db.exec('BEGIN; CREATE TABLE IF NOT EXISTS writes(id INTEGER PRIMARY KEY); INSERT INTO writes DEFAULT VALUES; COMMIT');
    const frames = readFileSync(path + '-wal').subarray(32);
    db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
    const main = readFileSync(path);
    const pages = Array.from({ length: main.length / 4096 }, (_, n) => main.subarray(4096 * n, 4096 * (n + 1)));
    const after = checksum(pages);
    const header = Buffer.alloc(209);
    header.write('COWPRT01' + namespaceId + object);
    header.writeUInt32LE(term.shard, 140);
    header.writeUInt32LE(1, 144);
    header.writeBigUInt64LE(1n, 148);
    header.writeBigUInt64LE(BigInt(i), 156);
    header.writeBigUInt64LE(before, 164);
    header.writeBigUInt64LE(after, 172);
    header.writeBigInt64LE(42n, 180);
    header.writeUInt32LE(4096, 188);
    header[192] = Number(i === 1);
    header.writeBigUInt64LE(BigInt(frames.length), 201);
    const name = stem + '.' + i + '.record';
    const body = Buffer.concat([header, frames]);
    files.set(name, seal(body));
    assert.equal(read().length, i - 1, 'file without an indexed position counted');
    files.set(index, head(i));
    const records = read();
    assert.deepEqual(records.at(-1).pages, pages);

    // Ignore the frame salt. Changing the original time, on the other
    // hand, changes this logical commit even when both checksums survive.
    const copy = Buffer.from(body);
    copy[209 + 8] ^= 1;
    files.set(name, seal(copy));
    assert.deepEqual(read(), records);
    copy[180] ^= 1;
    files.set(name, seal(copy));
    const stream = { term: 1n, start: 1n, partners: ['p'], required: 1 };
    const events = records.map(record => ({ op: 'commit', record }));
    assert.throws(() => checkCommits(stream, [...events, { op: 'commit', record: read().at(-1) }]), /different logical/);

    for (const [at, error] of [[136, /database/], [140, /shard/], [144, /generation/], [148, /term/],
      [156, /commit/], [164, /pre-apply/], [172, /post-apply/], [201, /length/], [body.length - 1, /post-apply/]]) {
      const damaged = Buffer.from(body);
      damaged[at] ^= 1;
      files.set(name, seal(damaged));
      assert.throws(read, error);
    }
    files.set(name, seal(body));
    files.get(name)[180] ^= 1;
    assert.throws(read, /digest/);
    files.set(name, seal(body));
    before = after;
  }
  files.get(index)[0] ^= 1;
  assert.throws(read, /digest/);
});
