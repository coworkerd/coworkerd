import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { checksum } from './restart-replay.mjs';

function verified(file) {
  assert.ok(file?.length > 32, 'missing partner file');
  const bytes = file.subarray(0, -32);
  assert.deepEqual(createHash('sha256').update(bytes).digest(), file.subarray(-32), 'partner file digest');
  return bytes;
}

// Only the first two commits in a fresh root before any uploads. Use the
// atomic head as evidence of a retained prefix. A .record file on its own
// says nothing about what was published in the index or acknowledged.
export function partnerRecords({ namespaceId, shard, number }, objectId, files) {
  const stem = [namespaceId, shard, 1, number, objectId, 0].join('-');
  const head = stem + '.head';
  if (!files.has(head)) return [];
  const fields = verified(files.get(head)).toString().split('\n');
  assert.deepEqual(fields.slice(0, 2), ['COWPAR01', head]);
  assert.match(fields[2], /^[012]$/, 'expected at most two commits');
  assert.deepEqual(fields.slice(3), ['0', '0', '0', '0', '0', ''], 'expected an unuploaded open root');
  const records = [];
  for (let i = 1; i <= Number(fields[2]); i++) {
    const bytes = verified(files.get(stem + '.' + i + '.record'));
    assert.equal(bytes.toString('latin1', 0, 136), 'COWPRT01' + namespaceId + objectId);
    assert.equal(bytes.readUInt32LE(136), 0, 'database');
    assert.equal(bytes.readUInt32LE(140), shard, 'shard');
    assert.equal(bytes.readUInt32LE(144), 1, 'generation');
    assert.equal(bytes.readBigUInt64LE(148), BigInt(number), 'term');
    assert.equal(bytes.readBigUInt64LE(156), BigInt(i), 'commit');
    const before = bytes.readBigUInt64LE(164), after = bytes.readBigUInt64LE(172);
    assert.equal(before, records.at(-1)?.after ?? 0n, 'partner pre-apply checksum');
    const time = bytes.readBigInt64LE(180);
    const size = bytes.readUInt32LE(188);
    assert.ok(size >= 512 && size <= 65536 && !(size & (size - 1)), 'page size');
    assert.ok(bytes[192] <= 1, 'bad prefix flag');
    assert.equal(bytes.readBigUInt64LE(193), 0n, 'unexpected alarm');
    const length = bytes.readBigUInt64LE(201);
    assert.equal(length, BigInt(bytes.length - 209), 'wrong record length');
    const stride = size + 24;
    assert.ok(length && (bytes.length - 209) % stride === 0, 'partial WAL frame');

    // Compare logical commits. WAL salts, frame checksums and superseded
    // versions of a page can differ between attempts at the same position.
    const changes = new Map();
    let count;
    for (let at = 209; at < bytes.length; at += stride) {
      const page = bytes.readUInt32BE(at);
      assert.ok(page && page <= 64, 'page outside the test root');
      count = bytes.readUInt32BE(at + 4);
      if (at + stride < bytes.length) assert.equal(count, 0, 'multiple commits in a record');
      changes.set(page, bytes.subarray(at + 24, at + stride));
    }
    assert.ok(count && count <= 64, 'invalid final page count');
    const prior = records.at(-1);
    const pages = prior?.size === size ? prior.pages.slice(0, count) : [];
    for (const [page, data] of changes) if (page <= count) pages[page - 1] = data;
    assert.equal(pages.length, count);
    for (const page of pages) assert.equal(page?.length, size, 'incomplete partner image');
    assert.equal(checksum(pages), after, 'partner post-apply checksum');
    records.push({ database: 0, term: BigInt(number), number: BigInt(i), time, size, count, changes,
      before, after, pages });
  }
  return records;
}
