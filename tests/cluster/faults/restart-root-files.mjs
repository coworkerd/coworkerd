import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readLtx, replay } from './restart-replay.mjs';

export const digest = bytes => createHash('sha256').update(bytes).digest('hex');

// The slot is quiescent. Check the physical frames independently of the
// published log, including the final database size from the last commit.
export function applyWal(main, wal) {
  assert.ok(wal.length > 32, 'missing local frames');
  const size = wal.readUInt32BE(8), stride = size + 24;
  assert.equal(size, 4096);
  assert.equal(main.length % size, 0);
  assert.equal((wal.length - 32) % stride, 0);
  const pages = new Map();
  for (let offset = 0; offset < main.length; offset += size) {
    pages.set(offset / size + 1, main.subarray(offset, offset + size));
  }
  let count;
  for (let at = 32; at < wal.length; at += stride) {
    assert.ok(wal.subarray(16, 24).equals(wal.subarray(at + 8, at + 16)), 'changed WAL salts');
    const number = wal.readUInt32BE(at);
    assert.ok(number > 0);
    pages.set(number, wal.subarray(at + 24, at + stride));
    count = wal.readUInt32BE(at + 4);
    if (count) for (const n of pages.keys()) if (n > count) pages.delete(n);
  }
  assert.ok(count && count === pages.size, 'missing final committed frame');
  return Buffer.concat(Array.from({ length: count }, (_, i) => pages.get(i + 1)));
}

export function position(bytes, { boot, node, epoch, scope, term, endpoint }) {
  const body = bytes.subarray(0, -64);
  assert.equal(digest(body), bytes.subarray(-64).toString(), 'position digest');
  const fields = body.toString().split('\n');
  const [, , format, cluster] = fields;
  assert.match(format, /^[1-9]\d*$/);
  assert.match(cluster, /^[a-f0-9]{32}$/);
  assert.deepEqual(fields, [
    'COWPOS01', boot, format, cluster, node, epoch, scope, '1', term,
    endpoint.key.slice(scope.length), endpoint.etag.slice(1, -1), String(endpoint.bytes.length),
    String(endpoint.after), String(endpoint.size), String(endpoint.count), '',
  ], 'position differs from verified endpoint');
  return { format, cluster };
}

// Exactly one small log per confirmation in this fixture. A partner may
// encounter a 412 on the same key. Only a successful create supplies bytes.
export function history(events, scope, through) {
  const files = [];
  for (const event of events) {
    if (!event.key.startsWith(scope) || event.method !== 'PUT' || event.status !== 200) continue;
    const { key, etag } = event;
    const match = /^log0-([0-9a-f]{16})-([0-9a-f]{16})-00000001-([0-9a-f]{16})\.ltx$/.exec(key.slice(scope.length));
    assert.ok(match, 'unexpected log key');
    const bytes = Buffer.from(event.bytes, 'base64');
    const file = readLtx(bytes);
    assert.equal(file.first, BigInt('0x' + match[1]));
    assert.equal(file.last, BigInt('0x' + match[2]));
    assert.equal(file.first, file.last);
    assert.equal(file.first, BigInt(files.length + 1));
    assert.match(etag, /^".+"$/);
    files.push({ ...file, term: BigInt('0x' + match[3]), key, etag, bytes });
  }
  assert.equal(files.length, through, 'wrong published prefix');
  const result = replay(files);
  assert.equal(result.next, BigInt(through + 1));
  for (const event of events) {
    if (!event.key.startsWith(scope) || event.method !== 'GET' || event.status !== 206) continue;
    const source = files.find(file => file.key === event.key);
    assert.ok(source, 'unknown replay source');
    assert.equal(event.etag, source.etag);
    assert.equal(event.match, source.etag, 'wrong conditional read');
    const [, start, end] = /^bytes=(\d+)-(\d+)$/.exec(event.range);
    assert.ok(+start <= +end && +end < source.bytes.length);
    assert.ok(source.bytes.subarray(+start, +end + 1).equals(Buffer.from(event.bytes, 'base64')), 'changed log bytes');
  }
  return { main: Buffer.concat(result.pages), endpoint: files.at(-1) };
}
