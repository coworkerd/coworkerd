import assert from 'node:assert/strict';

// A second reader for the small databases in the restart cases. Take the
// bytes from the store, never from the node's image or its checksum cache.
// The fixture uses one snapshot, disjoint logs and one new cut. Names and
// terms come from the data key parser. No key syntax lives here.
const flag = 1n << 63n;
const mask = (1n << 64n) - 1n;
const table = Array.from({ length: 256 }, (_, byte) => {
  let value = BigInt(byte);
  for (let i = 0; i < 8; i++) value = (value >> 1n) ^ ((value & 1n) ? 0xd800000000000000n : 0n);
  return value;
});

function crc(parts) {
  let value = mask;
  for (const bytes of parts) {
    for (const byte of bytes) value = table[Number(value & 255n) ^ byte] ^ (value >> 8n);
  }
  return (value ^ mask) | flag;
}

export function checksum(pages) {
  let sum = flag;
  const number = Buffer.alloc(4);
  for (const [i, page] of pages.entries()) {
    number.writeUInt32BE(i + 1);
    sum ^= crc([number, page]);
  }
  return sum | flag;
}

// LTX v0.5.2 writes one raw LZ4 block per page. In particular a match
// can copy bytes that the very same match just wrote.
function expand(block, size) {
  const page = Buffer.alloc(size);
  let input = 0, output = 0;
  function length(n) {
    if (n === 15) {
      let extra;
      do {
        extra = block.readUInt8(input++);
        n += extra;
      } while (extra === 255);
    }
    return n;
  }
  while (input < block.length) {
    const token = block[input++];
    const literals = length(token >> 4);
    assert.ok(input + literals <= block.length && output + literals <= size, 'invalid literals');
    block.copy(page, output, input, input + literals);
    input += literals;
    output += literals;
    if (input === block.length) break;
    const distance = block.readUInt16LE(input);
    input += 2;
    const count = length(token & 15) + 4;
    assert.ok(distance && distance <= output && output + count <= size, 'invalid match');
    for (let i = 0; i < count; i++, output++) page[output] = page[output - distance];
  }
  assert.equal(output, size, 'short page');
  return page;
}

export function readLtx(bytes) {
  assert.equal(bytes.toString('latin1', 0, 4), 'LTX1');
  assert.equal(bytes.readUInt32BE(4), 0);
  const size = bytes.readUInt32BE(8);
  const count = bytes.readUInt32BE(12);
  assert.ok(size >= 512 && size <= 65536 && (size & (size - 1)) === 0);
  assert.ok(count * size <= 0x40000000, 'fixture must stay below the lock page');
  const first = bytes.readBigUInt64BE(16);
  const last = bytes.readBigUInt64BE(24);
  assert.ok(first > 0n && last >= first);
  const before = bytes.readBigUInt64BE(40);
  const after = bytes.readBigUInt64BE(bytes.length - 16);
  const parts = [bytes.subarray(0, 100)];
  const changes = new Map();
  const blocks = [];
  let at = 100, previous = 0;
  while (bytes.readUInt32BE(at)) {
    const page = bytes.readUInt32BE(at);
    assert.ok(page > previous && page <= count);
    previous = page;
    assert.equal(bytes.readUInt16BE(at + 4), 1);
    const length = bytes.readUInt32BE(at + 6);
    parts.push(bytes.subarray(at, at + 10));
    at += 10;
    const image = expand(bytes.subarray(at, at + length), size);
    blocks.push([at, at + length]);
    changes.set(page, image);
    parts.push(image);
    at += length;
  }
  assert.equal(bytes.readUInt16BE(at + 4), 0);
  assert.equal(bytes.readBigUInt64BE(bytes.length - 24), BigInt(bytes.length - 24 - at - 6));
  // Read sequentially. The index participates in the CRC but never
  // determines which pages this reader sees.
  parts.push(bytes.subarray(at, -8));
  assert.equal(crc(parts), bytes.readBigUInt64BE(bytes.length - 8), 'file checksum');
  return { first, last, size, count, before, after, changes, blocks };
}

export function replay(files, cut) {
  const chain = files.filter(file => !cut || file.term >= cut.term || file.last < cut.start)
    .sort((a, b) => a.first < b.first ? -1 : a.first > b.first ? 1 : 0);
  let pages = [], through = 0n, sum = 0n, term = 0n;
  const positions = [];
  for (const file of chain) {
    const { first, last, before, after, size, count, changes } = file;
    assert.equal(first, through + 1n, 'broken restart history');
    assert.equal(before, sum, 'pre-apply checksum');
    if (pages[0]?.length !== size) pages = [];
    pages = pages.slice(0, count);
    for (const [number, page] of changes) pages[number - 1] = page;
    assert.equal(pages.length, count, 'missing final page');
    for (const page of pages) assert.equal(page?.length, size, 'missing page');
    sum = checksum(pages);
    assert.equal(sum, after, 'post-apply checksum');
    through = last;
    term = file.term;
    positions.push({ term, through, checksum: sum });
  }
  return { pages, positions, next: through + 1n };
}
