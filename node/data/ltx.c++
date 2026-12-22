#include "ltx.h"

#include <lz4.h>

#include <algorithm>
#include <array>
#include <bit>
#include <utility>

namespace coworkerd::data::ltx {
namespace {

constexpr Format FORMAT{3, 0};  // v0.5.2 infers version 3 from LTX1.
constexpr uint32_t NO_CHECKSUM = 2;
constexpr uint16_t BLOCK = 1;
constexpr uint64_t FLAG = uint64_t{1} << 63;
constexpr size_t HEADER_SIZE = 100;
constexpr size_t PAGE_HEADER = 6;
constexpr size_t LENGTH_SIZE = 4;

void append(std::string& out, uint64_t value, size_t width) {
  while (width != 0) out.push_back(static_cast<char>(value >> (8 * --width)));
}

uint64_t number(std::string_view bytes) {
  uint64_t value = 0;
  for (unsigned char b : bytes) value = (value << 8) | b;
  return value;
}

// Reflected CRC64-ISO, initial and final complement as in Go's hash/crc64.
constexpr auto CRC_TABLE = [] {
  std::array<uint64_t, 256> table{};
  for (size_t i = 0; i < table.size(); ++i) {
    uint64_t value = i;
    for (int bit = 0; bit < 8; ++bit) {
      value = (value >> 1) ^ ((value & 1) ? 0xd800000000000000ull : 0);
    }
    table[i] = value;
  }
  return table;
}();

struct Crc {
  uint64_t state = UINT64_MAX;

  void add(std::string_view bytes) {
    for (unsigned char b : bytes) state = CRC_TABLE[(state ^ b) & 255] ^ (state >> 8);
  }
  uint64_t checksum() const { return FLAG | ~state; }
};

bool validSize(uint32_t size) {
  return size >= 512 && size <= 65536 && std::has_single_bit(size);
}

uint32_t lockPage(uint32_t size) {
  return 0x40000000u / size + 1;
}

void validate(const Header& h) {
  if (h.version != FORMAT.version) throw Error::VERSION;
  if (h.flags & NO_CHECKSUM) throw Error::MISSING_CHECKSUM;
  if (h.flags != FORMAT.flags) throw Error::FLAGS;
  if (!validSize(h.pageSize)) throw Error::HEADER;
  if (!h.first || h.first > h.last) throw Error::RANGE;
  if (h.first == 1) {
    if (h.preChecksum != 0) throw Error::DATABASE_CHECKSUM;
  } else if (!(h.preChecksum & FLAG)) {
    throw Error::MISSING_CHECKSUM;
  }
}

std::string encodeHeader(const Header& h) {
  std::string bytes = "LTX1";
  append(bytes, h.flags, 4);
  append(bytes, h.pageSize, 4);
  append(bytes, h.pageCount, 4);
  append(bytes, h.first, 8);
  append(bytes, h.last, 8);
  append(bytes, h.timestampMs, 8);
  append(bytes, h.preChecksum, 8);
  bytes.resize(HEADER_SIZE, 0);  // WAL offset, size, salts, node ID and reserved bytes
  return bytes;
}

Header decodeHeader(std::string_view bytes) {
  if (!bytes.starts_with("LTX1")) throw Error::VERSION;
  auto u32 = [&](size_t at) { return uint32_t(number(bytes.substr(at, 4))); };
  auto u64 = [&](size_t at) { return number(bytes.substr(at, 8)); };
  Header h{FORMAT.version, u32(4), u32(8), u32(12), u64(16), u64(24), u64(40),
           std::bit_cast<int64_t>(u64(32))};
  validate(h);
  // Other encoders may supply WAL metadata. Apply the tag's Header.Validate.
  auto offset = u64(48), size = u64(56);
  if ((offset | size) & FLAG) throw Error::HEADER;
  if (!offset && (size || u32(64) || u32(68))) throw Error::HEADER;
  return h;
}

// Count actual pages, never allocate from an unverified database size.
// A snapshot ending on the lock page ends with its predecessor on disk.
struct PageOrder {
  uint32_t size, count;
  bool snapshot;
  uint32_t previous = 0;

  void accept(uint32_t page) {
    if (!page || page > count || page == lockPage(size)) throw Error::PAGE;
    if (page <= previous || (snapshot && page != next())) throw Error::ORDER;
    previous = page;
  }
  void finish() const {
    if (snapshot && next() <= count) throw Error::ORDER;
  }
  uint64_t next() const {
    uint64_t n = uint64_t(previous) + 1;
    return n == lockPage(size) ? n + 1 : n;
  }
};

void validatePost(const Header& h, uint64_t post, uint64_t computed) {
  if (!(post & FLAG)) throw Error::MISSING_CHECKSUM;
  if ((h.first == 1 || h.pageCount == 0) && computed != post) throw Error::DATABASE_CHECKSUM;
}

void varint(std::string& out, uint64_t value) {
  while (value >= 128) {
    out.push_back(static_cast<char>(value | 128));
    value >>= 7;
  }
  out.push_back(static_cast<char>(value));
}

void appendEntry(std::string& out, const Entry& e) {
  varint(out, e.page);
  varint(out, e.offset);
  varint(out, e.length);
}

// Read ahead in bounded ranges, including for a long index of tiny tuples.
// A view lasts until the next take(). Indexed reads have their own end.
struct Input {
  const ReadRange& range;
  uint64_t offset, end;
  std::string buffer;
  size_t used = 0;
  uint64_t readAhead = 64 * 1024;
  std::string split = {};

  std::string_view take(size_t size, Error error) {
    if (size > end - offset) throw error;
    split.clear();
    while (buffer.size() - used < size) {
      // Only a field or compressed page crossing the range boundary
      // needs copying. Release the old range before fetching the next.
      auto left = buffer.size() - used;
      split.append(buffer, used, left);
      offset += left;
      size -= left;
      std::string().swap(buffer);
      used = 0;
      auto request = std::min(readAhead, end - offset);
      buffer = range(offset, request);
      if (buffer.empty() || buffer.size() > request) throw error;
      if (buffer.size() == request) readAhead = std::min<uint64_t>(readAhead * 2, 8 * 1024 * 1024);
    }
    auto bytes = std::string_view(buffer).substr(used, size);
    used += size;
    offset += size;
    if (split.empty()) return bytes;
    split += bytes;
    return split;
  }
};

// The file CRC substitutes the uncompressed page for the block, keeping
// the on-disk page header and compressed length exactly as received.
uint32_t readPageHeader(Input& in, Crc& crc) {
  auto bytes = in.take(PAGE_HEADER, Error::PAGE);
  crc.add(bytes);
  auto page = uint32_t(number(bytes.substr(0, 4)));
  auto flags = number(bytes.substr(4));
  if (!page && !flags) return 0;
  if (!page) throw Error::PAGE;
  if (flags == 0) throw Error::PAGE_ENCODING;  // old per-page LZ4 frame
  if (flags != BLOCK) throw Error::FLAGS;
  return page;
}

// LZ4_decompress_safe can produce a full page for a zero match offset.
// Even a valid file checksum cannot detect that case on a zero page.
// Walk the sequence boundaries only. The library still decodes the data.
void checkMatchOffsets(std::string_view block) {
  auto byte = [&]() -> unsigned char {
    if (block.empty()) throw Error::PAGE;
    auto b = block.front();
    block.remove_prefix(1);
    return b;
  };
  auto length = [&](size_t nibble) {
    if (nibble == 15) {
      unsigned char extra;
      do {
        extra = byte();
        nibble += extra;
      } while (extra == 255);
    }
    return nibble;
  };
  while (!block.empty()) {
    auto token = byte();
    auto literals = length(token >> 4);
    if (literals > block.size()) throw Error::PAGE;
    block.remove_prefix(literals);
    if (block.empty()) return;  // final literals
    auto low = byte();
    auto high = byte();
    if (!low && !high) throw Error::PAGE;
    length(token & 15);
  }
}

std::string readBlock(Input& in, uint32_t size, Crc& crc) {
  auto bytes = in.take(LENGTH_SIZE, Error::PAGE);
  crc.add(bytes);
  auto length = number(bytes);
  if (!length || length > uint64_t(LZ4_compressBound(size))) throw Error::PAGE;
  auto block = in.take(length, Error::PAGE);
  checkMatchOffsets(block);
  std::string page(size, 0);
  if (LZ4_decompress_safe(block.data(), page.data(), int(length), int(size)) != int(size)) {
    throw Error::PAGE;
  }
  crc.add(page);
  return page;
}

// The encoder writes sorted canonical uvarints. Reconstruct each tuple
// from the observed pages, so no index field controls a read or allocation.
void verifyIndex(Input& in, const std::vector<Entry>& index, Crc& crc) {
  auto start = in.offset;
  std::string expected;
  auto compare = [&] {
    auto actual = in.take(expected.size(), Error::INDEX);
    if (actual != expected) throw Error::INDEX;
    crc.add(actual);
    expected.clear();
  };
  for (const auto& entry : index) {
    appendEntry(expected, entry);
    compare();
  }
  varint(expected, 0);
  append(expected, in.offset - start + 1, 8);
  compare();
}

}  // namespace

uint64_t pageChecksum(uint32_t page, std::string_view bytes) {
  Crc crc;
  std::string prefix;
  append(prefix, page, 4);
  crc.add(prefix);
  crc.add(bytes);
  return crc.checksum();
}

uint64_t replacePage(uint64_t database, uint64_t oldChecksum, uint64_t newChecksum) {
  return FLAG | (database ^ oldChecksum ^ newChecksum);
}

uint64_t databaseChecksum(uint32_t pageSize, std::span<const uint64_t> byPage) {
  if (!validSize(pageSize)) throw Error::HEADER;
  uint64_t result = FLAG;
  const auto skip = lockPage(pageSize) - 1;
  for (size_t i = 0; i < byPage.size(); ++i) {
    if (i != skip) result = replacePage(result, 0, byPage[i]);
  }
  return result;
}

namespace {
void scanSidecar(uint32_t size, uint32_t count, const Pages& pages, auto slot) {
  if (!validSize(size)) throw Error::HEADER;
  PageOrder order{size, count, true};
  pages([&](uint32_t n, std::string_view page) {
    order.accept(n);
    if (page.size() != size) throw Error::PAGE;
    if (n == lockPage(size) + 1) slot(0);
    slot(pageChecksum(n, page));
  });
  order.finish();
  if (count == lockPage(size)) slot(0);
}
}  // namespace

bool matches(const Sidecar& cache, uint32_t count, uint64_t checksum, const Pages& verifiedPages) {
  if (!verifiedPages || !validSize(cache.pageSize) || cache.checksums.size() != count) return false;
  if (databaseChecksum(cache.pageSize, cache.checksums) != checksum) return false;
  // XOR cannot distinguish a permutation of page images. Check every slot
  // against this position without materializing a second checksum vector.
  size_t i = 0;
  bool same = true;
  scanSidecar(cache.pageSize, count, verifiedPages, [&](uint64_t value) {
    if (cache.checksums.at(i++) != value) same = false;
  });
  return same;
}

Sidecar buildSidecar(uint32_t size, uint32_t count, const Pages& pages) {
  Sidecar result{size, {}};
  scanSidecar(size, count, pages, [&](uint64_t value) { result.checksums.push_back(value); });
  return result;
}

std::string compressPage(std::string_view page) {
  if (page.size() > 65536 || !validSize(page.size())) throw Error::PAGE;
  std::string out(LZ4_compressBound(page.size()), 0);
  int n = LZ4_compress_default(page.data(), out.data(), int(page.size()), int(out.size()));
  if (!n) throw Error::PAGE;
  // Do not retain the uncompressed capacity for a small block.
  return out.substr(0, n);
}

std::string expandPage(std::string_view block, uint32_t size) {
  if (!validSize(size) || block.size() > size_t(LZ4_compressBound(size))) throw Error::PAGE;
  std::string page(size, 0);
  if (LZ4_decompress_safe(block.data(), page.data(), int(block.size()), int(size)) != int(size))
    throw Error::PAGE;
  return page;
}

void LogSize::put(uint32_t page, uint32_t blockBytes) {
  auto& old = blocks[page];
  bytes -= old;
  old = blockBytes;
  bytes += old;
}

void LogSize::truncate(uint32_t count) {
  while (!blocks.empty() && blocks.rbegin()->first > count) {
    bytes -= blocks.rbegin()->second;
    blocks.erase(std::prev(blocks.end()));
  }
}

bool LogSize::fits(uint64_t limit) const {
  // Header, block prefixes, zero page header, index terminator, index
  // length and two checksums. Only the index tuples vary in width.
  auto fixed = HEADER_SIZE + bytes + blocks.size() * (PAGE_HEADER + LENGTH_SIZE) + PAGE_HEADER + 1 + 24;
  if (fixed > limit) return false;
  // At most 5 + 10 + 5 varint bytes per (page, offset, block length).
  if (blocks.size() <= (limit - fixed) / 20) return true;
  uint64_t offset = HEADER_SIZE;
  std::string tuple;
  for (auto [number, size]: blocks) {
    auto length = PAGE_HEADER + LENGTH_SIZE + size;
    tuple.clear();
    appendEntry(tuple, {number, offset, length});
    fixed += tuple.size();
    if (fixed > limit) return false;
    offset += length;
  }
  return true;
}

Trailer write(const Header& h, uint64_t post, const Pages& pages, const Chunk& chunk) {
  validate(h);
  Crc crc;
  uint64_t offset = 0;
  auto emit = [&](std::string_view bytes) {
    crc.add(bytes);
    chunk(bytes);
    offset += bytes.size();
  };
  emit(encodeHeader(h));
  std::string index;
  std::string compressed(LZ4_compressBound(h.pageSize), 0);
  PageOrder order{h.pageSize, h.pageCount, h.first == 1};
  uint64_t computed = FLAG;
  pages([&](uint32_t n, std::string_view page) {
    order.accept(n);
    if (page.size() != h.pageSize) throw Error::PAGE;
    if (order.snapshot) computed = replacePage(computed, 0, pageChecksum(n, page));

    auto length = LZ4_compress_default(page.data(), compressed.data(), int(h.pageSize), int(compressed.size()));
    if (!length) throw Error::PAGE;
    std::string prefix;
    append(prefix, n, 4);
    append(prefix, BLOCK, 2);
    append(prefix, length, LENGTH_SIZE);
    appendEntry(index, {n, offset, prefix.size() + length});
    emit(prefix);
    crc.add(page);
    chunk(std::string_view(compressed).substr(0, length));
    offset += length;
  });
  order.finish();
  validatePost(h, post, computed);

  emit(std::string(PAGE_HEADER, 0));
  varint(index, 0);
  // Even for a very large snapshot, the sink need not accept the index
  // in one piece. Only compact tuples survive between pages.
  for (std::string_view rest = index; !rest.empty();) {
    auto part = rest.substr(0, 65536);
    emit(part);
    rest.remove_prefix(part.size());
  }
  std::string tail;
  append(tail, index.size(), 8);
  append(tail, post, 8);
  emit(tail);
  tail.clear();
  append(tail, crc.checksum(), 8);
  chunk(tail);
  return {post, crc.checksum()};
}

Metadata read(uint64_t size, const ReadRange& range, const Page& output) {
  Input in{range, 0, size, {}};
  Crc crc;
  auto bytes = in.take(HEADER_SIZE, Error::HEADER);
  crc.add(bytes);
  auto h = decodeHeader(bytes);
  PageOrder order{h.pageSize, h.pageCount, h.first == 1};
  uint64_t computed = FLAG;
  std::vector<Entry> index;
  for (;;) {
    auto offset = in.offset;
    auto n = readPageHeader(in, crc);
    if (!n) break;
    order.accept(n);
    auto page = readBlock(in, h.pageSize, crc);
    if (order.snapshot) computed = replacePage(computed, 0, pageChecksum(n, page));
    index.push_back({n, offset, in.offset - offset});
    output(n, page);
  }
  order.finish();
  verifyIndex(in, index, crc);
  auto post = in.take(8, Error::FILE_CHECKSUM);
  crc.add(post);
  auto checksum = number(post);
  auto file = number(in.take(8, Error::FILE_CHECKSUM));
  if (in.offset != size || crc.checksum() != file) throw Error::FILE_CHECKSUM;
  validatePost(h, checksum, computed);
  return {h, std::move(index), {checksum, file}};
}

void readPage(const Header& h, const Entry& e, const ReadRange& range, const Page& output) {
  validate(h);
  if (e.offset < HEADER_SIZE || e.length > UINT64_MAX - e.offset ||
      e.length > PAGE_HEADER + LENGTH_SIZE + LZ4_compressBound(h.pageSize)) throw Error::INDEX;
  Input in{range, e.offset, e.offset + e.length, {}};
  Crc crc;
  auto n = readPageHeader(in, crc);
  if (!n || n != e.page || n > h.pageCount || n == lockPage(h.pageSize)) throw Error::INDEX;
  auto page = readBlock(in, h.pageSize, crc);
  if (in.offset != in.end) throw Error::INDEX;
  output(n, page);
}

std::optional<Error> checkContiguous(std::span<const Metadata> files) {
  const Metadata* prev = nullptr;
  for (const auto& file : files) {
    const auto& h = file.header;
    if (!h.first || h.first > h.last) return Error::RANGE;
    if (prev) {
      if (prev->header.last != h.first - 1) return Error::RANGE;
      if (prev->trailer.postChecksum != h.preChecksum) return Error::DATABASE_CHECKSUM;
    }
    prev = &file;
  }
  return std::nullopt;
}

const Codec& codec() {
  struct Pinned final: Codec {
    Format outputFormat() const override { return FORMAT; }
    Metadata read(uint64_t size, const ReadRange& source, const Page& page) const override {
      return ltx::read(size, source, page);
    }
    Trailer write(const Header& h, uint64_t post, const Pages& pages, const Chunk& sink) const override {
      return ltx::write(h, post, pages, sink);
    }
  };
  static const Pinned instance;
  return instance;
}

const Checksums& checksums() {
  struct Pinned final: Checksums {
    uint64_t pageChecksum(uint32_t n, std::string_view page) const override {
      return ltx::pageChecksum(n, page);
    }
    uint64_t databaseChecksum(uint32_t size, std::span<const uint64_t> pages) const override {
      return ltx::databaseChecksum(size, pages);
    }
    uint64_t replacePage(uint64_t db, uint64_t oldSum, uint64_t newSum) const override {
      return ltx::replacePage(db, oldSum, newSum);
    }
  };
  static const Pinned instance;
  return instance;
}

}  // namespace coworkerd::data::ltx
