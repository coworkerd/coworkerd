#include "ltx.h"

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <source_location>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd::data::ltx;
namespace fs = std::filesystem;

constexpr uint64_t FLAG = uint64_t{1} << 63;
using Images = std::vector<std::pair<uint32_t, std::string>>;

void check(bool ok, std::source_location location = std::source_location::current()) {
  if (!ok) throw std::runtime_error("LTX test failed at line " + std::to_string(location.line()));
}

void refuses(Error expected, auto run, std::source_location location = std::source_location::current()) {
  try {
    run();
  } catch (Error error) {
    check(error == expected, location);
    return;
  }
  check(false, location);
}

Pages supply(const Images& images) {
  return [&](const Page& send) {
    for (const auto& [n, bytes] : images) send(n, bytes);
  };
}

const Page discard = [](uint32_t, std::string_view) {};

ReadRange source(const std::string& file) {
  return [&](uint64_t at, uint64_t size) {
    check(size && at <= file.size() && size <= file.size() - at);
    return file.substr(at, std::min<uint64_t>(size, 17));
  };
}

Metadata decode(const std::string& file, const Page& page = discard) {
  return codec().read(file.size(), source(file), page);
}

std::string encode(const Header& h, uint64_t post, const Images& images) {
  std::string file;
  auto trailer = codec().write(h, post, supply(images), [&](auto chunk) { file += chunk; });
  auto result = decode(file).trailer;
  check(result.postChecksum == post && trailer.postChecksum == post && result.fileChecksum == trailer.fileChecksum);
  return file;
}

std::string load(const fs::path& path) {
  std::ifstream in(path, std::ios::binary);
  check(in.good());
  return {std::istreambuf_iterator<char>(in), {}};
}

struct Sample {
  std::string name;
  Header header;
  Trailer trailer;
  Images pages;
};

const Sample snapshot{"snapshot", {3, 0, 512, 2, 1, 1, 0, 1700000000123},
    {0xad2dffe333333333, 0x80c44f7291f53ffd}, {{1, std::string(512, 'A')}, {2, std::string(512, 'B')}}};

std::string literals() {
  std::string page(512, 0);
  for (size_t i = 0; i < page.size(); ++i) page[i] = static_cast<char>((i * i) >> 3);
  return page;
}

const Sample logFile{"log", {3, 0, 512, 2, 2, 3, 0xad2dffe333333333, 1700000001123},
    {0xdaae75b17a6d5ba6, 0xb6782c5c1df14c12}, {{2, literals()}}};

const Sample boundary{"lock", {3, 0, 65536, 16386, 7, 7, 0xfa5e2a4dfdf12cb0, 1700000007123},
    {0x951761a9bf74c5ca, 0xae9395f4d4749187}, {{16384, std::string(65536, 'L')}, {16386, std::string(65536, 'R')}}};

void verify(const std::string& file, const Sample& sample, bool reference) {
  Images actual;
  auto meta = decode(file, [&](uint32_t n, auto page) { actual.emplace_back(n, page); });
  check(actual == sample.pages);
  auto h = meta.header, expected = sample.header;
  check(h.version == expected.version && h.flags == expected.flags && h.pageSize == expected.pageSize);
  check(h.pageCount == expected.pageCount && h.first == expected.first && h.last == expected.last);
  check(h.preChecksum == expected.preChecksum && h.timestampMs == expected.timestampMs);
  check(meta.trailer.postChecksum == sample.trailer.postChecksum);
  if (reference) check(meta.trailer.fileChecksum == sample.trailer.fileChecksum);
  check(file.substr(48, 52) == std::string(52, 0));

  Images indexed;
  for (auto e : meta.index) {
    uint64_t next = e.offset;
    readPage(h, e, [&](uint64_t at, uint64_t length) {
      check(at == next && at + length <= e.offset + e.length);
      auto part = source(file)(at, length);
      next += part.size();
      return part;
    }, [&](auto n, auto page) { indexed.emplace_back(n, page); });
    check(next == e.offset + e.length);
  }
  check(indexed == sample.pages);
}

void interop(const fs::path& samples, const fs::path& out) {
  auto format = codec().outputFormat();
  check(format.version == 3 && format.flags == 0);
  fs::create_directories(out);
  for (auto sample : {&snapshot, &logFile, &boundary}) {
    auto name = sample->name + ".ltx";
    verify(load(samples / name), *sample, true);
    auto writeAgain = [&] { return encode(sample->header, sample->trailer.postChecksum, sample->pages); };
    auto file = writeAgain();
    check(file == writeAgain());
    verify(file, *sample, false);
    std::ofstream stream(out / name, std::ios::binary);
    stream << file;
    stream.close();
    check(stream.good());
  }
}

void sidecars() {
  auto rebuild = [](const Images& images) { return buildSidecar(512, images.size(), supply(images)); };
  auto full = rebuild(snapshot.pages);
  const auto& sums = checksums();
  check(sums.databaseChecksum(512, {}) == FLAG);
  auto before = snapshot.trailer.postChecksum;
  check(matches(full, 2, before, supply(snapshot.pages)));
  check(!matches(full, 2, before));
  check(sums.databaseChecksum(512, full.checksums) == before);
  auto changed = sums.pageChecksum(2, literals());
  check(sums.replacePage(before, full.checksums[1], changed) == logFile.trailer.postChecksum);
  auto one = sums.replacePage(before, full.checksums[1], 0);
  check(one == sums.replacePage(0, 0, full.checksums[0]));
  check(sums.replacePage(one, full.checksums[0], 0) == FLAG);
  Images shortened{snapshot.pages.front()};
  check(matches(rebuild(shortened), 1, one, supply(shortened)));

  auto stale = full, truncated = full, unflagged = full;
  stale.checksums[1] = changed;
  truncated.checksums.pop_back();
  unflagged.checksums[1] &= ~FLAG;
  for (auto cache : {Sidecar{}, stale, truncated, unflagged}) {
    check(!matches(cache, 2, before, supply(snapshot.pages)));
    cache = rebuild(snapshot.pages);
    check(matches(cache, 2, before, supply(snapshot.pages)) && cache.checksums == full.checksums);
  }
  check(!matches(full, 1, before, supply(snapshot.pages)) && !matches({0, {}}, 0, FLAG, supply({})));
  check(!matches(full, 2, before ^ 1, supply(snapshot.pages)));

  // The database and its position advance from H,A,B to H,B,A. The
  // aggregate is unchanged, even if the cache still describes H,A,B.
  auto images = [](std::string_view data) {
    Images result;
    for (char c : data) result.emplace_back(result.size() + 1, std::string(512, c));
    return result;
  };
  auto saved = rebuild(images("HAB"));
  auto current = images("HBA");
  auto verified = rebuild(current);
  auto aggregate = databaseChecksum(512, verified.checksums);
  check(aggregate == databaseChecksum(512, saved.checksums));
  auto replacement = pageChecksum(2, std::string(512, 'C'));
  check(replacePage(aggregate, saved.checksums[1], replacement) == 0xab57edddcefbb222);
  auto expected = databaseChecksum(512, rebuild(images("HCA")).checksums);
  check(expected == 0x86a80eeefdc88111);

  auto persisted = saved;
  auto restart = [&] {
    check(!matches(persisted, 3, aggregate));
    check(!matches(persisted, 3, aggregate, supply(current)));
    persisted = rebuild(current);
    check(matches(persisted, 3, aggregate, supply(current)));
    check(replacePage(aggregate, persisted.checksums[1], replacement) == expected);
  };
  restart();          // Stop after saving the position, before replacing the cache.
  persisted = saved;  // An old write arrives after the rebuilt cache was saved.
  restart();
  // A matching last slot or a matching prefix is insufficient evidence.
  check(!matches(rebuild(images("BHA")), 3, aggregate, supply(current)));
  refuses(Error::ORDER, [&] { matches(persisted, 3, aggregate, supply(images("HB"))); });
  refuses(Error::ORDER, [&] { buildSidecar(512, 3, supply(snapshot.pages)); });
  refuses(Error::PAGE, [&] { buildSidecar(512, 1, supply({{1, "short"}})); });

  // The large log changes just the two neighbours of the lock page.
  // With the same zero image the page CRC is affine in the page number.
  // There are an odd number of non-lock pages and (1 xor ... xor 16384)
  // xor 16386 == 2, so one page also checks the full Go pre-checksum.
  check(boundary.header.preChecksum == pageChecksum(2, std::string(65536, 0)));
  uint64_t post = boundary.header.preChecksum;
  std::string zero(65536, 0);
  for (const auto& [n, bytes] : boundary.pages) {
    post = replacePage(post, pageChecksum(n, zero), pageChecksum(n, bytes));
  }
  check(post == boundary.trailer.postChecksum);
  std::vector<uint64_t> pages(16386, FLAG);
  pages[16383] ^= 1;
  pages[16384] ^= 2;
  pages[16385] ^= 4;
  check(databaseChecksum(65536, pages) == (FLAG | 5));
}

// Stream a full snapshot ending on the lock page, then one just beyond it.
// Keep a single input page and the compressed file, never a GiB of images.
void lockSnapshots() {
  constexpr uint32_t lock = 16385;
  std::string zeros(65536, 0);
  for (uint32_t count : {lock, lock + 1}) {
    Header h{3, 0, 65536, count, 1, 7, 0, 0};
    Pages pages = [&](const Page& send) {
      for (uint32_t n = 1; n <= count; ++n) if (n != lock) send(n, zeros);
    };
    auto cache = buildSidecar(h.pageSize, count, pages);
    check(cache.checksums.size() == count && cache.checksums[lock - 1] == 0);
    check(cache.checksums[lock - 2] == pageChecksum(lock - 1, zeros));
    if (count > lock) check(cache.checksums[lock] == pageChecksum(lock + 1, zeros));

    // The Go sample starts just past the hole. Remove its last zero page
    // for the first case, independently of the sidecar and the writer.
    auto post = boundary.header.preChecksum;
    if (count == lock) post = FLAG | (post ^ pageChecksum(lock + 1, zeros));
    check(databaseChecksum(h.pageSize, cache.checksums) == post);
    std::string file;
    auto trailer = write(h, post, pages, [&](auto chunk) { file += chunk; });
    uint32_t next = 1;
    auto meta = read(file.size(), [&](auto at, auto length) { return file.substr(at, length); },
        [&](uint32_t n, auto page) {
      if (next == lock) ++next;
      check(n == next++ && page == zeros);
    });
    check(next == (count == lock ? lock : count + 1));
    check(meta.index.size() == count - 1 && meta.header.pageCount == count);
    check(meta.trailer.postChecksum == post && meta.trailer.fileChecksum == trailer.fileChecksum);
  }
}

void chains(const fs::path& samples) {
  auto first = decode(load(samples / "snapshot.ltx"));
  auto second = decode(load(samples / "log.ltx"));
  Header h{3, 0, 512, 2, 4, 5, second.trailer.postChecksum, 1700000002123};
  auto third = decode(encode(h, first.trailer.postChecksum, snapshot.pages));
  std::array chain{first, second, third};
  std::array order{0, 1, 2};
  do {
    std::array files{chain[order[0]], chain[order[1]], chain[order[2]]};
    if (std::is_sorted(order.begin(), order.end())) check(!checkContiguous(files));
    else check(checkContiguous(files) == Error::RANGE);
  } while (std::next_permutation(order.begin(), order.end()));
  for (size_t i : {1, 2}) {
    auto files = chain;
    ++files[i].header.first;
    check(checkContiguous(files) == Error::RANGE);
    files = chain;
    ++files[i - 1].header.last;  // overlap without changing a log into a snapshot
    check(checkContiguous(files) == Error::RANGE);
    files = chain;
    files[i].header.preChecksum ^= 1;
    check(checkContiguous(files) == Error::DATABASE_CHECKSUM);
  }
  check(!checkContiguous({}));
  first.header.last = UINT64_MAX;
  second.header.first = 0;
  check(checkContiguous(std::array{first, second}) == Error::RANGE);
  first.header.last = 0;
  check(checkContiguous(std::array{first}) == Error::RANGE);
}

// Recompute the file CRC after changing only a reference post-checksum,
// so the reader must distinguish a sound file from a wrong database.
void reseal(std::string& file, const Images& images) {
  auto fileSize = file.size();
  size_t offset = 100;
  std::string logical = file.substr(4, offset - 4);
  for (const auto& [n, bytes] : images) {
    logical += file.substr(offset, 10);
    logical += bytes;
    uint32_t length = 0;
    for (unsigned char b : file.substr(offset + 6, 4)) length = (length << 8) | b;
    offset += 10 + length;
  }
  logical += file.substr(offset, fileSize - offset - 8);
  auto crc = pageChecksum(0x4c545831, logical);  // big-endian "LTX1" + remaining logical bytes
  for (size_t i = 0; i < 8; ++i) file[fileSize - 1 - i] = static_cast<char>(crc >> (8 * i));
}

void corruptions(const fs::path& samples) {
  auto file = load(samples / "snapshot.ltx");
  auto meta = decode(file);
  auto flip = [&](size_t at, Error error) {
    auto bad = file;
    bad.at(at) ^= 1;
    refuses(error, [&] { decode(bad); });
  };
  flip(3, Error::VERSION);
  flip(7, Error::FLAGS);
  flip(11, Error::HEADER);
  flip(23, Error::RANGE);
  flip(47, Error::DATABASE_CHECKSUM);
  flip(63, Error::HEADER);  // WAL size without an offset
  flip(105, Error::PAGE_ENCODING);
  flip(104, Error::FLAGS);
  flip(106, Error::PAGE);
  flip(111, Error::FILE_CHECKSUM);
  flip(meta.index.back().offset + 3, Error::PAGE);
  size_t index = meta.index.back().offset + meta.index.back().length + 6;
  for (auto at : {index, index + 1, index + 2, file.size() - 25, file.size() - 17}) flip(at, Error::INDEX);
  flip(file.size() - 9, Error::FILE_CHECKSUM);
  flip(file.size() - 1, Error::FILE_CHECKSUM);
  refuses(Error::FILE_CHECKSUM, [&] { decode(file + "extra"); });

  auto bad = file;
  bad[10] = 1;  // 256
  refuses(Error::HEADER, [&] { decode(bad); });
  bad[10] = 0;
  bad[9] = 2;  // 131072
  refuses(Error::HEADER, [&] { decode(bad); });
  bad = file;
  bad[40] = char(128);  // the empty post-checksum is not the initial pre-checksum
  refuses(Error::DATABASE_CHECKSUM, [&] { decode(bad); });
  bad = file;
  bad[55] = 1;
  bad[56] = char(128);  // negative WAL size with a positive offset
  refuses(Error::HEADER, [&] { decode(bad); });
  flip(67, Error::HEADER);
  flip(71, Error::HEADER);
  bad = file;
  bad[10] = 4;  // valid page size, but the block only decodes to 512 bytes
  refuses(Error::PAGE, [&] { decode(bad); });
  bad = file;
  bad[103] = 0;  // page zero with nonzero flags cannot end the page stream
  refuses(Error::PAGE, [&] { decode(bad); });
  bad = file;
  bad[106] = 1;
  refuses(Error::PAGE, [&] {
    // The declared block is larger than the maximum encoding of one page.
    // The source must never be asked to fetch its payload.
    read(UINT64_MAX, [&](uint64_t at, uint64_t) {
      check(at == 0);
      return bad.substr(0, 110);
    }, discard);
  });
  bad = file;
  bad[7] = 2;
  refuses(Error::MISSING_CHECKSUM, [&] { decode(bad); });
  bad = file;
  bad[48] = char(128);
  refuses(Error::HEADER, [&] { decode(bad); });
  bad = file;
  bad[15] = 3;
  refuses(Error::ORDER, [&] { decode(bad); });
  bad = file;
  bad[meta.index.back().offset + 3] = 1;
  refuses(Error::ORDER, [&] { decode(bad); });
  bad = file;
  reseal(bad, snapshot.pages);
  check(bad == file);
  bad[bad.size() - 9] ^= 1;
  reseal(bad, snapshot.pages);
  refuses(Error::DATABASE_CHECKSUM, [&] { decode(bad); });

  // An incremental log has no snapshot-sequence check to mask a repeated page.
  auto pair = encode(logFile.header, snapshot.trailer.postChecksum, snapshot.pages);
  auto second = decode(pair).index.back();
  bad = pair;
  bad[103] = 2;
  refuses(Error::ORDER, [&] { decode(bad); });
  bad = pair;
  bad[second.offset + 3] = 3;
  refuses(Error::PAGE, [&] { decode(bad); });

  auto log = load(samples / "log.ltx");
  bad = log;
  bad[40] &= 127;
  refuses(Error::MISSING_CHECKSUM, [&] { decode(bad); });
  bad = log;
  bad[bad.size() - 16] &= 127;
  reseal(bad, logFile.pages);
  refuses(Error::MISSING_CHECKSUM, [&] { decode(bad); });
  // Flip a literal in a valid LZ4 block. Decompression still succeeds and
  // delivers the wrong bytes. Only the logical file CRC detects this in a log.
  log[113] ^= 1;
  std::string wrong;
  refuses(Error::FILE_CHECKSUM, [&] { decode(log, [&](auto, auto bytes) { wrong = bytes; }); });
  auto expected = literals();
  expected[0] ^= 1;
  check(wrong == expected);

  // LZ4 can still return all zeros with this forbidden zero match offset.
  std::string zeros(512, 0);
  Header h{3, 0, 512, 1, 1, 1, 0, 0};
  auto zeroFile = encode(h, pageChecksum(1, zeros), {{1, zeros}});
  auto zeroEntry = decode(zeroFile).index.front();
  check(zeroFile.at(112) == 1 && zeroFile.at(113) == 0);
  zeroFile[112] = 0;
  refuses(Error::PAGE, [&] { decode(zeroFile); });
  refuses(Error::PAGE, [&] { readPage(h, zeroEntry, source(zeroFile), discard); });

  // In the Go snapshot the first extended match has already produced
  // enough 'A' bytes for the second offset to be 256 instead of 2.
  bad = file;
  check(bad.at(117) == 2 && bad.at(118) == 0);
  bad[117] = 0;
  bad[118] = 1;
  verify(bad, snapshot, true);
  bad[118] = 0;
  refuses(Error::PAGE, [&] { decode(bad); });
  refuses(Error::PAGE, [&] { readPage(meta.header, meta.index.front(), source(bad), discard); });

  auto entry = meta.index.front();
  auto rejectEntry = [&](Entry e) {
    refuses(Error::INDEX, [&] { readPage(meta.header, e, source(file), discard); });
  };
  rejectEntry({2, entry.offset, entry.length});
  rejectEntry({1, entry.offset, entry.length + 1});
  rejectEntry({1, UINT64_MAX, entry.length});
  rejectEntry({1, 0, entry.length});
  rejectEntry({1, entry.offset, 65536});
  refuses(Error::PAGE, [&] {
    readPage(meta.header, {1, entry.offset, entry.length - 1}, source(file), discard);
  });

  for (size_t size = 0; size < file.size(); ++size) {
    try {
      read(size, source(file), discard);
      check(false);
    } catch (Error) {}
  }
  refuses(Error::HEADER, [&] { read(file.size(), [](auto, auto) { return std::string{}; }, discard); });
  refuses(Error::HEADER, [&] { read(file.size(), [&](auto, auto) { return file + "x"; }, discard); });
}

void writerRules() {
  auto h = snapshot.header;
  auto post = snapshot.trailer.postChecksum;
  auto reject = [&](Error error, Header header, uint64_t checksum, const Images& images) {
    refuses(error, [&] { write(header, checksum, supply(images), [](auto) {}); });
  };
  reject(Error::ORDER, h, post, {snapshot.pages.front()});
  reject(Error::ORDER, h, post, {snapshot.pages.back()});
  reject(Error::ORDER, logFile.header, post, {snapshot.pages.back(), snapshot.pages.front()});
  reject(Error::ORDER, logFile.header, post, {snapshot.pages.back(), snapshot.pages.back()});
  reject(Error::PAGE, logFile.header, post, {{3, std::string(512, 0)}});
  reject(Error::PAGE, h, post, {{1, "short"}});
  reject(Error::PAGE, h, post, {{0, std::string(512, 0)}});
  reject(Error::PAGE, boundary.header, post, {{16385, std::string(65536, 0)}});
  reject(Error::DATABASE_CHECKSUM, h, post ^ 1, snapshot.pages);
  reject(Error::MISSING_CHECKSUM, h, 0, snapshot.pages);
  h.flags = 1;
  reject(Error::FLAGS, h, post, snapshot.pages);
  h.flags = 2;
  reject(Error::MISSING_CHECKSUM, h, post, snapshot.pages);
  h.flags = 0;
  h.version = 1;
  reject(Error::VERSION, h, post, snapshot.pages);
  h = logFile.header;
  h.first = 4;
  reject(Error::RANGE, h, post, {});
  h = logFile.header;
  h.pageCount = 0;
  reject(Error::DATABASE_CHECKSUM, h, post, {});
  auto empty = encode(h, FLAG, {});
  check(decode(empty).index.empty());
  empty[empty.size() - 9] = 1;
  reseal(empty, {});
  refuses(Error::DATABASE_CHECKSUM, [&] { decode(empty); });
}

// Decode the stored tuples independently of the codec. Metadata::index
// contains the observed block positions, which alone cannot test the bytes.
void storedIndex(std::string_view file, uint32_t count) {
  auto bigEndian = [&](size_t at, size_t width) {
    uint64_t value = 0;
    for (size_t i = 0; i < width; ++i) value = value * 256 + uint8_t(file.at(at + i));
    return value;
  };
  size_t end = file.size() - 24;
  auto size = bigEndian(end, 8);
  check(size > 65536 && size < end);
  size_t index = end - size;
  size_t at = index;
  auto uvarint = [&] {
    uint64_t value = 0;
    for (unsigned shift = 0; shift <= 63 && at < end; shift += 7) {
      auto byte = uint8_t(file[at++]);
      check(shift != 63 || byte <= 1);
      check(shift == 0 || byte != 0);  // no redundant high group
      value |= uint64_t(byte & 127) << shift;
      if (byte < 128) return value;
    }
    throw std::runtime_error("invalid stored LTX varint");
  };
  size_t block = 100;
  for (uint32_t n = 1; n <= count; ++n) {
    auto length = 10 + bigEndian(block + 6, 4);
    check(bigEndian(block, 4) == n && uvarint() == n);
    check(uvarint() == block && uvarint() == length);
    block += length;
  }
  check(block + 6 == index && bigEndian(block, 6) == 0);
  check(uvarint() == 0 && at == end);
}

void streaming() {
  std::string page(65536, 0);
  uint32_t state = 1;
  for (auto& byte : page) {
    state ^= state << 13;
    state ^= state >> 17;
    state ^= state << 5;
    byte = static_cast<char>(state);
  }
  // One incompressible page repeated in independent blocks gives a
  // sequential file just over 64 MiB without a second copy of the image.
  Header h{3, 0, 65536, 1024, 1, UINT64_MAX, 0, -123};
  uint64_t post = FLAG;
  for (uint32_t n = 1; n <= h.pageCount; ++n) post = replacePage(post, 0, pageChecksum(n, page));
  std::string file;
  file.reserve(66000 * h.pageCount);
  write(h, post, [&](const Page& send) {
    for (uint32_t n = 1; n <= h.pageCount; ++n) {
      size_t before = file.size();
      send(n, page);
      check(file.size() > before);
    }
  }, [&](auto part) {
    check(part.size() <= 66000);
    file += part;
  });
  check(file.size() >= (64u << 20));
  uint64_t consumed = 0;
  size_t requests = 0;
  uint32_t count = 0;
  auto result = read(file.size(), [&](uint64_t at, uint64_t length) {
    check(at == consumed && length && length <= (8u << 20) && length <= file.size() - at);
    if (!at) check(length == 65536);
    ++requests;
    consumed += length;
    return file.substr(at, length);
  }, [&](uint32_t n, auto bytes) {
    check(n == ++count && bytes == page);
    if (n == 1) check(consumed < file.size());
  });
  std::cout << file.size() << " bytes in " << requests << " sequential ranges\n";
  check(consumed == file.size() && requests <= 15);
  check(count == h.pageCount && result.header.timestampMs == -123 && result.header.last == UINT64_MAX);

  // Make the index alone larger than a range. Only one input page is live.
  h = {3, 0, 512, 14000, 2, 2, FLAG, 0};
  page.assign(512, 'a');
  post = FLAG;
  for (uint32_t n = 1; n <= h.pageCount; ++n) post = replacePage(post, 0, pageChecksum(n, page));
  h.preChecksum = post;
  file.clear();
  write(h, post, [&](const Page& send) {
    for (uint32_t n = 1; n <= h.pageCount; ++n) send(n, page);
  }, [&](auto part) {
    check(part.size() <= 65536);
    file += part;
  });
  storedIndex(file, h.pageCount);

  // Interleave two live reads at the last page, when both indexes are
  // populated. Measure retained entry capacity, excluding the input fixture.
  ReadRange range = [&](auto at, auto length) { return file.substr(at, length); };
  Metadata second{};
  auto first = read(file.size(), range, [&](uint32_t n, auto) {
    if (n == h.pageCount) second = read(file.size(), range, discard);
  });
  check(first.index.size() == h.pageCount && second.index.size() == h.pageCount);
  auto one = first.index.capacity() * sizeof(Entry);
  auto both = one + second.index.capacity() * sizeof(Entry);
  check(both >= one + h.pageCount * sizeof(Entry));
  std::cout << h.pageCount << " pages, retained index bytes for one and two reads "
            << one << " " << both << '\n';
}

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc == 2 && std::string_view(argv[1]) == "lock") {
      lockSnapshots();
      return 0;
    }
    check(argc == 3);
    interop(argv[1], argv[2]);
    sidecars();
    chains(argv[1]);
    corruptions(argv[1]);
    writerRules();
    streaming();
    return 0;
  } catch (Error error) {
    std::cerr << "Unexpected LTX error " << int(error) << '\n';
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
  }
  return 1;
}
