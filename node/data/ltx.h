#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// docs/durable-data-format.md §§3, 8, 9.1. Stream one file at a time.
// A snapshot covers [1, last] and includes every page except the lock page.
// v0.5.2 requires a zero pre-checksum at commit 1. A database emptied
// by a commit instead has a post-checksum of 1 << 63.
// The term lives in the key. The header time is the last commit's wall time.
namespace coworkerd::data::ltx {

struct Header {
  uint32_t version, flags, pageSize, pageCount;
  uint64_t first, last, preChecksum;
  int64_t timestampMs;
};
struct Trailer {
  uint64_t postChecksum, fileChecksum;
};
struct Entry {
  uint32_t page;
  uint64_t offset, length;
};
struct Metadata {
  Header header;
  std::vector<Entry> index;
  Trailer trailer;
};

enum class Error { VERSION, FLAGS, PAGE_ENCODING, HEADER, ORDER, PAGE, INDEX, FILE_CHECKSUM,
                   DATABASE_CHECKSUM, RANGE, MISSING_CHECKSUM };

// Fakes supply a byte array or short ranges, collect chunks, and record page
// order. Page and chunk views expire when their callback returns.
using ReadRange = std::function<std::string(uint64_t offset, uint64_t size)>;
using Chunk = std::function<void(std::string_view)>;
using Page = std::function<void(uint32_t number, std::string_view bytes)>;
using Pages = std::function<void(const Page&)>;

// Format failures throw Error. PAGE_ENCODING identifies legacy LZ4 frames.
// A range can return fewer bytes than requested but must make progress.
// Stage output until the whole read or write succeeds. readPage checks just
// one entry from a verified index and needs the same immutable byte source.
// Writers emit pages in ascending order, once each, with deterministic header
// fields. Reference files and independent readers check both directions.
Metadata read(uint64_t size, const ReadRange&, const Page&);
void readPage(const Header&, const Entry&, const ReadRange&, const Page&);
Trailer write(const Header&, uint64_t postChecksum, const Pages&, const Chunk&);
std::optional<Error> checkContiguous(std::span<const Metadata> files);

// Preflight a retained small log without holding the image. Keep only
// block lengths during selection, then buffer the winning blocks of one
// request. The normal writer still computes and checks both checksums.
std::string compressPage(std::string_view page);
std::string expandPage(std::string_view block, uint32_t pageSize);
class LogSize {
public:
  void put(uint32_t page, uint32_t blockBytes);
  void truncate(uint32_t pageCount);
  bool fits(uint64_t limit) const;
  bool contains(uint32_t page) const { return blocks.contains(page); }
  size_t pageCount() const { return blocks.size(); }
private:
  std::map<uint32_t, uint32_t> blocks;
  uint64_t bytes = 0;
};

uint64_t pageChecksum(uint32_t number, std::string_view page);
uint64_t databaseChecksum(uint32_t pageSize, std::span<const uint64_t> byPage);
// Use zero for the absent image when adding or dropping a page.
uint64_t replacePage(uint64_t database, uint64_t oldChecksum, uint64_t newChecksum);

// Injectable counterparts for users of the format. The codec supplies the
// pinned version and flags. A caller supplies the page size, final page
// count, inclusive commit range, first pre-checksum and last wall time.
struct Format {
  uint32_t version, flags;
};
class Codec {
public:
  virtual ~Codec() = default;
  virtual bool logFits(const LogSize& size, uint32_t pageSize, uint64_t limit) const {
    return size.fits(limit);
  }
  virtual Format outputFormat() const = 0;
  virtual Metadata read(uint64_t size, const ReadRange&, const Page&) const = 0;
  virtual Trailer write(const Header&, uint64_t postChecksum, const Pages&, const Chunk&) const = 0;
};
class Checksums {
public:
  virtual ~Checksums() = default;
  virtual uint64_t pageChecksum(uint32_t number, std::string_view page) const = 0;
  virtual uint64_t databaseChecksum(uint32_t pageSize, std::span<const uint64_t> byPage) const = 0;
  virtual uint64_t replacePage(uint64_t database, uint64_t oldChecksum, uint64_t newChecksum) const = 0;
};

// Stateless implementations of the injectable interfaces, valid for the process.
const Codec& codec();
const Checksums& checksums();

// A cache and the verified database can have the same aggregate even after
// a page swap. Supply pages pinned to the verified recovery position. With
// no such evidence matches declines reuse. Rebuild from that position.
struct Sidecar {
  uint32_t pageSize;
  std::vector<uint64_t> checksums;  // page n at n-1, lock page excluded from the aggregate
};
bool matches(const Sidecar&, uint32_t pageCount, uint64_t checksum, const Pages& verifiedPages = {});
Sidecar buildSidecar(uint32_t pageSize, uint32_t pageCount, const Pages&);

}  // namespace coworkerd::data::ltx
