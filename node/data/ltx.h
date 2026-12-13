#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// docs/durable-data-format.md §§3, 8, 9.1. Stream one file at a time.
// A snapshot covers [1, last] and includes every page except the lock page.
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

// A reader reports Error on unsupported versions/flags, malformed pages or
// index, missing checksums or a bad trailer. Stage output until verification.
// Writers emit pages in ascending order, once each, with deterministic header
// fields. Reference files and independent readers check both directions.
Metadata read(uint64_t size, const ReadRange&, const Page&);
void readPage(const Header&, const Entry&, const ReadRange&, const Page&);
Trailer write(const Header&, uint64_t postChecksum, const Pages&, const Chunk&);
std::optional<Error> checkContiguous(std::span<const Metadata> files);

uint64_t pageChecksum(uint32_t number, std::string_view page);
uint64_t databaseChecksum(uint32_t pageSize, std::span<const uint64_t> byPage);
uint64_t replacePage(uint64_t database, uint64_t oldChecksum, uint64_t newChecksum);

// The sidecar is a cache. Check its size and aggregate against the chain,
// rebuilding missing or stale entries from pages (including after truncation).
struct Sidecar {
  uint32_t pageSize;
  std::vector<uint64_t> checksums;
};
bool matches(const Sidecar&, uint32_t pageCount, uint64_t checksum);
Sidecar buildSidecar(uint32_t pageSize, uint32_t pageCount, const Pages&);

}  // namespace coworkerd::data::ltx
