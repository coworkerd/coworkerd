#include "restore.h"

#include <algorithm>
#include <array>
#include <bit>
#include <map>
#include <openssl/evp.h>
#include <set>
#include <stdexcept>

namespace coworkerd::data {

struct RestoreImageDigest::State {
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> hash{EVP_MD_CTX_new(), EVP_MD_CTX_free};
  uint32_t size, count, lock;
  uint64_t next = 1;

  State(uint32_t pageSize, uint32_t pageCount)
      : size(pageSize), count(pageCount), lock(0x40000000u / size + 1) {
    if (!hash || EVP_DigestInit_ex(hash.get(), EVP_sha256(), nullptr) != 1)
      throw std::runtime_error("cannot start restore digest");
    integer(size);
    integer(count);
  }
  void add(const void* data, size_t bytes) {
    if (EVP_DigestUpdate(hash.get(), data, bytes) != 1)
      throw std::runtime_error("cannot update restore digest");
  }
  void integer(uint32_t n) {
    const uint8_t bytes[]{uint8_t(n >> 24), uint8_t(n >> 16), uint8_t(n >> 8), uint8_t(n)};
    add(bytes, sizeof(bytes));
  }
};

RestoreImageDigest::RestoreImageDigest() = default;
RestoreImageDigest::~RestoreImageDigest() = default;

void RestoreImageDigest::begin(uint32_t pageSize, uint32_t pageCount) {
  if (state || pageSize < 512 || pageSize > 65536 || !std::has_single_bit(pageSize))
    throw std::invalid_argument("invalid restore image header");
  state = std::make_unique<State>(pageSize, pageCount);
}

void RestoreImageDigest::page(uint32_t number, std::string_view bytes) {
  if (!state || !state->hash || number != state->next || number > state->count || bytes.size() != state->size)
    throw std::invalid_argument("invalid restore image page");
  state->integer(number);
  state->add(bytes.data(), bytes.size());
  if (++state->next == state->lock) ++state->next;
}

std::string RestoreImageDigest::finish() {
  if (!state || !state->hash || state->next <= state->count)
    throw std::invalid_argument("incomplete restore image");
  auto hash = std::move(state->hash);
  std::array<unsigned char, 32> digest;
  unsigned int size = 0;
  if (EVP_DigestFinal_ex(hash.get(), digest.data(), &size) != 1 || size != digest.size())
    throw std::runtime_error("cannot finish restore digest");
  constexpr char hex[] = "0123456789abcdef";
  std::string result;
  for (auto byte : digest) {
    result += hex[byte >> 4];
    result += hex[byte & 15];
  }
  return result;
}

std::optional<Bookmark> restorePoint(const Database& database, std::span<const KeptFile> page,
    int64_t targetUnixMs, std::optional<Bookmark> best) {
  if (best && best->database != database) throw std::invalid_argument("restore page changed database");
  for (const auto& entry : page) {
    // A cut can share its position with a log, but has no database image.
    if (entry.file.kind == File::CUT || entry.unixMs > targetUnixMs) continue;
    if (!best || entry.file.end > best->through) {
      best = Bookmark{database, entry.file.end, entry.postChecksum, entry.imageSha256};
    }
  }
  if (best && !best->hasImageDigest()) throw std::invalid_argument("missing restore image digest");
  return best;
}

namespace restore_detail {

kj::Promise<void> Capture::flush() {
  if (pending.empty()) co_return;
  lastSize = pending.size();
  co_await storage->append(std::exchange(pending, {}));
  ++pages;
}

kj::Promise<RestoreSource::Page> Capture::read(std::size_t index) const {
  auto page = co_await storage->read(index);
  auto expected = index + 1 == pages ? lastSize : PAGE_SIZE;
  if (page.size() != expected) throw std::runtime_error("incomplete restore scratch page");
  co_return page;
}

kj::Promise<bool> sameListing(const Capture& a, const Capture& b) {
  // Compare every name, including unknown ones. Page boundaries and store
  // dates may advance. The second complete scan supplies the evidence.
  if (a.pages != b.pages || a.lastSize != b.lastSize) co_return false;
  for (std::size_t i = 0; i < b.pages; ++i) {
    auto previous = co_await a.read(i);
    auto current = co_await b.read(i);
    for (std::size_t j = 0; j < current.size(); ++j) {
      const auto& x = previous[j].object;
      const auto& y = current[j].object;
      if (x.key != y.key || x.etag != y.etag || x.lastModifiedUnixMs != y.lastModifiedUnixMs) co_return false;
      if (current[j].file && current[j].file->kind != File::CUT && !x.etag.empty() && x.size && y.size) {
        requireStorage(x.size == y.size, "inconsistent restore lengths under one validator");
      }
    }
  }
  co_return true;
}

kj::Promise<void> appendPage(Capture& capture, ObjectListingPage& page, std::string_view prefix,
    std::string& last) {
  if (!page.commonPrefixes.empty()) throw std::runtime_error("incomplete restore directory");
  auto& batch = capture.pending;
  for (auto& item : page.objects) {
    if (!item.key.starts_with(prefix)) throw std::runtime_error("restore listing outside database");
    item.key.erase(0, prefix.size());
    if ((capture.pages || !batch.empty()) && item.key <= last)
      throw std::runtime_error("unordered restore listing");
    last = item.key;
    item.pageDateUnixMs = page.dateUnixMs;
    batch.push_back({std::move(item), parseFileName(last)});
    if (batch.size() == PAGE_SIZE) co_await capture.flush();
  }
}

template <class Failure>
void checkLimit(const Failure& error) {
  if constexpr (requires { Failure::LIMIT; }) {
    if (error.reason == Failure::LIMIT) throw std::length_error("restore plan exceeds the reader budget");
  }
}

kj::Promise<std::optional<ReadPlan>> planFiles(ReadPlanner& planner, const Capture& capture,
    Evidence* evidence, uint64_t lastEligible) {
  co_await feedPlanner(planner, capture, evidence, lastEligible);
  auto result = planner.finish();
  if (auto* error = std::get_if<ReadFailure>(&result)) {
    checkLimit(*error);
    co_return std::nullopt;
  }
  co_return std::get<ReadPlan>(std::move(result));
}

kj::Promise<std::optional<RestoreRequest>> resolve(RestoreSource& source, std::unique_ptr<ReadPlanner> directory,
    std::unique_ptr<ReadPlanner> retained, Database database, std::variant<int64_t, Bookmark> requested,
    Capture listing, CoverFiles covers) {
  Evidence evidence{listing};
  {
    auto plan = co_await planFiles(*directory, listing, &evidence, 0);
    if (!plan) co_return std::nullopt;
    for (const auto& item : plan->excluded) evidence.excluded.insert(fileName(item.file));
    evidence.cuts = std::move(plan->cutChain);
    directory.reset();
  }

  auto bookmark = std::get_if<Bookmark>(&requested);
  auto target = std::get_if<int64_t>(&requested);
  uint64_t lastEligible = 0;
  Capture candidates{source.newScratch()};

  // Snapshot keys group equal ends together. Carry one winner across
  // scratch pages so neither request can fall back to a losing term.
  // Coverage still reads every eligible replacement from the full listing.
  std::optional<RestoreSource::Row> snapshot;
  for (std::size_t i = 0; i < listing.pages || snapshot; ++i) {
    RestoreSource::Page rows;
    if (i < listing.pages) {
      auto page = co_await listing.read(i);
      for (auto& row : page) {
        if (!row.file || row.file->kind == File::CUT || evidence.excluded.contains(row.object.key)) continue;
        if (row.file->kind != File::SNAPSHOT) {
          rows.push_back(std::move(row));
          continue;
        }
        if (snapshot && snapshot->file->end != row.file->end) {
          rows.push_back(std::move(*snapshot));
          snapshot.reset();
        }
        if (!snapshot || row.file->term > snapshot->file->term) snapshot = std::move(row);
      }
    }
    if (i + 1 >= listing.pages && snapshot && rows.size() < PAGE_SIZE) {
      rows.push_back(std::move(*snapshot));
      snapshot.reset();
    }
    std::vector<ListedFile> files;
    for (const auto& row : rows) {
      files.push_back({*row.file, row.object.lastModifiedUnixMs, row.object.pageDateUnixMs});
    }
    for (std::size_t start = 0; start < files.size();) {
      // A wide page can span too many competing merges. Retry a smaller
      // query over the same evidence. A single wide log is split inside covers().
      auto batch = std::span<const ListedFile>(files).subspan(start);
      auto filter = co_await covers(batch, evidence);
      while (!filter) {
        batch = batch.first(batch.size() / 2);
        filter = co_await covers(batch, evidence);
      }
      for (auto& item : batch) {
        auto& row = rows[start++];
        const auto& file = item.file;
        const auto& name = row.object.key;
        if (filter->unavailable.contains(name) || (bookmark && file.end > bookmark->through)) continue;
        const auto& listed = row.object.etag;
        auto tag = '"' + listed + '"';
        requireStorage(!listed.empty() && ObjectStore::strongETag(tag) && row.object.size,
            "incomplete restore listing metadata");
        FileKey key{database, file};
        row.end = co_await source.inspect(std::move(key), tag, row.object.size);
        if (target && row.end.unixMs > *target) continue;
        row.replayOnly = filter->replayOnly.contains(name);
        if (!row.replayOnly) lastEligible = std::max(lastEligible, file.end);
        candidates.pending.push_back(std::move(row));
        if (candidates.pending.size() == PAGE_SIZE) co_await candidates.flush();
      }
    }
  }
  co_await candidates.flush();
  if (!lastEligible) co_return std::nullopt;
  listing.storage.reset();

  // A kept intermediate can bridge a gap but cannot supply an expired
  // endpoint. Only retain metadata for files selected by the bounded plan.
  auto replay = co_await planFiles(*retained, candidates, nullptr, lastEligible);
  if (!replay) co_return std::nullopt;
  retained.reset();
  std::vector<RestoreSource::Part> parts;
  std::map<std::string, size_t> selected;
  auto select = [&](const File& file) {
    selected.emplace(fileName(file), parts.size());
    parts.push_back({file, {}, 0, {}});
  };
  if (replay->snapshot) select(*replay->snapshot);
  for (const auto& file : replay->logs) select(file);
  replay.reset();
  for (std::size_t i = 0; i < candidates.pages; ++i) {
    auto page = co_await candidates.read(i);
    for (const auto& row : page) {
      auto found = selected.find(row.object.key);
      if (found == selected.end()) continue;
      auto& part = parts[found->second];
      part.etag = '"' + row.object.etag + '"';
      part.listedBytes = row.object.size;
      part.end = row.end;
      selected.erase(found);
    }
  }
  candidates.storage.reset();
  if (!selected.empty()) throw std::runtime_error("incomplete restore candidates");
  for (size_t i = 1; i < parts.size(); ++i) {
    const auto& previous = parts[i - 1];
    if (parts[i].file.start == previous.file.end + 1 &&
        parts[i].end.preChecksum != previous.end.postChecksum) co_return std::nullopt;
  }
  if (parts.empty() || parts.back().file.end != lastEligible) co_return std::nullopt;
  const auto& last = parts.back();
  if (bookmark && (bookmark->through != last.file.end || bookmark->checksum != last.end.postChecksum))
    co_return std::nullopt;
  RestoreImageDigest image;
  co_await source.streamImage(database, parts, image);
  KeptFile kept{last.file, last.end.unixMs, last.end.postChecksum, image.finish()};
  auto point = restorePoint(database, {&kept, 1}, target ? *target : INT64_MAX, std::nullopt);
  if (!point || (bookmark && *bookmark != *point)) co_return std::nullopt;
  co_return RestoreRequest{database.object.namespaceId, std::move(requested), *point};
}

}  // namespace restore_detail
}  // namespace coworkerd::data
