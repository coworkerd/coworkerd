#pragma once

#include "keys.h"
#include "object-store.h"
#include "read-rules.h"

#include <kj/async.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace coworkerd { class ListingProgress; }

// docs/durable-data-format.md §10 and docs/bucket-format.md §§6.1, 8–9.
// Restore only at kept file ends. The last commit's wall time selects files,
// and the normal chain and checksum rules still apply. A restore is a copy.
namespace coworkerd::data {

struct Bookmark {
  Database database;
  uint64_t through, checksum;
  std::string imageSha256;  // 64 lowercase hex digits, independent of LTX packing
  bool hasImageDigest() const {
    return imageSha256.size() == 64 && imageSha256.find_first_not_of("0123456789abcdef") == std::string::npos;
  }
  bool operator==(const Bookmark&) const = default;
};
struct RestoreRequest {
  std::string sourceNamespaceId;
  std::variant<int64_t, Bookmark> requested;  // Unix milliseconds or bookmark
  Bookmark resolved;
};
struct KeptFile {
  File file;
  int64_t unixMs;
  uint64_t postChecksum;
  std::string imageSha256;
};
// Fold one page of eligible file ends at a time. The caller resolves the
// retained chain including later boundaries and equal-end snapshot ties
// first. Never cross a gap or interpolate inside a file. Carry only the
// best eligible end so far.
std::optional<Bookmark> restorePoint(const Database&, std::span<const KeptFile> page, int64_t targetUnixMs,
    std::optional<Bookmark> best);

// Section 10. Use the same ordered image at selection, resume and activation.
// Count the lock page in the database size but never emit it. Page views
// live only for the call. No file boundary or compression enters the digest.
class RestoreImageDigest {
public:
  RestoreImageDigest();
  ~RestoreImageDigest();
  void begin(uint32_t pageSize, uint32_t pageCount);
  void page(uint32_t number, std::string_view bytes);
  std::string finish();

private:
  struct State;
  std::unique_ptr<State> state;
};

// One source database per lookup. List the whole prefix without a delimiter.
// Read and validate the LTX metadata against the file name with ranges pinned
// to the listed ETag. Check the listed byte length against HEAD on both
// inspection and replay. HEAD cannot supply missing LIST evidence.
class RestoreSource {
public:
  virtual ~RestoreSource() = default;
  virtual kj::Promise<ObjectListingPage> list(std::string prefix, std::string continuation) = 0;
  struct End {
    int64_t unixMs;
    uint64_t preChecksum, postChecksum;
  };
  virtual kj::Promise<End> inspect(FileKey, std::string etag, uint64_t listedBytes) = 0;

  struct Part {
    File file;
    std::string etag;
    uint64_t listedBytes;
    End end;
  };
  // Replay only these files, in order, with the same strong validators
  // and metadata used for selection. Verify each LTX and the database
  // checksum after each apply. Stream the final image once, or fail.
  // The span and digest remain live until the promise settles.
  virtual kj::Promise<void> streamImage(const Database&, std::span<const Part>, RestoreImageDigest&) = 0;

  // Private scratch for one scan or its candidates, never bucket objects.
  // The adapter owns spill I/O and releases all pages on destruction,
  // including cancellation. Reads return exactly the page appended at
  // that index. Storage exhaustion or an incomplete read fails the lookup.
  struct Row {
    ListedObject object;
    std::optional<File> file;
    End end{};
    bool replayOnly = false;
  };
  using Page = std::vector<Row>;
  class Scratch {
  public:
    virtual ~Scratch() = default;
    virtual kj::Promise<void> append(Page) = 0;
    virtual kj::Promise<Page> read(std::size_t index) = 0;
  };
  virtual std::unique_ptr<Scratch> newScratch() = 0;
};

namespace restore_detail {
// Ordinary traffic reaches this bound when the store returns a full
// 1,000-key listing page. It bounds a batch, not the captured directory.
inline constexpr std::size_t PAGE_SIZE = 1000;

struct Capture {
  std::unique_ptr<RestoreSource::Scratch> storage;
  // Repack across source page boundaries. All scratch pages except
  // the last are full, so two counts suffice to detect a short read.
  std::size_t pages = 0, lastSize = 0;
  RestoreSource::Page pending;
  kj::Promise<void> flush();
  kj::Promise<RestoreSource::Page> read(std::size_t index) const;
};

struct PageRange {
  std::size_t first = SIZE_MAX, past = 0;
  void include(std::size_t page) {
    first = std::min(first, page);
    past = page + 1;
  }
};

struct Evidence {
  const Capture& listing;
  Term latest{};
  std::set<std::string> excluded;
  std::vector<File> cuts;
  PageRange snapshots, merges;
};

// Both directory planning and retained replay can request more passes.
// Repeat over the same filtered capture without reopening the bucket.
template <class Planner>
kj::Promise<void> feedPlanner(Planner& planner, const Capture& capture, Evidence* evidence, uint64_t lastEligible) {
  enum Pass { BOUNDARIES, LOGS, ALL };
  auto feed = [&](Pass pass) -> kj::Promise<void> {
    for (std::size_t i = 0; i < capture.pages; ++i) {
      auto page = co_await capture.read(i);
      for (const auto& row : page) {
        if (!row.file) continue;
        const auto& file = *row.file;
        bool log = file.kind == File::SMALL_LOG || file.kind == File::MERGED_LOG;
        if (pass != ALL && (pass == LOGS) != log) continue;
        if (evidence && pass != ALL) {
          evidence->latest = std::max(evidence->latest, file.term);
          if (file.kind == File::SNAPSHOT) evidence->snapshots.include(i);
          if (file.kind == File::MERGED_LOG) evidence->merges.include(i);
        }
        if (row.replayOnly && file.end >= lastEligible) continue;
        std::string_view name = row.object.key;
        planner.add({&name, 1});
      }
    }
  };
  co_await feed(BOUNDARIES);
  // The skeleton has a single pass. The shared planner can request
  // complete passes after the initial boundary and log groups.
  if constexpr (requires { planner.beginLogs(); }) planner.beginLogs();
  co_await feed(LOGS);
  if constexpr (requires { planner.repeat(); }) {
    while (planner.repeat()) co_await feed(ALL);
  }
}

struct RetentionFilter {
  std::set<std::string> unavailable, replayOnly;

  void add(const auto& item) {
    using Age = decltype(item.range);
    // A retained file can supply a prefix even when the listing clock
    // cannot establish whether its own endpoint is still available.
    if (item.range != Age::KEPT)
      unavailable.insert(fileName(item.obsolete));
    else if (item.endpoint != Age::KEPT)
      replayOnly.insert(fileName(item.obsolete));
  }
};
using CoverFiles = std::function<kj::Promise<std::optional<RetentionFilter>>(std::span<const ListedFile>, const Evidence&)>;

// Give each scoped query the complete replacement stream. Only the
// shared reader decides which ranges can affect the requested endpoints.
template <class Coverage, class Rules, class Accept>
kj::Promise<bool> queryCoverage(const Rules& rules, std::span<const ListedFile> files,
    const Evidence& evidence, uint64_t retentionMs, Accept accept) {
  const auto& file = files.front().file;
  bool canSplit = files.size() > 1 || (file.kind == File::SMALL_LOG && file.start < file.end);
  Coverage coverage;
  coverage.retentionMs = retentionMs;
  coverage.cutChain = evidence.cuts;
  coverage.replacements = decltype(coverage.replacements)::forPage(files);
  for (;;) {
    for (auto kind : {File::SNAPSHOT, File::MERGED_LOG}) {
      auto range = kind == File::SNAPSHOT ? evidence.snapshots : evidence.merges;
      for (auto i = range.first; i < range.past; ++i) {
        auto page = co_await evidence.listing.read(i);
        for (const auto& row : page) {
          if (!row.file || row.file->kind != kind || evidence.excluded.contains(row.object.key)) continue;
          try {
            coverage.replacements.push_back({*row.file, row.object.lastModifiedUnixMs, row.object.pageDateUnixMs});
          } catch (const std::length_error&) {
            if (!canSplit) throw;
            co_return false;
          }
        }
      }
    }
    // Catch only the reader's capacity signal. Scratch failures must
    // propagate even when a smaller query would read fewer files.
    try {
      if (!coverage.repeat(files, evidence.latest)) break;
    } catch (const std::length_error&) {
      if (!canSplit) throw;
      co_return false;
    }
  }
  decltype(rules.coveredFiles(files, evidence.latest, coverage)) proofs;
  try {
    proofs = rules.coveredFiles(files, evidence.latest, coverage);
  } catch (const std::length_error&) {
    if (!canSplit) throw;
    co_return false;
  }
  accept(proofs);
  co_return true;
}

template <class Coverage, class Rules>
kj::Promise<std::optional<RetentionFilter>> coverFiles(const Rules& rules, std::span<const ListedFile> files,
    const Evidence& evidence, uint64_t retentionMs) {
  RetentionFilter filter;
  if (co_await queryCoverage<Coverage>(rules, files, evidence, retentionMs, [&](const auto& proofs) {
    for (const auto& item : proofs) filter.add(item);
  })) co_return filter;
  if (files.size() > 1) co_return std::nullopt;

  // A single small log can span more replacements than fit in a query.
  // Split only the proof. Inspect and replay the original object once.
  typename Coverage::Slices parts(files.front());
  parts.split();
  while (!parts.page().empty()) {
    if (!(co_await queryCoverage<Coverage>(rules, parts.page(), evidence, retentionMs,
        [&](const auto& proofs) { parts.accept(proofs); }))) parts.split();
  }
  filter.add(parts.finish());
  co_return filter;
}

kj::Promise<bool> sameListing(const Capture&, const Capture&);
kj::Promise<void> appendPage(Capture&, ObjectListingPage&, std::string_view prefix, std::string& last);
kj::Promise<std::optional<RestoreRequest>> resolve(RestoreSource&, std::unique_ptr<ReadPlanner> directory,
    std::unique_ptr<ReadPlanner> retained, Database, std::variant<int64_t, Bookmark>,
    Capture, CoverFiles);
}  // namespace restore_detail

// Require two successive complete listings with identical names. Exclude
// covered files once retention expires, even when they are still listed.
// A copy can include an unconfirmed commit that arrived before a successor's
// cut and is excluded from the source by that cut later (§10). The copy
// describes the observed state and never changes the source.
// The caller owns the lookup deadline. Each scan has its own progress
// guard, including on empty pages. Ordinary traffic reaches the listing
// bound when one database fills the store's maximum number of pages.
template <class Progress = ListingProgress, class Coverage = CoverageState, class Rules = ReadRules>
kj::Promise<std::optional<RestoreRequest>> selectRestore(RestoreSource& source, const Rules& rules,
    Database database, std::variant<int64_t, Bookmark> requested, uint64_t retentionMs) {
  if (auto point = std::get_if<Bookmark>(&requested);
      point && (point->database != database || !point->hasImageDigest()))
    co_return std::nullopt;

  auto prefix = databasePrefix(database);
  std::optional<restore_detail::Capture> previous;
  for (;;) {
    Progress progress;
    restore_detail::Capture current{source.newScratch()};
    std::string token, last;
    do {
      auto page = co_await source.list(prefix, token);
      progress.advance(page.nextToken);
      co_await restore_detail::appendPage(current, page, prefix, last);
      token = std::move(page.nextToken);
    } while (!token.empty());
    co_await current.flush();
    if (previous && (co_await restore_detail::sameListing(*previous, current))) {
      previous.reset();
      co_return co_await restore_detail::resolve(source, rules.newPlanner(), rules.newPlanner(),
          std::move(database), std::move(requested), std::move(current),
          [&rules, retentionMs](std::span<const ListedFile> files, const restore_detail::Evidence& evidence) {
        return restore_detail::coverFiles<Coverage>(rules, files, evidence, retentionMs);
      });
    }
    previous = std::move(current);
  }
}

// One client call (bucket-format.md §§4.1, 9). Its operation id, name,
// source root and original time or bookmark bind every retry.
struct RestoreCall {
  std::string tenantId, name, operationId;
  Database source;
  std::variant<int64_t, Bookmark> requested;
  bool operator==(const RestoreCall&) const = default;
};

// Fake a lost answer at every step. Require source and target in the
// same tenant. Register a random target and commit the restoring entry
// before writing any data. A retry recovers its id and resolved position
// for the same source and request, also after activation. Reject a
// different intent. Return only a committed binding, never a proposal.
// Never serve an entry marked as restoring. The copy and activation
// adapters and restore() are in restore-copy.h. Abandon via normal deletion.
class RestoreIO {
public:
  virtual ~RestoreIO() = default;
  struct Reservation {
    Database target;
    Bookmark resolved;
    bool operator==(const Reservation&) const = default;
  };
  virtual kj::Promise<Reservation> reserve(RestoreCall) = 0;
};

}  // namespace coworkerd::data
