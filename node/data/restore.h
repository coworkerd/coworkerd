#pragma once

#include "keys.h"
#include "object-store.h"
#include "read-rules.h"

#include <kj/async.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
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
};
// Fold one page of eligible file ends at a time. The caller resolves the
// retained chain including later boundaries first. Never cross a gap or
// interpolate inside a file. Carry only the best eligible end so far.
std::optional<Bookmark> restorePoint(const Database&, std::span<const KeptFile> page, int64_t targetUnixMs,
    std::optional<Bookmark> best);

// One source database per lookup. List the whole prefix without a delimiter.
// Read and validate the LTX metadata against the file name with ranges pinned
// to the listed ETag. A changed validator or missing file fails the lookup.
class RestoreSource {
public:
  virtual ~RestoreSource() = default;
  virtual kj::Promise<ObjectListingPage> list(std::string prefix, std::string continuation) = 0;
  struct End {
    int64_t unixMs;
    uint64_t preChecksum, postChecksum;
  };
  virtual kj::Promise<End> inspect(FileKey, std::string etag) = 0;
};

namespace restore_detail {
// Bound the two scans before planning. Ordinary traffic reaches this
// bound when a database keeps about 23 days of 30-second uploads,
// sooner with split uploads and duplicate writes by partners.
inline constexpr std::size_t MAX_RESTORE_NAMES = 65'536;

using CoverFiles = std::vector<Covered>(const ReadRules&, std::span<const ListedFile>, Term, std::vector<File>);

// Seed the full sweep, including eligible replacements not used for replay.
// Leave capacity enforcement to the collection owned by the read rules.
template <class Coverage>
std::vector<Covered> coverFiles(const ReadRules& rules, std::span<const ListedFile> files,
    Term latest, std::vector<File> cuts) {
  Coverage coverage;
  coverage.cutChain = std::move(cuts);
  for (const auto& item : files) {
    if (item.file.kind == File::SNAPSHOT || item.file.kind == File::MERGED_LOG)
      coverage.replacements.push_back(item);
  }
  return rules.coveredFiles(files, latest, coverage);
}

bool sameListing(std::span<const ListedObject>, std::span<const ListedObject>);
void appendPage(std::vector<ListedObject>&, ObjectListingPage&, std::string_view prefix);
kj::Promise<std::optional<RestoreRequest>> resolve(RestoreSource&, const ReadRules&, Database,
    std::variant<int64_t, Bookmark>, uint64_t retentionMs, std::vector<ListedObject>,
    CoverFiles&);
}  // namespace restore_detail

// Require two successive complete listings with identical names. Exclude
// covered files once retention expires, even when they are still listed.
// A copy can include an unconfirmed commit that arrived before a successor's
// cut and is excluded from the source by that cut later (§10). The copy
// describes the observed state and never changes the source.
// The caller owns the lookup deadline. Each scan has its own progress
// guard, including on empty pages. Ordinary traffic reaches the listing
// bound when one database fills the store's maximum number of pages.
template <class Progress = ListingProgress, class Coverage = CoverageState>
kj::Promise<std::optional<RestoreRequest>> selectRestore(RestoreSource& source, const ReadRules& rules,
    Database database, std::variant<int64_t, Bookmark> requested, uint64_t retentionMs) {
  if (auto point = std::get_if<Bookmark>(&requested); point && point->database != database)
    co_return std::nullopt;

  auto prefix = databasePrefix(database);
  std::optional<std::vector<ListedObject>> previous;
  for (;;) {
    Progress progress;
    std::vector<ListedObject> current;
    std::string token;
    do {
      auto page = co_await source.list(prefix, token);
      progress.advance(page.nextToken);
      restore_detail::appendPage(current, page, prefix);
      token = std::move(page.nextToken);
    } while (!token.empty());
    if (previous && restore_detail::sameListing(*previous, current)) {
      previous.reset();
      co_return co_await restore_detail::resolve(source, rules, std::move(database), std::move(requested),
          retentionMs, std::move(current), restore_detail::coverFiles<Coverage>);
    }
    previous = std::move(current);
  }
}

// Fake a lost answer at every step. Require source and target in the
// same tenant. Register a random target and commit the restoring entry
// before writing any data. A retry recovers its id and resolved position
// for the same source and request. Reject a different intent
// and recheck the reservation before activation. Never serve an entry marked as
// restoring. Only after replay and verification reach the bookmark may
// activate remove that mark in a later revision. Abandon via normal deletion.
class RestoreIO {
public:
  virtual ~RestoreIO() = default;
  struct Reservation {
    Database target;
    Bookmark resolved;
  };
  virtual kj::Promise<Reservation> reserve(std::string tenantId, std::string name, RestoreRequest) = 0;
  virtual kj::Promise<void> copy(Bookmark, Database target) = 0;
  virtual kj::Promise<void> activate(Database target) = 0;
};

kj::Promise<Database> restore(RestoreIO&, std::string tenantId, std::string name, RestoreRequest);

}  // namespace coworkerd::data
