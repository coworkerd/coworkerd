#pragma once

#include "keys.h"
#include "object-store.h"
#include "read-rules.h"

#include <kj/async.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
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

struct RetentionFilter {
  std::set<std::string> unavailable, replayOnly;
};
using CoverFiles = std::function<RetentionFilter(std::span<const ListedFile>, Term, std::vector<File>)>;

// Supply the full sweep, including replacements outside the replay plan.
// The shared read rules age each contributor against its own listing page.
template <class Coverage, class Rules>
RetentionFilter coverFiles(const Rules& rules, std::span<const ListedFile> files,
    Term latest, std::vector<File> cuts, uint64_t retentionMs) {
  Coverage coverage;
  coverage.retentionMs = retentionMs;
  coverage.cutChain = std::move(cuts);
  for (const auto& item : files) {
    if (item.file.kind == File::SNAPSHOT || item.file.kind == File::MERGED_LOG)
      coverage.replacements.push_back(item);
  }
  RetentionFilter filter;
  for (const auto& item : rules.coveredFiles(files, latest, coverage)) {
    using Age = decltype(item.range);
    if (item.range != Age::KEPT || item.endpoint == Age::UNKNOWN)
      filter.unavailable.insert(fileName(item.obsolete));
    else if (item.endpoint == Age::EXPIRED)
      filter.replayOnly.insert(fileName(item.obsolete));
  }
  return filter;
}

bool sameListing(std::span<const ListedObject>, std::span<const ListedObject>);
void appendPage(std::vector<ListedObject>&, ObjectListingPage&, std::string_view prefix);
kj::Promise<std::optional<RestoreRequest>> resolve(RestoreSource&, std::unique_ptr<ReadPlanner> directory,
    std::unique_ptr<ReadPlanner> retained, Database, std::variant<int64_t, Bookmark>,
    std::vector<ListedObject>, CoverFiles);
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
      co_return co_await restore_detail::resolve(source, rules.newPlanner(), rules.newPlanner(),
          std::move(database), std::move(requested), std::move(current),
          [&rules, retentionMs](std::span<const ListedFile> files, Term latest, std::vector<File> cuts) {
        return restore_detail::coverFiles<Coverage>(rules, files, latest, std::move(cuts), retentionMs);
      });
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
