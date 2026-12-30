#pragma once

#include "object-store.h"
#include "read-rules.h"

#include <map>
#include <utility>

namespace coworkerd::data {

// Shared by lazy open, upload, retention and independent recovery. Every
// planner and coverage cursor belongs to one query.
const ReadRules& bucketReadRules();

// A retained endpoint survives pruning of its file. Bind it to the exact
// position that supplied the checksum, also for a zero-page database.
struct PageBoundary {
  Database database;
  Term term;
  uint64_t through;
  uint32_t pageSize, pageCount;

  uint32_t sizeAt(const Database&, Term, uint64_t position) const;
};

// Compact by file end, without retaining WAL frames or a database
// identifier per entry. The containing history supplies the identity.
struct ChainEnd {
  uint32_t pageSize;
  uint64_t checksum;
  // A verified local receipt has no commit time. Read its file on demand
  // before using that position for a new snapshot.
  uint32_t pageCount = 0;
  std::optional<int64_t> unixMs = {};
  bool operator==(const ChainEnd&) const = default;
  bool agrees(const ChainEnd& other) const {
    return pageSize == other.pageSize && checksum == other.checksum &&
        (!unixMs || !other.unixMs || (pageCount == other.pageCount && unixMs == other.unixMs));
  }
};
using FileEnds = std::map<uint64_t, ChainEnd>;

struct AppliedFile {
  Verification checks;
  uint32_t pageSize, pageCount;
  // Distinct in-range, non-lock pages delivered by the verified decoder.
  size_t images;
  std::optional<int64_t> unixMs = {};
};

// At a batch boundary supply the independently verified predecessor. For
// overlaps use the image being advanced, not the file's starting position.
bool validPageJoin(const std::optional<PageBoundary>& previous, const FileKey&, const AppliedFile&);

// Evidence from a single complete, immutable capture of a database.
// The caller owns the capture in key order. On GAP start a fresh scan.
// A reader without a term first checks two consecutive complete scans.
// Apply stages pages under the supplied strong ETag and reports the
// checksum of the resulting image. Discard that image on any failure.
class VerifiedHistory {
public:
  using Apply = std::function<AppliedFile(const FileKey&, const ListedObject&)>;
  // ObjectStore LIST strips ETag quotes. Preserve that listing for the
  // uploader and obtain a strong validator only for the selected files.
  using Pin = std::function<std::optional<ListedObject>(const std::string&)>;
  static std::variant<VerifiedHistory, ReadFailure> resolve(
      Database, std::span<const ListedObject>, const Apply&, const Pin& = {});

  // From the stream that has written the database, at rest and with every
  // upload answered. Its former verified history and its own files since
  // are as good as reading all of them back (§6.1).
  static VerifiedHistory continued(Database db, ReadPlan plan, uint64_t checksum,
      std::optional<PageBoundary> last, FileEnds ends) {
    return {std::move(db), std::move(plan), checksum, std::move(last), std::move(ends)};
  }

  const Database& database() const { return db; }
  const ReadPlan& plan() const { return selected; }
  uint64_t checksum() const { return sum; }
  const FileEnds& fileEnds() const { return ends; }
  const std::optional<PageBoundary>& boundary() const { return last; }

private:
  friend class OpeningImage;
  VerifiedHistory(Database db, ReadPlan plan, uint64_t checksum, std::optional<PageBoundary> last,
      FileEnds ends)
      : db(std::move(db)), selected(std::move(plan)), sum(checksum), last(std::move(last)),
        ends(std::move(ends)) {}
  Database db;
  ReadPlan selected;
  uint64_t sum;
  std::optional<PageBoundary> last;
  FileEnds ends;
};

}  // namespace coworkerd::data
