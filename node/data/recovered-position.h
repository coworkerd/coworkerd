#pragma once

#include "bucket-history.h"
#include "lazy-open.h"
#include "owner-log.h"

#include <memory>
#include <optional>
#include <stdexcept>
#include <vector>

namespace coworkerd::data {

// The serving grant and the file that supplied the last verified page
// image can have different terms. A cut by itself supplies no image.
inline LocalPosition verifiedPosition(const VerifiedHistory& history) {
  const auto& last = history.boundary();
  return {last ? last->term : Term{}, history.plan().through, history.checksum()};
}

// O8 has verified the history and the corresponding SQLite image. Preserve
// its position when handing the image to O5, including after a truncation.
// Use the configured SQLite page size for a database with no files yet.
inline RecoveredDatabase recoverPosition(const LocalPosition& position, uint32_t pageSize,
    uint32_t pageCount, const ltx::Checksums& sums) {
  if (position.through == 0) {
    if (position.term != Term{} || pageCount != 0 || position.checksum != 0) {
      throw std::invalid_argument("inconsistent position before the first commit");
    }
    return {0, 0, pageSize, 0};
  }
  if (!validTerm(position.term)) {
    throw std::invalid_argument("missing endpoint term");
  }
  // The first LTX file starts with pre-checksum zero. An empty image
  // reached by a commit has the checksum of the empty page set instead.
  if (pageCount == 0 && position.checksum != sums.databaseChecksum(pageSize, {})) {
    throw std::invalid_argument("invalid checksum for a cleared database");
  }
  return {position.through, position.checksum, pageSize, pageCount};
}

struct RecoveredImage {
  RecoveredDatabase database;
  ltx::Sidecar sidecar;
  // False if this owner has listed the whole directory since it opened the
  // database, under whichever of its terms.
  bool sweep = true;
};

// What the stream of a former term leaves to the next one of the same owner,
// for a database that its process has kept open. Nothing is read back.
class ReplayResult;
struct CarriedDatabase {
  File cut;
  std::shared_ptr<const ReplayResult> image;  // without a file
  std::vector<ListedObject> logs;
};

// After durable exclusions and tail repair, pin the verified image at
// position for this whole call. The source can be scanned again when a
// cache fails slot validation. Never use a cache to establish the position.
RecoveredImage recoverImage(const LocalPosition& position, uint32_t pageSize, uint32_t pageCount,
    const ltx::Pages& pinned, std::optional<ltx::Sidecar> cache = {});

}  // namespace coworkerd::data
