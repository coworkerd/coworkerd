#include "recovered-position.h"

#include <utility>

namespace coworkerd::data {

RecoveredImage recoverImage(const LocalPosition& position, uint32_t pageSize, uint32_t pageCount,
    const ltx::Pages& pinned, std::optional<ltx::Sidecar> cache) {
  const auto& sums = ltx::checksums();
  auto database = recoverPosition(position, pageSize, pageCount, sums);
  if (!pinned) throw std::invalid_argument("missing verified image");
  if (position.through && cache && cache->pageSize == pageSize &&
      ltx::matches(*cache, pageCount, position.checksum, pinned)) {
    return {database, std::move(*cache)};
  }
  cache.reset();
  auto rebuilt = ltx::buildSidecar(pageSize, pageCount, pinned);
  if (position.through && sums.databaseChecksum(pageSize, rebuilt.checksums) != position.checksum) {
    throw std::invalid_argument("recovered image does not match position");
  }
  return {database, std::move(rebuilt)};
}

}  // namespace coworkerd::data
