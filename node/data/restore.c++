#include "restore.h"

#include <stdexcept>

namespace coworkerd::data {

std::optional<Bookmark> restorePoint(const Database& database, std::span<const KeptFile> page,
    int64_t targetUnixMs, std::optional<Bookmark> best) {
  if (best && best->database != database) throw std::invalid_argument("restore page changed database");
  for (const auto& entry : page) {
    // A cut can share its position with a log, but has no database image.
    if (entry.file.kind == File::CUT || entry.unixMs > targetUnixMs) continue;
    if (!best || entry.file.end > best->through) {
      best = Bookmark{database, entry.file.end, entry.postChecksum};
    }
  }
  return best;
}

}  // namespace coworkerd::data
