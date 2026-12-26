#pragma once

#include "lazy-open.h"
#include "terms.h"
#include "state/bucket-marker.h"
#include "object-store.h"

#include <kj/filesystem.h>
#include <array>

namespace coworkerd::data {

// The logical database and owner come from the registered open. The
// storage id selects the same physical file within that binding. Never
// accept a filesystem path from the child.
struct WalTip {
  std::string storageId;
  uint64_t openId, through;
  uint32_t pageSize, frames;
  std::array<unsigned char, 16> end;
  bool operator==(const WalTip&) const = default;
};
// Only a validated, confirmed shipper delivery can advance this tip.
class WalDelivery {
public:
  const std::optional<WalTip>& last() const { return tip; }
  // The kernel asks before it folds the WAL into the main file: first with
  // the confirmed tip, then with no frames. Any other position is refused.
  bool recorded(const WalTip& at) {
    if (!tip) return false;
    auto expected = *tip;
    expected.openId = at.openId;
    if (!at.frames) {
      expected.frames = 0;
      expected.end = {};
    }
    if (expected != at) return false;
    tip = at;
    return true;
  }

private:
  friend class WriterFrames;
  std::optional<WalTip> tip;
};

struct WalCursor {
  WalTip tip;
  uint64_t checksum;
  bool operator==(const WalCursor&) const = default;
};
using ReopenKernel = std::function<kj::Promise<std::optional<PinnedImage>>(LocalPosition, WalCursor)>;

// A disposable receipt for a selected, fully verified bucket endpoint.
// The node records the kernel's physical cursor separately. Neither alone
// is authority to use a local database.
struct CachedPosition {
  state::Bucket bucket;
  Member owner;
  Term serving;
  std::optional<LocalCheckpoint> save = {};

  // Called only on the rebuild worker. Unknown boots disable reuse.
  std::optional<WalCursor> cursor(const kj::Directory&, const Database&, std::string_view boot,
      const std::function<void()>& live, const std::optional<WalCursor>& store = {}) const;
  static std::string boot();
  // After a conditional read the writer may already have recorded a new
  // WAL or its full backfill. Check again just before replacing the hint.
  // A published save returns the checkpoint only after directory sync.
  std::optional<LocalCheckpoint> run(const kj::Directory& stack, const Database& db,
      std::string_view currentBoot, const std::function<void()>& live,
      const std::optional<WalCursor>& published = {}) const;

private:
  std::string scope(const Database&, std::string_view currentBoot) const;
};

}  // namespace coworkerd::data
