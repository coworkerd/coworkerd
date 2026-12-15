#pragma once

#include "lazy-open.h"
#include "terms.h"
#include "state/bucket-marker.h"
#include "object-store.h"

#include <kj/filesystem.h>

namespace coworkerd::data {

// A disposable receipt for a selected, fully verified bucket endpoint.
// The kernel owns the separate physical WAL cursor. Neither record alone
// is authority to use a local database.
struct CachedPosition {
  state::Bucket bucket;
  Member owner;
  Term serving;
  std::optional<LocalCheckpoint> save = {};

  // Called only on the rebuild worker. Unknown boots disable reuse.
  static std::string boot();
  std::optional<LocalCheckpoint> run(const kj::Directory& stack, const Database& db,
      std::string_view currentBoot, const std::function<void()>& live) const;
};

}  // namespace coworkerd::data
