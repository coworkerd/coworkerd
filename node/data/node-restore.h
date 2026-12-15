#pragma once

#include "restore-copy.h"

namespace coworkerd::data {

// The tenant writer can retain this callable as control::SelectRestore.
// Each selection owns its lookup, including the listing and replay scratch.
using OpenRestoreSource = std::function<std::unique_ptr<RestoreSource>(const Database&)>;
using NodeRestoreSelector = std::function<kj::Promise<std::optional<RestoreRequest>>(
    Database, std::variant<int64_t, Bookmark>)>;
NodeRestoreSelector nodeRestoreSelector(OpenRestoreSource, uint64_t retentionMs);

// Open a private copy adapter only for a validated pending reservation.
// Only the destination's durable grant authority is shared across copies.
// Take both values by ownership: selection can be skipped on any retry.
using OpenRestoreCopy = std::function<std::unique_ptr<RestoreCopy>(RestoreCall, RestoreIO::Reservation)>;

// Borrow the tenant adapters on their owning event loop through completion.
// Neither a completed receipt nor an invalid reservation opens a copy.
kj::Promise<Database> restoreDatabase(RestoreIO&, RestoreActivation&, state::NamespaceReader&,
    RestoreCall, OpenRestoreCopy, std::function<int64_t()> wallClockMs);

}  // namespace coworkerd::data
