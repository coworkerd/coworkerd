#pragma once

#include "open-boundary.h"
#include <kj/filesystem.h>

namespace coworkerd::data {

// Replay into an unpublished, disposable SQLite image on the recovery
// worker. The wait scope and ObjectStore belong to that worker. The
// synchronous codec never blocks the node control loop. Discard the
// entire staging file if a range, decoder or verification fails.
VerifiedHistory stageOpening(const OpenBoundary::Directory&, const Database&, OpenBoundary&,
    ObjectStore&, const kj::File& staging, kj::WaitScope&);

// Recovery workers have an owned capture and their own I/O context.
// The live check reads only lifetime tokens and the shared lease.
VerifiedHistory stageHistory(const OpenBoundary::Directory&, const Database&, ObjectStore&,
    const kj::File& staging, kj::WaitScope&, const std::function<void()>& live);

}  // namespace coworkerd::data
