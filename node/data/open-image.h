#pragma once

#include "open-boundary.h"
#include "partner-log.h"
#include <kj/filesystem.h>

namespace coworkerd::data {

// Replay into an unpublished, disposable SQLite image on the recovery
// worker. The wait scope and ObjectStore belong to that worker. The
// synchronous codec never blocks the node control loop. Discard the
// entire staging file if a range, decoder or verification fails.
VerifiedHistory stageOpening(const OpenBoundary::Directory&, const Database&, OpenBoundary&,
    ObjectStore&, const kj::File& staging, kj::WaitScope&);

// A returning holder verifies the capture without staging a database
// on the stack volume shared with the other writers.
VerifiedHistory verifyPriorHistory(const OpenBoundary::Directory&, const Database&, ObjectStore&,
    kj::WaitScope&, const std::function<void()>& live);

// A non-owner supplies the second walk after two complete lists agree
// on names. A nonzero held position requests retained-term evidence.
std::optional<PartnerImage> stagePartnerPrefix(const Database&, Term, uint64_t previous,
    std::span<const PartnerListedFile> files, ObjectStore&, const kj::File&, kj::WaitScope&,
    const std::function<void()>& live, uint64_t held = 0);

// Run on a recovery worker. Never pass it the caller's event loop,
// store connection or a borrowed listing from an in-flight request.
std::optional<PartnerImage> readPartnerPrefix(ObjectStoreConfig, const std::filesystem::path& scratch,
    const Database&, Term, uint64_t previous, std::span<const PartnerListedFile> files,
    const std::function<void()>& live, uint64_t held = 0);

}  // namespace coworkerd::data
