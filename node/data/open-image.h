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

// A non-owner supplies the second walk after two complete lists agree
// on names. Return only an endpoint from the verified chain.
struct PartnerListedFile;
struct PartnerBoundary {
  PageBoundary image;
  uint64_t checksum;
};
std::optional<PartnerBoundary> stagePartnerPrefix(const Database&, Term, uint64_t previous,
    std::span<const PartnerListedFile> files, ObjectStore&, const kj::File&, kj::WaitScope&,
    const std::function<void()>& live);

// Run on a recovery worker. Never pass it the caller's event loop,
// store connection or a borrowed listing from an in-flight request.
std::optional<PartnerBoundary> readPartnerPrefix(ObjectStoreConfig, const std::filesystem::path& scratch,
    const Database&, Term, uint64_t previous, std::span<const PartnerListedFile> files,
    const std::function<void()>& live);

}  // namespace coworkerd::data
