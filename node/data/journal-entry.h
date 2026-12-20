#pragma once

#include "owner-log.h"

#include <kj/debug.h>
#include <kj/filesystem.h>

#include <array>

namespace coworkerd::data {

// Both journals include the same framing and digest in the
// reservation before SQLite can commit. The payload is the original WAL.
constexpr uint64_t OWNER_HEADER = 8 + 2 * 64 + 2 * 4 + 5 * 8 + 4 + 1 + 2 * 8;
constexpr uint64_t OWNER_DIGEST = 32;
inline uint64_t ownerRecordBytes(uint64_t frames) {
  KJ_REQUIRE(frames <= UINT64_MAX - OWNER_HEADER - OWNER_DIGEST);
  return OWNER_HEADER + frames + OWNER_DIGEST;
}

namespace journal {
using Digest = std::array<kj::byte, OWNER_DIGEST>;
Digest digest(std::string_view header, std::string_view frames = {});

// An absent flag selects the owner format. A partner binds the exact
// prefix proof to the original frames under a separate magic and digest.
void install(const kj::Directory&, const kj::Path&, const Commit&, std::optional<bool> prefix, bool create);
std::optional<Commit> read(const kj::Directory&, const kj::Path&, const Database&, uint32_t shard,
    Term, uint64_t number, bool* prefix = nullptr);

}  // namespace journal
}  // namespace coworkerd::data
