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
// Without a flush the record is on the disk after the next round.
void install(const kj::Directory&, const kj::Path&, const Commit&, std::optional<bool> prefix, bool create,
    bool flush = true);
// Startup asks whether the file holds a whole record. A file that cannot be
// read now throws all the same: that says nothing about its contents.
std::optional<Commit> read(const kj::Directory&, const kj::Path&, const Database&, uint32_t shard,
    Term, uint64_t number, bool* prefix = nullptr, bool* unusable = nullptr);

}  // namespace journal

// What reaches the disk behind the answers. A round writes back all that
// was written before it. A file whose position has moved on goes after
// that round, or the disk could keep the removal without the position.
struct LateDisk {
  std::function<void()> written = [] {};
  std::function<void(const kj::Directory&, kj::Path)> remove =
      [](const kj::Directory& directory, kj::Path name) { directory.tryRemove(name); };
  // A small file that is replaced as a whole. Its contents reach the disk
  // before its name points to them. After a loss of power it could be empty
  // otherwise. The files to remove wait for it.
  std::function<void(const kj::Directory&, kj::Path, std::string)> replace =
      [](const kj::Directory& directory, kj::Path name, std::string body) {
    auto file = directory.replaceFile(name, kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
    file->get().writeAll(kj::arrayPtr(body.data(), body.size()).asBytes());
    file->commit();
  };
  // The caller replaces or removes this file itself. An earlier replacement
  // that still waits must not undo it.
  std::function<void(const kj::Path&)> settled = [](const kj::Path&) {};
  // Waits until all of the above is on the disk. Who reads the directory
  // again would see a position from before it otherwise.
  std::function<void()> finish = [] {};
};
}  // namespace coworkerd::data
