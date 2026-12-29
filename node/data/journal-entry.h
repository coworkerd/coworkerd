#pragma once

#include "owner-log.h"

#include <kj/debug.h>
#include <kj/filesystem.h>
#include <kj/function.h>

#include <array>
#include <vector>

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
// Tells whether the file is a new one.
bool install(const kj::Directory&, const kj::Path&, const Commit&, std::optional<bool> prefix, bool create,
    bool flush = true);
// Startup asks whether the file holds a whole record. A file that cannot be
// read now throws all the same: that says nothing about its contents.
std::optional<Commit> read(const kj::Directory&, const kj::Path&, const Database&, uint32_t shard,
    Term, uint64_t number, bool* prefix = nullptr, bool* unusable = nullptr);

}  // namespace journal

// Records that this disk alone has. Nobody answers for one before it is on
// the disk. Those that wait together are written one after another and then
// reach it with one flush. A single one costs what it always did.
class RecordGroup {
public:
  using Answer = kj::Function<void(kj::Maybe<kj::Exception>)>;
  using Flush = std::function<void(const kj::FsNode&)>;
  explicit RecordGroup(Flush flush = [](auto& node) { node.sync(); }): flush(std::move(flush)) {}
  // The file is written. If it is `fresh` and the flush fails, it goes again.
  void written(const kj::Directory&, kj::Path, bool fresh);
  void answer(Answer done) { answers.push_back(kj::mv(done)); }
  // All or none: a flush that fails says nothing about the others.
  void settle();

private:
  struct Record {
    kj::Path name;
    kj::Own<const kj::ReadableFile> file;
    bool fresh;
  };
  Flush flush;
  kj::Maybe<kj::Own<const kj::Directory>> directory;  // the same one for all
  std::vector<Record> records;
  std::vector<Answer> answers;
};

// What reaches the disk behind the answers. A round writes back all that
// was written before it. A file whose position has moved on goes after
// that round, or the disk could keep the removal without the position.
struct LateDisk {
  std::function<void()> written = [] {};
  std::function<void(const kj::Directory&, kj::Path)> remove =
      [](const kj::Directory& directory, kj::Path name) { directory.tryRemove(name); };
  // A small file that is replaced as a whole. Its contents reach the disk
  // before its name points to them. After a loss of power it could be empty
  // otherwise. The files to remove wait for it. Nobody else writes it.
  std::function<void(const kj::Directory&, kj::Path, std::string)> replace =
      [](const kj::Directory& directory, kj::Path name, std::string body) {
    auto file = directory.replaceFile(name, kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
    file->get().writeAll(kj::arrayPtr(body.data(), body.size()).asBytes());
    file->commit();
  };
  // Waits until all of the above is on the disk. Who reads the directory
  // again would see a position from before it otherwise.
  std::function<void()> finish = [] {};
  // Before the file of a record is made. Afterwards, with `there`, if it was
  // there already.
  std::function<void(const kj::Path&, bool there)> record = [](const kj::Path&, bool) {};
  // For a new record that this disk alone has. Whoever sets it settles it.
  RecordGroup* together = nullptr;
};
}  // namespace coworkerd::data
