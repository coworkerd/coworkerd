#pragma once

#include "open-boundary.h"
#include "recovered-position.h"
#include "terms.h"

#include <kj/filesystem.h>
#include <kj/io.h>
#include <filesystem>
#include <memory>

namespace coworkerd::data {

// Only owned values go to the recovery worker. The attempt is live while
// the original caller waits for this particular image. The worker cannot
// extend either lifetime. Losing a caller discards its private staging file.
struct ReplayJob {
  Database db;
  Term term;
  Member owner;
  std::weak_ptr<const Member> epoch;
  std::weak_ptr<const Database> attempt;
  uint32_t emptyPageSize;
  OpenBoundary::Directory directory;

  bool current() const { return !epoch.expired() && !attempt.expired(); }
};

// The descriptor owns an unlinked file. No SQLite connection, path or
// writable handle is published by a worker. A subsequent install must use
// the original authority on the requesting loop.
class ReplayResult {
public:
  ReplayResult(VerifiedHistory history, RecoveredImage recovered, kj::OwnFd fd)
      : history(std::move(history)), recovered(std::move(recovered)),
        file(std::make_shared<const kj::OwnFd>(kj::mv(fd))) {}
  VerifiedHistory history;
  RecoveredImage recovered;
  kj::Own<kj::ReadableFile> reader() const;

private:
  std::shared_ptr<const kj::OwnFd> file;
};

std::shared_ptr<const ReplayResult> replayDatabase(const ReplayJob&, ObjectStoreConfig,
    const std::filesystem::path& directory, const std::function<bool()>& held);

}  // namespace coworkerd::data
