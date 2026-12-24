#pragma once

#include "open-boundary.h"
#include "cached-position.h"
#include "recovered-position.h"
#include "terms.h"

#include <kj/filesystem.h>
#include <kj/io.h>
#include <filesystem>
#include <memory>

namespace coworkerd::data {

// The worker writes pages in one direction only. A read on the other
// direction observes the receiver going away, even during a store read.
kj::Promise<void> watchPageReceiver(kj::AsyncInputStream&, kj::Canceler&);

// One selected file per recovery job. An empty selection requests a
// checkpoint. Only the worker writes the private, unlinked staging file.
// A new scan after a validator change starts with no such file.
using ReplayFd = std::shared_ptr<const kj::OwnFd>;
struct ReplayJob {
  Database db;
  Term term;
  Member owner;
  std::weak_ptr<const Member> epoch;
  std::weak_ptr<const Database> attempt;
  ReplayFd staging = {};
  struct Input {
    File file;
    ListedObject item;
    ReplayFd output;
    bool measure;
  };
  std::optional<Input> input = {};
  LocalPosition point{};
  uint32_t pageSize = 0, pageCount = 0;

  // A returning holder verifies the existing chain without making
  // any cut or preparing an image for service.
  bool prior = false;
  // A current owner already has an answered cut. Do not wait for
  // concurrent small publications to stop changing the directory.
  bool liveMerge = false;
  std::optional<CachedPosition> position = {};
  std::optional<WalCursor> storeCursor = {};
  // One bounded batch of verified, recovered pages. The kernel's
  // SQLite file is never the destination of a replay.
  struct Seed {
    uint32_t first;
    std::string bytes;
  };
  std::optional<Seed> seed = {};

  // For a newly published owner file only. Require the already synced
  // physical receipt and verify the exact listed file on the worker
  // before replacing the logical receipt. Never write a cursor here.
  std::optional<WalCursor> publishedCursor = {};
  bool current() const { return !epoch.expired() && !attempt.expired(); }
};

struct PriorHistory {
  VerifiedHistory history;
  std::vector<ListedObject> listing;
};

struct ReplayReply {
  ReplayFd staging;
  std::optional<ltx::Metadata> metadata;
  std::optional<ltx::Sidecar> verified;
  std::shared_ptr<const PriorHistory> prior;
  std::optional<LocalCheckpoint> candidate = {};
  std::optional<WalCursor> cursor = {};
};

// Only the completed image can reach the owner. No SQLite connection,
// pathname or event loop object crosses through the job or its result.
class ReplayResult {
public:
  ReplayResult(VerifiedHistory history, RecoveredImage recovered, ReplayFd fd,
      std::optional<LocalPosition> reused = {}, std::optional<WalCursor> physical = {})
      : history(std::move(history)), recovered(std::move(recovered)), reused(reused),
        physical(std::move(physical)), file(std::move(fd)) {}
  VerifiedHistory history;
  RecoveredImage recovered;
  // A reused prefix may have needed newer bucket logs. Only equality
  // with the final position allows continuation of this physical WAL.
  std::optional<LocalPosition> reused;
  std::optional<WalCursor> physical;
  kj::Own<kj::ReadableFile> reader() const;

private:
  ReplayFd file;
};

using RunReplay = std::function<kj::Promise<std::shared_ptr<const ReplayReply>>(
    std::shared_ptr<const ReplayJob>)>;

// Deliver pages to the opener on its own loop. Never call the opener
// from a worker, or retain the caller's callback in an outstanding job.
kj::Promise<std::optional<ltx::Metadata>> streamSelected(kj::LowLevelAsyncIoProvider&, ReplayJob&,
    FileKey, ListedObject, bool measure, ltx::Page, const RunReplay&);

std::shared_ptr<const ReplayReply> replayDatabase(const ReplayJob&, ObjectStoreConfig,
    const std::filesystem::path& directory, const std::function<bool()>& held);

}  // namespace coworkerd::data
