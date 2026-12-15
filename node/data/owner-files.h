#pragma once

#include "owner-log.h"
#include "owner-recovery.h"

#include <array>
#include <filesystem>

namespace coworkerd::data {

// Private to the owner. Include the fixed header and digest in the
// reservation before SQLite can commit. The payload is the original WAL.
constexpr uint64_t OWNER_HEADER = 8 + 2 * 64 + 3 * 4 + 5 * 8 + 4 + 1 + 2 * 8;
constexpr uint64_t OWNER_DIGEST = 32;
inline uint64_t ownerRecordBytes(uint64_t frames) {
  KJ_REQUIRE(frames <= UINT64_MAX - OWNER_HEADER - OWNER_DIGEST);
  return OWNER_HEADER + frames + OWNER_DIGEST;
}

// All calls, including inspection after cancellation, use the same
// serialized file worker. A failed operation must not authorize deletion.
class OwnerFiles {
public:
  OwnerFiles(const kj::Directory& parent, Database db, Term epoch, uint32_t shard);

  void prepare(const state::NamespaceRegistration&, const File& answered, const VerifiedHistory&);
  void append(const Commit&);
  std::optional<Commit> read(uint64_t number) const;
  void published(const FileKey&, uint64_t previous);
  OwnerEvidence evidence() const { return journal.read(); }

private:
  const kj::Directory& directory;
  Database db;
  Term epoch;
  uint32_t shard;
  RecoveryJournal journal;
  kj::Path path(uint64_t number) const;
};

class ReplayResult;
struct OwnerBase {
  File cut;
  std::shared_ptr<const ReplayResult> result;
};
struct OwnerCoverage {
  FileKey accepted;
  uint64_t previous;
};
using OwnerAction = std::variant<OwnerBase, Commit, OwnerCoverage>;
using WriteOwnerFile = std::function<kj::Promise<void>(OwnerAction)>;

// Only immutable data crosses the loop boundary. A cancelled caller
// cannot reclaim bytes while the worker is still writing them.
struct OwnerFileJob {
  Member owner;
  std::weak_ptr<const Member> registration;
  state::NamespaceRegistration space;
  Database db;
  Term term;
  uint32_t shard;
  OwnerAction action;

  OwnerEvidence run(const std::filesystem::path& stack) const;
};

}  // namespace coworkerd::data
