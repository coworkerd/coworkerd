#pragma once

#include "journal-entry.h"
#include "partner-log.h"

#include <map>
#include <set>

namespace coworkerd::data {

inline void selectPartnerWork(const PartnerIO& io, const std::optional<PartnerScope>& scope, RecoveryPage& page) {
  // Keep the full inventory for cleanup, point lookups and answer pages.
  // A confirmed live finish needs work, not a second drain reservation
  // for a trim-only row. Filter after paging so the cursor still advances
  // over a whole page of such rows without a longer index lock.
  if (scope) {
    auto ns = io.namespaceState(scope->first.namespaceId);
    if (ns.status == PartnerNamespace::REGISTERED && ns.shardCount) {
      std::erase_if(page.positions, [&](const PartnerRecovery& row) {
        return !row.closedThrough && !row.firstRetained && !row.lastRetained &&
            row.uploadedThrough == row.durable.through &&
            shardOf(row.durable.database.object.objectId, ns.shardCount) == scope->first.number;
      });
    }
  }
}

// By namespace and number of a shard, the latest term that is refused.
using PartnerFences = std::map<std::pair<std::string, uint32_t>, Term>;

// Private to one serialized file worker. No bucket requests or clocks
// run here. Pass the first receipt time from the partner's own loop.
// After an interrupted mutation reload on the same worker before using
// any result. A failed reload must keep the affected node unavailable.
class PartnerFiles {
public:
  static constexpr auto SUPERSEDED = "partner-superseded";
  explicit PartnerFiles(const kj::Directory& directory, LateDisk late = {})
      : directory(directory), late(std::move(late)) { reload(); }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerFiles);

  void reload();
  // The sender has shown that the bucket has the record of its term. So the
  // first record or notice of a database in a term says that the earlier terms
  // of the shard are over. Both tell which of their streams are gone with it.
  std::vector<std::string> append(const Commit&, bool prefixInBucket, uint64_t nowMs);
  // Whether this stream has no files because a later term of its shard began.
  bool gone(const PartnerPosition&) const;
  // An owner that opens a database with a history sends a notice first.
  PartnerRecovery trim(PartnerPosition, bool ownerNotice, uint64_t nowMs,
      std::vector<std::string>* finished = nullptr);
  Commit read(const PartnerPosition&) const;
  std::optional<PartnerRecovery> lookup(const PartnerPosition&) const;
  RecoveryPage recover(const std::optional<PartnerScope>&, std::string cursor, uint32_t limit) const;
  PartnerPage uploadedFor(Shard, Term, std::string cursor, uint32_t limit) const;

  // Refuses this term and every earlier one of the shard. A term is fenced
  // only once a later one is to follow, and the earlier ones ended before it.
  // Returns the streams of earlier terms that are gone with it.
  std::vector<std::string> fence(const Shard&, Term);
  bool fenced(const Shard&, Term) const;
  void closeAdmission();
  bool admissionClosed() const;
  // Only after an exact permanent facet mark. These are distinct
  // serialized worker operations. A close never releases frames.
  void closeDeleted(const PartnerPosition&);
  void settleDeleted(const PartnerPosition&);
  // Exact suffix after a durable term fence. Never advances coverage.
  std::string supersede(const PartnerPosition&, const kj::Directory& stack);
  void discard(const PartnerPosition&, PartnerNamespace::Status);

private:
  friend class PartnerFileIndex;
  struct Stream {
    PartnerRecovery row;
    // Rebuilt from the last retained file, never from an owner notice.
    std::optional<uint64_t> post;
    std::optional<uint32_t> pageSize;
  };
  const kj::Directory& directory;
  LateDisk late;
  std::map<std::string, Stream> streams;
  std::set<std::string> roster, pending, deleted, superseded;
  PartnerFences fences;
  bool closed = false, ready = false;

  Stream previous(const PartnerPosition&) const;
  std::vector<std::string> dropFinished(const Shard&, Term latest);
  void advanceBucket(const std::string& id, const PartnerRecovery& row, const PartnerRecovery& prior);
  void replaceHead(const std::string& id, const PartnerRecovery& row, bool discarded = false);
  void removeLater(const std::string& id, const PartnerRecovery& prior, uint64_t covered);
  // Returns once it is on the disk.
  void saveHead(const std::string& id, const PartnerRecovery& row);
  void index(const std::string& id, Stream next);
  static void advance(Stream&, const Commit&, bool prefix, std::optional<uint64_t> nowMs);
};

}  // namespace coworkerd::data
