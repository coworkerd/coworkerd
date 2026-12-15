#pragma once

#include "journal-entry.h"
#include "partner-log.h"

#include <map>
#include <set>

namespace coworkerd::data {

// Private to one serialized file worker. No bucket requests or clocks
// run here. Pass the first receipt time from the partner's own loop.
// After an interrupted mutation reload on the same worker before using
// any result. A failed reload must keep the affected node unavailable.
class PartnerFiles {
public:
  explicit PartnerFiles(const kj::Directory& directory): directory(directory) { reload(); }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerFiles);

  void reload();
  void append(const Commit&, bool prefixInBucket, uint64_t nowMs);
  PartnerRecovery trim(PartnerPosition, bool ownerNotice, uint64_t nowMs);
  Commit read(const PartnerPosition&) const;
  std::optional<PartnerRecovery> lookup(const PartnerPosition&) const;
  RecoveryPage recover(const std::optional<PartnerScope>&, std::string cursor, uint32_t limit) const;
  PartnerPage uploadedFor(Shard, Term, std::string cursor, uint32_t limit) const;

  void fence(const Shard&, Term);
  bool fenced(const Shard&, Term) const;
  void closeAdmission();
  bool admissionClosed() const;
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
  std::map<std::string, Stream> streams;
  std::set<std::string> roster, pending, deleted, fences;
  bool closed = false, ready = false;

  Stream previous(const PartnerPosition&) const;
  void replace(std::string id, Stream next, const PartnerRecovery& prior);
  void index(const std::string& id, Stream next);
  static void advance(Stream&, const Commit&, bool prefix, std::optional<uint64_t> nowMs);
};

}  // namespace coworkerd::data
