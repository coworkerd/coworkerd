#pragma once

#include "commit-guard.h"
#include "keys.h"
#include "ltx.h"
#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/async.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

// docs/durable-data-format.md §§2, 4.1, 4.3, 6.1, 6.5, 8, 11. One stream per database.
// Admission precedes SQLite commit. After admission, a timeout changes the
// client's result only. Resend the same pages and checksums under that number.
namespace coworkerd::data {

// One transaction. Each SQLite WAL frame consists of its 24-byte header
// followed by pageSize bytes, with no WAL file header. The final frame's
// commit field gives the database page count after apply. Use this same
// layout for partner replay and for the owner's upload source.
struct CommitFrames {
  int64_t unixMs;
  uint32_t pageSize;
  std::string frames;
};
struct Commit {
  Database database;
  uint32_t shard;
  Term term;
  uint64_t number, preChecksum, postChecksum;
  CommitFrames payload;
};
// The verified chain supplies the position and checksum even for an empty
// new database (through == pageCount == 0). A cleared database retains
// its history. Zero pages or a missing cache never reset the position.
struct RecoveredDatabase {
  uint64_t through, checksum;
  uint32_t pageSize, pageCount;
};

enum class Confirmation { CONFIRMED, NOT_CONFIRMED };

// Fake the local flush and each partner separately. Hold back or duplicate
// replies, deliver the upload first, and reconnect from a durable position.
// The log owns commit bytes until the outstanding operation completes.
class OwnerIO {
public:
  virtual ~OwnerIO() = default;
  // The complete recoverable record, including framing and metadata.
  virtual uint64_t recordBytes(const CommitFrames&) const = 0;
  virtual kj::Promise<void> flush(const Commit&) = 0;
  // Skip database zero. The adapter assigns the facet number and retains
  // its parent number and name. It creates the entry only if absent and
  // checks the exact entry on retry. It marks deletion before removing
  // files. Until registration succeeds, expose no commits from this facet
  // through send, retransmission or unuploaded, including later commits.
  virtual kj::Promise<void> ensureFacet(Database, Term) = 0;
  virtual kj::Promise<void> send(std::string partner, const Commit&) = 0;
  virtual void uploaded(std::string partner, const Database&, Term, uint64_t through) = 0;
  virtual uint64_t monotonicMs() const = 0;
  virtual kj::Promise<void> waitUntil(uint64_t monotonicDeadlineMs) = 0;
  // Recheck on every asynchronous resumption and immediately before a
  // confirmation, including one from bucket coverage. Judge the owner's
  // own membership epoch on its lease clock (docs/cluster-state.md §3).
  virtual bool openAndLeased(const TermRecord&) const = 0;
  // Retain the preimage at through until checksum processing is complete.
  virtual std::string oldPage(uint64_t through, uint32_t page) = 0;
  virtual bool hintsDurable(const Database&, Term, uint64_t through) const = 0;
};

class OwnerLog final: public PendingAdmission {
public:
  // Before accepting a write, verify page size, count and aggregate against
  // recovery. Rebuild a missing or stale cache from oldPage, excluding the
  // lock page. Remove truncated pages from the old checksum before dropping
  // their entries. Apply each changed page's last image once.
  OwnerLog(Database, TermRecord, RecoveredDatabase, ltx::Sidecar, PendingLimits, OwnerIO&,
      const ltx::Checksums&);
  ~OwnerLog();
  Pending pending() const;
  Admission reserve(uint64_t recordBytes) override;
  // Allocate the next number once, update checksums, persist, then send.
  // A facet's registry entry must exist before its first commit leaves the
  // owner (§2). Its number exceeds all prior numbers, including deleted ones.
  // With no partners a local flush suffices. Otherwise count only distinct
  // term partners' cumulative confirmations or a verified bucket prefix.
  // Cancelling a request cannot cancel retransmission of a sent commit.
  // Consume this log's live ticket exactly once at commit, before awaiting.
  kj::Promise<Confirmation> append(Ticket, CommitFrames, uint64_t deadlineMs);
  void confirm(std::string partner, rpc::Position::Reader);
  // Coverage confirms the write. Notify partners only through the prefix
  // whose required alarm hints have also reached the bucket (§11), in
  // either order. Hints gate only the notice that permits partner trim.
  // They never gate client confirmation. Ignore stale terms and positions
  // beyond this database's real prefix, including delayed notifications.
  void uploaded(const Database&, Term, uint64_t through);
  void hintsPublished(const Database&, Term, uint64_t through);
  void resume(std::string partner, Term, uint64_t through);
  std::vector<Commit> unuploaded() const;

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
