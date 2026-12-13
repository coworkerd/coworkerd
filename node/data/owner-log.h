#pragma once

#include "keys.h"
#include "ltx.h"
#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/async.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

// docs/durable-data-format.md §§4.1, 4.3, 8. One stream per database.
// Admission precedes SQLite commit. After admission, a timeout changes the
// client's result only. Resend the same pages and checksums under that number.
namespace coworkerd::data {

struct PendingLimits {
  uint64_t bytes, count, ageMs;
};
struct Pending {
  uint64_t bytes, count, oldestAgeMs;
};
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
enum class Confirmation { CONFIRMED, NOT_CONFIRMED };

// Fake the local flush and each partner separately. Hold back or duplicate
// replies, deliver the upload first, and reconnect from a durable position.
// The log owns commit bytes until the outstanding operation completes.
class OwnerIO {
public:
  virtual ~OwnerIO() = default;
  virtual kj::Promise<void> flush(const Commit&) = 0;
  virtual kj::Promise<void> send(std::string partner, const Commit&) = 0;
  virtual void uploaded(std::string partner, const Database&, Term, uint64_t through) = 0;
  virtual uint64_t monotonicMs() const = 0;
};

class OwnerLog {
public:
  OwnerLog(Database, TermRecord, uint64_t through, uint64_t checksum, ltx::Sidecar, PendingLimits, OwnerIO&);
  ~OwnerLog();
  Pending pending() const;
  bool canAdmit(uint64_t bytes) const;
  // Allocate the next number once, update checksums, persist, then send.
  // With no partners a local flush suffices. Otherwise count only distinct
  // term partners' cumulative confirmations or a verified bucket prefix.
  kj::Promise<Confirmation> append(CommitFrames, uint64_t deadlineMs);
  void confirm(std::string partner, rpc::Position::Reader);
  void uploaded(Term, uint64_t through);
  void resume(std::string partner, Term, uint64_t through);
  std::vector<Commit> unuploaded() const;

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
