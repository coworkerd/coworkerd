#pragma once

#include "owner-log.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

// docs/durable-data-format.md §§4.1, 5, 6.3, 6.5, 8, 11. Store raw
// frames and pack only small logs. No merge or bucket deletion.
namespace coworkerd::data {

struct PartnerPosition {
  Database database;
  uint32_t shard;
  Term term;
  uint64_t through;
};
struct PartnerRecovery {
  PartnerPosition durable;
  uint64_t uploadedThrough, notifiedThrough;
};
struct PartnerReply {
  enum Status { PENDING, FLUSHED, TERM_OVER, FULL, INVALID };
  Status status;
  std::optional<PartnerPosition> cumulative;
};

class PartnerIO {
public:
  virtual ~PartnerIO() = default;
  // Observe changes on append and tick. A fake can suspend a group flush
  // or drop all unsynced bytes. Never acknowledge a failed flush.
  virtual bool diskFull() const = 0;
  virtual kj::Promise<void> appendAndFlush(const Commit&) = 0;
  virtual kj::Promise<void> fenceAndFlush(Shard, Term) = 0;
  virtual bool fenced(const Shard&, Term) const = 0;
  // Recover all streams including ones with gaps or only a durable trim.
  // Replay every retained record, including records beyond the contiguous
  // prefix. A first append above one requires evidence of the earlier prefix.
  virtual std::vector<PartnerRecovery> recover() const = 0;
  virtual void replay(const PartnerPosition&, const std::function<void(const Commit&)>&) = 0;
  // One conditional request. Resolve only on success or proven existence.
  // A conflict alone is insufficient. A failed upload leaves records intact.
  virtual kj::Promise<void> createSmallLog(FileKey, std::string ltx) = 0;
  // Persist coverage before reclaiming frames. Only an owner notice proves
  // alarm hints durable. Keep the affected database in finish replies after
  // self-upload until that notice covers it or a later term is open.
  virtual kj::Promise<void> trim(PartnerPosition, bool ownerNotice) = 0;
  virtual kj::Promise<PartnerAnswer> uploadedFor(Shard, Term, std::string cursor, uint32_t limit) = 0;
};

class PartnerLog {
public:
  // Split small logs only at commit boundaries, applying singleRequestBytes
  // to the complete LTX output. Both partners and owners use the same codec.
  PartnerLog(std::string nodeId, PartnerIO&, uint64_t uploadIntervalMs, uint64_t singleRequestBytes,
      const ltx::Codec&);
  ~PartnerLog();
  // Copy borrowed chunks before returning. Confirm a contiguous prefix only
  // after flush. A full disk refuses new records and starts upload at once.
  kj::Promise<PartnerReply> append(rpc::Append::Reader part, uint64_t nowMs);
  // Includes a verified initial bucket prefix for a stream starting mid-history.
  kj::Promise<void> uploaded(PartnerPosition, uint64_t nowMs);
  // Three intervals without notice (90 s by default) trigger an upload.
  // Another append cannot postpone it. Retry failures without losing data.
  kj::Promise<void> tick(uint64_t nowMs);
  // Stop admission, account for in-flight appends, persist the fence and
  // finish uploads before the first page. Support restart and a new successor.
  kj::Promise<PartnerAnswer> finish(Shard, Term previous, Term successor, std::string cursor, uint32_t limit);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
