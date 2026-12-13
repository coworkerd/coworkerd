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
struct RecoveryPage {
  std::vector<PartnerRecovery> positions;
  std::string next;  // empty at end
};
struct PartnerReply {
  // Only FLUSHED carries a cumulative position. LEASE_EXPIRED maps to
  // AppendResult.refused with no cumulative position. It neither leaves
  // an acknowledgement pending nor durably closes the owner's term.
  enum Status { PENDING, FLUSHED, TERM_OVER, FULL, INVALID, LEASE_EXPIRED };
  Status status;
  std::optional<PartnerPosition> cumulative;
};

class PartnerIO {
public:
  virtual ~PartnerIO() = default;
  // Observe changes on append and tick. A fake can suspend a group flush
  // or drop all unsynced bytes. Never acknowledge a failed flush.
  virtual bool diskFull() const = 0;
  // Charge totalBytes of WAL plus framing and metadata against the configured
  // record limit, with overflow checked. Use the owner's accounting rules,
  // independently injectable without linking the owner or commit guard.
  // Borrow the reader for this call only. No allocation based on totalBytes.
  virtual bool acceptsRecord(rpc::Append::Reader part) const = 0;
  // Bind this interface to the partner's original membership epoch and
  // judge it on its lease clock at each call (docs/cluster-state.md §3).
  // A later epoch cannot authorize an old reply.
  virtual bool membershipValid() const = 0;
  // Commit owns the assembled WAL bytes and metadata. The caller keeps it
  // alive through the flush. Success leaves durable evidence of the database
  // and the numbers held, even beyond a hole. The records themselves suffice.
  virtual kj::Promise<void> appendAndFlush(const Commit&) = 0;
  virtual kj::Promise<void> fenceAndFlush(Shard, Term) = 0;
  virtual bool fenced(const Shard&, Term) const = 0;
  // Cold append and notice paths look up one stream by database, shard and
  // full term. Ignore through. Match the durable view returned by recover,
  // including trim-only streams, records beyond gaps and both prefixes.
  // Only confirmed absence returns nullopt. A failed read must fail the call.
  virtual std::optional<PartnerRecovery> lookup(const PartnerPosition&) const = 0;
  // Page the background scan. Replay only the requested stream.
  // Replay every retained record, including records beyond the contiguous
  // prefix. A prefix starting above one requires proof of earlier coverage.
  // If only commit 2 survives restart, report its database. Neither the
  // cumulative acknowledgement nor the uploaded prefix can skip commit 1.
  virtual RecoveryPage recover(std::string cursor, uint32_t limit) const = 0;
  virtual void replay(const PartnerPosition&, const std::function<void(const Commit&)>&) = 0;
  // One conditional request. Resolve only on success or proven existence.
  // A conflict alone is insufficient. A failed upload leaves records intact.
  virtual kj::Promise<void> createSmallLog(FileKey, std::string ltx) = 0;
  // Persist only proven contiguous bucket coverage before reclaiming frames.
  // A notice may also advance notifiedThrough. Stale notices cannot regress
  // either prefix or revive a retired entry. Never trim across a gap.
  virtual kj::Promise<void> trim(PartnerPosition, bool ownerNotice) = 0;
  // Page all databases held OR uploaded, including untrimmed records.
  // Self-upload preserves this evidence. Keep it across restart and repeat
  // finish requests (even from a newer successor) until an owner notice
  // covers every affected number or a later term of this shard is OPEN.
  // Use a stable cursor so retiring an earlier entry cannot skip a later one.
  virtual kj::Promise<PartnerPage> uploadedFor(Shard, Term, std::string cursor, uint32_t limit) = 0;
};

class PartnerLog {
public:
  // Split small logs only at commit boundaries, applying singleRequestBytes
  // to the complete LTX output. Both partners and owners use the same codec.
  PartnerLog(std::string nodeId, PartnerIO&, uint64_t uploadIntervalMs, uint64_t singleRequestBytes,
      const ltx::Codec&);
  ~PartnerLog();
  // Check membership on receipt. In 64-bit arithmetic require offset <=
  // totalBytes and chunk <= totalBytes - offset. Limit a piece to 4 MiB.
  // Check acceptsRecord before copying any bytes, allocating a record or
  // retaining assembly state. singleRequestBytes only limits encoded logs.
  // Copy accepted bytes before returning. Recheck membership immediately
  // before delivering each acknowledgement, with no intervening await.
  // Check every group member, duplicate sharing a flush and durable replay
  // independently. If transport queues the result, recheck at send too.
  // A full disk refuses new records and starts upload at once.
  kj::Promise<PartnerReply> append(rpc::Append::Reader part, uint64_t nowMs);
  // Includes a verified initial bucket prefix for a stream starting mid-history.
  kj::Promise<void> uploaded(PartnerPosition, uint64_t nowMs);
  // Three intervals without notice (90 s by default) trigger an upload.
  // Another append cannot postpone it. Retry failures without losing data.
  kj::Promise<void> tick(uint64_t nowMs);
  // Stop admission, account for in-flight appends, persist the fence and
  // verify every held range was uploaded before answering any page.
  // Failure does not complete the term. A successor request alone is no
  // evidence of OPEN. Support restart and a new successor.
  kj::Promise<PartnerPage> finish(Shard, Term previous, Term successor, std::string cursor, uint32_t limit);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
