#pragma once

#include "owner-log.h"
#include "cached-position.h"
#include "owner-writes.h"
#include "facet-registry.h"
#include "../durable-transaction.h"

namespace coworkerd::data {

// Bound to the original home channel by the caller. The shipper open id
// and the SQLite reservation id are independent. Never use a frame number
// to look up a ticket on a different open.
struct ShipperOpen {
  uint64_t id;
  Database db;
  std::string objectName, storageId;
  std::optional<FacetName> facet;
  // Filled from the verified kernel reopen on this exact channel.
  // No part of this cursor is accepted from a frames message.
  struct Prepared {
    Database db;
    LocalPosition position;
    uint32_t pageSize, frames;
    std::string header, end;
  };
  std::optional<Prepared> prepared = {};
  // The child's local tree index need not use the durable database numbers.
  struct Local { uint32_t facet, parent; };
  std::optional<Local> local = {};
};

struct NodeImage;

// CONTROL owns both ends for the lifetime of this call. Preserve the
// original ledger and owner after EOF or a failed delivery. Reconciliation
// is separate from teardown and must use the exact interrupted attempt.
kj::Promise<uint64_t> serveWriter(NodeImage image, ShipperOpen open, OwnerWrites& writes,
    SizeHistory& history, ObjectSize& sizes, OwnerLog& owner, kj::Own<kj::AsyncIoStream> admission,
    kj::Own<kj::AsyncIoStream> frames, std::function<uint64_t()> deadline);

// A fresh WAL starts at frame 1. Keep the verifier for this entire open.
// Receive in shipper order, with exactly one delivery in flight. On any
// interrupted delivery retire the receiver and reconcile the original log.
class WriterFrames {
public:
  using Current = std::function<bool()>;
  static kj::Own<WriterFrames> bind(NodeImage& image, ShipperOpen open, OwnerWrites& writes,
      SizeHistory& history, ObjectSize& sizes, OwnerLog& owner);
  WriterFrames(ShipperOpen open, OwnerWrites& writes, SizeHistory& history,
      OwnerLog& owner, Current current, Current leased, WalDelivery& delivered)
      : open(std::move(open)), writes(writes), owner(owner),
        current(std::move(current)), leased(std::move(leased)),
        through(history.current().through), delivered(delivered) {
    KJ_REQUIRE(this->open.id && this->open.db == history.current().database &&
        bool(this->open.db.number) == this->open.facet.has_value() &&
        !this->open.objectName.empty() && !this->open.storageId.empty() && this->current && this->leased);
    if (this->open.prepared) {
      auto& p = *this->open.prepared;
      KJ_REQUIRE(p.db == this->open.db && p.position.through == through && through &&
          p.pageSize == history.current().pageSize &&
          (p.frames ? wal.resumeValidation(p.header, p.pageSize, p.frames, p.end)
                    : p.header.empty() && p.end.empty()), "invalid prepared WAL");
    }
  }
  KJ_DISALLOW_COPY_AND_MOVE(WriterFrames);

  struct Reply {
    uint64_t request;
    Confirmation confirmation;
  };
  kj::Promise<Reply> deliver(std::string body, uint64_t deadlineMs);
  // The last ACK may already be on the socket when the child times out.
  // The child can also give up before queuing its settled frames.
  bool canGiveUp(uint64_t request) const {
    return request && (request == lastRequest || (request > lastRequest && pendingBytes()));
  }
  // Read one length-prefixed MSG_FRAMES on a dedicated shipper channel.
  // Return false on clean EOF. A reply means every commit was confirmed.
  kj::Promise<bool> receive(kj::AsyncIoStream& stream, std::function<uint64_t()> deadline);
  uint64_t position() const { return through; }
  uint64_t pendingBytes() const { return writes.committedBytes(); }

  // Move the verification state of the same SQLite open to a newly
  // registered ledger. Never reset frame, request or proposal numbers.
  static kj::Own<WriterFrames> continueOpen(WriterFrames& old, NodeImage& next,
      OwnerWrites&, SizeHistory&, ObjectSize&, OwnerLog&);

  // Only after ordered CLOSE. A ledger that has seen even a refused
  // proposal belongs to that open and must follow the full drain path.
  bool retireReadOnly() {
    if (writes.last || !writes.drainable() || writes.fenced() || delivered.last()) return false;
    writes.confirmations.reset();
    return true;
  }

private:
  ShipperOpen open;
  OwnerWrites& writes;
  OwnerLog& owner;
  Current current, leased;
  WalValidator wal;
  uint64_t through, lastRequest = 0, generation = 0;
  WalDelivery& delivered;
  bool ready = true;
};

}  // namespace coworkerd::data
