#pragma once

#include "owner-stream.h"
#include "replay-job.h"

namespace coworkerd::data {

inline constexpr uint64_t D1_RETENTION_MS = 7ull * 24 * 60 * 60 * 1000;
UploadPolicy writerPolicy(const state::NamespaceRegistration&);

// The uploader and writer keep this same holder alive after the first
// request finishes. Release or epoch rotation revokes its cuts in place.
struct NodeImage {
  std::shared_ptr<const ReplayResult> image;
  std::shared_ptr<ShardOpenings> holder;
  File cut;
  TermRecord winner;
  state::Bucket expected;
  // A prepared slot has no write authority until the final serve.
  // Its owning loop checks again on each proposal and live request.
  std::function<bool()> writerCurrent;
  // Settled WAL may still need the old log after admission closes.
  // This never grants another write or a client confirmation.
  std::function<bool()> ownerCurrent;
  std::shared_ptr<bool> writerBound = std::make_shared<bool>(false);
  std::optional<FacetName> facet = {};
  // Called at most once in prepare. Keep the returned owner until
  // evictOwner completes or the shard settles it during a transition.
  // Pin its I/O, budget and local slot across a suspended drain.
  using Attach = std::function<std::shared_ptr<OwnerStream>(std::shared_ptr<OwnerIO>,
      std::shared_ptr<NodeUploadBudget>, PendingLimits, UploadPolicy, PublicationHooks)>;
  Attach attachOwner = {};
  std::function<kj::Promise<void>()> evictOwner = {};
  // Retain the slot and the original interrupted() check after tearing
  // down a failed stream. Reconciliation alone cannot reopen the slot.
  std::function<kj::Promise<void>(FlushCheck, SuffixRecovery&)> reconcileFlush = {};
  std::function<bool(SizeHistory&, OwnerLog&)> ownsWriter = {};
  // The frame validator supplies the physical tip after confirmation.
  // A checkpoint request must match it before recycling the WAL.
  std::shared_ptr<WalDelivery> delivered = std::make_shared<WalDelivery>();
  std::function<kj::Promise<void>(WalCursor)> recordCursor = {};
  std::function<uint64_t(uint64_t)> checksumAt = {};
};

struct CheckpointBinding {
  std::weak_ptr<OwnerStream> stream;
  bool saving = false;
  std::optional<WalCursor> recorded;
};
kj::Promise<void> recordWal(std::shared_ptr<CheckpointBinding>,
    std::shared_ptr<const WalDelivery>, std::function<bool()>, ReplayJob, RunReplay, WalCursor);

struct WriterDispatch;

// One local slot per database. Concurrent callers share its first open.
// prepare stages the verified prefix and hands its listing to the uploader.
// The slot must stay private until serve() and discard failed preparations.
// An existing stream with local debt must be settled before replacing it.
struct NodeOpen {
  Database db;
  Term term;
  uint32_t emptyPageSize;
  std::shared_ptr<LocalDatabase> slot;
  std::optional<FacetName> facet;
  std::function<kj::Promise<void>(NodeImage, std::span<const ListedObject>)> prepare;
  OpenObserve observe = {};
  // Must outlive this slot and resolve the current authenticated
  // registration on each attempt for a term with partners.
  OwnerDelivery::Resolve peer = {};
  ReopenKernel reopen = {};
  std::shared_ptr<const WriterDispatch> process = {};
};

}  // namespace coworkerd::data
