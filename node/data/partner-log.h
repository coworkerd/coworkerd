#pragma once

#include "owner-log.h"

#include <kj/async.h>
#include <kj/debug.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// docs/durable-data-format.md §§4.1, 5, 6.3–6.5, 8, 11. Store raw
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
  // Include covered frames left by a crash. Zero denotes an empty journal.
  uint64_t firstRetained = 0, lastRetained = 0;
  // Post-checksum of uploadedThrough, including a boundary record that
  // reached disk after its notice, even before a second trim.
  std::optional<uint64_t> uploadedChecksum = std::nullopt;
  // First outstanding receipt and last advancing notice on this clock.
  // An unknown receipt time after restart makes the range immediately due.
  std::optional<uint64_t> firstReceiptMs = std::nullopt, lastNoticeMs = std::nullopt;
  // Size at uploadedThrough when known from a local boundary record.
  // A checksum or a prefix proof alone supplies no page size.
  std::optional<uint32_t> uploadedPageSize = std::nullopt;
  // Durable §§4.1, 6.1, for a permanently deleted facet. closeDeleted()
  // sets the closure bound, an upper bound on admitted records; the stream
  // stays closed from then on. settleDeleted() sets the durable settlement
  // position, which must reach the closure bound and durable.through.
  std::optional<uint64_t> closedThrough = std::nullopt;
  std::optional<uint64_t> settledThrough = std::nullopt;
};
using PartnerScope = std::pair<Shard, Term>;
struct PartnerLimits {
  // Independent of the format and of the store request size. Incomplete
  // assemblies and complete writes waiting on the disk share both limits.
  // Each upload stages at most
  // 32 commits and stagingBytes of WAL, or one larger commit on its own.
  // At most two incomplete attempts per database across all terms.
  // Charge each transfer's entire declared size before copying. Release
  // partials on coverage, close or idle timeout. Completed writes keep
  // their charge through flush even if the sender disconnects.
  // For example two concurrent imports near 64 MiB can consume nearly
  // all 128 MiB. Small interrupted transfers can hit the count limit
  // first. A lost connection frees its slots when the sinks disappear.
  uint64_t assemblyBytes = 128u << 20;
  uint64_t assemblyIdleMs = 90000;
  uint32_t assemblyCount = 1024;
  // A delayed group flush can outlive several sender timeouts. Bound
  // the extra replies sharing each write, separately from its one payload.
  uint32_t duplicateWaiters = 16;
  // A busy database with 32 small writes will start a new batch on
  // write 33. Imports of 5 MiB each will stage one commit at a time.
  // Halve oversized encoded ranges until a single request fits.
  uint64_t stagingBytes = 8u << 20;
  // A disk outage during concurrent takeovers can leave many decisions
  // awaiting persistence. Refuse new finish requests before acceptance
  // at this bound. Existing decisions always admit a retry.
  uint32_t pendingFences = 128;
  // Restart can find hundreds of fenced databases with large WALs.
  // Limit concurrent publishers before reading the first frame. Reserve
  // separate capacity for finish requests during a slow global drain.
  uint32_t recoveryUploads = 4;
  uint32_t finishUploads = 2;
  // A takeover storm can leave many fenced terms waiting on a few
  // slow creates. Bound accepted scopes until their forced upload
  // succeeds. Each active scope holds at most one 32-row page. Allow
  // the default 128 pending fences alongside 128 outstanding drains.
  uint32_t pendingScopes = 256;
};
struct PartnerActivity {
  uint64_t liveStreams, pendingFences, settlementVisits;
  uint64_t retainedAppends, retainedBytes, pendingScopes;
  // Lifetime queue insertions and transfers of a slot to a waiting publisher.
  uint64_t queuedUploads = 0, slotHandoffs = 0;
  uint64_t termOver = 0;  // appends of a fenced term that were refused
};
struct RecoveryPage {
  std::vector<PartnerRecovery> positions;
  std::string next;  // empty at end
};
struct PartnerReply {
  // Only FLUSHED carries a cumulative position. LEASE_EXPIRED maps to
  // AppendResult.refused with no cumulative position. It neither leaves
  // an acknowledgement pending nor durably closes the owner's term.
  // ADMISSION_CLOSED refuses all terms on permanent departure.
  // FULL is a limit on memory. DISK_FULL is a write that did not fit on the disk.
  enum Status { PENDING, FLUSHED, TERM_OVER, FULL, INVALID, LEASE_EXPIRED, OUT_OF_ORDER, ADMISSION_CLOSED, DISK_FULL };
  Status status;
  std::optional<PartnerPosition> cumulative;
  std::optional<PartnerPosition> resumeFrom = std::nullopt;  // only OUT_OF_ORDER, not an ACK
};

struct PartnerNamespace {
  enum Status { UNVERIFIED, REGISTERED, MARKED_DELETED, REMOVED };
  Status status;
  uint32_t shardCount = 0;  // required for REGISTERED
};

// Image endpoints of eligible original files hidden by a later merge.
struct PartnerOriginal {
  File file;
  uint64_t preChecksum, checksum;
  uint32_t pageSize, pageCount;
  bool replayEnd = false, agreesWithReplay = true;
};

// A verified predecessor or selected same-term file. A higher-term
// exclusion is separate evidence and grants no publication credit.
struct PartnerImage {
  uint64_t through;
  uint64_t checksum;  // post-apply checksum at through
  uint32_t pageSize;
  uint64_t supersededFrom = 0;
  std::vector<PartnerOriginal> originals = {};
  bool snapshot = false, merged = false;  // which file of a later term it is, neither: a cut
};
struct PartnerListedFile {
  std::string name, etag;  // relative name and the validator returned by LIST
  uint64_t size = 0;
};
struct PartnerListingPage {
  std::vector<PartnerListedFile> files;  // in key order, including unknown names
  std::string next;  // empty at end
};

class PartnerIO {
public:
  virtual ~PartnerIO() = default;
  // Whether the last append found no room. Each append tries again, so this
  // ends by itself. A fake can suspend a group flush or drop all unsynced
  // bytes. Never acknowledge a failed flush.
  virtual bool diskFull() const = 0;
  // Bucket §9 and durable §10. REGISTERED requires a live registration
  // with its stable shard count and no observed deletion. MARKED_DELETED
  // means the authoritative deletion mark was observed. REMOVED requires
  // a fresh exact read confirming the absence of this previously registered,
  // never-reused ID. Return UNVERIFIED on a cache miss or incomplete list.
  // Propagate read failures. Never reopen a deleted ID on a stale reply.
  virtual PartnerNamespace namespaceState(std::string_view namespaceId) const = 0;
  // Only for MARKED_DELETED or REMOVED. Durably forget one exact local
  // stream (ignore through), including frames, prefixes and roster, without
  // recording upload or touching the bucket. Idempotent across restart.
  // Settle or fence all admitted disk work, even worker-owned copies for
  // a stream with no row in recovery. Success prevents a later write
  // from recreating it. Cancelling an append wait alone cannot do so.
  virtual kj::Promise<void> discardDeleted(PartnerPosition) = 0;
  // Durable §§2.1, 4.1, 6.1. Read the permanent deletion mark of this exact
  // facet, object and number (never database zero), in the bucket. Resolve true only for
  // a confirmed mark and false only for its confirmed absence. Propagate a
  // failed or uncertain read, never report it as absence. Called right
  // before each create of a facet's small log, with no other bucket request
  // in between, and before each finish page that names the facet.
  virtual kj::Promise<bool> facetDeleted(Database) = 0;
  // Only for a facet whose mark facetDeleted() confirmed in a live
  // namespace, before any other settlement step. Durably record through
  // as the closure bound of this exact stream, never lowering an earlier
  // one, creating the row if there is none. From then on lookup() and
  // recover() report closedThrough. Idempotent. Never touch the bucket.
  virtual kj::Promise<void> closeDeleted(PartnerPosition) = 0;
  // Only after closeDeleted(), with through at least the closure bound.
  // Settle or fence all admitted disk work of this exact stream, even
  // worker-owned copies, then persist settledThrough: through or the
  // journal's last admitted position, whichever is higher. Reclaim the
  // frames. Keep the row with both bounds and its entry in uploadedFor()
  // as evidence of possible exposure. Never admit to the stream again.
  // Idempotent across restart. Never touch the bucket.
  virtual kj::Promise<void> settleDeleted(PartnerPosition) = 0;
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
  // alive through the flush. On cancellation release the borrow immediately.
  // Only confirmed namespace deletion, a closed facet (closeDeleted()) or
  // shutdown can cancel the disk wait.
  // Preserve the database and any certified
  // uploaded prefix with the record so restart cannot invent a hole.
  // Record the first outstanding receipt, without postponing it on later
  // writes. Persist a proof and its pre-checksum together. If a write
  // lands at the covered boundary, persist its post-checksum there too.
  // On rejection the disk outcome can be unknown. Subsequent
  // lookup and recover must see any durable write, including a lost reply.
  virtual kj::Promise<void> appendAndFlush(const Commit&, bool prefixInBucket, uint64_t nowMs) = 0;
  // Settle a rejected append at this exact position, including worker
  // copies. Wait for completion or fence it against later writes. Release
  // all copies and expose any durable result to lookup and recover before
  // returning success. Never discard a durable record. Idempotent even if
  // the reply was lost. After a crash recover or fence outstanding work
  // before exposing the journal. A failed barrier remains retryable.
  virtual kj::Promise<void> settleFailedAppend(PartnerPosition) = 0;
  // A successor request or an end mark alone does not establish OPEN.
  virtual kj::Promise<bool> hasSuccessor(Shard, Term) { return false; }
  // Only after a durable refusal and a verified higher-term exclusion.
  // Persist the exact bound before reclaiming the remaining suffix.
  virtual kj::Promise<std::string> supersede(PartnerPosition) {
    KJ_FAIL_REQUIRE("no local settlement store");
  }
  // Report only durable settlements, or a conflict that prevents one.
  virtual void reportSettlement(const PartnerPosition&, uint64_t first, const char* proof, bool conflict,
      const std::string& directory = {}) {}
  virtual kj::Promise<void> fenceAndFlush(Shard, Term) = 0;
  virtual bool fenced(const Shard&, Term) const = 0;
  // Permanent, node-wide and idempotent. Resolve only after the decision
  // survives a restart. Already admitted writes may still finish. Return
  // false only for a known open gate. Propagate any read error.
  virtual kj::Promise<void> closeAdmissionAndFlush() = 0;
  virtual bool admissionClosed() const = 0;
  // Cold append and notice paths look up one stream by database, shard and
  // full term. Ignore through. Match the durable view returned by recover,
  // including trim-only streams, retained records and both prefixes.
  // Only confirmed absence returns nullopt. A failed read must fail the call.
  virtual std::optional<PartnerRecovery> lookup(const PartnerPosition&) const = 0;
  // Page the background scan with a cursor stable across trim and discard.
  // Replay only the requested stream.
  // The position covers durable records and proven bucket coverage. A
  // retained suffix starts above one only with proof of the prior prefix.
  // The flag proves coverage through n-1 for this database and term. It is
  // not an owner notice and alone neither adds nor retires a held database.
  // Index by scope when supplied. Enumerate streams still holding frames,
  // including covered ones, and every closed facet stream (closedThrough)
  // while its row exists, metadata-only or not. Also surface metadata-only
  // streams of deleted namespaces for reclamation. Resolve uncertain registrations before
  // declaring such cleanup complete. Read one exact commit by position
  // without walking its predecessors. Missing or unreadable frames fail.
  virtual RecoveryPage recover(const std::optional<PartnerScope>& scope,
      std::string cursor, uint32_t limit) const = 0;
  virtual Commit readCommit(const PartnerPosition&) const = 0;
  // Durable §§3, 6.3, outstanding uploads. Before a create whose
  // predecessor has no page size known locally, for example after a
  // notice or a prefix proof alone, the caller reads the database as a
  // non-owner. It lists the directory until two successive complete
  // listings show the same names. One page of one listing, following the
  // cursor; propagate failures.
  virtual kj::Promise<PartnerListingPage> listDatabase(Database, std::string cursor) = 0;
  // Two successive complete listings agreed on the names. Preserve the
  // second scan's metadata. HEAD must match the selected length and ETag.
  // Verify the eligible chain among exactly these names through this
  // position, including checksums. Return the verified image ending there.
  // If none ends there but a file of the same term on the selected chain
  // covers the next position, return that file's end instead: the bucket
  // already holds those records. Return nothing if neither exists. Fail on
  // a failed read, a gap or a conflict. The caller compares checksums with
  // its records. Until a retry succeeds, a failure or an empty result
  // blocks the create and so the first page of a finish answer.
  virtual kj::Promise<std::optional<PartnerImage>> verifyChain(PartnerPosition,
      std::vector<PartnerListedFile> files) = 0;
  // With an existing successor, check original files of the retained
  // term through the last local record as well as the selected history.
  virtual kj::Promise<std::optional<PartnerImage>> verifyRetained(PartnerPosition pos, uint64_t,
      std::vector<PartnerListedFile> files) {
    return verifyChain(std::move(pos), std::move(files));
  }
  // For both bucket operations recheck namespaceState at actual send
  // if queued. Never issue another write after observing deletion.
  // Before each self-upload of database zero create a due-now hint under
  // the records' term and the last commit of the outgoing log. Await its
  // presence for each split range, even if no alarm is known. Skip facets (§11).
  virtual kj::Promise<void> ensureHint(AlarmHint) = 0;
  // Create logs in order, only after prior coverage is known.
  // One conditional request. Resolve only on success or proven existence.
  // A conflict alone is insufficient. A failed upload leaves records intact.
  virtual kj::Promise<void> createSmallLog(FileKey, std::string ltx) = 0;
  // Persist only proven contiguous bucket coverage before reclaiming frames.
  // A notice may also advance notifiedThrough. Stale notices cannot regress
  // either prefix or revive a retired entry. Never trim across a gap.
  // Remember the boundary checksum when known. An advancing notice
  // records nowMs. Repeating a trim must reclaim even late covered frames.
  // Return a consistent position/checksum pair after applying the trim.
  virtual kj::Promise<PartnerRecovery> trim(PartnerPosition, bool ownerNotice, uint64_t nowMs) = 0;
  // Page all databases held OR uploaded, including untrimmed records.
  // Self-upload preserves this evidence. Keep it across restart and repeat
  // finish requests (even from a newer successor) until an owner notice
  // covers every affected number or a later term of this shard is OPEN.
  // Use a stable cursor so retiring an earlier entry cannot skip a later one.
  virtual kj::Promise<PartnerPage> uploadedFor(Shard, Term, std::string cursor, uint32_t limit) = 0;
};

// Bind one of these to a sending attempt (for example one DataLogSink
// capability). Keep it alive for its callbacks. Never share it with a
// retry, even if the first pieces match. Destruction abandons a partial.
class PartnerAttempt {
public:
  PartnerAttempt() = default;
  PartnerAttempt(const PartnerAttempt&) = delete;
  PartnerAttempt& operator=(const PartnerAttempt&) = delete;
  ~PartnerAttempt();
  void abandon();

private:
  friend class PartnerLog;
  bool started = false;
  std::function<void()> release;
};

class PartnerLog {
public:
  // Split small logs only at commit boundaries, applying singleRequestBytes
  // to the complete LTX output. The caller supplies the store's configured
  // single-request limit. Both sides use the same codec.
  PartnerLog(std::string nodeId, PartnerIO&, uint64_t uploadIntervalMs, uint64_t singleRequestBytes,
      const ltx::Codec&, PartnerLimits = {});
  ~PartnerLog();
  // Current occupancy and lifetime stream visits while settling appends.
  PartnerActivity activity() const;
  // Per database and term accept the next record, or a higher one with
  // prefixInBucket proving everything below it uploaded. Require the same
  // metadata on every piece. A repeat at or below position changes nothing.
  // Reject any other gap without retaining the record and return the
  // current durable position (possibly zero) via resumeFrom. An in-flight
  // flush is no proof. Reject or wait and recheck. A failed flush must
  // never strand an accepted successor without prefixInBucket evidence.
  // Check membership on receipt. In 64-bit arithmetic require offset <=
  // totalBytes and chunk <= totalBytes - offset. Limit a piece to 4 MiB.
  // Check acceptsRecord before copying any bytes, allocating a record or
  // retaining assembly state. singleRequestBytes only limits encoded logs.
  // Copy accepted bytes before returning. Recheck membership immediately
  // before delivering each acknowledgement, with no intervening await.
  // Check every group member, duplicate sharing a flush and durable replay
  // independently. If transport queues the result, recheck at send too.
  // Verify each complete commit fits a conditional create before flush.
  // A full disk refuses new records and starts upload at once.
  // A null attempt accepts only whole, single-piece records. A known
  // durable position can answer a retry without storing another partial.
  kj::Promise<PartnerReply> append(rpc::Append::Reader part, uint64_t nowMs,
      PartnerAttempt* attempt = nullptr);
  // Includes a verified initial bucket prefix for a stream starting mid-history.
  kj::Promise<void> uploaded(PartnerPosition, uint64_t nowMs);
  // Retry up to 16 pending term refusals and up to 16 unfinished
  // scoped uploads per tick in separate rotations, even if the
  // successor has already opened with other partners. During departure,
  // keep retrying fences independently of the final drain. Also inspect
  // up to 16 retained stream positions per tick for durable refusals
  // without an in-memory retry key after restart. Resume discovery at
  // the next position. Only leavePermanently establishes completion.
  // Reclaim abandoned partial transfers after assemblyIdleMs.
  // Three intervals without notice (90 s by default) trigger an upload.
  // Another append cannot postpone it. Retry failures without losing data.
  kj::Promise<void> tick(uint64_t nowMs);
  // Stop admission, account for in-flight appends, persist the fence and
  // verify every held range was uploaded before answering any page.
  // Before the fence is durable a crash may forget this request. A lost
  // answer never reopens a durable fence. Cancelling a request does not
  // cancel its forced upload. A successor request alone is no
  // evidence of OPEN. Support restart and a new successor.
  kj::Promise<PartnerPage> finish(Shard, Term previous, Term successor, std::string cursor, uint32_t limit);
  // CONTROL first closes admission, then sends notices while LOG settles
  // admitted writes. Neither result proves the journal has been uploaded.
  kj::Promise<void> closeForDeparture();
  kj::Promise<void> settleForDeparture();
  // Permanent departure only. Immediately stop admitting all appends,
  // persist that decision, settle admitted writes and upload every held
  // range. Retry after failure or restart. The caller handles retirement.
  kj::Promise<void> leavePermanently();

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
