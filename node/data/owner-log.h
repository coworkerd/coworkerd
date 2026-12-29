#pragma once

#include "commit-guard.h"
#include "keys.h"
#include "ltx.h"
#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <variant>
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
  // Only a commit setting an alarm on database zero has a due time.
  // The caller rejects alarm metadata on facets before SQLite commits.
  // Zero is due now. Persist it for upload even after a restart (§11).
  std::optional<uint64_t> alarmDueUnixMs = std::nullopt;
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
  // The opener verified this exact live facet number, parent and name,
  // checked the permanent deletion mark and resolved deletion requests.
  // A matching registry entry survives deletion and alone proves nothing.
  // History alone cannot attest the binding. External visibility still
  // waits for ensureFacet(), even with this evidence.
  bool facetBindingVerified = false;
  // Restore this durable fence even if no upload debt remains. Resume
  // only in a later open term at through + 1. An owner retaining the
  // shard uploads the preserved prefix before opening that term (§6.1).
  // After a registry conflict, the losing binding needs a fresh number.
  std::optional<Term> lastDiscardedTerm = std::nullopt;
  // The page checksums come from this owner's log of an earlier term, which
  // kept them itself, commit by commit. Nobody else can have written since,
  // so no page is read again.
  bool sidecarKept = false;
};

// The owner log implements this account. Inject one per node into every
// database, including facets. Default limit 4 GiB. Ordinary traffic reaches
// this bound when writes outpace uploads during a slowdown or outage.
// Concurrent reservations also consume headroom, even on a healthy store.
// Tests share a small budget across streams, roll back and race coverage
// with confirmation. Charge whole records including framing and metadata.
class NodeUploadHold {
public:
  virtual ~NodeUploadHold() = default;
  // Before consumption destruction returns just this reservation. At
  // commit transfer it once to the node under (database, term, number).
  // Return excess allowance at transfer. A successful local flush can
  // still be behind a hole or a missing facet registration. Keep its
  // hold until it is irrevocable, or hand it off on teardown.
  virtual void commit(uint64_t number, std::optional<uint64_t> recordBytes = std::nullopt) = 0;
  virtual void flushed() = 0;
  // Call before any confirmation, send or uploader access.
  virtual void expose() = 0;
};
// A recovery check identifies one specific interrupted flush. A later
// write at the same position cannot be settled by an older check.
struct UploadRecord {
  Database database;
  Term term;
  uint64_t number, recordBytes;
  bool operator==(const UploadRecord&) const = default;
};
using FlushCheck = std::shared_ptr<const UploadRecord>;

struct UnpublishedSuffix {
  Database database;
  Term term;
  uint64_t first, last;  // inclusive, including a missing predecessor
  bool operator==(const UnpublishedSuffix&) const = default;
};
enum class SuffixProof { UNKNOWN, RECOVERABLE, PREDECESSOR_LOST, FACET_CONFLICT };

struct PrefixEvidence {
  bool recoverable;
  // Required for a nonempty retained facet prefix. Verify the exact
  // immutable number, parent and name and resolve deletion under §2.
  bool liveFacetBinding;
  // An exact permanent mark ends publication for this number. An old
  // owner can still retire an unpublished missing tail if the retained
  // prefix was already covered before cleanup. An unresolved request
  // or a missing directory is not evidence of either fact.
  std::optional<FacetKey> permanentMark = std::nullopt;
  // Independent proof that every preceding position of this database
  // was covered. An accepted partner upload may be verified after a
  // sweep even when the old owner never received the store's answer.
  bool alreadyCovered = false;
};

class SuffixRecovery {
public:
  virtual ~SuffixRecovery() = default;
  // Stop this stream and settle or fence all writes, sends, uploads and
  // confirmation callbacks. Report contrary evidence before invalidation.
  virtual kj::Promise<void> fence(UnpublishedSuffix) = 0;
  // Check all recoverable history, including bucket coverage. A local
  // miss, a lost create reply or a timeout is never proof of permanent loss.
  virtual kj::Promise<SuffixProof> prove(UnpublishedSuffix) = 0;
  // Before choosing a durable boundary, establish the entire retained
  // prefix through first - 1. A hole there requires an earlier start.
  virtual kj::Promise<PrefixEvidence> retainedPrefix(UnpublishedSuffix) = 0;
  // Durably invalidate exactly this suffix, preserving the valid prefix
  // and forbidding number reuse in this term across restart. Persist the
  // exact range and evidence needed to retry until verification succeeds.
  // Repeating invalidation of that same range must be idempotent.
  virtual kj::Promise<void> invalidate(UnpublishedSuffix) = 0;
  // Verify the recovered image excludes these changes, includes the valid
  // prefix and cannot resurrect the invalidated suffix after restart. A
  // permanently deleted facet must stay closed without replaying its files.
  virtual kj::Promise<bool> verifyPrefix(UnpublishedSuffix) = 0;
};

class FlushRecovery {
public:
  virtual ~FlushRecovery() = default;
  // Resolve only after all old I/O for this write has finished or can
  // no longer reach disk. Cancellation of a request is insufficient.
  virtual kj::Promise<void> settle(FlushCheck) = 0;
  // Verify this exact database, term and position. Return the persisted
  // whole-record size or nullopt for proven absence. Reject uncertainty.
  virtual kj::Promise<std::optional<uint64_t>> inspect(FlushCheck) = 0;
};

enum class RecoveryExposure { UNKNOWN, NEVER_EXPOSED };

class RecoveryPublisher {
public:
  virtual ~RecoveryPublisher() = default;
  // Verify this exact surviving record and the publishable prefix through
  // it, including the live facet binding. Serialize with deletion through
  // the handoff. The proof step must neither mark nor release bytes.
  virtual kj::Promise<PrefixEvidence> publishable(UploadRecord) = 0;
  // Record possible exposure durably before lending any bytes. Repeating
  // this for the same record is safe, including after a lost reply.
  virtual kj::Promise<void> persistExposure(UploadRecord) = 0;
};

struct DeletedStream {
  Database database;
  Term term;
  uint64_t through;
  bool operator==(const DeletedStream&) const = default;
};

struct NamespaceDeletion {
  std::string namespaceId;
  // Absence requires a fresh read of the exact registration for an id
  // known to have been registered. A cache or listing miss is UNKNOWN.
  enum Evidence { UNKNOWN, MARK, KNOWN_REGISTRATION_ABSENT } evidence = UNKNOWN;
};
using DeletionProof = std::variant<std::monostate, FacetKey, NamespaceDeletion>;

class DeletionRecovery {
public:
  virtual ~DeletionRecovery() = default;
  // New reservations are blocked. Stop the log and let admitted callbacks
  // commit or roll back. Settle or exclude all writes, sends and uploads
  // and end outstanding borrows. No live log may publish under this
  // identity. Only then can the budget fix the endpoint for prove().
  virtual kj::Promise<void> fence(Database, Term) = 0;
  // Return verified permanent evidence for this exact number or namespace.
  // On restart an unfinished settlement can supply its persisted proof.
  virtual kj::Promise<DeletionProof> prove(DeletedStream) = 0;
  // Durably close the stream and settle its outstanding charges. Preserve
  // confirmation and possible exposure history and the term fence. Replay
  // idempotently before restoring admission, even if cleanup removed files.
  virtual kj::Promise<void> persist(DeletedStream, DeletionProof) = 0;
};

struct OwnerEvidence;
class NodeUploadBudget {
public:
  virtual ~NodeUploadBudget() = default;
  // Atomically account for pending reservations as well as confirmed bytes.
  // A null hold means NODE_UNUPLOADED_BYTES. Refuse before SQLite commits.
  virtual std::unique_ptr<NodeUploadHold> reserve(Database, Term, uint64_t bytes) = 0;
  // Convert pending to confirmed without charging again. A bucket answer
  // may come first. Hold coverage while the deletion fence waits on
  // borrows. Settle covered records when that fence succeeds or on a
  // later store answer, without waiting for deletion proof. Keep the
  // stream closed through the decision. Retry a failed or cancelled fence.
  virtual void confirmed(const Database&, Term, uint64_t through) = 0;
  virtual void covered(const FileKey&) = 0;
  // A store answer proves its positions published at once, even past the
  // owner's flushed prefix. Their bytes stay charged while the log has
  // them in its tail. covered() returns them once the log has retired the
  // sends and dropped them there. A hold that ends on teardown returns them too,
  // unless a deletion fence still waits on borrows.
  virtual void published(const FileKey&) = 0;
  // Reattach each still-outstanding record once before reopening admission.
  // Duplicate recovery of an existing charge must match without rebilling.
  // After process restart, use NEVER_EXPOSED only with durable evidence
  // that this exact position was never confirmed, sent or uploaded. Restore
  // all charges (even a missing predecessor) before checking the suffix.
  // During the check and after sealing, only an identical, outstanding
  // prefix charge can reattach. Coverage may already have settled it.
  // Missing replies alone are UNKNOWN. An ordinary reattachment leaves
  // existing evidence unchanged. Import records with possible prior
  // exposure as UNKNOWN. Restore the discard fence after all charges go.
  virtual void recover(const Database&, Term, uint64_t number, uint64_t bytes, bool confirmed,
      RecoveryExposure = RecoveryExposure::UNKNOWN) = 0;
  // Await true before sending or uploading a recovered record. Verify
  // publication eligibility before recording exposure. A failed proof
  // leaves the evidence unchanged. A failed persistence call gives no
  // permission to send. Keep the record and retry under the same identity.
  virtual kj::Promise<bool> prepareExposure(UploadRecord, RecoveryPublisher&) = 0;
  // Only an interrupted flush that could never have left the owner
  // yields a check after teardown. Reconcile waits for old writes before
  // inspecting disk. A survivor retains its exposure evidence. A proven
  // absence goes through the same durable discard as any other suffix.
  // A failed discard or prefix verification rejects reconcile(). Keep
  // the charge and retry the same check via interrupted(). The budget
  // and both adapters must outlive the promise.
  virtual FlushCheck interrupted(const Database&, Term, uint64_t number) = 0;
  virtual kj::Promise<void> reconcile(FlushCheck, FlushRecovery&, SuffixRecovery&) = 0;
  // Use after teardown for a blocked suffix, before recovering individual
  // charges. Never discard a prefix or a record exposed to another node,
  // the uploader or a successful caller. A false result grants no refund.
  // Independent publication still settles its own covered positions.
  // After a restart, reattach outstanding charges and retry this operation
  // with the exact persisted range, even for one record, before reopening.
  virtual kj::Promise<bool> discardSuffix(UnpublishedSuffix, SuffixRecovery&) = 0;
  // During cold recovery, after importing outstanding charges and before
  // admitting writes, restore the exact stream and final position from a
  // durable deletion settlement. There may be no debt left. This only
  // restores the fence. Retry settleDeleted() to verify the decision.
  virtual void recoverDeletion(const DeletedStream&) = 0;
  // Only after durable cut settlement and reclamation, including at
  // startup. Close the stream without manufacturing bucket coverage.
  virtual void recoverSuperseded(const OwnerEvidence&) = 0;
  // After all local writers have stopped and the file worker has
  // persisted the terminal namespace decision for this exact stream.
  virtual void reclaimed(const OwnerEvidence&) = 0;
  // Terminal accounting after verified deletion (§§2, 10). This grants
  // no upload, confirmation, withdrawal or reuse of a number. The budget
  // and recovery adapter must outlive the operation.
  virtual kj::Promise<bool> settleDeleted(Database, Term, DeletionRecovery&) = 0;
  // Bytes that are not in the bucket yet, reservations included.
  virtual uint64_t outstanding() const { return 0; }
};
std::unique_ptr<NodeUploadBudget> makeNodeUploadBudget(uint64_t limitBytes = 4ull << 30);

enum class Confirmation { CONFIRMED, NOT_CONFIRMED };

// ensureFacet() marks a failure no retry can clear with this detail: an
// entry for this number with another parent or name, or its permanent
// deletion mark. An unresolved deletion request is no such failure. The
// owner log never retries a marked failure.
constexpr kj::Exception::DetailTypeId FACET_MISMATCH_DETAIL = 0x636f776b2d666d6dull;
void markFacetMismatch(kj::Exception&);
bool isFacetMismatch(const kj::Exception&);

// Fake the local flush and each partner separately. Hold back or duplicate
// replies, deliver the upload first, and reconnect from a durable position.
// The log owns commit bytes until the outstanding operation completes.
// Reads back one record that the owner has written to its file. Any thread may
// call it, one at a time, also after the owner is gone: such a file never
// changes, and it goes only once the bucket has the record. Null if it is gone.
using RecordReader = std::function<std::shared_ptr<const Commit>(uint64_t number)>;

class OwnerIO {
public:
  virtual ~OwnerIO() = default;
  // The records of this stream that flush() has written.
  virtual RecordReader records() const = 0;
  // Runs work that reads them, and not on this loop.
  virtual kj::Promise<void> readFiles(std::function<void()> work);
  // The complete recoverable record, including framing and metadata.
  virtual uint64_t recordBytes(const CommitFrames&) const = 0;
  virtual kj::Promise<void> flush(const Commit&) = 0;
  // The log takes no record after this one.
  virtual void flushFailed(const Commit&, const kj::Exception&) {}
  // Skip database zero. The adapter assigns the facet number and retains
  // its parent number and name. It creates the entry only if absent and
  // checks the exact entry and live status on retry, including .deleted
  // and unexcluded deletion requests. Until registration succeeds, expose
  // no commits through send, retransmission or unuploaded. The owner
  // initiates deletion separately through Uploader::deleteFacet (§§2, 5).
  // Only a marked mismatch is permanent. It rejects waiting requests as
  // post-commit NOT_CONFIRMED and surfaces on unuploaded(), even in drain.
  // Any other failure, such as an uncertain create, a store timeout or a
  // server error, is rechecked on the stream's retry timer.
  virtual kj::Promise<void> ensureFacet(Database, Term) = 0;
  // Cancellation ends the borrow, including any subordinate transfers.
  // Recompute for each send, including retries. The first record in the
  // term and every record with a known uploaded prefix carry this flag.
  virtual kj::Promise<void> send(std::string partner, const Commit&, bool prefixInBucket) = 0;
  virtual void uploaded(std::string partner, const Database&, Term, uint64_t through) = 0;
  virtual uint64_t monotonicMs() const = 0;
  virtual kj::Promise<void> waitUntil(uint64_t monotonicDeadlineMs) = 0;
  // Recheck on every asynchronous resumption. Judge the owner's own
  // membership epoch on its lease clock (docs/cluster-state.md §3). A
  // lease in doubt is still the owner's: it takes records, flushes them
  // and keeps its timers.
  // Remain true while the same owner drains its open term under a live
  // lease. stopConfirming() separately fences client replies and sends.
  virtual bool openAndLeased(const TermRecord&) const = 0;
  // The same with a lease beyond doubt. Ask immediately before a
  // confirmation, before a send, before every write to and delete from the
  // bucket and before acting on the store's answer to one. What it holds
  // back is tried again once the lease is decided.
  virtual bool leaseHeld(const TermRecord& owner) const { return openAndLeased(owner); }
  // The CONTROL fence can precede the drain command reaching LOG.
  // It stops replies without invalidating the lease used for uploads.
  virtual bool mayConfirm() const { return true; }
  virtual void writesPending(bool) {}
  // Retain the preimage at through until checksum processing is complete.
  virtual std::string oldPage(uint64_t through, uint32_t page) = 0;
};

struct ConfirmationWatch;

class OwnerLog final: public PendingAdmission {
public:
  // One per page of the database as this log leaves it.
  const std::vector<uint64_t>& pageChecksums() const;
  // An aggregate cannot verify individual slots. On recovery initialize
  // every checksum slot from the verified oldPage preimage, excluding the
  // lock page. Remove truncated pages from the old checksum before dropping
  // their entries. Apply each changed page's last image once.
  // Node accounting outlives logs and outstanding tickets. A consumed
  // charge survives timeout and teardown. Hand off the tail and its
  // charges to recovery until coverage or verified local retirement.
  OwnerLog(Database, TermRecord, RecoveredDatabase, ltx::Sidecar, PendingLimits, OwnerIO&,
      const ltx::Checksums&, NodeUploadBudget&);
  ~OwnerLog();
  uint64_t monotonicMs() const;
  Pending pending() const;
  // Numbered commits beyond the confirmed prefix, without unused admission
  // tickets. A client timeout does not release the underlying charge.
  Pending unconfirmed() const;
  // Cumulative recovery guarantee, including answers after the caller's
  // deadline. Read on LOG with the corresponding size history.
  uint64_t confirmedThrough(const Database&, Term) const;
  // Observe each advance on LOG, independently of the client's deadline.
  // Keep the returned subscription on the issuing ledger through channel
  // loss. The observer must be synchronous and must not reenter the log.
  [[nodiscard]] std::shared_ptr<const ConfirmationWatch> observeConfirmed(
      const Database&, Term, std::function<void(uint64_t)>);
  // Resolve once the confirmed position reaches this commit, on the same
  // advance that the observer sees. Never resolves while confirmation is
  // held back. Destroying the log first rejects the promise.
  kj::Promise<void> reached(const Database&, Term, uint64_t through);
  // Before changing partners (§6.1), fence replies and admission, then
  // finish registration and upload the tail while still leased. An empty
  // upload page alone is insufficient while a local flush is in flight.
  // Before issuing a facet deletion request (§2), close admission to
  // this number across all openers, call stopConfirming() on its live
  // log and wait for drained(). Keep it fenced through an unknown result.
  // The shard may remain leased and other databases may keep writing.
  // A drained log has no registration in flight and starts none.
  void stopConfirming();
  bool drained() const;
  bool answering() const;  // a write waits for its answer
  bool confirming() const;  // until stopConfirming(), an upload can still confirm a write
  bool granted() const;    // one that was admitted can still arrive
  // Reserve both limits or neither. Rollback releases both exactly once.
  Admission reserve(uint64_t recordBytes) override;
  // Allocate the next number once, update checksums, persist, then send.
  // A facet's registry entry must exist before its first commit leaves the
  // owner (§2). Its number exceeds all prior numbers, including deleted ones.
  // Without partners, wait for a contiguous flushed prefix through this
  // commit, even for the root or a previously verified live facet.
  // For a new facet, wait for registration. Otherwise count only distinct
  // term partners' cumulative confirmations or a verified bucket prefix.
  // Cancelling a request cannot cancel retransmission of a sent commit.
  // Consume this log's live ticket exactly once at commit, before awaiting.
  kj::Promise<Confirmation> append(Ticket, CommitFrames, uint64_t deadlineMs);
  void confirm(std::string partner, rpc::Position::Reader);
  // A stop is not a vote. While the term can still confirm, give its
  // other partners the outstanding suffix without waiting for the timer.
  void partnerStopping(const std::string& partner);
  // A store answer for the right database and term while this epoch is
  // still leased confirms only the file's actual contiguous range. Reject
  // gaps, future positions and late answers from expired epochs. Settle
  // each charge once and notify partners only through this bucket prefix.
  // A snapshot can end past the flushed prefix. Record that proof with
  // the node at once, remember its end and settle each later flush through
  // it, with its node charge, as it lands.
  // Before a small log, merged log or snapshot first covers a commit
  // setting an alarm, the uploader makes its hint durable in the bucket
  // (§11). This includes a snapshot covering a still unlogged commit.
  void uploaded(const FileKey&);
  // An order refusal requests a resend after this database/term position.
  // It is neither a cumulative confirmation nor an upload notice.
  // Only a new authenticated connection can retire the old transport.
  // Repeated refusals on the same connection preserve in-flight sends.
  enum class ResumeReason { REFUSAL, RECONNECTED };
  void resume(std::string partner, rpc::Position::Reader, ResumeReason = ResumeReason::REFUSAL);
  // At most limit consecutive positions strictly after the cursor, skipping
  // already uploaded history. Never expose an unregistered facet. The log does
  // not keep the contents, OwnerIO::records() reads them.
  std::vector<uint64_t> unuploaded(uint64_t after, uint32_t limit) const;

  // What the log keeps of a released position.
  struct ReleasedEnd {
    uint32_t pageSize;
    uint64_t checksum;
    uint32_t pageCount;
    int64_t unixMs;
    std::optional<uint64_t> alarmDueUnixMs = std::nullopt;
  };
  ReleasedEnd releasedEnd(const Database&, Term, uint64_t position) const;

  // A timer needs a prefix, not copies of all its WAL frames. The newest
  // admission sets the idle clock, but only contiguous released commits
  // can be packed. A pinned read has the stricter confirmation boundary.
  struct Publication {
    uint64_t released, confirmed, lastWriteMs, databaseBytes;
  };
  Publication publication() const;

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
