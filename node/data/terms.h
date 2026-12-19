#pragma once

#include "keys.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// docs/durable-data-format.md §§4.1, 6.1–6.5, 11 and docs/bucket-format.md §§9, 11.
// A term fixes its partners and confirmation count for its entire lifetime.
namespace coworkerd::data {

struct Member {
  std::string nodeId;
  uint64_t nodeEpoch;
  bool operator==(const Member&) const = default;
};
struct Quorum {
  uint32_t partners, confirmations;
};
struct TermRecord {
  Shard shard;
  uint64_t number;
  Member owner;
  std::string instance, nonce, reason;  // fresh nonce per create, preserved on read-back
  uint64_t acquiredAtUnixMs;
  std::optional<Member> previousOwner;
  uint64_t previousTerm;
  std::vector<std::string> partners;
  uint32_t confirmations;
  bool operator==(const TermRecord&) const = default;
};
struct EndMark {
  enum Kind { RELEASED, CONTINUED, TAKEN };
  Shard shard;
  uint64_t number;
  Member writer;
  Kind kind;
  bool operator==(const EndMark&) const = default;
};
std::string encodeEnd(const EndMark&, uint64_t format);
std::optional<EndMark> decodeEnd(std::string_view, uint64_t format);
// The reader must establish retirement for a foreign TAKEN on a sole
// holder. An inconclusive read leaves the decision pending.
enum class EndProof { INVALID, OWNER, PARTNERS, RETIREMENT_REQUIRED };
EndProof endProof(const TermRecord&, const EndMark&);

struct TermTip {
  std::optional<TermRecord> term;
  std::optional<EndMark> end;
  std::string validator;
  uint64_t acquiredAtUnixMs = 0;
  bool damaged = false;
  bool exhausted() const { return !damaged && end && end->number == UINT32_MAX; }
};

// Keep this at the node, across cancellation, adapters and registrations.
// A retry runs under today's lease but never rewrites the writer epoch.
struct EndDispatch {
  std::optional<std::string> pending;
};

enum class Start { OPEN, VOID };
// The owner gave up this term after meeting the handover obligations.
// A successor can skip this term's partner round (§§6.1, 6.3).
// For release, partner answers and drains after restart, verify the
// admitted position independently of settlement for this holder,
// database and term. Use the complete admission journal or a durable
// upper bound. Persist it before reclaiming unsettled entries and
// keep it until settlement covers them even after a permanent mark.
// Report missing or incomplete evidence and withhold handover.
struct Release {
  Shard shard;
  uint64_t number;
  Member owner;
};
// The caller provides the supported bucket format. Encoders throw
// invalid_argument for invalid records. Decoders reject unknown formats,
// skip additional fields and return nullopt for invalid records.
std::string encodeTerm(const TermRecord&, uint64_t format);
std::string encodeStart(Start, uint64_t format);
std::string encodeRelease(const Release&, uint64_t format);
std::optional<TermRecord> decodeTerm(std::string_view, uint64_t format);
std::optional<Start> decodeStart(std::string_view, uint64_t format);
std::optional<Release> decodeRelease(std::string_view, uint64_t format);

// 1, 2, 3, 4+ members give 0/0, 1/1, 2/1, 3/2. With P partners the
// minimum for a new term is ceil(P/2), including a larger configured P.
// A recorded term keeps its original count regardless of this policy.
// Recovery needs P-Q+1 distinct finish answers, capped at the number
// of non-retired partners. The sole-holder rule is separate (§6.3).
Quorum quorum(uint32_t members, std::optional<uint32_t> partners = {},
    std::optional<uint32_t> confirmations = {});
uint32_t answersNeeded(Quorum, uint32_t retired = 0);
struct Connection {
  std::string nodeId;
  bool reachable, announcedStop;
  uint64_t unchangedMs;  // connection state, independent of individual commits
  // True only for a proven uninterrupted first connection. A return
  // or uncertain history needs a full stable interval. A stop, removal,
  // epoch change or disconnect ends first-arrival status across drains.
  bool newToShard = false;
  // Remember a departure or membership epoch change by id through
  // further disconnects until the new term. Neither a brief flap nor
  // omission from a proposal vacates a slot. The actual drain records
  // any relinquished slots in PartnerFence.
  bool vacated = false;
  // A necessary replacement survives retries while the same stop
  // and shortage persist. Once dispensable, a duplicate from that
  // sender cannot turn a later outage into an immediate change.
  enum class Notice { FRESH, DISPENSABLE, REQUIRED };
  Notice notice = Notice::FRESH;
};
// Start immediately after the owner and wrap once. A released owner
// still listed in the bucket has its ordinary position in this order.
std::vector<std::string> choosePartners(std::span<const Member> bucketMembersInShardOrder,
    std::string_view owner, std::span<const Connection>, uint32_t count);

// First member after the lost owner in shard order, wrapping once to the
// owner itself when no other member is present. A protected restart
// still counts as present. A retired node is never a member.
std::optional<Member> successor(std::span<const std::string> shardOrder,
    std::string_view lostOwner, std::span<const Member> bucketMembers);

// With writes pending and too few confirmations, replace missing partners
// after silence exceeds the membership loss bound. An announced stop that
// would break quorum triggers immediate replacement. Keep dispensable silent
// partners. Re-admit a returning partner only after a full stable interval.
enum class PartnerChange { KEEP, REPLACE, READMIT, RESUME, GROW };
struct PartnerPolicy {
  std::optional<uint32_t> partners, confirmations;
};
struct PartnerView {
  std::vector<Member> members;  // bucket snapshot in shard order
  // For a listed old partner, omission means proven continuity. Keep
  // the return history by node id across a drain and a new membership
  // epoch. Reconnect starts unchangedMs at zero, even for an old id.
  std::vector<Connection> links;
  bool writesPending;
  uint64_t membershipLossMs;
  PartnerPolicy policy = {};
  // Set announcedStop on notice. Call synchronously on the shared
  // view then, on adoption and on each eligibility or membership
  // change. Defer a new partner's notice until its term is adopted.
  // Keep an existing partner's active notice and decision by sender
  // through retries and later terms. Only a return ends that notice.
  // A new stop after a return starts at FRESH.
  void rememberStops(const TermRecord& open);
};
struct PartnerPlan {
  PartnerChange change;
  std::vector<std::string> partners;
  uint32_t confirmations;
};
// Record exactly the old slots relinquished when confirmations stopped.
// An empty list is still a fence. A later stop can change the plan
// without changing this record of the original decision.
struct PartnerFence {
  std::vector<std::string> vacated;
  bool operator==(const PartnerFence&) const = default;
};
// Use the returned list and count together. Keep eligible incumbents
// and required silent partners before adding new ids in shard order.
// Each return needs a full interval, even for an id in the old term.
// An interrupted drain still needs a new term even if the original
// reason disappeared. Supply the exact shared partnerFence of the owner.
PartnerPlan planPartners(const TermRecord&, const PartnerView&, const std::optional<PartnerFence>& = {});
PartnerChange partnerChange(const TermRecord&, std::span<const Member> bucketMembersInShardOrder,
    std::span<const Connection>, bool writesPending, uint64_t membershipLossMs,
    std::optional<uint32_t> configuredPartners = {});

struct PartnerPage {
  std::string nodeId;
  Shard shard;
  Term term;
  std::vector<Database> databases;  // held or uploaded in this term
  std::string next;  // opaque continuation, empty on the last page
};
// Await the sink before fetching the next page. Retain only the cursor,
// partner identities and counts between calls. Replaying a page is safe.
// Supply the successor's term for its pre-OPEN hints, not the records' term.
using DatabaseSink = std::function<kj::Promise<void>(Shard, Term successor, std::vector<Database>)>;
struct Takeover {
  // INELIGIBLE refuses a proposal before dispatch and consumes no term
  // number (§6.1). On a refused partner change, lastOpen names the
  // old term only if fenced. SUPERSEDED revokes local authority.
  // Only verified bucket evidence revokes it across local epochs.
  // UNCHANGED and DRAINING come only from changePartners(); see there.
  enum Status { OPEN, WAITING, SUPERSEDED, INELIGIBLE, NAMESPACE_GONE, UNCHANGED, DRAINING };
  Status status;
  uint64_t candidate, lastOpen;
  uint32_t required, received;
  std::vector<std::string> waitingFor;
  // Scope of the local authority decision. A different epoch may reuse
  // a number that was never created. Bucket facts survive that change.
  uint64_t localEpoch;
  uint64_t closedThrough = 0;  // a later term exists, or a release/VOID won
  // Neither missing nor answered. Preserve identities across WAITING updates.
  std::set<std::string> retiredPartners = {};
};

// The store fake schedules late creates and races. Creation is conditional.
// createStart returns the actual winner. Check the bucket marker and features
// at term creation, and active registration for the expected tenant on
// both sides of the create. A late OPEN can land after deletion but
// grants nothing. Stop serving on observing a mark after acquisition.
// Resolve a lost create reply against the exact proposal, including its nonce.
class TermStore {
public:
  virtual ~TermStore() = default;
  virtual kj::Promise<bool> active(Shard) = 0;
  virtual kj::Promise<void> checkMarker() = 0;
  virtual kj::Promise<std::optional<TermRecord>> latest(Shard) = 0;
  virtual kj::Promise<std::optional<TermRecord>> previous(Shard, uint64_t before) = 0;
  // After queueing, compare the last complete bucket read immediately
  // before a fresh dispatch. Check order and epochs, include protected
  // restarts and exclude retired ids. Reject uncertainty before sending.
  virtual kj::Promise<bool> membershipCurrent(Shard, std::span<const Member> expected) = 0;
  enum class Creation { MATCH, CONFLICT, STALE_MEMBERSHIP, STALE_PARTNERS };
  using CheckPartners = std::function<bool()>;
  // Dispatch immediately. If this operation queues again, repeat the
  // full check against expected and verify the original lease and fence
  // before sending. A mismatch returns STALE_MEMBERSHIP without a write.
  // On a requeued partner change call checkPartners again after that
  // read and return STALE_PARTNERS on false. No callback after dispatch.
  // A later membership change does not invalidate a dispatched winner,
  // even if the change precedes acceptance. Compare exact bytes after a
  // lost reply. With no expected snapshot this is a read-back only and
  // must not recreate a purged key.
  virtual kj::Promise<Creation> createTerm(TermRecord,
      std::optional<std::span<const Member>> expected, CheckPartners checkPartners) = 0;
  // Before sending OPEN, the adapter confirms the exact locator for
  // the winning owner, epoch, namespace, shard and term, even when
  // changing partners. Recheck the lease, term and live registration
  // after waits. A locator grants no authority. VOID and read-back of
  // a decided start need no new locator.
  // If provided, call checkOpen immediately before OPEN dispatch, after
  // any queue or locator wait. Return nullopt only when it vetoes the
  // write. An already decided start always returns its actual winner.
  using CheckOpen = std::function<bool()>;
  virtual kj::Promise<std::optional<Start>> createStart(
      Shard, uint64_t term, Start, CheckOpen checkOpen = {}) = 0;
  // Reads return nullopt only for a confirmed absence. A malformed
  // known record or an uncertain read must reject the promise.
  virtual kj::Promise<std::optional<Start>> start(Shard, uint64_t term) = 0;
  virtual kj::Promise<std::optional<Release>> release(Shard, uint64_t term) = 0;
  // Local, synchronous and shared by simultaneous attempts. Fence all
  // outstanding attempts before starting a release or losing the lease.
  // Also fence a superseded process identity and each term for which
  // stopConfirming ran. Keep the fence through an uncertain release.
  // Observing our own retirement permanently fences every term.
  // Check it again at use.
  virtual bool fenced(const TermRecord&) const = 0;
  // Only a retirement record removes a partner from the live set.
  // Remove any answer already received from that partner, too.
  // Membership loss alone never supplies such evidence (§6.3).
  // On observing local retirement stop the node before replying (§12).
  virtual kj::Promise<bool> declaredLost(std::string nodeId) = 0;
  // Synchronous successor-wide view, shared even by distinct store
  // handles. Publish verified records before resolving a positive read.
  // Neither a later absence nor a timeout may undo that observation.
  virtual bool retirementSeen(const std::string& nodeId) const = 0;
};
class TermPartners {
public:
  virtual ~TermPartners() = default;
  // Include local recovery when the successor is a recorded partner.
  // Report each peer as soon as it finishes. True requires the §6.1
  // publication and settlement proof plus all hint pages. Settlement
  // alone supplies no vote. False or exhaustion without a reply means
  // no answer this round. Cancellation ends both callbacks immediately.
  using Answer = std::function<void(const std::string&, bool complete)>;
  virtual kj::Promise<void> finish(TermRecord old, TermRecord successor,
      DatabaseSink markDue, Answer answer) = 0;
};
// An adapter for a paged partner log or peer. A transport that cannot
// obtain a page this round returns nullopt so other partners can answer.
// Cursors are bound to this partner and pair of terms by the transport.
class PagedTermPartners: public TermPartners {
public:
  // Bind placedOn to the shard count in the verified registration.
  using Placement = std::function<bool(const Object&, const Shard&)>;
  explicit PagedTermPartners(Placement placedOn): placedOn(std::move(placedOn)) {}
  kj::Promise<void> finish(TermRecord old, TermRecord successor,
      DatabaseSink markDue, Answer answer) final;
  virtual kj::Promise<std::optional<PartnerPage>> finishPage(
      std::string nodeId, Shard, Term previous, Term successor, std::string cursor) = 0;

private:
  Placement placedOn;
  kj::Promise<bool> finishOne(const std::string& id, const Shard&, Term previous, Term next,
      const DatabaseSink& markDue);
};
class OwnerDrain {
public:
  virtual ~OwnerDrain() = default;
  // Local state shared for this exact owner, instance, shard and term.
  // Remember an interrupted drain even if upload or validation failed.
  // Lease loss, retirement and release are never a drain.
  virtual std::optional<PartnerFence> partnerFence(const TermRecord&) const = 0;
  bool draining(const TermRecord& old) const { return partnerFence(old).has_value(); }
  // Atomically stopConfirming and publish the immutable decision to all
  // attempts on this owner. Retain it across upload or create failures.
  virtual void beginPartnerDrain(const TermRecord&, PartnerFence) = 0;
  // Before each attempt and again at dispatch, sample connections,
  // notice decisions, continuous durations, policy and writes still
  // waiting after bucket coverage. Include changes during all waits.
  // The original decision supplies the shard order and drain context.
  virtual PartnerView refreshPartners(const TermRecord&, const PartnerView& decision) const = 0;
  // Synchronously fence outstanding acquisitions of this old term in
  // TermStore::fenced before returning. Do not fence the new proposal.
  virtual void stopConfirming(const TermRecord&) = 0;
  // Safe to repeat. Settle admitted work and publish all live records.
  // For a permanently deleted facet verify its exact mark and complete
  // durable settlement instead (§6.1). A pending request is insufficient.
  // On restart verify this holder's durable settlement through the
  // last admitted position of that database and term, with the stream
  // closed and exposure evidence intact. Live siblings still require
  // publication. A resumed drain waits for the same proof.
  virtual kj::Promise<void> uploadAll(TermRecord) = 0;
};

struct PartnerGrowth {
  enum State { FULL, NO_INCREASE, INVALID_POLICY, FENCED, DRAINING };
  State state;
  uint32_t recorded, defaultPartners;
  bool localOnly;  // a local flush alone can still confirm
  std::optional<PartnerPlan> increase;
};
// On adopting a verified OPEN and on every complete refresh or eligibility
// change, call synchronously with the latest view before allowing a write
// confirmation. A valid increase fences the old term here. Immediately
// use changePartners to finish it. If short, report these fields alongside
// the open shard and term until a sufficient OPEN or lower default (§6.3).
PartnerGrowth checkPartnerGrowth(TermStore&, OwnerDrain&, const TermRecord& open, const PartnerView&);

// The highest term alone invites a successor by release or membership
// loss. Keep planned restarts protected until their deadline. Walk back
// creating VOID until OPEN. Unless released, wait for its partners' uploads.
// With no partners, wait for the returning holder's release through the
// bucket or its retirement.
// Pass every page to markDue before creating OPEN. For database zero use
// the successor's term, commit 0 and due time 0. Skip facets. A failed hint write
// cannot count as success. Open no databases. Losing OPEN to VOID fences
// the successor.
// The caller selects the candidate with successor(), supplies membership
// including protected restarts but excluding retired ids, and checks the
// live lease at each store mutation. A restart mark keeps the holder
// listed but grants no authority. A returning holder needs the original
// id and directory, a new live lease and epoch, no retirement and an
// unreleased highest term of its own. As the only member it also takes
// back its own released highest term, without asking partners (§6.2).
// Only the returning owner supplies uploadedSoleTerm after
// recoverSoleHolder returned REOPEN (§6.4)
// with the same publication and settlement proof as uploadAll (§6.1).
kj::Promise<Takeover> takeOver(TermStore&, TermPartners&, TermRecord next,
    std::vector<Member> bucketMembers, DatabaseSink markDue,
    std::optional<uint64_t> uploadedSoleTerm = {}, PartnerPolicy policy = {});
// Stop confirmations, finish uploads, create precisely old+1, then OPEN.
// No release is written. Losing either create means the owner steps back.
// After its reads the plan may no longer ask for this proposal, for
// example because bucket coverage settled the pending writes. Nothing
// was written and the old term is still the owner's open, unreleased
// latest term. Plan again, then:
// - UNCHANGED: no drain of the old term has begun. Keep serving under it.
// - DRAINING: an earlier attempt of this owner fenced the old term. It
//   stays fenced (§6.2), so writes wait until a replacement opens.
kj::Promise<Takeover> changePartners(TermStore&, OwnerDrain&, TermRecord old, TermRecord next,
    PartnerView view);

}  // namespace coworkerd::data
