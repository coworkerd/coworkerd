#pragma once

#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/async.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <vector>

// docs/durable-data-format.md §§6.1, 6.3–6.5. A planned restart keeps
// ownership until its deadline (five minutes by default). Return with new
// terms, partner uploads and cuts. After expiry use the ordinary loss rules.
namespace coworkerd::data {

enum class StopReason { RESTART, MAINTENANCE, PERMANENT };
struct StopPlan {
  Member member;
  StopReason reason;
  std::optional<uint64_t> backByUnixMs;
  std::vector<TermRecord> owned;
  std::vector<Member> ownersToNotify;
};

// One bounded page of owned terms drained during maintenance or permanent
// departure. Ordinary traffic reaches this batch bound when a single node
// owns more than 256 active shards across many namespaces.
inline constexpr size_t OWNED_DRAIN_BATCH_SIZE = 256;
struct OwnedTermPage {
  std::vector<TermRecord> terms;
  std::string nextCursor;
};

// Fakes record ordering and advance the clock across expiry. Notify every
// owner before stopping as a partner. Only an owner short of confirmations
// changes partners immediately. A crash without notice follows silence rules.
class LeavingIO: public OwnerDrain {
public:
  // OwnerDrain partner-change hooks (terms.h): departure IO implementations
  // that only use stopConfirming()/uploadAll() inherit safe defaults unless
  // overridden. The default beginPartnerDrain() throws before stopping: a
  // partner change needs the decision kept with the term's fence.
  std::optional<PartnerFence> partnerFence(const TermRecord&) const override;
  void beginPartnerDrain(const TermRecord&, PartnerFence) override;
  PartnerView refreshPartners(const TermRecord&, const PartnerView& decision) const override;

  virtual kj::Promise<void> notify(Member owner, rpc::Stopping::Reader notice) = 0;
  // Publish the deadline in membership. It protects shard ownership only.
  virtual kj::Promise<void> markRestart(Member, uint64_t backByUnixMs) = 0;
  virtual kj::Promise<bool> releaseIfHighest(Release) = 0;
  // On return, consult the bucket even if no peer can be reached.
  virtual kj::Promise<std::optional<TermRecord>> latest(Shard) = 0;
  virtual kj::Promise<void> releasePrevious(Release) = 0;
  virtual kj::Promise<void> uploadPartnerRecords() = 0;
  virtual kj::Promise<void> retire(Member) = 0;

  // Identity, retirement, and lease state of this node, checked before every
  // bucket write or release (§§6.3 step 4, 6.5). Every hook fails closed.
  virtual std::optional<Member> selfMember() const;
  virtual kj::Promise<bool> isRetired(std::string nodeId);
  virtual bool leaseValid() const;

  // Wall-clock milliseconds used to compute the default 5-minute restart
  // deadline when StopPlan::backByUnixMs is omitted (§6.4).
  virtual uint64_t currentUnixMs() const;

  // Namespace activity, local reclamation of proven-deleted namespaces (§10),
  // and pre-upload alarm hint publication (§§4.1, 6.3, 11). Every hook fails
  // closed unless implemented.
  virtual kj::Promise<bool> namespaceActive(std::string namespaceId);
  virtual kj::Promise<void> reclaimDeletedNamespace(std::string namespaceId);
  virtual kj::Promise<void> publishHintsBeforeUpload(TermRecord term);

  // Departure boundaries (§§4.1, 6.1, 6.3, 6.4, 10, 11, docs/bucket-format.md §12):
  // - Temporary maintenance uses volatile `excludeNewOwnershipAndSettleChanges()`
  //   so restarting the node on the same disk leaves its ID reusable for new terms.
  // - Permanent departure closes partner append admission durably across restarts,
  //   settles admitted appends, durably excludes new ownership via
  //   `excludeNewOwnershipDurablyAndSettleChanges()` (persisting through uncertain
  //   retirement replies), drains partner-held terms (filtering deleted namespaces
  //   and publishing partner due-now alarm hints strictly before uploading logs),
  //   and drains BOTH post-exclusion currently owned terms AND any retained owner
  //   terms with unuploaded logs OR unsettled release obligations. Every hook
  //   fails closed unless implemented.
  virtual kj::Promise<void> closePartnerAdmissionDurably();
  virtual bool partnerAdmissionClosed() const;
  virtual kj::Promise<void> settleAdmittedAppends();
  virtual kj::Promise<void> excludeNewOwnershipAndSettleChanges();
  virtual kj::Promise<void> excludeNewOwnershipDurablyAndSettleChanges();
  virtual bool ownershipExcludedDurably() const;
  virtual kj::Promise<OwnedTermPage> ownedTermsPage(std::string cursor, size_t maxTerms);
  virtual kj::Promise<OwnedTermPage> retainedOwnerLogsPage(std::string cursor, size_t maxTerms);
  virtual kj::Promise<OwnedTermPage> partnerTermsPage(std::string cursor, size_t maxTerms);
  virtual kj::Promise<void> publishPartnerHintsBeforeUpload(TermRecord term);
  virtual kj::Promise<void> uploadPartnerTermRecords(TermRecord term);
  // A node with a PartnerLog can reuse its durable, paged global drain.
  virtual kj::Promise<void> drainPartnersForDeparture(const Member&);
  virtual kj::Promise<void> ownerTermDrained(TermRecord);
};

// On return as the sole holder, upload the retained log under its original
// term in order, including hints first. If a later term exists write the
// old term's release only after that upload. Otherwise return REOPEN so
// the holder itself takes a new term, without inviting another successor.
// Never release on behalf of a different holder or after retirement.
enum class ReturnAction { RELEASED, REOPEN };
kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO&, TermRecord previous);

// Starting a restart does not release. For a long absence stop confirmation and upload
// everything before writing a release on the highest term of each shard.
// Permanent departure also closes partner append admission durably, settles
// admitted appends, excludes new ownership, drains all owned and partner
// records, and only then retires. Temporary maintenance leaves the id reusable.
kj::Promise<void> leave(LeavingIO&, StopPlan);
bool restartProtected(uint64_t nowUnixMs, uint64_t backByUnixMs);

// Default planned-restart protection window (5 minutes). Ordinary traffic
// reaches this bound when requests continue during an upgrade that stalls for
// five minutes.
inline constexpr uint64_t DEFAULT_RESTART_WINDOW_MS = 5ull * 60 * 1000;

// Explicit identity- and retirement-checked overload of recoverSoleHolder.
// Also enforces LeavingIO::selfMember() / isRetired() so no entry point can
// recover or release for another holder or after retirement.
kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO&, TermRecord previous,
    Member returningMember, bool retired);

// Subclass alias retained for callers that declare a dedicated permanent
// departure IO type; `leave(io, StopPlan{..., PERMANENT})` and
// `leavePermanently(io, plan)` execute the exact same durable protocol.
class PermanentDepartureIO: public LeavingIO {
public:
  kj::Promise<bool> isRetired(std::string nodeId) override = 0;
  kj::Promise<bool> namespaceActive(std::string namespaceId) override = 0;
  kj::Promise<void> reclaimDeletedNamespace(std::string namespaceId) override = 0;
  kj::Promise<void> publishHintsBeforeUpload(TermRecord term) override = 0;
  kj::Promise<void> closePartnerAdmissionDurably() override = 0;
  bool partnerAdmissionClosed() const override = 0;
  kj::Promise<void> settleAdmittedAppends() override = 0;
  kj::Promise<void> excludeNewOwnershipAndSettleChanges() override = 0;
  kj::Promise<void> excludeNewOwnershipDurablyAndSettleChanges() override = 0;
  bool ownershipExcludedDurably() const override = 0;
  kj::Promise<OwnedTermPage> ownedTermsPage(std::string cursor, size_t maxTerms) override = 0;
  kj::Promise<OwnedTermPage> retainedOwnerLogsPage(std::string cursor, size_t maxTerms) override = 0;
  kj::Promise<OwnedTermPage> partnerTermsPage(std::string cursor, size_t maxTerms) override = 0;
  kj::Promise<void> publishPartnerHintsBeforeUpload(TermRecord term) override = 0;
  kj::Promise<void> uploadPartnerTermRecords(TermRecord term) override = 0;
};
kj::Promise<void> leavePermanently(PermanentDepartureIO&, StopPlan);

// Tracks per-peer connection state independently of individual commit timings
// (§§6.3, 6.4).
// - Ordinary traffic reaches the silence bound (`membershipLossMs`) when a
//   failed peer link leaves a write waiting beyond that window and its upload
//   is delayed.
// - Ordinary traffic reaches the readmission stability bound (`membershipLossMs`)
//   when a restarted partner stays connected through the next full observation
//   window.
// - Ordinary traffic reaches the partner-count bounds (`defaultPartnerCount`
//   and membership cap `members - 1`) in 1..4+ node clusters or when an
//   operator configures a higher partner count than the live membership size.
class PartnerTracker {
public:
  explicit PartnerTracker(uint64_t startMonotonicMs);

  // Use one tracker per shard. On adoption, before delivering notices,
  // and on each membership change, record which open partners still count.
  // A drop can precede a stop even when no decision ran between the two.
  // An empty view supplies no update to the last known membership.
  void onMembership(const TermRecord& open, std::span<const Member> bucketMembers);
  // Records peer reachability and its required positive membership epoch
  // (`memberEpoch > 0`). Observing a new membership epoch clears any stopping
  // notice from an earlier epoch and starts a fresh reachability stability
  // window without resetting an uninterrupted silence timer.
  void onReachability(const std::string& nodeId, bool reachable, uint64_t nowMonotonicMs,
      uint64_t memberEpoch);
  void onStoppingNotice(const std::string& nodeId, rpc::Stopping::Reader notice,
      uint64_t nowMonotonicMs, uint64_t memberEpoch);
  // Recording a new commit or write activity must NOT reset connection timers.
  void noteCommitPending(uint64_t nowMonotonicMs);
  // Reclaims peer state for departed nodes that are neither in current bucket
  // membership nor in `pinnedPartners`, bounding tracker memory across repeated
  // node replacements.
  void pruneDepartedPeers(std::span<const Member> bucketMembers,
      std::span<const std::string> pinnedPartners = {});
  size_t trackedPeerCount() const;
  // Additional partner records beyond the notice stored inline in each peer.
  size_t stopHistorySize() const;

  std::vector<Connection> snapshot(uint64_t nowMonotonicMs) const;
  // Also records the supplied membership if first observed here.
  // Healthy partners in `currentTerm.partners` are
  // never displaced when new nodes join (§13); readmission occurs only into
  // vacant partner slots (`currentTerm.partners.size() < targetPartners`).
  // Pass `draining = true` when confirmations for `currentTerm` were already
  // stopped by an interrupted partner-change drain.
  PartnerChange evaluate(const TermRecord& currentTerm,
      std::span<const Member> bucketMembersInShardOrder,
      bool writesPending, uint64_t nowMonotonicMs, uint64_t membershipLossMs,
      std::optional<uint32_t> configuredPartners = std::nullopt,
      bool draining = false);

private:
  struct PeerState {
    bool reachable = false;
    bool announcedStop = false;
    uint64_t memberEpoch = 0;
    Connection::Notice notice = Connection::Notice::FRESH;
    uint64_t unchangedSinceMs = 0;
    // The bucket may advance before we see the new epoch's connection.
    std::optional<uint64_t> missingSinceMs;
  };
  struct PartnerSlot {
    bool present = true;
    uint64_t epoch = 0;
    bool matches(const PeerState& peer) const {
      return epoch == 0 || peer.memberEpoch == epoch;
    }
  };
  void updateMembership(std::span<const Member> bucketMembers);
  void rememberStops();

  uint64_t trackingStartMs = 0;
  std::map<std::string, PeerState> peers;
  // One membership epoch per open partner. Each peer holds its own notice
  // decision, so connection changes never append to the history (§6.4).
  std::map<std::string, PartnerSlot> openPartners;
  uint32_t confirmations = 0;
  // First-observation monotonic timestamp for partners with no connection
  // record yet, so evaluating long after boot still observes a full silence
  // interval before requesting replacement (§6.3) and an explicit unreachable
  // observation preserves uninterrupted silence.
  std::map<std::string, uint64_t> unobservedSinceMs;
};

// Authority, OPEN-predecessor, and proposal-revalidation guards required before
// switching partners without a release marker (§§4.1, 6.1, 6.3, 6.5).
struct PartnerSwitchGuards {
  // Must return true only while this owner's membership epoch has not expired
  // on its lease clock (§6.5). Checked before every write and before returning OPEN.
  std::function<bool()> leaseValid;
  // Must return true if this node locally released or stepped down from the shard.
  std::function<bool()> locallyReleased;
  // Read-only bucket check confirming `termNumber` holds an OPEN start record (§6.1).
  std::function<kj::Promise<bool>(Shard, uint64_t termNumber)> isTermOpen;
  // Revalidate the proposal after upload, before the final membership read.
  std::function<kj::Promise<bool>(const TermRecord& nextTerm)> revalidateProposal;
  // Samples pending writes and partner eligibility without waiting and
  // returns true only while the plan still asks for `nextTerm`. Called after
  // the last wait, right before a fresh fence: coverage that settles the last
  // waiting write during an earlier wait then skips the drain (§6.4).
  std::function<bool(const TermRecord& nextTerm)> proposalNeeded;
  // Complete ordered membership used to plan a fresh proposal. An empty
  // snapshot cannot authorize a drain. Compare after upload and on requeue.
  std::vector<Member> expectedMembers = {};
  // Required only for fresh dispatch and each requeue (§§4.1, 6.2). Recompute the
  // fenced plan synchronously using current reachability and stable return
  // intervals. Reject uncertainty or a change to the list or confirmation count.
  TermStore::CheckPartners checkPartners;
};

// Keep ownership continuously across a partner change (§6.1): confirm `oldTerm`
// is open, latest, and unreleased; stop old confirmations; upload everything
// held of `old`; revalidate the proposal and lease; create precisely `old+1`
// (handling exact-proposal retry on lost reply); and open it immediately
// without writing a release marker. Stepping back on replacement, expiry, local
// release, or VOID leaves the shard cleanly.
struct PartnerSwitchResult {
  enum Status { OPEN, SUPERSEDED };
  Status status = SUPERSEDED;
  bool wroteRelease = false;
  bool requiresNewCut = false;
};
kj::Promise<PartnerSwitchResult> switchPartnersWithoutRelease(TermStore&, OwnerDrain&,
    TermRecord oldTerm, TermRecord nextTerm, PartnerSwitchGuards guards);

}  // namespace coworkerd::data
