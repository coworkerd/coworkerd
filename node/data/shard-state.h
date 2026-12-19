#pragma once

#include "state/bucket-marker.h"
#include "terms.h"

#include <kj/async.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace coworkerd {
class ObjectStore;
}

// docs/durable-data-format.md §§6.1, 6.3–6.4, 10 and docs/bucket-format.md §§4–5, 8–9, 11–12.
// A waiting shard refuses requests with its own error and reports its missing
// partners. Permanent loss may sacrifice confirmed data and needs an explicit
// operator decision with exclusion and lease expiry, or voluntary departure
// with persisted departure intent, O13 closure, upload/settlement and release.
namespace coworkerd::data {

inline constexpr std::string_view SHARD_WAITING_ERROR_CODE = "DO_SHARD_WAITING";
inline constexpr uint32_t SHARD_WAITING_HTTP_STATUS = 503;

// Bounds for cluster/retired-nodes/<node id> JSON records and cleanup (docs/bucket-format.md §12).
// Ordinary traffic reaches the 1,024-byte text bound when an operator supplies
// a long explanation or requester identifier, and reaches the 64-level nesting
// bound only when a future extension nests 63 containers inside this flat record.
// Membership cleanup lists members/<node id>/ requesting 1,000 keys per page;
// assuming full 1,000-key pages (more pages if the store returns shorter pages),
// ordinary traffic reaches a second page when a long-lived node accumulates
// more than 200 membership epochs before retirement, and reaches ListingProgress's
// 100,000-page scan limit only after tens of millions of uncleaned epochs.
inline constexpr size_t MAX_RETIREMENT_TEXT_BYTES = 1024;
inline constexpr uint32_t MAX_RETIREMENT_JSON_DEPTH = 64;
inline constexpr uint32_t MEMBERSHIP_CLEANUP_PAGE_SIZE = 1000;

struct ShardLess {
  bool operator()(const Shard& a, const Shard& b) const {
    return a.namespaceId != b.namespaceId ? a.namespaceId < b.namespaceId : a.number < b.number;
  }
};

// Check object placement here using shardOf and the shard count from the
// namespace registration (1,024 for 0.7). The key codec checks syntax only.
bool placedOn(const Object&, const Shard&, uint32_t shardCount);

struct WaitingShard {
  Shard shard;
  uint64_t candidate, lastOpen;
  uint32_t required, received;
  std::vector<std::string> missing;
  bool operator==(const WaitingShard&) const = default;
};
std::optional<WaitingShard> waiting(const TermRecord& previous, const Takeover&);
// DO_SHARD_WAITING, HTTP 503. No execution took place. A retry is safe.
// Include a sole holder whose release is still awaited in missing (§6.3).
std::string waitingError(const WaitingShard&);
std::string waitingStatus(const WaitingShard&);

struct Retirement {
  std::string nodeId, reason, requestedBy;
  uint64_t unixMs;
  bool operator==(const Retirement&) const = default;
};

// JSON codec for cluster/retired-nodes/<node id> taking the verified bucket
// format number from 0 through 2^64 - 1 (docs/bucket-format.md §§5, 11–12).
// Encoders throw invalid_argument on invalid records. Decoders require each
// listed field exactly once, ignore unknown fields even when repeated, and
// reject unsupported formats, NUL/control bytes, invalid UTF-8 and nesting
// above MAX_RETIREMENT_JSON_DEPTH.
std::string encodeRetirement(const Retirement&, uint64_t format);
std::optional<Retirement> decodeRetirement(std::string_view bytes, uint64_t format);

class NodeExclusion;
struct OperatorConfirmation;
class VoluntaryDepartureStore;
class RetirementStore;

kj::Promise<Retirement> retireUnreachableNode(RetirementStore&, NodeExclusion&,
    Retirement, OperatorConfirmation);
kj::Promise<Retirement> retireVoluntaryNode(RetirementStore&, VoluntaryDepartureStore&,
    Retirement);

// Storage interface for node retirement records and post-retirement cleanup.
// Mutation methods (createOnce, removeMembership, removeDurableUsage) are
// protected and require a non-copyable WriteToken constructible only by the
// verified retirement entry points (retireUnreachableNode / retireVoluntaryNode),
// preventing any caller from creating cluster/retired-nodes/<id> or deleting
// membership/durable-usage without satisfying §6.4 and §12 prerequisites.
class RetirementStore {
public:
  class WriteToken {
    WriteToken() = default;
    WriteToken(const WriteToken&) = delete;
    WriteToken& operator=(const WriteToken&) = delete;
    WriteToken(WriteToken&&) = delete;
    WriteToken& operator=(WriteToken&&) = delete;

    static kj::Promise<Retirement> persistAndCleanup(RetirementStore&, Retirement);

    friend kj::Promise<Retirement> retireUnreachableNode(
        RetirementStore&, NodeExclusion&, Retirement, OperatorConfirmation);
    friend kj::Promise<Retirement> retireVoluntaryNode(
        RetirementStore&, VoluntaryDepartureStore&, Retirement);
  };

  virtual ~RetirementStore() = default;
  // Simulate retries, a late member and interrupted cleanup. The immutable
  // record wins even if the member is still listed. The retired node stops
  // permanently when it sees its own record. Preserve hourly usage.
  virtual kj::Promise<bool> retired(std::string nodeId) = 0;

protected:
  virtual kj::Promise<Retirement> createOnce(const WriteToken&, Retirement) = 0;
  virtual kj::Promise<void> removeMembership(const WriteToken&, std::string nodeId) = 0;
  virtual kj::Promise<void> removeDurableUsage(const WriteToken&, std::string nodeId) = 0;
};

// ObjectStore-backed RetirementStore using common/state/keys exclusively and
// the fixed 1,000-key membership listing page size. Confirms 404 absence with
// objectErrorCode + requireStorage (rejecting 404 NoSuchBucket with
// isStorageFailure), validates record nodeId and format on read/retired checks,
// deletes only parsed MemberKey entries under members/<id>/ (leaving probes and
// unknown extensions untouched) and nodes/<id>/durable-usage, and never touches
// nodes/<id>/usage/...
std::unique_ptr<RetirementStore> makeRetirementStore(ObjectStore&, uint64_t format);
kj::Promise<std::optional<Retirement>> readRetirement(ObjectStore&, std::string nodeId, uint64_t format);

kj::Promise<bool> mayRegister(RetirementStore&, std::string nodeId);

// Operator warning, confirmation and decision formatting for declaring an
// unreachable node permanently lost (§6.3–6.4, bucket-format.md §12).
struct RetirementPromptOptions {
  std::string nodeId;
  bool twoNodeSoleSurvivingOwner = false;
};
struct OperatorConfirmation {
  bool confirmedNoRunningOrRestart = false;
  bool confirmedLeasesExpired = false;
  bool confirmed() const { return confirmedNoRunningOrRestart && confirmedLeasesExpired; }
};
std::string retirementPrompt(const RetirementPromptOptions&);
std::string formatRetirementDecision(const Retirement&);

// Membership lease snapshot for unreachable-node retirement on the lease clock
// (docs/cluster-state.md §3). Peer silence alone never permits retirement.
struct MembershipLease {
  uint64_t epoch = 0;
  uint64_t expiresAtMs = 0;
  bool active(uint64_t nowMs) const { return nowMs < expiresAtMs; }
};
struct MembershipView {
  uint64_t observedAtMs = 0;
  std::vector<MembershipLease> leases;
  bool peerReachable = false;
};

// Tracks exclusion and reads fresh bucket membership for an unreachable node.
// Exclusion must remain in force across uncertain creates and retries until
// retirement is durable and startup rejects the id.
class NodeExclusion {
public:
  virtual ~NodeExclusion() = default;
  // Lease-clock timestamp when exclusion took effect if nodeId is currently
  // prevented from running or restarting, or nullopt if not excluded.
  virtual std::optional<uint64_t> excludedSinceMs(const std::string& nodeId) const = 0;
  // Fresh bucket membership listing for nodeId (never a cached expiry check).
  virtual kj::Promise<MembershipView> currentMembership(std::string nodeId) = 0;
  // Notified only once the retirement record is durable and startup rejects
  // nodeId; never called on timeout, transport failure or uncertain outcome.
  virtual void noteRetirementDurable(const std::string&) {}
};

// Persisted local state for voluntary permanent departure (§§6.1, 6.4, 10;
// bucket-format.md §12). Persisting departure intent closes both partner append
// admission and renewed shard ownership (including partnerless shards) across
// crashes and restarts even if cluster/retired-nodes/<id> has not landed yet.
// Retained databases of permanently deleted facets/namespaces must be durably
// settled and reclaimed locally (instead of uploaded) before retirement.
// Temporary absence and planned restart leave the node id usable.
struct VoluntaryDepartureState {
  bool departureIntentPersisted = false;
  bool partnerAppendsClosed = false;
  bool ownerAdmissionClosed = false;
  std::set<std::string> unsettledAdmittedAppends;
  std::set<std::string> pendingLiveUploads;
  std::set<std::string> retainedDeletedDatabases;
  std::set<Shard, ShardLess> liveOwnedShards;
  bool retirementDispatched = false;

  bool departureActive() const {
    return departureIntentPersisted || partnerAppendsClosed || ownerAdmissionClosed || retirementDispatched;
  }
  bool readyForRetirement() const {
    return departureIntentPersisted && partnerAppendsClosed && ownerAdmissionClosed &&
        unsettledAdmittedAppends.empty() && pendingLiveUploads.empty() &&
        retainedDeletedDatabases.empty() && liveOwnedShards.empty();
  }
  bool operator==(const VoluntaryDepartureState&) const = default;
};

// Outcome of settling one previously admitted partner append during voluntary
// departure (§6.4). Clearing an admitted append that flushed to local disk MUST
// atomically record its resulting upload (or local deleted-database reclamation).
struct SettledAppend {
  enum class Outcome {
    FLUSHED_LIVE_RECORD,
    FLUSHED_DELETED_DATABASE,
    REJECTED_BEFORE_FLUSH,
  };
  std::string appendId;
  Outcome outcome = Outcome::FLUSHED_LIVE_RECORD;
  std::string resultingId;
};

// Durable local persistence for a node's voluntary departure state.
// Implementations MUST serialize update() calls per nodeId, flush durably
// before releasing the per-node lock, and never revert monotonic flags
// (departureIntentPersisted, partnerAppendsClosed, ownerAdmissionClosed,
// retirementDispatched) from true back to false.
class VoluntaryDepartureStore {
public:
  virtual ~VoluntaryDepartureStore() = default;
  virtual kj::Promise<std::optional<VoluntaryDepartureState>> load(std::string nodeId) = 0;
  // Atomically acquires per-node serialization, loads the latest durable state,
  // applies transform(state), enforces monotonic closure/dispatch flags, flushes
  // durably before returning, and returns the persisted state.
  virtual kj::Promise<VoluntaryDepartureState> update(
      std::string nodeId, std::function<void(VoluntaryDepartureState&)> transform) = 0;

private:
  struct Coordination;
  std::shared_ptr<Coordination> coordinationPtr;
  std::shared_ptr<Coordination> coordination();

  friend class VoluntaryDepartureController;
  friend kj::Promise<Retirement> retireVoluntaryNode(
      RetirementStore&, VoluntaryDepartureStore&, Retirement);
};

// Executes actual bucket uploads of live records, local reclamation of deleted
// databases (never uploaded), and shard release markers during voluntary departure.
class VoluntaryDepartureIO {
public:
  virtual ~VoluntaryDepartureIO() = default;
  virtual kj::Promise<void> uploadLiveRecord(std::string recordId) = 0;
  virtual kj::Promise<void> reclaimDeletedDatabase(std::string databaseId) = 0;
  virtual kj::Promise<void> releaseOwnedShard(Shard) = 0;
};

// Coordinates serialized durable voluntary departure state across crashes,
// restarts and concurrent callbacks. Refuses partner appends, shard ownership
// and local write confirmation until recover() completes and whenever departure
// intent is active.
class VoluntaryDepartureController {
public:
  VoluntaryDepartureController(std::string nodeId, VoluntaryDepartureStore&);
  ~VoluntaryDepartureController();
  KJ_DISALLOW_COPY_AND_MOVE(VoluntaryDepartureController);

  kj::Promise<void> recover();
  bool recovered() const;
  bool mayAcceptPartnerAppend() const;
  bool mayOpenOrOwnShard() const;
  bool mayConfirmLocalWrite() const;
  const VoluntaryDepartureState& state() const;

  kj::Promise<void> beginDeparture(std::set<std::string> unsettledAdmittedAppends = {},
      std::set<std::string> pendingLiveUploads = {},
      std::set<std::string> retainedDeletedDatabases = {},
      std::set<Shard, ShardLess> liveOwnedShards = {});
  kj::Promise<void> recordRetainedDeletedDatabase(std::string databaseId);
  // Atomically removes the settled append and records any resulting live upload
  // or deleted-database reclamation item in one serialized durable update (§6.4).
  kj::Promise<void> settleAdmittedAppend(SettledAppend);
  // Uploads one live record through VoluntaryDepartureIO and atomically clears
  // only that record from pendingLiveUploads without overwriting concurrent updates.
  kj::Promise<void> uploadPendingLiveRecord(VoluntaryDepartureIO&, std::string recordId);
  // Locally settles and reclaims one deleted-namespace/facet database through
  // VoluntaryDepartureIO without uploading deleted data.
  kj::Promise<void> settleAndReclaimDeletedDatabase(VoluntaryDepartureIO&, std::string databaseId);
  // Releases one owned shard through VoluntaryDepartureIO and clears only that shard.
  kj::Promise<void> releaseOwnedShard(VoluntaryDepartureIO&, const Shard&);
  // Drains all remaining live uploads, local deleted-database reclamations and
  // live owned shard releases through VoluntaryDepartureIO (requires all admitted
  // appends to be settled first).
  kj::Promise<void> drain(VoluntaryDepartureIO&);
  kj::Promise<Retirement> retire(RetirementStore&, Retirement);

private:
  struct State;
  std::shared_ptr<State> st;

  friend class VoluntaryDepartureStore;
  friend class ShardWaitTracker;
  friend kj::Promise<Retirement> retireVoluntaryNode(
      RetirementStore&, VoluntaryDepartureStore&, Retirement);
};

struct UnreachableProof {
  NodeExclusion* exclusion = nullptr;
  OperatorConfirmation confirmation;
};
struct VoluntaryDepartureProof {
  VoluntaryDepartureStore* localState = nullptr;
};
using RetirementAuthorization = std::variant<UnreachableProof, VoluntaryDepartureProof>;

// Retires a node only after verifying the prerequisites for either an
// unreachable node or voluntary permanent departure (§6.4, §12). No public
// entry point creates cluster/retired-nodes/<id> without proof.
kj::Promise<Retirement> retireNode(RetirementStore&, Retirement, RetirementAuthorization);

// Fenced publication of a node's membership epoch (docs/bucket-format.md §§11–12).
// Exclusion or retirement permanently fences the suspended owner so a delayed
// pre-publication lookup resuming after exclusion release cannot publish a
// fresh membership record.
class EpochPublisher {
public:
  virtual ~EpochPublisher() = default;
  // Synchronous fence check right before dispatch: returns false once this
  // process has been fenced by exclusion, retirement or replacement.
  virtual bool fenceHeld(const state::NodeRegistration&) const = 0;
  // Publishes the registration only if the fence is still held at dispatch.
  // Returns false without writing anything to the bucket if fenced.
  virtual kj::Promise<bool> publishIfFenced(const state::NodeRegistration&) = 0;
};

// Enforces pre-registration checks (including persisted voluntary departure
// dispatch), fenced epoch publication, post-registration retirement checks and
// the atomic directory activation fence (common/state/bucket-marker.h) before
// activating any new epoch, stops the node for good once retired, and never
// lets an older-epoch rejection clear a newer active epoch (§12).
class NodeRegistrationGate {
public:
  NodeRegistrationGate(std::string nodeId, std::string instance,
      RetirementStore&, state::NodeDirectory&, VoluntaryDepartureStore&,
      const NodeExclusion* exclusion = nullptr);
  const std::string& nodeId() const;
  const std::string& instance() const;
  bool stoppedForGood() const;
  std::optional<uint64_t> activeEpoch() const;
  kj::Promise<bool> registerAndActivateEpoch(uint64_t epoch, EpochPublisher&);
  kj::Promise<bool> verifyStillActive();

private:
  std::string id;
  std::string inst;
  RetirementStore& store;
  state::NodeDirectory& directory;
  VoluntaryDepartureStore& departureStore;
  const NodeExclusion* exclusion;
  bool permanentlyStopped = false;
  std::optional<uint64_t> active;
};

// Drops any member whose node id has a retirement record in store, ignoring
// even an existing membership entry (docs/bucket-format.md §12).
kj::Promise<std::vector<Member>> filterActiveMembers(RetirementStore&, std::vector<Member>);

enum class ShardRequestAction { SERVE, WAIT_ERROR, NOT_HELD };
struct ShardRequestDecision {
  ShardRequestAction action = ShardRequestAction::NOT_HELD;
  std::optional<WaitingShard> wait;
  std::string errorJson;
  uint32_t httpStatus = 0;
  bool writesAllowed = false;
};

// Tracks waiting shards across partner answers, local partner upload
// completion, verified retirements, timeouts/expiries, persisted departure
// intent, opening, replacement, namespace deletion and reclamation once
// outstanding notifications settle. Requires recoverAdmissionState() before
// admitting or serving any shard so a restart against an absent retirement
// record can never open a partnerless shard before checking local departure state.
class ShardWaitTracker {
public:
  ShardWaitTracker(std::string localNodeId, VoluntaryDepartureStore&, uint64_t localEpoch);
  // Share the admission decision already recovered for this node at startup.
  ShardWaitTracker(const VoluntaryDepartureController&, uint64_t localEpoch);
  // Fence synchronously at local lease expiry. A higher registration
  // starts with no authority, preserving verified bucket observations.
  void expireLocalEpoch(uint64_t epoch);
  void beginLocalEpoch(uint64_t epoch);
  bool selfRetired() const;
  bool admissionRecovered() const;
  bool departureInProgress() const;

  // Reload durable voluntary departure state (required before serving any shard).
  // When departure intent or owner admission closure is persisted, closes all
  // shards and refuses renewed ownership (including partnerless shards) even if
  // cluster/retired-nodes/<id> has not yet landed in the bucket (§6.4).
  kj::Promise<void> recoverAdmissionState();
  void observeDepartureIntent();

  // Record a takeover outcome. Supports first-term OPEN (previous.number == 0,
  // lastOpen == 0, candidate >= 1) as well as subsequent terms. NAMESPACE_GONE
  // immediately cancels all shards of that namespace regardless of term number.
  // UNCHANGED leaves the shard as it was. DRAINING closes writes on an
  // opened term below the candidate until that candidate opens.
  // INELIGIBLE consumes no number. A refused change names a predecessor
  // only after fencing. Apply verified bucket facts even for stale epochs.
  // All outcomes except NAMESPACE_GONE require a positive candidate
  // term number and recovered admission state.
  std::optional<WaitingShard> observeTakeover(const TermRecord& previous, const Takeover&);
  // Observe a first-term outcome without a previous open term (e.g. candidate 1, lastOpen 0).
  void observeFirstTerm(const Shard&, const Takeover&);
  // Immediately cancel all pending waits and opened shards for a deleted namespace (§9).
  void observeNamespaceDeleted(std::string_view namespaceId);

  bool recordPartnerAnswer(const Shard&, uint64_t candidateTerm,
      const std::string& partnerNodeId, bool uploadComplete, uint64_t epoch);
  bool recordSoleHolderRelease(const Shard&, uint64_t candidateTerm,
      const std::string& holderNodeId, uint64_t epoch);
  // Timeouts and membership expiries alone never waive an answer.
  void notePeerTimeoutOrLeaseExpiry(const Shard&, const std::string& nodeId);
  // Verify retirement before removing a partner and its answer or resolving
  // a sole-holder wait. Stop the tracker on local retirement.
  kj::Promise<bool> applyVerifiedRetirement(RetirementStore&, std::string nodeId);

  bool readyToOpen(const Shard&, uint64_t candidateTerm) const;
  bool markOpened(const Shard&, uint64_t candidateTerm, uint64_t epoch);
  // Requires a positive supersedingTerm; ignores stale replacements with
  // supersedingTerm strictly below the shard's current waiting, opened or
  // highest known term (§6.3).
  void markReplaced(const Shard&, uint64_t supersedingTerm);

  // Reclaim per-shard term watermarks or deleted-namespace tombstones once
  // outstanding notifications for that shard or namespace have settled (§§8–9).
  void reclaimShard(const Shard&);
  void reclaimNamespace(std::string_view namespaceId);
  size_t retainedShardHistoryCount() const;
  size_t retainedDeletedNamespaceCount() const;

  std::optional<WaitingShard> waitingFor(const Shard&) const;
  std::vector<WaitingShard> allWaiting() const;
  enum class Chain { HEALTHY, DAMAGED, EXHAUSTED };
  // A complete read replaces the previous diagnosis. Never update on a
  // failed page, uncertain retirement lookup or partial owner probe.
  void observeChain(const Shard&, Chain);
  std::vector<Shard> affected(Chain) const;
  std::string statusJson() const;
  ShardRequestDecision checkRequest(const Shard&) const;

private:
  struct Entry {
    TermRecord previous;
    uint64_t candidate = 0;
    uint32_t required = 0;
    bool soleHolder = false;
    std::vector<std::string> holders;
    std::vector<std::string> answered;
    WaitingShard snapshot() const;
    bool isHolder(std::string_view nodeId) const;
    bool countOnce(const std::string& nodeId);
    void retire(const std::string& nodeId);
  };
  std::string localId;
  VoluntaryDepartureStore& departureStore;
  uint64_t localEpoch;
  bool expired = false;
  bool recovered = false;
  bool retiredSelf = false;
  bool departing = false;
  std::set<std::string> deletedNamespaces;
  void observeRetirement(const std::string& nodeId);
  std::map<Shard, Chain, ShardLess> problems;
  std::map<Shard, Entry, ShardLess> pending;
  std::map<Shard, uint64_t, ShardLess> opened;
  std::map<Shard, uint64_t, ShardLess> highestTerm;
  std::map<Shard, uint64_t, ShardLess> clearedThrough;
  std::map<Shard, uint64_t, ShardLess> localFences;
};

}  // namespace coworkerd::data
