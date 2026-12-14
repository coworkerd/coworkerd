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
// after O13 closure, upload/settlement and release.
namespace coworkerd::data {

inline constexpr std::string_view SHARD_WAITING_ERROR_CODE = "DO_SHARD_WAITING";
inline constexpr uint32_t SHARD_WAITING_HTTP_STATUS = 503;

// Bounds for cluster/retired-nodes/<node id> JSON records and cleanup (docs/bucket-format.md §12).
// Ordinary traffic reaches the 1,024-byte text bound when an operator supplies
// a long explanation or requester identifier, and reaches the 64-level nesting
// bound only when a future extension nests 63 containers inside this flat record.
// Membership cleanup lists members/<node id>/ in pages of up to 1,000 keys;
// ordinary traffic reaches a second page when a long-lived node accumulates
// more than 200 membership epochs before retirement, and reaches ListingProgress's
// 100,000-page scan limit only after tens of millions of uncleaned epochs.
inline constexpr size_t MAX_RETIREMENT_TEXT_BYTES = 1024;
inline constexpr uint32_t MAX_RETIREMENT_JSON_DEPTH = 64;
inline constexpr uint32_t MEMBERSHIP_CLEANUP_PAGE_SIZE = 1000;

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

class RetirementStore {
public:
  virtual ~RetirementStore() = default;
  // Simulate retries, a late member and interrupted cleanup. The immutable
  // record wins even if the member is still listed. The retired node stops
  // permanently when it sees its own record. Preserve hourly usage.
  virtual kj::Promise<Retirement> createOnce(Retirement) = 0;
  virtual kj::Promise<bool> retired(std::string nodeId) = 0;
  virtual kj::Promise<void> removeMembership(std::string nodeId) = 0;
  virtual kj::Promise<void> removeDurableUsage(std::string nodeId) = 0;
};

// ObjectStore-backed RetirementStore using common/state/keys exclusively.
// Confirms 404 absence (rejecting 404 NoSuchBucket), validates record nodeId
// and format on read/retired checks, deletes only parsed MemberKey entries
// under members/<id>/ (leaving probes and unknown extensions untouched) and
// nodes/<id>/durable-usage, and never touches nodes/<id>/usage/...
std::unique_ptr<RetirementStore> makeRetirementStore(ObjectStore&, uint64_t format,
    uint32_t listPageSize = MEMBERSHIP_CLEANUP_PAGE_SIZE);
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

// Voluntary permanent departure requires durable closure of partner appends
// across restarts, settlement of admitted appends, upload of outstanding live
// data (own and partner records for live namespaces/facets), durable settlement
// and local reclamation for all permanently deleted facets and namespaces
// (instead of uploading deleted data, including resumed cleanup after restart),
// and release of live owned shards under O13 before creating the retirement
// record (docs/durable-data-format.md §§6.1, 6.4, 10; bucket-format.md §12).
// Temporary absence and planned restart leave the node id usable.
struct VoluntaryDeparturePreconditions {
  bool partnerAppendsClosedDurably = false;
  bool admittedAppendsSettled = false;
  bool liveRecordsUploaded = false;
  bool deletedSettlementComplete = false;
  bool liveOwnedShardsReleased = false;
  bool ready() const {
    return partnerAppendsClosedDurably && admittedAppendsSettled &&
        liveRecordsUploaded && deletedSettlementComplete && liveOwnedShardsReleased;
  }
};

struct UnreachableProof {
  NodeExclusion* exclusion = nullptr;
  OperatorConfirmation confirmation;
};
using RetirementAuthorization = std::variant<UnreachableProof, VoluntaryDeparturePreconditions>;

// Retires a node only after verifying the prerequisites for either an
// unreachable node or voluntary permanent departure (§6.4, §12). No public
// retirement entry point creates cluster/retired-nodes/<id> without proof.
kj::Promise<Retirement> retireNode(RetirementStore&, Retirement, RetirementAuthorization);
kj::Promise<Retirement> retireUnreachableNode(RetirementStore&, NodeExclusion&,
    Retirement, OperatorConfirmation);
kj::Promise<Retirement> retireVoluntaryNode(RetirementStore&, Retirement,
    const VoluntaryDeparturePreconditions&);

// Enforces pre-registration, post-registration retirement checks and the atomic
// directory activation fence (common/state/bucket-marker.h) before activating
// any new epoch, and stops the node for good once retired (§12).
class NodeRegistrationGate {
public:
  NodeRegistrationGate(std::string nodeId, std::string instance,
      RetirementStore&, state::NodeDirectory&, const NodeExclusion* exclusion = nullptr);
  const std::string& nodeId() const;
  const std::string& instance() const;
  bool stoppedForGood() const;
  std::optional<uint64_t> activeEpoch() const;
  kj::Promise<bool> registerAndActivateEpoch(uint64_t epoch,
      std::function<kj::Promise<void>(uint64_t)> publishEpoch);
  kj::Promise<bool> verifyStillActive();

private:
  std::string id;
  std::string inst;
  RetirementStore& store;
  state::NodeDirectory& directory;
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
// completion, verified retirements, timeouts/expiries, opening, replacement,
// namespace deletion and reclamation once outstanding notifications settle.
class ShardWaitTracker {
public:
  explicit ShardWaitTracker(std::string localNodeId = {});
  bool selfRetired() const;

  // Record a takeover outcome. Supports first-term OPEN (previous.number == 0,
  // lastOpen == 0, candidate >= 1) as well as subsequent terms. NAMESPACE_GONE
  // immediately cancels all shards of that namespace regardless of term number.
  std::optional<WaitingShard> observeTakeover(const TermRecord& previous, const Takeover&);
  // Observe a first-term outcome without a previous open term (e.g. candidate 1, lastOpen 0).
  void observeFirstTerm(const Shard&, const Takeover&);
  // Immediately cancel all pending waits and opened shards for a deleted namespace (§9).
  void observeNamespaceDeleted(std::string_view namespaceId);

  bool recordPartnerAnswer(const Shard&, uint64_t candidateTerm,
      const std::string& partnerNodeId, bool uploadComplete);
  bool recordSoleHolderRelease(const Shard&, uint64_t candidateTerm,
      const std::string& holderNodeId);
  // Timeouts and membership expiries alone never waive an answer.
  void notePeerTimeoutOrLeaseExpiry(const Shard&, const std::string& nodeId);
  // Verifies store.retired(nodeId) before counting nodeId once (naming no
  // databases) only on waiting shards that await it. Stops the tracker if
  // localNodeId itself is confirmed retired.
  kj::Promise<bool> applyVerifiedRetirement(RetirementStore&, std::string nodeId);

  bool readyToOpen(const Shard&, uint64_t candidateTerm) const;
  bool markOpened(const Shard&, uint64_t candidateTerm);
  // Ignores stale replacements with supersedingTerm strictly below the shard's
  // current waiting, opened or highest known term (§6.3).
  void markReplaced(const Shard&, uint64_t supersedingTerm = 0);

  // Reclaim per-shard term watermarks or deleted-namespace tombstones once
  // outstanding notifications for that shard or namespace have settled (§§8–9).
  void reclaimShard(const Shard&);
  void reclaimNamespace(std::string_view namespaceId);
  size_t retainedShardHistoryCount() const;
  size_t retainedDeletedNamespaceCount() const;

  std::optional<WaitingShard> waitingFor(const Shard&) const;
  std::vector<WaitingShard> allWaiting() const;
  std::string statusJson() const;
  ShardRequestDecision checkRequest(const Shard&) const;

private:
  struct ShardLess {
    bool operator()(const Shard& a, const Shard& b) const {
      return a.namespaceId != b.namespaceId ? a.namespaceId < b.namespaceId : a.number < b.number;
    }
  };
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
  };
  std::string localId;
  bool retiredSelf = false;
  std::set<std::string> deletedNamespaces;
  std::map<Shard, Entry, ShardLess> pending;
  std::map<Shard, uint64_t, ShardLess> opened;
  std::map<Shard, uint64_t, ShardLess> highestTerm;
  std::map<Shard, uint64_t, ShardLess> clearedThrough;
};

}  // namespace coworkerd::data
