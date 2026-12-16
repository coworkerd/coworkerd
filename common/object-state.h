#pragma once

#include "peer-capabilities.h"

#include "object-store.h"

#include <kj/async-io.h>

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

// The cluster's state on the object store, above the client (docs/s3-truth-and-durable-objects.md, sections 1 and 2):
// revision sequences of immutable objects, the clock check that liveness by the store's own clock relies on, the
// membership's objects and how a listing of them reads, and the measurement of whether the store's create-if-absent
// holds under concurrency.
namespace coworkerd {
namespace state { struct ChangeKey; }

// A revision sequence: immutable objects <prefix>/<n>, n = 1, 2, ..., the number 20 decimal digits wide so that key
// order is revision order, each written only if absent -- whoever creates <prefix>/<n> is its n-th writer.
constexpr size_t REVISION_DIGITS = 20;
std::string revisionKey(const std::string& prefix, uint64_t revision);
// The revision of <prefix>/<n> (exactly 20 digits, n > 0); none for any other key.
std::optional<uint64_t> parseRevision(const std::string& key, const std::string& prefix);
// The largest revision of the prefix in a listing; 0 when it has none.
uint64_t latestRevision(const ObjectListing& listing, const std::string& prefix);

struct AppendResult {
  uint64_t revision = 0;
  uint32_t attempts = 0;
  uint64_t dateUnixMs = 0;
};
// Lists the prefix and creates <prefix>/<latest + 1>; when another writer created that one first, waits a jittered
// 5 to 160 ms, lists again and retries, at most `maxAttempts` times in all. Correct only where the store's
// create-if-absent holds under concurrency (measureConditionalPut).
kj::Promise<AppendResult> appendRevision(ObjectStore& store, kj::Timer& timer, std::string prefix, std::string bytes,
    uint32_t maxAttempts = 16);

// A revision sequence with a hint (the desired state, tenant-manifest.h): the hint <...>/current names the current
// revision, and only says so -- a reader reads that revision's object, and lists the prefix when the hint is missing or
// behind what the reader already knows.
struct LatestRevision {
  uint64_t revision = 0;  // 0: the sequence has no revision
  std::string bytes;
  bool listed = false;    // the hint was missing or behind: a listing found the revision
};
// The revision a hint names; none when the hint is missing or does not read as one.
kj::Promise<std::optional<uint64_t>> readHintRevision(ObjectStore& store, std::string hintKey);
// The sequence's latest revision and its bytes: the hint's when it names at least `floor`, else the largest a listing
// names. With `probe`, later revisions are looked for one by one (a writer's hint may lag its revision): GET n + 1 until
// one is missing.
kj::Promise<LatestRevision> readLatestRevision(ObjectStore& store, std::string prefix, std::string hintKey,
    uint64_t floor = 0, bool probe = false);
// The hint after revision `revision` was created: written, then whether a later revision exists is checked (another
// writer may have created one and written its hint before this one), and the hint rewritten to the latest if so.
// Returns the revision the hint names in the end.
kj::Promise<uint64_t> publishHint(ObjectStore& store, std::string prefix, std::string hintKey, uint64_t revision);
// Old revisions go: revision - keep is removed (one per write keeps a sequence at `keep` objects).
kj::Promise<void> pruneRevision(ObjectStore& store, std::string prefix, uint64_t revision, uint64_t keep);

// This machine's real clock, as Unix milliseconds: never the test offset (clockOffsetMsForTest).
uint64_t realClockUnixMs();

// One response of the store against the real clock: when its request was sent and its answer came by this machine's
// clock, and the Date header it carried (whole seconds).
struct ClockSample {
  uint64_t sentUnixMs = 0, receivedUnixMs = 0, dateUnixMs = 0;
};
// The store's clock minus this machine's. The store stamped its Date some time between the request and the answer
// and dropped the milliseconds, so the difference lies between Date - received and Date + 1000 - sent: `skewMs` is
// the middle of that range, and the check fails only when the whole range lies beyond the tolerance, so that a
// clock within it is never refused for the Date's lost milliseconds or the round trip.
struct ClockCheck {
  int64_t skewMs = 0, minSkewMs = 0, maxSkewMs = 0;
  bool exceeds = false;
  bool readable = false;  // the answer carried a Date header
};
ClockCheck checkClock(const ClockSample& sample, uint32_t toleranceMs);

// ---- The membership's objects ----
//   members/<nodeId>/epochs/<epoch>     an epoch's registration: created only if absent, then read back
//   members/<nodeId>/<epoch>            the epoch's heartbeat, overwritten every heartbeat interval
//   members/<nodeId>/<epoch>.draining   its drain marker (seen in a listing; nobody reads its bytes)
//   members/<nodeId>/<epoch>.suspects   its suspects (node/suspects.h): written while it has any, removed when it has none;
//                                       the other members read it in their listing cycle when its ETag changed
//   members/<nodeId>/<epoch>.summary    its bounded state summary (version, applied revision, drain, deployment counts,
//                                       processes, configuration, sandbox, rotation): written on change and refreshed
//                                       every 30 s for moving numbers; read by control planes for /v1/status and /v1/nodes
//   members/<nodeId>/probe/...          the node's own create-if-absent measurement at startup, removed after
//   members/control-plane-<id>          a control plane's address registration, renewed periodically and expired by
//                                       the store's clock; single-segment so no node's members/<nodeId>/* write policy
//                                       covers it while every node reads it in its existing listing of members/
// <epoch> is written 20 digits wide in keys; the epoch is the positive integer (in call ids, `<nodeId>.<epoch>-...`).
constexpr const char* MEMBERS_PREFIX = "members/";
constexpr const char* CONTROL_PLANE_KEY_PREFIX = "members/control-plane-";
constexpr uint64_t CONTROL_PLANE_EXPIRY_MS = 10 * 60 * 1000;
constexpr uint64_t CONTROL_PLANE_DROP_GRACE_MS = 30 * 1000;
constexpr uint64_t CONTROL_PLANE_PRUNE_AGE_MS = 24ULL * 60 * 60 * 1000;
constexpr size_t CONTROL_PLANE_MAX_INSTANCES = 16;
constexpr size_t CONTROL_PLANE_MAX_ADDRESSES = 64;
constexpr size_t NODE_SUMMARY_MAX_BYTES = 256 * 1024;
constexpr size_t NODE_SUMMARY_MAX_PROCESSES = 256 + 256 + 64;  // max ordinary (256) + quarantine (256) + durable (64)
constexpr uint32_t NODE_SUMMARY_REFRESH_MS = 30 * 1000;
std::string memberPrefix(const std::string& nodeId);  // members/<nodeId>/
std::string memberEpochsPrefix(const std::string& nodeId);  // members/<nodeId>/epochs (a revision sequence)
std::string memberRegistrationKey(const std::string& nodeId, uint64_t epoch);
std::string memberHeartbeatKey(const std::string& nodeId, uint64_t epoch);
std::string memberDrainKey(const std::string& nodeId, uint64_t epoch);
std::string memberSuspectsKey(const std::string& nodeId, uint64_t epoch);
std::string memberSummaryKey(const std::string& nodeId, uint64_t epoch);
std::string memberProbePrefix(const std::string& nodeId);  // members/<nodeId>/probe/
std::string controlPlaneRegistrationKey(const std::string& id);  // members/control-plane-<id>
std::optional<std::string> parseControlPlaneKey(std::string_view key);

// What a listing of members/ says about one epoch of one node: when its registration was created, when its heartbeat
// was last written, whether it announced its drain -- all by the store's clock -- and the Date of the page that
// listed its heartbeat.
struct ListedEpoch {
  uint64_t epoch = 0;
  uint64_t registeredUnixMs = 0, heartbeatUnixMs = 0, pageDateUnixMs = 0;
  bool registered = false, heartbeat = false, draining = false, suspects = false, summary = false;
  uint64_t drainKeyUnixMs = 0, suspectsUnixMs = 0, summaryUnixMs = 0, summaryPageDateUnixMs = 0;
  std::string suspectsEtag, summaryEtag;
};
struct ListedNode {
  std::string id;
  std::map<uint64_t, ListedEpoch> epochs;
  uint64_t latest() const { return epochs.empty() ? 0 : epochs.rbegin()->first; }
};
// Every node of a listing of members/ (or of one node's prefix), its epochs in order. Keys of any other shape are
// not members' and are counted in `ignored`.
std::map<std::string, ListedNode> readMemberListing(const ObjectListing& listing, uint64_t* ignored = nullptr);

// Liveness by the store's clock: a heartbeat whose LastModified is more than `ttlSeconds` + `graceMs` behind the
// Date of the page that listed it is out. A node is its newest live epoch.
struct LiveMember {
  std::string id;
  uint64_t epoch = 0;
  uint64_t heartbeatUnixMs = 0;
  int64_t ageMs = 0;
  bool draining = false;
};
std::vector<LiveMember> liveMembers(const std::map<std::string, ListedNode>& nodes, uint32_t ttlSeconds, uint32_t graceMs);

// Whether an identity is in use: one of its heartbeats, or its newest registration, is less than `ttlSeconds` old
// by the listing's Date. `freshestUnixMs` is the newest of those times and `ageMs` its age.
struct IdentityUse {
  bool inUse = false;
  uint64_t freshestUnixMs = 0;
  int64_t ageMs = 0;
  uint64_t freshestEpoch = 0;
};
IdentityUse identityUse(const ListedNode& node, uint64_t dateUnixMs, uint32_t ttlSeconds);

// A heartbeat's value (and, without address and state, a registration's). `instance` names the process that wrote
// it: a random value of each Membership, never reused, so that a process can tell its own objects from another's.
// `durableProcesses`: how many durable processes the node runs (durableObjects.processes); a node with none takes no
// Durable Object shard and is no shard's default owner. A record without the field counts as one.
struct MemberRecord {
  std::string nodeId, address, state = "active", instance;
  uint64_t epoch = 0, startedAtUnixMs = 0, writtenAtUnixMs = 0;
  uint32_t durableProcesses = 1;
  PeerCapabilities peerCapabilities = 0;
  // Missing in older records means generation 0, never the reader's generation.
  uint32_t interNodeGeneration = 0;
};
std::string memberRecordJson(const MemberRecord& record);
// The record in `bytes`, or none when they are not one (the reason in `error`).
std::optional<MemberRecord> parseMemberRecord(const std::string& bytes, std::string* error = nullptr);

// The live members as the control plane and the deployment tool read them: one listing of members/ and, for each live
// (node, epoch), its heartbeat's record for the address -- read once per epoch when a cache is given. Records that
// cannot be read, or name another node or epoch, leave their member out.
struct StoreMember {
  std::string id, address, state;
  uint64_t epoch = 0, startedAtUnixMs = 0, heartbeatUnixMs = 0;
  int64_t heartbeatAgeMs = 0;
  bool hasSummary = false;
  uint64_t summaryUnixMs = 0;
  int64_t summaryAgeMs = -1;
  std::string summaryEtag;
  bool hasSuspects = false;
  std::string suspectsEtag;
};
using StoreMemberCache = std::map<std::pair<std::string, uint64_t>, MemberRecord>;
kj::Promise<std::vector<StoreMember>> readStoreMembers(ObjectStore& store, uint32_t ttlSeconds, uint32_t graceMs,
    StoreMemberCache* cache = nullptr);

// ---- Node state summaries and suspects (read by control planes from members/) ----
bool validateNodeSummaryJson(const std::string& bytes, const std::string& expectedNodeId, uint64_t expectedEpoch,
    std::string* error = nullptr);

struct MemberSuspectEntry {
  std::string tenant, workerId, sourceNodeId, processId, invocationId;
  uint64_t generation = 0, count = 0, recognizedAtUnixMs = 0, expiresAtUnixMs = 0, durationMs = 0;
  std::string json() const;
};
std::optional<std::vector<MemberSuspectEntry>> parseMemberSuspects(const std::string& bytes,
    const std::string& expectedNodeId, std::string* error = nullptr);

// One member's state as the control plane renders it for /v1/status and /v1/nodes.
struct EvaluatedMember {
  StoreMember member;
  bool reachable = false;
  uint64_t heartbeatAgeMs = 0;
  std::optional<uint64_t> summaryAgeMs;
  std::optional<std::string> summaryJson;  // Last known valid summary JSON, retained alongside reachable: false during outages
  std::optional<std::vector<MemberSuspectEntry>> suspects;  // nullopt when listed suspects could not be read/parsed and nothing is cached
  std::string problem;
};

std::string renderNodeSummaryJson(const EvaluatedMember& evaluated, bool detail, bool tenantView, uint64_t nowUnixMs = 0);

struct ObjectFetchResult {
  bool ok = false;
  bool notFound = false;
  std::string bytes;
  std::string error;
};

// Control-plane directory of live members, their ETag-cached .summary objects, and their ETag-cached .suspects objects.
// During an object-store outage, keeps the last listed members and cached summaries while advancing lastHeartbeatAgeMs
// and summaryAgeMs on the monotonic clock; once heartbeatAgeMs exceeds ttlSeconds + graceMs, reachable transitions to
// false with a problem naming since when the store could not be read, while last known fields and summaryAgeMs stay.
class MemberStateDirectory {
public:
  MemberStateDirectory(uint32_t ttlSeconds, uint32_t graceMs) : ttlSeconds(ttlSeconds), graceMs(graceMs) {}

  kj::Promise<std::vector<EvaluatedMember>> apply(const ObjectListing& listing, double nowMonotonicMs, uint64_t nowUnixMs,
      std::function<kj::Promise<ObjectFetchResult>(std::string key)> fetch,
      std::function<bool(const std::string& nodeId)> filter = {},
      uint64_t refreshSeq = 0);

  kj::Promise<std::vector<EvaluatedMember>> refresh(ObjectStore& store, double nowMonotonicMs, uint64_t nowUnixMs,
      std::function<bool(const std::string& nodeId)> filter = {});

  // Records a members/ listing failure (store outage) and returns the last known members evaluated at nowMonotonicMs,
  // or std::nullopt if no listing has ever succeeded yet.
  std::optional<std::vector<EvaluatedMember>> noteListingFailure(double nowMonotonicMs, uint64_t nowUnixMs,
      std::string error, uint64_t refreshSeq = 0);

  std::vector<EvaluatedMember> evaluate(double nowMonotonicMs, uint64_t nowUnixMs) const;
  // Sample the monotonic clock after the last asynchronous read. A
  // cached status view during an outage cannot prove current membership.
  std::string deploymentStatus(const state::ChangeKey&, const std::string& tenant,
      double nowMonotonicMs, bool admin) const;
  bool hasListing() const { return lastMembers.has_value(); }
  std::optional<uint64_t> storeUnavailableSince() const { return storeUnavailableSinceUnixMs; }
  StoreMemberCache& recordsCache() { return memberRecords; }

  uint64_t summaryReadsCount() const { return summaryReads; }
  uint64_t summaryReadFailuresCount() const { return summaryReadFailures; }
  uint64_t suspectsReadsCount() const { return suspectsReads; }

private:
  struct CachedSummary {
    std::string etag;
    std::string rawJson;
    uint64_t summaryUnixMs = 0;
    uint64_t ageAtListMs = 0;
    double listedAtMonotonicMs = 0;
  };
  struct CachedSuspects {
    std::string etag;
    std::vector<MemberSuspectEntry> entries;
  };
  struct TrackedMember {
    StoreMember member;
    double listedAtMonotonicMs = 0;
    std::optional<CachedSummary> summary;
    bool summaryCurrent = false;
    bool heartbeatGone = false;
    // Present only with an active heartbeat and both page clocks.
    std::string deploymentInstance;
    std::string summaryProblem;
    std::optional<std::vector<MemberSuspectEntry>> suspects;
  };

  uint32_t ttlSeconds, graceMs;
  uint64_t nextRefreshSeq = 0, appliedRefreshSeq = 0;
  StoreMemberCache memberRecords;
  std::map<std::pair<std::string, uint64_t>, CachedSummary> summaryCache;
  std::map<std::pair<std::string, uint64_t>, CachedSuspects> suspectsCache;
  std::optional<std::vector<TrackedMember>> lastMembers;
  bool entireMembership = false;
  std::optional<uint64_t> storeUnavailableSinceUnixMs;
  std::string lastStoreError;
  uint64_t summaryReads = 0, summaryReadFailures = 0, suspectsReads = 0;
};

// ---- Node state summary publisher (write on change, refresh slowly, one write at a time) ----
struct NodeSummaryPublisherConfig {
  uint32_t refreshIntervalMs = NODE_SUMMARY_REFRESH_MS;
  uint32_t checkIntervalMs = 250;
  uint32_t retryBaseMs = 250;
  uint32_t retryMaxMs = 2000;
  uint32_t unknownOutcomeRewriteMs = 1500;
};

struct BuiltNodeSummary {
  std::string fingerprint;
  std::string body;
};

struct NodeSummaryPublisherHooks {
  std::function<double()> nowMonotonicMs;
  std::function<uint64_t()> nowUnixMs;
  std::function<bool()> isLive;
  std::function<std::string()> epoch;
  std::function<std::string()> structuralFingerprint;
  std::function<kj::Promise<BuiltNodeSummary>()> buildSummary;
  std::function<kj::Promise<void>(std::string)> writeSummary;
};

class NodeSummaryPublisher {
public:
  NodeSummaryPublisher(kj::Timer& timer, NodeSummaryPublisherHooks hooks,
      NodeSummaryPublisherConfig config = {});

  // Wakes the publisher loop to coalesce an immediate write if structural state changed.
  void notify();
  // Best-effort single attempt (used at node startup before opening ingress).
  kj::Promise<bool> publishOnce();
  // Main loop: at most one write in flight; writes immediately (coalesced) on structural or epoch changes,
  // refreshes every refreshIntervalMs (30 s) for moving numbers, and rewrites once after recovering from an
  // unknown write outcome so a late-arriving older write cannot overwrite a newer revision.
  kj::Promise<void> run();

  // Exposed for deterministic unit testing and GET /__coworkerd/state observability.
  kj::Promise<bool> pollOnce();
  double nextWakeDelayMs() const;
  std::string json() const;

  uint64_t writesCount() const { return writes; }
  uint64_t writeFailuresCount() const { return writeFailures; }
  uint64_t unknownOutcomeConfirmationsCount() const { return unknownOutcomeConfirmations; }
  bool hasUnknownOutcomePending() const { return unknownOutcomePending; }
  const std::string& lastWrittenEpoch() const { return writtenEpoch; }
  const std::string& lastWrittenFingerprint() const { return writtenFingerprint; }

private:
  bool shouldWrite(double now, const std::string& currentEpoch, const std::string& currentFingerprint) const;
  void recordFailure(const std::string& currentEpoch, std::string fingerprint, const std::string& reason,
      bool writeAttempted);

  kj::Timer& timer;
  NodeSummaryPublisherHooks hooks;
  NodeSummaryPublisherConfig config;
  bool inFlight = false;
  bool hasWritten = false;
  std::string writtenEpoch;
  std::string writtenFingerprint;
  double writtenAtMs = 0;
  bool unknownOutcomePending = false;
  std::string unknownOutcomeEpoch;
  std::optional<double> confirmAfterMs;
  uint32_t consecutiveFailures = 0;
  double retryAfterMs = 0;
  std::string lastFailedEpoch;
  std::string lastFailedFingerprint;
  uint64_t writes = 0, writeFailures = 0, unknownOutcomeConfirmations = 0;
  uint64_t lastWriteAtUnixMs = 0;
  std::string lastError;
  kj::Own<kj::PromiseFulfiller<void>> wake;
};

// ---- Control-plane address registrations ----
// Each control plane writes {"instance":"<host>:<pid>","addresses":[...]} at members/control-plane-<id> and renews it.
// Nodes read the registrations with their existing listing of members/, keep the 16 most recently renewed valid entries,
// cache each body by (id, ETag), keep the last set across listing or GET failures, and drop expired registrations only
// after listings have succeeded continuously for CONTROL_PLANE_DROP_GRACE_MS (30 s, three renewals).
struct ListedControlPlane {
  std::string id, key, etag;
  uint64_t lastModifiedUnixMs = 0, pageDateUnixMs = 0;
};
std::vector<ListedControlPlane> readControlPlaneListing(const ObjectListing& listing);

struct ControlPlaneRecord {
  std::string instance;
  std::vector<std::string> addresses;  // IPv6 literals bracketed ([::1]) as EgressService reads HOST[:PORT]
};
std::string controlPlaneRecordJson(const ControlPlaneRecord& record);
std::optional<ControlPlaneRecord> parseControlPlaneRecord(const std::string& bytes, std::string* error = nullptr);

struct ControlPlaneEntry {
  std::string id, key, etag, instance;
  std::vector<std::string> addresses;
  uint64_t lastModifiedUnixMs = 0;
  // Store-clock age at the listing that last saw this entry (clamped >= 0), and the monotonic ms of that listing.
  uint64_t ageAtListMs = 0;
  double listedAtMonotonicMs = 0;
};

struct ControlPlaneFetchResult {
  bool ok = false;
  bool notFound = false;
  std::string bytes;
  std::string error;
};

class ControlPlaneDirectory {
public:
  explicit ControlPlaneDirectory(uint64_t expiryMs = CONTROL_PLANE_EXPIRY_MS,
      uint64_t dropGraceMs = CONTROL_PLANE_DROP_GRACE_MS,
      size_t maxInstances = CONTROL_PLANE_MAX_INSTANCES)
      : expiryMs(expiryMs), dropGraceMs(dropGraceMs), maxInstances(maxInstances) {}

  // Listing failed (or was incomplete): keep the last entries intact and reset the continuous-listing grace.
  void noteListingFailure() { listingsSucceededSinceMs.reset(); }

  bool canDropExpired(double nowMonotonicMs) const {
    return listingsSucceededSinceMs.has_value() && *listingsSucceededSinceMs <= nowMonotonicMs &&
        (nowMonotonicMs - *listingsSucceededSinceMs >= static_cast<double>(dropGraceMs));
  }

  // Applies one members/ listing. Returns the number of non-404 GET read failures in this cycle (malformed bodies and
  // 404s do not count as read failures).
  kj::Promise<uint64_t> apply(const ObjectListing& listing, double nowMonotonicMs,
      std::function<kj::Promise<ControlPlaneFetchResult>(const std::string& key)> fetch);

  std::vector<std::string> endpoints() const;
  std::string json(double nowMonotonicMs) const;

  const std::map<std::string, ControlPlaneEntry>& entries() const { return current; }
  uint64_t readsCount() const { return reads; }
  uint64_t readFailuresCount() const { return readFailures; }
  uint64_t refusedCount() const { return refused; }

private:
  uint64_t expiryMs, dropGraceMs;
  size_t maxInstances;
  std::optional<double> listingsSucceededSinceMs;
  std::map<std::string, ControlPlaneEntry> current;
  uint64_t reads = 0, readFailures = 0, refused = 0;
};

// ---- Whether the store's create-if-absent holds under concurrency ----
// `writers` concurrent creates of one key, in `rounds` rounds over as many keys under `prefix` (every round at once:
// a store that serializes the writers of one key lets them in one by one, and the rounds do not wait for each other),
// then every key removed. Atomic when every round had exactly one writer told "created".
struct ConditionalPutError {
  uint32_t round, writer;
  ObjectCreateFailure failure;
};
struct ConditionalPutMeasurement {
  uint32_t writers = 0, rounds = 0;
  uint32_t roundsWithExactlyOne = 0, roundsWithMore = 0, roundsWithNone = 0;
  std::vector<uint32_t> createdPerRound;
  std::map<std::string, uint64_t> statuses;  // "200", "412", "409", "error"
  std::vector<ConditionalPutError> errors;
  uint64_t retriedCreates = 0, retryAttempts = 0, confirmedAfter503 = 0;
  std::map<std::string, uint64_t> retriedStatuses;  // Terminal statuses for creates that sent another PUT.
  uint64_t elapsedMs = 0;
  bool atomic() const { return rounds > 0 && roundsWithExactlyOne == rounds; }
  std::string json() const;
};
kj::Promise<ConditionalPutMeasurement> measureConditionalPut(ObjectStore& store, std::string prefix, uint32_t writers,
    uint32_t rounds);

}  // namespace coworkerd
