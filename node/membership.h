#pragma once

#include "control-rounds.h"
#include "peer-capabilities.h"
#include "execution-incarnation.h"
#include "member-directory.h"
#include "inter-node-generation.h"

#include "config.h"
#include "object-state.h"
#include "support.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>

#include <cstdint>
#include <limits>
#include <functional>
#include <array>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

namespace coworkerd {

struct Member {
  std::string id;
  std::string address;
  std::string epoch;
  uint64_t startedAtUnixMs;
  // "active", or "draining" once the Server announced its exit: it takes no
  // new work, finishes what it has and then removes its objects. A value without the
  // field is active.
  std::string state = "active";
  // objectStore: its heartbeat's LastModified and how far it was behind the Date of the listing that last saw it.
  uint64_t heartbeatUnixMs = 0;
  int64_t heartbeatAgeMs = 0;
  // objectStore: its durable processes (durableObjects.processes, from its heartbeat): a member with none is no Durable
  // Object shard's default owner.
  uint32_t durableProcesses = 1;
  std::string instance = {};
  PeerCapabilities peerCapabilities = 0;
  uint32_t interNodeGeneration = 0;
};

// The lease of this process's membership epochs (objectStore), judged synchronously next to every confirmation of a
// Durable Object write. All times are on the lease clock, leaseClockMs(), in ms.
//
// S and D: the send time and the cadence slot of the last heartbeat whose success was handled before its end; T and I:
// the TTL and the heartbeat interval. The epoch is HELD while now < S + T (equal is not). Past it, a heartbeat of the
// same epoch still in flight whose slot is at most D + T keeps the answer back (WAIT), until it settles or until its
// end, min(sent, slot) + I, which nothing moves -- and so does the last slot within D + T while it has come but its
// heartbeat has not gone out yet; without either the epoch is EXPIRED and fenced: it never holds again in this
// process, whatever answer comes later. A heartbeat's slot after the epoch's first is D plus the cadence's own distance
// from D's slot (cadenceSlot), so that the slot on the TTL is exactly D + T, whatever the clock readings' jitter. A success counts only when it is handled before its heartbeat's end, for
// the epoch it was sent for, and never moves S or D back. Before the first success of an epoch nothing is held
// (NOT_HELD), which fences nothing. A clock that cannot be read or goes back fences the epoch.
//
// The lease clock is CLOCK_BOOTTIME put forward by what the store's answers show it did not count (StoreTimeGauge,
// common/object-store.h): a pause of the machine ends the lease with the first answer of the store after it. A
// heartbeat's slot moves with it (the cadence is kept by the event loop's clock, which did not count the pause either),
// but which slot it is, is decided on the cadence (cadencePosition); how long it is waited for is judged by the lease
// clock and never past S + T + I.
class LeaseTracker {
public:
  enum class Verdict : uint8_t { HELD, WAIT, NOT_HELD, EXPIRED };
  struct Judgment {
    Verdict verdict = Verdict::NOT_HELD;
    // HELD: S + T; WAIT: the earliest end of a heartbeat that keeps the answer back.
    double untilMs = 0;
    const char* reason = "";
  };
  LeaseTracker(double ttlMs, double intervalMs): ttlMs(ttlMs), intervalMs(intervalMs) {}
  // A new epoch of this process (a registration): it holds nothing until one of its heartbeats succeeds in time. The
  // answers of the earlier epochs' heartbeats no longer change anything.
  void begin(uint64_t epoch);
  // A heartbeat of the current epoch goes out at `nowMs` for the cadence slot `slotMs` (at most `nowMs`). Its id, or 0
  // when the epoch is not the current one or is fenced: nothing is sent then.
  // `aheadMs`: how far the lease clock was put forward at that time (StoreTimeGauge).
  uint64_t sent(uint64_t epoch, double nowMs, double slotMs, double aheadMs = 0);
  // The store's answer to heartbeat `id`, handled at `nowMs`, with the lease clock put forward by `aheadMs` by then.
  // True when it renewed the lease. The heartbeat's end moves with what the lease clock was put forward by while it was
  // in flight: that is time this machine did not count, not time the heartbeat took.
  bool settled(uint64_t id, bool ok, double nowMs, double aheadMs = 0);
  // The lease-clock slot of a heartbeat `sinceRenewedSlotMs` after the slot of the heartbeat that last renewed the
  // lease, on the cadence (only meaningful once renewed()), with the lease clock put forward by `aheadMs` by then: the
  // distance comes from the event loop's clock, which does not count what the lease clock was put forward by since.
  double cadenceSlot(double sinceRenewedSlotMs, double aheadMs = 0) const {
    return okSlotMs + sinceRenewedSlotMs + (aheadMs - okAheadMs);
  }
  // The slot writeHeartbeat sends a heartbeat for: once the epoch was renewed, a heartbeat on the cadence is the
  // renewing slot plus the cadence's distance (an exact multiple of the interval), never a reading -- `sentMs` and
  // `lateMs` (how late the event loop's timer fired) carry the readings' jitter and are not used for it. The epoch's
  // first heartbeat, and one off the cadence, take their send reading.
  double slotFor(bool onCadence, double sentMs, double lateMs, double sinceRenewedSlotMs, double aheadMs = 0) const {
    (void)lateMs;
    return onCadence && held ? cadenceSlot(sinceRenewedSlotMs, aheadMs) : sentMs;
  }
  bool renewed() const { return held; }
  // Where a slot taken with the lease clock put forward by `aheadMs` lies on the cadence of the renewing heartbeat: the
  // slot less what the lease clock was put forward by since that renewal. On a healthy node the store's answers move
  // the lease clock by a few milliseconds all the time; the slot on the TTL is still exactly S + T here.
  double cadencePosition(double slotMs, double aheadMs) const { return slotMs - (aheadMs - okAheadMs); }
  // A heartbeat abandoned without an answer (its request was canceled): it keeps nothing back any more.
  void forget(uint64_t id) { pending.erase(id); }
  // The lease of `epoch` at `nowMs`. EXPIRED for the current epoch fences it (the reason is kept).
  Judgment judge(uint64_t epoch, double nowMs);
  void fence(uint64_t epoch, const char* reason);
  bool fenced(uint64_t epoch) const { return epoch != current || currentFenced; }
  uint64_t epoch() const { return current; }
  const char* fenceReason() const { return reason; }
  size_t inFlight() const { return pending.size(); }
  // Successes handled after their heartbeat's end (or for an epoch that changed or was fenced): counted, never renewing.
  uint64_t lateSuccesses = 0, fences = 0;

private:
  struct Pending { uint64_t epoch; double sentMs, slotMs, endMs, aheadMs; };
  double ttlMs, intervalMs;
  uint64_t current = 0, nextId = 0;
  bool currentFenced = false, held = false;
  // lastSentBaseMs: the latest computed slot sent, less what the lease clock was put forward by then.
  double okSentMs = 0, okSlotMs = 0, okAheadMs = 0, lastNowMs = 0,
      lastSentBaseMs = -std::numeric_limits<double>::infinity();
  const char* reason = "";
  std::map<uint64_t, Pending> pending;
};

// The lease of this process's epochs as both sides of a confirmation use it: the membership renews and closes it, the
// durable log judges it beside each confirmation. Every call takes the lock and reads the lease clock inside it. A
// reading taken before the lock could be older than the one the last caller judged by, and the tracker would take that
// for a clock that went back. Under the lock there is the reading, the comparison and nothing that can wait or write.
//
// A closed epoch is never held again. So a judgment is either earlier than the closing or EXPIRED, and whatever shows
// the loss to other nodes has to come after the closing.
class NodeLease {
public:
  // `storeTime`: the store's answers put the lease clock forward (StoreTimeGauge); without it the local clock alone.
  NodeLease(double ttlMs, double intervalMs, double (*clock)() = leaseClockMs,
      std::shared_ptr<StoreTimeGauge> storeTime = {})
      : tracker(ttlMs, intervalMs), clock(clock), storeTime(std::move(storeTime)) {}
  KJ_DISALLOW_COPY_AND_MOVE(NodeLease);

  struct Judgment: LeaseTracker::Judgment {
    double atMs = 0;  // the reading it was judged by
  };
  Judgment judge(uint64_t epoch);
  // Whether what this process has under `epoch` is still its own: held, or once held and only waiting for a heartbeat
  // that decides. That wait ends one interval after the TTL at the latest. It is enough to go on: to write to the own
  // disk and to keep a connection, a task or a timer. Whatever has an effect outside asks for HELD: a confirmation, an
  // answer as a partner, a write to or delete from the bucket, a new term. So HELD stays the rule, and this one is for
  // places where a refusal could not be made good when the same epoch goes on a moment later.
  bool mine(uint64_t epoch);
  void close(uint64_t epoch, const char* reason);
  // The lease clock now, judging nothing. Negative: it cannot be read.
  double nowMs() const;

  void begin(uint64_t epoch);
  // A heartbeat goes out now, for the slot LeaseTracker::slotFor names. Its id, or 0: the epoch is closed.
  uint64_t sent(uint64_t epoch, bool onCadence, double lateMs, double sinceRenewedSlotMs);
  bool settled(uint64_t id, bool ok);
  void forget(uint64_t id);

  struct Summary {
    bool closed = false;
    const char* reason = "";
    uint64_t closings = 0, lateSuccesses = 0;
  };
  Summary summary(uint64_t epoch) const;
  // What the store's answers put the lease clock forward by (zeros without a gauge).
  StoreTimeGauge::Summary storeTimeSummary() const { return storeTime ? storeTime->summary() : StoreTimeGauge::Summary{}; }

private:
  // The lease clock: the local reading (-1 when it cannot be read) plus what the store's answers put it forward by.
  double read(double& aheadMs) const;
  mutable std::mutex mutex;
  LeaseTracker tracker;
  double (*clock)();
  std::shared_ptr<StoreTimeGauge> storeTime;
};

// What the durable log knows of the membership. It gets a copy of its own whenever something of it changed (onMembers).
struct MemberTable {
  // Only successfully held identities from this Membership instance belong here.
  // Re-registration retains them; a new Server process starts with an empty set.
  // (objectStore: an epoch that expired by this node's own clock stays held -- its stateless calls are served -- and is
  // never renewed: re-registration takes a new one.)
  std::set<std::string> heldEpochs;
  uint32_t grantedTtlSeconds = 0, livenessGraceMs = 0, listIntervalMs = 0;
  std::map<std::string, Member> members;
  // Recovery may need a process that is no longer a live member. This is an address
  // cache, never an authority for placement or a proof that a missing process died.
  std::map<std::string, Member> recoveryMembers;
  bool recoveryHistoryIncomplete = false;
  // Lease clock at the start of the last complete, dated member scan.
  // A retained table can still route requests after a failed LIST, but
  // cannot establish compatibility for automatic merges and snapshots.
  double compactionListMs = -1;
  std::string unreadableMembers;  // Live IDs skipped in the last published scan.
};

// All access takes place on the Server's KJ event loop. Request handling only
// reads this local view; it never waits for the authority.
struct MembershipView: MemberTable {
  uint32_t interNodeGeneration = INTER_NODE_GENERATION;
  // Informational after registration: this first admission guard does not
  // change peer/placement selection or pretend to support a rolling upgrade.
  std::map<std::string, Member> generationMismatches;
  std::string backend;
  std::string epoch;
  std::string leaseStatus = "starting";
  bool leaseConnected = false;
  bool watchConnected = false;
  uint64_t registrations = 0;
  uint64_t startupCollisionWaitMs = 0;
  std::string lastError;
  // This Server announced its exit; its member value says so once
  // `drainAnnounce` is "announced". No new epoch is registered while draining.
  bool draining = false;
  std::string drainAnnounce = "none";
  uint64_t drainAnnouncedAtUnixMs = 0, drainAnnounceAttempts = 0;
  // The removal of this epoch's objects at exit: "none", "removed", "no-lease" (none held; the file membership's answer),
  // "skipped: ..." (another process holds the id) or "failed: ...".
  std::string revokeStatus = "none";
  uint64_t revokedAtUnixMs = 0;
  uint64_t memberChanges = 0;
  void rememberForRecovery(const Member& member);
  // Member keys whose value cannot be read (skipped: the other members are applied as usual), and how many
  // such values were skipped since this process started.
  std::set<std::string> invalidMembers;
  uint64_t skippedMemberValues = 0;
  // objectStore: what this membership's object store client met (ObjectStoreStats), as of its last registration,
  // heartbeat or listing.
  std::string storeClient;

  // ---- objectStore (the json() of the other backends leaves these out) ----
  std::string storeEndpoint, bucket, instance;
  uint32_t heartbeatIntervalMs = 0, clockSkewToleranceMs = 0, createSettleMs = 0;
  uint64_t heartbeatsWritten = 0, heartbeatFailures = 0, lists = 0, listFailures = 0, addressReads = 0;
  uint64_t lastHeartbeatAtUnixMs = 0, lastListAtUnixMs = 0, lastListMembers = 0, ignoredKeys = 0;
  // The Date of the store's answer to the last listing that applied (the store's clock): what the member table knows is
  // as of then.
  uint64_t lastListDateUnixMs = 0;
  // This node's durable processes, as its heartbeat announces them.
  uint32_t durableProcesses = 1;
  bool stopping = false;  // Set before withdrawing the heartbeat. Never cleared.
  // Past the TTL without a heartbeat written, by this node's monotonic clock: the others drop it, and it places on
  // itself only when no other member takes a call (the calls addressed to an epoch it held are still served), until it
  // registers a new epoch.
  bool selfExpired = false;
  uint64_t selfExpiries = 0, selfExpiredAtUnixMs = 0;
  // The lease (LeaseTracker): the clock it is judged by ("boottime" on Linux, else "monotonic", for development), why
  // the current epoch was fenced, and the heartbeat successes that came too late to renew it.
  std::string leaseClock, leaseFenceReason;
  // What the store's answers put the lease clock forward by (StoreTimeGauge): in all, the steps, the last one, and the
  // answers that carried no usable Date.
  double leaseClockAheadMs = 0, leaseClockLastStepMs = 0;
  uint64_t leaseClockSteps = 0, leaseClockUndatedAnswers = 0;
  uint64_t leaseFences = 0, lateHeartbeats = 0;
  // Every heartbeat PUT, answered or not, from its start to its end by the monotonic clock (on its own connections:
  // ObjectStoreLane::HEARTBEAT): the last, the longest, the sum (a mean) and how many took longer than 10, 50, 100, 250,
  // 500 and 1,000 ms.
  uint64_t heartbeatPuts = 0;
  double heartbeatPutLastMs = 0, heartbeatPutMaxMs = 0, heartbeatPutTotalMs = 0;
  std::array<uint64_t, 6> heartbeatPutsOver{};
  // The recovery anchor: once this node could not list the store for longer than the TTL, the members it had whose
  // heartbeat objects are still listed stay in its table until recoveredUntilUnixMs (the store's clock: the recovery
  // + TTL + grace) unless a newer epoch of theirs appears. recoveries counts the anchors, keptMembers the members the
  // last listing kept that way.
  uint64_t recoveries = 0, recoveredUntilUnixMs = 0, keptMembers = 0;
  // The clock check: the store's clock minus this machine's (the middle of the range a Date header allows) and when.
  int64_t clockSkewMs = 0, clockSkewMinMs = 0, clockSkewMaxMs = 0;
  uint64_t clockCheckedAtUnixMs = 0, clockChecks = 0, clockWarnings = 0;
  // Registration: attempts, registrations whose read-back was another process's (lost), the waits for an identity
  // still in use.
  uint64_t registrationAttempts = 0, registrationsLost = 0, identityWaits = 0;
  // Another process holds this node's id (a newer epoch of it, or another process's bytes in this epoch's heartbeat):
  // this one takes no new work, drains and exits with 3.
  bool identityTaken = false;
  std::string identityTakenReason;
  uint64_t ownHeartbeatChecks = 0, ownHeartbeatMissing = 0;
  // Listings that did not hold this node's own heartbeat although it had written one within the TTL: not a listing
  // of the members, so nobody was dropped by it.
  uint64_t incompleteListings = 0;
  uint64_t oldObjectsRemoved = 0;
  // This node's suspects object (members/<nodeId>/<epoch>.suspects): writes, removals and whether its current epoch has
  // one; the other members' objects read (each when its ETag changed) and how many GETs that took.
  uint64_t suspectsWritten = 0, suspectsRemoved = 0, suspectsWriteFailures = 0, suspectsReads = 0, suspectsReadFailures = 0;
  bool suspectsObject = false;
  // This node's state summary object (members/<nodeId>/<epoch>.summary): writes, failures and whether the current epoch has one.
  uint64_t summariesWritten = 0, summaryWriteFailures = 0;
  bool summaryObject = false;
  // The node's create-if-absent measurement at startup: "pending", "true", "false" or "failed: ...", and its record.
  std::string conditionalPutAtomic = "pending";
  std::string conditionalPutProbe = "null";
  // Control-plane address registrations read alongside members/ (objectStore).
  ControlPlaneDirectory controlPlanes;

  std::string json() const;
  // objectStore: the state endpoint's "storage" section (the store, its create-if-absent measurement and the clock).
  std::string storageJson() const;
};

class Membership {
public:
  Membership() = default;
  Membership(const Membership&) = delete;
  Membership& operator=(const Membership&) = delete;
  virtual ~Membership() noexcept(false) { incarnation->clear(); }
  std::shared_ptr<const ExecutionIncarnationPublication> executionIncarnation() const { return incarnation; }
  const MemberDirectoryPublication& memberDirectoryPublication() const { return directory; }
  // The control loop installs this once, before starting membership.
  // Use the membership's client for the conditional create and read-back.
  // activate() includes the directory, retirement and admission checks.
  // current() checks ownership synchronously after the final suspension.
  struct EpochAdmission {
    std::function<kj::Promise<bool>(ObjectStore&, MemberRecord, kj::Timer&, uint32_t settleMs)> activate;
    std::function<bool(const MemberRecord&)> current;
    // A settled replay has no heartbeat and is never a service epoch.
    std::function<bool(uint64_t)> replayed = {};
  };
  virtual void installEpochAdmission(EpochAdmission) {
    KJ_FAIL_REQUIRE("epoch admission requires object store membership");
  }
  virtual const MembershipView& view() const = 0;
  virtual kj::Promise<void> start() = 0;
  virtual kj::Promise<void> run() = 0;
  // Removes this epoch's heartbeat and drain marker; retains live suspicions for the next epoch. Idempotent.
  // Heartbeats and registration end here, so the removed objects never come back from this process.
  virtual kj::Promise<void> stop() = 0;
  // Marks this Server's membership draining, under its current epoch and only
  // if the epoch is still held by it. Heartbeats continue. Throws when the store did
  // not take it; the caller may retry.
  virtual kj::Promise<void> announceDraining() = 0;
  // objectStore: called once when another process turns out to hold this node's id; the Server drains and exits with 3.
  virtual void onIdentityTaken(std::function<void(std::string)> callback) {}
  // objectStore: this node's suspects object of its current epoch, members/<nodeId>/<epoch>.suspects -- written, or with
  // empty bytes removed -- under the heartbeat's rules: never after stop(), never by a process whose id another process
  // holds, never for an expired epoch (it throws then, as when the store did not take it). The other backends keep
  // nothing.
  virtual kj::Promise<void> writeSuspects(std::string bytes) { return kj::READY_NOW; }
  // objectStore: this node's bounded state summary (members/<nodeId>/<epoch>.summary) on ObjectStoreLane::SHARED,
  // under the same epoch/stop/identity guards as writeSuspects().
  virtual kj::Promise<void> writeSummary(std::string bytes) { return kj::READY_NOW; }
  // objectStore: current view synchronously on installation after start, then
  // every table change and admission withdrawal. Runs before the lease,
  // identity or epoch callback that consumes the new view.
  virtual void onMembers(std::function<void()> callback) {}
  // A shard listing can see a new registration before the periodic
  // address refresh. Wait for the normal member reader to publish it.
  virtual kj::Promise<void> refreshMembers() {
    KJ_FAIL_REQUIRE("member refresh requires object store membership");
  }
  // objectStore: called when this process adopts a new membership epoch.
  virtual void onEpochChange(std::function<void()> callback) {}
  // objectStore: every live member's suspects object whose ETag changed since this membership last read it, once per
  // listing cycle, and at the start this node's own of its earlier epochs before they are removed. (nullptr: none.)
  using SuspectsCallback = std::function<bool(const std::string& nodeId, const std::string& epoch, const std::string& bytes)>;
  virtual void onSuspects(SuspectsCallback callback) {}
  // The live suspicions owned by this node, used for an atomic handoff between epochs and graceful shutdown.
  virtual void ownSuspects(std::function<std::string()> callback) {}
  // objectStore: the durable processes this node runs, announced in its heartbeats (set before start()).
  virtual void setDurableProcesses(uint32_t count) {}
  virtual void setPeerCapabilities(PeerCapabilities capabilities) {}
  // The lease the durable log judges its confirmations by. The file membership has none: its epoch is always held.
  virtual std::shared_ptr<NodeLease> lease() { return nullptr; }
  // objectStore: where each complete, dated and applied listing of the members notes its start, and each read of this
  // node's own retirement record that succeeded. Call it before start().
  virtual void noteRounds(std::shared_ptr<ControlRounds>) {}
  // The durable log found the lease of `epoch` ended, which closed it. Marks the epoch expired and calls onLease, as
  // the membership's own check does, and does nothing when the epoch is no longer the current one or is marked already.
  virtual void leaseEnded(uint64_t epoch) {}
  // objectStore: called synchronously, from the membership's own tasks, when the current epoch stops being held
  // (`lost`: it expired, or another process took the id) and whenever one of its heartbeats settles (a WAIT is decided).
  virtual void onLease(std::function<void(uint64_t epoch, bool lost)> callback) {}
  // objectStore: while the event loop called `name` has not turned for longer than a heartbeat interval, no heartbeat
  // goes out and no epoch is registered. This node cannot confirm what it owns then, and another one may take it over.
  virtual void dependsOnLoop(std::string name, std::function<double()> silentMs) {}
protected:
  void publishExecutionIncarnation(std::string epoch) { incarnation->publish(std::move(epoch)); }
  void publishMemberDirectory(const MembershipView& view) { directory.publishView(view); }
private:
  const std::shared_ptr<ExecutionIncarnationPublication> incarnation =
      std::make_shared<ExecutionIncarnationPublication>();
  MemberDirectoryPublication directory;
};

kj::Own<Membership> newMembership(
    const MembershipConfig& config, const std::string& serverId,
    const std::string& peerListenAddress,
    const std::map<std::string, std::string>& staticPeers,
    kj::Network& network, kj::Timer& timer, const kj::HttpHeaderTable& headerTable,
    const ObjectStoreConfig& store = {});

}  // namespace coworkerd
