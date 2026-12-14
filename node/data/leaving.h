#pragma once

#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/async.h>

#include <cstdint>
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

// Fakes record ordering and advance the clock across expiry. Notify every
// owner before stopping as a partner. Only an owner short of confirmations
// changes partners immediately. A crash without notice follows silence rules.
class LeavingIO: public OwnerDrain {
public:
  virtual kj::Promise<void> notify(Member owner, rpc::Stopping::Reader notice) = 0;
  // Publish the deadline in membership. It protects shard ownership only.
  virtual kj::Promise<void> markRestart(Member, uint64_t backByUnixMs) = 0;
  virtual kj::Promise<bool> releaseIfHighest(Release) = 0;
  // On return, consult the bucket even if no peer can be reached.
  virtual kj::Promise<std::optional<TermRecord>> latest(Shard) = 0;
  virtual kj::Promise<void> releasePrevious(Release) = 0;
  virtual kj::Promise<void> uploadPartnerRecords() = 0;
  virtual kj::Promise<void> retire(Member) = 0;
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
// Permanent departure also drains all records held for other owners before
// retirement. Temporary maintenance leaves the membership id reusable.
kj::Promise<void> leave(LeavingIO&, StopPlan);
bool restartProtected(uint64_t nowUnixMs, uint64_t backByUnixMs);

// Default planned-restart protection window (5 minutes). Ordinary traffic
// reaches this bound when requests continue during an upgrade that stalls for
// five minutes.
inline constexpr uint64_t DEFAULT_RESTART_WINDOW_MS = 5ull * 60 * 1000;

// Identity- and retirement-checked overload of recoverSoleHolder. Refuses
// immediately without uploading or releasing if the returning member is not
// the sole holder of `previous` or has already been retired.
kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO&, TermRecord previous,
    Member returningMember, bool retired);

// Durable boundary for permanent node departure (§6.4, docs/bucket-format.md §12).
// Closes partner append admission durably across restarts, settles admitted
// appends, uploads all held partner and owned records, releases owned shards,
// and only then writes the permanent retirement record. Admission stays closed
// across restarts and lost retirement replies.
class PermanentDepartureIO: public LeavingIO {
public:
  virtual kj::Promise<void> closePartnerAdmissionDurably() = 0;
  virtual bool partnerAdmissionClosed() const = 0;
  virtual kj::Promise<void> settleAdmittedAppends() = 0;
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
class PartnerTracker {
public:
  void onReachability(const std::string& nodeId, bool reachable, uint64_t nowMonotonicMs);
  void onStoppingNotice(const std::string& nodeId, rpc::Stopping::Reader notice,
      uint64_t nowMonotonicMs);
  // Recording a new commit or write activity must NOT reset connection timers.
  void noteCommitPending(uint64_t nowMonotonicMs);

  std::vector<Connection> snapshot(uint64_t nowMonotonicMs) const;
  // Evaluates partner action. Pass `draining = true` when confirmations for
  // `currentTerm` were already stopped by an interrupted partner-change drain
  // so the owner finishes transitioning to `old + 1` even if the trigger clears.
  PartnerChange evaluate(const TermRecord& currentTerm,
      std::span<const Member> bucketMembersInShardOrder,
      bool writesPending, uint64_t nowMonotonicMs, uint64_t membershipLossMs,
      std::optional<uint32_t> configuredPartners = std::nullopt,
      bool draining = false) const;

private:
  struct PeerState {
    bool reachable = true;
    bool announcedStop = false;
    uint64_t unchangedSinceMs = 0;
  };
  std::map<std::string, PeerState> peers;
};

// Keep ownership continuously across a partner change (§6.1): stop old
// confirmations, upload everything held of `old`, create precisely `old+1`,
// and open it immediately without writing a release marker. Stepping back on
// replacement or VOID leaves the shard cleanly. Because the same process kept
// the shard uninterrupted, no second cut marker is required for databases that
// already have an answered cut in this process.
struct PartnerSwitchResult {
  enum Status { OPEN, SUPERSEDED };
  Status status = SUPERSEDED;
  bool wroteRelease = false;
  bool requiresNewCut = false;
};
kj::Promise<PartnerSwitchResult> switchPartnersWithoutRelease(TermStore&, OwnerDrain&,
    TermRecord oldTerm, TermRecord nextTerm);

}  // namespace coworkerd::data
