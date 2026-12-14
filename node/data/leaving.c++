#include "leaving.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <deque>
#include <limits>
#include <set>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace coworkerd::data {
namespace {

constexpr size_t CURSOR_EXACT_WINDOW = 1024;

// O(1)-memory pagination cycle detector: exact sliding window for short cycles
// plus Brent's algorithm for arbitrary cycle lengths, with no hard page cap.
class CursorCycleGuard {
public:
  explicit CursorCycleGuard(const char* context) : context(context) {}

  void observe(const std::string& cursor) {
    if (cursor.empty()) return;
    if (recentSet.contains(cursor)) {
      throw std::runtime_error(std::string(context) + ": repeated pagination cursor");
    }
    if (hasTortoise && cursor == tortoise) {
      throw std::runtime_error(std::string(context) + ": repeated pagination cursor");
    }
    if (!hasTortoise) {
      tortoise = cursor;
      hasTortoise = true;
      power = 1;
      steps = 0;
    } else {
      ++steps;
      if (steps == power) {
        tortoise = cursor;
        power *= 2;
        steps = 0;
      }
    }
    if (recentQueue.size() >= CURSOR_EXACT_WINDOW) {
      recentSet.erase(recentQueue.front());
      recentQueue.pop_front();
    }
    recentQueue.push_back(cursor);
    recentSet.insert(cursor);
  }

private:
  const char* context;
  std::deque<std::string> recentQueue;
  std::unordered_set<std::string> recentSet;
  bool hasTortoise = false;
  std::string tortoise;
  uint64_t power = 1;
  uint64_t steps = 0;
};

void validateMember(const Member& member) {
  if (member.nodeId.empty() || member.nodeEpoch == 0) {
    throw std::invalid_argument("invalid cluster member identity");
  }
}

void validateOwnedTerm(const TermRecord& term, const std::string& expectedOwnerId) {
  if (term.number == 0 || term.owner.nodeId.empty()) {
    throw std::invalid_argument("invalid term record");
  }
  if (!expectedOwnerId.empty() && term.owner.nodeId != expectedOwnerId) {
    throw std::invalid_argument("term record does not belong to leaving member");
  }
}

Member requireSelfMatchingPlan(const LeavingIO& io, const Member& planMember) {
  validateMember(planMember);
  const auto self = io.selfMember();
  if (!self) {
    throw std::invalid_argument("departure requires verified node identity");
  }
  validateMember(*self);
  if (self->nodeId != planMember.nodeId) {
    throw std::invalid_argument("cannot execute departure plan belonging to a different node");
  }
  return *self;
}

void requireLeaseValid(const LeavingIO& io, const char* action) {
  if (!io.leaseValid()) {
    throw std::runtime_error(std::string("membership lease expired before ") + action);
  }
}

uint32_t defaultPartnerCount(size_t memberCount) {
  if (memberCount <= 1) return 0;
  if (memberCount == 2) return 1;
  if (memberCount == 3) return 2;
  return 3;
}

bool validPartnerList(const std::string& ownerId, const std::vector<std::string>& partners) {
  std::set<std::string> seen;
  for (const auto& partnerId : partners) {
    if (partnerId.empty() || partnerId == ownerId) return false;
    if (!seen.insert(partnerId).second) return false;
  }
  return true;
}

bool validNewTermConfirmations(size_t partnerCount, uint32_t confirmations) {
  if (partnerCount == 0) return confirmations == 0;
  const uint32_t minConfirmations = static_cast<uint32_t>((partnerCount + 1) / 2);
  return confirmations >= minConfirmations && confirmations <= partnerCount;
}

bool sameTermIdentity(const TermRecord& a, const TermRecord& b) {
  return a.shard == b.shard &&
      a.number == b.number &&
      a.owner.nodeId == b.owner.nodeId &&
      a.owner.nodeEpoch == b.owner.nodeEpoch &&
      a.instance == b.instance &&
      a.nonce == b.nonce;
}

bool exactSameProposal(const TermRecord& a, const TermRecord& b) {
  return sameTermIdentity(a, b) &&
      a.partners == b.partners &&
      a.confirmations == b.confirmations &&
      a.previousTerm == b.previousTerm;
}

kj::Promise<void> notifyOwners(LeavingIO& io, const StopPlan& plan, uint64_t restartDeadlineMs) {
  capnp::MallocMessageBuilder message;
  auto notice = message.initRoot<rpc::Stopping>();
  if (plan.reason == StopReason::RESTART) {
    notice.setRestarting(restartDeadlineMs);
  } else {
    notice.setLeaving();
  }
  const auto reader = notice.asReader();

  for (const auto& owner : plan.ownersToNotify) {
    if (owner.nodeId == plan.member.nodeId) continue;
    try {
      co_await io.notify(owner, reader);
    } catch (...) {
      // One unreachable owner must not prevent notifying the remaining owners.
    }
  }
}

// Drains and releases one post-exclusion owned term belonging to `self`.
// Checks lease validity and retirement before every bucket upload and release (§6.5).
// Never replays stale pre-partner-switch terms from StopPlan::owned (§6.1).
kj::Promise<void> drainAndReleaseOneTerm(LeavingIO& io, const Member& self, TermRecord term) {
  TermRecord current = std::move(term);
  while (true) {
    validateOwnedTerm(current, self.nodeId);
    if (co_await io.isRetired(self.nodeId)) {
      throw std::invalid_argument("retired node must never upload or release owned terms");
    }
    requireLeaseValid(io, "uploadAll during departure");
    io.stopConfirming(current);
    co_await io.uploadAll(current);

    if (co_await io.isRetired(self.nodeId)) {
      throw std::invalid_argument("retired node must never release owned terms");
    }
    requireLeaseValid(io, "releaseIfHighest during departure");
    const bool released = co_await io.releaseIfHighest(
        Release{current.shard, current.number, current.owner});
    if (released) co_return;

    // Not highest in the bucket: inspect what superseded `current`.
    const auto bucketLatest = co_await io.latest(current.shard);
    requireLeaseValid(io, "post-latest release decision during departure");
    if (!bucketLatest) co_return;  // Namespace/shard deleted.
    if (bucketLatest->owner.nodeId == self.nodeId && bucketLatest->number > current.number) {
      // Our own node opened a strictly higher term for this shard; follow and drain it.
      current = *bucketLatest;
      continue;
    }
    if (bucketLatest->number > current.number && current.partners.empty()) {
      // Another node superseded our sole-holder term; recheck retirement AND lease
      // immediately before writing releasePrevious (§§6.3, 6.5).
      if (co_await io.isRetired(self.nodeId)) {
        throw std::invalid_argument("retired node must never release a sole-holder term");
      }
      requireLeaseValid(io, "releasePrevious during departure");
      co_await io.releasePrevious(Release{current.shard, current.number, current.owner});
    }
    co_return;
  }
}

// Drains ONLY post-exclusion owned terms from `ownedTermsPage()` in bounded
// pages with O(1)-memory cursor cycle detection (never replaying stale plan.owned
// that may have been superseded by an uninterrupted partner switch per §6.1).
kj::Promise<void> drainOwnedForDeparture(LeavingIO& io, const Member& self) {
  std::string cursor;
  CursorCycleGuard guard("owned terms pagination");
  while (true) {
    auto page = co_await io.ownedTermsPage(cursor, OWNED_DRAIN_BATCH_SIZE);
    guard.observe(page.nextCursor);
    for (const auto& term : page.terms) {
      co_await drainAndReleaseOneTerm(io, self, term);
    }
    if (page.nextCursor.empty()) break;
    cursor = std::move(page.nextCursor);
  }
}

kj::Promise<void> runPermanentDeparture(LeavingIO& io, StopPlan plan) {
  const Member self = requireSelfMatchingPlan(io, plan.member);

  // Step 1: Durably close partner append admission for all shards so it stays
  // closed across restarts and lost retirement replies (§6.4, bucket-format §12).
  co_await io.closePartnerAdmissionDurably();
  if (!io.partnerAdmissionClosed()) {
    throw std::runtime_error("partner append admission must remain closed during departure");
  }

  // If a prior permanent-departure attempt already persisted the retirement
  // record and only lost its reply, do not write any post-retirement uploads or
  // releases — durable admission closure is already confirmed above (§6.4).
  if (co_await io.isRetired(self.nodeId)) {
    co_return;
  }

  // Step 2: Notify owners we are a partner of so affected owners switch promptly.
  co_await notifyOwners(io, plan, 0);

  // Step 3: Settle every partner append admitted prior to closure before uploading.
  co_await io.settleAdmittedAppends();

  // Step 4: Exclude new shard ownership and settle any in-flight acquisitions or
  // partner changes BEFORE enumerating the post-exclusion owned set (§§6.1, 6.4).
  co_await io.excludeNewOwnershipAndSettleChanges();

  // Step 5: Upload all records held as a partner for other owners.
  if (co_await io.isRetired(self.nodeId)) {
    co_return;
  }
  requireLeaseValid(io, "uploadPartnerRecords during permanent departure");
  co_await io.uploadPartnerRecords();

  // Step 6: Stop confirming, upload everything held for post-exclusion owned
  // shards, and release the highest term of each owned shard.
  co_await drainOwnedForDeparture(io, self);

  // Step 7: Only after closure, settlement, ownership exclusion, all uploads,
  // and all releases succeed, create the permanent retirement record.
  requireLeaseValid(io, "retire during permanent departure");
  co_await io.retire(plan.member);
}

}  // namespace

std::optional<Member> LeavingIO::selfMember() const { return std::nullopt; }

kj::Promise<bool> LeavingIO::isRetired(std::string) { co_return true; }

bool LeavingIO::leaseValid() const { return false; }

uint64_t LeavingIO::currentUnixMs() const { return 0; }

kj::Promise<void> LeavingIO::closePartnerAdmissionDurably() {
  throw std::logic_error("permanent departure requires durable partner admission closure");
}

bool LeavingIO::partnerAdmissionClosed() const { return false; }

kj::Promise<void> LeavingIO::settleAdmittedAppends() {
  throw std::logic_error("permanent departure requires settling admitted partner appends");
}

kj::Promise<void> LeavingIO::excludeNewOwnershipAndSettleChanges() {
  throw std::logic_error("departure requires excluding new shard ownership and settling in-flight changes");
}

kj::Promise<OwnedTermPage> LeavingIO::ownedTermsPage(std::string, size_t) {
  throw std::logic_error("departure requires enumerating post-exclusion owned terms");
}

bool restartProtected(uint64_t nowUnixMs, uint64_t backByUnixMs) {
  return backByUnixMs != 0 && nowUnixMs < backByUnixMs;
}

kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO& io, TermRecord previous) {
  if (previous.number == 0 || previous.owner.nodeId.empty() || !previous.partners.empty()) {
    throw std::invalid_argument("recoverSoleHolder requires a valid term with no partners");
  }

  // Enforce returning identity, retirement, and valid lease on EVERY entry point
  // (§§6.3 step 4, 6.5): nobody else can answer or release on behalf of a sole
  // holder, a retired node must never upload or release, and an expired lease
  // must never write to the bucket.
  const auto self = io.selfMember();
  if (!self) {
    throw std::invalid_argument("recoverSoleHolder requires returning member identity");
  }
  validateMember(*self);
  if (self->nodeId != previous.owner.nodeId) {
    throw std::invalid_argument("cannot recover or release on behalf of a different holder");
  }
  if (co_await io.isRetired(self->nodeId)) {
    throw std::invalid_argument("retired node must never recover or release a sole-holder term");
  }
  requireLeaseValid(io, "sole-holder uploadAll");

  // Upload everything held under the original term in order before deciding
  // whether to reopen or release.
  io.stopConfirming(previous);
  co_await io.uploadAll(previous);

  // Consult the bucket even if no peer can be reached.
  const auto current = co_await io.latest(previous.shard);
  requireLeaseValid(io, "sole-holder post-latest check");
  if (!current || current->number < previous.number) {
    throw std::runtime_error("sole-holder term not present in bucket");
  }
  if (co_await io.isRetired(self->nodeId)) {
    throw std::invalid_argument("retired node must never recover or release a sole-holder term");
  }
  requireLeaseValid(io, "sole-holder releasePrevious");

  if (current->number == previous.number) {
    if (current->owner.nodeId != self->nodeId) {
      throw std::invalid_argument("cannot recover or release on behalf of a different holder");
    }
    // No later term exists: reopen directly without writing a release marker
    // that would invite another successor.
    co_return ReturnAction::REOPEN;
  }

  // A later term exists: write previous's release marker ONLY after uploadAll,
  // retirement check, and fresh lease check succeeded.
  co_await io.releasePrevious(Release{previous.shard, previous.number, previous.owner});
  co_return ReturnAction::RELEASED;
}

kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO& io, TermRecord previous,
    Member returningMember, bool retired) {
  validateMember(returningMember);
  if (retired) {
    throw std::invalid_argument("retired node must never recover or release a sole-holder term");
  }
  if (returningMember.nodeId != previous.owner.nodeId) {
    throw std::invalid_argument("cannot recover or release on behalf of a different holder");
  }
  if (const auto self = io.selfMember(); self && self->nodeId != returningMember.nodeId) {
    throw std::invalid_argument("returning member does not match node identity");
  }
  co_return co_await recoverSoleHolder(io, std::move(previous));
}

kj::Promise<void> leave(LeavingIO& io, StopPlan plan) {
  const Member self = requireSelfMatchingPlan(io, plan.member);
  for (const auto& term : plan.owned) {
    validateOwnedTerm(term, self.nodeId);
  }

  if (plan.reason == StopReason::RESTART) {
    if (co_await io.isRetired(self.nodeId)) {
      throw std::invalid_argument("retired node cannot mark a planned restart");
    }
    uint64_t deadline = 0;
    if (plan.backByUnixMs) {
      if (*plan.backByUnixMs == 0) {
        throw std::invalid_argument("planned restart requires a positive backByUnixMs deadline");
      }
      deadline = *plan.backByUnixMs;
    } else {
      const uint64_t now = io.currentUnixMs();
      if (now == 0) {
        throw std::invalid_argument("planned restart without backByUnixMs requires currentUnixMs");
      }
      deadline = now > std::numeric_limits<uint64_t>::max() - DEFAULT_RESTART_WINDOW_MS
          ? std::numeric_limits<uint64_t>::max()
          : now + DEFAULT_RESTART_WINDOW_MS;
    }
    requireLeaseValid(io, "markRestart");
    // Publish restart protection mark first, notify owners as a partner, and
    // stop local confirmations without releasing any shard or retiring.
    co_await io.markRestart(plan.member, deadline);
    co_await notifyOwners(io, plan, deadline);
    for (const auto& term : plan.owned) {
      io.stopConfirming(term);
    }
    std::string cursor;
    CursorCycleGuard guard("restart owned terms pagination");
    while (true) {
      auto page = co_await io.ownedTermsPage(cursor, OWNED_DRAIN_BATCH_SIZE);
      guard.observe(page.nextCursor);
      for (const auto& term : page.terms) {
        io.stopConfirming(term);
      }
      if (page.nextCursor.empty()) break;
      cursor = std::move(page.nextCursor);
    }
    co_return;
  }

  if (plan.reason == StopReason::PERMANENT) {
    co_await runPermanentDeparture(io, std::move(plan));
    co_return;
  }

  // Temporary maintenance: reject retired node, notify owners, exclude new
  // ownership & settle outstanding acquisitions/partner changes, then drain and
  // release post-exclusion owned shards without retiring.
  if (co_await io.isRetired(self.nodeId)) {
    throw std::invalid_argument("retired node cannot execute maintenance departure");
  }
  co_await notifyOwners(io, plan, 0);
  co_await io.excludeNewOwnershipAndSettleChanges();
  co_await drainOwnedForDeparture(io, self);
}

kj::Promise<void> leavePermanently(PermanentDepartureIO& io, StopPlan plan) {
  const Member self = requireSelfMatchingPlan(io, plan.member);
  if (plan.reason != StopReason::PERMANENT) {
    throw std::invalid_argument("leavePermanently requires StopReason::PERMANENT");
  }
  for (const auto& term : plan.owned) {
    validateOwnedTerm(term, self.nodeId);
  }
  co_await runPermanentDeparture(io, std::move(plan));
}

PartnerTracker::PartnerTracker(uint64_t startMonotonicMs) : trackingStartMs(startMonotonicMs) {}

void PartnerTracker::onReachability(const std::string& nodeId, bool reachable,
    uint64_t nowMonotonicMs, uint64_t memberEpoch) {
  unobservedSinceMs.erase(nodeId);
  auto [it, inserted] = peers.try_emplace(nodeId);
  if (inserted) {
    it->second.reachable = reachable;
    it->second.announcedStop = false;
    it->second.memberEpoch = memberEpoch;
    it->second.stopEpoch = 0;
    it->second.unchangedSinceMs = nowMonotonicMs;
    return;
  }
  auto& st = it->second;
  if (memberEpoch > 0 && st.memberEpoch > 0 && memberEpoch < st.memberEpoch) {
    return;  // Ignore stale observation from an earlier epoch.
  }
  if (memberEpoch > 0 && memberEpoch != st.memberEpoch) {
    // New membership epoch observed (e.g. peer restarted and replaced its
    // connection between observations): clear any prior epoch's stopping notice
    // and start a fresh stability observation window even if reachable stayed true.
    st.memberEpoch = memberEpoch;
    st.reachable = reachable;
    st.announcedStop = false;
    st.stopEpoch = 0;
    st.unchangedSinceMs = nowMonotonicMs;
    return;
  }
  if (st.reachable != reachable) {
    st.reachable = reachable;
    st.unchangedSinceMs = nowMonotonicMs;
    if (reachable) {
      st.announcedStop = false;
      st.stopEpoch = 0;
    }
  }
}

void PartnerTracker::onStoppingNotice(const std::string& nodeId, rpc::Stopping::Reader,
    uint64_t nowMonotonicMs, uint64_t memberEpoch) {
  unobservedSinceMs.erase(nodeId);
  auto [it, inserted] = peers.try_emplace(nodeId);
  if (inserted) {
    it->second.reachable = true;
    it->second.announcedStop = true;
    it->second.memberEpoch = memberEpoch;
    it->second.stopEpoch = memberEpoch;
    it->second.unchangedSinceMs = nowMonotonicMs;
    return;
  }
  auto& st = it->second;
  if (memberEpoch > 0 && st.memberEpoch > 0 && memberEpoch < st.memberEpoch) {
    return;  // Stale stopping notice from a superseded epoch.
  }
  st.announcedStop = true;
  if (memberEpoch > 0) {
    st.memberEpoch = memberEpoch;
    st.stopEpoch = memberEpoch;
  } else {
    st.stopEpoch = st.memberEpoch;
  }
}

void PartnerTracker::noteCommitPending(uint64_t) {
  // Connection state is deliberately independent of individual commits (§6.3).
}

void PartnerTracker::pruneDepartedPeers(std::span<const Member> bucketMembers,
    std::span<const std::string> pinnedPartners) {
  std::set<std::string> keep;
  for (const auto& m : bucketMembers) keep.insert(m.nodeId);
  for (const auto& p : pinnedPartners) keep.insert(p);
  for (auto it = peers.begin(); it != peers.end(); ) {
    if (!keep.contains(it->first)) it = peers.erase(it);
    else ++it;
  }
  for (auto it = unobservedSinceMs.begin(); it != unobservedSinceMs.end(); ) {
    if (!keep.contains(it->first)) it = unobservedSinceMs.erase(it);
    else ++it;
  }
}

size_t PartnerTracker::trackedPeerCount() const {
  return peers.size() + unobservedSinceMs.size();
}

std::vector<Connection> PartnerTracker::snapshot(uint64_t nowMonotonicMs) const {
  std::vector<Connection> result;
  result.reserve(peers.size());
  for (const auto& [nodeId, st] : peers) {
    const uint64_t elapsed = nowMonotonicMs >= st.unchangedSinceMs
        ? nowMonotonicMs - st.unchangedSinceMs
        : 0;
    result.push_back(Connection{nodeId, st.reachable, st.announcedStop, elapsed});
  }
  return result;
}

PartnerChange PartnerTracker::evaluate(const TermRecord& currentTerm,
    std::span<const Member> bucketMembersInShardOrder, bool writesPending,
    uint64_t nowMonotonicMs, uint64_t membershipLossMs,
    std::optional<uint32_t> configuredPartners, bool draining) const {
  if (draining) return PartnerChange::REPLACE;

  std::unordered_map<std::string, uint64_t> memberEpochById;
  memberEpochById.reserve(bucketMembersInShardOrder.size());
  for (const auto& m : bucketMembersInShardOrder) {
    memberEpochById.emplace(m.nodeId, m.nodeEpoch);
  }

  std::set<std::string> currentPartners(currentTerm.partners.begin(), currentTerm.partners.end());

  uint32_t available = 0;
  uint32_t longSilentCount = 0;
  uint32_t announcedStopCount = 0;

  for (const auto& partnerId : currentTerm.partners) {
    const auto it = peers.find(partnerId);
    bool reachable = false;
    bool announcedStop = false;
    uint64_t elapsed = 0;

    if (it == peers.end()) {
      // A partner with no established connection is NOT reachable (§6.3).
      // Anchor silence at first observation (never at 0 when constructed or
      // evaluated long after boot) so a full silence interval is observed.
      const uint64_t anchor = std::max(trackingStartMs, nowMonotonicMs);
      auto [uit, _] = unobservedSinceMs.try_emplace(partnerId, anchor);
      reachable = false;
      announcedStop = false;
      elapsed = nowMonotonicMs >= uit->second ? nowMonotonicMs - uit->second : 0;
    } else {
      const auto& st = it->second;
      const auto mit = memberEpochById.find(partnerId);
      const bool epochAdvancedUnconnected = mit != memberEpochById.end() &&
          mit->second > 0 && st.memberEpoch > 0 && mit->second > st.memberEpoch;
      if (st.announcedStop && !epochAdvancedUnconnected) {
        announcedStop = true;
        reachable = false;
      } else if (epochAdvancedUnconnected && st.announcedStop) {
        // Prior epoch announced a stop and the new epoch's connection has not
        // yet arrived — never treat the old epoch's connection as available.
        announcedStop = true;
        reachable = false;
      } else {
        announcedStop = false;
        reachable = st.reachable;
        elapsed = nowMonotonicMs >= st.unchangedSinceMs ? nowMonotonicMs - st.unchangedSinceMs : 0;
      }
    }

    if (announcedStop) {
      ++announcedStopCount;
    } else if (!reachable) {
      // Unannounced silence requires strictly longer than membershipLossMs (§6.3).
      if (elapsed > membershipLossMs) ++longSilentCount;
    } else {
      ++available;
    }
  }

  // Rule 3 (announced stop, ruling 35): if remaining partners cannot satisfy
  // confirmations, replace immediately without waiting for silence or writes.
  if (announcedStopCount > 0 && available < currentTerm.confirmations) {
    // Only trigger immediately on announced stops if the announced stops alone
    // break confirmations, OR if combined with another partner's long silence
    // while writes are pending (ruling 35).
    const size_t afterStops = currentTerm.partners.size() - announcedStopCount;
    if (afterStops < currentTerm.confirmations) {
      return PartnerChange::REPLACE;
    }
  }

  // Rule 3 (unannounced silence, including after a dispensable announced stop):
  // require pending writes, insufficient available partners, AND long silence
  // strictly longer than membershipLossMs pushing remaining partners below confirmations.
  if (writesPending && available < currentTerm.confirmations &&
      longSilentCount > 0 &&
      (currentTerm.partners.size() - longSilentCount - announcedStopCount) < currentTerm.confirmations) {
    return PartnerChange::REPLACE;
  }

  // Rule 3 (readmission without rebalancing, §§6.3, 13): healthy partners
  // already in the term are NEVER displaced when new nodes join. Readmit only
  // into vacant partner slots (`currentTerm.partners.size() < targetPartners`),
  // once an eligible candidate's CURRENT membership epoch has been observed
  // stably reachable for strictly longer than `membershipLossMs`.
  const uint32_t desired = configuredPartners.value_or(
      defaultPartnerCount(bucketMembersInShardOrder.size()));
  const uint32_t maxPossible = bucketMembersInShardOrder.size() > 1
      ? static_cast<uint32_t>(bucketMembersInShardOrder.size() - 1)
      : 0;
  const uint32_t targetPartners = std::min(desired, maxPossible);

  if (currentTerm.partners.size() >= targetPartners) {
    return PartnerChange::KEEP;
  }

  for (const auto& m : bucketMembersInShardOrder) {
    if (m.nodeId == currentTerm.owner.nodeId) continue;
    if (currentPartners.contains(m.nodeId)) continue;
    const auto it = peers.find(m.nodeId);
    if (it == peers.end()) continue;  // Never observed reachable.
    const auto& st = it->second;
    // Never reuse an earlier epoch's reachability or elapsed stability time
    // when membership has already advanced to a newer epoch (§6.3).
    if (m.nodeEpoch > 0 && st.memberEpoch != m.nodeEpoch) continue;
    if (!st.reachable || st.announcedStop) continue;
    const uint64_t elapsed = nowMonotonicMs >= st.unchangedSinceMs
        ? nowMonotonicMs - st.unchangedSinceMs
        : 0;
    if (elapsed > membershipLossMs) {
      return PartnerChange::READMIT;
    }
  }

  return PartnerChange::KEEP;
}

kj::Promise<PartnerSwitchResult> switchPartnersWithoutRelease(TermStore& store, OwnerDrain& drain,
    TermRecord oldTerm, TermRecord nextTerm, PartnerSwitchGuards guards) {
  PartnerSwitchResult out{};
  auto stillAuthorized = [&]() -> bool {
    if (!guards.leaseValid || !guards.leaseValid()) return false;
    if (!guards.locallyReleased || guards.locallyReleased()) return false;
    return true;
  };

  // Validate term numbers (rejecting UINT64_MAX+1 wraparound BEFORE draining!),
  // partner list hygiene (no duplicates, owner excluded), confirmation bounds,
  // and ALL required guards (including non-empty locallyReleased!).
  if (oldTerm.number == 0 ||
      oldTerm.number == std::numeric_limits<uint64_t>::max() ||
      nextTerm.shard != oldTerm.shard ||
      nextTerm.number != oldTerm.number + 1 ||
      nextTerm.owner.nodeId.empty() ||
      nextTerm.owner.nodeEpoch == 0 ||
      nextTerm.owner.nodeId != oldTerm.owner.nodeId ||
      nextTerm.owner.nodeEpoch != oldTerm.owner.nodeEpoch ||
      nextTerm.instance != oldTerm.instance ||
      nextTerm.nonce.empty() ||
      !validPartnerList(nextTerm.owner.nodeId, nextTerm.partners) ||
      !validNewTermConfirmations(nextTerm.partners.size(), nextTerm.confirmations) ||
      !guards.isTermOpen || !guards.revalidateProposal ||
      !stillAuthorized()) {
    co_return out;
  }

  // Confirm `oldTerm` is OPEN, unreleased, and either still latest or already
  // followed strictly by our OWN exact `nextTerm` proposal (retry after lost reply).
  const auto cur = co_await store.latest(oldTerm.shard);
  if (!stillAuthorized() || !cur) co_return out;

  bool retryingOwnNext = false;
  if (sameTermIdentity(*cur, oldTerm)) {
    retryingOwnNext = false;
  } else if (exactSameProposal(*cur, nextTerm)) {
    retryingOwnNext = true;
  } else {
    co_return out;
  }

  if (!co_await guards.isTermOpen(oldTerm.shard, oldTerm.number)) co_return out;
  if (!stillAuthorized()) co_return out;
  if (co_await store.released(oldTerm.shard, oldTerm.number)) co_return out;
  if (!stillAuthorized()) co_return out;
  if (retryingOwnNext && co_await store.released(nextTerm.shard, nextTerm.number)) co_return out;
  if (!stillAuthorized()) co_return out;

  // 1. Stop confirming writes under the old term.
  drain.stopConfirming(oldTerm);

  // 2. Upload everything held of the old term before creating the next term.
  co_await drain.uploadAll(oldTerm);
  if (!stillAuthorized()) co_return out;

  // 3. Confirm namespace active and bucket marker before creating old+1.
  if (!co_await store.active(oldTerm.shard)) co_return out;
  if (!stillAuthorized()) co_return out;
  co_await store.checkMarker();
  if (!stillAuthorized()) co_return out;

  // 4. For a fresh dispatch, check oldTerm release first, then make proposal
  //    revalidation the VERY LAST asynchronous check right before createTerm(nextTerm)
  //    (followed only by synchronous lease/local-release check per §§4.1, 6.3).
  if (!retryingOwnNext) {
    if (co_await store.released(oldTerm.shard, oldTerm.number)) co_return out;
    if (!stillAuthorized()) co_return out;
    if (!co_await guards.revalidateProposal(nextTerm)) co_return out;
    if (!stillAuthorized()) co_return out;

    const bool created = co_await store.createTerm(nextTerm);
    if (!stillAuthorized()) co_return out;
    if (!created) {
      // Occupied next term: recognize exact retry of our own proposal vs another
      // creator's nonce or a higher superseding term (§6.1).
      const auto winner = co_await store.latest(nextTerm.shard);
      if (!stillAuthorized() || !winner || !exactSameProposal(*winner, nextTerm)) {
        co_return out;
      }
    }
  }

  // 5. Reconfirm namespace active and lease after create and before OPEN.
  if (!co_await store.active(oldTerm.shard)) co_return out;
  if (!stillAuthorized()) co_return out;

  // 6. Create OPEN immediately; losing to VOID means a successor replaced us.
  const Start winner = co_await store.createStart(nextTerm.shard, nextTerm.number, Start::OPEN);
  if (winner != Start::OPEN) co_return out;

  // 7. Recheck lease, local release, namespace activity, latest term, and absence
  //    of release after OPEN resolves before granting ownership.
  if (!stillAuthorized()) co_return out;
  if (!co_await store.active(oldTerm.shard)) co_return out;
  if (!stillAuthorized()) co_return out;
  const auto finalLatest = co_await store.latest(oldTerm.shard);
  if (!stillAuthorized() || !finalLatest || !exactSameProposal(*finalLatest, nextTerm)) {
    co_return out;
  }
  if (co_await store.released(nextTerm.shard, nextTerm.number)) co_return out;
  if (!stillAuthorized()) co_return out;

  out.status = PartnerSwitchResult::OPEN;
  out.wroteRelease = false;
  out.requiresNewCut = false;
  co_return out;
}

}  // namespace coworkerd::data
