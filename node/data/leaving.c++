#include "leaving.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <limits>
#include <set>
#include <stdexcept>
#include <unordered_map>
#include <utility>

namespace coworkerd::data {
namespace {

constexpr size_t MAX_OWNED_DRAIN_PAGES = 100000;
constexpr size_t MAX_TERM_ADVANCE_HOPS = 16;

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

// Drains and releases one owned term. Never discards releaseIfHighest()'s
// boolean: if a higher term owned by this same node appeared (e.g. from an
// in-flight partner change), follows and drains that newer term too before
// returning; if another node superseded a sole-holder term, writes its
// previous-term release after uploadAll so the successor is not blocked.
kj::Promise<void> drainAndReleaseOneTerm(LeavingIO& io, const Member& member, TermRecord term) {
  TermRecord current = std::move(term);
  for (size_t hop = 0; hop < MAX_TERM_ADVANCE_HOPS; ++hop) {
    validateOwnedTerm(current, member.nodeId);
    io.stopConfirming(current);
    co_await io.uploadAll(current);
    const bool released = co_await io.releaseIfHighest(
        Release{current.shard, current.number, current.owner});
    if (released) co_return;

    // Not highest in the bucket: inspect what superseded `current`.
    const auto bucketLatest = co_await io.latest(current.shard);
    if (!bucketLatest) co_return;  // Namespace/shard deleted.
    if (bucketLatest->owner.nodeId == member.nodeId && bucketLatest->number > current.number) {
      // Our own node opened a newer term for this shard; drain and release it too!
      current = *bucketLatest;
      continue;
    }
    if (bucketLatest->number > current.number && current.partners.empty()) {
      // Another node superseded our sole-holder term; release our uploaded term
      // so the successor can advance without manual retirement.
      co_await io.releasePrevious(Release{current.shard, current.number, current.owner});
    }
    co_return;
  }
  throw std::runtime_error("owned term kept advancing during departure drain");
}

// Drains owned terms in bounded pages via `ownedTermsPage()` (keeping memory
// bounded across many namespaces) plus any entries supplied in `planOwned`.
kj::Promise<void> drainOwnedForDeparture(LeavingIO& io, const Member& member,
    const std::vector<TermRecord>& planOwned) {
  std::string cursor;
  std::set<std::string> seenCursors;
  bool pagedAny = false;
  while (true) {
    auto page = co_await io.ownedTermsPage(cursor, OWNED_DRAIN_BATCH_SIZE);
    if (!page.nextCursor.empty()) {
      if (!seenCursors.insert(page.nextCursor).second) {
        throw std::runtime_error("owned terms pagination repeated cursor");
      }
      if (seenCursors.size() > MAX_OWNED_DRAIN_PAGES) {
        throw std::runtime_error("owned terms pagination exceeded bound");
      }
    }
    if (!page.terms.empty()) pagedAny = true;
    for (const auto& term : page.terms) {
      co_await drainAndReleaseOneTerm(io, member, term);
    }
    if (page.nextCursor.empty()) break;
    cursor = std::move(page.nextCursor);
  }

  // Also drain any terms passed explicitly in StopPlan::owned (both for callers
  // that do not override ownedTermsPage and to ensure every prior owned term in
  // the plan uploads and follows any newer term opened for that shard).
  (void)pagedAny;
  for (const auto& term : planOwned) {
    co_await drainAndReleaseOneTerm(io, member, term);
  }
}

kj::Promise<void> runPermanentDeparture(LeavingIO& io, StopPlan plan) {
  // Step 1: Durably close partner append admission for all shards so it stays
  // closed across restarts and lost retirement replies (§6.4, bucket-format §12).
  co_await io.closePartnerAdmissionDurably();
  if (!io.partnerAdmissionClosed()) {
    throw std::runtime_error("partner append admission must remain closed during departure");
  }

  // Step 2: Notify owners we are a partner of so affected owners switch promptly.
  co_await notifyOwners(io, plan, 0);

  // Step 3: Settle every partner append admitted prior to closure before uploading.
  co_await io.settleAdmittedAppends();

  // Step 4: Exclude new shard ownership and settle any in-flight partner changes
  // BEFORE taking the final owned list so no newly opened term is missed (§§6.1, 6.4).
  co_await io.excludeNewOwnershipAndSettleChanges();

  // Step 5: Upload all records held as a partner for other owners.
  co_await io.uploadPartnerRecords();

  // Step 6: Stop confirming, upload everything held for owned shards, and release
  // the highest term of each owned shard (following any newer term we opened).
  co_await drainOwnedForDeparture(io, plan.member, plan.owned);

  // Step 7: Only after closure, settlement, ownership exclusion, all uploads,
  // and all releases succeed, create the permanent retirement record.
  co_await io.retire(plan.member);
}

}  // namespace

std::optional<Member> LeavingIO::selfMember() const { return std::nullopt; }

kj::Promise<bool> LeavingIO::isRetired(std::string) { co_return true; }

uint64_t LeavingIO::currentUnixMs() const { return 0; }

kj::Promise<void> LeavingIO::closePartnerAdmissionDurably() {
  throw std::logic_error("permanent departure requires durable partner admission closure");
}

bool LeavingIO::partnerAdmissionClosed() const { return false; }

kj::Promise<void> LeavingIO::settleAdmittedAppends() {
  throw std::logic_error("permanent departure requires settling admitted partner appends");
}

kj::Promise<void> LeavingIO::excludeNewOwnershipAndSettleChanges() { co_return; }

kj::Promise<OwnedTermPage> LeavingIO::ownedTermsPage(std::string, size_t) {
  co_return OwnedTermPage{};
}

bool restartProtected(uint64_t nowUnixMs, uint64_t backByUnixMs) {
  return backByUnixMs != 0 && nowUnixMs < backByUnixMs;
}

kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO& io, TermRecord previous) {
  if (previous.number == 0 || previous.owner.nodeId.empty() || !previous.partners.empty()) {
    throw std::invalid_argument("recoverSoleHolder requires a valid term with no partners");
  }

  // Enforce returning identity and retirement on EVERY entry point (§6.3 step 4):
  // nobody else can answer or release on behalf of a sole holder, and a retired
  // node must never upload or release.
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

  // Upload everything held under the original term (hints first, then logs)
  // before deciding whether to reopen or release.
  io.stopConfirming(previous);
  co_await io.uploadAll(previous);

  // Consult the bucket even if no peer can be reached.
  const auto current = co_await io.latest(previous.shard);
  if (!current || current->number < previous.number) {
    throw std::runtime_error("sole-holder term not present in bucket");
  }
  if (co_await io.isRetired(self->nodeId)) {
    throw std::invalid_argument("retired node must never recover or release a sole-holder term");
  }
  if (current->number == previous.number) {
    if (current->owner.nodeId != self->nodeId) {
      throw std::invalid_argument("cannot recover or release on behalf of a different holder");
    }
    // No later term exists: reopen directly without writing a release marker
    // that would invite another successor.
    co_return ReturnAction::REOPEN;
  }

  // A later term exists: write previous's release marker ONLY after uploadAll
  // succeeded so the successor can safely advance.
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
  validateMember(plan.member);
  for (const auto& term : plan.owned) {
    validateOwnedTerm(term, plan.member.nodeId);
  }

  if (plan.reason == StopReason::RESTART) {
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
    // Publish restart protection mark first, notify owners as a partner, and
    // stop local confirmations without releasing any shard or retiring.
    co_await io.markRestart(plan.member, deadline);
    co_await notifyOwners(io, plan, deadline);
    for (const auto& term : plan.owned) {
      io.stopConfirming(term);
    }
    std::string cursor;
    std::set<std::string> seenCursors;
    while (true) {
      auto page = co_await io.ownedTermsPage(cursor, OWNED_DRAIN_BATCH_SIZE);
      if (!page.nextCursor.empty() && !seenCursors.insert(page.nextCursor).second) {
        throw std::runtime_error("owned terms pagination repeated cursor");
      }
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

  // Temporary maintenance: notify owners, exclude new ownership & settle
  // outstanding partner changes, then drain and release owned shards without retiring.
  co_await notifyOwners(io, plan, 0);
  co_await io.excludeNewOwnershipAndSettleChanges();
  co_await drainOwnedForDeparture(io, plan.member, plan.owned);
}

kj::Promise<void> leavePermanently(PermanentDepartureIO& io, StopPlan plan) {
  validateMember(plan.member);
  if (plan.reason != StopReason::PERMANENT) {
    throw std::invalid_argument("leavePermanently requires StopReason::PERMANENT");
  }
  for (const auto& term : plan.owned) {
    validateOwnedTerm(term, plan.member.nodeId);
  }
  co_await runPermanentDeparture(io, std::move(plan));
}

PartnerTracker::PartnerTracker(uint64_t startMonotonicMs) : trackingStartMs(startMonotonicMs) {}

void PartnerTracker::onReachability(const std::string& nodeId, bool reachable,
    uint64_t nowMonotonicMs, uint64_t memberEpoch) {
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
}

size_t PartnerTracker::trackedPeerCount() const { return peers.size(); }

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
      // A partner with no established connection is NOT reachable (§6.3);
      // measure silence from trackingStartMs whether or not membership lists it.
      reachable = false;
      announcedStop = false;
      elapsed = nowMonotonicMs >= trackingStartMs ? nowMonotonicMs - trackingStartMs : 0;
    } else {
      const auto& st = it->second;
      reachable = st.reachable;
      const auto mit = memberEpochById.find(partnerId);
      const bool supersededStop = st.announcedStop &&
          mit != memberEpochById.end() &&
          st.stopEpoch > 0 && mit->second > st.stopEpoch;
      announcedStop = st.announcedStop && !supersededStop;
      elapsed = nowMonotonicMs >= st.unchangedSinceMs ? nowMonotonicMs - st.unchangedSinceMs : 0;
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

  // Rule 3 (announced stop): if remaining partners cannot satisfy confirmations,
  // replace immediately without waiting for silence or pending writes.
  if (announcedStopCount > 0 && available < currentTerm.confirmations) {
    return PartnerChange::REPLACE;
  }

  // Rule 3 (unannounced silence): require pending writes, insufficient
  // confirmations, AND connection silence strictly longer than membershipLossMs.
  if (writesPending && available < currentTerm.confirmations &&
      longSilentCount > 0 &&
      (currentTerm.partners.size() - longSilentCount - announcedStopCount) < currentTerm.confirmations) {
    return PartnerChange::REPLACE;
  }

  // Rule 3 (readmission without rebalancing, §§6.3, 13): healthy partners
  // already in the term are NEVER displaced when new nodes join. Readmit only
  // into vacant partner slots (`currentTerm.partners.size() < targetPartners`),
  // once an eligible candidate has stayed stably reachable for longer than
  // `membershipLossMs` (strictly greater than the loss interval).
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
    const bool supersededStop = st.announcedStop && st.stopEpoch > 0 && m.nodeEpoch > st.stopEpoch;
    const bool announcedStop = st.announcedStop && !supersededStop;
    const uint64_t elapsed = nowMonotonicMs >= st.unchangedSinceMs
        ? nowMonotonicMs - st.unchangedSinceMs
        : 0;
    if (st.reachable && !announcedStop && elapsed > membershipLossMs) {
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
    if (guards.locallyReleased && guards.locallyReleased()) return false;
    return true;
  };

  // Validate term numbers (rejecting UINT64_MAX+1 wraparound BEFORE draining!),
  // partner list hygiene (no duplicates, owner excluded), confirmation bounds,
  // and required guards.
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

  // 4. For a fresh dispatch, revalidate proposed membership and eligibility AFTER
  //    uploadAll and immediately before createTerm(nextTerm). Never write a release.
  if (!retryingOwnNext) {
    if (!co_await guards.revalidateProposal(nextTerm)) co_return out;
    if (!stillAuthorized()) co_return out;
    if (co_await store.released(oldTerm.shard, oldTerm.number)) co_return out;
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
  if (co_await store.released(oldTerm.shard, nextTerm.number)) co_return out;
  if (!stillAuthorized()) co_return out;

  out.status = PartnerSwitchResult::OPEN;
  out.wroteRelease = false;
  out.requiresNewCut = false;
  co_return out;
}

}  // namespace coworkerd::data
