#include "leaving.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <set>
#include <stdexcept>
#include <utility>

namespace coworkerd::data {
namespace {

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

bool validNewTermConfirmations(size_t partnerCount, uint32_t confirmations) {
  if (partnerCount == 0) return confirmations == 0;
  const uint32_t minConfirmations = static_cast<uint32_t>((partnerCount + 1) / 2);
  return confirmations >= minConfirmations && confirmations <= partnerCount;
}

kj::Promise<void> notifyOwners(LeavingIO& io, const StopPlan& plan) {
  capnp::MallocMessageBuilder message;
  auto notice = message.initRoot<rpc::Stopping>();
  if (plan.reason == StopReason::RESTART) {
    notice.setRestarting(*plan.backByUnixMs);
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

kj::Promise<void> drainAndReleaseOwned(LeavingIO& io, const std::vector<TermRecord>& owned) {
  for (const auto& term : owned) {
    io.stopConfirming(term);
    co_await io.uploadAll(term);
    (void)co_await io.releaseIfHighest(Release{term.shard, term.number, term.owner});
  }
}

}  // namespace

bool restartProtected(uint64_t nowUnixMs, uint64_t backByUnixMs) {
  return backByUnixMs != 0 && nowUnixMs < backByUnixMs;
}

kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO& io, TermRecord previous) {
  if (previous.number == 0 || previous.owner.nodeId.empty() || !previous.partners.empty()) {
    throw std::invalid_argument("recoverSoleHolder requires a valid term with no partners");
  }

  // Always upload everything held under the original term before deciding
  // whether to reopen or release, so no retained record or hint is lost.
  io.stopConfirming(previous);
  co_await io.uploadAll(previous);

  // Consult the bucket even if no peer can be reached.
  const auto current = co_await io.latest(previous.shard);
  if (!current || current->number < previous.number) {
    throw std::runtime_error("sole-holder term not present in bucket");
  }
  if (current->number == previous.number) {
    if (current->owner.nodeId != previous.owner.nodeId) {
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
  co_return co_await recoverSoleHolder(io, std::move(previous));
}

kj::Promise<void> leave(LeavingIO& io, StopPlan plan) {
  validateMember(plan.member);
  for (const auto& term : plan.owned) {
    validateOwnedTerm(term, plan.member.nodeId);
  }

  if (plan.reason == StopReason::RESTART) {
    if (!plan.backByUnixMs || *plan.backByUnixMs == 0) {
      throw std::invalid_argument("planned restart requires a positive backByUnixMs deadline");
    }
    // Publish restart protection mark first, notify owners as a partner, and
    // stop local confirmations without releasing any shard or retiring.
    co_await io.markRestart(plan.member, *plan.backByUnixMs);
    co_await notifyOwners(io, plan);
    for (const auto& term : plan.owned) {
      io.stopConfirming(term);
    }
    co_return;
  }

  // Long maintenance or permanent departure: notify owners first so any owner
  // whose confirmation quorum breaks can change partners immediately.
  co_await notifyOwners(io, plan);

  // Stop confirmations, upload everything, and release only the highest term
  // of each owned shard. Never mark an incomplete upload as released.
  co_await drainAndReleaseOwned(io, plan.owned);

  if (plan.reason == StopReason::PERMANENT) {
    // Upload all records held for other owners before writing the permanent
    // retirement record.
    co_await io.uploadPartnerRecords();
    co_await io.retire(plan.member);
  }
}

kj::Promise<void> leavePermanently(PermanentDepartureIO& io, StopPlan plan) {
  validateMember(plan.member);
  if (plan.reason != StopReason::PERMANENT) {
    throw std::invalid_argument("leavePermanently requires StopReason::PERMANENT");
  }
  for (const auto& term : plan.owned) {
    validateOwnedTerm(term, plan.member.nodeId);
  }

  // Step 1: Durably close partner append admission for all shards so it stays
  // closed across restarts and lost retirement replies.
  co_await io.closePartnerAdmissionDurably();
  KJ_REQUIRE(io.partnerAdmissionClosed(), "partner append admission must remain closed");

  // Step 2: Notify owners we are a partner of so affected owners switch promptly.
  co_await notifyOwners(io, plan);

  // Step 3: Settle every append admitted prior to closure before uploading.
  co_await io.settleAdmittedAppends();

  // Step 4: Upload all records held as a partner for other owners.
  co_await io.uploadPartnerRecords();

  // Step 5: Stop confirming, upload everything held for owned shards, and
  // release only the highest term of each owned shard.
  co_await drainAndReleaseOwned(io, plan.owned);

  // Step 6: Only after closure, settlement, all uploads, and releases succeed,
  // create the permanent retirement record. Admission stays closed even if this
  // reply is lost or retried.
  co_await io.retire(plan.member);
}

void PartnerTracker::onReachability(const std::string& nodeId, bool reachable,
    uint64_t nowMonotonicMs) {
  auto [it, inserted] = peers.try_emplace(nodeId);
  if (inserted) {
    it->second.reachable = reachable;
    it->second.announcedStop = false;
    it->second.unchangedSinceMs = nowMonotonicMs;
    return;
  }
  if (it->second.reachable != reachable) {
    it->second.reachable = reachable;
    it->second.unchangedSinceMs = nowMonotonicMs;
    if (reachable) {
      // A partner that returned after a restart clears its earlier stop notice,
      // but must stay stably reachable for a full observation window before readmission.
      it->second.announcedStop = false;
    }
  }
}

void PartnerTracker::onStoppingNotice(const std::string& nodeId, rpc::Stopping::Reader,
    uint64_t nowMonotonicMs) {
  auto [it, inserted] = peers.try_emplace(nodeId);
  if (inserted) {
    it->second.reachable = true;
    it->second.unchangedSinceMs = nowMonotonicMs;
  }
  it->second.announcedStop = true;
}

void PartnerTracker::noteCommitPending(uint64_t) {
  // Connection state is deliberately independent of individual commits (§6.3).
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

  std::set<std::string> currentPartners(currentTerm.partners.begin(), currentTerm.partners.end());

  uint32_t available = 0;
  bool announcedBreaksQuorum = false;
  uint32_t longSilentCount = 0;
  uint32_t announcedStopCount = 0;

  for (const auto& partnerId : currentTerm.partners) {
    const auto it = peers.find(partnerId);
    const bool reachable = it == peers.end() ? true : it->second.reachable;
    const bool announcedStop = it != peers.end() && it->second.announcedStop;
    const uint64_t elapsed = (it != peers.end() && nowMonotonicMs >= it->second.unchangedSinceMs)
        ? nowMonotonicMs - it->second.unchangedSinceMs
        : 0;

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
    announcedBreaksQuorum = true;
  }
  if (announcedBreaksQuorum) return PartnerChange::REPLACE;

  // Rule 3 (unannounced silence): require pending writes, insufficient
  // confirmations, AND connection silence strictly longer than membershipLossMs.
  if (writesPending && available < currentTerm.confirmations &&
      longSilentCount > 0 &&
      (currentTerm.partners.size() - longSilentCount - announcedStopCount) < currentTerm.confirmations) {
    return PartnerChange::REPLACE;
  }

  // Rule 3 (readmission): choose partners in shard order starting immediately
  // after the owner and wrapping once; add back a reachable, non-stopping
  // member only after a full stable membershipLossMs observation window.
  const uint32_t desired = configuredPartners.value_or(
      defaultPartnerCount(bucketMembersInShardOrder.size()));
  const uint32_t maxPossible = bucketMembersInShardOrder.size() > 1
      ? static_cast<uint32_t>(bucketMembersInShardOrder.size() - 1)
      : 0;
  const uint32_t targetPartners = std::min(desired, maxPossible);

  size_t startIdx = 0;
  for (size_t i = 0; i < bucketMembersInShardOrder.size(); ++i) {
    if (bucketMembersInShardOrder[i].nodeId == currentTerm.owner.nodeId) {
      startIdx = (i + 1) % bucketMembersInShardOrder.size();
      break;
    }
  }

  std::vector<std::string> preferredOrder;
  for (size_t offset = 0; offset < bucketMembersInShardOrder.size(); ++offset) {
    const auto& m = bucketMembersInShardOrder[(startIdx + offset) % bucketMembersInShardOrder.size()];
    if (m.nodeId == currentTerm.owner.nodeId) continue;
    const auto it = peers.find(m.nodeId);
    const bool reachable = it == peers.end() ? true : it->second.reachable;
    const bool announcedStop = it != peers.end() && it->second.announcedStop;
    const uint64_t elapsed = (it != peers.end() && nowMonotonicMs >= it->second.unchangedSinceMs)
        ? nowMonotonicMs - it->second.unchangedSinceMs
        : 0;
    if (currentPartners.contains(m.nodeId)) {
      preferredOrder.push_back(m.nodeId);
    } else if (reachable && !announcedStop && elapsed >= membershipLossMs) {
      preferredOrder.push_back(m.nodeId);
    }
  }

  if (preferredOrder.size() > targetPartners) preferredOrder.resize(targetPartners);
  for (const auto& candidate : preferredOrder) {
    if (!currentPartners.contains(candidate)) {
      return PartnerChange::READMIT;
    }
  }

  return PartnerChange::KEEP;
}

kj::Promise<PartnerSwitchResult> switchPartnersWithoutRelease(TermStore& store, OwnerDrain& drain,
    TermRecord oldTerm, TermRecord nextTerm) {
  PartnerSwitchResult out{};
  if (oldTerm.number == 0 || nextTerm.shard != oldTerm.shard ||
      nextTerm.number != oldTerm.number + 1 ||
      nextTerm.owner.nodeId != oldTerm.owner.nodeId ||
      nextTerm.owner.nodeEpoch != oldTerm.owner.nodeEpoch ||
      nextTerm.instance != oldTerm.instance ||
      !validNewTermConfirmations(nextTerm.partners.size(), nextTerm.confirmations)) {
    co_return out;
  }

  // 1. Stop confirming writes under the old term.
  drain.stopConfirming(oldTerm);

  // 2. Upload everything held of the old term before creating the next term.
  co_await drain.uploadAll(oldTerm);

  // 3. Confirm namespace active and bucket marker before creating old+1.
  if (!co_await store.active(oldTerm.shard)) co_return out;
  co_await store.checkMarker();

  // 4. Create precisely old+1 (if replaced, step back). Never write a release.
  if (!co_await store.createTerm(nextTerm)) co_return out;

  // 5. Reconfirm namespace active after create and before OPEN.
  if (!co_await store.active(oldTerm.shard)) co_return out;

  // 6. Create OPEN immediately; losing to VOID means a successor replaced us.
  const Start winner = co_await store.createStart(nextTerm.shard, nextTerm.number, Start::OPEN);
  if (winner != Start::OPEN) co_return out;

  // 7. Recheck namespace activity, latest term, and absence of release after
  // OPEN resolves before granting ownership (a late OPEN grants nothing).
  if (!co_await store.active(oldTerm.shard)) co_return out;
  const auto current = co_await store.latest(oldTerm.shard);
  if (!current || current->number != nextTerm.number ||
      current->owner.nodeId != nextTerm.owner.nodeId ||
      current->owner.nodeEpoch != nextTerm.owner.nodeEpoch ||
      current->nonce != nextTerm.nonce) {
    co_return out;
  }
  if (co_await store.released(oldTerm.shard, nextTerm.number)) co_return out;

  out.status = PartnerSwitchResult::OPEN;
  out.wroteRelease = false;
  out.requiresNewCut = false;
  co_return out;
}

}  // namespace coworkerd::data
