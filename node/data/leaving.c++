#include "leaving.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <deque>
#include <limits>
#include <set>
#include <stdexcept>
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
  if (self->nodeId != planMember.nodeId || self->nodeEpoch != planMember.nodeEpoch) {
    throw std::invalid_argument("cannot execute departure plan belonging to a different node or epoch");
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
// Checks namespace activity, retirement, and lease validity before every hint
// publication, log upload, and release (§§6.4, 6.5, 10, 11).
// Never replays stale pre-partner-switch terms from StopPlan::owned (§6.1).
kj::Promise<void> drainAndReleaseOneTerm(LeavingIO& io, const Member& self, TermRecord term) {
  TermRecord current = std::move(term);
  while (true) {
    validateOwnedTerm(current, self.nodeId);
    if (co_await io.isRetired(self.nodeId)) {
      throw std::invalid_argument("retired node must never upload or release owned terms");
    }
    if (!co_await io.namespaceActive(current.shard.namespaceId)) {
      co_await io.reclaimDeletedNamespace(current.shard.namespaceId);
      co_return;
    }
    requireLeaseValid(io, "publishHintsBeforeUpload during departure");
    io.stopConfirming(current);
    co_await io.publishHintsBeforeUpload(current);
    requireLeaseValid(io, "uploadAll during departure");
    co_await io.uploadAll(current);

    if (co_await io.isRetired(self.nodeId)) {
      throw std::invalid_argument("retired node must never release owned terms");
    }
    if (!co_await io.namespaceActive(current.shard.namespaceId)) {
      co_await io.reclaimDeletedNamespace(current.shard.namespaceId);
      co_return;
    }
    requireLeaseValid(io, "releaseIfHighest during departure");
    const bool released = co_await io.releaseIfHighest(
        Release{current.shard, current.number, current.owner});
    if (released) co_return;

    // Not highest in the bucket: inspect what superseded `current`.
    const auto bucketLatest = co_await io.latest(current.shard);
    requireLeaseValid(io, "post-latest release decision during departure");
    if (!bucketLatest) {
      co_await io.reclaimDeletedNamespace(current.shard.namespaceId);
      co_return;
    }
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

// Drains one retained owner term (unuploaded logs OR an unsettled release
// obligation from a prior crashed/superseded term, §§6.3 step 4, 6.4).
// Publishes hints before uploading logs, and retries on `releaseIfHighest == false`
// by re-reading `latest()` so a concurrent successor on a sole-holder term
// receives `releasePrevious` instead of waiting indefinitely.
kj::Promise<void> drainRetainedOwnerLogOneTerm(LeavingIO& io, const Member& self, TermRecord term) {
  validateOwnedTerm(term, self.nodeId);
  if (co_await io.isRetired(self.nodeId)) {
    throw std::invalid_argument("retired node must never upload or release retained owner logs");
  }
  if (!co_await io.namespaceActive(term.shard.namespaceId)) {
    co_await io.reclaimDeletedNamespace(term.shard.namespaceId);
    co_return;
  }
  requireLeaseValid(io, "publishHintsBeforeUpload for retained owner log");
  io.stopConfirming(term);
  co_await io.publishHintsBeforeUpload(term);
  requireLeaseValid(io, "uploadAll for retained owner log");
  co_await io.uploadAll(term);

  constexpr size_t MAX_RETAINED_RELEASE_RETRIES = 16;
  for (size_t attempt = 0; attempt < MAX_RETAINED_RELEASE_RETRIES; ++attempt) {
    if (!co_await io.namespaceActive(term.shard.namespaceId)) {
      co_await io.reclaimDeletedNamespace(term.shard.namespaceId);
      co_return;
    }
    const auto bucketLatest = co_await io.latest(term.shard);
    requireLeaseValid(io, "post-latest check for retained owner log");
    if (!bucketLatest) {
      co_await io.reclaimDeletedNamespace(term.shard.namespaceId);
      co_return;
    }
    if (bucketLatest->number == term.number && bucketLatest->owner.nodeId == self.nodeId) {
      if (co_await io.isRetired(self.nodeId)) {
        throw std::invalid_argument("retired node must never release retained owner term");
      }
      requireLeaseValid(io, "releaseIfHighest for retained owner log");
      if (co_await io.releaseIfHighest(Release{term.shard, term.number, term.owner})) {
        co_return;
      }
      // Concurrent createTerm landed between latest() and releaseIfHighest():
      // re-read latest() so a superseding successor on a sole-holder term gets
      // releasePrevious rather than waiting forever (§6.3).
      continue;
    }
    if (bucketLatest->number > term.number &&
        bucketLatest->owner.nodeId != self.nodeId &&
        term.partners.empty()) {
      if (co_await io.isRetired(self.nodeId)) {
        throw std::invalid_argument("retired node must never release retained sole-holder term");
      }
      requireLeaseValid(io, "releasePrevious for retained sole-holder log");
      co_await io.releasePrevious(Release{term.shard, term.number, term.owner});
    }
    co_return;
  }
  throw std::runtime_error("retained owner term release did not converge after concurrent create");
}

// Drains partner-held term records in bounded pages during permanent departure,
// checking namespace deletion directly (reclaiming deleted namespaces locally)
// and publishing partner due-now alarm hints strictly BEFORE uploading partner
// logs (§§4.1, 10, 11, ruling 29).
kj::Promise<void> drainPartnerRecordsForDeparture(LeavingIO& io, const Member& self) {
  std::string cursor;
  CursorCycleGuard guard("partner terms pagination");
  while (true) {
    auto page = co_await io.partnerTermsPage(cursor, OWNED_DRAIN_BATCH_SIZE);
    guard.observe(page.nextCursor);
    for (const auto& term : page.terms) {
      if (co_await io.isRetired(self.nodeId)) {
        throw std::invalid_argument("retired node must never upload partner records");
      }
      if (!co_await io.namespaceActive(term.shard.namespaceId)) {
        co_await io.reclaimDeletedNamespace(term.shard.namespaceId);
        continue;
      }
      requireLeaseValid(io, "publishPartnerHintsBeforeUpload during permanent departure");
      co_await io.publishPartnerHintsBeforeUpload(term);
      requireLeaseValid(io, "uploadPartnerTermRecords during permanent departure");
      co_await io.uploadPartnerTermRecords(term);
    }
    if (page.nextCursor.empty()) break;
    cursor = std::move(page.nextCursor);
  }
  if (co_await io.isRetired(self.nodeId)) {
    throw std::invalid_argument("retired node must never upload partner records");
  }
  requireLeaseValid(io, "uploadPartnerRecords during permanent departure");
  co_await io.uploadPartnerRecords();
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
      co_await io.ownerTermDrained(term);
    }
    if (page.nextCursor.empty()) break;
    cursor = std::move(page.nextCursor);
  }
}

// Drains retained unuploaded owner logs (e.g., from a crashed sole-holder term
// before the node returned to retire with no current ownership, §6.4).
kj::Promise<void> drainRetainedOwnerLogsForDeparture(LeavingIO& io, const Member& self) {
  std::string cursor;
  CursorCycleGuard guard("retained owner logs pagination");
  while (true) {
    auto page = co_await io.retainedOwnerLogsPage(cursor, OWNED_DRAIN_BATCH_SIZE);
    guard.observe(page.nextCursor);
    for (const auto& term : page.terms) {
      co_await drainRetainedOwnerLogOneTerm(io, self, term);
      co_await io.ownerTermDrained(term);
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
  // record and only lost its reply, ensure durable ownership exclusion is also
  // persisted and return without writing any post-retirement uploads/releases.
  if (co_await io.isRetired(self.nodeId)) {
    if (!io.ownershipExcludedDurably()) {
      co_await io.excludeNewOwnershipDurablyAndSettleChanges();
      if (!io.ownershipExcludedDurably()) {
        throw std::runtime_error("ownership exclusion must remain durable after retirement");
      }
    }
    co_return;
  }

  // Step 2: Notify owners we are a partner of so affected owners switch promptly.
  // A delayed reply must not hold up the partner drain, which may first read
  // a missing predecessor page size from the bucket (§§6.3, 6.4). Retirement
  // still waits for every notice.
  auto notified = notifyOwners(io, plan, 0).eagerlyEvaluate(nullptr);

  // Step 3: Settle every partner append admitted prior to closure before uploading.
  co_await io.settleAdmittedAppends();

  // Step 4: Durably exclude new shard ownership (persisted across crashes and
  // uncertain retirement replies!) and settle in-flight acquisitions/changes
  // BEFORE enumerating post-exclusion owned shards and retained owner logs (§6.4).
  co_await io.excludeNewOwnershipDurablyAndSettleChanges();
  if (!io.ownershipExcludedDurably()) {
    throw std::runtime_error("ownership exclusion must be persisted durably before retiring");
  }

  // Step 5: Drain all records held as a partner for other owners (checking
  // namespace deletion, publishing partner due-now alarm hints first, then uploading).
  co_await io.drainPartnersForDeparture(self);
  co_await notified;

  // Step 6: Drain and release post-exclusion currently owned shards AND any
  // retained owner logs / unsettled release obligations from prior terms.
  co_await drainOwnedForDeparture(io, self);
  co_await drainRetainedOwnerLogsForDeparture(io, self);

  // Step 7: Only after durable admission closure, durable ownership exclusion,
  // settlement, all uploads, and all releases succeed, recheck identity & lease
  // and create the retirement record.
  if (!io.partnerAdmissionClosed() || !io.ownershipExcludedDurably()) {
    throw std::runtime_error("durable closure and ownership exclusion must hold at retirement");
  }
  (void)requireSelfMatchingPlan(io, plan.member);
  requireLeaseValid(io, "retire during permanent departure");
  co_await io.retire(plan.member);
}

}  // namespace

kj::Promise<void> LeavingIO::drainPartnersForDeparture(const Member& self) {
  return drainPartnerRecordsForDeparture(*this, self);
}

kj::Promise<void> LeavingIO::ownerTermDrained(TermRecord) { return kj::READY_NOW; }

std::optional<PartnerFence> LeavingIO::partnerFence(const TermRecord&) const {
  return std::nullopt;
}

void LeavingIO::beginPartnerDrain(const TermRecord&, PartnerFence) {
  // Without shared state the decision would be lost, and a later attempt
  // would find a fenced term without it. Refuse before stopping.
  throw std::logic_error("partner drains must be implemented");
}

PartnerView LeavingIO::refreshPartners(const TermRecord&, const PartnerView& decision) const {
  return decision;
}

std::optional<Member> LeavingIO::selfMember() const { return std::nullopt; }

kj::Promise<bool> LeavingIO::isRetired(std::string) {
  throw std::logic_error("node retirement lookup must be implemented");
}

bool LeavingIO::leaseValid() const { return false; }

uint64_t LeavingIO::currentUnixMs() const { return 0; }

kj::Promise<bool> LeavingIO::namespaceActive(std::string) {
  throw std::logic_error("namespace activity check must be implemented");
}

kj::Promise<void> LeavingIO::reclaimDeletedNamespace(std::string) {
  throw std::logic_error("deleted namespace reclamation must be implemented");
}

kj::Promise<void> LeavingIO::publishHintsBeforeUpload(TermRecord) {
  throw std::logic_error("pre-upload alarm hint publication must be implemented");
}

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

kj::Promise<void> LeavingIO::excludeNewOwnershipDurablyAndSettleChanges() {
  throw std::logic_error("permanent departure requires durable ownership exclusion and settling in-flight changes");
}

bool LeavingIO::ownershipExcludedDurably() const { return false; }

kj::Promise<OwnedTermPage> LeavingIO::ownedTermsPage(std::string, size_t) {
  throw std::logic_error("departure requires enumerating post-exclusion owned terms");
}

kj::Promise<OwnedTermPage> LeavingIO::retainedOwnerLogsPage(std::string, size_t) {
  throw std::logic_error("departure requires enumerating retained owner logs and release obligations");
}

kj::Promise<OwnedTermPage> LeavingIO::partnerTermsPage(std::string, size_t) {
  throw std::logic_error("permanent departure requires enumerating partner-held term logs");
}

kj::Promise<void> LeavingIO::publishPartnerHintsBeforeUpload(TermRecord) {
  throw std::logic_error("permanent departure requires publishing partner alarm hints before upload");
}

kj::Promise<void> LeavingIO::uploadPartnerTermRecords(TermRecord) {
  throw std::logic_error("permanent departure requires uploading partner term records");
}

bool restartProtected(uint64_t nowUnixMs, uint64_t backByUnixMs) {
  return backByUnixMs != 0 && nowUnixMs < backByUnixMs;
}

kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO& io, TermRecord previous) {
  if (previous.number == 0 || previous.owner.nodeId.empty() || !previous.partners.empty()) {
    throw std::invalid_argument("recoverSoleHolder requires a valid term with no partners");
  }

  // Enforce returning identity, retirement, namespace activity, and valid lease
  // on EVERY entry point (§§6.3 step 4, 6.4, 6.5, 10): nobody else can answer
  // or release on behalf of a sole holder, a retired node must never upload or
  // release, and an expired lease must never write to the bucket.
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
  if (!co_await io.namespaceActive(previous.shard.namespaceId)) {
    co_await io.reclaimDeletedNamespace(previous.shard.namespaceId);
    co_return ReturnAction::RELEASED;
  }

  // Publish required alarm hints strictly BEFORE uploading the retained log
  // under its original term in order (§§4.1, 6.3, 11).
  io.stopConfirming(previous);
  requireLeaseValid(io, "sole-holder publishHintsBeforeUpload");
  co_await io.publishHintsBeforeUpload(previous);
  requireLeaseValid(io, "sole-holder uploadAll");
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

  // A later term exists: write previous's release marker ONLY after hints,
  // uploadAll, retirement check, and fresh lease check succeeded.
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
    // Recheck node identity (including nodeEpoch) and lease validity immediately
    // before marking restart so an epoch change during the isRetired() await
    // cannot mark an obsolete epoch (§6.4).
    (void)requireSelfMatchingPlan(io, plan.member);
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
  // release post-exclusion owned shards and retained owner logs without retiring.
  if (co_await io.isRetired(self.nodeId)) {
    throw std::invalid_argument("retired node cannot execute maintenance departure");
  }
  co_await notifyOwners(io, plan, 0);
  co_await io.excludeNewOwnershipAndSettleChanges();
  co_await drainOwnedForDeparture(io, self);
  co_await drainRetainedOwnerLogsForDeparture(io, self);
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

void PartnerTracker::onMembership(const TermRecord& open, std::span<const Member> bucketMembers) {
  std::map<std::string, PartnerSlot> current;
  for (const auto& id : open.partners) {
    const auto prior = openPartners.find(id);
    current.emplace(id, prior == openPartners.end() ? PartnerSlot{} : prior->second);
  }
  openPartners = std::move(current);
  confirmations = open.confirmations;
  updateMembership(bucketMembers);
}

void PartnerTracker::updateMembership(std::span<const Member> bucketMembers) {
  // Missing information cannot restore a partner that was dropped.
  if (!bucketMembers.empty()) {
    for (auto& [_, slot] : openPartners) slot.present = false;
    for (const auto& m : bucketMembers) {
      auto it = openPartners.find(m.nodeId);
      if (it != openPartners.end()) it->second = {true, m.nodeEpoch};
    }
  }
  rememberStops();
}

void PartnerTracker::rememberStops() {
  // A required stop lasts until its sender returns or quorum recovers.
  // Only links in the listed epoch count toward that quorum (§§6.4–6.5).
  uint32_t available = 0;
  for (const auto& [id, slot] : openPartners) {
    const auto it = peers.find(id);
    if (it == peers.end() || !slot.matches(it->second)) continue;
    auto& st = it->second;
    if (st.reachable && !st.announcedStop) {
      st.missingSinceMs.reset();
      if (slot.present) ++available;
    }
  }
  using Notice = Connection::Notice;
  for (const auto& [id, _] : openPartners) {
    const auto it = peers.find(id);
    if (it == peers.end()) continue;
    auto& st = it->second;
    if (available >= confirmations) {
      st.notice = st.announcedStop ? Notice::DISPENSABLE : Notice::FRESH;
    } else if (st.announcedStop && st.notice == Notice::FRESH) {
      st.notice = Notice::REQUIRED;
    }
  }
}

void PartnerTracker::onReachability(const std::string& nodeId, bool reachable,
    uint64_t nowMonotonicMs, uint64_t memberEpoch) {
  if (memberEpoch == 0) {
    throw std::invalid_argument("onReachability requires a positive memberEpoch");
  }
  if (reachable) {
    // Membership can advance ahead of the link. A late return cannot
    // end a required stop or interrupt the current epoch's silence.
    const auto slot = openPartners.find(nodeId);
    if (slot != openPartners.end() && memberEpoch < slot->second.epoch) return;
  }
  const auto unobservedIt = unobservedSinceMs.find(nodeId);
  const std::optional<uint64_t> priorUnobserved = unobservedIt != unobservedSinceMs.end()
      ? std::optional<uint64_t>(unobservedIt->second)
      : std::nullopt;
  unobservedSinceMs.erase(nodeId);

  auto [it, inserted] = peers.try_emplace(nodeId);
  if (inserted) {
    it->second.reachable = reachable;
    it->second.announcedStop = false;
    it->second.memberEpoch = memberEpoch;
    if (!reachable && priorUnobserved) {
      // Explicit unreachable observation for a peer already observed missing:
      // preserve uninterrupted silence start time (§6.3).
      it->second.unchangedSinceMs = std::min(*priorUnobserved, nowMonotonicMs);
    } else {
      it->second.unchangedSinceMs = nowMonotonicMs;
    }
    if (reachable) rememberStops();
    return;
  }
  auto& st = it->second;
  if (memberEpoch < st.memberEpoch) {
    return;  // Ignore stale observation from an earlier epoch.
  }
  const bool wasAvailable = st.reachable && !st.announcedStop && memberEpoch == st.memberEpoch;
  if (memberEpoch != st.memberEpoch) {
    // New membership epoch observed: clear prior epoch's stopping notice.
    // Start a fresh reachability stability window on reachable connections,
    // while preserving an uninterrupted silence timer whenever the peer was
    // ALREADY unreachable (even if its prior epoch had announced restart, §6.3).
    const bool wasUnreachable = !st.reachable;
    st.memberEpoch = memberEpoch;
    st.announcedStop = false;
    // A new epoch alone does not prove that confirmations recovered.
    if (st.notice != Connection::Notice::REQUIRED) st.notice = Connection::Notice::FRESH;
    if (!reachable && wasUnreachable) {
      st.reachable = false;
    } else {
      st.reachable = reachable;
      st.unchangedSinceMs = nowMonotonicMs;
    }
  } else if (st.reachable != reachable) {
    st.reachable = reachable;
    st.unchangedSinceMs = nowMonotonicMs;
  }
  if (!reachable && st.missingSinceMs) {
    st.unchangedSinceMs = std::min(st.unchangedSinceMs, *st.missingSinceMs);
    st.missingSinceMs.reset();
  }
  if (st.reachable && !st.announcedStop && !wasAvailable) {
    // This sender is back even if other losses still prevent quorum.
    st.notice = Connection::Notice::FRESH;
    rememberStops();
  }
}

void PartnerTracker::onStoppingNotice(const std::string& nodeId, rpc::Stopping::Reader,
    uint64_t nowMonotonicMs, uint64_t memberEpoch) {
  if (memberEpoch == 0) {
    throw std::invalid_argument("onStoppingNotice requires a positive memberEpoch");
  }
  unobservedSinceMs.erase(nodeId);

  const auto existing = peers.find(nodeId);
  if (existing != peers.end()) {
    if (memberEpoch < existing->second.memberEpoch) {
      return;  // Stale stopping notice from a superseded epoch.
    }
    // Duplicate notice for the same epoch must NOT record a fresh stop or start a change (§6.4).
    if (memberEpoch == existing->second.memberEpoch && existing->second.announcedStop) {
      return;
    }
  }

  auto [it, inserted] = peers.try_emplace(nodeId);
  auto& st = it->second;
  if (inserted) {
    st.reachable = true;
    st.unchangedSinceMs = nowMonotonicMs;
  }
  st.memberEpoch = memberEpoch;
  st.announcedStop = true;
  st.notice = Connection::Notice::FRESH;
  rememberStops();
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
  std::erase_if(openPartners, [&](const auto& p) { return !keep.contains(p.first); });
  updateMembership(bucketMembers);
}

size_t PartnerTracker::trackedPeerCount() const {
  return peers.size() + unobservedSinceMs.size();
}

size_t PartnerTracker::stopHistorySize() const {
  return openPartners.size();
}

std::vector<Connection> PartnerTracker::snapshot(uint64_t nowMonotonicMs) const {
  std::vector<Connection> result;
  result.reserve(peers.size());
  for (const auto& [nodeId, st] : peers) {
    const auto slot = openPartners.find(nodeId);
    const bool stale = st.reachable && slot != openPartners.end() && !slot->second.matches(st);
    const auto since = stale ? st.missingSinceMs.value_or(nowMonotonicMs) : st.unchangedSinceMs;
    const auto elapsed = nowMonotonicMs >= since ? nowMonotonicMs - since : 0;
    result.push_back(Connection{nodeId, st.reachable && !stale, st.announcedStop, elapsed});
    result.back().notice = st.notice;
  }
  return result;
}

PartnerChange PartnerTracker::evaluate(const TermRecord& currentTerm,
    std::span<const Member> bucketMembersInShardOrder, bool writesPending,
    uint64_t nowMonotonicMs, uint64_t membershipLossMs,
    std::optional<uint32_t> configuredPartners, bool draining) {
  onMembership(currentTerm, bucketMembersInShardOrder);
  if (draining) return PartnerChange::REPLACE;

  uint32_t available = 0;
  uint32_t longSilentCount = 0;
  uint32_t announcedStopCount = 0;
  uint32_t droppedCount = 0;
  bool decisiveStop = false;

  for (const auto& [partnerId, slot] : openPartners) {
    const auto it = peers.find(partnerId);
    if (it != peers.end() && it->second.notice == Connection::Notice::REQUIRED) decisiveStop = true;
    if (!slot.present) {
      // A membership drop excludes the partner whatever its connection
      // reports, as planPartners() does (§6.4).
      ++droppedCount;
      continue;
    }
    if (it == peers.end()) {
      // A partner with no established connection is NOT reachable (§6.3).
      // Anchor silence at first observation (never at 0 when constructed or
      // evaluated long after boot) so a full silence interval is observed.
      const uint64_t anchor = std::max(trackingStartMs, nowMonotonicMs);
      auto [uit, _] = unobservedSinceMs.try_emplace(partnerId, anchor);
      const uint64_t elapsed = nowMonotonicMs >= uit->second ? nowMonotonicMs - uit->second : 0;
      if (elapsed > membershipLossMs) ++longSilentCount;
    } else {
      auto& st = it->second;
      if (st.announcedStop) {
        // Prior or current epoch announced a stop (and no new epoch has connected):
        // exclude sender immediately.
        ++announcedStopCount;
      } else if (!st.reachable || !slot.matches(st)) {
        // A stale live link supplies no silence age for the new epoch.
        if (st.reachable && !st.missingSinceMs) st.missingSinceMs = nowMonotonicMs;
        const auto since = st.missingSinceMs.value_or(st.unchangedSinceMs);
        if (nowMonotonicMs >= since && nowMonotonicMs - since > membershipLossMs) ++longSilentCount;
      } else {
        ++available;
      }
    }
  }

  if (decisiveStop && available < currentTerm.confirmations) return PartnerChange::REPLACE;

  // A higher confirmation count can make an earlier dispensable stop
  // matter for a waiting write without a second loss or a fresh notice.
  if (writesPending && available < currentTerm.confirmations &&
      (currentTerm.partners.size() - longSilentCount - droppedCount - announcedStopCount) <
          currentTerm.confirmations) {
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
    if (openPartners.contains(m.nodeId)) continue;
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
    if (store.fenced(nextTerm)) return false;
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
      !guards.isTermOpen || !guards.revalidateProposal || !guards.proposalNeeded ||
      !stillAuthorized()) {
    co_return out;
  }

  // Confirm `oldTerm` is OPEN, unreleased, and either still latest or already
  // followed strictly by our OWN exact `nextTerm` proposal (retry after lost reply).
  const auto cur = co_await store.latest(oldTerm.shard);
  if (!stillAuthorized() || !cur) co_return out;

  bool retryingOwnNext = false;
  if (sameTermIdentity(*cur, oldTerm)) {
    // Fresh creates require the complete planning snapshot and a final
    // synchronous plan check. A recorded winner needs neither on retry.
    if (!guards.checkPartners || guards.expectedMembers.empty()) co_return out;
    retryingOwnNext = false;
  } else if (exactSameProposal(*cur, nextTerm)) {
    retryingOwnNext = true;
  } else {
    co_return out;
  }

  if (!co_await guards.isTermOpen(oldTerm.shard, oldTerm.number)) co_return out;
  if (!stillAuthorized()) co_return out;
  if ((co_await store.release(oldTerm.shard, oldTerm.number)).has_value()) co_return out;
  if (!stillAuthorized()) co_return out;
  if (retryingOwnNext && (co_await store.release(nextTerm.shard, nextTerm.number)).has_value()) {
    co_return out;
  }
  if (!stillAuthorized()) co_return out;

  // 1. Stop confirming writes under the old term and record the old slots
  //    this proposal vacates, as changePartners() does. A later attempt on
  //    the same term then resumes the drain instead of reading the stop as
  //    a lost term. A fresh decision samples pending writes and eligibility
  //    here, after the last wait and with none before the fence: coverage or
  //    a return during the reads above can make it unnecessary (§6.4).
  if (!drain.partnerFence(oldTerm)) {
    if (!retryingOwnNext && !guards.proposalNeeded(nextTerm)) co_return out;
    PartnerFence fence;
    for (const auto& id : oldTerm.partners) {
      if (std::ranges::find(nextTerm.partners, id) == nextTerm.partners.end()) fence.vacated.push_back(id);
    }
    drain.beginPartnerDrain(oldTerm, std::move(fence));
  }

  // 2. Upload everything held of the old term before creating the next term.
  co_await drain.uploadAll(oldTerm);
  if (!stillAuthorized()) co_return out;

  // 3. Confirm namespace active and bucket marker before creating old+1.
  if (!co_await store.active(oldTerm.shard)) co_return out;
  if (!stillAuthorized()) co_return out;
  co_await store.checkMarker();
  if (!stillAuthorized()) co_return out;

  // 4. A partner may disconnect or restart its stable interval during
  //    the membership read. Check synchronously after the last wait and
  //    again on requeue. An exact retry already won its create (§4.1).
  if (!retryingOwnNext) {
    if ((co_await store.release(oldTerm.shard, oldTerm.number)).has_value()) co_return out;
    if (!stillAuthorized()) co_return out;
    if (!co_await guards.revalidateProposal(nextTerm)) co_return out;
    if (!stillAuthorized()) co_return out;
    if (!(co_await store.membershipCurrent(nextTerm.shard, guards.expectedMembers))) co_return out;
    const std::span<const Member> expectedSpan(guards.expectedMembers);
    TermStore::CheckPartners partnerCheck = [&] {
      // Computing the plan can outlast the lease even without a yield.
      return stillAuthorized() && guards.checkPartners() && stillAuthorized();
    };
    if (!partnerCheck()) co_return out;
    const auto created = co_await store.createTerm(nextTerm,
        std::optional<std::span<const Member>>(expectedSpan), std::move(partnerCheck));
    if (!stillAuthorized()) co_return out;
    if (created == TermStore::Creation::STALE_MEMBERSHIP ||
        created == TermStore::Creation::STALE_PARTNERS) {
      co_return out;
    }
    if (created != TermStore::Creation::MATCH) {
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
  const auto winner = co_await store.createStart(nextTerm.shard, nextTerm.number, Start::OPEN);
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
  if ((co_await store.release(nextTerm.shard, nextTerm.number)).has_value()) co_return out;
  if (!stillAuthorized()) co_return out;

  out.status = PartnerSwitchResult::OPEN;
  out.wroteRelease = false;
  out.requiresNewCut = false;
  co_return out;
}

}  // namespace coworkerd::data
