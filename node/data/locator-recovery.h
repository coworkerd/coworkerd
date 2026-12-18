#pragma once

#include "alarm-hints.h"
#include "state/namespaces.h"
#include "terms.h"

#include <kj/debug.h>

#include <functional>
#include <optional>
#include <utility>

namespace coworkerd::data {

// The immutable proposal nonce gives every retry the same exact name.
inline AlarmLocator termLocator(const TermRecord& term) {
  return {term.owner.nodeId, term.owner.nodeEpoch, term.shard, term.number, term.nonce};
}

// §§10–11. For the alarm scanner's final check immediately before
// removing an exact locator. Run again on every scan, independently of
// do/ cleanup or local files. Only the real namespace reader can establish
// absence. A failed GET aborts this attempt and leaves the clue intact.
inline kj::Promise<bool> locatorNamespaceDeleted(state::NamespaceReader& namespaces,
    AlarmLocator clue, std::function<bool(std::string_view)> wasRegistered) {
  const auto& id = clue.shard.namespaceId;
  if (co_await namespaces.deleted(id)) co_return true;
  if (!wasRegistered(id)) co_return false;
  co_return !(co_await namespaces.registration(id));
}

// §11. The alarm module owns the paged scan and deletion of individual
// names. Bind each delivered clue to the registered shard, also at restart.
// A clue can predate the latest term or come from a failed start.
template <class Store>
class LocatorRecovery {
public:
  struct Hooks {
    // A complete membership view, including protected restarts. Fail on
    // uncertainty. Takeover itself rechecks eligibility and the lease.
    std::function<bool(const Member&)> lost;
    std::function<kj::Promise<void>(TermRecord)> consider;
    // Read-only proof of this exact name through the alarm module.
    std::function<kj::Promise<bool>(AlarmLocator)> present;
  };

  LocatorRecovery(Store& terms, Hooks hooks): terms(terms), hooks(std::move(hooks)) {}

  // Process this clue as it arrives. Neither an empty hint directory
  // nor a pending start says whether a partner holds the first alarm.
  kj::Promise<void> follow(AlarmLocator clue, std::optional<Member> local = {}) {
    auto latest = co_await resolve(clue);
    if (!latest) co_return;
    auto release = co_await terms.release(clue.shard, latest->number);
    if (!(co_await terms.active(clue.shard))) co_return;
    // A returning owner is still a member. Only that node may try its
    // normal directory-checked restart while the member is protected.
    bool returning = local && local->nodeId == latest->owner.nodeId &&
        local->nodeEpoch > latest->owner.nodeEpoch;
    // A live successor may itself be waiting for this node's older
    // OPEN to publish. The route checks the chain and both receipts.
    bool priorLocal = local && local->nodeId == clue.nodeId && clue.memberEpoch < local->nodeEpoch &&
        clue.shardEpoch < latest->number && !(co_await terms.start(clue.shard, latest->number));
    if (release || returning || priorLocal || hooks.lost(latest->owner))
      co_await hooks.consider(std::move(*latest));
  }

  // Supply retirement evidence to the alarm module. The only candidate
  // for deletion is the caller's exact old name, never the replacement.
  kj::Promise<std::optional<AlarmLocator>> replacement(AlarmLocator old) {
    auto latest = co_await resolve(old);
    if (!latest || latest->number <= old.shardEpoch) co_return std::nullopt;
    if ((co_await terms.start(old.shard, latest->number)) != Start::OPEN) co_return std::nullopt;
    auto next = termLocator(*latest);
    if (!(co_await hooks.present(next))) co_return std::nullopt;
    if (!(co_await terms.active(old.shard))) co_return std::nullopt;
    co_return next;
  }

private:
  Store& terms;
  Hooks hooks;

  kj::Promise<std::optional<TermRecord>> resolve(const AlarmLocator& clue) {
    if (!(co_await terms.active(clue.shard))) co_return std::nullopt;
    auto latest = co_await terms.latest(clue.shard);
    KJ_REQUIRE(latest.has_value() && latest->shard == clue.shard && latest->number >= clue.shardEpoch,
        "missing or unrelated locator history");
    co_return latest;
  }
};

// §11. The scheduler retains the identity of the OPEN that adopted the
// hint. A due time of zero requests a wake, including after partner replay.
struct ColdWake {
  Object object;
  uint32_t shard;
  Term term;
  std::string tenant;
  uint64_t dueUnixMs;
};

// One cursor per verified class registration and acquired OPEN. The
// caller follows the locator and completes takeover before binding this
// scanner. Neither the clue's owner nor the term in a hint is a grant.
class ColdAlarms {
public:
  using Schedule = std::function<void(const std::string&, const std::string&,
      uint32_t, uint64_t, const std::string&, uint64_t)>;
  enum class Action { NOT_DUE, FIRE };
  using Accept = std::function<bool(const ColdWake&, const AlarmState&, Action)>;

  ColdAlarms(HintStore& store, state::NamespaceRegistration registration, Shard shard, Term term)
      : store(store), registration(std::move(registration)), shard(std::move(shard)), term(term) {
    KJ_REQUIRE(this->registration.kind == state::NamespaceRegistration::CLASS &&
        this->registration.namespaceId == this->shard.namespaceId &&
        !this->registration.tenantId.empty() && this->shard.number < this->registration.shards &&
        term.generation == WRITE_GENERATION && term.number != 0, "invalid cold alarm binding");
    (void)alarmsPrefix(this->shard);
    if (auto registry = store.sharedRevocations()) proof = registry->hold(this->shard, term);
  }
  ColdAlarms(const ColdAlarms&) = delete;
  ColdAlarms& operator=(const ColdAlarms&) = delete;

  // Returns true at end of pass. On a scheduler error, keep progress
  // past the failed object. The next full pass retries the untouched hint.
  // The source and scanner must outlive the pending call.
  template <typename Fn>
    requires std::invocable<Fn&, const std::string&, const std::string&, uint32_t, uint64_t,
                 const std::string&, uint64_t> &&
             std::is_void_v<std::invoke_result_t<Fn&, const std::string&, const std::string&,
                 uint32_t, uint64_t, const std::string&, uint64_t>>
  kj::Promise<bool> scan(AlarmSource& source, Fn schedule, size_t maxPages = 1) {
    return scanImpl(source, std::move(schedule), maxPages);
  }

  // Bind source to this invocation's database-zero observation. Accept
  // synchronously checks the same opening, local SQL revision, owner and
  // cut, including when the uploaded commit did not change. A queued fire
  // must repeat that check at delivery. False or failure permits retry.
  // Reconcile only against a confirmed position via reconcileHints.
  kj::Promise<bool> fire(AlarmSource& source, ColdWake wake,
      std::function<uint64_t()> nowUnixMs, Accept accept) {
    KJ_REQUIRE(nowUnixMs != nullptr && accept != nullptr, "missing cold alarm callback");
    if (wake.shard != shard.number || wake.term != term || wake.tenant != registration.tenantId ||
        !objectOnShard(wake.object, shard, registration.shards) ||
        wake.dueUnixMs > nowUnixMs() || !current(source)) co_return false;

    auto sql = co_await source.readAlarm(wake.object, term);
    if (!current(source) || !source.cutAnswered(wake.object, term)) co_return false;
    if (!(co_await store.latestForWake(shard, term, source))) co_return false;

    const auto action = sql.dueUnixMs && *sql.dueUnixMs <= nowUnixMs() ? Action::FIRE : Action::NOT_DUE;
    if (!current(source) || !source.cutAnswered(wake.object, term)) co_return false;
    co_return accept(wake, sql, action);
  }

private:
  HintStore& store;
  state::NamespaceRegistration registration;
  Shard shard;
  Term term;
  NamespaceRevocations::Proof proof;
  WakeScanCursor cursor;
  bool scanning = false;

  kj::Promise<bool> scanImpl(AlarmSource& source, Schedule schedule, size_t maxPages) {
    KJ_REQUIRE(!scanning && schedule != nullptr && maxPages > 0, "invalid cold scan");
    scanning = true;
    KJ_DEFER(scanning = false);
    if (!current(source)) co_return true;
    // A cancelled LIST leaves the completed prefix and token history
    // in this scanner. The next tick resumes without copying the history.
    auto error = co_await scheduleHintPage(store, source, shard, term, registration.shards,
        cursor, maxPages, [&](const Object& object, uint64_t due) {
      if (current(source)) {
        schedule(object.namespaceId, object.objectId, shard.number, term.number, registration.tenantId, due);
      }
    });
    const bool done = cursor.done;
    if (done) cursor = {};
    KJ_IF_SOME(failure, error) {
      kj::throwFatalException(kj::mv(failure));
    }
    co_return done;
  }

  bool current(const AlarmSource& source) const {
    auto revoked = store.sharedRevocations();
    KJ_REQUIRE(revoked != nullptr && revoked == source.sharedRevocations(),
        "cold alarms require a shared revocation registry");
    return !store.namespaceDeleted(shard.namespaceId) &&
        revoked->valid(proof, shard, term) && source.stillOwner(shard, term);
  }
};

}  // namespace coworkerd::data
