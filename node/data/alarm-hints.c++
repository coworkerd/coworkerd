#include "alarm-hints.h"
#include "state/keys.h"

#include <kj/array.h>
#include <kj/debug.h>
#include <openssl/sha.h>

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace coworkerd::data {
namespace {

void validateReadTerm(Term term) {
  if (term.generation == 0 || term.number == 0) {
    throw std::invalid_argument("invalid alarm hint term");
  }
}

void validateWriteTerm(Term term) {
  if (term.generation != WRITE_GENERATION || term.number == 0) {
    throw std::invalid_argument("new 0.7 alarm writes require generation 1 and nonzero term");
  }
}

void validateShard(const Shard& shard) {
  (void)alarmsPrefix(shard);
}

void validateShardCount(uint32_t shardCount) {
  if (shardCount == 0) {
    throw std::invalid_argument("registered shardCount must be positive");
  }
}

void validateLeaseCallback(const std::function<bool()>& leaseValid) {
  if (!leaseValid) {
    throw std::invalid_argument("alarm operation requires a non-empty leaseValid callback");
  }
}

void requireSharedRevocations(const HintStore& store, const AlarmSource& source) {
  if (const auto storeRev = store.sharedRevocations()) {
    if (source.sharedRevocations().get() != storeRev.get()) {
      throw std::invalid_argument(
          "HintStore and AlarmSource must share the same NamespaceRevocations");
    }
  }
}

void validateObjectOnShard(const Shard& shard, const Object& object, uint32_t shardCount) {
  validateShardCount(shardCount);
  if (object.namespaceId != shard.namespaceId) {
    throw std::invalid_argument("object namespace does not match shard");
  }
  (void)alarmsPrefix(shard, object.objectId);
  if (shardOf(object.objectId, shardCount) != shard.number) {
    throw std::invalid_argument("object is not placed on shard");
  }
}

void validateWriteHint(const AlarmHint& hint, uint32_t shardCount) {
  validateWriteTerm(hint.term);
  (void)key(hint);
  validateObjectOnShard(hint.shard, Object{hint.shard.namespaceId, hint.objectId}, shardCount);
}

bool atOrBelowPosition(const AlarmHint& hint, Term ownerTerm, uint64_t ownerCommit) {
  return std::tie(hint.term, hint.commit) <= std::tie(ownerTerm, ownerCommit);
}

// A page with a repeated token must have no effects. Leave the previous
// history intact so a cancelled or failed visit can retry the same LIST.
void observeContinuation(ContinuationHistory& history, const char* context, const std::string& token) {
  if (token.empty()) return;
  std::array<unsigned char, SHA256_DIGEST_LENGTH> digest;
  KJ_REQUIRE(SHA256(reinterpret_cast<const unsigned char*>(token.data()), token.size(),
      digest.data()) == digest.data(), "SHA-256 failed");
  if (!history.insert(digest).second) {
    failStorage(std::string(context) + ": repeated continuation token");
  }
}

kj::Promise<void> createWorker(HintStore& store, const std::vector<AlarmHint>& hints,
    size_t& nextIndex, bool& failed, const std::function<bool()>& leaseValid) {
  while (!failed && nextIndex < hints.size()) {
    if (!leaseValid()) {
      failed = true;
      failStorage("lease expired before alarm hint create");
    }
    const auto hint = hints[nextIndex++];
    try {
      co_await store.createOnce(hint);
    } catch (...) {
      failed = true;
      throw;
    }
  }
}

class ObjectHintStore final: public HintStore {
public:
  ObjectHintStore(ObjectStore& store, const std::string& namespaceId, std::string formatBody,
      std::function<bool()> leaseValid, uint32_t shardCount, std::shared_ptr<NamespaceRevocations> revocations)
      : store(store),
        formatBody(std::move(formatBody)),
        leaseValid(std::move(leaseValid)),
        shardCount(shardCount),
        revocations(std::move(revocations)), namespaceId(namespaceId),
        observation(this->revocations->watch(namespaceId)) {
    if (this->formatBody.empty()) {
      throw std::invalid_argument("alarm hint format body must not be empty");
    }
    validateLeaseCallback(this->leaseValid);
    validateShardCount(this->shardCount);
  }

  kj::Promise<void> createOnce(AlarmHint hint) override {
    requireNamespace(hint.shard);
    validateWriteHint(hint, shardCount);
    const auto hintKey = key(hint);
    requireLease("create alarm hint");
    if (revocations->isNamespaceDeleted(hint.shard.namespaceId)) {
      failStorage("namespace deletion observed; refusing hint write");
    }
    CreateResult result{};
    kj::Maybe<kj::Exception> failure;
    try {
      // Single-attempt conditional PUT (If-None-Match: *) via ObjectStore::createOnce
      // (#581): never replays PUT internally without renewing lease authority.
      result = co_await store.createOnce(hintKey, formatBody);
    } catch (...) {
      failure = kj::getCaughtExceptionAsKj();
    }
    KJ_IF_SOME(original, failure) {
      if (isWriteOutcomeUnknown(original)) {
        bool present = false;
        try {
          present = co_await store.exists(hintKey);
        } catch (...) {
          kj::throwFatalException(kj::mv(original));
        }
        if (present) co_return;
      }
      kj::throwFatalException(kj::mv(original));
    }

    if (result.created || result.status == 412) co_return;
    if (result.status == 409 && co_await store.exists(hintKey)) co_return;
    failStorage("alarm hint create did not establish key: " + hintKey);
  }

  kj::Promise<ObjectListingPage> list(Shard shard, std::string continuation) override {
    requireNamespace(shard);
    co_return co_await store.listPage(alarmsPrefix(shard), 1000, std::move(continuation));
  }

  kj::Promise<ObjectListingPage> listObject(Shard shard, std::string objectId,
      std::string continuation) override {
    requireNamespace(shard);
    validateObjectOnShard(shard, Object{shard.namespaceId, objectId}, shardCount);
    co_return co_await store.listPage(alarmsPrefix(shard, objectId), 1000, std::move(continuation));
  }

  kj::Promise<bool> latest(Shard shard, Term term) override {
    co_return co_await checkLatest(std::move(shard), term, /*revokeIfOwnTermAbsent=*/true);
  }

  kj::Promise<bool> probeCandidateLatest(Shard shard, Term term) override {
    co_return co_await checkLatest(std::move(shard), term, /*revokeIfOwnTermAbsent=*/false);
  }

  kj::Promise<bool> latestForWake(Shard shard, Term term, AlarmSource& observer) override {
    return checkLatest(std::move(shard), term, true, &observer);
  }

  kj::Promise<bool> checkLatest(Shard shard, Term term, bool revokeIfOwnTermAbsent,
      AlarmSource* observer = nullptr) {
    requireNamespace(shard);
    validateShard(shard);
    validateReadTerm(term);
    // Nodes can read namespace marks but cannot list namespaces. GET gives
    // the missing-key evidence that a bare HEAD 404 cannot provide here.
    auto mark = co_await store.get(state::key(state::NamespaceKey{shard.namespaceId, true}));
    if (mark.status == 200) {
      loseAuthority(shard, term, true, observer);
      co_return false;
    }
    requireStorage(mark.status == 404 && objectErrorCode(mark.bytes) == "NoSuchKey",
        "could not verify namespace deletion mark");
    const auto ownKey = key(EpochKey{shard, term.number, EpochKey::TERM});
    if (!co_await store.exists(ownKey)) {
      // Section 10: for an acquired term (`latest()`), a missing term file is
      // equivalent to finding a newer term and must revoke `term` immediately
      // on the shared registry so paused dispatches stop. Candidate probes
      // (`probeCandidateLatest()`) return false without revoking the uncreated term.
      if (revokeIfOwnTermAbsent) {
        loseAuthority(shard, term, false, observer);
      }
      co_return false;
    }

    const auto prefix = epochsPrefix(shard);
    std::string token;
    std::string startAfter = ownKey;
    ContinuationHistory guard;
    while (true) {
      auto page = co_await store.listPage(prefix, 1000, token, "", startAfter);
      // Validate continuation progress BEFORE returning false on a higher epoch
      // on this page so a repeating-token storage fault is never masked (§12).
      observeContinuation(guard, "shard epoch listing", page.nextToken);
      for (const auto& entry : page.objects) {
        const auto parsed = parseKey(entry.key);
        if (!parsed) continue;
        if (const auto* epoch = std::get_if<EpochKey>(&*parsed)) {
          if (epoch->shard == shard && epoch->number > term.number) {
            loseAuthority(shard, term, false, observer);
            co_return false;
          }
        }
      }
      if (page.nextToken.empty()) break;
      token = std::move(page.nextToken);
      startAfter.clear();
    }
    co_return true;
  }

  kj::Promise<void> remove(AlarmHint hint) override {
    requireNamespace(hint.shard);
    validateReadTerm(hint.term);
    validateObjectOnShard(hint.shard, Object{hint.shard.namespaceId, hint.objectId}, shardCount);
    const auto hintKey = key(hint);
    requireLease("remove alarm hint");
    if (revocations->isNamespaceDeleted(hint.shard.namespaceId)) {
      failStorage("namespace deletion observed; refusing hint delete");
    }
    (void)co_await store.remove(hintKey);
  }

  bool namespaceDeleted(const std::string& namespaceId) const override {
    return revocations->isNamespaceDeleted(namespaceId);
  }

  std::shared_ptr<NamespaceRevocations> sharedRevocations() const override {
    return revocations;
  }

private:
  void requireLease(const char* action) const {
    if (!leaseValid()) {
      failStorage(std::string("lease expired before ") + action);
    }
  }

  ObjectStore& store;
  std::string formatBody;
  std::function<bool()> leaseValid;
  uint32_t shardCount;
  std::shared_ptr<NamespaceRevocations> revocations;
  std::string namespaceId;
  NamespaceRevocations::Proof observation;
  void requireNamespace(const Shard& shard) const {
    if (namespaceId != shard.namespaceId) throw std::invalid_argument("foreign hint namespace");
  }
};

class ObjectLocatorStore final: public LocatorStore {
public:
  ObjectLocatorStore(ObjectStore& store, std::function<bool()> leaseValid)
      : store(store), leaseValid(std::move(leaseValid)) {
    validateLeaseCallback(this->leaseValid);
  }

  kj::Promise<void> createLocator(AlarmLocator locator) override {
    if (!leaseValid()) {
      failStorage("lease expired before alarm locator write");
    }
    const auto locKey = key(locator);
    // alarm-wake/by-owner/* grants only List and Write (no GET/HEAD).
    // ObjectStore::put on a non-content key is strictly single-attempt (never
    // retries on 503 or transport failure, never issues GET/HEAD). On an
    // ambiguous write failure, confirm presence by continuation-following exact listing.
    kj::Maybe<kj::Exception> failure;
    try {
      (void)co_await store.put(locKey, "");
      co_return;
    } catch (...) {
      failure = kj::getCaughtExceptionAsKj();
    }
    KJ_IF_SOME(original, failure) {
      const auto desc = describeObjectCreateFailure(original);
      const bool ambiguous = isWriteOutcomeUnknown(original) || desc.status == 0 ||
          desc.status == 500 || desc.status == 502 || desc.status == 503 || desc.status == 504;
      if (ambiguous) {
        bool present = false;
        try {
          present = co_await exactListed(locKey);
        } catch (...) {
          kj::throwFatalException(kj::mv(original));
        }
        if (present) co_return;
      }
      kj::throwFatalException(kj::mv(original));
    }
  }

  kj::Promise<ObjectListingPage> listLocators(std::string prefix, std::string continuation,
      std::string delimiter) override {
    co_return co_await store.listPage(std::move(prefix), 1000, std::move(continuation),
        std::move(delimiter));
  }

  kj::Promise<bool> locatorPresent(AlarmLocator locator) override {
    co_return co_await exactListed(key(locator));
  }

  kj::Promise<void> removeLocator(AlarmLocator locator) override {
    if (!leaseValid()) {
      failStorage("lease expired before alarm locator remove");
    }
    (void)co_await store.remove(key(locator));
  }

private:
  // Follows continuation tokens across empty pages so sparse listings never
  // falsely report a persisted locator as absent (§12).
  kj::Promise<bool> exactListed(std::string exactKey) {
    std::string token;
    ContinuationHistory guard;
    while (true) {
      auto page = co_await store.listPage(exactKey, 1, token);
      observeContinuation(guard, "alarm locator exact listing", page.nextToken);
      for (const auto& entry : page.objects) {
        if (entry.key == exactKey) co_return true;
      }
      if (page.nextToken.empty()) break;
      token = std::move(page.nextToken);
    }
    co_return false;
  }

  ObjectStore& store;
  std::function<bool()> leaseValid;
};

// Returns false when shard-wide authority is lost (namespaceDeleted, !stillOwner,
// or store.latest() returned false due to superseding term or namespace deletion).
// Streams per-object pages in bounded O(1 page) memory rather than buffering
// all deletions for an object across pages (§11).
kj::Promise<bool> reconcileHintsImpl(HintStore& store, AlarmSource& source, Shard shard,
    Object object, Term term, AlarmState state, uint32_t shardCount) {
  validateShard(shard);
  validateWriteTerm(term);
  validateObjectOnShard(shard, object, shardCount);
  requireSharedRevocations(store, source);

  if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
    co_return false;
  }
  if (!source.cutAnswered(object, term)) co_return true;
  // Never delete protection at `state.commit` while unuploaded local commits
  // (such as an unuploaded cancellation or a just-fired alarm commit) wait for upload (§11).
  if (state.unuploadedLocalCommits) co_return true;

  const std::optional<AlarmHint> exactHint = state.dueUnixMs
      ? std::optional<AlarmHint>(AlarmHint{shard, object.objectId, term, state.commit, *state.dueUnixMs})
      : std::nullopt;

  bool exactSeen = false;
  bool exactEnsured = false;
  bool latestConfirmed = false;
  std::string continuation;
  ContinuationHistory guard;
  std::vector<AlarmHint> pageDeletes;

  while (true) {
    if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
      co_return false;
    }
    if (!source.cutAnswered(object, term)) co_return true;

    auto page = co_await store.listObject(shard, object.objectId, continuation);
    observeContinuation(guard, "alarm hint object listing", page.nextToken);
    if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
      co_return false;
    }
    if (!source.cutAnswered(object, term)) co_return true;

    pageDeletes.clear();
    for (const auto& entry : page.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;
      const auto* hint = std::get_if<AlarmHint>(&*parsed);
      if (!hint || hint->shard != shard || hint->objectId != object.objectId) continue;

      if (exactHint && *hint == *exactHint) {
        exactSeen = true;
      } else if (atOrBelowPosition(*hint, term, state.commit)) {
        pageDeletes.push_back(*hint);
      }
      // Leave hints strictly above (term, state.commit) — including later generations — alone.
    }

    if (!pageDeletes.empty()) {
      // Step 1: Ensure the exact hint at (term, state.commit, dueUnixMs) exists
      // in the bucket BEFORE deleting any obsolete hint on this page or later pages.
      if (exactHint && !exactEnsured && !exactSeen) {
        if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
          co_return false;
        }
        if (!source.cutAnswered(object, term)) co_return true;
        co_await store.createOnce(*exactHint);
        exactEnsured = true;
        if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
          co_return false;
        }
        if (!source.cutAnswered(object, term)) co_return true;
      }

      // Step 2: Confirm in the bucket that this term is still the shard's latest
      // (and the namespace is not marked deleted). Share any negative result
      // with `source.noteAuthorityLost` so future scans/dispatches stop too (§10).
      if (!latestConfirmed) {
        if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
          co_return false;
        }
        if (!source.cutAnswered(object, term)) co_return true;
        if (!co_await store.latest(shard, term)) {
          if (const auto rev = store.sharedRevocations()) {
            rev->revokeTerm(shard, term);
          }
          source.noteAuthorityLost(shard, term, store.namespaceDeleted(shard.namespaceId));
          co_return false;
        }
        latestConfirmed = true;
      }

      // Step 3: Delete only this page's obsolete hints at or below (term, state.commit),
      // rechecking lease/cut authority before every single mutation.
      for (const auto& candidate : pageDeletes) {
        if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
          co_return false;
        }
        if (!source.cutAnswered(object, term)) co_return true;
        co_await store.remove(candidate);
      }
    }

    if (page.nextToken.empty()) break;
    continuation = std::move(page.nextToken);
  }

  // If no obsolete hints existed to delete, still ensure exactHint if absent.
  if (exactHint && !exactEnsured && !exactSeen) {
    if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
      co_return false;
    }
    if (!source.cutAnswered(object, term)) co_return true;
    co_await store.createOnce(*exactHint);
  }

  co_return true;
}

struct WakeDueContext {
  HintStore& store;
  AlarmSource& source;
  const Shard& shard;
  Term term;
  uint64_t nowUnixMs;
  uint32_t shardCount;
  const ScheduleHint* schedule;
  bool stopShard = false;
  kj::Maybe<kj::Exception> firstError;

  // Scheduling is synchronous. Never suspend with the cycle history
  // advanced but the token or split object still on the preceding page.
  void scheduleNow(std::string objectId, uint64_t minDue) {
    if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
      stopShard = true;
      return;
    }
    try {
      (*schedule)(Object{shard.namespaceId, std::move(objectId)}, minDue);
    } catch (...) {
      if (firstError == kj::none) firstError = kj::getCaughtExceptionAsKj();
      stopShard = store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term);
    }
  }
};

kj::Promise<void> processDueObject(WakeDueContext& ctx, std::string objectId, uint64_t minDue) {
  if (ctx.stopShard || minDue > ctx.nowUnixMs) co_return;
  if (ctx.store.namespaceDeleted(ctx.shard.namespaceId) ||
      !ctx.source.stillOwner(ctx.shard, ctx.term)) {
    ctx.stopShard = true;
    co_return;
  }

  const Object object{ctx.shard.namespaceId, std::move(objectId)};
  std::optional<AlarmState> state;
  try {
    state = co_await ctx.source.readAlarm(object, ctx.term);
  } catch (...) {
    // A failed open leaves every hint untouched for retry.
    if (ctx.firstError == kj::none) ctx.firstError = kj::getCaughtExceptionAsKj();
    if (ctx.store.namespaceDeleted(ctx.shard.namespaceId) ||
        !ctx.source.stillOwner(ctx.shard, ctx.term)) {
      ctx.stopShard = true;
    }
    co_return;
  }

  if (ctx.store.namespaceDeleted(ctx.shard.namespaceId) ||
      !ctx.source.stillOwner(ctx.shard, ctx.term)) {
    ctx.stopShard = true;
    co_return;
  }
  if (ctx.source.cutAnswered(object, ctx.term)) {
    try {
      const bool stillLatest = co_await reconcileHintsImpl(
          ctx.store, ctx.source, ctx.shard, object, ctx.term, *state, ctx.shardCount);
      if (!stillLatest) {
        // Namespace deletion or superseding term observed: stop all shard work (§10).
        ctx.stopShard = true;
      }
    } catch (...) {
      if (ctx.firstError == kj::none) ctx.firstError = kj::getCaughtExceptionAsKj();
      if (ctx.store.namespaceDeleted(ctx.shard.namespaceId) ||
          !ctx.source.stillOwner(ctx.shard, ctx.term)) {
        ctx.stopShard = true;
      }
    }
  }
}

kj::Promise<void> wakeDuePageImpl(HintStore& store, AlarmSource& source, Shard shard,
    Term term, uint64_t nowUnixMs, uint32_t shardCount, WakeScanCursor& cursor, size_t maxPages,
    kj::Maybe<kj::Exception>& sharedError, const ScheduleHint* schedule, bool resumable) {
  validateShard(shard);
  validateWriteTerm(term);
  validateShardCount(shardCount);
  requireSharedRevocations(store, source);
  if (maxPages == 0) {
    throw std::invalid_argument("wakeDuePage maxPages must be positive");
  }
  if (cursor.done) co_return;
  WakeDueContext ctx{store, source, shard, term, nowUnixMs, shardCount, schedule};
  auto& currentObject = cursor.pendingObjectId;
  auto& currentMinDue = cursor.pendingMinDueUnixMs;
  auto& continuation = cursor.continuation;
  if (cursor.history.empty() && !continuation.empty()) {
    observeContinuation(cursor.history, "alarm hint listing", continuation);
  }
  size_t pagesScanned = 0;

  while (!ctx.stopShard) {
    if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
      ctx.stopShard = true;
      break;
    }
    ObjectListingPage page;
    try {
      page = co_await store.list(shard, cursor.probeFirst ? std::string{} : continuation);
    } catch (const kj::Exception& error) {
      if (!resumable || continuation.empty()) throw;
      // A failed probe goes back to the saved token. Lost replies (even
      // after 2xx headers) must retry the current token, which may already
      // belong to a new pass started during this visit.
      const auto status = describeObjectCreateFailure(error).status;
      cursor.probeFirst = !cursor.probeFirst && status != 0 && (status < 200 || status >= 300);
      auto failure = kj::getCaughtExceptionAsKj();
      KJ_IF_SOME(prior, ctx.firstError) {
        failure.wrapContext(__FILE__, __LINE__, kj::str("earlier alarm failure: ", prior.getDescription()));
      }
      sharedError = kj::mv(failure);
      co_return;
    }
    if (cursor.probeFirst) {
      cursor.probeFirst = false;
      if (cursor.resumePast) {
        using Budget = WakeScanCursor::RetryBudget;
        cursor.retryBudget = cursor.retryBudget == Budget::NORMAL
            ? Budget::INTERRUPTED_ONCE : Budget::FINISH_PASS;
      }
      cursor.resumePast = std::exchange(cursor.lastName, {});
      currentObject.reset();
      currentMinDue = 0;
      cursor.history.clear();
    }
    observeContinuation(cursor.history, "alarm hint listing", page.nextToken);
    ++pagesScanned;
    if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, term)) {
      ctx.stopShard = true;
      break;
    }

    for (const auto& entry : page.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;  // Skip unknown names below alarms/.
      const auto* hint = std::get_if<AlarmHint>(&*parsed);
      if (!hint || hint->shard != shard) continue;
      if (!objectOnShard(Object{shard.namespaceId, hint->objectId}, shard, shardCount)) continue;

      if (!currentObject) {
        currentObject = hint->objectId;
        currentMinDue = hint->dueUnixMs;
      } else if (*currentObject == hint->objectId) {
        currentMinDue = std::min(currentMinDue, hint->dueUnixMs);
      } else {
        auto finishedObj = std::move(*currentObject);
        const uint64_t finishedDue = currentMinDue;
        currentObject = hint->objectId;
        currentMinDue = hint->dueUnixMs;
        if (schedule) ctx.scheduleNow(std::move(finishedObj), finishedDue);
        else co_await processDueObject(ctx, std::move(finishedObj), finishedDue);
        if (ctx.stopShard) break;
      }
    }

    if (ctx.stopShard) break;
    if (page.nextToken.empty()) {
      continuation.clear();
      break;
    }
    continuation = std::move(page.nextToken);
    if (!page.objects.empty()) {
      cursor.lastName = page.objects.back().key;
      if (cursor.resumePast && cursor.lastName > *cursor.resumePast) cursor.resumePast.reset();
    }
    // Outside catch-up, report an object failure before another LIST.
    // During catch-up, even a persistently failing object cannot stop
    // every restart on the same page.
    if (!cursor.resumePast && cursor.retryBudget != WakeScanCursor::RetryBudget::FINISH_PASS &&
        (pagesScanned >= maxPages || (resumable && ctx.firstError != kj::none))) {
      KJ_IF_SOME(err, ctx.firstError) {
        if (sharedError == kj::none) sharedError = kj::mv(err);
      }
      co_return;
    }
  }

  if (!ctx.stopShard && currentObject) {
    if (schedule) ctx.scheduleNow(std::move(*currentObject), currentMinDue);
    else co_await processDueObject(ctx, std::move(*currentObject), currentMinDue);
  }

  KJ_IF_SOME(err, ctx.firstError) {
    if (sharedError == kj::none) sharedError = kj::mv(err);
  }
  cursor = {};
  cursor.done = true;
}

}  // namespace

// One entry per observed namespace and exact term, including registrations
// in transit between CONTROL and LOG. Only tickets retain entries. A missing
// entry never proves authority.
struct NamespaceRevocations::Records {
  struct Entry {
    size_t users = 0, holders = 0;
    bool revoked = false;
  };
  using Key = std::tuple<std::string, uint32_t, Term>;
  std::map<Key, std::shared_ptr<Entry>> live;
  std::mutex mutex;

  void cancel(const Key& key) {
    std::lock_guard lock(mutex);
    auto it = live.find(key);
    if (it == live.end()) return;
    it->second->revoked = true;
    // Late completions carry the cancelled entry themselves. A fresh
    // acquisition can never turn that proof back into a valid one.
    if (!it->second->holders) live.erase(it);
  }

  bool revoked(const Key& key) const {
    auto it = live.find(key);
    return it != live.end() && it->second->revoked;
  }
};

class NamespaceRevocations::Ticket {
public:
  Ticket(std::shared_ptr<Records> records, Records::Key key, Proof parent, bool holder)
      : records(std::move(records)), key(std::move(key)), parent(std::move(parent)), holder(holder) {
    std::lock_guard lock(this->records->mutex);
    auto& live = this->records->live;
    auto it = live.find(this->key);
    if (it == live.end()) it = live.emplace(this->key, std::make_shared<Records::Entry>()).first;
    entry = it->second;
    ++entry->users;
    if (holder) ++entry->holders;
  }
  ~Ticket() {
    std::lock_guard lock(records->mutex);
    if (holder) --entry->holders;
    if (!--entry->users || (entry->revoked && !entry->holders)) {
      auto it = records->live.find(key);
      if (it != records->live.end() && it->second == entry) records->live.erase(it);
    }
  }
  KJ_DISALLOW_COPY_AND_MOVE(Ticket);
  const std::shared_ptr<Records> records;
  const Records::Key key;
  const Proof parent;
  const bool holder;
  std::shared_ptr<Records::Entry> entry;
};

NamespaceRevocations::NamespaceRevocations(): records(std::make_shared<Records>()) {}

NamespaceRevocations::Proof NamespaceRevocations::watch(const std::string& id) {
  return std::make_shared<Ticket>(records, Records::Key{id, 0, Term{}}, nullptr, true);
}

NamespaceRevocations::Proof NamespaceRevocations::begin(const Shard& shard, Term term) {
  if (!term.number || !term.generation) return {};
  return std::make_shared<Ticket>(records, Records::Key{shard.namespaceId, shard.number, term},
      watch(shard.namespaceId), false);
}

NamespaceRevocations::Proof NamespaceRevocations::hold(const Shard& shard, Term term) {
  validateReadTerm(term);
  return std::make_shared<Ticket>(records, Records::Key{shard.namespaceId, shard.number, term},
      watch(shard.namespaceId), true);
}

bool NamespaceRevocations::valid(const Proof& proof, const Shard& shard, Term term) const {
  std::lock_guard lock(records->mutex);
  return proof && proof->records == records && proof->parent &&
      proof->key == Records::Key{shard.namespaceId, shard.number, term} &&
      !proof->entry->revoked && !proof->parent->entry->revoked;
}

size_t NamespaceRevocations::tracked() const {
  std::lock_guard lock(records->mutex);
  return records->live.size();
}

void NamespaceRevocations::revokeNamespaceDeleted(const std::string& id) {
  KJ_REQUIRE(std::this_thread::get_id() == control, "namespace deletion must run on CONTROL");
  records->cancel({id, 0, Term{}});
  if (deleted) deleted(id);
}

void NamespaceRevocations::revokeTerm(const Shard& shard, Term term) {
  records->cancel({shard.namespaceId, shard.number, term});
}

bool NamespaceRevocations::isNamespaceDeleted(const std::string& id) const {
  std::lock_guard lock(records->mutex);
  return records->revoked({id, 0, Term{}});
}

bool NamespaceRevocations::isRevoked(const Shard& shard, Term term) const {
  std::lock_guard lock(records->mutex);
  return records->revoked({shard.namespaceId, 0, Term{}}) ||
      records->revoked({shard.namespaceId, shard.number, term});
}

kj::Promise<bool> HintStore::latestForWake(Shard, Term, AlarmSource&) {
  KJ_FAIL_REQUIRE("missing cold wake authority observer");
}

void HintStore::loseAuthority(const Shard& shard, Term term, bool deleted, AlarmSource* observer) {
  auto registry = sharedRevocations();
  KJ_REQUIRE(registry != nullptr, "missing hint revocation registry");
  if (deleted) registry->revokeNamespaceDeleted(shard.namespaceId);
  else registry->revokeTerm(shard, term);
  if (observer) observer->noteAuthorityLost(shard, term, deleted);
}

kj::Promise<bool> HintStore::probeCandidateLatest(Shard shard, Term term) {
  return latest(std::move(shard), term);
}

kj::Promise<ObjectListingPage> HintStore::listObject(Shard shard, std::string,
    std::string continuation) {
  return list(std::move(shard), std::move(continuation));
}

bool HintStore::namespaceDeleted(const std::string&) const { return false; }

std::shared_ptr<NamespaceRevocations> HintStore::sharedRevocations() const { return nullptr; }

std::shared_ptr<NamespaceRevocations> AlarmSource::sharedRevocations() const { return nullptr; }

bool objectOnShard(const Object& object, const Shard& shard, uint32_t shardCount) {
  if (object.namespaceId != shard.namespaceId || shardCount == 0) return false;
  try {
    return shardOf(object.objectId, shardCount) == shard.number;
  } catch (const std::invalid_argument&) {
    return false;
  }
}

std::unique_ptr<HintStore> NamespaceRevocations::makeHintStore(ObjectStore& store,
    const std::string& namespaceId, std::string formatBody,
    std::function<bool()> leaseValid, uint32_t shardCount) {
  return std::make_unique<ObjectHintStore>(store, namespaceId, std::move(formatBody), std::move(leaseValid),
      shardCount, shared_from_this());
}

kj::Promise<void> publishHint(HintStore& store, AlarmHint hint, uint32_t shardCount,
    std::function<bool()> leaseValid) {
  validateWriteHint(hint, shardCount);
  validateLeaseCallback(leaseValid);
  if (!leaseValid()) {
    failStorage("lease expired before alarm hint publish");
  }
  co_await store.createOnce(std::move(hint));
}

kj::Promise<bool> publishOwnerHint(HintStore& store, const AlarmSource& source, AlarmHint hint,
    uint32_t shardCount) {
  validateWriteHint(hint, shardCount);
  requireSharedRevocations(store, source);
  if (store.namespaceDeleted(hint.shard.namespaceId) ||
      !source.stillOwner(hint.shard, hint.term)) {
    co_return false;
  }
  co_await store.createOnce(hint);
  co_return !store.namespaceDeleted(hint.shard.namespaceId) &&
      source.stillOwner(hint.shard, hint.term);
}

kj::Promise<void> publishPartnerHint(HintStore& store, Shard shard, Database database,
    Term recordsTerm, uint64_t lastCommit, uint32_t shardCount, std::function<bool()> leaseValid) {
  validateShard(shard);
  validateWriteTerm(recordsTerm);
  validateShardCount(shardCount);
  validateLeaseCallback(leaseValid);
  if (database.number != 0) co_return;
  validateObjectOnShard(shard, database.object, shardCount);
  co_await publishHint(store,
      AlarmHint{std::move(shard), std::move(database.object.objectId), recordsTerm, lastCommit, 0},
      shardCount, std::move(leaseValid));
}

kj::Promise<bool> publishHintsBeforeUpload(HintStore& store, const AlarmSource& source,
    Shard shard, Database database, Term ownerTerm, uint64_t fileEndCommit,
    std::function<uint64_t()> publishedThrough,
    std::vector<AlarmCommit> alarmSets, uint32_t shardCount) {
  validateShard(shard);
  validateWriteTerm(ownerTerm);
  validateShardCount(shardCount);
  requireSharedRevocations(store, source);
  if (!publishedThrough) {
    throw std::invalid_argument("publishHintsBeforeUpload requires a non-empty publishedThrough callback");
  }
  if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, ownerTerm)) {
    co_return false;
  }
  if (database.number != 0) co_return true;
  validateObjectOnShard(shard, database.object, shardCount);

  // Refresh live `publishedThrough()` right before EVERY individual hint create
  // so commits covered and reconciled concurrently (e.g., by a partner upload
  // and subsequent cancellation reconciliation) are never freshly created after
  // retirement (§11).
  const std::string objectId = database.object.objectId;
  std::set<std::tuple<uint32_t, uint64_t, uint64_t, uint64_t>> published;
  for (const auto& set : alarmSets) {
    if (set.commit > fileEndCommit) continue;
    validateWriteTerm(set.term);
    if (set.term > ownerTerm) {
      throw std::invalid_argument("alarm commit term exceeds owner term");
    }
    const auto identity = std::make_tuple(set.term.generation, set.term.number, set.commit, set.dueUnixMs);
    if (!published.insert(identity).second) continue;
    if (store.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, ownerTerm)) {
      co_return false;
    }
    // Refresh live coverage right before issuing each createOnce (§11).
    if (set.commit <= publishedThrough()) continue;
    co_await store.createOnce(AlarmHint{shard, objectId, set.term, set.commit, set.dueUnixMs});
  }

  co_return !store.namespaceDeleted(shard.namespaceId) && source.stillOwner(shard, ownerTerm);
}

kj::Promise<void> markDue(HintStore& store, Shard shard, Term successor,
    std::vector<Database> page, uint32_t shardCount, std::function<bool()> leaseValid,
    size_t maxInFlight) {
  validateShard(shard);
  validateWriteTerm(successor);
  validateShardCount(shardCount);
  validateLeaseCallback(leaseValid);

  std::set<std::string> seenObjects;
  std::vector<AlarmHint> hints;
  hints.reserve(page.size());
  for (const auto& db : page) {
    if (db.number != 0) continue;  // Facet databases hold no alarms.
    validateObjectOnShard(shard, db.object, shardCount);
    if (!seenObjects.insert(db.object.objectId).second) continue;
    hints.push_back(AlarmHint{shard, db.object.objectId, successor, /*commit=*/0, /*dueUnixMs=*/0});
  }
  if (hints.empty()) co_return;

  const size_t workers = std::min(std::max<size_t>(1, maxInFlight), hints.size());
  size_t nextIndex = 0;
  bool failed = false;
  auto builder = kj::heapArrayBuilder<kj::Promise<void>>(workers);
  for (size_t i = 0; i < workers; ++i) {
    builder.add(createWorker(store, hints, nextIndex, failed, leaseValid));
  }
  co_await kj::joinPromisesFailFast(builder.finish());
}

kj::Promise<WakePageResult> wakeDuePage(HintStore& store, AlarmSource& source, Shard shard,
    Term term, uint64_t nowUnixMs, uint32_t shardCount, WakeScanCursor cursor, size_t maxPages) {
  kj::Maybe<kj::Exception> error;
  co_await wakeDuePageImpl(store, source, std::move(shard), term, nowUnixMs,
      shardCount, cursor, maxPages, error, nullptr, true);
  co_return WakePageResult{std::move(cursor), kj::mv(error)};
}

kj::Promise<kj::Maybe<kj::Exception>> scheduleHintPage(HintStore& store, AlarmSource& source, Shard shard,
    Term term, uint32_t shardCount, WakeScanCursor& cursor, size_t maxPages, ScheduleHint schedule) {
  KJ_REQUIRE(schedule != nullptr, "missing cold alarm scheduler");
  kj::Maybe<kj::Exception> error;
  co_await wakeDuePageImpl(store, source, std::move(shard), term, 0,
      shardCount, cursor, maxPages, error, &schedule, true);
  co_return kj::mv(error);
}

kj::Promise<void> wakeDue(HintStore& store, AlarmSource& source, Shard shard, Term term,
    uint64_t nowUnixMs, uint32_t shardCount) {
  kj::Maybe<kj::Exception> firstError;
  WakeScanCursor cursor{};
  while (!cursor.done) {
    co_await wakeDuePageImpl(store, source, shard, term, nowUnixMs, shardCount,
        cursor, DEFAULT_WAKE_SCAN_PAGE_BUDGET, firstError, nullptr, false);
  }
  // Always propagate a saved storage error even if ownership later changed.
  KJ_IF_SOME(error, firstError) {
    kj::throwFatalException(kj::mv(error));
  }
}

kj::Promise<void> reconcileHints(HintStore& store, AlarmSource& source, Shard shard, Object object,
    Term term, AlarmState state, uint32_t shardCount) {
  (void)co_await reconcileHintsImpl(store, source, std::move(shard), std::move(object), term,
      state, shardCount);
}

kj::Promise<std::optional<std::string>> resolveAlarmTenant(TenantResolver& resolver,
    std::string namespaceId) {
  (void)namespacePrefix(namespaceId);
  if (auto loaded = resolver.loadedTenant(namespaceId)) co_return loaded;
  auto reg = co_await resolver.resolveRegistration(std::move(namespaceId));
  if (!reg || reg->tenantId.empty()) co_return std::nullopt;
  co_return std::move(reg->tenantId);
}

std::unique_ptr<LocatorStore> makeLocatorStore(ObjectStore& store, std::function<bool()> leaseValid) {
  return std::make_unique<ObjectLocatorStore>(store, std::move(leaseValid));
}

kj::Promise<bool> publishLocator(LocatorStore& locStore, HintStore& hintStore,
    AlarmSource& source, AlarmLocator locator,
    std::function<kj::Promise<std::optional<TermOwner>>(Shard, Term)> readTermOwner) {
  (void)key(locator);
  if (!readTermOwner) {
    throw std::invalid_argument("publishLocator requires readTermOwner callback");
  }
  const Term term{WRITE_GENERATION, locator.shardEpoch};
  validateWriteTerm(term);
  requireSharedRevocations(hintStore, source);
  if (hintStore.namespaceDeleted(locator.shard.namespaceId) ||
      !source.stillOwner(locator.shard, term)) {
    co_return false;
  }
  if (!co_await hintStore.latest(locator.shard, term)) {
    if (const auto rev = hintStore.sharedRevocations()) {
      rev->revokeTerm(locator.shard, term);
    }
    source.noteAuthorityLost(locator.shard, term, hintStore.namespaceDeleted(locator.shard.namespaceId));
    co_return false;
  }
  if (!source.stillOwner(locator.shard, term)) co_return false;

  // Bind locator publication strictly to the winning owner recorded for `term` (§11).
  const auto winningOwner = co_await readTermOwner(locator.shard, term);
  if (!winningOwner ||
      winningOwner->nodeId != locator.nodeId ||
      winningOwner->memberEpoch != locator.memberEpoch) {
    co_return false;
  }
  if (!source.stillOwner(locator.shard, term)) co_return false;

  co_await locStore.createLocator(locator);
  co_return !hintStore.namespaceDeleted(locator.shard.namespaceId) &&
      source.stillOwner(locator.shard, term);
}

kj::Promise<void> discoverLostOwnerLocatorsImpl(LocatorStore& store,
    std::function<bool(const std::string& nodeId, uint64_t memberEpoch)> shouldScanOwner,
    std::function<void(AlarmLocator)> scheduleTakeover) {
  if (!shouldScanOwner || !scheduleTakeover) {
    throw std::invalid_argument("discoverLostOwnerLocators requires non-empty callbacks");
  }
  const std::string root = alarmWakePrefix();
  std::string rootToken;
  ContinuationHistory rootGuard;
  kj::Maybe<kj::Exception> firstError;

  auto dispatchCandidate = [&](const AlarmLocator& locator) {
    if (!shouldScanOwner(locator.nodeId, locator.memberEpoch)) return;
    try {
      // Schedule takeover independently without awaiting it so a shard waiting
      // on a missing partner (§6.3) never blocks discovering later locators.
      scheduleTakeover(locator);
    } catch (...) {
      if (firstError == kj::none) firstError = kj::getCaughtExceptionAsKj();
    }
  };

  while (true) {
    auto rootPage = co_await store.listLocators(root, rootToken, "/");
    observeContinuation(rootGuard, "alarm locator owner listing", rootPage.nextToken);

    // Handle any direct objects if a fake ignores delimiter and returns flat keys.
    for (const auto& entry : rootPage.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;
      if (const auto* locator = std::get_if<AlarmLocator>(&*parsed)) {
        dispatchCandidate(*locator);
      }
    }

    // Isolate each owner prefix scan so a failing live or broken owner's epoch
    // listing never blocks discovery of other owners on the same root page (§§6.2, 11).
    for (const auto& ownerPrefix : rootPage.commonPrefixes) {
      auto nodeId = parseAlarmOwnerPrefix(ownerPrefix);
      if (!nodeId) continue;

      try {
        std::string epochToken;
        ContinuationHistory epochGuard;
        while (true) {
          auto epochPage = co_await store.listLocators(ownerPrefix, epochToken, "/");
          observeContinuation(epochGuard, "alarm locator epoch listing", epochPage.nextToken);

          for (const auto& entry : epochPage.objects) {
            const auto parsed = parseKey(entry.key);
            if (!parsed) continue;
            if (const auto* locator = std::get_if<AlarmLocator>(&*parsed)) {
              dispatchCandidate(*locator);
            }
          }

          for (const auto& epochPrefix : epochPage.commonPrefixes) {
            auto epoch = parseAlarmEpochPrefix(epochPrefix, *nodeId);
            if (!epoch || !shouldScanOwner(*nodeId, *epoch)) continue;

            // Isolate each epoch's locator listing and schedule every candidate
            // independently BEFORE fetching the next page.
            try {
              std::string locToken;
              ContinuationHistory locGuard;
              while (true) {
                auto locPage = co_await store.listLocators(epochPrefix, locToken, "");
                observeContinuation(locGuard, "alarm locator scan", locPage.nextToken);
                for (const auto& entry : locPage.objects) {
                  const auto parsed = parseKey(entry.key);
                  if (!parsed) continue;
                  if (const auto* locator = std::get_if<AlarmLocator>(&*parsed)) {
                    dispatchCandidate(*locator);
                  }
                }
                if (locPage.nextToken.empty()) break;
                locToken = std::move(locPage.nextToken);
              }
            } catch (...) {
              if (firstError == kj::none) firstError = kj::getCaughtExceptionAsKj();
            }
          }

          if (epochPage.nextToken.empty()) break;
          epochToken = std::move(epochPage.nextToken);
        }
      } catch (...) {
        if (firstError == kj::none) firstError = kj::getCaughtExceptionAsKj();
      }
    }

    if (rootPage.nextToken.empty()) break;
    rootToken = std::move(rootPage.nextToken);
  }

  KJ_IF_SOME(error, firstError) {
    kj::throwFatalException(kj::mv(error));
  }
}

kj::Promise<void> retireObsoleteLocators(LocatorStore& locStore, HintStore& hintStore,
    AlarmSource& source, Shard shard, Term currentTerm,
    std::optional<AlarmLocator> confirmedReplacement,
    std::function<kj::Promise<bool>(Shard, Term)> confirmTermOpen,
    std::function<kj::Promise<std::optional<TermOwner>>(Shard, Term)> readTermOwner,
    std::vector<AlarmLocator> previous) {
  validateShard(shard);
  validateWriteTerm(currentTerm);
  requireSharedRevocations(hintStore, source);
  if (hintStore.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, currentTerm)) {
    co_return;
  }

  // For a live namespace, retiring an obsolete locator requires ALL of:
  // (a) `currentTerm` confirmed OPEN in the bucket,
  // (b) `confirmedReplacement` matching `shard`, `currentTerm`, AND the winning
  //     owner identity `(nodeId, memberEpoch)` recorded for `currentTerm`,
  // (c) `confirmedReplacement` confirmed present in `locStore`, and
  // (d) live namespace and latest term confirmed via `hintStore.latest`.
  if (!confirmedReplacement || !confirmTermOpen || !readTermOwner) co_return;
  if (confirmedReplacement->shard != shard ||
      confirmedReplacement->shardEpoch != currentTerm.number) {
    co_return;
  }
  (void)key(*confirmedReplacement);

  const auto winningOwner = co_await readTermOwner(shard, currentTerm);
  if (!winningOwner ||
      winningOwner->nodeId != confirmedReplacement->nodeId ||
      winningOwner->memberEpoch != confirmedReplacement->memberEpoch) {
    co_return;
  }
  if (hintStore.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, currentTerm)) {
    co_return;
  }

  if (!co_await confirmTermOpen(shard, currentTerm)) co_return;
  if (hintStore.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, currentTerm)) {
    co_return;
  }
  if (!co_await locStore.locatorPresent(*confirmedReplacement)) co_return;
  if (hintStore.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, currentTerm)) {
    co_return;
  }
  if (!co_await hintStore.latest(shard, currentTerm)) {
    if (const auto rev = hintStore.sharedRevocations()) {
      rev->revokeTerm(shard, currentTerm);
    }
    source.noteAuthorityLost(shard, currentTerm, hintStore.namespaceDeleted(shard.namespaceId));
    co_return;
  }

  for (const auto& locator : previous) {
    if (locator.shard != shard) continue;
    if (locator.shardEpoch >= currentTerm.number) continue;  // Never remove equal or higher term.
    if (hintStore.namespaceDeleted(shard.namespaceId) || !source.stillOwner(shard, currentTerm)) {
      co_return;
    }
    co_await locStore.removeLocator(locator);
  }
}

}  // namespace coworkerd::data
