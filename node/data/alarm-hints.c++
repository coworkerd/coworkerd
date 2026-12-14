#include "alarm-hints.h"
#include "state/keys.h"

#include <kj/array.h>
#include <kj/debug.h>

#include <algorithm>
#include <set>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace coworkerd::data {
namespace {

// Upper bound on pages scanned in a single listing pass so token tracking
// cannot grow without bound even if a faulty store fabricates endless tokens.
// Ordinary traffic reaches this bound only when a single directory holds more
// than 100,000,000 keys at 1,000 keys per page.
constexpr size_t MAX_SCAN_PAGES = 100000;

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

void validateObjectOnShard(const Shard& shard, const Object& object, uint32_t shardCount = 0) {
  if (object.namespaceId != shard.namespaceId) {
    throw std::invalid_argument("object namespace does not match shard");
  }
  (void)alarmsPrefix(shard, object.objectId);
  if (shardCount > 0 && shardOf(object.objectId, shardCount) != shard.number) {
    throw std::invalid_argument("object is not placed on shard");
  }
}

void validateWriteHint(const AlarmHint& hint, uint32_t shardCount = 0) {
  validateWriteTerm(hint.term);
  (void)key(hint);
  if (shardCount > 0 && shardOf(hint.objectId, shardCount) != hint.shard.number) {
    throw std::invalid_argument("alarm hint object is not placed on shard");
  }
}

bool atOrBelowPosition(const AlarmHint& hint, Term ownerTerm, uint64_t ownerCommit) {
  return std::tie(hint.term, hint.commit) <= std::tie(ownerTerm, ownerCommit);
}

// Tracks continuation tokens across one complete listing scan and fails with a
// storage error on any repeated token (including A -> B -> A across empty pages)
// or if the scan exceeds MAX_SCAN_PAGES.
class ContinuationGuard {
public:
  explicit ContinuationGuard(const char* context) : context(context) {}

  void observe(const std::string& nextToken) {
    if (nextToken.empty()) return;
    if (!seenTokens.insert(nextToken).second) {
      failStorage(std::string(context) + ": repeated continuation token");
    }
    if (seenTokens.size() > MAX_SCAN_PAGES) {
      failStorage(std::string(context) + ": listing exceeded page bound");
    }
  }

private:
  const char* context;
  std::set<std::string> seenTokens;
};

kj::Promise<void> createWorker(HintStore& store, const std::vector<AlarmHint>& hints,
    size_t& nextIndex, bool& failed, const std::function<bool()>& leaseValid) {
  while (!failed && nextIndex < hints.size()) {
    if (leaseValid && !leaseValid()) {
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

class SingleAttemptHintStore final: public HintStore {
public:
  SingleAttemptHintStore(SingleAttemptHintBackend& backend, std::string formatBody,
      std::function<bool()> leaseValid)
      : backend(backend), formatBody(std::move(formatBody)), leaseValid(std::move(leaseValid)) {
    if (this->formatBody.empty()) {
      throw std::invalid_argument("alarm hint format body must not be empty");
    }
  }

  kj::Promise<void> createOnce(AlarmHint hint) override {
    validateWriteHint(hint);
    requireLease("create alarm hint");
    if (observedDeletedNamespaces.contains(hint.shard.namespaceId)) {
      failStorage("namespace deletion observed; refusing hint write");
    }
    const auto hintKey = key(hint);
    CreateResult result{};
    kj::Maybe<kj::Exception> failure;
    try {
      result = co_await backend.createOnce(hintKey, formatBody);
    } catch (...) {
      failure = kj::getCaughtExceptionAsKj();
    }
    KJ_IF_SOME(original, failure) {
      // Never replay PUT internally without caller renewing lease. A single
      // read-only presence probe may confirm that an ambiguous write landed;
      // if absent (or probe fails), propagate the original error so the caller
      // rechecks its lease before deciding whether to retry.
      bool present = false;
      try {
        present = co_await backend.exists(hintKey);
      } catch (...) {
        kj::throwFatalException(kj::mv(original));
      }
      if (present) co_return;
      kj::throwFatalException(kj::mv(original));
    }

    if (result.created || result.status == 412) co_return;
    if (result.status == 409 && co_await backend.exists(hintKey)) co_return;
    failStorage("alarm hint create did not establish key: " + hintKey);
  }

  kj::Promise<ObjectListingPage> list(Shard shard, std::string continuation) override {
    co_return co_await backend.listPage(alarmsPrefix(shard), 1000, std::move(continuation), "", "");
  }

  kj::Promise<ObjectListingPage> listObject(Shard shard, std::string objectId,
      std::string continuation) override {
    co_return co_await backend.listPage(alarmsPrefix(shard, objectId), 1000,
        std::move(continuation), "", "");
  }

  kj::Promise<bool> latest(Shard shard, Term term) override {
    validateShard(shard);
    validateReadTerm(term);
    if (co_await backend.exists(state::key(state::NamespaceKey{shard.namespaceId, true}))) {
      observedDeletedNamespaces.insert(shard.namespaceId);
      co_return false;
    }
    const auto ownKey = key(EpochKey{shard, term.number, EpochKey::TERM});
    if (!co_await backend.exists(ownKey)) co_return false;

    const auto prefix = epochsPrefix(shard);
    std::string token;
    std::string startAfter = ownKey;
    ContinuationGuard guard("shard epoch listing");
    while (true) {
      auto page = co_await backend.listPage(prefix, 1000, token, "", startAfter);
      // Validate continuation token progress BEFORE returning false on a higher
      // epoch on this page so a repeating-token storage fault is never masked (§12).
      guard.observe(page.nextToken);
      for (const auto& entry : page.objects) {
        const auto parsed = parseKey(entry.key);
        if (!parsed) continue;
        if (const auto* epoch = std::get_if<EpochKey>(&*parsed)) {
          if (epoch->shard == shard && epoch->number > term.number) co_return false;
        }
      }
      if (page.nextToken.empty()) break;
      token = std::move(page.nextToken);
      startAfter.clear();
    }
    co_return true;
  }

  kj::Promise<void> remove(AlarmHint hint) override {
    validateReadTerm(hint.term);
    requireLease("remove alarm hint");
    if (observedDeletedNamespaces.contains(hint.shard.namespaceId)) {
      failStorage("namespace deletion observed; refusing hint delete");
    }
    co_await backend.remove(key(hint));
  }

private:
  void requireLease(const char* action) const {
    if (leaseValid && !leaseValid()) {
      failStorage(std::string("lease expired before ") + action);
    }
  }

  SingleAttemptHintBackend& backend;
  std::string formatBody;
  std::function<bool()> leaseValid;
  std::set<std::string> observedDeletedNamespaces;
};

class ObjectLocatorStore final: public LocatorStore {
public:
  ObjectLocatorStore(ObjectStore& store, std::function<bool()> leaseValid)
      : store(store), leaseValid(std::move(leaseValid)) {}

  kj::Promise<void> createLocator(AlarmLocator locator) override {
    if (leaseValid && !leaseValid()) {
      failStorage("lease expired before alarm locator write");
    }
    const auto locKey = key(locator);
    // alarm-wake/by-owner/* grants only List and Write (no GET/HEAD).
    // ObjectStore::put on a non-content key is strictly single-attempt (never
    // retries on 503 or transport failure, never issues GET/HEAD). On an
    // ambiguous write failure, confirm presence by exact-key listing only.
    kj::Maybe<kj::Exception> failure;
    try {
      (void)co_await store.put(locKey, "");
      co_return;
    } catch (...) {
      failure = kj::getCaughtExceptionAsKj();
    }
    KJ_IF_SOME(original, failure) {
      bool present = false;
      try {
        present = co_await exactListed(locKey);
      } catch (...) {
        kj::throwFatalException(kj::mv(original));
      }
      if (present) co_return;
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
    if (leaseValid && !leaseValid()) {
      failStorage("lease expired before alarm locator remove");
    }
    co_await store.remove(key(locator));
  }

private:
  kj::Promise<bool> exactListed(std::string exactKey) {
    auto page = co_await store.listPage(exactKey, 1);
    for (const auto& entry : page.objects) {
      if (entry.key == exactKey) co_return true;
    }
    co_return false;
  }

  ObjectStore& store;
  std::function<bool()> leaseValid;
};

// Returns false when shard-wide authority is lost (stillOwner == false or
// store.latest() returned false due to superseding term or namespace deletion).
// Returns true if this object was merely skipped because its cut was not answered.
kj::Promise<bool> reconcileHintsImpl(HintStore& store, AlarmSource& source, Shard shard,
    Object object, Term term, AlarmState state) {
  validateShard(shard);
  validateWriteTerm(term);
  validateObjectOnShard(shard, object);

  if (!source.stillOwner(shard, term)) co_return false;
  if (!source.cutAnswered(object, term)) co_return true;

  const std::optional<AlarmHint> exactHint = state.dueUnixMs
      ? std::optional<AlarmHint>(AlarmHint{shard, object.objectId, term, state.commit, *state.dueUnixMs})
      : std::nullopt;

  bool exactPresent = false;
  std::vector<AlarmHint> toDelete;
  std::string continuation;
  ContinuationGuard guard("alarm hint object listing");
  while (true) {
    if (!source.stillOwner(shard, term)) co_return false;
    if (!source.cutAnswered(object, term)) co_return true;
    auto page = co_await store.listObject(shard, object.objectId, continuation);
    guard.observe(page.nextToken);
    if (!source.stillOwner(shard, term)) co_return false;
    if (!source.cutAnswered(object, term)) co_return true;

    for (const auto& entry : page.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;
      const auto* hint = std::get_if<AlarmHint>(&*parsed);
      if (!hint || hint->shard != shard || hint->objectId != object.objectId) continue;

      if (exactHint && *hint == *exactHint) {
        exactPresent = true;
      } else if (atOrBelowPosition(*hint, term, state.commit)) {
        toDelete.push_back(*hint);
      }
      // Leave hints strictly above (term, state.commit) — including later generations — alone.
    }

    if (page.nextToken.empty()) break;
    continuation = std::move(page.nextToken);
  }

  // Step 1: If an alarm is set at (term, state.commit), ensure the exact hint
  // for this position and time is in the bucket before deleting anything. No
  // lower hint with the same due time may stand in.
  if (exactHint && !exactPresent) {
    if (!source.stillOwner(shard, term)) co_return false;
    if (!source.cutAnswered(object, term)) co_return true;
    co_await store.createOnce(*exactHint);
    if (!source.stillOwner(shard, term)) co_return false;
    if (!source.cutAnswered(object, term)) co_return true;
  }

  if (toDelete.empty()) co_return true;

  // Step 2: Confirm in the bucket that this term is still the shard's latest
  // (and the namespace is not marked deleted). If false, signal the caller to
  // stop all further shard mutations immediately (§10).
  if (!source.stillOwner(shard, term)) co_return false;
  if (!source.cutAnswered(object, term)) co_return true;
  if (!co_await store.latest(shard, term)) co_return false;

  // Step 3: Delete only the other hints at or below (term, state.commit),
  // rechecking lease/cut authority before every single mutation.
  for (const auto& candidate : toDelete) {
    if (!source.stillOwner(shard, term)) co_return false;
    if (!source.cutAnswered(object, term)) co_return true;
    co_await store.remove(candidate);
  }
  co_return true;
}

struct WakeDueContext {
  HintStore& store;
  AlarmSource& source;
  const Shard& shard;
  Term term;
  uint64_t nowUnixMs;
  bool stopShard = false;
  kj::Maybe<kj::Exception> firstError;
};

kj::Promise<void> processDueObject(WakeDueContext& ctx, std::string objectId, uint64_t minDue) {
  if (ctx.stopShard || minDue > ctx.nowUnixMs) co_return;
  if (!ctx.source.stillOwner(ctx.shard, ctx.term)) {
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
    if (!ctx.source.stillOwner(ctx.shard, ctx.term)) ctx.stopShard = true;
    co_return;
  }

  if (!ctx.source.stillOwner(ctx.shard, ctx.term)) {
    ctx.stopShard = true;
    co_return;
  }
  if (ctx.source.cutAnswered(object, ctx.term)) {
    try {
      const bool stillLatest =
          co_await reconcileHintsImpl(ctx.store, ctx.source, ctx.shard, object, ctx.term, *state);
      if (!stillLatest) {
        // Namespace deletion or superseding term observed: stop all shard work (§10).
        ctx.stopShard = true;
      }
    } catch (...) {
      if (ctx.firstError == kj::none) ctx.firstError = kj::getCaughtExceptionAsKj();
      if (!ctx.source.stillOwner(ctx.shard, ctx.term)) ctx.stopShard = true;
    }
  }
}

kj::Promise<bool> hasProtectingHintAtOrAbove(HintStore& store, Shard shard,
    std::string objectId, AlarmCommit minAlarm) {
  std::string continuation;
  ContinuationGuard guard("replacement hint check listing");
  while (true) {
    auto page = co_await store.listObject(shard, objectId, continuation);
    guard.observe(page.nextToken);
    for (const auto& entry : page.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;
      const auto* hint = std::get_if<AlarmHint>(&*parsed);
      if (!hint || hint->shard != shard || hint->objectId != objectId) continue;
      if (std::tie(hint->term, hint->commit) >= std::tie(minAlarm.term, minAlarm.commit) &&
          hint->dueUnixMs <= minAlarm.dueUnixMs) {
        co_return true;
      }
    }
    if (page.nextToken.empty()) break;
    continuation = std::move(page.nextToken);
  }
  co_return false;
}

}  // namespace

kj::Promise<ObjectListingPage> HintStore::listObject(Shard shard, std::string,
    std::string continuation) {
  return list(std::move(shard), std::move(continuation));
}

bool objectOnShard(const Object& object, const Shard& shard, uint32_t shardCount) {
  if (object.namespaceId != shard.namespaceId || shardCount == 0) return false;
  try {
    return shardOf(object.objectId, shardCount) == shard.number;
  } catch (const std::invalid_argument&) {
    return false;
  }
}

std::unique_ptr<HintStore> makeHintStore(SingleAttemptHintBackend& backend, std::string formatBody,
    std::function<bool()> leaseValid) {
  return std::make_unique<SingleAttemptHintStore>(backend, std::move(formatBody),
      std::move(leaseValid));
}

kj::Promise<void> publishHint(HintStore& store, AlarmHint hint) {
  validateWriteHint(hint);
  co_await store.createOnce(std::move(hint));
}

kj::Promise<bool> publishOwnerHint(HintStore& store, const AlarmSource& source, AlarmHint hint,
    uint32_t shardCount) {
  validateWriteHint(hint, shardCount);
  if (!source.stillOwner(hint.shard, hint.term)) co_return false;
  co_await store.createOnce(hint);
  co_return source.stillOwner(hint.shard, hint.term);
}

kj::Promise<void> publishPartnerHint(HintStore& store, Shard shard, Database database,
    Term recordsTerm, uint64_t lastCommit, uint32_t shardCount) {
  validateShard(shard);
  validateWriteTerm(recordsTerm);
  if (database.number != 0) co_return;
  validateObjectOnShard(shard, database.object, shardCount);
  co_await publishHint(store,
      AlarmHint{std::move(shard), std::move(database.object.objectId), recordsTerm, lastCommit, 0});
}

kj::Promise<bool> publishHintsBeforeUpload(HintStore& store, const AlarmSource& source,
    Shard shard, Database database, Term ownerTerm, uint64_t fileEndCommit,
    uint64_t alreadyPublishedThrough, std::vector<AlarmCommit> alarmSets,
    std::optional<AlarmCommit> survivingAlarm, uint32_t shardCount) {
  validateShard(shard);
  validateWriteTerm(ownerTerm);
  if (!source.stillOwner(shard, ownerTerm)) co_return false;
  if (database.number != 0) co_return true;
  validateObjectOnShard(shard, database.object, shardCount);

  const std::string objectId = database.object.objectId;
  std::set<std::tuple<uint32_t, uint64_t, uint64_t, uint64_t>> published;
  for (const auto& set : alarmSets) {
    if (set.commit > fileEndCommit || set.commit <= alreadyPublishedThrough) continue;
    validateWriteTerm(set.term);
    const auto identity = std::make_tuple(set.term.generation, set.term.number, set.commit, set.dueUnixMs);
    if (!published.insert(identity).second) continue;
    if (!source.stillOwner(shard, ownerTerm)) co_return false;
    co_await store.createOnce(AlarmHint{shard, objectId, set.term, set.commit, set.dueUnixMs});
  }

  // For replacement files, preserve protection for any surviving alarm without
  // recreating retired hints (such as an earlier setter already replaced by a
  // higher-commit reconciliation hint). Only write if no hint at or above the
  // surviving alarm's position protects it, and write at the replacement position.
  if (alreadyPublishedThrough > 0 && survivingAlarm && survivingAlarm->commit <= fileEndCommit) {
    validateReadTerm(survivingAlarm->term);
    if (!source.stillOwner(shard, ownerTerm)) co_return false;
    if (!co_await hasProtectingHintAtOrAbove(store, shard, objectId, *survivingAlarm)) {
      if (!source.stillOwner(shard, ownerTerm)) co_return false;
      co_await store.createOnce(
          AlarmHint{shard, objectId, ownerTerm, fileEndCommit, survivingAlarm->dueUnixMs});
    }
  }

  co_return source.stillOwner(shard, ownerTerm);
}

kj::Promise<void> markDue(HintStore& store, Shard shard, Term successor,
    std::vector<Database> page) {
  co_await markDue(store, std::move(shard), successor, std::move(page), MARK_DUE_MAX_IN_FLIGHT, {}, 0);
}

kj::Promise<void> markDue(HintStore& store, Shard shard, Term successor,
    std::vector<Database> page, size_t maxInFlight, std::function<bool()> leaseValid,
    uint32_t shardCount) {
  validateShard(shard);
  validateWriteTerm(successor);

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

kj::Promise<void> wakeDue(HintStore& store, AlarmSource& source, Shard shard, Term term,
    uint64_t nowUnixMs) {
  validateShard(shard);
  validateWriteTerm(term);
  if (!source.stillOwner(shard, term)) co_return;

  // Keys under alarms/<object>/ sort in byte order by objectId (§§2, 12), so
  // all hints for one object are contiguous across pages. Stream one object at
  // a time in O(1) memory, computing each object's earliest dueUnixMs across
  // all its hints regardless of hint position ordering or page boundaries.
  WakeDueContext ctx{store, source, shard, term, nowUnixMs};
  std::optional<std::string> currentObject;
  uint64_t currentMinDue = 0;

  std::string continuation;
  ContinuationGuard guard("alarm hint listing");
  while (!ctx.stopShard) {
    if (!source.stillOwner(shard, term)) break;
    auto page = co_await store.list(shard, continuation);
    guard.observe(page.nextToken);
    if (!source.stillOwner(shard, term)) break;

    for (const auto& entry : page.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;  // Skip unknown names below alarms/.
      const auto* hint = std::get_if<AlarmHint>(&*parsed);
      if (!hint || hint->shard != shard) continue;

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
        co_await processDueObject(ctx, std::move(finishedObj), finishedDue);
        if (ctx.stopShard) break;
      }
    }

    if (ctx.stopShard || page.nextToken.empty()) break;
    continuation = std::move(page.nextToken);
  }

  if (!ctx.stopShard && currentObject) {
    co_await processDueObject(ctx, std::move(*currentObject), currentMinDue);
  }

  // Always propagate a saved storage error even if ownership later changed.
  KJ_IF_SOME(error, ctx.firstError) {
    kj::throwFatalException(kj::mv(error));
  }
}

kj::Promise<void> reconcileHints(HintStore& store, AlarmSource& source, Shard shard, Object object,
    Term term, AlarmState state) {
  (void)co_await reconcileHintsImpl(store, source, std::move(shard), std::move(object), term, state);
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
    const AlarmSource& source, AlarmLocator locator) {
  (void)key(locator);
  const Term term{WRITE_GENERATION, locator.shardEpoch};
  validateWriteTerm(term);
  if (!source.stillOwner(locator.shard, term)) co_return false;
  if (!co_await hintStore.latest(locator.shard, term)) co_return false;
  if (!source.stillOwner(locator.shard, term)) co_return false;
  co_await locStore.createLocator(locator);
  co_return source.stillOwner(locator.shard, term);
}

kj::Promise<void> discoverLostOwnerLocators(LocatorStore& store,
    std::function<bool(const std::string& nodeId, uint64_t memberEpoch)> shouldScanOwner,
    std::function<kj::Promise<void>(AlarmLocator)> onCandidate) {
  const std::string root = alarmWakePrefix();
  std::string rootToken;
  ContinuationGuard rootGuard("alarm locator owner listing");

  while (true) {
    // List owner prefixes with delimiter "/" so healthy live owners' locators
    // are skipped without scanning them or buffering their pages.
    auto rootPage = co_await store.listLocators(root, rootToken, "/");
    rootGuard.observe(rootPage.nextToken);

    // Also handle any direct objects if a fake ignores delimiter and returns flat keys.
    for (const auto& entry : rootPage.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;
      const auto* locator = std::get_if<AlarmLocator>(&*parsed);
      if (!locator) continue;
      if (shouldScanOwner(locator->nodeId, locator->memberEpoch)) {
        co_await onCandidate(*locator);
      }
    }

    for (const auto& ownerPrefix : rootPage.commonPrefixes) {
      if (!ownerPrefix.starts_with(root) || !ownerPrefix.ends_with('/')) continue;
      const std::string nodeId = ownerPrefix.substr(root.size(), ownerPrefix.size() - root.size() - 1);
      if (nodeId.empty()) continue;

      // List member-epoch prefixes under this owner with delimiter "/" and skip healthy live epochs.
      std::string epochToken;
      ContinuationGuard epochGuard("alarm locator epoch listing");
      while (true) {
        auto epochPage = co_await store.listLocators(ownerPrefix, epochToken, "/");
        epochGuard.observe(epochPage.nextToken);

        for (const auto& entry : epochPage.objects) {
          const auto parsed = parseKey(entry.key);
          if (!parsed) continue;
          const auto* locator = std::get_if<AlarmLocator>(&*parsed);
          if (!locator) continue;
          if (shouldScanOwner(locator->nodeId, locator->memberEpoch)) {
            co_await onCandidate(*locator);
          }
        }

        for (const auto& epochPrefix : epochPage.commonPrefixes) {
          if (!epochPrefix.starts_with(ownerPrefix) || !epochPrefix.ends_with('/')) continue;
          const std::string epochStr = epochPrefix.substr(
              ownerPrefix.size(), epochPrefix.size() - ownerPrefix.size() - 1);
          uint64_t memberEpoch = 0;
          try {
            if (epochStr.size() != 20) continue;
            size_t pos = 0;
            memberEpoch = std::stoull(epochStr, &pos, 10);
            if (pos != epochStr.size() || memberEpoch == 0) continue;
          } catch (...) {
            continue;
          }
          if (!shouldScanOwner(nodeId, memberEpoch)) continue;

          // Deliver each candidate incrementally BEFORE fetching the next page.
          std::string locToken;
          ContinuationGuard locGuard("alarm locator scan");
          while (true) {
            auto locPage = co_await store.listLocators(epochPrefix, locToken, "");
            locGuard.observe(locPage.nextToken);
            for (const auto& entry : locPage.objects) {
              const auto parsed = parseKey(entry.key);
              if (!parsed) continue;
              const auto* locator = std::get_if<AlarmLocator>(&*parsed);
              if (!locator) continue;
              if (shouldScanOwner(locator->nodeId, locator->memberEpoch)) {
                co_await onCandidate(*locator);
              }
            }
            if (locPage.nextToken.empty()) break;
            locToken = std::move(locPage.nextToken);
          }
        }

        if (epochPage.nextToken.empty()) break;
        epochToken = std::move(epochPage.nextToken);
      }
    }

    if (rootPage.nextToken.empty()) break;
    rootToken = std::move(rootPage.nextToken);
  }
}

kj::Promise<void> retireObsoleteLocators(LocatorStore& locStore, HintStore& hintStore,
    const AlarmSource& source, Shard shard, Term currentTerm,
    std::optional<AlarmLocator> confirmedReplacement,
    std::function<kj::Promise<bool>(Shard, Term)> confirmTermOpen,
    std::vector<AlarmLocator> previous) {
  validateShard(shard);
  validateWriteTerm(currentTerm);
  if (!source.stillOwner(shard, currentTerm)) co_return;

  // For a live namespace, retiring an obsolete locator requires ALL of:
  // (a) a later OPEN term confirmed in the bucket (`confirmTermOpen`),
  // (b) a replacement locator matching `(shard, currentTerm)` confirmed present
  //     in `locStore`, and
  // (c) a live namespace and latest term confirmed via `hintStore.latest`.
  // An empty hint listing alone proves nothing about pending partner/disk
  // confirmations and never authorizes retirement.
  if (!confirmedReplacement || !confirmTermOpen) co_return;
  if (confirmedReplacement->shard != shard ||
      confirmedReplacement->shardEpoch != currentTerm.number) {
    co_return;
  }
  (void)key(*confirmedReplacement);

  if (!co_await confirmTermOpen(shard, currentTerm)) co_return;
  if (!source.stillOwner(shard, currentTerm)) co_return;
  if (!co_await locStore.locatorPresent(*confirmedReplacement)) co_return;
  if (!source.stillOwner(shard, currentTerm)) co_return;
  if (!co_await hintStore.latest(shard, currentTerm)) co_return;

  for (const auto& locator : previous) {
    if (locator.shard != shard) continue;
    if (locator.shardEpoch >= currentTerm.number) continue;  // Never remove equal or higher term.
    if (!source.stillOwner(shard, currentTerm)) co_return;
    co_await locStore.removeLocator(locator);
  }
}

}  // namespace coworkerd::data
