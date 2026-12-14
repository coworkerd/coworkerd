#include "alarm-hints.h"
#include "state/keys.h"

#include <kj/array.h>
#include <kj/debug.h>

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace coworkerd::data {
namespace {

void validateTerm(Term term) {
  if (term.generation == 0 || term.number == 0) {
    throw std::invalid_argument("invalid alarm hint term");
  }
}

void validateHint(const AlarmHint& hint) {
  validateTerm(hint.term);
  (void)key(hint);
}

void validateShard(const Shard& shard) {
  (void)alarmsPrefix(shard);
}

void validateObjectOnShard(const Shard& shard, const Object& object) {
  if (object.namespaceId != shard.namespaceId) {
    throw std::invalid_argument("object namespace does not match shard");
  }
  (void)alarmsPrefix(shard, object.objectId);
}

bool atOrBelowPosition(const AlarmHint& hint, Term ownerTerm, uint64_t ownerCommit) {
  return std::tie(hint.term, hint.commit) <= std::tie(ownerTerm, ownerCommit);
}

kj::Promise<void> createWorker(HintStore& store, const std::vector<AlarmHint>& hints,
    size_t& nextIndex, bool& failed) {
  while (!failed && nextIndex < hints.size()) {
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
  ObjectHintStore(ObjectStore& store, std::string formatBody)
      : store(store), formatBody(std::move(formatBody)) {
    if (this->formatBody.empty()) {
      throw std::invalid_argument("alarm hint format body must not be empty");
    }
  }

  kj::Promise<void> createOnce(AlarmHint hint) override {
    const auto hintKey = key(hint);
    const auto result = co_await store.create(hintKey, formatBody);
    if (result.created || result.status == 412) co_return;
    if (result.status == 409 && co_await store.exists(hintKey)) co_return;
    failStorage("alarm hint create did not establish key: " + hintKey);
  }

  kj::Promise<ObjectListingPage> list(Shard shard, std::string continuation) override {
    co_return co_await store.listPage(alarmsPrefix(shard), 1000, std::move(continuation));
  }

  kj::Promise<bool> latest(Shard shard, Term term) override {
    validateShard(shard);
    validateTerm(term);
    if (co_await store.exists(state::key(state::NamespaceKey{shard.namespaceId, true}))) {
      co_return false;
    }
    const auto ownKey = key(EpochKey{shard, term.number, EpochKey::TERM});
    if (!co_await store.exists(ownKey)) co_return false;

    const auto prefix = epochsPrefix(shard);
    std::string token;
    std::string startAfter = ownKey;
    std::set<std::string> seenTokens;
    while (true) {
      auto page = co_await store.listPage(prefix, 1000, token, "", startAfter);
      for (const auto& entry : page.objects) {
        const auto parsed = parseKey(entry.key);
        if (!parsed) continue;
        if (const auto* epoch = std::get_if<EpochKey>(&*parsed)) {
          if (epoch->shard == shard && epoch->number > term.number) co_return false;
        }
      }
      if (page.nextToken.empty()) break;
      if (!seenTokens.insert(page.nextToken).second) {
        failStorage("shard epoch listing repeated continuation token");
      }
      token = std::move(page.nextToken);
      startAfter.clear();
    }
    co_return true;
  }

  kj::Promise<void> remove(AlarmHint hint) override {
    co_await store.remove(key(hint));
  }

private:
  ObjectStore& store;
  std::string formatBody;
};

class ObjectLocatorStore final: public LocatorStore {
public:
  explicit ObjectLocatorStore(ObjectStore& store): store(store) {}

  kj::Promise<void> createLocator(AlarmLocator locator) override {
    const auto locKey = key(locator);
    const auto result = co_await store.create(locKey, "");
    if (result.created || result.status == 412) co_return;
    if (result.status == 409 && co_await store.exists(locKey)) co_return;
    failStorage("alarm locator create did not establish key: " + locKey);
  }

  kj::Promise<ObjectListingPage> listLocators(std::string prefix, std::string continuation) override {
    co_return co_await store.listPage(std::move(prefix), 1000, std::move(continuation));
  }

  kj::Promise<void> removeLocator(AlarmLocator locator) override {
    co_await store.remove(key(locator));
  }

private:
  ObjectStore& store;
};

}  // namespace

std::unique_ptr<HintStore> makeHintStore(ObjectStore& store, std::string formatBody) {
  return std::make_unique<ObjectHintStore>(store, std::move(formatBody));
}

kj::Promise<void> publishHint(HintStore& store, AlarmHint hint) {
  validateHint(hint);
  co_await store.createOnce(std::move(hint));
}

kj::Promise<bool> publishOwnerHint(HintStore& store, const AlarmSource& source, AlarmHint hint) {
  validateHint(hint);
  if (!source.stillOwner(hint.shard, hint.term)) co_return false;
  co_await store.createOnce(hint);
  co_return source.stillOwner(hint.shard, hint.term);
}

kj::Promise<void> publishPartnerHint(HintStore& store, Shard shard, const Database& database,
    Term recordsTerm, uint64_t lastCommit) {
  validateShard(shard);
  validateTerm(recordsTerm);
  if (database.number != 0) co_return;
  validateObjectOnShard(shard, database.object);
  co_await publishHint(store,
      AlarmHint{std::move(shard), database.object.objectId, recordsTerm, lastCommit, 0});
}

kj::Promise<bool> publishHintsBeforeUpload(HintStore& store, const AlarmSource& source,
    Shard shard, const Database& database, Term ownerTerm, uint64_t fileEndCommit,
    uint64_t alreadyPublishedThrough, std::vector<AlarmCommit> alarmSets,
    std::optional<AlarmCommit> survivingAlarm) {
  validateShard(shard);
  validateTerm(ownerTerm);
  if (!source.stillOwner(shard, ownerTerm)) co_return false;
  if (database.number != 0) co_return true;
  validateObjectOnShard(shard, database.object);

  std::set<std::tuple<uint32_t, uint64_t, uint64_t, uint64_t>> published;
  for (const auto& set : alarmSets) {
    if (set.commit > fileEndCommit || set.commit <= alreadyPublishedThrough) continue;
    validateTerm(set.term);
    const auto identity = std::make_tuple(set.term.generation, set.term.number, set.commit, set.dueUnixMs);
    if (!published.insert(identity).second) continue;
    if (!source.stillOwner(shard, ownerTerm)) co_return false;
    co_await store.createOnce(
        AlarmHint{shard, database.object.objectId, set.term, set.commit, set.dueUnixMs});
  }

  // For replacement files, preserve protection for any surviving alarm without
  // recreating retired hints for earlier cancelled alarms.
  if (alreadyPublishedThrough > 0 && survivingAlarm && survivingAlarm->commit <= fileEndCommit) {
    validateTerm(survivingAlarm->term);
    const auto identity = std::make_tuple(survivingAlarm->term.generation,
        survivingAlarm->term.number, survivingAlarm->commit, survivingAlarm->dueUnixMs);
    if (published.insert(identity).second) {
      if (!source.stillOwner(shard, ownerTerm)) co_return false;
      co_await store.createOnce(AlarmHint{shard, database.object.objectId, survivingAlarm->term,
          survivingAlarm->commit, survivingAlarm->dueUnixMs});
    }
  }

  co_return source.stillOwner(shard, ownerTerm);
}

kj::Promise<void> markDue(HintStore& store, Shard shard, Term successor,
    std::vector<Database> page) {
  co_await markDue(store, std::move(shard), successor, std::move(page), MARK_DUE_MAX_IN_FLIGHT);
}

kj::Promise<void> markDue(HintStore& store, Shard shard, Term successor,
    std::vector<Database> page, size_t maxInFlight) {
  validateShard(shard);
  validateTerm(successor);

  std::set<std::string> seenObjects;
  std::vector<AlarmHint> hints;
  hints.reserve(page.size());
  for (const auto& db : page) {
    if (db.number != 0) continue;  // Facet databases hold no alarms.
    validateObjectOnShard(shard, db.object);
    if (!seenObjects.insert(db.object.objectId).second) continue;
    hints.push_back(AlarmHint{shard, db.object.objectId, successor, /*commit=*/0, /*dueUnixMs=*/0});
  }
  if (hints.empty()) co_return;

  const size_t workers = std::min(std::max<size_t>(1, maxInFlight), hints.size());
  size_t nextIndex = 0;
  bool failed = false;
  auto builder = kj::heapArrayBuilder<kj::Promise<void>>(workers);
  for (size_t i = 0; i < workers; ++i) {
    builder.add(createWorker(store, hints, nextIndex, failed));
  }
  co_await kj::joinPromisesFailFast(builder.finish());
}

kj::Promise<void> wakeDue(HintStore& store, AlarmSource& source, Shard shard, Term term,
    uint64_t nowUnixMs) {
  validateShard(shard);
  validateTerm(term);
  if (!source.stillOwner(shard, term)) co_return;

  // Scan every page under alarmsPrefix(shard) and find the earliest due time
  // per object independently of hint position ordering.
  std::map<std::string, uint64_t> earliestDue;
  std::string continuation;
  std::set<std::string> seenTokens;
  while (true) {
    if (!source.stillOwner(shard, term)) co_return;
    auto page = co_await store.list(shard, continuation);
    if (!source.stillOwner(shard, term)) co_return;

    for (const auto& entry : page.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;  // Skip unknown names below alarms/.
      const auto* hint = std::get_if<AlarmHint>(&*parsed);
      if (!hint || hint->shard != shard) continue;
      auto [it, inserted] = earliestDue.emplace(hint->objectId, hint->dueUnixMs);
      if (!inserted && hint->dueUnixMs < it->second) it->second = hint->dueUnixMs;
    }

    if (page.nextToken.empty()) break;
    if (!seenTokens.insert(page.nextToken).second) {
      failStorage("alarm hint listing repeated continuation token");
    }
    continuation = std::move(page.nextToken);
  }

  kj::Maybe<kj::Exception> firstError;
  for (const auto& [objectId, dueUnixMs] : earliestDue) {
    if (dueUnixMs > nowUnixMs) continue;  // Keep non-due cold databases cold.
    if (!source.stillOwner(shard, term)) co_return;

    const Object object{shard.namespaceId, objectId};
    std::optional<AlarmState> state;
    try {
      state = co_await source.readAlarm(object, term);
    } catch (...) {
      // A failed open leaves every hint untouched for retry.
      if (firstError == kj::none) firstError = kj::getCaughtExceptionAsKj();
      if (!source.stillOwner(shard, term)) co_return;
      continue;
    }

    if (!source.stillOwner(shard, term)) co_return;
    if (source.cutAnswered(object, term)) {
      try {
        co_await reconcileHints(store, source, shard, object, term, *state);
      } catch (...) {
        if (firstError == kj::none) firstError = kj::getCaughtExceptionAsKj();
        if (!source.stillOwner(shard, term)) co_return;
      }
    }
  }

  if (source.stillOwner(shard, term)) {
    KJ_IF_SOME(error, firstError) {
      kj::throwFatalException(kj::mv(error));
    }
  }
}

kj::Promise<void> reconcileHints(HintStore& store, AlarmSource& source, Shard shard, Object object,
    Term term, AlarmState state) {
  validateShard(shard);
  validateTerm(term);
  validateObjectOnShard(shard, object);

  if (!source.stillOwner(shard, term) || !source.cutAnswered(object, term)) co_return;

  const std::optional<AlarmHint> exactHint = state.dueUnixMs
      ? std::optional<AlarmHint>(AlarmHint{shard, object.objectId, term, state.commit, *state.dueUnixMs})
      : std::nullopt;

  bool exactPresent = false;
  std::vector<AlarmHint> toDelete;
  std::string continuation;
  std::set<std::string> seenTokens;
  while (true) {
    if (!source.stillOwner(shard, term) || !source.cutAnswered(object, term)) co_return;
    auto page = co_await store.list(shard, continuation);
    if (!source.stillOwner(shard, term) || !source.cutAnswered(object, term)) co_return;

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
      // Leave hints strictly above (term, state.commit) untouched.
    }

    if (page.nextToken.empty()) break;
    if (!seenTokens.insert(page.nextToken).second) {
      failStorage("alarm hint listing repeated continuation token");
    }
    continuation = std::move(page.nextToken);
  }

  // Step 1: If an alarm is set at (term, state.commit), ensure the exact hint
  // for this position and time is in the bucket before deleting anything. No
  // lower hint with the same due time may stand in.
  if (exactHint && !exactPresent) {
    if (!source.stillOwner(shard, term) || !source.cutAnswered(object, term)) co_return;
    co_await store.createOnce(*exactHint);
    if (!source.stillOwner(shard, term) || !source.cutAnswered(object, term)) co_return;
  }

  if (toDelete.empty()) co_return;

  // Step 2: Confirm in the bucket that this term is still the shard's latest.
  if (!source.stillOwner(shard, term) || !source.cutAnswered(object, term)) co_return;
  if (!co_await store.latest(shard, term)) co_return;

  // Step 3: Delete only the other hints at or below (term, state.commit),
  // rechecking lease/cut authority before every single mutation.
  for (const auto& candidate : toDelete) {
    if (!source.stillOwner(shard, term) || !source.cutAnswered(object, term)) co_return;
    co_await store.remove(candidate);
  }
}

kj::Promise<std::optional<std::string>> resolveAlarmTenant(TenantResolver& resolver,
    std::string namespaceId) {
  (void)namespacePrefix(namespaceId);
  if (auto loaded = resolver.loadedTenant(namespaceId)) co_return loaded;
  auto reg = co_await resolver.resolveRegistration(std::move(namespaceId));
  if (!reg || reg->tenantId.empty()) co_return std::nullopt;
  co_return std::move(reg->tenantId);
}

std::unique_ptr<LocatorStore> makeLocatorStore(ObjectStore& store) {
  return std::make_unique<ObjectLocatorStore>(store);
}

kj::Promise<bool> publishLocator(LocatorStore& store, const AlarmSource& source,
    AlarmLocator locator) {
  (void)key(locator);
  const Term term{WRITE_GENERATION, locator.shardEpoch};
  if (!source.stillOwner(locator.shard, term)) co_return false;
  co_await store.createLocator(locator);
  co_return source.stillOwner(locator.shard, term);
}

kj::Promise<std::vector<AlarmLocator>> discoverLostOwnerLocators(LocatorStore& store,
    std::function<bool(const std::string& nodeId, uint64_t memberEpoch)> isMemberAlive) {
  std::vector<AlarmLocator> candidates;
  std::string continuation;
  std::set<std::string> seenTokens;
  while (true) {
    auto page = co_await store.listLocators(alarmWakePrefix(), continuation);
    for (const auto& entry : page.objects) {
      const auto parsed = parseKey(entry.key);
      if (!parsed) continue;
      const auto* locator = std::get_if<AlarmLocator>(&*parsed);
      if (!locator) continue;
      if (!isMemberAlive(locator->nodeId, locator->memberEpoch)) {
        candidates.push_back(*locator);
      }
    }
    if (page.nextToken.empty()) break;
    if (!seenTokens.insert(page.nextToken).second) {
      failStorage("alarm locator listing repeated continuation token");
    }
    continuation = std::move(page.nextToken);
  }
  co_return candidates;
}

kj::Promise<void> retireObsoleteLocators(LocatorStore& store, const AlarmSource& source,
    Shard shard, Term currentTerm, std::vector<AlarmLocator> previous) {
  validateShard(shard);
  validateTerm(currentTerm);
  for (const auto& locator : previous) {
    if (locator.shard != shard) continue;
    if (locator.shardEpoch >= currentTerm.number) continue;
    if (!source.stillOwner(shard, currentTerm)) co_return;
    co_await store.removeLocator(locator);
  }
}

}  // namespace coworkerd::data
