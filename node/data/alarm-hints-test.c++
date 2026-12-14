#include "alarm-hints.h"
#include "state/keys.h"

#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace coworkerd::data {
namespace {

constexpr uint32_t SHARD_COUNT = 1024;
const std::string NS_A(64, 'a');
const std::string NS_B(64, 'b');
const Shard SHARD_A{NS_A, 1};
const Shard SHARD_B{NS_B, 2};
const std::string FORMAT_BODY = R"({"format":7})";

// Generates a valid 64-hex object ID that hashes strictly to `shardNumber`
// under `shardOf(id, shardCount)` and sorts strictly ascending by `index`.
std::string makeObjectIdOnShard(uint32_t shardNumber, uint64_t index,
    uint32_t shardCount = SHARD_COUNT) {
  const uint64_t high = index * shardCount + shardNumber;
  char buf[65];
  std::snprintf(buf, sizeof(buf), "%016llx%048llx",
      static_cast<unsigned long long>(high), static_cast<unsigned long long>(index));
  std::string id(buf, 64);
  KJ_REQUIRE(shardOf(id, shardCount) == shardNumber);
  return id;
}

const std::string OBJ_1 = makeObjectIdOnShard(1, 1);
const std::string OBJ_2 = makeObjectIdOnShard(1, 2);
const std::string OBJ_3 = makeObjectIdOnShard(1, 3);
const std::string OBJ_FACET_ONLY = makeObjectIdOnShard(1, 4);
const std::string OBJ_COLD = makeObjectIdOnShard(1, 255);
const std::string OBJ_WRONG_SHARD = makeObjectIdOnShard(0, 1);

template <typename Fn>
bool throwsAny(Fn&& fn) {
  try {
    fn();
    return false;
  } catch (...) {
    return true;
  }
}

template <typename Fn>
bool throwsInvalidArgument(Fn&& fn) {
  try {
    fn();
    return false;
  } catch (const std::invalid_argument&) {
    return true;
  } catch (const kj::Exception& e) {
    // KJ coroutines wrap std::invalid_argument thrown inside a coroutine body
    // into a non-storage kj::Exception.
    return !isStorageFailure(e);
  }
}

template <typename Fn>
bool throwsStorageFailure(Fn&& fn) {
  try {
    fn();
    return false;
  } catch (const kj::Exception& e) {
    return isStorageFailure(e);
  }
}

struct Event {
  std::string kind;  // "create", "list", "listObject", "latest", "remove"
  std::string key;
};

// In-memory fake HintStore supporting shard & object-prefix paging, unknown
// keys, call counting, bounded-concurrency tracking, deferred operations,
// failure injection, and namespace deletion marks.
class FakeHintStore final: public HintStore {
public:
  std::map<std::string, std::string> objects;
  std::map<std::pair<std::string, uint32_t>, uint64_t> latestTerms;
  std::set<std::string> deletedNamespaces;
  std::vector<Event> events;

  size_t pageSize = 1000;
  size_t currentInFlightCreates = 0;
  size_t peakInFlightCreates = 0;
  uint64_t totalCreateCalls = 0;
  std::map<std::string, uint64_t> createCallsByKey;
  uint64_t shardListCalls = 0;
  uint64_t objectListCalls = 0;
  uint64_t totalRemoveCalls = 0;
  bool recordEvents = true;

  bool holdCreates = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldCreates;
  std::optional<std::string> failCreateKey;
  std::optional<std::string> failRemoveKey;
  bool failAllLists = false;
  std::function<void(const std::string&)> onBeforeCreate;
  std::function<void(const std::string&)> onBeforeLatest;
  std::function<void(const std::string&)> onAfterLatest;
  std::function<void(const std::string&)> onBeforeRemove;
  std::function<void(const std::string&)> onAfterRemove;

  void setLatest(const Shard& shard, uint64_t termNumber) {
    latestTerms[{shard.namespaceId, shard.number}] = termNumber;
  }

  void markOpenInBucket(const Shard& shard, uint64_t termNumber) {
    objects[key(EpochKey{shard, termNumber, EpochKey::START})] = "OPEN";
  }

  bool isOpenInBucket(const Shard& shard, uint64_t termNumber) const {
    const auto it = objects.find(key(EpochKey{shard, termNumber, EpochKey::START}));
    return it != objects.end() && it->second == "OPEN";
  }

  void releaseAllHeldCreates() {
    while (!heldCreates.empty()) {
      auto f = kj::mv(heldCreates.front());
      heldCreates.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  void releaseOneHeldCreate() {
    KJ_REQUIRE(!heldCreates.empty());
    auto f = kj::mv(heldCreates.front());
    heldCreates.pop_front();
    if (f->isWaiting()) f->fulfill();
  }

  kj::Promise<void> createOnce(AlarmHint hint) override {
    const auto k = key(hint);
    ++totalCreateCalls;
    ++createCallsByKey[k];
    if (onBeforeCreate) onBeforeCreate(k);
    ++currentInFlightCreates;
    peakInFlightCreates = std::max(peakInFlightCreates, currentInFlightCreates);
    KJ_DEFER(--currentInFlightCreates);

    if (holdCreates) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldCreates.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }

    if (failCreateKey && *failCreateKey == k) {
      failStorage("injected createOnce failure");
    }

    if (recordEvents) events.push_back({"create", k});
    objects.try_emplace(k, FORMAT_BODY);
  }

  kj::Promise<ObjectListingPage> listByPrefix(const std::string& prefix,
      const std::string& continuation) {
    if (failAllLists) failStorage("injected list failure");

    // Key-based cursor matching S3 ListObjectsV2 continuation semantics so
    // deleting earlier reconciled hints mid-scan never shifts or skips later keys.
    auto it = continuation.empty()
        ? objects.lower_bound(prefix)
        : objects.upper_bound(continuation);
    ObjectListingPage page;
    page.dateUnixMs = 10000;
    const size_t limit = std::max<size_t>(1, pageSize);
    while (it != objects.end() && it->first.starts_with(prefix)) {
      if (page.objects.size() == limit) {
        page.nextToken = page.objects.back().key;
        break;
      }
      page.objects.push_back(ListedObject{it->first, 9000, "\"e\"", it->second.size(), 10000});
      ++it;
    }
    co_return page;
  }

  kj::Promise<ObjectListingPage> list(Shard shard, std::string continuation) override {
    ++shardListCalls;
    const auto prefix = alarmsPrefix(shard);
    if (recordEvents) events.push_back({"list", prefix + "|" + continuation});
    co_return co_await listByPrefix(prefix, continuation);
  }

  kj::Promise<ObjectListingPage> listObject(Shard shard, std::string objectId,
      std::string continuation) override {
    ++objectListCalls;
    const auto prefix = alarmsPrefix(shard, objectId);
    if (recordEvents) events.push_back({"listObject", prefix + "|" + continuation});
    co_return co_await listByPrefix(prefix, continuation);
  }

  kj::Promise<bool> latest(Shard shard, Term term) override {
    const auto tag = shard.namespaceId + "/" + std::to_string(shard.number) + "@" + std::to_string(term.number);
    if (onBeforeLatest) onBeforeLatest(tag);
    if (recordEvents) events.push_back({"latest", tag});
    const bool deleted = deletedNamespaces.contains(shard.namespaceId);
    const auto it = latestTerms.find({shard.namespaceId, shard.number});
    const bool ok = !deleted && it != latestTerms.end() && it->second == term.number;
    if (onAfterLatest) onAfterLatest(tag);
    co_return ok;
  }

  kj::Promise<void> remove(AlarmHint hint) override {
    const auto k = key(hint);
    if (onBeforeRemove) onBeforeRemove(k);
    if (failRemoveKey && *failRemoveKey == k) {
      failStorage("injected remove failure");
    }
    ++totalRemoveCalls;
    if (recordEvents) events.push_back({"remove", k});
    objects.erase(k);
    if (onAfterRemove) onAfterRemove(k);
    co_return;
  }

  std::vector<AlarmHint> hintsFor(const Shard& shard, const std::string& objectId) const {
    std::vector<AlarmHint> result;
    const auto prefix = alarmsPrefix(shard, objectId);
    for (auto it = objects.lower_bound(prefix); it != objects.end() && it->first.starts_with(prefix); ++it) {
      if (auto parsed = parseKey(it->first)) {
        if (const auto* hint = std::get_if<AlarmHint>(&*parsed)) {
          result.push_back(*hint);
        }
      }
    }
    return result;
  }
};

struct AuthoritativeDb {
  uint64_t commit = 0;
  std::optional<uint64_t> alarmDueUnixMs;
  uint64_t firedCount = 0;
  std::optional<uint64_t> actualFiredAtUnixMs;
  std::optional<uint64_t> scheduledWakeUnixMs;
  uint64_t opens = 0;
  bool failOpen = false;
  bool cutReady = true;
};

class FakeAlarmSource final: public AlarmSource {
public:
  Shard shard = SHARD_A;
  Term ownedTerm{WRITE_GENERATION, 1};
  bool owner = true;
  uint64_t nowUnixMs = 0;
  std::map<std::string, AuthoritativeDb> dbs;
  std::vector<std::string> openedOrder;
  bool holdReadAlarm = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldReads;
  std::function<void(const std::string&)> onReadAlarm;

  void releaseAllReads() {
    while (!heldReads.empty()) {
      auto f = kj::mv(heldReads.front());
      heldReads.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  kj::Promise<AlarmState> readAlarm(Object object, Term term) override {
    KJ_REQUIRE(object.namespaceId == shard.namespaceId);
    KJ_REQUIRE(term == ownedTerm);
    auto& db = dbs[object.objectId];
    ++db.opens;
    openedOrder.push_back(object.objectId);
    if (onReadAlarm) onReadAlarm(object.objectId);
    if (holdReadAlarm) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldReads.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    if (db.failOpen) {
      failStorage("injected database open failure for " + object.objectId);
    }
    // Check authority before dispatching (§§6.5, 11): a former owner resuming
    // after ownership loss must never dispatch the alarm.
    if (!stillOwner(shard, term)) {
      co_return AlarmState{db.commit, db.alarmDueUnixMs};
    }
    // The database decides whether to fire or schedule, recording the actual
    // firing clock `nowUnixMs` rather than the requested due timestamp.
    if (db.alarmDueUnixMs && *db.alarmDueUnixMs <= nowUnixMs) {
      ++db.firedCount;
      db.actualFiredAtUnixMs = nowUnixMs;
      db.scheduledWakeUnixMs = *db.alarmDueUnixMs;
      db.alarmDueUnixMs = std::nullopt;
      ++db.commit;
    } else {
      db.scheduledWakeUnixMs = db.alarmDueUnixMs;
    }
    co_return AlarmState{db.commit, db.alarmDueUnixMs};
  }

  bool stillOwner(const Shard& s, Term t) const override {
    return owner && s == shard && t == ownedTerm;
  }

  bool cutAnswered(const Object& o, Term t) const override {
    if (!owner || o.namespaceId != shard.namespaceId || t != ownedTerm) return false;
    const auto it = dbs.find(o.objectId);
    return it == dbs.end() ? true : it->second.cutReady;
  }
};

void testHintFormattingGenerationAndPlacement(kj::WaitScope& wait) {
  FakeHintStore store;
  store.setLatest(SHARD_A, 3);
  const Term t3{WRITE_GENERATION, 3};
  const Term gen2{2, 1};

  // Placement helper check.
  KJ_REQUIRE(objectOnShard(Object{NS_A, OBJ_1}, SHARD_A, SHARD_COUNT));
  KJ_REQUIRE(!objectOnShard(Object{NS_A, OBJ_WRONG_SHARD}, SHARD_A, SHARD_COUNT));
  KJ_REQUIRE(!objectOnShard(Object{NS_B, OBJ_1}, SHARD_A, SHARD_COUNT));
  KJ_REQUIRE(!objectOnShard(Object{NS_A, OBJ_1}, SHARD_A, 0));

  // Invalid terms, generation != 1 on new writes, malformed ids, and misplaced objects rejected.
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, {0, 1}, 0, 0}).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, gen2, 1, 100}).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, {1, 0}, 0, 0}).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, "not-hex", t3, 1, 100}).wait(wait);
  }));

  FakeAlarmSource source;
  source.ownedTerm = t3;
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)publishOwnerHint(store, source, AlarmHint{SHARD_A, OBJ_WRONG_SHARD, t3, 1, 100}, SHARD_COUNT).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishPartnerHint(store, SHARD_A, Database{Object{NS_A, OBJ_WRONG_SHARD}, 0}, t3, 1, SHARD_COUNT).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)publishHintsBeforeUpload(store, source, SHARD_A, Database{Object{NS_A, OBJ_WRONG_SHARD}, 0},
        t3, 1, 0, {AlarmCommit{t3, 1, 100}}, std::nullopt, SHARD_COUNT).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    markDue(store, SHARD_A, t3, {Database{Object{NS_A, OBJ_WRONG_SHARD}, 0}}, 2, {}, SHARD_COUNT).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    markDue(store, SHARD_A, gen2, {Database{Object{NS_A, OBJ_1}, 0}}).wait(wait);
  }));

  // Immutable create-if-absent: second write to same name succeeds and preserves format-only body.
  const AlarmHint h{SHARD_A, OBJ_1, t3, 5, 1234};
  publishHint(store, h).wait(wait);
  publishHint(store, h).wait(wait);
  KJ_REQUIRE(store.objects.size() == 1);
  KJ_REQUIRE(store.objects.at(key(h)) == FORMAT_BODY);

  // Later-generation hint in the bucket (from a future migration) must be
  // preserved in listings and NEVER deleted by a generation-1 reconciliation.
  const AlarmHint futureGenHint{SHARD_A, OBJ_1, gen2, 1, 1500};
  store.objects[key(futureGenHint)] = FORMAT_BODY;

  // Unknown names below alarms/ must be skipped (never parsed, never deleted).
  const std::string unknown1 = alarmsPrefix(SHARD_A) + "future-entry";
  const std::string unknown2 = alarmsPrefix(SHARD_A, OBJ_1) + "v2-extra-fields";
  store.objects[unknown1] = R"({"format":99})";
  store.objects[unknown2] = R"({"format":99})";

  source.nowUnixMs = 2000;
  source.dbs[OBJ_1] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = 1234, .cutReady = true};

  wakeDue(store, source, SHARD_A, t3, 2000).wait(wait);
  KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 1);
  KJ_REQUIRE(!store.objects.contains(key(h)));
  KJ_REQUIRE(store.objects.contains(key(futureGenHint)), "generation-2 hint must be preserved");
  KJ_REQUIRE(store.objects.contains(unknown1), "unknown shard key must be untouched");
  KJ_REQUIRE(store.objects.contains(unknown2), "unknown object key must be untouched");

  // publishOwnerHint refuses without mutating when ownership is lost.
  source.owner = false;
  const AlarmHint blocked{SHARD_A, OBJ_2, t3, 1, 500};
  KJ_REQUIRE(!publishOwnerHint(store, source, blocked, SHARD_COUNT).wait(wait));
  KJ_REQUIRE(!store.objects.contains(key(blocked)));
}

void testEarliestDueAcrossPagesSplitObjectsAndColdObjects(kj::WaitScope& wait) {
  FakeHintStore store;
  store.pageSize = 2;  // Splits single objects across page boundaries in both orders!
  store.setLatest(SHARD_A, 2);
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};

  // Total 7 keys across 4 pages (pageSize=2):
  // Page 1: OBJ_1 (t1,1,9000), OBJ_1 (t1,2,8000)
  // Page 2: OBJ_1 (t2,4,100) [split! earliest on later page], OBJ_2 (t1,2,200)
  // Page 3: OBJ_2 (t2,5,9000) [split! earliest on earlier page], OBJ_3 (t2,1,800)
  // Page 4: OBJ_3 (t2,2,2000) [split! all future]
  publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 1, 9000}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 2, 8000}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_1, t2, 4, 100}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_2, t1, 2, 200}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_2, t2, 5, 9000}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_3, t2, 1, 800}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_3, t2, 2, 2000}).wait(wait);

  FakeAlarmSource source;
  source.ownedTerm = t2;
  source.nowUnixMs = 500;
  // Database decides! OBJ_1 actually rescheduled to 7000 (must NOT fire from stale hint due=100!).
  source.dbs[OBJ_1] = AuthoritativeDb{.commit = 4, .alarmDueUnixMs = 7000, .cutReady = true};
  // OBJ_2 has a real due alarm at 200 (fires at now=500!).
  source.dbs[OBJ_2] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = 200, .cutReady = true};
  // OBJ_3 has a real alarm at 800 (not due yet).
  source.dbs[OBJ_3] = AuthoritativeDb{.commit = 2, .alarmDueUnixMs = 800, .cutReady = true};
  // OBJ_COLD has no hints -> must never open.
  source.dbs[OBJ_COLD] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = std::nullopt, .cutReady = true};

  wakeDue(store, source, SHARD_A, t2, 500).wait(wait);

  KJ_REQUIRE(store.shardListCalls == 4, store.shardListCalls);
  KJ_REQUIRE(source.dbs[OBJ_1].opens == 1);
  KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0, "must never fire from stale hint alone when DB rescheduled");
  KJ_REQUIRE(source.dbs[OBJ_1].scheduledWakeUnixMs == 7000);
  const auto hints1 = store.hintsFor(SHARD_A, OBJ_1);
  KJ_REQUIRE(hints1.size() == 1 && hints1[0] == (AlarmHint{SHARD_A, OBJ_1, t2, 4, 7000}));

  KJ_REQUIRE(source.dbs[OBJ_2].opens == 1);
  KJ_REQUIRE(source.dbs[OBJ_2].firedCount == 1);
  KJ_REQUIRE(source.dbs[OBJ_2].actualFiredAtUnixMs == 500);
  KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_2).empty());

  KJ_REQUIRE(source.dbs[OBJ_3].opens == 0, "future-due object must stay cold across split pages");
  KJ_REQUIRE(source.dbs[OBJ_COLD].opens == 0, "unrelated object must never open");

  // Advance clock to 800: OBJ_3 wakes and fires at 800; OBJ_1 stays cold until 7000.
  source.nowUnixMs = 800;
  wakeDue(store, source, SHARD_A, t2, 800).wait(wait);
  KJ_REQUIRE(source.dbs[OBJ_3].opens == 1 && source.dbs[OBJ_3].firedCount == 1);
  KJ_REQUIRE(source.dbs[OBJ_3].actualFiredAtUnixMs == 800);
  KJ_REQUIRE(source.dbs[OBJ_1].opens == 1, "OBJ_1 must stay cold until rescheduled 7000");
  KJ_REQUIRE(source.dbs[OBJ_COLD].opens == 0);
}

void testMarkDueTakeoverBoundedCountsLeaseExpiryAndFacets(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};

  // 1. Bounded concurrency, exact create call counts (no hidden duplicate creates),
  //    distinct facet-only objects skipped, and earlier hints preserved.
  {
    FakeHintStore store;
    store.holdCreates = true;
    const AlarmHint preExisting{SHARD_A, makeObjectIdOnShard(1, 1), t1, 7, 5000};
    store.objects[key(preExisting)] = FORMAT_BODY;

    std::vector<Database> page;
    for (uint64_t i = 1; i <= 24; ++i) {
      const auto oid = makeObjectIdOnShard(1, i);
      page.push_back(Database{Object{NS_A, oid}, 0});
      if (i % 3 == 0) page.push_back(Database{Object{NS_A, oid}, 0});  // duplicate root
      page.push_back(Database{Object{NS_A, oid}, 1});                  // facet on same object
    }
    // 10 distinct objects with ONLY facet databases (number > 0) — ZERO creates!
    for (uint64_t i = 100; i < 110; ++i) {
      const auto oid = makeObjectIdOnShard(1, i);
      page.push_back(Database{Object{NS_A, oid}, 1});
      page.push_back(Database{Object{NS_A, oid}, 2});
    }

    auto promise = markDue(store, SHARD_A, t2, std::move(page), /*maxInFlight=*/4, {}, SHARD_COUNT);
    while (!promise.poll(wait)) {
      KJ_REQUIRE(store.currentInFlightCreates <= 4, store.currentInFlightCreates);
      if (!store.heldCreates.empty()) store.releaseOneHeldCreate();
    }
    promise.wait(wait);

    KJ_REQUIRE(store.peakInFlightCreates == 4, store.peakInFlightCreates);
    KJ_REQUIRE(store.totalCreateCalls == 24, "must issue exactly one create per distinct root object");
    KJ_REQUIRE(store.objects.contains(key(preExisting)));
    for (uint64_t i = 1; i <= 24; ++i) {
      const AlarmHint expected{SHARD_A, makeObjectIdOnShard(1, i), t2, 0, 0};
      KJ_REQUIRE(store.objects.contains(key(expected)));
      KJ_REQUIRE(store.createCallsByKey.at(key(expected)) == 1, "duplicate root must not issue two creates");
    }
    for (uint64_t i = 100; i < 110; ++i) {
      const auto oid = makeObjectIdOnShard(1, i);
      KJ_REQUIRE(store.hintsFor(SHARD_A, oid).empty());
      KJ_REQUIRE(!store.createCallsByKey.contains(key(AlarmHint{SHARD_A, oid, t2, 0, 0})));
    }
  }

  // 2. Default MARK_DUE_MAX_IN_FLIGHT bound with 40 databases.
  {
    FakeHintStore store;
    store.holdCreates = true;
    std::vector<Database> page;
    for (uint64_t i = 1; i <= 40; ++i) {
      page.push_back(Database{Object{NS_A, makeObjectIdOnShard(1, i)}, 0});
    }
    auto promise = markDue(store, SHARD_A, t2, std::move(page));
    while (!promise.poll(wait)) {
      KJ_REQUIRE(store.currentInFlightCreates <= MARK_DUE_MAX_IN_FLIGHT);
      if (!store.heldCreates.empty()) store.releaseOneHeldCreate();
    }
    promise.wait(wait);
    KJ_REQUIRE(store.peakInFlightCreates == MARK_DUE_MAX_IN_FLIGHT);
    KJ_REQUIRE(store.totalCreateCalls == 40);
  }

  // 3. Lease expiry during first create with 1 worker and 2 objects:
  //    second object's create MUST NEVER start (§6.5).
  {
    FakeHintStore store;
    store.holdCreates = true;
    bool leaseAlive = true;
    std::vector<Database> page = {
      Database{Object{NS_A, OBJ_1}, 0},
      Database{Object{NS_A, OBJ_2}, 0},
    };
    auto promise = markDue(store, SHARD_A, t2, std::move(page), /*maxInFlight=*/1,
        [&]() { return leaseAlive; }, SHARD_COUNT);
    KJ_REQUIRE(!promise.poll(wait));
    KJ_REQUIRE(store.totalCreateCalls == 1);
    KJ_REQUIRE(store.heldCreates.size() == 1);

    // Expire the lease while the first create is in flight, then release it.
    // Disable holdCreates before releasing so a buggy second create fails fast
    // instead of blocking indefinitely in the test.
    leaseAlive = false;
    store.holdCreates = false;
    store.releaseOneHeldCreate();
    KJ_REQUIRE(throwsStorageFailure([&] { promise.wait(wait); }));
    KJ_REQUIRE(store.totalCreateCalls == 1, "expired lease must block second create from starting");
    KJ_REQUIRE(!store.objects.contains(key(AlarmHint{SHARD_A, OBJ_2, t2, 0, 0})));
  }

  // 4. Failed hint write must reject markDue (never counts as success).
  {
    FakeHintStore store;
    const AlarmHint failTarget{SHARD_A, makeObjectIdOnShard(1, 3), t2, 0, 0};
    store.failCreateKey = key(failTarget);
    std::vector<Database> page;
    for (uint64_t i = 1; i <= 5; ++i) {
      page.push_back(Database{Object{NS_A, makeObjectIdOnShard(1, i)}, 0});
    }
    KJ_REQUIRE(throwsStorageFailure([&] {
      markDue(store, SHARD_A, t2, std::move(page), 2).wait(wait);
    }));
  }
}

void testPublishHintsBeforeUploadBorrowAndReplacement(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};

  // 1. Caller mutating Database variable while first create is suspended must NOT
  //    corrupt the second hint (identity copied by value before awaiting).
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    store.holdCreates = true;
    FakeAlarmSource source;
    source.ownedTerm = t1;

    Database callerDb{Object{NS_A, OBJ_1}, 0};
    auto p = publishHintsBeforeUpload(store, source, SHARD_A, callerDb, t1,
        /*fileEndCommit=*/2, /*alreadyPublishedThrough=*/0,
        {AlarmCommit{t1, 1, 1000}, AlarmCommit{t1, 2, 2000}}, std::nullopt, SHARD_COUNT);
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(store.heldCreates.size() == 1);

    // Reuse caller's Database variable for OBJ_2 while first create is waiting!
    callerDb.object.objectId = OBJ_2;
    store.releaseOneHeldCreate();
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(store.heldCreates.size() == 1);
    store.releaseOneHeldCreate();
    KJ_REQUIRE(p.wait(wait));

    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000})));
    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 2, 2000})));
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_2).empty(), "mutated caller variable must never redirect hint");

    // Passing a temporary Database across suspension also preserves identity.
    auto pTemp = publishHintsBeforeUpload(store, source, SHARD_A, Database{Object{NS_A, OBJ_3}, 0}, t1,
        /*fileEndCommit=*/2, /*alreadyPublishedThrough=*/0,
        {AlarmCommit{t1, 1, 3000}, AlarmCommit{t1, 2, 4000}}, std::nullopt, SHARD_COUNT);
    KJ_REQUIRE(!pTemp.poll(wait));
    store.releaseAllHeldCreates();
    while (!pTemp.poll(wait)) store.releaseAllHeldCreates();
    KJ_REQUIRE(pTemp.wait(wait));
    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_3, t1, 1, 3000})));
    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_3, t1, 2, 4000})));
  }

  // 2. Replacement must NEVER recreate retired setter 1 when reconciled at commit 2 (§11):
  //    Set at commit 1, leave alarm unchanged at commit 2, reconcile at 2 removing hint 1,
  //    then replace logs 1..2 with snapshot through 2 supplying setter 1 as survivingAlarm.
  //    Only the protecting hint at commit 2 must remain.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 2, .alarmDueUnixMs = 5000, .cutReady = true};
    const Database db0{Object{NS_A, OBJ_1}, 0};

    // Publish commit 1 (alarm due=5000) and commit 2 (alarm unchanged at 5000).
    KJ_REQUIRE(publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, 1, 0,
        {AlarmCommit{t1, 1, 5000}}, std::nullopt, SHARD_COUNT).wait(wait));
    KJ_REQUIRE(publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, 2, 1,
        {AlarmCommit{t1, 1, 5000}}, std::nullopt, SHARD_COUNT).wait(wait));

    // Reconcile at commit 2: writes exact hint (t1, 2, 5000) and retires (t1, 1, 5000).
    reconcileHints(store, source, SHARD_A, db0.object, t1, AlarmState{2, 5000}).wait(wait);
    const AlarmHint retired1{SHARD_A, OBJ_1, t1, 1, 5000};
    const AlarmHint protecting2{SHARD_A, OBJ_1, t1, 2, 5000};
    KJ_REQUIRE(!store.objects.contains(key(retired1)));
    KJ_REQUIRE(store.objects.contains(key(protecting2)));

    // Replace both logs with snapshot through 2, supplying setter 1 as survivingAlarm.
    const uint64_t createsBefore = store.totalCreateCalls;
    KJ_REQUIRE(publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, /*fileEndCommit=*/2,
        /*alreadyPublishedThrough=*/2, {AlarmCommit{t1, 1, 5000}},
        AlarmCommit{t1, 1, 5000}, SHARD_COUNT).wait(wait));

    KJ_REQUIRE(store.totalCreateCalls == createsBefore, "must not recreate retired hint 1");
    const auto remaining = store.hintsFor(SHARD_A, OBJ_1);
    KJ_REQUIRE(remaining.size() == 1 && remaining[0] == protecting2,
        "only the protecting hint at commit 2 may remain");
  }

  // 3. Owner + partner writing hints for same commit (two names), two partners writing
  //    same hint (one name), and distinct facet-only object producing ZERO creates.
  {
    FakeHintStore store;
    const Database rootDb{Object{NS_A, OBJ_1}, 0};
    const Database distinctFacetDb{Object{NS_A, OBJ_FACET_ONLY}, 1};
    const AlarmHint ownerHint{SHARD_A, OBJ_1, t1, 8, 9000};
    const AlarmHint partnerHint{SHARD_A, OBJ_1, t1, 8, 0};

    publishHint(store, ownerHint).wait(wait);
    publishPartnerHint(store, SHARD_A, rootDb, t1, 8, SHARD_COUNT).wait(wait);
    publishPartnerHint(store, SHARD_A, rootDb, t1, 8, SHARD_COUNT).wait(wait);
    publishPartnerHint(store, SHARD_A, distinctFacetDb, t1, 8, SHARD_COUNT).wait(wait);

    const auto hints1 = store.hintsFor(SHARD_A, OBJ_1);
    KJ_REQUIRE(hints1.size() == 2);
    KJ_REQUIRE(store.objects.contains(key(ownerHint)));
    KJ_REQUIRE(store.objects.contains(key(partnerHint)));
    KJ_REQUIRE(store.createCallsByKey.at(key(partnerHint)) == 2);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_FACET_ONLY).empty());
    KJ_REQUIRE(store.totalCreateCalls == 3, "distinct facet-only object must issue zero creates");
  }
}

void testReconcileOrderingNamespaceDeletionAndErrorPropagation(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};
  const Term t3{WRITE_GENERATION, 3};
  const Object obj1{NS_A, OBJ_1};

  // 1. Cut not answered -> zero mutations, zero removes.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 5, 100}).wait(wait);
    store.events.clear();

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = std::nullopt, .cutReady = false};

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt}).wait(wait);
    KJ_REQUIRE(store.events.empty(), "must not reconcile before cut is answered");
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).size() == 1);
  }

  // 2. Exact ordering: ensure exact hint FIRST -> confirm latest SECOND -> delete ONLY <= position THIRD.
  //    Also verifies unuploaded local cancellation beyond bucket position keeps bucket alarm hint!
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    const AlarmHint oldTermHint{SHARD_A, OBJ_1, t1, 99, 5000};
    const AlarmHint sameTimeLowerCommit{SHARD_A, OBJ_1, t2, 4, 5000};
    const AlarmHint partnerDueNow{SHARD_A, OBJ_1, t2, 5, 0};
    const AlarmHint higherCommit{SHARD_A, OBJ_1, t2, 6, 7000};
    const AlarmHint higherTerm{SHARD_A, OBJ_1, t3, 0, 0};
    const AlarmHint otherObjHint{SHARD_A, OBJ_2, t1, 1, 100};
    for (const auto& h : {oldTermHint, sameTimeLowerCommit, partnerDueNow, higherCommit, higherTerm, otherObjHint}) {
      publishHint(store, h).wait(wait);
    }
    store.events.clear();

    FakeAlarmSource source;
    source.ownedTerm = t2;
    // Bucket position is commit 5 (alarm due=5000); an unuploaded local cancellation at commit 6
    // is NOT yet in the bucket, so reconcile uses bucket position AlarmState{5, 5000}.
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 6, .alarmDueUnixMs = std::nullopt, .cutReady = true};

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, 5000}).wait(wait);

    const AlarmHint exact{SHARD_A, OBJ_1, t2, 5, 5000};
    size_t createIdx = std::string::npos;
    size_t latestIdx = std::string::npos;
    size_t firstRemoveIdx = std::string::npos;
    for (size_t i = 0; i < store.events.size(); ++i) {
      if (store.events[i].kind == "create" && store.events[i].key == key(exact)) createIdx = i;
      if (store.events[i].kind == "latest") latestIdx = i;
      if (store.events[i].kind == "remove" && firstRemoveIdx == std::string::npos) firstRemoveIdx = i;
    }
    KJ_REQUIRE(createIdx != std::string::npos, "must write exact hint even when lower hint has same time");
    KJ_REQUIRE(latestIdx != std::string::npos && createIdx < latestIdx, "must write exact hint before confirming latest");
    KJ_REQUIRE(firstRemoveIdx != std::string::npos && latestIdx < firstRemoveIdx, "must confirm latest before any delete");

    KJ_REQUIRE(store.objects.contains(key(exact)), "bucket-position alarm must stay protected across unuploaded local cancel");
    KJ_REQUIRE(!store.objects.contains(key(oldTermHint)));
    KJ_REQUIRE(!store.objects.contains(key(sameTimeLowerCommit)));
    KJ_REQUIRE(!store.objects.contains(key(partnerDueNow)));
    KJ_REQUIRE(store.objects.contains(key(higherCommit)));
    KJ_REQUIRE(store.objects.contains(key(higherTerm)));
    KJ_REQUIRE(store.objects.contains(key(otherObjHint)));

    // Late delete of earlier same-time hint leaves exact hint untouched.
    store.remove(sameTimeLowerCommit).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(exact)));
  }

  // 3. Term no longer latest -> ZERO removes.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 3);
    const AlarmHint stale{SHARD_A, OBJ_1, t1, 2, 100};
    publishHint(store, stale).wait(wait);
    store.events.clear();

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = std::nullopt, .cutReady = true};

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt}).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(stale)));
    KJ_REQUIRE(store.totalRemoveCalls == 0);
  }

  // 4. Lease lost right after latest() AND lease lost between two removes -> stops immediately.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    const AlarmHint stale{SHARD_A, OBJ_1, t1, 2, 100};
    publishHint(store, stale).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = std::nullopt, .cutReady = true};
    store.onAfterLatest = [&](const std::string&) { source.owner = false; };

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt}).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(stale)));
    KJ_REQUIRE(store.totalRemoveCalls == 0);
  }
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    const AlarmHint stale1{SHARD_A, OBJ_1, t1, 1, 100};
    const AlarmHint stale2{SHARD_A, OBJ_1, t1, 2, 200};
    publishHint(store, stale1).wait(wait);
    publishHint(store, stale2).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = std::nullopt, .cutReady = true};
    store.onAfterRemove = [&](const std::string&) { source.owner = false; };

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt}).wait(wait);
    KJ_REQUIRE(store.totalRemoveCalls == 1, "lease loss between removes must stop before second delete");
    KJ_REQUIRE(!store.objects.contains(key(stale1)));
    KJ_REQUIRE(store.objects.contains(key(stale2)));
  }

  // 5. Observing namespace `.deleted` during first object's latest() stops the WHOLE shard (§10):
  //    two objects with due-now hints and future alarms; local ownership still appears valid;
  //    object 2 must NEVER open and must receive ZERO exact hint.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    const AlarmHint due1{SHARD_A, OBJ_1, t1, 0, 0};
    const AlarmHint due2{SHARD_A, OBJ_2, t1, 0, 0};
    publishHint(store, due1).wait(wait);
    publishHint(store, due2).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 1000;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 5000, .cutReady = true};
    source.dbs[OBJ_2] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 6000, .cutReady = true};

    // Insert `.deleted` right before OBJ_1's latest() while local source.owner stays true!
    store.onBeforeLatest = [&](const std::string&) {
      store.deletedNamespaces.insert(NS_A);
    };

    wakeDue(store, source, SHARD_A, t1, 1000).wait(wait);

    KJ_REQUIRE(source.owner, "local ownership still appeared valid");
    KJ_REQUIRE(store.objects.contains(key(due1)), "OBJ_1 due hint must not be deleted after .deleted");
    KJ_REQUIRE(store.totalRemoveCalls == 0);
    KJ_REQUIRE(source.dbs[OBJ_2].opens == 0, "observing .deleted must stop whole shard before OBJ_2");
    KJ_REQUIRE(!store.objects.contains(key(AlarmHint{SHARD_A, OBJ_2, t1, 1, 6000})),
        "OBJ_2 must never receive a new exact hint after .deleted was observed");
  }

  // 6. Delayed readAlarm resuming after ownership loss -> ZERO dispatches by former owner,
  //    hint survives, then successor dispatches EXACTLY once (§§6.5, 11).
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    const AlarmHint h{SHARD_A, OBJ_1, t1, 1, 100};
    publishHint(store, h).wait(wait);

    FakeAlarmSource formerOwner;
    formerOwner.ownedTerm = t1;
    formerOwner.nowUnixMs = 100;
    formerOwner.holdReadAlarm = true;
    formerOwner.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 100, .cutReady = true};

    auto wake = wakeDue(store, formerOwner, SHARD_A, t1, 100);
    KJ_REQUIRE(!wake.poll(wait));
    // Shard changes hands while readAlarm is suspended!
    formerOwner.owner = false;
    store.setLatest(SHARD_A, 2);
    formerOwner.releaseAllReads();
    wake.wait(wait);

    KJ_REQUIRE(formerOwner.dbs[OBJ_1].firedCount == 0,
        "former owner resuming after ownership loss must dispatch zero alarms");
    KJ_REQUIRE(store.objects.contains(key(h)), "hint must survive for successor");

    // Successor in term 2 wakes the database and dispatches exactly once!
    FakeAlarmSource successor;
    successor.ownedTerm = t2;
    successor.nowUnixMs = 100;
    successor.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 100, .cutReady = true};
    wakeDue(store, successor, SHARD_A, t2, 100).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].firedCount == 1, "successor must dispatch exactly once");
    KJ_REQUIRE(successor.dbs[OBJ_1].actualFiredAtUnixMs == 100);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty());
  }

  // 7. Failed open leaves hint intact for retry while sibling wakes, AND a saved
  //    storage error from hint removal is STILL propagated even if ownership is
  //    lost during the next object's read!
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    const AlarmHint hintBroken{SHARD_A, OBJ_1, t1, 1, 100};
    const AlarmHint hintHealthy{SHARD_A, OBJ_2, t1, 1, 100};
    publishHint(store, hintBroken).wait(wait);
    publishHint(store, hintHealthy).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 500;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 100, .failOpen = true, .cutReady = true};
    source.dbs[OBJ_2] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 100, .failOpen = false, .cutReady = true};

    KJ_REQUIRE(throwsStorageFailure([&] {
      wakeDue(store, source, SHARD_A, t1, 500).wait(wait);
    }));
    KJ_REQUIRE(store.objects.contains(key(hintBroken)));
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0);
    KJ_REQUIRE(source.dbs[OBJ_2].firedCount == 1);

    source.dbs[OBJ_1].failOpen = false;
    wakeDue(store, source, SHARD_A, t1, 500).wait(wait);
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 1);
  }
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    const AlarmHint h1{SHARD_A, OBJ_1, t1, 1, 100};
    const AlarmHint h2{SHARD_A, OBJ_2, t1, 1, 100};
    publishHint(store, h1).wait(wait);
    publishHint(store, h2).wait(wait);
    store.failRemoveKey = key(h1);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 500;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 100, .cutReady = true};
    source.dbs[OBJ_2] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 100, .cutReady = true};
    source.onReadAlarm = [&](const std::string& oid) {
      if (oid == OBJ_2) source.owner = false;
    };

    KJ_REQUIRE(throwsStorageFailure([&] {
      wakeDue(store, source, SHARD_A, t1, 500).wait(wait);
    }), "saved storage failure from OBJ_1 remove must not be dropped when ownership changes on OBJ_2");
  }
}

// Separate bucket-file models for small logs, merged logs, and snapshots, where
// a cold successor reconstructs database state strictly from published bucket files.
struct BucketDataFile {
  File::Kind kind;
  uint64_t startCommit = 0;
  uint64_t endCommit = 0;
  Term term{WRITE_GENERATION, 1};
  std::optional<uint64_t> alarmAtEnd;
};

struct BucketUploadModel {
  FakeHintStore store;
  FakeAlarmSource ownerSource;
  std::vector<BucketDataFile> files;
  uint64_t partnerNotifiedThrough = 0;

  kj::Promise<bool> publishSmallLog(Database db, Term term, uint64_t startCommit, uint64_t endCommit,
      uint64_t alreadyPublishedThrough, std::vector<AlarmCommit> sets,
      std::optional<uint64_t> alarmAtEnd) {
    const bool ok = co_await publishHintsBeforeUpload(store, ownerSource, SHARD_A, db, term,
        endCommit, alreadyPublishedThrough, std::move(sets), std::nullopt, SHARD_COUNT);
    if (!ok) co_return false;
    files.push_back(BucketDataFile{File::SMALL_LOG, startCommit, endCommit, term, alarmAtEnd});
    partnerNotifiedThrough = std::max(partnerNotifiedThrough, endCommit);
    co_return true;
  }

  kj::Promise<bool> publishSnapshot(Database db, Term term, uint64_t readStartCommit,
      uint64_t alreadyPublishedThrough, std::vector<AlarmCommit> sets,
      std::optional<AlarmCommit> surviving, std::optional<uint64_t> alarmAtEnd) {
    const bool ok = co_await publishHintsBeforeUpload(store, ownerSource, SHARD_A, db, term,
        readStartCommit, alreadyPublishedThrough, std::move(sets), surviving, SHARD_COUNT);
    if (!ok) co_return false;
    files.push_back(BucketDataFile{File::SNAPSHOT, 1, readStartCommit, term, alarmAtEnd});
    partnerNotifiedThrough = std::max(partnerNotifiedThrough, readStartCommit);
    co_return true;
  }

  kj::Promise<bool> publishMergedLog(Database db, Term term, uint64_t startCommit, uint64_t endCommit,
      uint64_t alreadyPublishedThrough, std::vector<AlarmCommit> sets,
      std::optional<AlarmCommit> surviving, std::optional<uint64_t> alarmAtEnd) {
    const bool ok = co_await publishHintsBeforeUpload(store, ownerSource, SHARD_A, db, term,
        endCommit, alreadyPublishedThrough, std::move(sets), surviving, SHARD_COUNT);
    if (!ok) co_return false;
    files.push_back(BucketDataFile{File::MERGED_LOG, startCommit, endCommit, term, alarmAtEnd});
    partnerNotifiedThrough = std::max(partnerNotifiedThrough, endCommit);
    co_return true;
  }

  // Reconstruct authoritative DB state strictly from files present in the bucket
  // (snapshots + logs), without hand-populating the successor's database.
  AuthoritativeDb rebuildFromBucket() const {
    AuthoritativeDb db;
    db.cutReady = true;
    const BucketDataFile* bestSnap = nullptr;
    for (const auto& f : files) {
      if (f.kind == File::SNAPSHOT && (!bestSnap || f.endCommit > bestSnap->endCommit)) {
        bestSnap = &f;
      }
    }
    if (bestSnap) {
      db.commit = bestSnap->endCommit;
      db.alarmDueUnixMs = bestSnap->alarmAtEnd;
    }
    while (true) {
      const BucketDataFile* next = nullptr;
      const uint64_t want = db.commit + 1;
      for (const auto& f : files) {
        if (f.kind == File::SNAPSHOT) continue;
        if (f.startCommit <= want && f.endCommit >= want) {
          if (!next || f.term > next->term || (f.term == next->term && f.endCommit > next->endCommit)) {
            next = &f;
          }
        }
      }
      if (!next) break;
      db.commit = next->endCommit;
      db.alarmDueUnixMs = next->alarmAtEnd;
    }
    return db;
  }
};

void testSnapshotAndMergedLogSeparateBucketModels(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};
  const Database db0{Object{NS_A, OBJ_1}, 0};

  // 1. Snapshot path: alarm A set at commit 1 before snapshot read starts; alarm B
  //    set at commit 2 after snapshot read starts. Failing hint create blocks BOTH
  //    snapshot publication AND partner notification; succeeding publishes snapshot
  //    with NO small logs, and a cold successor rebuilds DB state from the snapshot.
  {
    BucketUploadModel m;
    m.store.setLatest(SHARD_A, 1);
    m.ownerSource.ownedTerm = t1;
    const std::vector<AlarmCommit> sets = {
      AlarmCommit{t1, 1, 1000},
      AlarmCommit{t1, 2, 2000},
    };

    // Failing hint create blocks both publication and partner notification.
    m.store.failCreateKey = key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000});
    KJ_REQUIRE(throwsStorageFailure([&] {
      (void)m.publishSnapshot(db0, t1, /*readStartCommit=*/1, /*alreadyPublishedThrough=*/0,
          sets, std::nullopt, 1000).wait(wait);
    }));
    KJ_REQUIRE(m.files.empty(), "failed hint must block snapshot publication");
    KJ_REQUIRE(m.partnerNotifiedThrough == 0, "failed hint must block partner notification");

    // Hold hint create -> neither snapshot nor partner notice completes until hint lands.
    m.store.failCreateKey.reset();
    m.store.holdCreates = true;
    auto snapPromise = m.publishSnapshot(db0, t1, 1, 0, sets, std::nullopt, 1000);
    KJ_REQUIRE(!snapPromise.poll(wait));
    KJ_REQUIRE(m.files.empty());
    KJ_REQUIRE(m.partnerNotifiedThrough == 0);
    KJ_REQUIRE(m.store.heldCreates.size() == 1);

    m.store.releaseAllHeldCreates();
    KJ_REQUIRE(snapPromise.wait(wait));
    KJ_REQUIRE(m.files.size() == 1 && m.files[0].kind == File::SNAPSHOT && m.files[0].endCommit == 1);
    KJ_REQUIRE(m.partnerNotifiedThrough == 1);
    KJ_REQUIRE(m.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000})));
    KJ_REQUIRE(!m.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 2, 2000})));

    // Owner replaced before any small log! Cold successor rebuilds strictly from bucket files.
    m.store.setLatest(SHARD_A, 2);
    FakeAlarmSource successor;
    successor.ownedTerm = t2;
    successor.nowUnixMs = 1000;
    successor.dbs[OBJ_1] = m.rebuildFromBucket();
    KJ_REQUIRE(successor.dbs[OBJ_1].commit == 1 && successor.dbs[OBJ_1].alarmDueUnixMs == 1000);
    wakeDue(m.store, successor, SHARD_A, t2, 1000).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].opens == 1 && successor.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(successor.dbs[OBJ_1].actualFiredAtUnixMs == 1000);
  }

  // 2. Merged-log path: distinct coverage (commits 1..2 merged before commit 3 arrives),
  //    failing hint create blocks both merged-log publication and partner notification,
  //    and cold successor rebuilds strictly from the merged log in the bucket.
  {
    BucketUploadModel m;
    m.store.setLatest(SHARD_A, 1);
    m.ownerSource.ownedTerm = t1;
    const std::vector<AlarmCommit> sets = {
      AlarmCommit{t1, 1, 1000},
      AlarmCommit{t1, 2, 4000},
      AlarmCommit{t1, 3, 9000},  // after merge window
    };

    m.store.failCreateKey = key(AlarmHint{SHARD_A, OBJ_1, t1, 2, 4000});
    KJ_REQUIRE(throwsStorageFailure([&] {
      (void)m.publishMergedLog(db0, t1, 1, 2, 0, sets, std::nullopt, 4000).wait(wait);
    }));
    KJ_REQUIRE(m.files.empty(), "failed hint must block merged-log publication");
    KJ_REQUIRE(m.partnerNotifiedThrough == 0, "failed hint must block partner notification");

    m.store.failCreateKey.reset();
    KJ_REQUIRE(m.publishMergedLog(db0, t1, 1, 2, 0, sets, std::nullopt, 4000).wait(wait));
    KJ_REQUIRE(m.files.size() == 1 && m.files[0].kind == File::MERGED_LOG && m.files[0].endCommit == 2);
    KJ_REQUIRE(m.partnerNotifiedThrough == 2);
    KJ_REQUIRE(m.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000})));
    KJ_REQUIRE(m.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 2, 4000})));
    KJ_REQUIRE(!m.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 3, 9000})));

    // Cold successor rebuilds from merged log 1..2 (reconciles stale hint 1 at t=1000, fires at t=4000).
    m.store.setLatest(SHARD_A, 2);
    FakeAlarmSource successor;
    successor.ownedTerm = t2;
    successor.dbs[OBJ_1] = m.rebuildFromBucket();
    KJ_REQUIRE(successor.dbs[OBJ_1].commit == 2 && successor.dbs[OBJ_1].alarmDueUnixMs == 4000);

    successor.nowUnixMs = 1000;
    wakeDue(m.store, successor, SHARD_A, t2, 1000).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].firedCount == 0);
    KJ_REQUIRE(m.store.hintsFor(SHARD_A, OBJ_1).size() == 1);

    successor.nowUnixMs = 4000;
    wakeDue(m.store, successor, SHARD_A, t2, 4000).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(successor.dbs[OBJ_1].actualFiredAtUnixMs == 4000);
  }
}

void testCancelReconcileTakeoverAndReplacement(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};
  const Object obj1{NS_A, OBJ_1};
  const Database db0{obj1, 0};

  BucketUploadModel m;
  m.store.setLatest(SHARD_A, 1);
  m.ownerSource.ownedTerm = t1;
  m.ownerSource.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 1000, .cutReady = true};

  // Commit 1 sets alarm A (due=1000); small log 1..1 published.
  KJ_REQUIRE(m.publishSmallLog(db0, t1, 1, 1, 0, {AlarmCommit{t1, 1, 1000}}, 1000).wait(wait));
  const AlarmHint cancelledHint{SHARD_A, OBJ_1, t1, 1, 1000};
  KJ_REQUIRE(m.store.objects.contains(key(cancelledHint)));

  // Commit 2 cancels alarm A; small log 2..2 published; reconcile removes obsolete hint.
  KJ_REQUIRE(m.publishSmallLog(db0, t1, 2, 2, 1, {AlarmCommit{t1, 1, 1000}}, std::nullopt).wait(wait));
  reconcileHints(m.store, m.ownerSource, SHARD_A, obj1, t1, AlarmState{2, std::nullopt}).wait(wait);
  KJ_REQUIRE(!m.store.objects.contains(key(cancelledHint)));

  // Commit 3 sets alarm B (due=5000); small log 3..3 published.
  const AlarmCommit survivingSet{t1, 3, 5000};
  KJ_REQUIRE(m.publishSmallLog(db0, t1, 3, 3, 2, {AlarmCommit{t1, 1, 1000}, survivingSet}, 5000).wait(wait));
  const AlarmHint survivingHint{SHARD_A, OBJ_1, t1, 3, 5000};
  KJ_REQUIRE(m.store.objects.contains(key(survivingHint)));

  // Takeover to term 2, then replace small logs 1..3 with a snapshot covering 1..3.
  m.store.setLatest(SHARD_A, 2);
  m.ownerSource.ownedTerm = t2;
  KJ_REQUIRE(m.publishSnapshot(db0, t2, 3, 3, {AlarmCommit{t1, 1, 1000}, survivingSet},
      survivingSet, 5000).wait(wait));

  KJ_REQUIRE(!m.store.objects.contains(key(cancelledHint)), "replacement must never recreate cancelled hint");
  KJ_REQUIRE(m.store.objects.contains(key(survivingHint)), "surviving alarm B must remain protected");

  // Cold successor rebuilds strictly from bucket snapshot: cold at t=1000, fires at t=5000!
  FakeAlarmSource successor;
  successor.ownedTerm = t2;
  successor.dbs[OBJ_1] = m.rebuildFromBucket();
  successor.nowUnixMs = 1000;
  wakeDue(m.store, successor, SHARD_A, t2, 1000).wait(wait);
  KJ_REQUIRE(successor.dbs[OBJ_1].opens == 0, "no obsolete hint may wake at cancelled time");

  successor.nowUnixMs = 5000;
  wakeDue(m.store, successor, SHARD_A, t2, 5000).wait(wait);
  KJ_REQUIRE(successor.dbs[OBJ_1].opens == 1 && successor.dbs[OBJ_1].firedCount == 1);
  KJ_REQUIRE(successor.dbs[OBJ_1].actualFiredAtUnixMs == 5000);
  KJ_REQUIRE(m.store.hintsFor(SHARD_A, OBJ_1).empty());
}

void testExhaustiveInterleavings(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};
  const Term t3{WRITE_GENERATION, 3};
  const Object obj1{NS_A, OBJ_1};
  const Database db0{obj1, 0};
  const Database dbFacet{obj1, 1};

  enum class Scenario { SET_ONLY, SET_THEN_RESCHEDULE, SET_THEN_CANCEL, SET_CANCEL_REUSE_SAME_TIME };
  enum class DelayPoint { NONE, BEFORE_OPEN, AFTER_OPEN, AFTER_FIRST_WAKE };
  const std::array<Scenario, 4> scenarios = {
    Scenario::SET_ONLY,
    Scenario::SET_THEN_RESCHEDULE,
    Scenario::SET_THEN_CANCEL,
    Scenario::SET_CANCEL_REUSE_SAME_TIME,
  };
  const std::array<DelayPoint, 4> delayPoints = {
    DelayPoint::NONE,
    DelayPoint::BEFORE_OPEN,
    DelayPoint::AFTER_OPEN,
    DelayPoint::AFTER_FIRST_WAKE,
  };

  uint64_t schedulesChecked = 0;

  // Exhaust combinations of:
  // - 4 alarm scenarios (set / reschedule / cancel / cancel + re-set same time),
  // - hint publication timing (published before crash vs lost before crash),
  // - 3 partner holdings (remote only, local only, both) x 2 partner answer orders (remote-first vs local-first),
  // - second takeover right after successor 1 writes bucket EpochKey::START (OPEN),
  // - independent placement of late old-owner hint write AND late old-owner hint delete
  //   across {NONE, BEFORE_OPEN, AFTER_OPEN, AFTER_FIRST_WAKE}.
  for (const auto scenario : scenarios) {
    for (const bool ownerPublishedHint : {false, true}) {
      for (const int partnerMode : {0, 1, 2}) {
        for (const bool remoteFirst : {true, false}) {
          for (const bool secondTakeoverImmediate : {false, true}) {
            for (const auto lateWriteAt : delayPoints) {
              for (const auto lateDeleteAt : delayPoints) {
                ++schedulesChecked;
                FakeHintStore store;
                store.recordEvents = false;
                store.setLatest(SHARD_A, 1);
                store.markOpenInBucket(SHARD_A, 1);

                uint64_t commit = 0;
                std::optional<uint64_t> dbAlarm;
                std::vector<AlarmHint> oldOwnerHints;

                auto recordSet = [&](uint64_t due) {
                  ++commit;
                  dbAlarm = due;
                  oldOwnerHints.push_back(AlarmHint{SHARD_A, OBJ_1, t1, commit, due});
                };
                auto recordCancel = [&]() {
                  ++commit;
                  dbAlarm = std::nullopt;
                };

                switch (scenario) {
                  case Scenario::SET_ONLY:
                    recordSet(1000);
                    break;
                  case Scenario::SET_THEN_RESCHEDULE:
                    recordSet(1000);
                    recordSet(3000);
                    break;
                  case Scenario::SET_THEN_CANCEL:
                    recordSet(1000);
                    recordCancel();
                    break;
                  case Scenario::SET_CANCEL_REUSE_SAME_TIME:
                    recordSet(1000);
                    recordCancel();
                    recordSet(1000);
                    break;
                }

                if (ownerPublishedHint) {
                  for (const auto& h : oldOwnerHints) publishHint(store, h).wait(wait);
                }

                auto applyLateAt = [&](DelayPoint stage) {
                  if (lateWriteAt == stage) {
                    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 1, 500}).wait(wait);
                  }
                  if (lateDeleteAt == stage && !oldOwnerHints.empty()) {
                    // Delayed delete of old owner's own earlier hint (never touches term 2/3 hints).
                    store.remove(oldOwnerHints.front()).wait(wait);
                  }
                };

                std::vector<Database> remotePartnerPage;
                std::vector<Database> localPartnerPage;
                if (partnerMode == 0 || partnerMode == 2) remotePartnerPage.push_back(db0);
                if (partnerMode == 1 || partnerMode == 2) localPartnerPage.push_back(db0);
                remotePartnerPage.push_back(Database{Object{NS_A, OBJ_COLD}, 1});
                localPartnerPage.push_back(dbFacet);

                // Successor 1 writes markDue hints strictly BEFORE EpochKey::START (OPEN) in bucket.
                auto runPartnerAnswer = [&](std::vector<Database> page) {
                  KJ_REQUIRE(!store.isOpenInBucket(SHARD_A, 2), "markDue must finish before bucket OPEN");
                  markDue(store, SHARD_A, t2, std::move(page), MARK_DUE_MAX_IN_FLIGHT, {}, SHARD_COUNT).wait(wait);
                };
                if (remoteFirst) {
                  runPartnerAnswer(remotePartnerPage);
                  applyLateAt(DelayPoint::BEFORE_OPEN);
                  runPartnerAnswer(localPartnerPage);
                } else {
                  runPartnerAnswer(localPartnerPage);
                  applyLateAt(DelayPoint::BEFORE_OPEN);
                  runPartnerAnswer(remotePartnerPage);
                }
                store.setLatest(SHARD_A, 2);
                store.markOpenInBucket(SHARD_A, 2);

                Term activeTerm = t2;
                if (secondTakeoverImmediate) {
                  store.setLatest(SHARD_A, 3);
                  store.markOpenInBucket(SHARD_A, 3);
                  activeTerm = t3;
                }

                applyLateAt(DelayPoint::AFTER_OPEN);

                FakeAlarmSource activeOwner;
                activeOwner.ownedTerm = activeTerm;
                activeOwner.dbs[OBJ_1] = AuthoritativeDb{.commit = commit, .alarmDueUnixMs = dbAlarm, .cutReady = true};
                activeOwner.dbs[OBJ_COLD] = AuthoritativeDb{.commit = 0, .alarmDueUnixMs = std::nullopt, .cutReady = true};

                // Wake at t=500 -> apply AFTER_FIRST_WAKE late events -> wake at t=1000 -> t=3000 -> t=4000 cleanup.
                activeOwner.nowUnixMs = 500;
                wakeDue(store, activeOwner, SHARD_A, activeTerm, 500).wait(wait);
                applyLateAt(DelayPoint::AFTER_FIRST_WAKE);

                for (const uint64_t now : {1000ull, 3000ull, 4000ull}) {
                  activeOwner.nowUnixMs = now;
                  wakeDue(store, activeOwner, SHARD_A, activeTerm, now).wait(wait);
                }

                // Verify exact authoritative firing count AND actual firing timestamp!
                const auto& finalDb = activeOwner.dbs[OBJ_1];
                if (dbAlarm.has_value()) {
                  KJ_REQUIRE(finalDb.firedCount == 1, "live alarm must fire exactly once");
                  KJ_REQUIRE(finalDb.actualFiredAtUnixMs == *dbAlarm,
                      "alarm must fire at its exact authoritative due time (not a later tick)");
                } else {
                  KJ_REQUIRE(finalDb.firedCount == 0, "cancelled alarm must never fire");
                  KJ_REQUIRE(!finalDb.actualFiredAtUnixMs.has_value());
                }
                KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty(), "all obsolete hints cleaned");
                KJ_REQUIRE(activeOwner.dbs[OBJ_COLD].opens == 0, "unrelated cold object must never open");
              }
            }
          }
        }
      }
    }
  }
  KJ_REQUIRE(schedulesChecked == 4 * 2 * 3 * 2 * 2 * 4 * 4);
}

void testScaleTenThousandDueObjects(kj::WaitScope& wait) {
  FakeHintStore store;
  store.recordEvents = false;
  store.pageSize = 1000;
  store.setLatest(SHARD_A, 1);
  const Term t1{WRITE_GENERATION, 1};

  FakeAlarmSource source;
  source.ownedTerm = t1;
  source.nowUnixMs = 5000;

  constexpr uint64_t OBJECT_COUNT = 10000;
  for (uint64_t i = 1; i <= OBJECT_COUNT; ++i) {
    const auto oid = makeObjectIdOnShard(1, i);
    store.objects.emplace(key(AlarmHint{SHARD_A, oid, t1, 1, 1000}), FORMAT_BODY);
    source.dbs.emplace(oid, AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 1000, .cutReady = true});
  }

  wakeDue(store, source, SHARD_A, t1, 5000).wait(wait);

  // Must scan the shard in exactly ceil(10000 / 1000) = 10 shard list pages (NOT O(N^2) rescans),
  // using 1 object-prefix listing per due object for reconciliation.
  KJ_REQUIRE(store.shardListCalls == 10, store.shardListCalls);
  KJ_REQUIRE(store.objectListCalls == OBJECT_COUNT, store.objectListCalls);
  KJ_REQUIRE(store.objects.empty(), "all 10,000 hints reconciled");
  uint64_t totalFired = 0;
  for (const auto& [_, db] : source.dbs) totalFired += db.firedCount;
  KJ_REQUIRE(totalFired == OBJECT_COUNT);
}

class FakeTenantResolver final: public TenantResolver {
public:
  std::map<std::string, std::string> loaded;
  std::map<std::string, ResolvedNamespace> registrations;
  std::set<std::string> deleted;
  std::set<std::string> failIoNamespaces;
  uint64_t bucketReads = 0;

  std::optional<std::string> loadedTenant(const std::string& ns) const override {
    const auto it = loaded.find(ns);
    return it == loaded.end() ? std::nullopt : std::optional<std::string>(it->second);
  }

  kj::Promise<std::optional<ResolvedNamespace>> resolveRegistration(std::string ns) override {
    ++bucketReads;
    if (failIoNamespaces.contains(ns)) failStorage("injected registration read error");
    if (deleted.contains(ns)) co_return std::nullopt;
    const auto it = registrations.find(ns);
    if (it == registrations.end()) co_return std::nullopt;
    co_return it->second;
  }
};

class FakeLocatorStore final: public LocatorStore {
public:
  std::map<std::string, std::string> objects;
  size_t pageSize = 2;
  std::set<std::pair<std::string, std::string>> failOnPrefixAndToken;
  bool holdRemoves = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldRemoves;
  std::vector<std::string> listedPrefixes;

  void releaseAllHeldRemoves() {
    while (!heldRemoves.empty()) {
      auto f = kj::mv(heldRemoves.front());
      heldRemoves.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  kj::Promise<void> createLocator(AlarmLocator locator) override {
    objects.try_emplace(key(locator), "");
    co_return;
  }

  kj::Promise<ObjectListingPage> listLocators(std::string prefix, std::string continuation,
      std::string delimiter) override {
    listedPrefixes.push_back(prefix + "|" + delimiter + "|" + continuation);
    if (failOnPrefixAndToken.contains({prefix, continuation})) {
      failStorage("injected locator listing failure for " + prefix);
    }

    std::vector<std::string> items;
    std::set<std::string> seenPrefixes;
    for (const auto& [k, _] : objects) {
      if (!k.starts_with(prefix)) continue;
      if (!delimiter.empty()) {
        const auto pos = k.find(delimiter, prefix.size());
        if (pos != std::string::npos) {
          seenPrefixes.insert(k.substr(0, pos + delimiter.size()));
          continue;
        }
      }
      items.push_back(k);
    }

    // Interleave common prefixes or objects paged by `pageSize`.
    std::vector<std::pair<bool, std::string>> combined;  // true = commonPrefix
    for (const auto& cp : seenPrefixes) combined.emplace_back(true, cp);
    for (const auto& obj : items) combined.emplace_back(false, obj);

    const size_t start = continuation.empty() ? 0 : std::stoull(continuation);
    const size_t end = std::min(combined.size(), start + std::max<size_t>(1, pageSize));
    ObjectListingPage page;
    page.dateUnixMs = 10000;
    for (size_t i = start; i < end; ++i) {
      if (combined[i].first) page.commonPrefixes.push_back(combined[i].second);
      else page.objects.push_back(ListedObject{combined[i].second, 9000, "\"e\"", 0, 10000});
    }
    if (end < combined.size()) page.nextToken = std::to_string(end);
    co_return page;
  }

  kj::Promise<bool> locatorPresent(AlarmLocator locator) override {
    co_return objects.contains(key(locator));
  }

  kj::Promise<void> removeLocator(AlarmLocator locator) override {
    const auto k = key(locator);
    if (holdRemoves) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldRemoves.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    objects.erase(k);
    co_return;
  }
};

void testColdTenantResolutionAndLocatorLifecycle(kj::WaitScope& wait) {
  // 1. Cold tenant resolution: hot, cold, deleted, missing registration, and I/O error.
  {
    FakeTenantResolver resolver;
    const std::string NS_MISSING(64, 'c');
    const std::string NS_BROKEN(64, 'd');
    resolver.loaded[NS_A] = "tenant-hot";
    resolver.registrations[NS_B] = ResolvedNamespace{"tenant-cold", SHARD_COUNT};
    resolver.failIoNamespaces.insert(NS_BROKEN);

    KJ_REQUIRE(resolveAlarmTenant(resolver, NS_A).wait(wait) == "tenant-hot" && resolver.bucketReads == 0);
    KJ_REQUIRE(resolveAlarmTenant(resolver, NS_B).wait(wait) == "tenant-cold" && resolver.bucketReads == 1);

    resolver.deleted.insert(NS_B);
    KJ_REQUIRE(!resolveAlarmTenant(resolver, NS_B).wait(wait).has_value());
    KJ_REQUIRE(!resolveAlarmTenant(resolver, NS_MISSING).wait(wait).has_value(),
        "missing registration must return nullopt");
    KJ_REQUIRE(throwsStorageFailure([&] {
      (void)resolveAlarmTenant(resolver, NS_BROKEN).wait(wait);
    }), "registration I/O failure must propagate");
  }

  // 2. Confirmed first alarm on partners with EMPTY hint directory + all stop points:
  //    stop before successor locator, stop after successor locator before OPEN,
  //    stop just after OPEN, equal-term locator untouched, and held old delete across term 7.
  {
    FakeHintStore hintStore;
    FakeLocatorStore locStore;
    const Term t5{WRITE_GENERATION, 5};
    const Term t6{WRITE_GENERATION, 6};
    const Term t7{WRITE_GENERATION, 7};
    const std::string p5(32, '5'), p6(32, '6'), p7(32, '7'), p9(32, '9'), pOther(32, 'e');

    hintStore.setLatest(SHARD_A, 5);
    hintStore.markOpenInBucket(SHARD_A, 5);

    FakeAlarmSource owner5;
    owner5.shard = SHARD_A;
    owner5.ownedTerm = t5;
    const AlarmLocator loc5{"node-5", 1, SHARD_A, 5, p5};
    const AlarmLocator loc6{"node-6", 2, SHARD_A, 6, p6};
    const AlarmLocator loc7{"node-7", 3, SHARD_A, 7, p7};
    const AlarmLocator locHigher{"node-9", 9, SHARD_A, 9, p9};
    const AlarmLocator locOtherShard{"node-8", 8, SHARD_B, 4, pOther};

    // Term 5 publishes its locator; first alarm is confirmed on partners BEFORE any hint exists!
    KJ_REQUIRE(publishLocator(locStore, hintStore, owner5, loc5).wait(wait));
    KJ_REQUIRE(hintStore.hintsFor(SHARD_A, OBJ_1).empty(), "no hint in bucket yet");
    locStore.createLocator(locHigher).wait(wait);
    locStore.createLocator(locOtherShard).wait(wait);

    auto confirmOpen = [&](Shard s, Term t) -> kj::Promise<bool> {
      co_return hintStore.isOpenInBucket(s, t.number);
    };
    auto discoverFor = [&](const std::set<std::pair<std::string, uint64_t>>& scanOwners) {
      std::vector<AlarmLocator> found;
      discoverLostOwnerLocators(locStore,
          [&](const std::string& n, uint64_t e) { return scanOwners.contains({n, e}); },
          [&](AlarmLocator loc) -> kj::Promise<void> { found.push_back(loc); co_return; }).wait(wait);
      return found;
    };

    // Owner 5 stops before any hint! Discovery STILL finds loc5 with no client request.
    {
      const auto found = discoverFor({{"node-5", 1}});
      KJ_REQUIRE(found.size() == 1 && found[0] == loc5);
    }

    // Successor (term 6) acquires term 6 (NOT open yet, NO loc6 yet).
    hintStore.setLatest(SHARD_A, 6);
    FakeAlarmSource owner6;
    owner6.shard = SHARD_A;
    owner6.ownedTerm = t6;

    // Stop point A: attempt retirement BEFORE publishing loc6 (and with empty hint dir!) -> loc5 MUST STAY!
    retireObsoleteLocators(locStore, hintStore, owner6, SHARD_A, t6, loc6, confirmOpen, {loc5}).wait(wait);
    KJ_REQUIRE(locStore.objects.contains(key(loc5)),
        "must not retire predecessor locator before replacement locator is confirmed");
    retireObsoleteLocators(locStore, hintStore, owner6, SHARD_A, t6, std::nullopt, confirmOpen, {loc5}).wait(wait);
    KJ_REQUIRE(locStore.objects.contains(key(loc5)),
        "empty hint directory alone must never retire live namespace locator");
    {
      const auto found = discoverFor({{"node-5", 1}, {"node-6", 2}});
      KJ_REQUIRE(found.size() == 1 && found[0] == loc5);
    }

    // Term 6 publishes and confirms loc6 BEFORE OPEN (allowed by locator proposal).
    KJ_REQUIRE(publishLocator(locStore, hintStore, owner6, loc6).wait(wait));
    // Stop point B: loc6 exists, but term 6 is NOT OPEN yet -> loc5 MUST STAY!
    retireObsoleteLocators(locStore, hintStore, owner6, SHARD_A, t6, loc6, confirmOpen, {loc5}).wait(wait);
    KJ_REQUIRE(locStore.objects.contains(key(loc5)),
        "must not retire predecessor locator before later term is confirmed OPEN");
    {
      const auto found = discoverFor({{"node-5", 1}, {"node-6", 2}});
      KJ_REQUIRE(found.size() == 2);
    }

    // Stop point B2: even if term 6 IS already marked OPEN, passing an unconfirmed
    // replacement locator that is NOT present in locStore MUST still refuse retirement!
    {
      const AlarmLocator unconfirmedLoc6{"node-6", 2, SHARD_A, 6, std::string(32, 'f')};
      auto pretendOpen = [&](Shard, Term) -> kj::Promise<bool> { co_return true; };
      retireObsoleteLocators(locStore, hintStore, owner6, SHARD_A, t6, unconfirmedLoc6,
          pretendOpen, {loc5}).wait(wait);
      KJ_REQUIRE(locStore.objects.contains(key(loc5)),
          "must not retire predecessor locator when replacement locator is not confirmed present");
    }

    // Term 6 writes pre-OPEN markDue hint from partner answer naming root OBJ_1, then opens term 6.
    markDue(hintStore, SHARD_A, t6, {Database{Object{NS_A, OBJ_1}, 0}}, 4, {}, SHARD_COUNT).wait(wait);
    hintStore.markOpenInBucket(SHARD_A, 6);

    // Hold old delete of loc5 across term 7 publication and OPEN!
    // Also pass equal-term loc6, higher-term locHigher, and locOtherShard in `previous`:
    // ONLY loc5 may be deleted!
    locStore.holdRemoves = true;
    auto retireP = retireObsoleteLocators(locStore, hintStore, owner6, SHARD_A, t6, loc6, confirmOpen,
        {loc5, loc6, locHigher, locOtherShard});
    KJ_REQUIRE(!retireP.poll(wait));
    KJ_REQUIRE(locStore.heldRemoves.size() == 1, "only strictly lower-term same-shard locator queued for delete");

    // Term 6 stops JUST AFTER OPEN; fresh successor (term 7) discovers loc6, acquires term 7,
    // confirms loc7, opens term 7, and wakes OBJ_1 using term 6's due-now hint!
    {
      const auto found = discoverFor({{"node-6", 2}});
      KJ_REQUIRE(found.size() == 1 && found[0] == loc6);
    }
    hintStore.setLatest(SHARD_A, 7);
    FakeAlarmSource owner7;
    owner7.shard = SHARD_A;
    owner7.ownedTerm = t7;
    owner7.nowUnixMs = 1000;
    owner7.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 1000, .cutReady = true};
    KJ_REQUIRE(publishLocator(locStore, hintStore, owner7, loc7).wait(wait));
    hintStore.markOpenInBucket(SHARD_A, 7);

    // Release term 6's delayed delete of loc5 across term 7 -> touches ONLY loc5; loc6 & loc7 stay!
    locStore.holdRemoves = false;
    locStore.releaseAllHeldRemoves();
    retireP.wait(wait);
    KJ_REQUIRE(!locStore.objects.contains(key(loc5)));
    KJ_REQUIRE(locStore.objects.contains(key(loc6)), "equal-term locator must remain untouched by term 6");
    KJ_REQUIRE(locStore.objects.contains(key(loc7)), "term 7 locator must remain untouched by delayed delete");
    KJ_REQUIRE(locStore.objects.contains(key(locHigher)));
    KJ_REQUIRE(locStore.objects.contains(key(locOtherShard)));

    // Term 7 wakes root OBJ_1 and fires the alarm confirmed before any hint existed on term 5!
    wakeDue(hintStore, owner7, SHARD_A, t7, 1000).wait(wait);
    KJ_REQUIRE(owner7.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(owner7.dbs[OBJ_1].actualFiredAtUnixMs == 1000);
  }

  // 3. Incremental locator delivery + skipping live owners + failing later page + released owner (§§6.2, 11).
  {
    FakeLocatorStore locStore;
    locStore.pageSize = 1;
    const std::string p1(32, '1'), p2(32, '2'), p3(32, '3'), p4(32, '4');

    const AlarmLocator tenantALost1{"dead-node-a", 1, SHARD_A, 5, p1};
    const AlarmLocator tenantALost2{"dead-node-a", 1, SHARD_A, 6, p2};
    const AlarmLocator tenantBLive1{"live-node-b", 2, SHARD_B, 7, p3};
    const AlarmLocator tenantBLive2{"live-node-b", 2, SHARD_B, 8, p4};
    const AlarmLocator releasedOwner{"released-node-c", 3, SHARD_A, 10, p1};

    locStore.createLocator(tenantALost1).wait(wait);
    locStore.createLocator(tenantALost2).wait(wait);
    locStore.createLocator(tenantBLive1).wait(wait);
    locStore.createLocator(tenantBLive2).wait(wait);
    locStore.createLocator(releasedOwner).wait(wait);

    // (a) Fail page 2 of live-node-b: live-node-b must be SKIPPED completely by delimiter listing,
    //     so Tenant A AND released-node-c both reach takeover cleanly without error!
    const std::string liveEpochPrefix = alarmWakePrefix("live-node-b") + "00000000000000000002/";
    locStore.failOnPrefixAndToken.insert({liveEpochPrefix, ""});
    locStore.failOnPrefixAndToken.insert({liveEpochPrefix, "1"});

    std::vector<AlarmLocator> delivered;
    discoverLostOwnerLocators(locStore,
        [](const std::string& node, uint64_t epoch) {
          // Lost node-a and released node-c are scanned; live node-b is skipped.
          return (node == "dead-node-a" && epoch == 1) || (node == "released-node-c" && epoch == 3);
        },
        [&](AlarmLocator loc) -> kj::Promise<void> {
          delivered.push_back(loc);
          co_return;
        }).wait(wait);

    KJ_REQUIRE(delivered.size() == 3);
    KJ_REQUIRE(delivered[0] == tenantALost1);
    KJ_REQUIRE(delivered[1] == tenantALost2);
    KJ_REQUIRE(delivered[2] == releasedOwner);

    // (b) Fail page 2 of dead-node-a itself: page 1's candidate (tenantALost1) MUST ALREADY
    //     be delivered to onCandidate BEFORE page 2 fails on every retry!
    const std::string deadEpochPrefix = alarmWakePrefix("dead-node-a") + "00000000000000000001/";
    locStore.failOnPrefixAndToken.insert({deadEpochPrefix, "1"});

    std::vector<AlarmLocator> incrementalDelivered;
    bool tenantAReachedTakeover = false;
    KJ_REQUIRE(throwsStorageFailure([&] {
      discoverLostOwnerLocators(locStore,
          [](const std::string& node, uint64_t epoch) { return node == "dead-node-a" && epoch == 1; },
          [&](AlarmLocator loc) -> kj::Promise<void> {
            incrementalDelivered.push_back(loc);
            if (loc == tenantALost1) tenantAReachedTakeover = true;
            co_return;
          }).wait(wait);
    }));
    KJ_REQUIRE(tenantAReachedTakeover,
        "page-1 candidate must be delivered and reach takeover before page-2 failure");
    KJ_REQUIRE(incrementalDelivered.size() == 1 && incrementalDelivered[0] == tenantALost1);
  }
}

// In-memory SingleAttemptHintBackend for testing makeHintStore(SingleAttemptHintBackend&, ...)
// including 503 + absent read-back + lease expiry (no internal retry PUT!), 412/409,
// observed `.deleted` namespace blocking, and cycling `latest()` with higher epoch on page 3.
class FakeSingleAttemptBackend final: public SingleAttemptHintBackend {
public:
  std::map<std::string, std::string> objects;
  uint64_t createAttempts = 0;
  uint64_t existsCalls = 0;
  uint64_t removeCalls = 0;
  size_t pageSize = 2;

  std::optional<std::string> return409OnceForKey;
  std::optional<std::string> return503OnceForKey;
  bool persistBefore503 = false;
  std::function<void()> onBeforeExists;
  bool injectLatestCycleWithHigherEpoch = false;
  uint64_t latestListCalls = 0;

  kj::Promise<CreateResult> createOnce(std::string key, std::string bytes) override {
    ++createAttempts;
    if (return503OnceForKey && *return503OnceForKey == key) {
      return503OnceForKey.reset();
      if (persistBefore503) objects.try_emplace(key, std::move(bytes));
      auto err = storageFailure(kj::Exception::Type::OVERLOADED, kj::heapString("503 SlowDown"));
      markWriteOutcomeUnknown(err);
      kj::throwFatalException(kj::mv(err));
    }
    if (return409OnceForKey && *return409OnceForKey == key) {
      return409OnceForKey.reset();
      co_return CreateResult{false, 409, 10000};
    }
    if (objects.contains(key)) {
      co_return CreateResult{false, 412, 10000};
    }
    objects.emplace(std::move(key), std::move(bytes));
    co_return CreateResult{true, 200, 10000};
  }

  kj::Promise<bool> exists(std::string key) override {
    ++existsCalls;
    if (onBeforeExists) onBeforeExists();
    co_return objects.contains(key);
  }

  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t maxKeys,
      std::string token, std::string, std::string startAfter) override {
    if (injectLatestCycleWithHigherEpoch && prefix == epochsPrefix(SHARD_A)) {
      ++latestListCalls;
      KJ_REQUIRE(latestListCalls <= 4, "latest() failed to stop on repeating continuation token");
      ObjectListingPage page;
      if (token.empty()) {
        page.nextToken = "tok-a";
      } else if (token == "tok-a") {
        page.nextToken = "tok-b";
      } else {
        // Page 3 repeats tok-a AND includes a higher epoch! Must throw storage failure, NOT return false!
        page.nextToken = "tok-a";
        page.objects.push_back(ListedObject{key(EpochKey{SHARD_A, 99, EpochKey::TERM}), 9000, "\"e\"", 10, 10000});
      }
      co_return page;
    }

    std::vector<std::string> matched;
    for (const auto& [k, _] : objects) {
      if (!k.starts_with(prefix)) continue;
      if (!startAfter.empty() && !(k > startAfter)) continue;
      matched.push_back(k);
    }
    const size_t start = token.empty() ? 0 : std::stoull(token);
    const size_t lim = std::min<size_t>(std::max<size_t>(1, pageSize), std::max<uint32_t>(1, maxKeys));
    const size_t end = std::min(matched.size(), start + lim);
    ObjectListingPage page;
    page.dateUnixMs = 10000;
    for (size_t i = start; i < end; ++i) {
      page.objects.push_back(ListedObject{matched[i], 9000, "\"e\"", objects.at(matched[i]).size(), 10000});
    }
    if (end < matched.size()) page.nextToken = std::to_string(end);
    co_return page;
  }

  kj::Promise<void> remove(std::string key) override {
    ++removeCalls;
    objects.erase(key);
    co_return;
  }
};

// Minimal in-process S3 HTTP service for testing makeLocatorStore through real
// coworkerd::ObjectStore HTTP calls, denying all GET/HEAD under alarm-wake/by-owner/
// to match docker/entrypoint.sh:308-309 (List + Write only).
class MiniS3Service final: public kj::HttpService {
public:
  std::map<std::string, std::string> objects;
  bool denyReadsUnderAlarmWake = true;
  uint64_t deniedReadCalls = 0;
  uint64_t putCalls = 0;
  std::optional<std::string> failPutWith503OnceKey;
  std::optional<std::string> dropReplyOnceKey;
  bool persistOnFailedPut = false;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders&, kj::AsyncInputStream& requestBody,
      kj::HttpService::Response& response) override {
    auto bodyBytes = co_await requestBody.readAllText();
    const std::string target(url.cStr());
    const auto qpos = target.find('?');
    const auto path = target.substr(0, qpos);
    const auto query = qpos == std::string::npos ? std::string{} : target.substr(qpos + 1);

    auto queryParam = [&](const std::string& name) -> std::string {
      size_t pos = 0;
      const std::string needle = name + "=";
      while (pos < query.size()) {
        const auto amp = query.find('&', pos);
        const auto part = query.substr(pos, amp == std::string::npos ? std::string::npos : amp - pos);
        if (part.starts_with(needle)) {
          std::string raw = part.substr(needle.size());
          std::string decoded;
          for (size_t i = 0; i < raw.size(); ++i) {
            if (raw[i] == '%' && i + 2 < raw.size()) {
              const auto hex = raw.substr(i + 1, 2);
              decoded.push_back(static_cast<char>(std::stoul(hex, nullptr, 16)));
              i += 2;
            } else {
              decoded.push_back(raw[i]);
            }
          }
          return decoded;
        }
        if (amp == std::string::npos) break;
        pos = amp + 1;
      }
      return {};
    };

    const std::string bucketPrefix = "/coworkerd/";
    const std::string objKey = path.starts_with(bucketPrefix) ? path.substr(bucketPrefix.size()) : std::string{};

    kj::HttpHeaders out(table);
    out.setPtr(dateHeader, "Sun, 13 Dec 2026 12:00:00 GMT");

    auto sendReply = [&](uint status, kj::StringPtr statusText, std::string payload) -> kj::Promise<void> {
      auto stream = response.send(status, statusText, out, payload.size());
      if (payload.empty()) return kj::READY_NOW;
      auto owned = kj::heapString(payload.data(), payload.size());
      auto bytes = owned.asBytes();
      auto promise = stream->write(bytes);
      return promise.attach(kj::mv(stream), kj::mv(owned));
    };

    // Bucket ListObjectsV2 (GET /coworkerd/?list-type=2...)
    if (method == kj::HttpMethod::GET && objKey.empty()) {
      const auto prefix = queryParam("prefix");
      const auto delimiter = queryParam("delimiter");
      const auto startAfter = queryParam("start-after");
      const auto token = queryParam("continuation-token");
      const auto maxKeysStr = queryParam("max-keys");
      const size_t reqMax = maxKeysStr.empty() ? 2 : std::min<size_t>(2, std::stoull(maxKeysStr));

      std::vector<std::string> matchedObjs;
      std::set<std::string> commonPrefixes;
      for (const auto& [k, _] : objects) {
        if (!k.starts_with(prefix)) continue;
        if (!startAfter.empty() && !(k > startAfter)) continue;
        if (!delimiter.empty()) {
          const auto pos = k.find(delimiter, prefix.size());
          if (pos != std::string::npos) {
            commonPrefixes.insert(k.substr(0, pos + delimiter.size()));
            continue;
          }
        }
        matchedObjs.push_back(k);
      }

      std::vector<std::pair<bool, std::string>> entries;
      for (const auto& cp : commonPrefixes) entries.emplace_back(true, cp);
      for (const auto& k : matchedObjs) entries.emplace_back(false, k);

      const size_t start = token.empty() ? 0 : std::stoull(token);
      const size_t end = std::min(entries.size(), start + std::max<size_t>(1, reqMax));
      std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>";
      xml += "<IsTruncated>";
      xml += (end < entries.size() ? "true" : "false");
      xml += "</IsTruncated>";
      if (end < entries.size()) {
        xml += "<NextContinuationToken>" + std::to_string(end) + "</NextContinuationToken>";
      }
      for (size_t i = start; i < end; ++i) {
        if (entries[i].first) {
          xml += "<CommonPrefixes><Prefix>" + entries[i].second + "</Prefix></CommonPrefixes>";
        } else {
          xml += "<Contents><Key>" + entries[i].second + "</Key>"
                 "<LastModified>2026-12-13T11:59:00.000Z</LastModified>"
                 "<ETag>\"abc\"</ETag><Size>" + std::to_string(objects.at(entries[i].second).size()) +
                 "</Size></Contents>";
        }
      }
      xml += "</ListBucketResult>";
      co_await sendReply(200, "OK", std::move(xml));
      co_return;
    }

    // Deny ALL object GET/HEAD under alarm-wake/by-owner/ (List + Write only!).
    if ((method == kj::HttpMethod::GET || method == kj::HttpMethod::HEAD) &&
        denyReadsUnderAlarmWake && objKey.starts_with(alarmWakePrefix())) {
      ++deniedReadCalls;
      co_await sendReply(403, "Forbidden", "<Error><Code>AccessDenied</Code></Error>");
      co_return;
    }

    if (method == kj::HttpMethod::HEAD) {
      if (objects.contains(objKey)) co_await sendReply(200, "OK", "");
      else co_await sendReply(404, "Not Found", "");
      co_return;
    }

    if (method == kj::HttpMethod::GET) {
      const auto it = objects.find(objKey);
      if (it == objects.end()) co_await sendReply(404, "Not Found", "");
      else co_await sendReply(200, "OK", it->second);
      co_return;
    }

    if (method == kj::HttpMethod::PUT) {
      ++putCalls;
      if (dropReplyOnceKey && *dropReplyOnceKey == objKey) {
        dropReplyOnceKey.reset();
        if (persistOnFailedPut) {
          objects[objKey] = std::string(bodyBytes.cStr(), bodyBytes.size());
        }
        // Abort the HTTP response without replying to simulate a lost reply.
        KJ_FAIL_ASSERT("simulated lost PUT reply");
      }
      if (failPutWith503OnceKey && *failPutWith503OnceKey == objKey) {
        failPutWith503OnceKey.reset();
        if (persistOnFailedPut) {
          objects[objKey] = std::string(bodyBytes.cStr(), bodyBytes.size());
        }
        co_await sendReply(503, "Service Unavailable", "<Error><Code>SlowDown</Code></Error>");
        co_return;
      }
      objects[objKey] = std::string(bodyBytes.cStr(), bodyBytes.size());
      co_await sendReply(200, "OK", "");
      co_return;
    }

    if (method == kj::HttpMethod::DELETE) {
      objects.erase(objKey);
      co_await sendReply(204, "No Content", "");
      co_return;
    }

    co_await sendReply(405, "Method Not Allowed", "");
  }

  kj::HttpHeaderTable::Builder tableBuilder;
  kj::HttpHeaderId dateHeader = tableBuilder.add("Date");
  kj::Own<kj::HttpHeaderTable> tableOwned = tableBuilder.build();
  const kj::HttpHeaderTable& table = *tableOwned;
};

void testSingleAttemptHintAndLocatorAdapters(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;

  // 1. SingleAttemptHintStore: lease checks before every write/delete, NO internal replay
  //    after 503 + absent read-back + lease expiry, 412/409 handling, `.deleted` caching,
  //    and A->B->A cycle detection in latest() even when page 3 contains a higher epoch!
  {
    FakeSingleAttemptBackend backend;
    bool leaseAlive = true;
    KJ_REQUIRE(throwsInvalidArgument([&] {
      (void)makeHintStore(backend, "", [&]() { return leaseAlive; });
    }));

    auto hintStore = makeHintStore(backend, FORMAT_BODY, [&]() { return leaseAlive; });
    const Term t2{WRITE_GENERATION, 2};
    const AlarmHint h1{SHARD_A, OBJ_1, t2, 1, 1000};
    const AlarmHint h2{SHARD_A, OBJ_1, t2, 2, 2000};
    const AlarmHint h3{SHARD_A, OBJ_2, t2, 1, 3000};

    // 200 -> OK; 412 -> OK; 409 + exists -> OK; 409 + absent -> storage failure without replay.
    hintStore->createOnce(h1).wait(wait);
    hintStore->createOnce(h1).wait(wait);
    KJ_REQUIRE(backend.objects.at(key(h1)) == FORMAT_BODY);

    backend.return409OnceForKey = key(h1);
    hintStore->createOnce(h1).wait(wait);

    backend.return409OnceForKey = key(h2);
    const uint64_t attemptsBefore409 = backend.createAttempts;
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->createOnce(h2).wait(wait); }));
    KJ_REQUIRE(backend.createAttempts == attemptsBefore409 + 1, "409 + absent must not replay PUT");

    // 503 + absent read-back + lease expiry -> ZERO second PUT sent!
    backend.return503OnceForKey = key(h2);
    backend.persistBefore503 = false;
    backend.onBeforeExists = [&]() { leaseAlive = false; };
    const uint64_t attemptsBefore503 = backend.createAttempts;
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->createOnce(h2).wait(wait); }));
    KJ_REQUIRE(backend.createAttempts == attemptsBefore503 + 1,
        "503 + absent read-back must never replay PUT internally");
    // Caller retry with expired lease is refused before any backend write!
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->createOnce(h2).wait(wait); }));
    KJ_REQUIRE(backend.createAttempts == attemptsBefore503 + 1);

    // 503 where key DID land -> read-only exists confirms presence without second PUT!
    leaseAlive = true;
    backend.onBeforeExists = nullptr;
    backend.return503OnceForKey = key(h2);
    backend.persistBefore503 = true;
    hintStore->createOnce(h2).wait(wait);
    KJ_REQUIRE(backend.createAttempts == attemptsBefore503 + 2);
    KJ_REQUIRE(backend.objects.contains(key(h2)));

    hintStore->createOnce(h3).wait(wait);

    // Object-prefix listing returns only OBJ_1's hints without scanning OBJ_2.
    auto objPage = hintStore->listObject(SHARD_A, OBJ_1, "").wait(wait);
    KJ_REQUIRE(objPage.objects.size() == 2 && objPage.nextToken.empty());

    // Multi-page latest() checks: missing term -> false; own term -> true; higher term on page 2 -> false.
    KJ_REQUIRE(!hintStore->latest(SHARD_A, t2).wait(wait));
    backend.objects[key(EpochKey{SHARD_A, 2, EpochKey::TERM})] = FORMAT_BODY;
    backend.objects[key(EpochKey{SHARD_A, 2, EpochKey::START})] = FORMAT_BODY;
    backend.objects[key(EpochKey{SHARD_A, 2, EpochKey::RELEASED})] = FORMAT_BODY;
    KJ_REQUIRE(hintStore->latest(SHARD_A, t2).wait(wait));

    // A -> B -> A continuation cycle with a higher epoch on page 3 MUST throw storage failure,
    // NOT return false!
    backend.injectLatestCycleWithHigherEpoch = true;
    KJ_REQUIRE(throwsStorageFailure([&] {
      (void)hintStore->latest(SHARD_A, t2).wait(wait);
    }), "latest() must detect repeated token before returning false on higher epoch");
    KJ_REQUIRE(backend.latestListCalls == 3);
    backend.injectLatestCycleWithHigherEpoch = false;

    backend.objects[key(EpochKey{SHARD_A, 3, EpochKey::TERM})] = FORMAT_BODY;
    KJ_REQUIRE(!hintStore->latest(SHARD_A, t2).wait(wait));
    KJ_REQUIRE(hintStore->latest(SHARD_A, Term{WRITE_GENERATION, 3}).wait(wait));

    // `.deleted` mark makes latest() return false AND blocks further writes/deletes below namespace,
    // including stopping a whole wakeDue shard scan across two objects!
    {
      FakeSingleAttemptBackend delBackend;
      auto delStore = makeHintStore(delBackend, FORMAT_BODY);
      delBackend.objects[key(EpochKey{SHARD_A, 1, EpochKey::TERM})] = FORMAT_BODY;
      const Term t1{WRITE_GENERATION, 1};
      delStore->createOnce(AlarmHint{SHARD_A, OBJ_1, t1, 0, 0}).wait(wait);
      delStore->createOnce(AlarmHint{SHARD_A, OBJ_2, t1, 0, 0}).wait(wait);

      FakeAlarmSource src;
      src.ownedTerm = t1;
      src.nowUnixMs = 1000;
      src.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 5000, .cutReady = true};
      src.dbs[OBJ_2] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 6000, .cutReady = true};
      // Insert `.deleted` before OBJ_1's latest() exists check while local ownership still holds.
      delBackend.onBeforeExists = [&]() {
        delBackend.objects[state::key(state::NamespaceKey{NS_A, true})] = FORMAT_BODY;
      };
      wakeDue(*delStore, src, SHARD_A, t1, 1000).wait(wait);
      KJ_REQUIRE(src.dbs[OBJ_2].opens == 0, "SingleAttemptHintStore .deleted must stop whole shard");
      KJ_REQUIRE(!delBackend.objects.contains(key(AlarmHint{SHARD_A, OBJ_2, t1, 1, 6000})));
    }

    backend.objects[state::key(state::NamespaceKey{NS_A, true})] = FORMAT_BODY;
    KJ_REQUIRE(!hintStore->latest(SHARD_A, Term{WRITE_GENERATION, 3}).wait(wait));
    const uint64_t createsAfterDelete = backend.createAttempts;
    const uint64_t removesAfterDelete = backend.removeCalls;
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->createOnce(AlarmHint{SHARD_A, OBJ_3, t2, 1, 100}).wait(wait); }));
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->remove(h2).wait(wait); }));
    KJ_REQUIRE(backend.createAttempts == createsAfterDelete);
    KJ_REQUIRE(backend.removeCalls == removesAfterDelete);
  }

  // 2. Real ObjectStore + makeLocatorStore over loopback MiniS3Service with ALL
  //    GET/HEAD denied (403) under alarm-wake/by-owner/ (List + Write only!).
  {
    auto& network = io.provider->getNetwork();
    auto& timer = io.provider->getTimer();

    MiniS3Service s3;
    kj::HttpServer server(timer, s3.table, s3);
    auto listener = network.parseAddress("127.0.0.1", 0).wait(wait)->listen();
    const uint16_t port = listener->getPort();
    auto serving = server.listenHttp(*listener).eagerlyEvaluate(nullptr);

    ObjectStoreConfig cfg;
    cfg.backend = "s3";
    cfg.endpoint = "http://127.0.0.1:" + std::to_string(port);
    cfg.bucket = "coworkerd";
    cfg.accessKey = "test-only";
    cfg.secretKey = "test-only";

    ObjectStore objectStore(cfg, network, timer);
    bool leaseAlive = true;
    auto locStore = makeLocatorStore(objectStore, [&]() { return leaseAlive; });

    const AlarmLocator locPersisted{"node-1", 5, SHARD_A, 3, std::string(32, 'a')};
    const AlarmLocator locAbsent{"node-1", 5, SHARD_A, 4, std::string(32, 'b')};
    const AlarmLocator locLive{"node-2", 6, SHARD_B, 7, std::string(32, 'c')};

    // Lost PUT reply (503) WITH locator persisted -> confirmed via exact List only (ZERO GET/HEAD!).
    s3.failPutWith503OnceKey = key(locPersisted);
    s3.persistOnFailedPut = true;
    locStore->createLocator(locPersisted).wait(wait);
    KJ_REQUIRE(s3.putCalls == 1, "must not replay PUT after exact-list confirmation");
    KJ_REQUIRE(s3.deniedReadCalls == 0, "must never issue GET or HEAD under alarm-wake/by-owner/");
    KJ_REQUIRE(locStore->locatorPresent(locPersisted).wait(wait));
    KJ_REQUIRE(s3.deniedReadCalls == 0);

    // Literal dropped-connection lost PUT reply WITH locator persisted -> confirmed via exact List only!
    const AlarmLocator locDropPersisted{"node-1", 5, SHARD_A, 2, std::string(32, 'd')};
    s3.dropReplyOnceKey = key(locDropPersisted);
    s3.persistOnFailedPut = true;
    locStore->createLocator(locDropPersisted).wait(wait);
    KJ_REQUIRE(s3.deniedReadCalls == 0);
    KJ_REQUIRE(locStore->locatorPresent(locDropPersisted).wait(wait));
    locStore->removeLocator(locDropPersisted).wait(wait);

    // Literal dropped-connection lost PUT reply WITHOUT locator persisted -> MUST fail (never accept unproved name!).
    s3.dropReplyOnceKey = key(locAbsent);
    s3.persistOnFailedPut = false;
    const uint64_t putsBeforeDrop = s3.putCalls;
    KJ_REQUIRE(throwsStorageFailure([&] { locStore->createLocator(locAbsent).wait(wait); }));
    KJ_REQUIRE(s3.putCalls == putsBeforeDrop + 1, "dropped reply must never replay PUT without lease check");
    KJ_REQUIRE(s3.deniedReadCalls == 0);
    KJ_REQUIRE(!locStore->locatorPresent(locAbsent).wait(wait));

    // Lost PUT reply (503) WITHOUT locator persisted -> MUST fail (never accept unproved name!),
    // single PUT attempt only, ZERO GET/HEAD!
    s3.failPutWith503OnceKey = key(locAbsent);
    s3.persistOnFailedPut = false;
    const uint64_t putsBefore = s3.putCalls;
    KJ_REQUIRE(throwsStorageFailure([&] { locStore->createLocator(locAbsent).wait(wait); }));
    KJ_REQUIRE(s3.putCalls == putsBefore + 1, "must never replay PUT internally without lease check");
    KJ_REQUIRE(s3.deniedReadCalls == 0);
    KJ_REQUIRE(!locStore->locatorPresent(locAbsent).wait(wait));

    // Expired lease blocks locator write and remove before any HTTP request.
    leaseAlive = false;
    const uint64_t putsBeforeExpired = s3.putCalls;
    KJ_REQUIRE(throwsStorageFailure([&] { locStore->createLocator(locLive).wait(wait); }));
    KJ_REQUIRE(throwsStorageFailure([&] { locStore->removeLocator(locPersisted).wait(wait); }));
    KJ_REQUIRE(s3.putCalls == putsBeforeExpired);

    // Re-enable lease: create locLive, run delimiter-based discovery over real HTTP!
    leaseAlive = true;
    locStore->createLocator(locLive).wait(wait);
    std::vector<AlarmLocator> found;
    discoverLostOwnerLocators(*locStore,
        [](const std::string& node, uint64_t epoch) { return node == "node-1" && epoch == 5; },
        [&](AlarmLocator loc) -> kj::Promise<void> { found.push_back(loc); co_return; }).wait(wait);
    KJ_REQUIRE(found.size() == 1 && found[0] == locPersisted);
    KJ_REQUIRE(s3.deniedReadCalls == 0);

    locStore->removeLocator(locPersisted).wait(wait);
    KJ_REQUIRE(!locStore->locatorPresent(locPersisted).wait(wait));
    KJ_REQUIRE(s3.deniedReadCalls == 0);
  }
}

// Per docs/durable-data-format.md §12 (#575): a repeated continuation token
// within a scan — including A -> B -> A across empty pages — must stop
// immediately with a storage failure and never declare discovery complete.
class CyclingHintStore final: public HintStore {
public:
  uint64_t listCalls = 0;

  kj::Promise<void> createOnce(AlarmHint) override { co_return; }
  kj::Promise<ObjectListingPage> list(Shard, std::string continuation) override {
    ++listCalls;
    KJ_REQUIRE(listCalls <= 4, "cycle detection failed to stop scan");
    ObjectListingPage page;
    if (continuation.empty()) page.nextToken = "tok-a";
    else if (continuation == "tok-a") page.nextToken = "tok-b";
    else page.nextToken = "tok-a";
    co_return page;
  }
  kj::Promise<bool> latest(Shard, Term) override { co_return true; }
  kj::Promise<void> remove(AlarmHint) override { co_return; }
};

class CyclingLocatorStore final: public LocatorStore {
public:
  uint64_t listCalls = 0;

  kj::Promise<void> createLocator(AlarmLocator) override { co_return; }
  kj::Promise<ObjectListingPage> listLocators(std::string, std::string continuation, std::string) override {
    ++listCalls;
    KJ_REQUIRE(listCalls <= 4, "cycle detection failed to stop locator scan");
    ObjectListingPage page;
    if (continuation.empty()) page.nextToken = "loc-a";
    else if (continuation == "loc-a") page.nextToken = "loc-b";
    else page.nextToken = "loc-a";
    co_return page;
  }
  kj::Promise<bool> locatorPresent(AlarmLocator) override { co_return false; }
  kj::Promise<void> removeLocator(AlarmLocator) override { co_return; }
};

void testContinuationTokenCycleDetection(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  FakeAlarmSource source;
  source.ownedTerm = t1;
  source.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = std::nullopt, .cutReady = true};

  {
    CyclingHintStore cyclic;
    KJ_REQUIRE(throwsStorageFailure([&] { wakeDue(cyclic, source, SHARD_A, t1, 1000).wait(wait); }));
    KJ_REQUIRE(cyclic.listCalls == 3);
  }
  {
    CyclingHintStore cyclic;
    KJ_REQUIRE(throwsStorageFailure([&] {
      reconcileHints(cyclic, source, SHARD_A, Object{NS_A, OBJ_1}, t1, AlarmState{1, std::nullopt}).wait(wait);
    }));
    KJ_REQUIRE(cyclic.listCalls == 3);
  }
  {
    CyclingLocatorStore cyclic;
    bool completed = false;
    KJ_REQUIRE(throwsStorageFailure([&] {
      discoverLostOwnerLocators(cyclic,
          [](const std::string&, uint64_t) { return true; },
          [](AlarmLocator) -> kj::Promise<void> { co_return; }).wait(wait);
      completed = true;
    }));
    KJ_REQUIRE(!completed, "repeating continuation token must never declare discovery complete");
    KJ_REQUIRE(cyclic.listCalls == 3);
  }
}

}  // namespace
}  // namespace coworkerd::data

int main() {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  coworkerd::data::testHintFormattingGenerationAndPlacement(wait);
  coworkerd::data::testEarliestDueAcrossPagesSplitObjectsAndColdObjects(wait);
  coworkerd::data::testMarkDueTakeoverBoundedCountsLeaseExpiryAndFacets(wait);
  coworkerd::data::testPublishHintsBeforeUploadBorrowAndReplacement(wait);
  coworkerd::data::testReconcileOrderingNamespaceDeletionAndErrorPropagation(wait);
  coworkerd::data::testSnapshotAndMergedLogSeparateBucketModels(wait);
  coworkerd::data::testCancelReconcileTakeoverAndReplacement(wait);
  coworkerd::data::testExhaustiveInterleavings(wait);
  coworkerd::data::testScaleTenThousandDueObjects(wait);
  coworkerd::data::testColdTenantResolutionAndLocatorLifecycle(wait);
  coworkerd::data::testSingleAttemptHintAndLocatorAdapters(io);
  coworkerd::data::testContinuationTokenCycleDetection(wait);
  return 0;
}
