#include "alarm-hints.h"
#include "confirmed-alarm.h"
#include "object-hints.h"
#include "state/keys.h"

#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cctype>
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
const Shard SHARD_A2{NS_A, 2};
const Shard SHARD_B{NS_B, 2};
const std::string FORMAT_BODY = R"({"format":7})";

std::function<bool()> alwaysValidLease() {
  return []() { return true; };
}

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
const std::string OBJ_SHARD_A2 = makeObjectIdOnShard(2, 1);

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
// failure injection, and namespace deletion marks (shared via namespaceDeleted).
class FakeHintStore final: public HintStore {
public:
  std::map<std::string, std::string> objects;
  std::map<std::pair<std::string, uint32_t>, uint64_t> latestTerms;
  std::set<std::string> deletedNamespaces;
  std::set<std::string> observedDeletedNamespaces;
  std::vector<Event> events;

  size_t pageSize = 1000;
  size_t currentInFlightCreates = 0;
  size_t peakInFlightCreates = 0;
  uint64_t totalCreateCalls = 0;
  std::map<std::string, uint64_t> createCallsByKey;
  uint64_t shardListCalls = 0;
  uint64_t objectListCalls = 0;
  uint64_t latestCalls = 0;
  uint64_t totalRemoveCalls = 0;
  bool recordEvents = true;

  bool holdCreates = false;
  bool holdCreateReplies = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldCreates;
  bool holdDeletes = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldDeletes;
  std::deque<std::string> heldDeleteKeys;
  std::optional<std::string> failCreateKey;
  std::optional<std::string> failRemoveKey;
  bool failAllLists = false;
  std::function<void(const std::string&)> onBeforeCreate;
  std::function<void(const std::string&, const std::string&)> onBeforeListObject;
  std::function<void(const std::string&)> onBeforeLatest;
  std::function<void(const std::string&)> onAfterLatest;
  std::function<void(const std::string&)> onBeforeRemove;
  std::function<void(const std::string&)> onAfterRemove;

  void setLatest(const Shard& shard, uint64_t termNumber) {
    latestTerms[{shard.namespaceId, shard.number}] = termNumber;
  }

  void markOpenInBucket(const Shard& shard, uint64_t termNumber) {
    objects[key(TermKey{shard, termNumber, TermKey::TERM})] = "OPEN";
  }

  bool isOpenInBucket(const Shard& shard, uint64_t termNumber) const {
    const auto it = objects.find(key(TermKey{shard, termNumber, TermKey::TERM}));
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

  void releaseAllHeldDeletes() {
    heldDeleteKeys.clear();
    while (!heldDeletes.empty()) {
      auto f = kj::mv(heldDeletes.front());
      heldDeletes.pop_front();
      if (f->isWaiting()) f->fulfill();
    }
  }

  kj::Promise<void> createOnce(AlarmHint hint) override {
    const auto k = key(hint);
    ++totalCreateCalls;
    ++createCallsByKey[k];
    if (onBeforeCreate) onBeforeCreate(k);
    ++currentInFlightCreates;
    peakInFlightCreates = std::max(peakInFlightCreates, currentInFlightCreates);
    KJ_DEFER(--currentInFlightCreates);

    if (holdCreateReplies) {
      if (failCreateKey && *failCreateKey == k) {
        failStorage("injected createOnce failure");
      }
      if (recordEvents) events.push_back({"create", k});
      objects.try_emplace(k, FORMAT_BODY);
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldCreates.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
      co_return;
    }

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
    if (onBeforeListObject) onBeforeListObject(objectId, continuation);
    if (recordEvents) events.push_back({"listObject", prefix + "|" + continuation});
    co_return co_await listByPrefix(prefix, continuation);
  }

  kj::Promise<bool> latest(Shard shard, Term term) override {
    ++latestCalls;
    const auto tag = shard.namespaceId + "/" + std::to_string(shard.number) + "@" + std::to_string(term);
    if (onBeforeLatest) onBeforeLatest(tag);
    if (recordEvents) events.push_back({"latest", tag});
    const bool deleted = deletedNamespaces.contains(shard.namespaceId);
    if (deleted) observedDeletedNamespaces.insert(shard.namespaceId);
    const auto it = latestTerms.find({shard.namespaceId, shard.number});
    const bool ok = !deleted && it != latestTerms.end() && it->second == term;
    if (onAfterLatest) onAfterLatest(tag);
    co_return ok;
  }

  kj::Promise<void> remove(AlarmHint hint) override {
    const auto k = key(hint);
    if (onBeforeRemove) onBeforeRemove(k);
    if (holdDeletes) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldDeleteKeys.push_back(k);
      heldDeletes.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    if (failRemoveKey && *failRemoveKey == k) {
      failStorage("injected remove failure");
    }
    ++totalRemoveCalls;
    if (recordEvents) events.push_back({"remove", k});
    objects.erase(k);
    if (onAfterRemove) onAfterRemove(k);
    co_return;
  }

  bool namespaceDeleted(const std::string& namespaceId) const override {
    return observedDeletedNamespaces.contains(namespaceId);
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

// Models separate uploaded bucket position vs. local unuploaded database commits
// (including unuploaded cancellations and just-fired alarm commits, §11).
struct AuthoritativeDb {
  uint64_t uploadedCommit = 0;
  std::optional<uint64_t> uploadedAlarmDueUnixMs;
  uint64_t localCommit = 0;
  std::optional<uint64_t> localAlarmDueUnixMs;
  std::optional<uint64_t> rescheduleOnFireUnixMs;
  bool autoUploadOnFire = false;
  uint64_t firedCount = 0;
  std::optional<uint64_t> actualFiredAtUnixMs;
  std::optional<uint64_t> scheduledWakeUnixMs;
  uint64_t opens = 0;
  bool failOpen = false;
  bool cutReady = true;

  static AuthoritativeDb synced(uint64_t commit, std::optional<uint64_t> due,
      bool cutReady = true, bool autoUploadOnFire = false) {
    AuthoritativeDb db;
    db.uploadedCommit = commit;
    db.uploadedAlarmDueUnixMs = due;
    db.localCommit = commit;
    db.localAlarmDueUnixMs = due;
    db.cutReady = cutReady;
    db.autoUploadOnFire = autoUploadOnFire;
    return db;
  }

  void cancelLocally() {
    ++localCommit;
    localAlarmDueUnixMs = std::nullopt;
  }

  void setLocally(uint64_t due) {
    ++localCommit;
    localAlarmDueUnixMs = due;
  }

  void uploadLocalCommits() {
    uploadedCommit = localCommit;
    uploadedAlarmDueUnixMs = localAlarmDueUnixMs;
  }
};

class FakeAlarmSource final: public AlarmSource {
public:
  Shard shard = SHARD_A;
  Term ownedTerm{1};
  bool owner = true;
  bool respectAuthorityLoss = true;
  std::shared_ptr<NamespaceRevocations> revocations;
  uint64_t authorityLossNotifications = 0;
  bool observedNamespaceDeletedLoss = false;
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

  void uploadAllLocalCommits() {
    for (auto& [_, db] : dbs) db.uploadLocalCommits();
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
    // Check shared authority before dispatching (§§6.5, 10, 11): a former owner
    // or deleted namespace must never dispatch an alarm.
    if (!stillOwner(shard, term)) {
      co_return AlarmState{db.uploadedCommit, db.uploadedAlarmDueUnixMs,
          db.localCommit > db.uploadedCommit};
    }
    // The database decides whether to fire or schedule from its authoritative
    // local state, while returning the uploaded bucket position + unuploaded flag.
    if (db.localAlarmDueUnixMs && *db.localAlarmDueUnixMs <= nowUnixMs) {
      ++db.firedCount;
      db.actualFiredAtUnixMs = nowUnixMs;
      db.scheduledWakeUnixMs = *db.localAlarmDueUnixMs;
      db.localAlarmDueUnixMs = db.rescheduleOnFireUnixMs;
      ++db.localCommit;
      if (db.autoUploadOnFire) {
        db.uploadedCommit = db.localCommit;
        db.uploadedAlarmDueUnixMs = db.localAlarmDueUnixMs;
      }
    } else {
      db.scheduledWakeUnixMs = db.localAlarmDueUnixMs;
    }
    co_return AlarmState{db.uploadedCommit, db.uploadedAlarmDueUnixMs,
        db.localCommit > db.uploadedCommit};
  }

  bool stillOwner(const Shard& s, Term t) const override {
    if (!owner || s != shard || t != ownedTerm) return false;
    if (revocations && revocations->isRevoked(s, t)) return false;
    return true;
  }

  bool cutAnswered(const Object& o, Term t) const override {
    if (!stillOwner(shard, t) || o.namespaceId != shard.namespaceId) return false;
    const auto it = dbs.find(o.objectId);
    return it == dbs.end() ? true : it->second.cutReady;
  }

  void noteAuthorityLost(const Shard& s, Term t, bool namespaceDeleted) override {
    ++authorityLossNotifications;
    if (namespaceDeleted) observedNamespaceDeletedLoss = true;
    if (respectAuthorityLoss) {
      if (revocations) {
        if (namespaceDeleted) revocations->revokeNamespaceDeleted(s.namespaceId);
        else revocations->revokeTerm(s, t);
      }
      if (namespaceDeleted ? (s.namespaceId == shard.namespaceId) : (s == shard && t == ownedTerm)) {
        owner = false;
      }
    }
  }

  std::shared_ptr<NamespaceRevocations> sharedRevocations() const override {
    return revocations;
  }
};

void testHintFormattingGenerationLeaseAndPlacement(kj::WaitScope& wait) {
  FakeHintStore store;
  store.setLatest(SHARD_A, 3);
  const Term t3{3};
  const Term overflow = uint64_t{UINT32_MAX} + 1;
  const Database db0{Object{NS_A, OBJ_1}, 0};
  const Database dbFacet{Object{NS_A, OBJ_1}, 1};
  const Database dbWrongShard{Object{NS_A, OBJ_WRONG_SHARD}, 0};

  // Placement helper check.
  KJ_REQUIRE(objectOnShard(Object{NS_A, OBJ_1}, SHARD_A, SHARD_COUNT));
  KJ_REQUIRE(!objectOnShard(Object{NS_A, OBJ_WRONG_SHARD}, SHARD_A, SHARD_COUNT));
  KJ_REQUIRE(!objectOnShard(Object{NS_B, OBJ_1}, SHARD_A, SHARD_COUNT));
  KJ_REQUIRE(!objectOnShard(Object{NS_A, OBJ_1}, SHARD_A, 0));

  FakeAlarmSource source;
  source.ownedTerm = t3;

  // Item 4: Empty leaseValid rejected on every direct write path!
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t3, 1, 100}, SHARD_COUNT, {}).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishPartnerHint(store, SHARD_A, db0, t3, 1, SHARD_COUNT, {}).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishPartnerHint(store, SHARD_A, dbFacet, t3, 1, SHARD_COUNT, {}).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    markDue(store, SHARD_A, t3, {db0}, SHARD_COUNT, {}).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    markDue(store, SHARD_A, t3, {}, SHARD_COUNT, {}).wait(wait);
  }));
  // Expired lease callback blocks publishHint and publishPartnerHint before store write!
  KJ_REQUIRE(throwsStorageFailure([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t3, 1, 100}, SHARD_COUNT, [] { return false; }).wait(wait);
  }));
  KJ_REQUIRE(throwsStorageFailure([&] {
    publishPartnerHint(store, SHARD_A, db0, t3, 1, SHARD_COUNT, [] { return false; }).wait(wait);
  }));
  KJ_REQUIRE(store.totalCreateCalls == 0);

  // Item 15: shardCount == 0 rejected throughout!
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t3, 1, 100}, 0, alwaysValidLease()).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)publishOwnerHint(store, source, AlarmHint{SHARD_A, OBJ_1, t3, 1, 100}, 0).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishPartnerHint(store, SHARD_A, db0, t3, 1, 0, alwaysValidLease()).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)publishHintsBeforeUpload(store, source, SHARD_A, db0, t3, 1,
        []() -> uint64_t { return 0; }, {AlarmCommit{t3, 1, 100}}, 0).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)publishHintsBeforeUpload(store, source, SHARD_A, db0, t3, 1,
        {}, {AlarmCommit{t3, 1, 100}}, SHARD_COUNT).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    markDue(store, SHARD_A, t3, {db0}, 0, alwaysValidLease()).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    wakeDue(store, source, SHARD_A, t3, 1000, 0).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)wakeDuePage(store, source, SHARD_A, t3, 1000, 0).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    reconcileHints(store, source, SHARD_A, Object{NS_A, OBJ_1}, t3, AlarmState{1, std::nullopt}, 0).wait(wait);
  }));

  // Item 15: Shard-0 object on shard-1 rejected on EVERY path, including raw publishHint!
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_WRONG_SHARD, t3, 1, 100}, SHARD_COUNT, alwaysValidLease()).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)publishOwnerHint(store, source, AlarmHint{SHARD_A, OBJ_WRONG_SHARD, t3, 1, 100}, SHARD_COUNT).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishPartnerHint(store, SHARD_A, dbWrongShard, t3, 1, SHARD_COUNT, alwaysValidLease()).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)publishHintsBeforeUpload(store, source, SHARD_A, dbWrongShard, t3, 1,
        []() -> uint64_t { return 0; }, {AlarmCommit{t3, 1, 100}}, SHARD_COUNT).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    markDue(store, SHARD_A, t3, {dbWrongShard}, SHARD_COUNT, alwaysValidLease(), 2).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    reconcileHints(store, source, SHARD_A, Object{NS_A, OBJ_WRONG_SHARD}, t3,
        AlarmState{1, std::nullopt}, SHARD_COUNT).wait(wait);
  }));

  // Reject zero and overflowing terms and malformed ids.
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, overflow, 1, 100}, SHARD_COUNT, alwaysValidLease()).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, 0, 0, 0}, SHARD_COUNT, alwaysValidLease()).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    publishHint(store, AlarmHint{SHARD_A, "not-hex", t3, 1, 100}, SHARD_COUNT, alwaysValidLease()).wait(wait);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    markDue(store, SHARD_A, overflow, {db0}, SHARD_COUNT, alwaysValidLease()).wait(wait);
  }));

  // Immutable create-if-absent: second write to same name succeeds and preserves format-only body.
  const AlarmHint h{SHARD_A, OBJ_1, t3, 5, 1234};
  publishHint(store, h, SHARD_COUNT, alwaysValidLease()).wait(wait);
  publishHint(store, h, SHARD_COUNT, alwaysValidLease()).wait(wait);
  KJ_REQUIRE(store.objects.size() == 1);
  KJ_REQUIRE(store.objects.at(key(h)) == FORMAT_BODY);

  // Misplaced shard-0 hint planted directly under shard 1's prefix must be skipped by wakeDue!
  const AlarmHint misplaced{SHARD_A, OBJ_WRONG_SHARD, t3, 1, 0};
  store.objects[key(misplaced)] = FORMAT_BODY;

  // Reconciliation must preserve hints from a later term.
  const AlarmHint futureHint{SHARD_A, OBJ_1, 100, 1, 1500};
  store.objects[key(futureHint)] = FORMAT_BODY;

  // Unknown names below alarms/ must be skipped (never parsed, never deleted).
  const std::string unknown1 = alarmsPrefix(SHARD_A) + "future-entry";
  const std::string unknown2 = alarmsPrefix(SHARD_A, OBJ_1) + "v2-extra-fields";
  store.objects[unknown1] = R"({"format":99})";
  store.objects[unknown2] = R"({"format":99})";

  source.nowUnixMs = 2000;
  source.dbs[OBJ_1] = AuthoritativeDb::synced(5, 1234, true, /*autoUploadOnFire=*/true);
  source.dbs[OBJ_WRONG_SHARD] = AuthoritativeDb::synced(1, 0, true);

  wakeDue(store, source, SHARD_A, t3, 2000, SHARD_COUNT).wait(wait);
  KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 1);
  KJ_REQUIRE(source.dbs[OBJ_WRONG_SHARD].opens == 0, "misplaced shard-0 hint must be skipped by shard-1 scan");
  KJ_REQUIRE(!store.objects.contains(key(h)));
  KJ_REQUIRE(store.objects.contains(key(futureHint)), "later hint must be preserved");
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
  const Term t1{1};
  const Term t2{2};

  // Total 9 keys across 5 pages (pageSize=2), with EVERY (term, commit) holding one unique
  // consistent alarm time AND every uploaded setter carrying §11 hint protection in the bucket:
  // Page 1: OBJ_1 (t1,1,9000), OBJ_1 (t1,2,8000)
  // Page 2: OBJ_1 (t2,4,100) [split! earliest due on LATER page], OBJ_1 (t2,5,7000) [§11 exact hint]
  // Page 3: OBJ_2 (t1,2,100) [split! earliest due on EARLIER page], OBJ_2 (t2,5,9000)
  // Page 4: OBJ_2 (t2,6,600) [§11 exact hint; > 500 so ONLY earlier page triggers wake at 500!],
  //         OBJ_3 (t2,1,800)
  // Page 5: OBJ_3 (t2,2,2000) [§11 exact hint; split! all future at t=500]
  for (const auto& hint : {
      AlarmHint{SHARD_A, OBJ_1, t1, 1, 9000},
      AlarmHint{SHARD_A, OBJ_1, t1, 2, 8000},
      AlarmHint{SHARD_A, OBJ_1, t2, 4, 100},
      AlarmHint{SHARD_A, OBJ_1, t2, 5, 7000},
      AlarmHint{SHARD_A, OBJ_2, t1, 2, 100},
      AlarmHint{SHARD_A, OBJ_2, t2, 5, 9000},
      AlarmHint{SHARD_A, OBJ_2, t2, 6, 600},
      AlarmHint{SHARD_A, OBJ_3, t2, 1, 800},
      AlarmHint{SHARD_A, OBJ_3, t2, 2, 2000},
  }) {
    publishHint(store, hint, SHARD_COUNT, alwaysValidLease()).wait(wait);
  }

  FakeAlarmSource source;
  source.ownedTerm = t2;
  source.nowUnixMs = 500;
  source.dbs[OBJ_1] = AuthoritativeDb::synced(5, 7000, true, true);
  source.dbs[OBJ_2] = AuthoritativeDb::synced(6, 600, true, true);
  source.dbs[OBJ_3] = AuthoritativeDb::synced(2, 2000, true, true);
  source.dbs[OBJ_COLD] = AuthoritativeDb::synced(1, std::nullopt, true, true);

  wakeDue(store, source, SHARD_A, t2, 500, SHARD_COUNT).wait(wait);

  KJ_REQUIRE(store.shardListCalls == 5, store.shardListCalls);
  KJ_REQUIRE(source.dbs[OBJ_1].opens == 1);
  KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0, "must never fire from stale hint alone when DB rescheduled at commit 5");
  KJ_REQUIRE(source.dbs[OBJ_1].scheduledWakeUnixMs == 7000);
  const auto hints1 = store.hintsFor(SHARD_A, OBJ_1);
  KJ_REQUIRE(hints1.size() == 1 && hints1[0] == (AlarmHint{SHARD_A, OBJ_1, t2, 5, 7000}));

  // OBJ_2's Page 4 hint is due at 600 (> 500), so waking at 500 proves earlier-page minDue=100
  // was preserved across page boundaries; DB at commit 6 has due=600 so it reconciles to (t2,6,600)!
  KJ_REQUIRE(source.dbs[OBJ_2].opens == 1);
  KJ_REQUIRE(source.dbs[OBJ_2].firedCount == 0);
  KJ_REQUIRE(source.dbs[OBJ_2].scheduledWakeUnixMs == 600);
  const auto hints2 = store.hintsFor(SHARD_A, OBJ_2);
  KJ_REQUIRE(hints2.size() == 1 && hints2[0] == (AlarmHint{SHARD_A, OBJ_2, t2, 6, 600}));

  KJ_REQUIRE(source.dbs[OBJ_3].opens == 0, "future-due object must stay cold across split pages");
  KJ_REQUIRE(source.dbs[OBJ_COLD].opens == 0, "unrelated object must never open");

  // Advance clock to 600: OBJ_2 wakes on its exact hint (t2, 6, 600) and fires!
  source.nowUnixMs = 600;
  wakeDue(store, source, SHARD_A, t2, 600, SHARD_COUNT).wait(wait);
  KJ_REQUIRE(source.dbs[OBJ_2].opens == 2 && source.dbs[OBJ_2].firedCount == 1);
  KJ_REQUIRE(source.dbs[OBJ_2].actualFiredAtUnixMs == 600);
  KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_2).empty());
  KJ_REQUIRE(source.dbs[OBJ_1].opens == 1 && source.dbs[OBJ_3].opens == 0);

  // Advance clock to 800: OBJ_3 wakes on stale hint (t2, 1, 800), does NOT fire because DB at
  // commit 2 has due=2000, reconciles away (t2, 1, 800) keeping (t2, 2, 2000); OBJ_1 stays cold.
  source.nowUnixMs = 800;
  wakeDue(store, source, SHARD_A, t2, 800, SHARD_COUNT).wait(wait);
  KJ_REQUIRE(source.dbs[OBJ_3].opens == 1 && source.dbs[OBJ_3].firedCount == 0);
  const auto hints3 = store.hintsFor(SHARD_A, OBJ_3);
  KJ_REQUIRE(hints3.size() == 1 && hints3[0] == (AlarmHint{SHARD_A, OBJ_3, t2, 2, 2000}));
  KJ_REQUIRE(source.dbs[OBJ_1].opens == 1, "OBJ_1 must stay cold until rescheduled 7000");

  // Advance clock to 2000: OBJ_3 wakes on (t2, 2, 2000) and fires at 2000!
  source.nowUnixMs = 2000;
  wakeDue(store, source, SHARD_A, t2, 2000, SHARD_COUNT).wait(wait);
  KJ_REQUIRE(source.dbs[OBJ_3].opens == 2 && source.dbs[OBJ_3].firedCount == 1);
  KJ_REQUIRE(source.dbs[OBJ_3].actualFiredAtUnixMs == 2000);
  KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_3).empty());
  KJ_REQUIRE(source.dbs[OBJ_1].opens == 1);
  KJ_REQUIRE(source.dbs[OBJ_COLD].opens == 0);
}

void testMarkDueTakeoverBoundedCountsLeaseExpiryAndFacets(kj::WaitScope& wait) {
  const Term t1{1};
  const Term t2{2};

  // 1. Bounded concurrency, exact create call counts, distinct facet-only objects skipped.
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
    for (uint64_t i = 100; i < 110; ++i) {
      const auto oid = makeObjectIdOnShard(1, i);
      page.push_back(Database{Object{NS_A, oid}, 1});
      page.push_back(Database{Object{NS_A, oid}, 2});
    }

    auto promise = markDue(store, SHARD_A, t2, std::move(page), SHARD_COUNT,
        alwaysValidLease(), /*maxInFlight=*/4);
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
      KJ_REQUIRE(store.createCallsByKey.at(key(expected)) == 1);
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
    auto promise = markDue(store, SHARD_A, t2, std::move(page), SHARD_COUNT, alwaysValidLease());
    while (!promise.poll(wait)) {
      KJ_REQUIRE(store.currentInFlightCreates <= MARK_DUE_MAX_IN_FLIGHT);
      if (!store.heldCreates.empty()) store.releaseOneHeldCreate();
    }
    promise.wait(wait);
    KJ_REQUIRE(store.peakInFlightCreates == MARK_DUE_MAX_IN_FLIGHT);
    KJ_REQUIRE(store.totalCreateCalls == 40);
  }

  // 3. Item 4: Lease expiry during first create with 1 worker and 2 objects ->
  //    second object's create MUST NEVER start (§6.5).
  {
    FakeHintStore store;
    store.holdCreates = true;
    bool leaseAlive = true;
    std::vector<Database> page = {
      Database{Object{NS_A, OBJ_1}, 0},
      Database{Object{NS_A, OBJ_2}, 0},
    };
    auto promise = markDue(store, SHARD_A, t2, std::move(page), SHARD_COUNT,
        [&]() { return leaseAlive; }, /*maxInFlight=*/1);
    KJ_REQUIRE(!promise.poll(wait));
    KJ_REQUIRE(store.totalCreateCalls == 1);
    KJ_REQUIRE(store.heldCreates.size() == 1);

    leaseAlive = false;
    store.holdCreates = false;
    store.releaseOneHeldCreate();
    KJ_REQUIRE(throwsStorageFailure([&] { promise.wait(wait); }));
    KJ_REQUIRE(store.totalCreateCalls == 1, "expired lease must block second create from starting");
    KJ_REQUIRE(!store.objects.contains(key(AlarmHint{SHARD_A, OBJ_2, t2, 0, 0})));
  }

  // 4. Failed hint write must reject markDue.
  {
    FakeHintStore store;
    const AlarmHint failTarget{SHARD_A, makeObjectIdOnShard(1, 3), t2, 0, 0};
    store.failCreateKey = key(failTarget);
    std::vector<Database> page;
    for (uint64_t i = 1; i <= 5; ++i) {
      page.push_back(Database{Object{NS_A, makeObjectIdOnShard(1, i)}, 0});
    }
    KJ_REQUIRE(throwsStorageFailure([&] {
      markDue(store, SHARD_A, t2, std::move(page), SHARD_COUNT, alwaysValidLease(), 2).wait(wait);
    }));
  }
}

void testPublishHintsBeforeUploadBorrowAndReplacement(kj::WaitScope& wait) {
  const Term t1{1};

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
        /*fileEndCommit=*/2, []() -> uint64_t { return 0; },
        {AlarmCommit{t1, 1, 1000}, AlarmCommit{t1, 2, 2000}}, SHARD_COUNT);
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(store.heldCreates.size() == 1);

    callerDb.object.objectId = OBJ_2;
    store.releaseOneHeldCreate();
    KJ_REQUIRE(!p.poll(wait));
    KJ_REQUIRE(store.heldCreates.size() == 1);
    store.releaseOneHeldCreate();
    KJ_REQUIRE(p.wait(wait));

    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000})));
    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 2, 2000})));
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_2).empty(), "mutated caller variable must never redirect hint");

    auto pTemp = publishHintsBeforeUpload(store, source, SHARD_A, Database{Object{NS_A, OBJ_3}, 0}, t1,
        2, []() -> uint64_t { return 0; },
        {AlarmCommit{t1, 1, 3000}, AlarmCommit{t1, 2, 4000}}, SHARD_COUNT);
    KJ_REQUIRE(!pTemp.poll(wait));
    while (!pTemp.poll(wait)) store.releaseAllHeldCreates();
    KJ_REQUIRE(pTemp.wait(wait));
    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_3, t1, 1, 3000})));
    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_3, t1, 2, 4000})));
  }

  // 2. Item 5: Exact mid-flight snapshot-vs-partner-cancellation race (§11)!
  //    (a) Start a snapshot through setters 1 and 2 with live publishedThrough == 0.
  //        Hold the reply for hint 1! While held, a partner uploads through 2 and
  //        owner reconciles at 2; then partner uploads cancellation 3 and owner
  //        reconciles away ALL hints (publishedThrough becomes 3). Release hint 1's
  //        reply -> loop MUST refresh publishedThrough and issue ZERO creates for retired hint 2!
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    FakeAlarmSource source;
    source.ownedTerm = t1;
    const Database db0{Object{NS_A, OBJ_1}, 0};

    uint64_t publishedThrough = 0;
    const AlarmHint hint1{SHARD_A, OBJ_1, t1, 1, 1000};
    const AlarmHint hint2{SHARD_A, OBJ_1, t1, 2, 2000};

    // Persist hint 1 into the bucket FIRST, then hold its HTTP reply so reconciliation
    // genuinely sees and removes hint 1 while the reply is in flight (Item 5)!
    store.holdCreateReplies = true;
    auto snapPub = publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, /*fileEndCommit=*/2,
        [&]() { return publishedThrough; },
        {AlarmCommit{t1, 1, 1000}, AlarmCommit{t1, 2, 2000}}, SHARD_COUNT);
    KJ_REQUIRE(!snapPub.poll(wait));
    KJ_REQUIRE(store.heldCreates.size() == 1, "must hold reply for hint 1");
    KJ_REQUIRE(store.objects.contains(key(hint1)),
        "hint 1 must ALREADY be visible in bucket before its reply is held");
    KJ_REQUIRE(!store.createCallsByKey.contains(key(hint2)), "hint 2 not yet started");

    // While hint 1's reply is held, allow partner uploads & reconciliations to run!
    store.holdCreateReplies = false;
    // Partner uploads through commit 2 (partner due-now hint at 2) and owner reconciles at 2:
    // reconciliation MUST genuinely remove hint 1 and leave only exact hint 2!
    publishPartnerHint(store, SHARD_A, db0, t1, 2, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishedThrough = 2;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(2, 2000);
    reconcileHints(store, source, SHARD_A, db0.object, t1, AlarmState{2, 2000, false}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(!store.objects.contains(key(hint1)),
        "reconciliation at commit 2 must genuinely remove visible hint 1");
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).size() == 1);
    KJ_REQUIRE(store.objects.contains(key(hint2)));

    // Partner uploads cancellation 3 and owner reconciles away ALL hints (including hint 2)!
    publishPartnerHint(store, SHARD_A, db0, t1, 3, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishedThrough = 3;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(3, std::nullopt);
    reconcileHints(store, source, SHARD_A, db0.object, t1, AlarmState{3, std::nullopt, false}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty(), "reconciliation at cancel 3 clears all hints");

    const uint64_t hint2CreatesBeforeResume = store.createCallsByKey[key(hint2)];
    // Release hint 1's held reply -> loop MUST see publishedThrough == 3, NEVER create hint 2,
    // and leave ZERO hints in the bucket (neither hint 1 nor hint 2)!
    store.releaseAllHeldCreates();
    KJ_REQUIRE(snapPub.wait(wait));
    KJ_REQUIRE(store.createCallsByKey[key(hint2)] == hint2CreatesBeforeResume,
        "must refresh publishedThrough before each create and never freshly create retired hint 2");
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty(),
        "neither hint 1 nor retired hint 2 may exist after resuming reply");
  }
  //    (b) Unchanged replacement & post-cancellation replacement & partial replacement:
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    FakeAlarmSource source;
    source.ownedTerm = t1;
    const Database db0{Object{NS_A, OBJ_1}, 0};

    // Publish commit 1 (alarm due=5000) and commit 2 (unchanged).
    KJ_REQUIRE(publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, 1,
        []() -> uint64_t { return 0; }, {AlarmCommit{t1, 1, 5000}}, SHARD_COUNT).wait(wait));
    KJ_REQUIRE(publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, 2,
        []() -> uint64_t { return 1; }, {AlarmCommit{t1, 1, 5000}}, SHARD_COUNT).wait(wait));

    // Reconcile at commit 2: exact hint (t1, 2, 5000) replaces (t1, 1, 5000).
    source.dbs[OBJ_1] = AuthoritativeDb::synced(2, 5000);
    reconcileHints(store, source, SHARD_A, db0.object, t1, AlarmState{2, 5000, false}, SHARD_COUNT).wait(wait);
    const AlarmHint retired1{SHARD_A, OBJ_1, t1, 1, 5000};
    const AlarmHint protecting2{SHARD_A, OBJ_1, t1, 2, 5000};
    KJ_REQUIRE(!store.objects.contains(key(retired1)));
    KJ_REQUIRE(store.objects.contains(key(protecting2)));

    // First verify non-cancelled replacement preserves hint 2 with 0 creates.
    const uint64_t createsBeforeUnchanged = store.totalCreateCalls;
    KJ_REQUIRE(publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, /*fileEndCommit=*/2,
        []() -> uint64_t { return 2; }, {AlarmCommit{t1, 1, 5000}}, SHARD_COUNT).wait(wait));
    KJ_REQUIRE(store.totalCreateCalls == createsBeforeUnchanged);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).size() == 1);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1)[0] == protecting2);

    // Partner uploads cancellation at commit 3 and owner reconciles away all hints.
    publishPartnerHint(store, SHARD_A, db0, t1, 3, SHARD_COUNT, alwaysValidLease()).wait(wait);
    source.dbs[OBJ_1] = AuthoritativeDb::synced(3, std::nullopt);
    reconcileHints(store, source, SHARD_A, db0.object, t1, AlarmState{3, std::nullopt, false}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty(), "reconciliation at commit 3 must clear both hints");

    const uint64_t createsBeforeResumedSnap = store.totalCreateCalls;
    KJ_REQUIRE(publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, /*fileEndCommit=*/2,
        []() -> uint64_t { return 2; }, {AlarmCommit{t1, 1, 5000}}, SHARD_COUNT).wait(wait));
    KJ_REQUIRE(store.totalCreateCalls == createsBeforeResumedSnap,
        "resumed snapshot publication must never recreate cancelled or retired hints");
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty(),
        "empty alarm directory after cancellation must stay empty");

    // Partial replacement covering commits 1..4 where 1..3 were published and 4 sets due=9000:
    // writes ONLY commit 4's hint, never recreating commit 1.
    const uint64_t createsBeforePartial = store.totalCreateCalls;
    KJ_REQUIRE(publishHintsBeforeUpload(store, source, SHARD_A, db0, t1, /*fileEndCommit=*/4,
        []() -> uint64_t { return 3; },
        {AlarmCommit{t1, 1, 5000}, AlarmCommit{t1, 4, 9000}}, SHARD_COUNT).wait(wait));
    KJ_REQUIRE(store.totalCreateCalls == createsBeforePartial + 1);
    const auto afterPartial = store.hintsFor(SHARD_A, OBJ_1);
    KJ_REQUIRE(afterPartial.size() == 1 && afterPartial[0] == (AlarmHint{SHARD_A, OBJ_1, t1, 4, 9000}));
  }

  // 3. Owner + partner writing hints for same commit (two names), two partners writing
  //    same hint (one name), and distinct facet-only object producing ZERO creates.
  {
    FakeHintStore store;
    const Database rootDb{Object{NS_A, OBJ_1}, 0};
    const Database distinctFacetDb{Object{NS_A, OBJ_FACET_ONLY}, 1};
    const AlarmHint ownerHint{SHARD_A, OBJ_1, t1, 8, 9000};
    const AlarmHint partnerHint{SHARD_A, OBJ_1, t1, 8, 0};

    publishHint(store, ownerHint, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishPartnerHint(store, SHARD_A, rootDb, t1, 8, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishPartnerHint(store, SHARD_A, rootDb, t1, 8, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishPartnerHint(store, SHARD_A, distinctFacetDb, t1, 8, SHARD_COUNT, alwaysValidLease()).wait(wait);

    const auto hints1 = store.hintsFor(SHARD_A, OBJ_1);
    KJ_REQUIRE(hints1.size() == 2);
    KJ_REQUIRE(store.objects.contains(key(ownerHint)));
    KJ_REQUIRE(store.objects.contains(key(partnerHint)));
    KJ_REQUIRE(store.createCallsByKey.at(key(partnerHint)) == 2);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_FACET_ONLY).empty());
    KJ_REQUIRE(store.totalCreateCalls == 3, "distinct facet-only object must issue zero creates");
  }
}

// One owner as LOG drives it: what it knows of an object's hints, its alarm,
// and the queue of removals.
struct OwnHints {
  FakeHintStore& store;
  FakeAlarmSource& source;
  Term term;
  kj::WaitScope& wait;
  ObjectHints hints = {};
  ConfirmedAlarm alarm = {};
  std::vector<AlarmHint> queue = {};
  unsigned checks = 0;

  void set(uint64_t at, uint64_t due) {
    alarm.committed(at, due);
    alarm.reported(due);
    AlarmHint next{SHARD_A, OBJ_1, term, at, due};
    hints.created(next);
    store.createOnce(next).wait(wait);
  }
  void clear(uint64_t at) {
    alarm.committed(at, {});
    alarm.reported({});
  }
  // `at`: the last commit in the bucket.
  void reconcile(uint64_t at) {
    auto state = alarm.candidate(at);
    if (!state) return;
    if (!hints.known()) hints.learn(store, SHARD_A, OBJ_1).wait(wait);
    if (!hints.enough(*state)) {
      ObjectHints::View view(hints, store, [this](AlarmHint hint) { queue.push_back(std::move(hint)); });
      HintCleanup cleanup{[this]() -> kj::Promise<bool> {
        ++checks;
        return true;
      }};
      reconcileHints(view, source, SHARD_A, {NS_A, OBJ_1}, term, *state, SHARD_COUNT, std::move(cleanup)).wait(wait);
    }
    if (hints.known()) alarm.reconciled();
  }
  void drain() {
    for (auto& hint: std::exchange(queue, {})) store.remove(hint).wait(wait);
  }
  std::vector<AlarmHint> left() { return store.hintsFor(SHARD_A, OBJ_1); }
};

void testOwnHints(kj::WaitScope& wait) {
  FakeHintStore store;
  FakeAlarmSource source;
  source.ownedTerm = 2;
  store.setLatest(SHARD_A, 2);
  // Versions before this one have left a hint for every alarm that was ever set.
  for (uint64_t n = 1; n <= 2500; ++n) store.createOnce({SHARD_A, OBJ_1, 1, n, n}).wait(wait);
  OwnHints old{store, source, 2, wait};
  old.alarm.attach(2500);
  old.alarm.reported({});
  for (unsigned pass = 1; pass <= 3; ++pass) {
    old.reconcile(2500);
    KJ_REQUIRE(store.objectListCalls == pass && old.queue.size() == (pass < 3 ? 1000u : 500u), pass, old.queue.size());
    old.drain();
  }
  KJ_REQUIRE(old.left().empty() && !old.alarm.candidate(2500));

  // From here on every request is one that the alarm itself needs.
  store.totalCreateCalls = store.objectListCalls = store.totalRemoveCalls = 0;
  for (uint64_t n = 2501; n <= 2600; ++n) {
    old.set(n, n);
    old.reconcile(n);
    old.drain();
    KJ_REQUIRE(old.left() == (std::vector<AlarmHint>{{SHARD_A, OBJ_1, 2, n, n}}));
  }
  old.clear(2601);
  old.reconcile(2601);
  old.drain();
  KJ_REQUIRE(old.left().empty() && store.totalCreateCalls == 100 && store.totalRemoveCalls == 100 &&
      !store.objectListCalls && !store.shardListCalls, store.totalCreateCalls, store.totalRemoveCalls);

  // An object that sets its alarm and goes on writing, without a pause, keeps
  // one hint as well.
  for (uint64_t n = 2602; n <= 2700; n += 2) {
    old.set(n, n);
    old.alarm.committed(n + 1, {});
    old.reconcile(n + 1);
    old.drain();
    KJ_REQUIRE(old.left() == (std::vector<AlarmHint>{{SHARD_A, OBJ_1, 2, n, n}}), n);
  }

  // An object without an alarm costs nothing at all.
  FakeHintStore none;
  OwnHints idle{none, source, 2, wait};
  idle.hints.none();
  idle.alarm.attach(7);
  idle.alarm.reported({});
  idle.reconcile(7);
  KJ_REQUIRE(none.events.empty() && !idle.checks && !idle.alarm.candidate(7));

  // A pending alarm of an earlier term keeps its only hint. A changed one gets
  // its own before the old one goes.
  FakeHintStore later;
  later.setLatest(SHARD_A, 3);
  source.ownedTerm = 3;
  const AlarmHint kept{SHARD_A, OBJ_1, 2, 5, 9000};
  later.createOnce(kept).wait(wait);
  OwnHints next{later, source, 3, wait};
  next.alarm.attach(5);
  next.alarm.reported(9000);
  next.reconcile(5);
  KJ_REQUIRE(next.queue.empty() && next.left() == std::vector<AlarmHint>{kept} && !next.checks);
  next.set(6, 9500);
  next.reconcile(6);
  KJ_REQUIRE(next.queue == std::vector<AlarmHint>{kept} && next.left().size() == 2 && next.checks == 1);
  next.drain();
  KJ_REQUIRE(next.left() == (std::vector<AlarmHint>{{SHARD_A, OBJ_1, 3, 6, 9500}}));
}

void testConfirmedAlarm(kj::WaitScope& wait) {
  ConfirmedAlarm alarm;
  alarm.attach(4);
  KJ_REQUIRE(!alarm.candidate(4));
  alarm.reported(7000);
  KJ_REQUIRE(alarm.candidate(4)->dueUnixMs == 7000);
  alarm.committed(5, {});
  // An unrelated transaction with no setter does not clear an alarm. What was
  // true at the setter's commit stays true for it while others follow.
  for (uint64_t at: {4, 5}) KJ_REQUIRE(alarm.candidate(at)->commit == 4 && alarm.candidate(at)->dueUnixMs == 7000);
  // A setter speaks for its own position. No report is needed for it.
  alarm.committed(6, 8000);
  KJ_REQUIRE(!alarm.candidate(5) && alarm.candidate(6)->dueUnixMs == 8000);
  alarm.reported(8000);
  KJ_REQUIRE(!alarm.candidate(5) && alarm.candidate(6)->dueUnixMs == 8000);
  alarm.committed(7, {});
  KJ_REQUIRE(alarm.candidate(7)->commit == 6 && alarm.candidate(7)->dueUnixMs == 8000);
  alarm.reported({});
  KJ_REQUIRE(!alarm.candidate(6) && !alarm.candidate(7)->dueUnixMs);

  FakeHintStore store;
  FakeAlarmSource source;
  source.ownedTerm = 2;
  source.dbs[OBJ_1] = AuthoritativeDb::synced(7, {});
  const AlarmHint old{SHARD_A, OBJ_1, 2, 6, 8000};
  const AlarmHint later{SHARD_A, OBJ_1, 2, 8, 9000};
  store.setLatest(SHARD_A, 2);
  for (auto h: {old, later}) store.createOnce(h).wait(wait);
  HintCleanup cleanup;
  auto reconcile = [&] {
    reconcileHints(store, source, SHARD_A, {NS_A, OBJ_1}, 2, *alarm.candidate(7),
        SHARD_COUNT, cleanup).wait(wait);
  };
  cleanup.latest = []() -> kj::Promise<bool> { co_return false; };
  reconcile();
  KJ_REQUIRE(store.totalRemoveCalls == 0);
  cleanup.latest = []() -> kj::Promise<bool> { co_return true; };
  reconcile();
  KJ_REQUIRE(store.totalRemoveCalls == 1 && !store.objects.contains(key(old)) && store.objects.contains(key(later)));
  alarm.reconciled();
  KJ_REQUIRE(!alarm.candidate(7));

  // Reopen with a pending alarm and no exact hint in the new term.
  source.ownedTerm = 3;
  source.dbs[OBJ_1] = AuthoritativeDb::synced(8, 9000);
  store.setLatest(SHARD_A, 3);
  const AlarmHint replacement{SHARD_A, OBJ_1, 3, 8, 9000};
  reconcileHints(store, source, SHARD_A, {NS_A, OBJ_1}, 3, {8, 9000}, SHARD_COUNT, cleanup).wait(wait);
  KJ_REQUIRE(!store.objects.contains(key(later)) && store.objects.contains(key(replacement)) &&
      store.totalRemoveCalls == 2 && store.totalCreateCalls == 3);

  // A delayed cancellation with a newer setter outstanding is ambiguous.
  // The setter still speaks for itself, and a later clear is not trusted.
  alarm.committed(8, 9000);
  alarm.reported({});
  alarm.reported(9000);
  KJ_REQUIRE(alarm.candidate(8)->dueUnixMs == 9000);
  alarm.committed(9, {});
  alarm.reported({});
  KJ_REQUIRE(alarm.candidate(9)->commit == 8 && alarm.candidate(9)->dueUnixMs == 9000);
  alarm.attach(8);
  alarm.reported(0);
  KJ_REQUIRE(alarm.candidate(8)->dueUnixMs == 0);
  alarm.committed(9, 1000);
  alarm.committed(10, 2000);
  KJ_REQUIRE(alarm.candidate(10)->dueUnixMs == 2000);
  alarm.reported(1000);
  // This clear came between the two. It must not pass for one after them.
  alarm.committed(11, {});
  alarm.reported({});
  alarm.reported(2000);
  KJ_REQUIRE(alarm.candidate(11)->commit == 10 && alarm.candidate(11)->dueUnixMs == 2000);
  alarm.committed(12, 3000);
  KJ_REQUIRE(alarm.candidate(12)->dueUnixMs == 3000);
}

void testReconcileOrderingLocalVsUploadedNamespaceDeletionAndErrors(kj::WaitScope& wait) {
  const Term t1{1};
  const Term t2{2};
  const Term t3{3};
  const Object obj1{NS_A, OBJ_1};

  // 1. Cut not answered -> zero mutations, zero removes.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 5, 100}, SHARD_COUNT, alwaysValidLease()).wait(wait);
    store.events.clear();

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(5, std::nullopt, /*cutReady=*/false);

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt, false}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.events.empty(), "must not reconcile before cut is answered");
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).size() == 1);
  }

  // 2. Exact ordering: ensure exact hint FIRST -> confirm latest SECOND -> delete ONLY <= position THIRD.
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
      publishHint(store, h, SHARD_COUNT, alwaysValidLease()).wait(wait);
    }
    store.events.clear();

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(5, 5000);

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, 5000, false}, SHARD_COUNT).wait(wait);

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

    KJ_REQUIRE(store.objects.contains(key(exact)));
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

  // 3. Item 16: Separate uploaded bucket position from unuploaded local commits THROUGH wakeDue!
  //    (a) Unuploaded local cancellation at commit 6 while bucket holds commit 5 (due=5000) ->
  //        wakeDue MUST preserve hint protecting commit 5 until commit 6 uploads!
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    const AlarmHint staleEarly{SHARD_A, OBJ_1, t2, 1, 1000};
    const AlarmHint bucketProtection5{SHARD_A, OBJ_1, t2, 5, 5000};
    publishHint(store, staleEarly, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, bucketProtection5, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.nowUnixMs = 1500;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(5, 5000);
    // Local cancellation at commit 6 is NOT YET UPLOADED to the bucket!
    source.dbs[OBJ_1].cancelLocally();
    KJ_REQUIRE(source.dbs[OBJ_1].uploadedCommit == 5 && source.dbs[OBJ_1].localCommit == 6);

    wakeDue(store, source, SHARD_A, t2, 1500, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(source.dbs[OBJ_1].opens == 1);
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0, "locally cancelled alarm must not fire");
    KJ_REQUIRE(store.objects.contains(key(bucketProtection5)),
        "wakeDue must preserve bucket-position protection at 5 while local cancellation 6 is unuploaded");
    KJ_REQUIRE(store.totalRemoveCalls == 0, "must not remove protection while unuploaded commits wait");

    // Even direct reconcileHints with unuploadedLocalCommits=true must NOT delete protection at 5!
    reconcileHints(store, source, SHARD_A, obj1, t2,
        AlarmState{6, std::nullopt, /*unuploadedLocalCommits=*/true}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(bucketProtection5)));

    // Once commit 6 is uploaded to the bucket, next wakeDue cleans up both hints!
    source.dbs[OBJ_1].uploadLocalCommits();
    wakeDue(store, source, SHARD_A, t2, 1500, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty(), "after commit 6 uploads, obsolete hints are cleaned");
  }

  //    (b) Just-fired alarm inside wakeDue advances local commit 5 -> 6 BEFORE upload ->
  //        bucket still has commit 5 (due=1000), so wakeDue MUST NOT delete hint 5 until 6 uploads!
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    const AlarmHint bucketProtection5{SHARD_A, OBJ_1, t2, 5, 1000};
    publishHint(store, bucketProtection5, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.nowUnixMs = 1500;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(5, 1000, true, /*autoUploadOnFire=*/false);

    wakeDue(store, source, SHARD_A, t2, 1500, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(source.dbs[OBJ_1].actualFiredAtUnixMs == 1500);
    KJ_REQUIRE(source.dbs[OBJ_1].localCommit == 6 && source.dbs[OBJ_1].uploadedCommit == 5);
    KJ_REQUIRE(store.objects.contains(key(bucketProtection5)),
        "just-fired alarm commit 6 is not uploaded yet; hint protecting bucket commit 5 must survive crash");

    // Simulate owner crash BEFORE commit 6 uploads -> successor recovers bucket commit 5 and still sees hint!
    store.setLatest(SHARD_A, 3);
    FakeAlarmSource successor;
    successor.ownedTerm = t3;
    successor.nowUnixMs = 1600;
    successor.dbs[OBJ_1] = AuthoritativeDb::synced(5, 1000, true, /*autoUploadOnFire=*/false);
    wakeDue(store, successor, SHARD_A, t3, 1600, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].firedCount == 1, "successor recovers unuploaded fire because hint 5 survived");
    KJ_REQUIRE(store.objects.contains(key(bucketProtection5)), "still preserved until successor uploads commit 6");

    // Now successor uploads commit 6 -> next wakeDue deletes hint 5 cleanly!
    successor.dbs[OBJ_1].uploadLocalCommits();
    wakeDue(store, successor, SHARD_A, t3, 1600, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty());
  }

  // 4. Term no longer latest -> ZERO removes + authority loss notification.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 3);
    const AlarmHint stale{SHARD_A, OBJ_1, t1, 2, 100};
    publishHint(store, stale, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(5, std::nullopt);

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt, false}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(stale)));
    KJ_REQUIRE(store.totalRemoveCalls == 0);
    KJ_REQUIRE(source.authorityLossNotifications == 1);
    KJ_REQUIRE(!source.owner, "losing latest() must revoke shared authority");
  }

  // 5. Lease lost right after latest() AND lease lost between two removes -> stops immediately.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    const AlarmHint stale{SHARD_A, OBJ_1, t1, 2, 100};
    publishHint(store, stale, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(5, std::nullopt);
    store.onAfterLatest = [&](const std::string&) { source.owner = false; };

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt, false}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(stale)));
    KJ_REQUIRE(store.totalRemoveCalls == 0);
  }
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    const AlarmHint stale1{SHARD_A, OBJ_1, t1, 1, 100};
    const AlarmHint stale2{SHARD_A, OBJ_1, t1, 2, 200};
    publishHint(store, stale1, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, stale2, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(5, std::nullopt);
    store.onAfterRemove = [&](const std::string&) { source.owner = false; };

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt, false}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.totalRemoveCalls == 1, "lease loss between removes must stop before second delete");
    KJ_REQUIRE(!store.objects.contains(key(stale1)));
    KJ_REQUIRE(store.objects.contains(key(stale2)));
  }

  // 6. Item 3: Observing namespace `.deleted` during first object's latest() while local ownership
  //    still appears true MUST stop current scan AND revoke authority for ALL subsequent scans
  //    (both via AlarmSource::noteAuthorityLost AND via HintStore::namespaceDeleted)!
  for (const bool respectCallback : {true, false}) {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    store.setLatest(SHARD_A2, 1);
    const AlarmHint due1{SHARD_A, OBJ_1, t1, 0, 0};
    const AlarmHint due2{SHARD_A, OBJ_2, t1, 0, 0};
    const AlarmHint dueOtherShard{SHARD_A2, OBJ_SHARD_A2, t1, 0, 0};
    publishHint(store, due1, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, due2, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, dueOtherShard, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.respectAuthorityLoss = respectCallback;
    source.nowUnixMs = 1000;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(1, 5000);
    source.dbs[OBJ_2] = AuthoritativeDb::synced(1, 6000);

    store.onBeforeLatest = [&](const std::string&) {
      store.deletedNamespaces.insert(NS_A);
    };

    // Scan 1 at t=1000: OBJ_1's latest() finds `.deleted` -> stops before OBJ_2!
    wakeDue(store, source, SHARD_A, t1, 1000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(due1)));
    KJ_REQUIRE(store.totalRemoveCalls == 0);
    KJ_REQUIRE(source.dbs[OBJ_2].opens == 0, "observing .deleted must stop whole shard before OBJ_2");
    KJ_REQUIRE(source.authorityLossNotifications == 1 && source.observedNamespaceDeletedLoss);
    KJ_REQUIRE(store.namespaceDeleted(NS_A));
    if (respectCallback) {
      KJ_REQUIRE(!source.owner, "shared authority must be revoked on .deleted");
    }

    // Scan 2 at t=5000 (when OBJ_1's alarm IS due!): MUST NOT open or dispatch OBJ_1 or OBJ_2!
    source.nowUnixMs = 5000;
    const uint64_t shardListsBeforeScan2 = store.shardListCalls;
    wakeDue(store, source, SHARD_A, t1, 5000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(store.shardListCalls == shardListsBeforeScan2, "subsequent scan must stop before listing");
    KJ_REQUIRE(source.dbs[OBJ_1].opens == 1, "OBJ_1 must not be reopened after .deleted");
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0, "OBJ_1 must NEVER dispatch after .deleted");
    KJ_REQUIRE(source.dbs[OBJ_2].opens == 0);

    // Even a sibling shard (SHARD_A2) of the SAME deleted namespace must stop immediately!
    FakeAlarmSource siblingSource;
    siblingSource.shard = SHARD_A2;
    siblingSource.ownedTerm = t1;
    siblingSource.nowUnixMs = 5000;
    siblingSource.dbs[OBJ_SHARD_A2] = AuthoritativeDb::synced(1, 1000);
    wakeDue(store, siblingSource, SHARD_A2, t1, 5000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(siblingSource.dbs[OBJ_SHARD_A2].opens == 0, "sibling shard of deleted namespace must not open");
    KJ_REQUIRE(siblingSource.dbs[OBJ_SHARD_A2].firedCount == 0);
  }
  //    Item 3 exact paused-sibling-dispatch race:
  //    Pause sibling shard B (SHARD_A2) INSIDE readAlarm() right before dispatch;
  //    shard A observes `.deleted` and revokes the shared NamespaceRevocations;
  //    resume sibling shard B -> B's dispatch check sees the namespace revocation
  //    and fires ZERO alarms!
  {
    auto sharedRevocations = std::make_shared<NamespaceRevocations>();
    auto sibling = sharedRevocations->hold(SHARD_A2, t1);
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    store.setLatest(SHARD_A2, 1);
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 0, 0}, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, AlarmHint{SHARD_A2, OBJ_SHARD_A2, t1, 0, 0}, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource sourceA;
    sourceA.shard = SHARD_A;
    sourceA.ownedTerm = t1;
    sourceA.revocations = sharedRevocations;
    sourceA.nowUnixMs = 1000;
    sourceA.dbs[OBJ_1] = AuthoritativeDb::synced(1, 5000);

    FakeAlarmSource sourceB;
    sourceB.shard = SHARD_A2;
    sourceB.ownedTerm = t1;
    sourceB.revocations = sharedRevocations;
    sourceB.nowUnixMs = 2000;
    sourceB.holdReadAlarm = true;
    sourceB.dbs[OBJ_SHARD_A2] = AuthoritativeDb::synced(1, 1000, true, true);  // Due now!

    // Start sibling shard B and pause it INSIDE readAlarm() before dispatch!
    auto wakeB = wakeDue(store, sourceB, SHARD_A2, t1, 2000, SHARD_COUNT);
    KJ_REQUIRE(!wakeB.poll(wait));
    KJ_REQUIRE(sourceB.heldReads.size() == 1 && sourceB.dbs[OBJ_SHARD_A2].firedCount == 0);

    // While B is paused inside readAlarm(), shard A observes `.deleted`!
    store.onBeforeLatest = [&](const std::string&) { store.deletedNamespaces.insert(NS_A); };
    wakeDue(store, sourceA, SHARD_A, t1, 1000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(sharedRevocations->isNamespaceDeleted(NS_A));

    // Resume B inside readAlarm() -> shared revocation blocks dispatch BEFORE firing!
    sourceB.releaseAllReads();
    wakeB.wait(wait);
    KJ_REQUIRE(sourceB.dbs[OBJ_SHARD_A2].opens == 1);
    KJ_REQUIRE(sourceB.dbs[OBJ_SHARD_A2].firedCount == 0,
        "paused sibling shard B resuming after A observed .deleted must NEVER dispatch");
  }

  // 7. Delayed readAlarm resuming after ownership loss -> ZERO dispatches by former owner,
  //    hint survives, then successor dispatches EXACTLY once (§§6.5, 11).
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    const AlarmHint h{SHARD_A, OBJ_1, t1, 1, 100};
    publishHint(store, h, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource formerOwner;
    formerOwner.ownedTerm = t1;
    formerOwner.nowUnixMs = 100;
    formerOwner.holdReadAlarm = true;
    formerOwner.dbs[OBJ_1] = AuthoritativeDb::synced(1, 100, true, true);

    auto wake = wakeDue(store, formerOwner, SHARD_A, t1, 100, SHARD_COUNT);
    KJ_REQUIRE(!wake.poll(wait));
    formerOwner.owner = false;
    store.setLatest(SHARD_A, 2);
    formerOwner.releaseAllReads();
    wake.wait(wait);

    KJ_REQUIRE(formerOwner.dbs[OBJ_1].firedCount == 0,
        "former owner resuming after ownership loss must dispatch zero alarms");
    KJ_REQUIRE(store.objects.contains(key(h)), "hint must survive for successor");

    FakeAlarmSource successor;
    successor.ownedTerm = t2;
    successor.nowUnixMs = 100;
    successor.dbs[OBJ_1] = AuthoritativeDb::synced(1, 100, true, true);
    wakeDue(store, successor, SHARD_A, t2, 100, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].firedCount == 1, "successor must dispatch exactly once");
    KJ_REQUIRE(successor.dbs[OBJ_1].actualFiredAtUnixMs == 100);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty());
  }

  // 8. Failed open leaves hint intact while sibling wakes, AND saved storage error from
  //    hint removal is STILL propagated even if ownership is lost during next object's read!
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    const AlarmHint hintBroken{SHARD_A, OBJ_1, t1, 1, 100};
    const AlarmHint hintHealthy{SHARD_A, OBJ_2, t1, 1, 100};
    publishHint(store, hintBroken, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, hintHealthy, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 500;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(1, 100, true, true);
    source.dbs[OBJ_1].failOpen = true;
    source.dbs[OBJ_2] = AuthoritativeDb::synced(1, 100, true, true);

    KJ_REQUIRE(throwsStorageFailure([&] {
      wakeDue(store, source, SHARD_A, t1, 500, SHARD_COUNT).wait(wait);
    }));
    KJ_REQUIRE(store.objects.contains(key(hintBroken)));
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0);
    KJ_REQUIRE(source.dbs[OBJ_2].firedCount == 1);

    source.dbs[OBJ_1].failOpen = false;
    wakeDue(store, source, SHARD_A, t1, 500, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 1);
  }
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    const AlarmHint h1{SHARD_A, OBJ_1, t1, 1, 100};
    const AlarmHint h2{SHARD_A, OBJ_2, t1, 1, 100};
    publishHint(store, h1, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, h2, SHARD_COUNT, alwaysValidLease()).wait(wait);
    store.failRemoveKey = key(h1);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 500;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(1, 100, true, true);
    source.dbs[OBJ_2] = AuthoritativeDb::synced(1, 100, true, true);
    source.onReadAlarm = [&](const std::string& oid) {
      if (oid == OBJ_2) source.owner = false;
    };

    KJ_REQUIRE(throwsStorageFailure([&] {
      wakeDue(store, source, SHARD_A, t1, 500, SHARD_COUNT).wait(wait);
    }), "saved storage failure from OBJ_1 remove must not be dropped when ownership changes on OBJ_2");
  }
}

// Separate bucket-file models for small logs, merged logs, and snapshots, where
// a cold successor reconstructs database state strictly from published bucket files.
struct BucketDataFile {
  File::Kind kind;
  uint64_t startCommit = 0;
  uint64_t endCommit = 0;
  Term term{1};
  std::optional<uint64_t> alarmAtEnd;
};

struct BucketUploadModel {
  FakeHintStore store;
  FakeAlarmSource ownerSource;
  std::vector<BucketDataFile> files;
  uint64_t publishedThrough = 0;
  uint64_t partnerNotifiedThrough = 0;

  kj::Promise<bool> publishSmallLog(Database db, Term term, uint64_t startCommit, uint64_t endCommit,
      std::vector<AlarmCommit> sets, std::optional<uint64_t> alarmAtEnd) {
    const bool ok = co_await publishHintsBeforeUpload(store, ownerSource, SHARD_A, db, term,
        endCommit, [this]() { return publishedThrough; },
        std::move(sets), SHARD_COUNT);
    if (!ok) co_return false;
    files.push_back(BucketDataFile{File::SMALL_LOG, startCommit, endCommit, term, alarmAtEnd});
    publishedThrough = std::max(publishedThrough, endCommit);
    partnerNotifiedThrough = std::max(partnerNotifiedThrough, endCommit);
    co_return true;
  }

  kj::Promise<bool> publishSnapshot(Database db, Term term, uint64_t readStartCommit,
      std::vector<AlarmCommit> sets, std::optional<uint64_t> alarmAtEnd) {
    const bool ok = co_await publishHintsBeforeUpload(store, ownerSource, SHARD_A, db, term,
        readStartCommit, [this]() { return publishedThrough; },
        std::move(sets), SHARD_COUNT);
    if (!ok) co_return false;
    files.push_back(BucketDataFile{File::SNAPSHOT, 1, readStartCommit, term, alarmAtEnd});
    publishedThrough = std::max(publishedThrough, readStartCommit);
    partnerNotifiedThrough = std::max(partnerNotifiedThrough, readStartCommit);
    co_return true;
  }

  kj::Promise<bool> publishMergedLog(Database db, Term term, uint64_t startCommit, uint64_t endCommit,
      std::vector<AlarmCommit> sets, std::optional<uint64_t> alarmAtEnd) {
    const bool ok = co_await publishHintsBeforeUpload(store, ownerSource, SHARD_A, db, term,
        endCommit, [this]() { return publishedThrough; },
        std::move(sets), SHARD_COUNT);
    if (!ok) co_return false;
    files.push_back(BucketDataFile{File::MERGED_LOG, startCommit, endCommit, term, alarmAtEnd});
    publishedThrough = std::max(publishedThrough, endCommit);
    partnerNotifiedThrough = std::max(partnerNotifiedThrough, endCommit);
    co_return true;
  }

  AuthoritativeDb rebuildFromBucket(bool autoUploadOnFire = true) const {
    uint64_t commit = 0;
    std::optional<uint64_t> alarm;
    const BucketDataFile* bestSnap = nullptr;
    for (const auto& f : files) {
      if (f.kind == File::SNAPSHOT && (!bestSnap || f.endCommit > bestSnap->endCommit)) {
        bestSnap = &f;
      }
    }
    if (bestSnap) {
      commit = bestSnap->endCommit;
      alarm = bestSnap->alarmAtEnd;
    }
    while (true) {
      const BucketDataFile* next = nullptr;
      const uint64_t want = commit + 1;
      for (const auto& f : files) {
        if (f.kind == File::SNAPSHOT) continue;
        if (f.startCommit <= want && f.endCommit >= want) {
          if (!next || f.term > next->term || (f.term == next->term && f.endCommit > next->endCommit)) {
            next = &f;
          }
        }
      }
      if (!next) break;
      commit = next->endCommit;
      alarm = next->alarmAtEnd;
    }
    return AuthoritativeDb::synced(commit, alarm, true, autoUploadOnFire);
  }
};

void testSnapshotAndMergedLogSeparateBucketModels(kj::WaitScope& wait) {
  const Term t1{1};
  const Term t2{2};
  const Database db0{Object{NS_A, OBJ_1}, 0};

  // 1. Snapshot path.
  {
    BucketUploadModel m;
    m.store.setLatest(SHARD_A, 1);
    m.ownerSource.ownedTerm = t1;
    const std::vector<AlarmCommit> sets = {
      AlarmCommit{t1, 1, 1000},
      AlarmCommit{t1, 2, 2000},
    };

    m.store.failCreateKey = key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000});
    KJ_REQUIRE(throwsStorageFailure([&] {
      (void)m.publishSnapshot(db0, t1, 1, sets, 1000).wait(wait);
    }));
    KJ_REQUIRE(m.files.empty(), "failed hint must block snapshot publication");
    KJ_REQUIRE(m.partnerNotifiedThrough == 0, "failed hint must block partner notification");

    m.store.failCreateKey.reset();
    m.store.holdCreates = true;
    auto snapPromise = m.publishSnapshot(db0, t1, 1, sets, 1000);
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

    m.store.setLatest(SHARD_A, 2);
    FakeAlarmSource successor;
    successor.ownedTerm = t2;
    successor.nowUnixMs = 1000;
    successor.dbs[OBJ_1] = m.rebuildFromBucket();
    KJ_REQUIRE(successor.dbs[OBJ_1].uploadedCommit == 1 && successor.dbs[OBJ_1].uploadedAlarmDueUnixMs == 1000);
    wakeDue(m.store, successor, SHARD_A, t2, 1000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].opens == 1 && successor.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(successor.dbs[OBJ_1].actualFiredAtUnixMs == 1000);
  }

  // 1b. Items 5 & 29: BucketUploadModel itself uses live `publishedThrough` (never frozen capture!):
  //     pause snapshot hint-1 reply while partner uploads small log 1..3 (ending at cancellation 3)
  //     and reconciliation advances `m.publishedThrough` -> hint 1 removed, hint 2 never created,
  //     and rebuildFromBucket() recovers cancellation 3 (unset alarm) after delayed snapshot[1..2]!
  {
    BucketUploadModel m;
    m.store.setLatest(SHARD_A, 1);
    m.ownerSource.ownedTerm = t1;
    const AlarmHint hint1{SHARD_A, OBJ_1, t1, 1, 1000};
    const AlarmHint hint2{SHARD_A, OBJ_1, t1, 2, 2000};

    m.store.holdCreateReplies = true;
    auto snapP = m.publishSnapshot(db0, t1, 2,
        {AlarmCommit{t1, 1, 1000}, AlarmCommit{t1, 2, 2000}}, 2000);
    KJ_REQUIRE(!snapP.poll(wait));
    KJ_REQUIRE(m.store.objects.contains(key(hint1)), "hint 1 visible before reply held");

    m.store.holdCreateReplies = false;
    publishPartnerHint(m.store, SHARD_A, db0, t1, 3, SHARD_COUNT, alwaysValidLease()).wait(wait);
    // Record the partner's uploaded log covering commits 1..3 (cancellation at commit 3)
    // BEFORE advancing publishedThrough, so bucket recovery sees cancellation 3!
    m.files.push_back(BucketDataFile{File::SMALL_LOG, 1, 3, t1, std::nullopt});
    m.publishedThrough = 3;
    m.ownerSource.dbs[OBJ_1] = AuthoritativeDb::synced(3, std::nullopt);
    reconcileHints(m.store, m.ownerSource, SHARD_A, db0.object, t1,
        AlarmState{3, std::nullopt, false}, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(m.store.hintsFor(SHARD_A, OBJ_1).empty(), "reconciliation removes visible hint 1");

    m.store.releaseAllHeldCreates();
    KJ_REQUIRE(snapP.wait(wait));
    KJ_REQUIRE(!m.store.createCallsByKey.contains(key(hint2)),
        "BucketUploadModel must read live publishedThrough and never create retired hint 2");
    KJ_REQUIRE(m.store.hintsFor(SHARD_A, OBJ_1).empty());

    const auto recovered = m.rebuildFromBucket();
    KJ_REQUIRE(recovered.uploadedCommit == 3 && !recovered.uploadedAlarmDueUnixMs.has_value(),
        "bucket recovery after delayed snapshot[1..2] + partner log[1..3] must recover cancellation 3");
  }

  // 2. Merged-log path.
  {
    BucketUploadModel m;
    m.store.setLatest(SHARD_A, 1);
    m.ownerSource.ownedTerm = t1;
    const std::vector<AlarmCommit> sets = {
      AlarmCommit{t1, 1, 1000},
      AlarmCommit{t1, 2, 4000},
      AlarmCommit{t1, 3, 9000},
    };

    m.store.failCreateKey = key(AlarmHint{SHARD_A, OBJ_1, t1, 2, 4000});
    KJ_REQUIRE(throwsStorageFailure([&] {
      (void)m.publishMergedLog(db0, t1, 1, 2, sets, 4000).wait(wait);
    }));
    KJ_REQUIRE(m.files.empty(), "failed hint must block merged-log publication");
    KJ_REQUIRE(m.partnerNotifiedThrough == 0, "failed hint must block partner notification");

    m.store.failCreateKey.reset();
    KJ_REQUIRE(m.publishMergedLog(db0, t1, 1, 2, sets, 4000).wait(wait));
    KJ_REQUIRE(m.files.size() == 1 && m.files[0].kind == File::MERGED_LOG && m.files[0].endCommit == 2);
    KJ_REQUIRE(m.partnerNotifiedThrough == 2);
    KJ_REQUIRE(m.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000})));
    KJ_REQUIRE(m.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 2, 4000})));
    KJ_REQUIRE(!m.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 3, 9000})));

    m.store.setLatest(SHARD_A, 2);
    FakeAlarmSource successor;
    successor.ownedTerm = t2;
    successor.dbs[OBJ_1] = m.rebuildFromBucket();
    KJ_REQUIRE(successor.dbs[OBJ_1].uploadedCommit == 2 && successor.dbs[OBJ_1].uploadedAlarmDueUnixMs == 4000);

    successor.nowUnixMs = 1000;
    wakeDue(m.store, successor, SHARD_A, t2, 1000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].firedCount == 0);
    KJ_REQUIRE(m.store.hintsFor(SHARD_A, OBJ_1).size() == 1);

    successor.nowUnixMs = 4000;
    wakeDue(m.store, successor, SHARD_A, t2, 4000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(successor.dbs[OBJ_1].actualFiredAtUnixMs == 4000);
  }
}

void testCancelReconcileTakeoverAndReplacement(kj::WaitScope& wait) {
  const Term t1{1};
  const Term t2{2};
  const Object obj1{NS_A, OBJ_1};
  const Database db0{obj1, 0};

  BucketUploadModel m;
  m.store.setLatest(SHARD_A, 1);
  m.ownerSource.ownedTerm = t1;
  m.ownerSource.dbs[OBJ_1] = AuthoritativeDb::synced(1, 1000);

  KJ_REQUIRE(m.publishSmallLog(db0, t1, 1, 1, {AlarmCommit{t1, 1, 1000}}, 1000).wait(wait));
  const AlarmHint cancelledHint{SHARD_A, OBJ_1, t1, 1, 1000};
  KJ_REQUIRE(m.store.objects.contains(key(cancelledHint)));

  KJ_REQUIRE(m.publishSmallLog(db0, t1, 2, 2, {AlarmCommit{t1, 1, 1000}}, std::nullopt).wait(wait));
  reconcileHints(m.store, m.ownerSource, SHARD_A, obj1, t1, AlarmState{2, std::nullopt, false}, SHARD_COUNT).wait(wait);
  KJ_REQUIRE(!m.store.objects.contains(key(cancelledHint)));

  const AlarmCommit survivingSet{t1, 3, 5000};
  KJ_REQUIRE(m.publishSmallLog(db0, t1, 3, 3, {AlarmCommit{t1, 1, 1000}, survivingSet}, 5000).wait(wait));
  const AlarmHint survivingHint{SHARD_A, OBJ_1, t1, 3, 5000};
  KJ_REQUIRE(m.store.objects.contains(key(survivingHint)));

  m.store.setLatest(SHARD_A, 2);
  m.ownerSource.ownedTerm = t2;
  KJ_REQUIRE(m.publishSnapshot(db0, t2, 3, {AlarmCommit{t1, 1, 1000}, survivingSet}, 5000).wait(wait));

  KJ_REQUIRE(!m.store.objects.contains(key(cancelledHint)), "replacement must never recreate cancelled hint");
  KJ_REQUIRE(m.store.objects.contains(key(survivingHint)), "surviving alarm B must remain protected");

  FakeAlarmSource successor;
  successor.ownedTerm = t2;
  successor.dbs[OBJ_1] = m.rebuildFromBucket();
  successor.nowUnixMs = 1000;
  wakeDue(m.store, successor, SHARD_A, t2, 1000, SHARD_COUNT).wait(wait);
  KJ_REQUIRE(successor.dbs[OBJ_1].opens == 0, "no obsolete hint may wake at cancelled time");

  successor.nowUnixMs = 5000;
  wakeDue(m.store, successor, SHARD_A, t2, 5000, SHARD_COUNT).wait(wait);
  KJ_REQUIRE(successor.dbs[OBJ_1].opens == 1 && successor.dbs[OBJ_1].firedCount == 1);
  KJ_REQUIRE(successor.dbs[OBJ_1].actualFiredAtUnixMs == 5000);
  KJ_REQUIRE(m.store.hintsFor(SHARD_A, OBJ_1).empty());
}

// Item 8: Exhaustive interleavings faithfully respecting §§6.3 & 11:
// - Acquire term 2 FIRST before partner answers & markDue.
// - Assert the successor's (t2, 0, 0) hint ALREADY exists in the bucket at OPEN.
// - Delay ONLY actual permitted operations:
//   * delayed create writes an actual hint from term 1's history (or a partner's
//     actual due-now hint for term 1's last commit), never a fabricated timestamp;
//   * delayed delete removes ONLY a superseded hint that term 1's removal rule
//     was actually permitted to delete (never deleting SET_ONLY's sole exact hint!).
void testExhaustiveInterleavings(kj::WaitScope& wait) {
  const Term t1{1};
  const Term t2{2};
  const Term t3{3};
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

  for (const auto scenario : scenarios) {
    for (const bool ownerPublishedHint : {false, true}) {
      for (const int partnerMode : {0, 1, 2}) {
        for (const bool remoteFirst : {true, false}) {
          for (const bool secondTakeoverImmediate : {false, true}) {
            for (const auto lateWriteAt : delayPoints) {
              for (const auto lateDeleteAt : delayPoints) {
                // Under §11, term 1 is only authorized to issue a hint delete once it has
                // uploaded and established the superseding state/hint under term 1.
                if (!ownerPublishedHint && lateDeleteAt != DelayPoint::NONE) continue;

                ++schedulesChecked;
                FakeHintStore store;
                store.recordEvents = false;
                store.setLatest(SHARD_A, 1);
                store.markOpenInBucket(SHARD_A, 1);

                uint64_t commit = 0;
                std::optional<uint64_t> dbAlarm;
                std::vector<AlarmHint> oldOwnerHints;
                std::map<uint64_t, std::optional<uint64_t>> term1ConfirmedCommits;
                std::map<uint64_t, std::optional<uint64_t>> bucketUploadedCommits;

                auto recordSet = [&](uint64_t due) {
                  ++commit;
                  dbAlarm = due;
                  term1ConfirmedCommits[commit] = due;
                  oldOwnerHints.push_back(AlarmHint{SHARD_A, OBJ_1, t1, commit, due});
                };
                auto recordCancel = [&]() {
                  ++commit;
                  dbAlarm = std::nullopt;
                  term1ConfirmedCommits[commit] = std::nullopt;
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

                // Partners hold term-1 confirmed records according to partnerMode!
                std::map<uint64_t, std::optional<uint64_t>> remotePartnerLog;
                std::map<uint64_t, std::optional<uint64_t>> localPartnerLog;
                if (partnerMode == 0 || partnerMode == 2) remotePartnerLog = term1ConfirmedCommits;
                if (partnerMode == 1 || partnerMode == 2) localPartnerLog = term1ConfirmedCommits;

                // Term 1 is the first term (no prior opened term takeover hint `(1,0,0)`!).
                // When ownerPublishedHint is true, term 1 published its own hints and uploaded
                // its commits; for SET_ONLY with an in-flight delete, a partner also previously
                // uploaded commit 1 with its due-now hint `(1,1,0)`, giving reconcileHints a
                // real obsolete hint to delete after ensuring exact `(1,1,1000)`!
                const AlarmHint partnerDueHintForSetOnly{SHARD_A, OBJ_1, t1, 1, 0};
                if (ownerPublishedHint) {
                  for (const auto& h : oldOwnerHints) {
                    publishHint(store, h, SHARD_COUNT, alwaysValidLease()).wait(wait);
                  }
                  if (scenario == Scenario::SET_ONLY && lateDeleteAt != DelayPoint::NONE) {
                    publishPartnerHint(store, SHARD_A, db0, t1, 1, SHARD_COUNT,
                        alwaysValidLease()).wait(wait);
                  }
                  for (const auto& [c, due] : term1ConfirmedCommits) {
                    bucketUploadedCommits[c] = due;
                  }
                }

                // Start ONLY operations genuinely authorized under term 1 BEFORE takeover:
                // 1. Authorized term-1 in-flight create (either term 1's unuploaded owner setter
                //    hint when !ownerPublishedHint, or a partner's due-now hint for term 1).
                kj::Maybe<kj::Promise<void>> inFlightLateCreate;
                if (lateWriteAt != DelayPoint::NONE) {
                  const AlarmHint permittedLateCreate = ownerPublishedHint
                      ? AlarmHint{SHARD_A, OBJ_1, t1, commit, 0}
                      : oldOwnerHints.front();
                  store.holdCreates = true;
                  inFlightLateCreate = publishHint(store, permittedLateCreate, SHARD_COUNT,
                      alwaysValidLease());
                  KJ_IF_SOME(p, inFlightLateCreate) {
                    KJ_REQUIRE(!p.poll(wait));
                  }
                  KJ_REQUIRE(store.heldCreates.size() == 1);
                  store.holdCreates = false;
                }

                // 2. Authorized term-1 in-flight delete issued by REAL reconcileHints under
                //    term 1 BEFORE takeover (establishes any required exact hint and confirms
                //    latest(t1) BEFORE putting DELETE in flight!). Assert the EXACT key held:
                //    - SET_ONLY: partner due-now hint (1, 1, 0)
                //    - SET_THEN_RESCHEDULE / SET_THEN_CANCEL / SET_CANCEL_REUSE_SAME_TIME:
                //      setter 1 (1, 1, 1000)!
                FakeAlarmSource term1Source;
                term1Source.shard = SHARD_A;
                term1Source.ownedTerm = t1;
                term1Source.dbs[OBJ_1] = AuthoritativeDb::synced(commit, dbAlarm, true, true);
                kj::Maybe<kj::Promise<void>> inFlightLateDelete;
                if (lateDeleteAt != DelayPoint::NONE) {
                  const std::string expectedHeldKey = scenario == Scenario::SET_ONLY
                      ? key(partnerDueHintForSetOnly)
                      : key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000});
                  store.holdDeletes = true;
                  inFlightLateDelete = reconcileHints(store, term1Source, SHARD_A,
                      Object{NS_A, OBJ_1}, t1, AlarmState{commit, dbAlarm, false}, SHARD_COUNT);
                  KJ_IF_SOME(p, inFlightLateDelete) {
                    KJ_REQUIRE(!p.poll(wait));
                  }
                  KJ_REQUIRE(store.heldDeletes.size() == 1 &&
                      store.heldDeleteKeys.size() == 1 &&
                      store.heldDeleteKeys.front() == expectedHeldKey,
                      "reconcileHints must hold the exact real obsolete hint key for this scenario");
                  if (dbAlarm.has_value()) {
                    const AlarmHint exactT1{SHARD_A, OBJ_1, t1, commit, *dbAlarm};
                    KJ_REQUIRE(store.objects.contains(key(exactT1)),
                        "term 1 reconcileHints must establish exact hint before issuing any delete");
                  }
                  store.holdDeletes = false;
                }

                auto releaseInFlightAt = [&](DelayPoint stage) {
                  if (lateWriteAt == stage) {
                    store.releaseAllHeldCreates();
                    KJ_IF_SOME(p, inFlightLateCreate) {
                      p.wait(wait);
                      inFlightLateCreate = kj::none;
                    }
                  }
                  if (lateDeleteAt == stage) {
                    term1Source.owner = false;
                    store.releaseAllHeldDeletes();
                    KJ_IF_SOME(p, inFlightLateDelete) {
                      p.wait(wait);
                      inFlightLateDelete = kj::none;
                    }
                  }
                };

                std::vector<Database> remotePartnerPage;
                std::vector<Database> localPartnerPage;
                if (partnerMode == 0 || partnerMode == 2) remotePartnerPage.push_back(db0);
                if (partnerMode == 1 || partnerMode == 2) localPartnerPage.push_back(db0);
                remotePartnerPage.push_back(Database{Object{NS_A, OBJ_COLD}, 1});
                localPartnerPage.push_back(dbFacet);

                // §6.3 step 1: Acquire term 2 FIRST before partner uploads, partner answers & markDue!
                store.setLatest(SHARD_A, 2);

                // §§4.1, 6.3 steps 4–5, 11: Before uploading its held commits into the bucket,
                // the partner FIRST writes its due-now hint `(t1, lastCommit, 0)` into the bucket;
                // only then do its commits reach the bucket, followed by successor's markDue `(t2,0,0)`
                // strictly BEFORE TermKey::TERM (OPEN).
                auto runPartnerAnswerAndUpload = [&](std::vector<Database> page,
                    const std::map<uint64_t, std::optional<uint64_t>>& partnerLog) {
                  KJ_REQUIRE(!store.isOpenInBucket(SHARD_A, 2), "partner upload & markDue must finish before OPEN");
                  if (!partnerLog.empty()) {
                    const uint64_t lastPartnerCommit = partnerLog.rbegin()->first;
                    publishPartnerHint(store, SHARD_A, db0, t1, lastPartnerCommit, SHARD_COUNT,
                        alwaysValidLease()).wait(wait);
                    const AlarmHint partnerDueHint{SHARD_A, OBJ_1, t1, lastPartnerCommit, 0};
                    KJ_REQUIRE(store.objects.contains(key(partnerDueHint)),
                        "partner must establish (t1, lastCommit, 0) hint BEFORE uploading commits (§§4.1, 11)");
                    for (const auto& [c, due] : partnerLog) {
                      bucketUploadedCommits[c] = due;
                    }
                  }
                  markDue(store, SHARD_A, t2, std::move(page), SHARD_COUNT,
                      alwaysValidLease(), MARK_DUE_MAX_IN_FLIGHT).wait(wait);
                };
                if (remoteFirst) {
                  runPartnerAnswerAndUpload(remotePartnerPage, remotePartnerLog);
                  releaseInFlightAt(DelayPoint::BEFORE_OPEN);
                  runPartnerAnswerAndUpload(localPartnerPage, localPartnerLog);
                } else {
                  runPartnerAnswerAndUpload(localPartnerPage, localPartnerLog);
                  releaseInFlightAt(DelayPoint::BEFORE_OPEN);
                  runPartnerAnswerAndUpload(remotePartnerPage, remotePartnerLog);
                }

                // §6.3 step 6: Assert successor's (t2, 0, 0) hint ALREADY exists in bucket at OPEN!
                const AlarmHint successorHint{SHARD_A, OBJ_1, t2, 0, 0};
                KJ_REQUIRE(store.objects.contains(key(successorHint)),
                    "successor's (t2, 0, 0) hint must exist in bucket at OPEN");
                store.markOpenInBucket(SHARD_A, 2);

                Term activeTerm = t2;
                if (secondTakeoverImmediate) {
                  store.setLatest(SHARD_A, 3);
                  KJ_REQUIRE(store.objects.contains(key(successorHint)),
                      "prior successor hint must survive into term 3 OPEN");
                  store.markOpenInBucket(SHARD_A, 3);
                  activeTerm = t3;
                }

                releaseInFlightAt(DelayPoint::AFTER_OPEN);

                // Reconstruct successor DB state STRICTLY by replaying uploaded bucket commits!
                uint64_t replayedCommit = 0;
                std::optional<uint64_t> replayedAlarm;
                for (const auto& [c, due] : bucketUploadedCommits) {
                  KJ_REQUIRE(c == replayedCommit + 1, "bucket commit log must be contiguous after partner uploads");
                  replayedCommit = c;
                  replayedAlarm = due;
                }
                KJ_REQUIRE(replayedCommit == commit && replayedAlarm == dbAlarm,
                    "replayed bucket commits after partner uploads must recover exact term-1 state");

                FakeAlarmSource activeOwner;
                activeOwner.ownedTerm = activeTerm;
                activeOwner.dbs[OBJ_1] = AuthoritativeDb::synced(replayedCommit, replayedAlarm, true,
                    /*autoUploadOnFire=*/true);
                activeOwner.dbs[OBJ_COLD] = AuthoritativeDb::synced(0, std::nullopt, true, true);

                activeOwner.nowUnixMs = 500;
                wakeDue(store, activeOwner, SHARD_A, activeTerm, 500, SHARD_COUNT).wait(wait);
                releaseInFlightAt(DelayPoint::AFTER_FIRST_WAKE);

                for (const uint64_t now : {1000ull, 3000ull, 4000ull}) {
                  activeOwner.nowUnixMs = now;
                  wakeDue(store, activeOwner, SHARD_A, activeTerm, now, SHARD_COUNT).wait(wait);
                }

                const auto& finalDb = activeOwner.dbs[OBJ_1];
                if (replayedAlarm.has_value()) {
                  KJ_REQUIRE(finalDb.firedCount == 1, "live alarm must fire exactly once");
                  KJ_REQUIRE(finalDb.actualFiredAtUnixMs == *replayedAlarm,
                      "alarm must fire at its exact authoritative due time");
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
  KJ_REQUIRE(schedulesChecked == 4 * 1 * 3 * 2 * 2 * 4 * 1 + 4 * 1 * 3 * 2 * 2 * 4 * 4, schedulesChecked);
}

// Item 11: 10,000 due objects AND bounded-memory page-by-page streaming reconciliation
// for a single object with 2,500 obsolete hints across 5 pages.
void testScaleAndStreamingReconcile(kj::WaitScope& wait) {
  // 1. 10,000 due objects -> 10 shard list calls, 10,000 object list calls.
  {
    FakeHintStore store;
    store.recordEvents = false;
    store.pageSize = 1000;
    store.setLatest(SHARD_A, 1);
    const Term t1{1};

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 5000;

    constexpr uint64_t OBJECT_COUNT = 10000;
    for (uint64_t i = 1; i <= OBJECT_COUNT; ++i) {
      const auto oid = makeObjectIdOnShard(1, i);
      store.objects.emplace(key(AlarmHint{SHARD_A, oid, t1, 1, 1000}), FORMAT_BODY);
      source.dbs.emplace(oid, AuthoritativeDb::synced(1, 1000, true, /*autoUploadOnFire=*/true));
    }

    wakeDue(store, source, SHARD_A, t1, 5000, SHARD_COUNT).wait(wait);

    KJ_REQUIRE(store.shardListCalls == 10, store.shardListCalls);
    KJ_REQUIRE(store.objectListCalls == OBJECT_COUNT, store.objectListCalls);
    KJ_REQUIRE(store.objects.empty(), "all 10,000 hints reconciled");
    uint64_t totalFired = 0;
    for (const auto& [_, db] : source.dbs) totalFired += db.firedCount;
    KJ_REQUIRE(totalFired == OBJECT_COUNT);
  }

  // 2. Single object with 2,500 obsolete hints across 5 pages (pageSize=500):
  //    must stream removals per page (500 deletes BEFORE page 2 is fetched),
  //    ensure exactHint before first delete, and call latest() exactly once!
  {
    FakeHintStore store;
    store.recordEvents = false;
    store.pageSize = 500;
    store.setLatest(SHARD_A, 2);
    const Term t1{1};
    const Term t2{2};

    for (uint64_t c = 1; c <= 2500; ++c) {
      store.objects.emplace(key(AlarmHint{SHARD_A, OBJ_1, t1, c, 1000}), FORMAT_BODY);
    }

    std::vector<uint64_t> removesAtPageStart;
    store.onBeforeListObject = [&](const std::string&, const std::string&) {
      removesAtPageStart.push_back(store.totalRemoveCalls);
    };

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(10, 9000);

    reconcileHints(store, source, SHARD_A, Object{NS_A, OBJ_1}, t2,
        AlarmState{10, 9000, false}, SHARD_COUNT).wait(wait);

    // 2,500 obsolete t1 hints + newly created exactHint (t2 > t1) = 2,501 keys across 6 pages!
    KJ_REQUIRE(store.objectListCalls == 6, store.objectListCalls);
    KJ_REQUIRE(removesAtPageStart.size() == 6);
    KJ_REQUIRE(removesAtPageStart[0] == 0);
    KJ_REQUIRE(removesAtPageStart[1] == 500, "page 1's 500 hints must be deleted BEFORE page 2 is fetched");
    KJ_REQUIRE(removesAtPageStart[2] == 1000, "page 2's 500 hints must be deleted BEFORE page 3 is fetched");
    KJ_REQUIRE(removesAtPageStart[3] == 1500);
    KJ_REQUIRE(removesAtPageStart[4] == 2000);
    KJ_REQUIRE(removesAtPageStart[5] == 2500);
    KJ_REQUIRE(store.totalRemoveCalls == 2500);
    KJ_REQUIRE(store.latestCalls == 1, "latest() confirmed once before first page's deletions");
    const auto remaining = store.hintsFor(SHARD_A, OBJ_1);
    KJ_REQUIRE(remaining.size() == 1 && remaining[0] == (AlarmHint{SHARD_A, OBJ_1, t2, 10, 9000}));
  }
}

// Item 17: 100,001 nonfinal pages of unknown names followed by a due alarm on page 100,002,
// plus resumable wakeDuePage cursor (including split objects across pass boundaries) and
// cycle detection across both short (A->B->A) and long (> 1024) cycles!
class SparseUnknownHintStore final: public HintStore {
public:
  uint64_t unknownPages = 100001;
  AlarmHint finalDueHint{SHARD_A, OBJ_1, Term{1}, 1, 1000};
  uint64_t listCalls = 0;
  bool hintRemoved = false;

  kj::Promise<void> createOnce(AlarmHint) override { co_return; }

  kj::Promise<ObjectListingPage> list(Shard shard, std::string continuation) override {
    ++listCalls;
    uint64_t pageIndex = 0;
    if (!continuation.empty()) {
      KJ_REQUIRE(continuation.starts_with("p-"));
      pageIndex = std::stoull(continuation.substr(2));
    }
    ObjectListingPage page;
    page.dateUnixMs = 10000;
    if (pageIndex < unknownPages) {
      // Item 24: Strictly ASCII byte-ordered unknown names preceding hexadecimal
      // object IDs ('!' = 0x21 < '0' = 0x30) with fixed-width zero-padded index (§12).
      char buf[32];
      std::snprintf(buf, sizeof(buf), "!unknown-v2-%08llu",
          static_cast<unsigned long long>(pageIndex));
      const std::string unknownKey = alarmsPrefix(shard) + buf;
      KJ_REQUIRE(unknownKey < key(finalDueHint), "unknown name must precede hex object in byte order");
      page.objects.push_back(ListedObject{unknownKey, 9000, "\"e\"", 4, 10000});
      page.nextToken = "p-" + std::to_string(pageIndex + 1);
    } else if (!hintRemoved) {
      page.objects.push_back(ListedObject{key(finalDueHint), 9000, "\"e\"", FORMAT_BODY.size(), 10000});
    }
    co_return page;
  }

  kj::Promise<ObjectListingPage> listObject(Shard, std::string, std::string) override {
    ObjectListingPage page;
    page.dateUnixMs = 10000;
    if (!hintRemoved) {
      page.objects.push_back(ListedObject{key(finalDueHint), 9000, "\"e\"", FORMAT_BODY.size(), 10000});
    }
    co_return page;
  }

  kj::Promise<bool> latest(Shard, Term) override { co_return true; }

  kj::Promise<void> remove(AlarmHint hint) override {
    if (hint == finalDueHint) hintRemoved = true;
    co_return;
  }
};

class CyclingHintStore final: public HintStore {
public:
  uint64_t listCalls = 0;
  size_t cycleLength = 2;  // 2 => A -> B -> A

  kj::Promise<void> createOnce(AlarmHint) override { co_return; }
  kj::Promise<ObjectListingPage> list(Shard, std::string continuation) override {
    ++listCalls;
    KJ_REQUIRE(listCalls <= cycleLength * 4 + 16, "cycle detection failed to stop scan");
    ObjectListingPage page;
    uint64_t idx = 0;
    if (!continuation.empty()) {
      KJ_REQUIRE(continuation.starts_with("tok-"));
      idx = std::stoull(continuation.substr(4)) + 1;
    }
    page.nextToken = "tok-" + std::to_string(idx % cycleLength);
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

void testSparseScanResumptionAndCycleDetection(kj::WaitScope& wait) {
  const Term t1{1};

  // 1. 100,001 nonfinal pages of unknown names followed by due alarm on page 100,002 via wakeDue()!
  {
    SparseUnknownHintStore sparse;
    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 2000;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(1, 1000, true, /*autoUploadOnFire=*/true);

    wakeDue(sparse, source, SHARD_A, t1, 2000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(sparse.listCalls == 100002, sparse.listCalls);
    KJ_REQUIRE(source.dbs[OBJ_1].opens == 1 && source.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(sparse.hintRemoved);
  }

  // 2. Resumable wakeDuePage() with maxPages=1000 across 100,001 unknown pages + due alarm!
  {
    SparseUnknownHintStore sparse;
    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 2000;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(1, 1000, true, /*autoUploadOnFire=*/true);

    WakeScanCursor cursor;
    uint64_t passes = 0;
    while (!cursor.done) {
      ++passes;
      auto res = wakeDuePage(sparse, source, SHARD_A, t1, 2000, SHARD_COUNT,
          std::move(cursor), /*maxPages=*/1000).wait(wait);
      KJ_REQUIRE(res.firstError == kj::none);
      cursor = std::move(res.cursor);
    }
    KJ_REQUIRE(passes == 101, passes);
    KJ_REQUIRE(sparse.listCalls == 100002, sparse.listCalls);
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(sparse.hintRemoved);
  }

  // 3. Resumable wakeDuePage() with maxPages=1 carrying a split object across cursor boundaries!
  {
    FakeHintStore store;
    store.pageSize = 1;
    store.setLatest(SHARD_A, 1);
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 1, 9000}, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 2, 100}, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 500;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(2, 100, true, /*autoUploadOnFire=*/true);

    WakeScanCursor cursor;
    {
      auto res = wakeDuePage(store, source, SHARD_A, t1, 500, SHARD_COUNT, std::move(cursor), 1).wait(wait);
      KJ_REQUIRE(res.firstError == kj::none);
      cursor = std::move(res.cursor);
    }
    KJ_REQUIRE(!cursor.done && cursor.pendingObjectId == OBJ_1 && cursor.pendingMinDueUnixMs == 9000);
    KJ_REQUIRE(source.dbs[OBJ_1].opens == 0, "split object must wait for its second page");

    {
      auto res = wakeDuePage(store, source, SHARD_A, t1, 500, SHARD_COUNT, std::move(cursor), 1).wait(wait);
      KJ_REQUIRE(res.firstError == kj::none);
      cursor = std::move(res.cursor);
    }
    KJ_REQUIRE(cursor.done);
    KJ_REQUIRE(source.dbs[OBJ_1].opens == 1 && source.dbs[OBJ_1].firedCount == 1);
  }

  // 3b. Item 17 exact scenario: 1-page budget, page 1 lists due A (OBJ_1) AND due B (OBJ_2)
  //     with continuation token to page 2 (OBJ_3). Lose A's open reply on EVERY retry!
  //     wakeDuePage MUST return BOTH the saved error for A AND the resumable cursor carrying
  //     pending B so pass 2 advances past A and wakes/fires B instead of restarting before B!
  {
    FakeHintStore store;
    store.pageSize = 2;  // Page 1: OBJ_1 (due) & OBJ_2 (due, pending across boundary); Page 2: OBJ_3 (future).
    store.setLatest(SHARD_A, 1);
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 1, 100}, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, AlarmHint{SHARD_A, OBJ_2, t1, 1, 100}, SHARD_COUNT, alwaysValidLease()).wait(wait);
    publishHint(store, AlarmHint{SHARD_A, OBJ_3, t1, 1, 9000}, SHARD_COUNT, alwaysValidLease()).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 500;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(1, 100, true, true);
    source.dbs[OBJ_1].failOpen = true;  // Persistently fails on every retry!
    source.dbs[OBJ_2] = AuthoritativeDb::synced(1, 100, true, true);
    source.dbs[OBJ_3] = AuthoritativeDb::synced(1, 9000, true, true);

    auto pass1 = wakeDuePage(store, source, SHARD_A, t1, 500, SHARD_COUNT, {}, /*maxPages=*/1).wait(wait);
    KJ_REQUIRE(pass1.firstError != kj::none, "pass 1 must report A's saved open error");
    KJ_REQUIRE(!pass1.cursor.done && !pass1.cursor.continuation.empty(),
        "pass 1 must return resumable cursor alongside A's saved error");
    KJ_REQUIRE(pass1.cursor.pendingObjectId == OBJ_2,
        "B must remain preserved in returned cursor");
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0 && source.dbs[OBJ_2].firedCount == 0);

    // Pass 2 resumes from pass1.cursor -> opens and FIRES B without restarting before A!
    auto pass2 = wakeDuePage(store, source, SHARD_A, t1, 500, SHARD_COUNT,
        std::move(pass1.cursor), /*maxPages=*/1).wait(wait);
    KJ_REQUIRE(pass2.firstError == kj::none);
    KJ_REQUIRE(pass2.cursor.done);
    KJ_REQUIRE(source.dbs[OBJ_1].opens == 1, "pass 2 must not restart at failing A");
    KJ_REQUIRE(source.dbs[OBJ_2].opens == 1 && source.dbs[OBJ_2].firedCount == 1,
        "resuming with returned cursor must wake and fire B");
    KJ_REQUIRE(source.dbs[OBJ_3].opens == 0);
  }

  // 4. Short cycle (A->B->A) in wakeDue, resumed wakeDuePage(maxPages=1), reconcileHints,
  //    and discoverLostOwnerLocators. Long empty runs must also stop on the first repeat.
  {
    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.dbs[OBJ_1] = AuthoritativeDb::synced(1, std::nullopt);

    {
      CyclingHintStore cyclic;
      cyclic.cycleLength = 2;
      KJ_REQUIRE(throwsStorageFailure([&] { wakeDue(cyclic, source, SHARD_A, t1, 1000, SHARD_COUNT).wait(wait); }));
      KJ_REQUIRE(cyclic.listCalls == 3);
    }
    {
      CyclingHintStore cyclic;
      cyclic.cycleLength = 2;
      WakeScanCursor cursor;
      KJ_REQUIRE(throwsStorageFailure([&] {
        while (!cursor.done) {
          auto res = wakeDuePage(cyclic, source, SHARD_A, t1, 1000, SHARD_COUNT,
              std::move(cursor), 1).wait(wait);
          cursor = std::move(res.cursor);
        }
      }), "resumed wakeDuePage(maxPages=1) must detect A->B->A cycle across passes");
      KJ_REQUIRE(cyclic.listCalls == 3);
    }
    {
      CyclingHintStore longCyclic;
      longCyclic.cycleLength = 5000;
      KJ_REQUIRE(throwsStorageFailure([&] {
        wakeDue(longCyclic, source, SHARD_A, t1, 1000, SHARD_COUNT).wait(wait);
      }));
      KJ_REQUIRE(longCyclic.listCalls == longCyclic.cycleLength + 1, longCyclic.listCalls);
    }
    {
      // A saved token supplied without a history still belongs to this scan (§12).
      CyclingHintStore cyclic;
      WakeScanCursor saved;
      saved.continuation = "tok-1";
      KJ_REQUIRE(throwsStorageFailure([&] {
        wakeDuePage(cyclic, source, SHARD_A, t1, 1000, SHARD_COUNT, std::move(saved), 2).wait(wait);
      }), "ignored the starting token");
      KJ_REQUIRE(cyclic.listCalls == 2);
    }
    for (size_t length: {2u, 65537u}) {
      CyclingHintStore cyclic;
      cyclic.cycleLength = length;
      KJ_REQUIRE(throwsStorageFailure([&] {
        reconcileHints(cyclic, source, SHARD_A, Object{NS_A, OBJ_1}, t1,
            AlarmState{1, std::nullopt, false}, SHARD_COUNT).wait(wait);
      }));
      KJ_REQUIRE(cyclic.listCalls == length + 1, cyclic.listCalls);
    }
    {
      CyclingLocatorStore cyclic;
      bool completed = false;
      KJ_REQUIRE(throwsStorageFailure([&] {
        discoverLostOwnerLocators(cyclic,
            [](const std::string&, uint64_t) { return true; },
            [](AlarmLocator) {}).wait(wait);
        completed = true;
      }));
      KJ_REQUIRE(!completed, "repeating continuation token must never declare discovery complete");
      KJ_REQUIRE(cyclic.listCalls == 3);
    }
  }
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

    std::vector<std::pair<bool, std::string>> combined;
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

void testColdTenantResolutionLocatorLifecycleIsolationAndOwnerBinding(kj::WaitScope& wait) {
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
    KJ_REQUIRE(!resolveAlarmTenant(resolver, NS_MISSING).wait(wait).has_value());
    KJ_REQUIRE(throwsStorageFailure([&] {
      (void)resolveAlarmTenant(resolver, NS_BROKEN).wait(wait);
    }));
  }

  // 2. Confirmed first alarm on partners with EMPTY hint directory + all stop points +
  //    Item 19 winning-owner identity binding on publishLocator!
  {
    FakeHintStore hintStore;
    FakeLocatorStore locStore;
    const Term t5{5};
    const Term t6{6};
    const Term t7{7};
    const std::string p5(32, '5'), p6(32, '6'), p7(32, '7'), p9(32, '9'), pOther(32, 'e');

    std::map<std::tuple<std::string, uint32_t, uint64_t>, TermOwner> termOwners;
    auto readTermOwner = [&](Shard s, Term t) -> kj::Promise<std::optional<TermOwner>> {
      const auto it = termOwners.find({s.namespaceId, s.number, t});
      if (it == termOwners.end()) co_return std::nullopt;
      co_return it->second;
    };
    auto discoverFor = [&](const std::set<std::pair<std::string, uint64_t>>& scanOwners) {
      std::vector<AlarmLocator> found;
      discoverLostOwnerLocators(locStore,
          [&](const std::string& n, uint64_t e) { return scanOwners.contains({n, e}); },
          [&](AlarmLocator loc) { found.push_back(loc); }).wait(wait);
      return found;
    };

    hintStore.setLatest(SHARD_A, 5);
    hintStore.markOpenInBucket(SHARD_A, 5);
    termOwners[{SHARD_A.namespaceId, SHARD_A.number, 5}] = TermOwner{"node-a", 1};

    FakeAlarmSource owner5;
    owner5.shard = SHARD_A;
    owner5.ownedTerm = t5;
    const AlarmLocator loc5{"node-a", 1, SHARD_A, 5, p5};
    const AlarmLocator loc6{"node-b", 2, SHARD_A, 6, p6};
    const AlarmLocator loc7{"node-c", 3, SHARD_A, 7, p7};
    const AlarmLocator locHigher{"node-9", 9, SHARD_A, 9, p9};
    const AlarmLocator locOtherShard{"node-8", 8, SHARD_B, 4, pOther};

    // Term 5 publishes its locator; first alarm is confirmed on partners BEFORE any hint exists!
    KJ_REQUIRE(publishLocator(locStore, hintStore, owner5, loc5, readTermOwner).wait(wait));
    KJ_REQUIRE(hintStore.hintsFor(SHARD_A, OBJ_1).empty());
    locStore.createLocator(locHigher).wait(wait);
    locStore.createLocator(locOtherShard).wait(wait);

    // Owner 5 stops before any hint -> discovery STILL finds loc5!
    {
      const auto found = discoverFor({{"node-a", 1}});
      KJ_REQUIRE(found.size() == 1 && found[0] == loc5);
    }

    // Successor B acquires term 6 (NOT open yet, NO loc6 yet).
    hintStore.setLatest(SHARD_A, 6);
    termOwners[{SHARD_A.namespaceId, SHARD_A.number, 6}] = TermOwner{"node-b", 2};
    FakeAlarmSource owner6;
    owner6.shard = SHARD_A;
    owner6.ownedTerm = t6;

    // Item 19: B tries to publish a term-6 locator bearing A's (node-a, 1) OR B's wrong epoch (node-b, 1):
    // publishLocator MUST return false without creating any locator!
    const AlarmLocator spoofedAForTerm6{"node-a", 1, SHARD_A, 6, std::string(32, 'a')};
    const AlarmLocator wrongEpochBForTerm6{"node-b", 1, SHARD_A, 6, std::string(32, 'b')};
    KJ_REQUIRE(!publishLocator(locStore, hintStore, owner6, spoofedAForTerm6, readTermOwner).wait(wait));
    KJ_REQUIRE(!publishLocator(locStore, hintStore, owner6, wrongEpochBForTerm6, readTermOwner).wait(wait));
    KJ_REQUIRE(!locStore.objects.contains(key(spoofedAForTerm6)));
    KJ_REQUIRE(!locStore.objects.contains(key(wrongEpochBForTerm6)));

    // Authentic B publishes and confirms loc6 BEFORE OPEN.
    KJ_REQUIRE(publishLocator(locStore, hintStore, owner6, loc6, readTermOwner).wait(wait));

    // Term 6 writes pre-OPEN markDue hint, then opens term 6.
    markDue(hintStore, SHARD_A, t6, {Database{Object{NS_A, OBJ_1}, 0}}, SHARD_COUNT,
        alwaysValidLease(), 4).wait(wait);
    hintStore.markOpenInBucket(SHARD_A, 6);

    // Hold old delete of loc5 across term 7 publication and OPEN!
    locStore.holdRemoves = true;
    auto retireP = locStore.removeLocator(loc5);
    KJ_REQUIRE(!retireP.poll(wait));
    KJ_REQUIRE(locStore.heldRemoves.size() == 1);

    // B fails while A stays live -> discovery (skipping live A, scanning failed B) FINDS loc6!
    {
      const auto found = discoverFor({{"node-b", 2}});
      KJ_REQUIRE(found.size() == 1 && found[0] == loc6);
    }

    hintStore.setLatest(SHARD_A, 7);
    termOwners[{SHARD_A.namespaceId, SHARD_A.number, 7}] = TermOwner{"node-c", 3};
    FakeAlarmSource owner7;
    owner7.shard = SHARD_A;
    owner7.ownedTerm = t7;
    owner7.nowUnixMs = 1000;
    owner7.dbs[OBJ_1] = AuthoritativeDb::synced(1, 1000, true, true);
    KJ_REQUIRE(publishLocator(locStore, hintStore, owner7, loc7, readTermOwner).wait(wait));
    hintStore.markOpenInBucket(SHARD_A, 7);

    // Release term 6's delayed delete of loc5 across term 7 -> touches ONLY loc5!
    locStore.holdRemoves = false;
    locStore.releaseAllHeldRemoves();
    retireP.wait(wait);
    KJ_REQUIRE(!locStore.objects.contains(key(loc5)));
    KJ_REQUIRE(locStore.objects.contains(key(loc6)));
    KJ_REQUIRE(locStore.objects.contains(key(loc7)));
    KJ_REQUIRE(locStore.objects.contains(key(locHigher)));
    KJ_REQUIRE(locStore.objects.contains(key(locOtherShard)));

    wakeDue(hintStore, owner7, SHARD_A, t7, 1000, SHARD_COUNT).wait(wait);
    KJ_REQUIRE(owner7.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(owner7.dbs[OBJ_1].actualFiredAtUnixMs == 1000);
  }

  // 3. Item 6: Isolate per-owner epoch listing errors AND candidate callback errors!
  //    Put live tenant A's owner (`a-live-node`) BEFORE lost tenant B's owner (`b-dead-node`)
  //    on the SAME root page; lose A's epoch-list reply on every retry -> discovery MUST still
  //    reach B on the same root page and deliver B's locator to takeover, then throw A's error!
  {
    FakeLocatorStore locStore;
    locStore.pageSize = 10;  // Both a-live-node/ and b-dead-node/ appear on the SAME root page!
    const std::string p1(32, '1'), p2(32, '2'), p3(32, '3');

    const AlarmLocator tenantALive{"a-live-node", 1, SHARD_A, 5, p1};
    const AlarmLocator tenantBLost1{"b-dead-node", 2, SHARD_B, 7, p2};
    const AlarmLocator tenantBLost2{"b-dead-node", 2, SHARD_B, 8, p3};

    locStore.createLocator(tenantALive).wait(wait);
    locStore.createLocator(tenantBLost1).wait(wait);
    locStore.createLocator(tenantBLost2).wait(wait);

    // Fail live owner a-live-node's epoch listing on EVERY attempt!
    locStore.failOnPrefixAndToken.insert({alarmWakePrefix("a-live-node"), ""});

    std::vector<AlarmLocator> delivered;
    bool tenantBReachedTakeover = false;
    KJ_REQUIRE(throwsStorageFailure([&] {
      discoverLostOwnerLocators(locStore,
          [](const std::string& node, uint64_t epoch) {
            return node == "b-dead-node" && epoch == 2;
          },
          [&](AlarmLocator loc) {
            delivered.push_back(loc);
            if (loc == tenantBLost1) tenantBReachedTakeover = true;
          }).wait(wait);
    }), "saved storage failure from a-live-node epoch listing must be propagated at end");
    KJ_REQUIRE(tenantBReachedTakeover,
        "failing epoch listing for live owner A must NOT block discovery of lost owner B on same root page");
    KJ_REQUIRE(delivered.size() == 2 && delivered[0] == tenantBLost1 && delivered[1] == tenantBLost2);

    // Also isolate failing scheduleTakeover for tenantBLost1 -> tenantBLost2 STILL runs!
    locStore.failOnPrefixAndToken.clear();
    std::vector<AlarmLocator> afterCandidateErr;
    KJ_REQUIRE(throwsStorageFailure([&] {
      discoverLostOwnerLocators(locStore,
          [](const std::string& node, uint64_t epoch) { return node == "b-dead-node" && epoch == 2; },
          [&](AlarmLocator loc) {
            afterCandidateErr.push_back(loc);
            if (loc == tenantBLost1) failStorage("injected candidate failure");
          }).wait(wait);
    }));
    KJ_REQUIRE(afterCandidateErr.size() == 2 && afterCandidateErr[1] == tenantBLost2,
        "failure in one candidate must not block subsequent candidates");

    // Item 6 exact independent-takeover scheduling scenario:
    // Lost tenant A's takeover waits indefinitely for a missing partner (§6.3);
    // discovery MUST schedule tenant A independently and immediately reach and
    // complete lost tenant B's takeover while tenant A is STILL blocked!
    {
      struct TakeoverErrHandler final: kj::TaskSet::ErrorHandler {
        void taskFailed(kj::Exception&& e) override { kj::throwFatalException(kj::mv(e)); }
      };
      FakeLocatorStore blockedLocStore;
      blockedLocStore.pageSize = 10;
      const AlarmLocator lostTenantA{"dead-owner", 1, SHARD_A, 5, p1};
      const AlarmLocator lostTenantB{"dead-owner", 1, SHARD_B, 7, p2};
      blockedLocStore.createLocator(lostTenantA).wait(wait);
      blockedLocStore.createLocator(lostTenantB).wait(wait);

      TakeoverErrHandler errHandler;
      kj::TaskSet takeovers(errHandler);
      auto missingPartnerA = kj::newPromiseAndFulfiller<void>();
      auto tenantBDone = kj::newPromiseAndFulfiller<void>();
      auto tenantADone = kj::newPromiseAndFulfiller<void>();
      bool tenantAStarted = false, tenantACompleted = false;
      bool tenantBStarted = false, tenantBCompleted = false;

      auto runTakeoverA = [](kj::Promise<void> partnerGate,
          kj::Own<kj::PromiseFulfiller<void>> doneFulfiller,
          bool& started, bool& completed) -> kj::Promise<void> {
        started = true;
        co_await kj::mv(partnerGate);  // Blocked waiting on missing partner (§6.3)!
        completed = true;
        doneFulfiller->fulfill();
      };
      auto runTakeoverB = [](kj::Own<kj::PromiseFulfiller<void>> doneFulfiller,
          bool& started, bool& completed) -> kj::Promise<void> {
        started = true;
        co_await kj::evalLater([] {});  // All partners answer immediately!
        completed = true;
        doneFulfiller->fulfill();
      };

      discoverLostOwnerLocators(blockedLocStore,
          [](const std::string& node, uint64_t epoch) { return node == "dead-owner" && epoch == 1; },
          [&](AlarmLocator loc) {
            if (loc == lostTenantA) {
              takeovers.add(runTakeoverA(kj::mv(missingPartnerA.promise),
                  kj::mv(tenantADone.fulfiller), tenantAStarted, tenantACompleted));
            } else if (loc == lostTenantB) {
              takeovers.add(runTakeoverB(kj::mv(tenantBDone.fulfiller),
                  tenantBStarted, tenantBCompleted));
            }
          }).wait(wait);

      // Discovery finished WITHOUT awaiting tenant A's blocked takeover!
      // Now tenant B's takeover runs to completion while tenant A is STILL blocked!
      tenantBDone.promise.wait(wait);
      KJ_REQUIRE(tenantAStarted && !tenantACompleted,
          "tenant A takeover must still be waiting on its missing partner");
      KJ_REQUIRE(tenantBStarted && tenantBCompleted,
          "tenant B takeover must complete independently while tenant A waits");

      // Once tenant A's missing partner answers, tenant A completes cleanly too!
      missingPartnerA.fulfiller->fulfill();
      tenantADone.promise.wait(wait);
      KJ_REQUIRE(tenantACompleted);
    }
  }

  // 4. Incremental locator delivery + skipping live owners + failing later page + released owner.
  {
    FakeLocatorStore locStore;
    locStore.pageSize = 1;
    const std::string p1(32, '1'), p2(32, '2'), p3(32, '3'), p4(32, '4');

    const AlarmLocator tenantALost1{"dead-node-a", 1, SHARD_A, 5, p1};
    const AlarmLocator tenantALost2{"dead-node-a", 1, SHARD_A, 6, p2};
    const AlarmLocator tenantBLive1{"live-node-b", 2, SHARD_B, 7, p3};
    const AlarmLocator releasedOwner{"released-node-c", 3, SHARD_A, 10, p4};

    locStore.createLocator(tenantALost1).wait(wait);
    locStore.createLocator(tenantALost2).wait(wait);
    locStore.createLocator(tenantBLive1).wait(wait);
    locStore.createLocator(releasedOwner).wait(wait);

    const std::string liveEpochPrefix = alarmWakePrefix("live-node-b") + "0000000002/";
    locStore.failOnPrefixAndToken.insert({liveEpochPrefix, ""});

    std::vector<AlarmLocator> delivered;
    discoverLostOwnerLocators(locStore,
        [](const std::string& node, uint64_t epoch) {
          return (node == "dead-node-a" && epoch == 1) || (node == "released-node-c" && epoch == 3);
        },
        [&](AlarmLocator loc) {
          delivered.push_back(loc);
        }).wait(wait);

    KJ_REQUIRE(delivered.size() == 3);
    KJ_REQUIRE(delivered[0] == tenantALost1);
    KJ_REQUIRE(delivered[1] == tenantALost2);
    KJ_REQUIRE(delivered[2] == releasedOwner);

    const std::string deadEpochPrefix = alarmWakePrefix("dead-node-a") + "0000000001/";
    locStore.failOnPrefixAndToken.insert({deadEpochPrefix, "1"});

    std::vector<AlarmLocator> incrementalDelivered;
    bool tenantAReachedTakeover = false;
    KJ_REQUIRE(throwsStorageFailure([&] {
      discoverLostOwnerLocators(locStore,
          [](const std::string& node, uint64_t epoch) { return node == "dead-node-a" && epoch == 1; },
          [&](AlarmLocator loc) {
            incrementalDelivered.push_back(loc);
            if (loc == tenantALost1) tenantAReachedTakeover = true;
          }).wait(wait);
    }));
    KJ_REQUIRE(tenantAReachedTakeover);
    KJ_REQUIRE(incrementalDelivered.size() == 1 && incrementalDelivered[0] == tenantALost1);
  }
}

// Raw loopback HTTP/1.1 TCP server for testing BOTH real makeHintStore(ObjectStore&, ...)
// (using ObjectStore::createOnce from #581) AND real makeLocatorStore(ObjectStore&, ...)
// over genuine sockets:
// - Closes TCP connections with ZERO reply bytes on `dropReplyOnceKey` (producing a real
//   DISCONNECTED transport error with status == 0 rather than kj::HttpServer's HTTP 500!).
// - Enforces List + Write only (HTTP 403 on GET/HEAD) under `alarm-wake/`.
// - Supports empty page 1 + NextContinuationToken -> page 2 exact-key listings (Item 18).
// - Supports A->B->A cycling epoch listings with a higher epoch on page 3 (Item 12).
class RawLoopbackS3Server final: private kj::TaskSet::ErrorHandler {
public:
  std::map<std::string, std::string> objects;
  bool bucketMissing = false;
  bool bareNamespace404 = false;
  bool denyReadsUnderAlarmWake = true;
  uint64_t deniedReadCalls = 0;
  uint64_t totalRequests = 0;
  uint64_t putCalls = 0;
  uint64_t headCalls = 0;
  uint64_t listCalls = 0;
  std::function<bool(const std::string&)> rejectList;
  unsigned listFailureStatus = 400;
  std::function<std::string(size_t)> nextListToken;
  uint64_t deleteCalls = 0;
  size_t pageSize = 2;

  std::optional<std::string> return409OnceKey;
  std::optional<std::string> return403OnceKey;
  std::optional<std::string> failPutWith503OnceKey;
  std::optional<std::string> dropReplyOnceKey;
  bool persistOnFailedPut = false;
  std::optional<std::string> injectEmptyFirstPageForPrefix;
  uint64_t injectLatestCycleLength = 0;
  uint64_t latestCycleCalls = 0;
  std::function<void(const std::string&)> onBeforePut;
  std::function<void(const std::string&)> onBeforeHead;
  std::function<void(const std::string&)> onBeforeGet;

  RawLoopbackS3Server(kj::Own<kj::ConnectionReceiver> listener)
      : listener(kj::mv(listener)), tasks(*this) {
    tasks.add(acceptLoop());
  }

  uint16_t port() { return listener->getPort(); }

private:
  void taskFailed(kj::Exception&&) override {}

  kj::Promise<void> acceptLoop() {
    while (true) {
      auto conn = co_await listener->accept();
      tasks.add(handleConnection(kj::mv(conn)));
    }
  }

  static std::string decodeUrl(const std::string& raw) {
    std::string out;
    for (size_t i = 0; i < raw.size(); ++i) {
      if (raw[i] == '%' && i + 2 < raw.size()) {
        out.push_back(static_cast<char>(std::stoul(raw.substr(i + 1, 2), nullptr, 16)));
        i += 2;
      } else {
        out.push_back(raw[i]);
      }
    }
    return out;
  }

  static std::string queryParam(const std::string& query, const std::string& name) {
    size_t pos = 0;
    const std::string needle = name + "=";
    while (pos < query.size()) {
      const auto amp = query.find('&', pos);
      const auto part = query.substr(pos, amp == std::string::npos ? std::string::npos : amp - pos);
      if (part.starts_with(needle)) return decodeUrl(part.substr(needle.size()));
      if (amp == std::string::npos) break;
      pos = amp + 1;
    }
    return {};
  }

  static kj::Promise<void> writeRaw(kj::AsyncIoStream& stream, std::string response) {
    auto owned = kj::heapString(response.data(), response.size());
    auto bytes = owned.asBytes();
    co_await stream.write(bytes);
  }

  kj::Promise<void> sendHttp(kj::AsyncIoStream& stream, uint status, const char* reason,
      const std::string& body, bool headMethod = false) {
    std::string resp = "HTTP/1.1 " + std::to_string(status) + " " + reason + "\r\n"
        "Date: Sun, 13 Dec 2026 12:00:00 GMT\r\n"
        "Content-Length: " + std::to_string(body.size()) + "\r\n"
        "Connection: close\r\n\r\n";
    if (!headMethod && !body.empty()) resp += body;
    co_await writeRaw(stream, std::move(resp));
  }

  kj::Promise<void> handleConnection(kj::Own<kj::AsyncIoStream> stream) {
    std::string buf;
    char chunk[4096];
    size_t headerEnd = std::string::npos;
    while (headerEnd == std::string::npos) {
      const size_t n = co_await stream->tryRead(chunk, 1, sizeof(chunk));
      if (n == 0) co_return;
      buf.append(chunk, n);
      headerEnd = buf.find("\r\n\r\n");
    }

    const std::string headerBlock = buf.substr(0, headerEnd);
    std::string body = buf.substr(headerEnd + 4);

    // Parse request line.
    const auto firstLineEnd = headerBlock.find("\r\n");
    const std::string reqLine = headerBlock.substr(0, firstLineEnd);
    const auto sp1 = reqLine.find(' ');
    const auto sp2 = reqLine.find(' ', sp1 == std::string::npos ? 0 : sp1 + 1);
    if (sp1 == std::string::npos || sp2 == std::string::npos) co_return;
    const std::string method = reqLine.substr(0, sp1);
    const std::string target = reqLine.substr(sp1 + 1, sp2 - sp1 - 1);
    ++totalRequests;

    // Parse Content-Length and If-None-Match headers.
    size_t contentLength = 0;
    bool ifNoneMatchStar = false;
    size_t pos = firstLineEnd == std::string::npos ? headerBlock.size() : firstLineEnd + 2;
    while (pos < headerBlock.size()) {
      const auto next = headerBlock.find("\r\n", pos);
      const auto line = headerBlock.substr(pos, next == std::string::npos ? std::string::npos : next - pos);
      const auto colon = line.find(':');
      if (colon != std::string::npos) {
        std::string hname = line.substr(0, colon);
        std::transform(hname.begin(), hname.end(), hname.begin(),
            [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        std::string hval = line.substr(colon + 1);
        while (!hval.empty() && (hval.front() == ' ' || hval.front() == '\t')) hval.erase(hval.begin());
        if (hname == "content-length") contentLength = std::stoull(hval);
        if (hname == "if-none-match" && hval == "*") ifNoneMatchStar = true;
      }
      if (next == std::string::npos) break;
      pos = next + 2;
    }

    while (body.size() < contentLength) {
      const size_t need = std::min(sizeof(chunk), contentLength - body.size());
      const size_t n = co_await stream->tryRead(chunk, 1, need);
      if (n == 0) co_return;
      body.append(chunk, n);
    }
    body.resize(contentLength);

    const auto qpos = target.find('?');
    const std::string path = target.substr(0, qpos);
    const std::string query = qpos == std::string::npos ? std::string{} : target.substr(qpos + 1);
    const std::string bucketPrefix = "/coworkerd/";
    const std::string objKey = path.starts_with(bucketPrefix)
        ? decodeUrl(path.substr(bucketPrefix.size()))
        : std::string{};

    if (bucketMissing) {
      co_await sendHttp(*stream, 404, "Not Found", "<Error><Code>NoSuchBucket</Code></Error>",
          method == "HEAD");
      co_return;
    }

    // ListObjectsV2 (GET /coworkerd?list-type=2... or /coworkerd/?list-type=2...)
    if (method == "GET" && (path == "/coworkerd" || path == "/coworkerd/") &&
        queryParam(query, "list-type") == "2") {
      ++listCalls;
      const auto prefix = queryParam(query, "prefix");
      // The node can read a namespace mark, but cannot list namespaces.
      if (prefix.starts_with("namespaces/")) {
        co_await sendHttp(*stream, 403, "Forbidden", "<Error><Code>AccessDenied</Code></Error>");
        co_return;
      }
      const auto delimiter = queryParam(query, "delimiter");
      const auto startAfter = queryParam(query, "start-after");
      const auto token = queryParam(query, "continuation-token");
      if (rejectList && rejectList(token)) {
        if (listFailureStatus == 0) co_return;  // Lost before headers.
        if (listFailureStatus == 200) {
          constexpr char partial[] = "HTTP/1.1 200 OK\r\nContent-Length: 200\r\nConnection: close\r\n\r\n<";
          co_await stream->write(kj::arrayPtr(partial, sizeof(partial) - 1).asBytes());
        } else {
          co_await sendHttp(*stream, listFailureStatus, "Rejected", "");
        }
        co_return;
      }
      const auto maxKeysStr = queryParam(query, "max-keys");
      const uint32_t maxKeys = maxKeysStr.empty() ? 1000 : static_cast<uint32_t>(std::stoul(maxKeysStr));

      // Item 12: Configurable cycle length (including 2 for A->B->A AND 1200 for
      // first repeat after 1,200 distinct tokens!) returning token 1 alongside a higher epoch!
      if (injectLatestCycleLength > 0 && prefix == termsPrefix(SHARD_A)) {
        ++latestCycleCalls;
        std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>"
            "<Name>coworkerd</Name><Prefix>" + prefix + "</Prefix>"
            "<MaxKeys>" + std::to_string(maxKeys) + "</MaxKeys>";
        if (!token.empty()) xml += "<ContinuationToken>" + token + "</ContinuationToken>";
        if (!startAfter.empty()) xml += "<StartAfter>" + startAfter + "</StartAfter>";
        uint64_t step = 0;
        if (!token.empty() && token.starts_with("tok-")) {
          step = std::stoull(token.substr(4));
        }
        if (step < injectLatestCycleLength) {
          xml += "<KeyCount>0</KeyCount><IsTruncated>true</IsTruncated>"
                 "<NextContinuationToken>tok-" + std::to_string(step + 1) + "</NextContinuationToken>";
        } else {
          const auto higher = key(TermKey{SHARD_A, 99, TermKey::TERM});
          xml += "<KeyCount>1</KeyCount><IsTruncated>true</IsTruncated>"
                 "<NextContinuationToken>tok-1</NextContinuationToken>"
                 "<Contents><Key>" + higher + "</Key>"
                 "<LastModified>2026-12-13T11:59:00.000Z</LastModified>"
                 "<ETag>\"e\"</ETag><Size>10</Size></Contents>";
        }
        xml += "</ListBucketResult>";
        co_await sendHttp(*stream, 200, "OK", xml);
        co_return;
      }

      // Item 18: Empty page 1 with NextContinuationToken followed by exact key on page 2!
      if (injectEmptyFirstPageForPrefix && *injectEmptyFirstPageForPrefix == prefix && token.empty()) {
        std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>"
            "<Name>coworkerd</Name><Prefix>" + prefix + "</Prefix>"
            "<MaxKeys>" + std::to_string(maxKeys) + "</MaxKeys>"
            "<KeyCount>0</KeyCount><IsTruncated>true</IsTruncated>"
            "<NextContinuationToken>after-empty</NextContinuationToken>"
            "</ListBucketResult>";
        co_await sendHttp(*stream, 200, "OK", xml);
        co_return;
      }

      std::vector<std::string> matchedObjs;
      std::set<std::string> commonPrefixes;
      for (const auto& [k, _] : objects) {
        if (!k.starts_with(prefix)) continue;
        if (!startAfter.empty() && !(k > startAfter)) continue;
        if (!delimiter.empty()) {
          const auto dpos = k.find(delimiter, prefix.size());
          if (dpos != std::string::npos) {
            commonPrefixes.insert(k.substr(0, dpos + delimiter.size()));
            continue;
          }
        }
        matchedObjs.push_back(k);
      }

      std::vector<std::pair<bool, std::string>> entries;
      for (const auto& cp : commonPrefixes) entries.emplace_back(true, cp);
      for (const auto& k : matchedObjs) entries.emplace_back(false, k);

      const size_t start = (token.empty() || token == "after-empty") ? 0 : std::stoull(token);
      const size_t effMax = std::min<size_t>(std::max<size_t>(1, pageSize), std::max<uint32_t>(1, maxKeys));
      const size_t end = std::min(entries.size(), start + effMax);

      std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>"
          "<Name>coworkerd</Name><Prefix>" + prefix + "</Prefix>"
          "<MaxKeys>" + std::to_string(maxKeys) + "</MaxKeys>"
          "<KeyCount>" + std::to_string(end - start) + "</KeyCount>"
          "<IsTruncated>" + std::string(end < entries.size() ? "true" : "false") + "</IsTruncated>";
      if (!delimiter.empty()) xml += "<Delimiter>" + delimiter + "</Delimiter>";
      if (!token.empty()) xml += "<ContinuationToken>" + token + "</ContinuationToken>";
      if (!startAfter.empty()) xml += "<StartAfter>" + startAfter + "</StartAfter>";
      if (end < entries.size()) {
        const auto next = nextListToken ? nextListToken(end) : std::to_string(end);
        xml += "<NextContinuationToken>" + next + "</NextContinuationToken>";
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
      co_await sendHttp(*stream, 200, "OK", xml);
      co_return;
    }

    // Deny ALL GET/HEAD under alarm-wake/ (List + Write only!).
    if ((method == "GET" || method == "HEAD") &&
        denyReadsUnderAlarmWake && objKey.starts_with(alarmWakePrefix())) {
      ++deniedReadCalls;
      co_await sendHttp(*stream, 403, "Forbidden", "<Error><Code>AccessDenied</Code></Error>",
          method == "HEAD");
      co_return;
    }

    if (method == "HEAD") {
      ++headCalls;
      if (onBeforeHead) onBeforeHead(objKey);
      const auto it = objects.find(objKey);
      if (it == objects.end()) co_await sendHttp(*stream, 404, "Not Found", "", true);
      else co_await sendHttp(*stream, 200, "OK", it->second, true);
      co_return;
    }

    if (method == "GET") {
      if (onBeforeGet) onBeforeGet(objKey);
      const auto it = objects.find(objKey);
      if (it != objects.end()) {
        co_await sendHttp(*stream, 200, "OK", it->second);
      } else if (objKey.starts_with("namespaces/") && !bareNamespace404) {
        co_await sendHttp(*stream, 404, "Not Found", "<Error><Code>NoSuchKey</Code></Error>");
      } else {
        co_await sendHttp(*stream, 404, "Not Found", "");
      }
      co_return;
    }

    if (method == "PUT") {
      ++putCalls;
      if (onBeforePut) onBeforePut(objKey);
      if (dropReplyOnceKey && *dropReplyOnceKey == objKey) {
        dropReplyOnceKey.reset();
        if (persistOnFailedPut) {
          if (!ifNoneMatchStar || !objects.contains(objKey)) objects[objKey] = body;
        }
        // Item 14: Drop the TCP connection immediately with ZERO HTTP reply bytes!
        co_return;
      }
      if (return403OnceKey && *return403OnceKey == objKey) {
        return403OnceKey.reset();
        co_await sendHttp(*stream, 403, "Forbidden", "<Error><Code>AccessDenied</Code></Error>");
        co_return;
      }
      if (failPutWith503OnceKey && *failPutWith503OnceKey == objKey) {
        failPutWith503OnceKey.reset();
        if (persistOnFailedPut) {
          if (!ifNoneMatchStar || !objects.contains(objKey)) objects[objKey] = body;
        }
        co_await sendHttp(*stream, 503, "Service Unavailable", "<Error><Code>SlowDown</Code></Error>");
        co_return;
      }
      if (return409OnceKey && *return409OnceKey == objKey) {
        return409OnceKey.reset();
        co_await sendHttp(*stream, 409, "Conflict", "<Error><Code>ConditionalRequestConflict</Code></Error>");
        co_return;
      }
      if (ifNoneMatchStar && objects.contains(objKey)) {
        co_await sendHttp(*stream, 412, "Precondition Failed", "<Error><Code>PreconditionFailed</Code></Error>");
        co_return;
      }
      objects[objKey] = body;
      co_await sendHttp(*stream, 200, "OK", "");
      co_return;
    }

    if (method == "DELETE") {
      ++deleteCalls;
      objects.erase(objKey);
      co_await sendHttp(*stream, 204, "No Content", "");
      co_return;
    }

    co_await sendHttp(*stream, 405, "Method Not Allowed", "");
  }

  kj::Own<kj::ConnectionReceiver> listener;
  kj::TaskSet tasks;
};

ObjectStoreConfig alarmListConfig(uint16_t port) {
  ObjectStoreConfig cfg;
  cfg.backend = "s3";
  cfg.endpoint = "http://127.0.0.1:" + std::to_string(port);
  cfg.bucket = "coworkerd";
  cfg.accessKey = cfg.secretKey = "test-only";
  return cfg;
}

// One page per visit. Use the real LIST client so a failed HTTP reply
// is distinguishable from losing the connection without an answer.
void testRejectedContinuation(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& network = io.provider->getNetwork();
  RawLoopbackS3Server s3(network.parseAddress("127.0.0.1", 0).wait(wait)->listen());
  s3.pageSize = 1;
  ObjectStore objects(alarmListConfig(s3.port()), network, io.provider->getTimer());
  FakeAlarmSource source;
  source.revocations = std::make_shared<NamespaceRevocations>();
  auto hints = source.revocations->makeHintStore(objects, NS_A, FORMAT_BODY, alwaysValidLease(), SHARD_COUNT);
  auto name = [&](const std::string& id, uint64_t due) {
    return key(AlarmHint{SHARD_A, id, source.ownedTerm, 2, due});
  };
  s3.objects[name(OBJ_1, 5)] = FORMAT_BODY;
  s3.objects[name(OBJ_2, 10)] = FORMAT_BODY;
  s3.objects[name(OBJ_3, 0)] = FORMAT_BODY;
  s3.objects[name(OBJ_COLD, 90)] = FORMAT_BODY;
  WakeScanCursor cursor;
  std::vector<std::pair<std::string, uint64_t>> wakes;
  std::vector<std::string> requests;
  bool refuse = false;
  bool wantsOwnershipLoss = false;
  s3.rejectList = [&](const auto& token) {
    requests.push_back(token);
    if (wantsOwnershipLoss) source.owner = false;
    return std::exchange(refuse, false);
  };
  auto visit = [&](bool fail = false) {
    requests.clear();
    refuse = fail;
    auto error = scheduleHintPage(*hints, source, SHARD_A, source.ownedTerm, SHARD_COUNT,
        cursor, 1, [&](const Object& object, uint64_t due) { wakes.emplace_back(object.objectId, due); })
        .wait(wait);
    KJ_REQUIRE((error != kj::none) == fail, "lost LIST result");
    if (fail) {
      KJ_REQUIRE(!cursor.done && requests.size() == 1, "credited a rejected page");
    }
  };
  visit();
  visit(true);
  KJ_REQUIRE(requests.front() == "1" && wakes.empty(), "wrong rejected page");
  visit(true);
  KJ_REQUIRE(requests.front().empty(), "did not check first page");
  KJ_REQUIRE(cursor.pendingObjectId == OBJ_1 && cursor.pendingMinDueUnixMs == 5,
      "failed probe discarded pending minimum");
  visit();
  KJ_REQUIRE(requests.size() == 1 && requests.front() == "1" && wakes.size() == 1, "lost token after failed first page");

  // Neither failure may reset cycle detection or let an invalid page dispatch B.
  visit(true);
  visit(true);
  KJ_REQUIRE(cursor.pendingObjectId == OBJ_2 && cursor.pendingMinDueUnixMs == 10,
      "lost pending B after second rejection");
  s3.nextListToken = [](size_t) { return "1"; };
  bool cycle = false;
  try {
    visit();
  } catch (const kj::Exception& error) {
    cycle = std::string(error.getDescription().cStr()).find("repeated continuation") != std::string::npos;
  }
  KJ_REQUIRE(cycle && wakes.size() == 1, "processed a cycle after failed probe");
  s3.nextListToken = {};

  // Each restart must pass the previous name, even with a one-page
  // budget. A changed first page must replace the old split object.
  cursor = {};
  wakes.clear();
  const auto initialLists = s3.listCalls;
  visit();
  for (size_t pass = 1; pass <= 3; ++pass) {
    visit(true);
    KJ_REQUIRE(requests.front() == std::to_string(pass), "wrong continuation");
    if (pass == 1) {
      s3.objects.erase(name(OBJ_1, 5));
      s3.objects[key(AlarmHint{SHARD_A, OBJ_1, source.ownedTerm, 1, 6})] = FORMAT_BODY;
    }
    wakes.clear();
    visit();
    KJ_REQUIRE(requests.size() == pass + 1 && requests.front().empty(), "restart made no progress");
    KJ_REQUIRE(!wakes.empty() && wakes.front().first == OBJ_1 && wakes.front().second == 6,
        "used discarded split hint");
  }
  // Four successful visits, 1+2+3+4 LISTs, plus three rejected saved tokens.
  KJ_REQUIRE(s3.listCalls - initialLists == 13, "unexpected restart cost");
  KJ_REQUIRE(cursor.done && wakes.size() == 4 && wakes[2].first == OBJ_3 && wakes[2].second == 0,
      "starved due alarm");
  cursor = {};
  visit();
  visit(true);
  source.owner = false;
  visit();
  KJ_REQUIRE(cursor.done && requests.empty(), "probed after losing owner");
  source.owner = true;
  cursor = {};
  visit();
  visit(true);
  wantsOwnershipLoss = true;
  wakes.clear();
  visit();
  KJ_REQUIRE(cursor.done && requests.size() == 1 && wakes.empty(), "continued after probe lost ownership");
}

void testAlarmRestartProgress(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& network = io.provider->getNetwork();
  RawLoopbackS3Server s3(network.parseAddress("127.0.0.1", 0).wait(wait)->listen());
  s3.pageSize = 1;
  auto cfg = alarmListConfig(s3.port());
  cfg.max503Retries = 1;
  ObjectStore objects(cfg, network, io.provider->getTimer());
  FakeAlarmSource source;
  source.revocations = std::make_shared<NamespaceRevocations>();
  auto hints = source.revocations->makeHintStore(objects, NS_A, FORMAT_BODY, alwaysValidLease(), SHARD_COUNT);
  auto name = [&](const std::string& id, uint64_t due) {
    return key(AlarmHint{SHARD_A, id, source.ownedTerm, 2, due});
  };
  s3.objects[name(OBJ_1, 5)] = FORMAT_BODY;
  s3.objects[name(OBJ_2, 10)] = FORMAT_BODY;
  s3.objects[name(OBJ_3, 0)] = FORMAT_BODY;
  s3.objects[name(OBJ_COLD, 90)] = FORMAT_BODY;
  WakeScanCursor cursor;
  std::vector<std::pair<std::string, uint64_t>> wakes;
  std::vector<std::string> requests;
  auto schedule = [&](bool rejectA = false) {
    return scheduleHintPage(*hints, source, SHARD_A, source.ownedTerm, SHARD_COUNT,
        cursor, 1, [&](const Object& object, uint64_t due) {
      if (rejectA && object.objectId == OBJ_1) failStorage("scheduler rejected A");
      wakes.emplace_back(object.objectId, due);
    }).wait(wait);
  };
  std::string rejected;
  s3.rejectList = [&](const auto& token) {
    requests.push_back(token);
    return !token.empty() && token == rejected;
  };

  // A fails when B completes it. On a restart, stopping at B again would starve C.
  s3.objects.erase(name(OBJ_COLD, 90));
  KJ_REQUIRE(schedule(true) == kj::none);
  KJ_REQUIRE(schedule(true) != kj::none && cursor.continuation == "2");
  rejected = "2";
  KJ_REQUIRE(schedule(true) != kj::none && cursor.probeFirst);
  rejected.clear();
  auto error = schedule(true);
  KJ_REQUIRE(cursor.done && wakes.size() == 2 && wakes.back().first == OBJ_3 &&
      wakes.back().second == 0, "scheduler failure starved C");
  KJ_REQUIRE(KJ_ASSERT_NONNULL(error).getDescription().contains("scheduler rejected A"),
      "lost scheduling failure during catch-up");

  // A slow first page loses its continuation during catch-up. The next
  // probe is fast but, if it pauses at B, its saved token expires again.
  cursor = {};
  wakes.clear();
  KJ_REQUIRE(schedule() == kj::none);
  KJ_REQUIRE(schedule() == kj::none && cursor.continuation == "2");
  for (int round = 0; round < 2; ++round) {
    rejected = "2";
    KJ_REQUIRE(schedule() != kj::none && cursor.probeFirst);
    rejected = "1";
    KJ_REQUIRE(schedule() != kj::none && cursor.probeFirst);
    rejected.clear();
    requests.clear();
    KJ_REQUIRE(schedule() == kj::none);
    if (cursor.done) break;
    KJ_REQUIRE(cursor.continuation == "2", "unexpected stopping point on fast restart");
  }
  KJ_REQUIRE(cursor.done && requests.size() == 3 && !wakes.empty() && wakes.back().first == OBJ_3 &&
      wakes.back().second == 0, "alternating delays starved C");

  // A second rejection before reaching the previous pass's D must remember A alone.
  s3.objects[name(OBJ_FACET_ONLY, 20)] = FORMAT_BODY;
  s3.objects[name(OBJ_COLD, 90)] = FORMAT_BODY;
  cursor = {};
  for (int i = 0; i < 4; ++i) KJ_REQUIRE(schedule() == kj::none);
  rejected = "4";
  KJ_REQUIRE(schedule() != kj::none);
  rejected = "1";
  KJ_REQUIRE(schedule() != kj::none && cursor.continuation == "1");
  rejected.clear();
  requests.clear();
  KJ_REQUIRE(schedule() == kj::none && requests.size() == 2 && cursor.continuation == "2",
      "kept an older pass's high water mark");

  // Successful headers without a complete body are not a rejection. Also lose both
  // attempts before headers. In either case the successful probe already replaced T.
  unsigned generation = 0;
  s3.nextListToken = [&](size_t offset) {
    if (offset == 1) ++generation;
    return std::to_string(offset) + "-" + std::to_string(generation);
  };
  for (unsigned status: {0u, 200u}) {
    cursor = {};
    KJ_REQUIRE(schedule() == kj::none);
    rejected = cursor.continuation;
    KJ_REQUIRE(schedule() != kj::none && cursor.probeFirst);
    s3.objects.erase(name(OBJ_1, 5));
    s3.objects[name(OBJ_1, 4)] = FORMAT_BODY;
    rejected = "1-" + std::to_string(generation + 1);
    s3.listFailureStatus = status;
    requests.clear();
    auto lost = schedule();
    KJ_REQUIRE(describeObjectCreateFailure(KJ_ASSERT_NONNULL(lost)).status == status &&
        requests.size() == 3 && requests[0].empty() && requests[1] == rejected &&
        requests[2] == rejected, "missing transport attempts");
    KJ_REQUIRE(cursor.continuation == rejected && cursor.pendingObjectId == OBJ_1 &&
        cursor.pendingMinDueUnixMs == 4 && !cursor.probeFirst, "lost fresh continuation", status);
    const auto retry = std::exchange(rejected, {});
    wakes.clear();
    requests.clear();
    KJ_REQUIRE(schedule() == kj::none && requests.size() == 1 && requests.front() == retry &&
        wakes.size() == 1 && wakes.front().second == 4, "did not retry U");
    s3.listFailureStatus = 400;
    s3.objects.erase(name(OBJ_1, 4));
    s3.objects[name(OBJ_1, 5)] = FORMAT_BODY;
  }
  s3.nextListToken = {};

  for (unsigned status: {403u, 404u, 503u}) {
    cursor = {};
    KJ_REQUIRE(schedule() == kj::none);
    rejected = "1";
    s3.listFailureStatus = status;
    requests.clear();
    auto failure = schedule();
    KJ_REQUIRE(describeObjectCreateFailure(KJ_ASSERT_NONNULL(failure)).status == status &&
        requests.size() == (status == 503 ? 2 : 1) && cursor.probeFirst, "wrong LIST rejection", status);
    rejected.clear();
    s3.injectEmptyFirstPageForPrefix = alarmsPrefix(SHARD_A);
    s3.objects.erase(name(OBJ_1, 5));
    requests.clear();
    KJ_REQUIRE(schedule() == kj::none && requests.size() == 2 && requests.front().empty() &&
        requests.back() == "after-empty" && cursor.pendingObjectId == OBJ_2,
        "paused before passing a deleted name");
    s3.objects[name(OBJ_1, 5)] = FORMAT_BODY;
    s3.injectEmptyFirstPageForPrefix.reset();
  }

  s3.pageSize = 2;
  s3.listFailureStatus = 403;
  source.nowUnixMs = 50;
  // Each fired alarm leaves an unuploaded local commit. Its durable hint
  // remains in the listing until that commit is confirmed.
  source.dbs[OBJ_2] = AuthoritativeDb::synced(2, 10, true);
  source.dbs[OBJ_3] = AuthoritativeDb::synced(2, 0, true);
  source.dbs[OBJ_FACET_ONLY] = AuthoritativeDb::synced(2, 20, true);
  auto& db = source.dbs[OBJ_1];
  db = AuthoritativeDb::synced(2, 5, true);
  db.failOpen = true;
  cursor = {};
  auto wake = [&](size_t budget = 2) {
    return wakeDuePage(*hints, source, SHARD_A, source.ownedTerm, source.nowUnixMs, SHARD_COUNT,
        cursor, budget);
  };
  rejected = "2";
  requests.clear();
  auto failedRead = wake().wait(wait);
  KJ_REQUIRE(requests.size() == 1 && KJ_ASSERT_NONNULL(failedRead.firstError).getDescription()
      .contains("database open failure"), "read failure masked a later LIST");
  cursor = std::move(failedRead.cursor);
  auto denied = wake().wait(wait);
  KJ_REQUIRE(describeObjectCreateFailure(KJ_ASSERT_NONNULL(denied.firstError)).status == 403 &&
      denied.cursor.probeFirst, "missing denied LIST");
  cursor = std::move(denied.cursor);
  // While catching up both failures can occur in the same visit.
  auto both = wake().wait(wait);
  auto& listError = KJ_ASSERT_NONNULL(both.firstError);
  KJ_REQUIRE(describeObjectCreateFailure(listError).status == 403 &&
      KJ_ASSERT_NONNULL(listError.getContext()).description.contains("database open failure"),
      "lost one of two failures during catch-up");
  // Now start a clean pass. A fires once before the rejected continuation.
  db = AuthoritativeDb::synced(2, 5, true);
  cursor = {};
  auto fired = wake(1).wait(wait);
  KJ_REQUIRE(fired.firstError == kj::none && db.firedCount == 1);
  cursor = std::move(fired.cursor);
  auto retry = wake(1).wait(wait);
  KJ_REQUIRE(retry.firstError != kj::none && retry.cursor.probeFirst);
  cursor = std::move(retry.cursor);
  rejected.clear();
  source.holdReadAlarm = true;
  {
    auto started = kj::newPromiseAndFulfiller<void>();
    source.onReadAlarm = [&](const auto&) { started.fulfiller->fulfill(); };
    auto cancelled = wake().eagerlyEvaluate(nullptr);
    io.provider->getTimer().timeoutAfter(5 * kj::SECONDS, kj::mv(started.promise)).wait(wait);
    source.onReadAlarm = {};
  }
  source.holdReadAlarm = false;
  source.releaseAllReads();
  db.setLocally(99);
  requests.clear();
  auto resumed = wake().wait(wait);
  KJ_REQUIRE(resumed.firstError == kj::none && requests.size() == 2 && requests[0].empty() &&
      requests[1] == "2" && db.opens == 3 && db.firedCount == 1 && db.scheduledWakeUnixMs == 99,
      "did not recheck database zero after cancellation", requests.size(), db.opens, db.firedCount);
}

// Items 3, 4, 12, 14, 18, 20: Full real-HTTP coverage of BOTH makeHintStore(ObjectStore&, ...)
// (via ObjectStore::createOnce from #581) AND makeLocatorStore(ObjectStore&, ...) over
// RawLoopbackS3Server with genuine zero-byte dropped TCP replies and empty continuation pages.
void testRealObjectStoreHintAndLocatorAdapters(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();

  auto listener = network.parseAddress("127.0.0.1", 0).wait(wait)->listen();
  RawLoopbackS3Server s3(kj::mv(listener));

  ObjectStoreConfig cfg;
  cfg.backend = "s3";
  cfg.endpoint = "http://127.0.0.1:" + std::to_string(s3.port());
  cfg.bucket = "coworkerd";
  cfg.accessKey = "test-only";
  cfg.secretKey = "test-only";

  ObjectStore objectStore(cfg, network, timer);

  // Item 28 (can follow): compile-time proof that discoverLostOwnerLocators rejects
  // promise-returning callbacks whose promises would otherwise be silently discarded.
  {
    struct VoidScheduler { void operator()(AlarmLocator) const {} };
    struct PromiseScheduler { kj::Promise<void> operator()(AlarmLocator) const { co_return; } };
    auto canCall = []<typename Fn>() consteval -> bool {
      return requires(LocatorStore& ls,
          std::function<bool(const std::string&, uint64_t)> pred, Fn fn) {
        discoverLostOwnerLocators(ls, pred, std::move(fn));
      };
    };
    static_assert(canCall.template operator()<VoidScheduler>(),
        "void-returning synchronous takeover scheduler must be accepted");
    static_assert(!canCall.template operator()<PromiseScheduler>(),
        "promise-returning callback must be rejected at compile time");
  }

  // Items 3, 4 & 15: Empty leaseValid, empty formatBody, shardCount == 0, rejected!
  auto mainRevocations = std::make_shared<NamespaceRevocations>();
  auto second = mainRevocations->hold(SHARD_A, 2);
  auto third = mainRevocations->hold(SHARD_A, 3);
  auto fourth = mainRevocations->hold(SHARD_A, 4);
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)mainRevocations->makeHintStore(objectStore, NS_A, "", alwaysValidLease(), SHARD_COUNT);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)mainRevocations->makeHintStore(objectStore, NS_A, FORMAT_BODY, {}, SHARD_COUNT);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)mainRevocations->makeHintStore(objectStore, NS_A, FORMAT_BODY, alwaysValidLease(), 0);
  }));
  KJ_REQUIRE(throwsInvalidArgument([&] {
    (void)makeLocatorStore(objectStore, {});
  }));

  // 1. Real ObjectHintStore over ObjectStore::createOnce (#581, Items 3, 4, 12, 14, 15, 20, 23, 26, 27).
  {
    bool leaseAlive = true;
    auto hintStore = mainRevocations->makeHintStore(objectStore, NS_A, FORMAT_BODY, [&]() { return leaseAlive; },
        SHARD_COUNT);
    const Term t2{2};
    const AlarmHint h1{SHARD_A, OBJ_1, t2, 1, 1000};
    const AlarmHint h2{SHARD_A, OBJ_1, t2, 2, 2000};
    const AlarmHint h3{SHARD_A, OBJ_2, t2, 1, 3000};
    const AlarmHint hDropOk{SHARD_A, OBJ_1, t2, 3, 4000};
    const AlarmHint hDropMiss{SHARD_A, OBJ_1, t2, 4, 5000};

    // A missing bucket proves neither cleanup nor loss of this term.
    s3.bucketMissing = true;
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->remove(h1).wait(wait); }));
    KJ_REQUIRE(throwsStorageFailure([&] { (void)hintStore->latest(SHARD_A, t2).wait(wait); }));
    KJ_REQUIRE(!mainRevocations->isRevoked(SHARD_A, t2));
    s3.bucketMissing = false;
    s3.bareNamespace404 = true;
    KJ_REQUIRE(throwsStorageFailure([&] { (void)hintStore->latest(SHARD_A, t2).wait(wait); }));
    KJ_REQUIRE(!mainRevocations->isRevoked(SHARD_A, t2));
    s3.bareNamespace404 = false;

    // Items 15 & 27: Direct createOnce(), remove(), and listObject() on real ObjectHintStore
    // MUST reject a shard-0 object placed under shard 1 BEFORE issuing ANY HTTP request
    // (including HEAD, GET, PUT, DELETE, LIST)!
    {
      const uint64_t reqsBefore = s3.totalRequests;
      KJ_REQUIRE(throwsInvalidArgument([&] {
        hintStore->createOnce(AlarmHint{SHARD_A, OBJ_WRONG_SHARD, t2, 1, 1000}).wait(wait);
      }), "real ObjectHintStore::createOnce must reject wrong-shard object placement");
      KJ_REQUIRE(throwsInvalidArgument([&] {
        hintStore->remove(AlarmHint{SHARD_A, OBJ_WRONG_SHARD, t2, 1, 1000}).wait(wait);
      }), "real ObjectHintStore::remove must reject wrong-shard object placement");
      KJ_REQUIRE(throwsInvalidArgument([&] {
        (void)hintStore->listObject(SHARD_A, OBJ_WRONG_SHARD, "").wait(wait);
      }), "real ObjectHintStore::listObject must reject wrong-shard object placement");
      KJ_REQUIRE(s3.totalRequests == reqsBefore,
          "wrong-shard placement must fail before ANY HTTP request (including HEAD/GET)",
          s3.totalRequests, reqsBefore);
    }

    // 200 -> OK; 412 -> OK; 409 + exists -> OK; 409 + absent -> storage failure without replay.
    hintStore->createOnce(h1).wait(wait);
    hintStore->createOnce(h1).wait(wait);
    KJ_REQUIRE(s3.objects.at(key(h1)) == FORMAT_BODY);

    s3.return409OnceKey = key(h1);
    hintStore->createOnce(h1).wait(wait);

    s3.return409OnceKey = key(h2);
    const uint64_t putsBefore409 = s3.putCalls;
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->createOnce(h2).wait(wait); }));
    KJ_REQUIRE(s3.putCalls == putsBefore409 + 1, "409 + absent must not replay PUT");

    // 403 Forbidden on already-existing key MUST NOT be masked as success!
    s3.return403OnceKey = key(h1);
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->createOnce(h1).wait(wait); }));

    // 503 + absent + lease expiry during read-back -> ZERO internal replay PUT!
    s3.failPutWith503OnceKey = key(h2);
    s3.persistOnFailedPut = false;
    s3.onBeforeHead = [&](const std::string&) { leaseAlive = false; };
    const uint64_t putsBefore503 = s3.putCalls;
    bool caught503 = false;
    try {
      hintStore->createOnce(h2).wait(wait);
    } catch (const kj::Exception& e) {
      caught503 = true;
      KJ_REQUIRE(isStorageFailure(e) && isWriteOutcomeUnknown(e));
      KJ_REQUIRE(describeObjectCreateFailure(e).status == 503);
    }
    KJ_REQUIRE(caught503);
    KJ_REQUIRE(s3.putCalls == putsBefore503 + 1, "ObjectStore::createOnce must never replay PUT on 503");
    // Caller retry with expired lease is rejected before any HTTP PUT!
    KJ_REQUIRE(throwsStorageFailure([&] { hintStore->createOnce(h2).wait(wait); }));
    KJ_REQUIRE(s3.putCalls == putsBefore503 + 1);

    // 503 where key DID land -> HEAD confirms without second PUT!
    leaseAlive = true;
    s3.onBeforeHead = nullptr;
    s3.failPutWith503OnceKey = key(h2);
    s3.persistOnFailedPut = true;
    hintStore->createOnce(h2).wait(wait);
    KJ_REQUIRE(s3.putCalls == putsBefore503 + 2);
    KJ_REQUIRE(s3.objects.contains(key(h2)));

    // Item 14: TRUE dropped TCP reply (0 HTTP response bytes) + persisted -> HEAD confirms!
    s3.dropReplyOnceKey = key(hDropOk);
    s3.persistOnFailedPut = true;
    const uint64_t putsBeforeDropOk = s3.putCalls;
    hintStore->createOnce(hDropOk).wait(wait);
    KJ_REQUIRE(s3.putCalls == putsBeforeDropOk + 1);
    KJ_REQUIRE(s3.objects.contains(key(hDropOk)));

    // Item 14: TRUE dropped TCP reply (0 HTTP response bytes) + absent ->
    // MUST throw genuine transport disconnect with status == 0 (NOT HTTP 500!), single PUT!
    s3.dropReplyOnceKey = key(hDropMiss);
    s3.persistOnFailedPut = false;
    const uint64_t putsBeforeDropMiss = s3.putCalls;
    bool caughtTrueDrop = false;
    try {
      hintStore->createOnce(hDropMiss).wait(wait);
    } catch (const kj::Exception& e) {
      caughtTrueDrop = true;
      KJ_REQUIRE(isStorageFailure(e));
      KJ_REQUIRE(isWriteOutcomeUnknown(e));
      const auto info = describeObjectCreateFailure(e);
      KJ_REQUIRE(info.status == 0, "dropped TCP reply must report status == 0 (not HTTP 500)", info.status);
      KJ_REQUIRE(info.category == "disconnected" || info.category == "reset", info.category.c_str());
    }
    KJ_REQUIRE(caughtTrueDrop);
    KJ_REQUIRE(s3.putCalls == putsBeforeDropMiss + 1, "dropped reply must never replay PUT");
    KJ_REQUIRE(!s3.objects.contains(key(hDropMiss)));

    // Item 4: markDue with 1 worker + 2 objects over real ObjectHintStore:
    // expiring lease during PUT 1 blocks PUT 2!
    {
      const uint64_t putsBeforeMark = s3.putCalls;
      s3.onBeforePut = [&](const std::string&) { leaseAlive = false; };
      KJ_REQUIRE(throwsStorageFailure([&] {
        markDue(*hintStore, SHARD_A, t2,
            {Database{Object{NS_A, OBJ_1}, 0}, Database{Object{NS_A, OBJ_2}, 0}},
            SHARD_COUNT, [&]() { return leaseAlive; }, /*maxInFlight=*/1).wait(wait);
      }));
      KJ_REQUIRE(s3.putCalls == putsBeforeMark + 1,
          "lease expiry during first markDue PUT must prevent second PUT from starting");
      s3.onBeforePut = nullptr;
      leaseAlive = true;
    }

    hintStore->createOnce(h3).wait(wait);
    auto objPage = hintStore->listObject(SHARD_A, OBJ_1, "").wait(wait);
    KJ_REQUIRE(!objPage.objects.empty());

    // Item 26 (a): Candidate probe (`probeCandidateLatest`) before term 2's create lands
    // must NOT permanently revoke term 2! Probe while absent -> returns false without
    // revoking mainRevocations; then confirm term 2 create & OPEN -> latest() returns true
    // AND a source sharing mainRevocations wakes & fires!
    KJ_REQUIRE(!hintStore->probeCandidateLatest(SHARD_A, t2).wait(wait));
    KJ_REQUIRE(!mainRevocations->isRevoked(SHARD_A, t2),
        "absent-term candidate probe must not permanently revoke term 2");
    s3.objects[key(TermKey{SHARD_A, 2, TermKey::TERM})] = FORMAT_BODY;
    {
      FakeAlarmSource probeSource;
      probeSource.shard = SHARD_A;
      probeSource.ownedTerm = t2;
      probeSource.revocations = mainRevocations;

      // A node must be able to publish the locator before OPEN with read-only
      // access to namespaces and no read access to the locator itself.
      auto locators = makeLocatorStore(objectStore, alwaysValidLease());
      const AlarmLocator locator{"node-a", 1, SHARD_A, 2, std::string(32, '2')};
      KJ_REQUIRE(publishLocator(*locators, *hintStore, probeSource, locator,
          [](Shard, Term) -> kj::Promise<std::optional<TermOwner>> {
            co_return TermOwner{"node-a", 1};
          }).wait(wait));
      KJ_REQUIRE(s3.objects.contains(key(locator)));
      KJ_REQUIRE(hintStore->latest(SHARD_A, t2).wait(wait));
      probeSource.nowUnixMs = 1500;
      probeSource.dbs[OBJ_1] = AuthoritativeDb::synced(1, 1000, true, /*autoUploadOnFire=*/true);
      probeSource.dbs[OBJ_2] = AuthoritativeDb::synced(1, 3000, true, true);
      wakeDue(*hintStore, probeSource, SHARD_A, t2, 1500, SHARD_COUNT).wait(wait);
      KJ_REQUIRE(probeSource.dbs[OBJ_1].opens == 1 && probeSource.dbs[OBJ_1].firedCount == 1,
          "source sharing mainRevocations must wake and dispatch term 2 after delayed create lands");
      s3.objects.erase(key(locator));
    }

    for (const uint64_t cycleLen : {uint64_t{2}, uint64_t{1200}}) {
      s3.latestCycleCalls = 0;
      s3.injectLatestCycleLength = cycleLen;
      KJ_REQUIRE(throwsStorageFailure([&] {
        (void)hintStore->latest(SHARD_A, t2).wait(wait);
      }), "real ObjectHintStore latest() must reject repeating token before higher epoch");
      KJ_REQUIRE(s3.latestCycleCalls == cycleLen + 1, s3.latestCycleCalls, cycleLen);
      s3.injectLatestCycleLength = 0;
    }

    // Expired lease blocks hintStore->remove() before ANY HTTP request (Items 23 & 27)!
    {
      leaseAlive = false;
      const uint64_t reqsBefore = s3.totalRequests;
      KJ_REQUIRE(throwsStorageFailure([&] { hintStore->remove(h1).wait(wait); }));
      KJ_REQUIRE(s3.totalRequests == reqsBefore, "expired lease must emit zero HTTP requests");
      leaseAlive = true;
    }

    // The end alone revokes authority before a successor exists.
    s3.objects[key(TermKey{SHARD_A, 2, TermKey::END})] = "unreadable";
    KJ_REQUIRE(!hintStore->latest(SHARD_A, t2).wait(wait));
    KJ_REQUIRE(mainRevocations->isRevoked(SHARD_A, t2));
    s3.objects[key(TermKey{SHARD_A, 3, TermKey::TERM})] = FORMAT_BODY;
    KJ_REQUIRE(!hintStore->latest(SHARD_A, t2).wait(wait));
    KJ_REQUIRE(mainRevocations->isRevoked(SHARD_A, t2),
        "observing higher term 3 must permanently revoke superseded term 2");
    KJ_REQUIRE(hintStore->latest(SHARD_A, Term{3}).wait(wait));

    // Item 26 (b): Direct `latest()` on an acquired term whose `.deleted` mark is created
    // and term removed RIGHT BETWEEN the `.deleted` GET (sees no mark) and the own-term
    // LIST (sees no term) MUST revoke the term on the shared registry (§10), stopping a
    // paused dispatch for that acquired term!
    {
      const Term t4{4};
      auto store26 = mainRevocations->makeHintStore(objectStore, NS_A, FORMAT_BODY,
          [&]() { return leaseAlive; }, SHARD_COUNT);
      const std::string t4TermKey = key(TermKey{SHARD_A, 4, TermKey::TERM});
      const std::string nsDelKey = state::key(state::NamespaceKey{NS_A, true});
      s3.objects[t4TermKey] = FORMAT_BODY;
      store26->createOnce(AlarmHint{SHARD_A, OBJ_1, t4, 1, 100}).wait(wait);

      FakeAlarmSource src26;
      src26.shard = SHARD_A;
      src26.ownedTerm = t4;
      src26.revocations = mainRevocations;
      src26.nowUnixMs = 1500;
      src26.holdReadAlarm = true;
      src26.dbs[OBJ_1] = AuthoritativeDb::synced(1, 100, true, true);
      src26.dbs[OBJ_2] = AuthoritativeDb::synced(1, 9000, true, true);

      struct ErrH final: kj::TaskSet::ErrorHandler {
        void taskFailed(kj::Exception&& e) override { kj::throwFatalException(kj::mv(e)); }
      };
      ErrH errH;
      kj::TaskSet tasks26(errH);
      auto entered = kj::newPromiseAndFulfiller<void>();
      auto done26 = kj::newPromiseAndFulfiller<void>();
      src26.onReadAlarm = [&](const std::string&) {
        if (entered.fulfiller->isWaiting()) entered.fulfiller->fulfill();
      };
      auto runWake26 = [](HintStore& st, AlarmSource& src, Term t,
          kj::Own<kj::PromiseFulfiller<void>> done) -> kj::Promise<void> {
        co_await wakeDue(st, src, SHARD_A, t, 1500, SHARD_COUNT);
        done->fulfill();
      };
      tasks26.add(runWake26(*store26, src26, t4, kj::mv(done26.fulfiller)));
      entered.promise.wait(wait);
      KJ_REQUIRE(src26.heldReads.size() == 1 && src26.dbs[OBJ_1].firedCount == 0);

      // Direct latest(): GET sees NO `.deleted`; right before the LIST
      // (own term), control plane plants `.deleted` AND removes term 4!
      bool sawDeletedGet = false;
      bool deletedAndRemovedTerm = false;
      s3.onBeforeGet = [&](const std::string& name) {
        if (name == nsDelKey) sawDeletedGet = true;
      };
      s3.rejectList = [&](const std::string&) {
        if (sawDeletedGet && !deletedAndRemovedTerm) {
          deletedAndRemovedTerm = true;
          s3.objects[nsDelKey] = FORMAT_BODY;
          s3.objects.erase(t4TermKey);
        }
        return false;
      };
      KJ_REQUIRE(!store26->latest(SHARD_A, t4).wait(wait));
      s3.rejectList = nullptr;
      s3.onBeforeGet = nullptr;
      KJ_REQUIRE(sawDeletedGet && deletedAndRemovedTerm);
      KJ_REQUIRE(mainRevocations->isRevoked(SHARD_A, t4),
          "direct latest() finding acquired term absent must revoke term on shared registry (§10)");

      // Resume paused dispatch -> MUST NOT fire because shared registry revoked term 4!
      src26.releaseAllReads();
      done26.promise.wait(wait);
      KJ_REQUIRE(src26.dbs[OBJ_1].opens == 1);
      KJ_REQUIRE(src26.dbs[OBJ_1].firedCount == 0,
          "paused dispatch for acquired term must stop after direct latest() found term removed");

      // Clean up planted `.deleted` mark for subsequent subtests on NS_A.
      s3.objects.erase(nsDelKey);
    }

    // Acquired-authority revocation: if an already-owned term 3 vanishes from bucket during
    // reconcileHints, reconcileHints revokes term 3 on the shared registry and notifies source!
    {
      const Term t3{3};
      hintStore->createOnce(AlarmHint{SHARD_A, OBJ_2, t3, 1, 100}).wait(wait);
      s3.objects.erase(key(TermKey{SHARD_A, 3, TermKey::TERM}));
      FakeAlarmSource vanishedSrc;
      vanishedSrc.shard = SHARD_A;
      vanishedSrc.ownedTerm = t3;
      vanishedSrc.revocations = mainRevocations;
      vanishedSrc.respectAuthorityLoss = false;  // Even if callback ignores it, shared revocations revokes t3!
      vanishedSrc.dbs[OBJ_2] = AuthoritativeDb::synced(1, std::nullopt, true, true);
      reconcileHints(*hintStore, vanishedSrc, SHARD_A, Object{NS_A, OBJ_2}, t3,
          AlarmState{1, std::nullopt, false}, SHARD_COUNT).wait(wait);
      KJ_REQUIRE(mainRevocations->isRevoked(SHARD_A, t3),
          "acquired owner losing own term during reconcileHints must revoke term 3");
      KJ_REQUIRE(vanishedSrc.authorityLossNotifications == 1);
    }

    // Item 3 over real HTTP: TWO distinct adapters (adapterA and adapterB) + dispatch source B
    // MUST share the same NamespaceRevocations registry (mismatched/missing registry rejected!).
    // Pause B inside readAlarm(), call adapterA->latest() DIRECTLY to observe `.deleted` ->
    // resuming B does NOT dispatch, AND adapterB refuses partner hint writes with zero HTTP requests!
    {
      s3.objects.clear();
      bool leaseA = true;
      bool leaseB = true;
      auto adapterA = mainRevocations->makeHintStore(objectStore, NS_A, FORMAT_BODY, [&]() { return leaseA; },
          SHARD_COUNT);
      auto adapterB = mainRevocations->makeHintStore(objectStore, NS_A, FORMAT_BODY, [&]() { return leaseB; },
          SHARD_COUNT);
      const Term t1{1};
      s3.objects[key(TermKey{SHARD_A, 1, TermKey::TERM})] = FORMAT_BODY;
      s3.objects[key(TermKey{SHARD_A2, 1, TermKey::TERM})] = FORMAT_BODY;
      adapterA->createOnce(AlarmHint{SHARD_A, OBJ_1, t1, 0, 0}).wait(wait);
      adapterA->createOnce(AlarmHint{SHARD_A, OBJ_2, t1, 0, 0}).wait(wait);
      adapterB->createOnce(AlarmHint{SHARD_A2, OBJ_SHARD_A2, t1, 0, 0}).wait(wait);

      KJ_REQUIRE(throwsInvalidArgument([&] {
        adapterB->latest(SHARD_B, t1).wait(wait);
      }), "adapter accepted a namespace outside its deletion watch");

      // Mismatched or missing NamespaceRevocations between adapter and AlarmSource MUST fail!
      {
        FakeAlarmSource mismatchedSrc;
        mismatchedSrc.shard = SHARD_A2;
        mismatchedSrc.ownedTerm = t1;
        mismatchedSrc.revocations = std::make_shared<NamespaceRevocations>();
        KJ_REQUIRE(throwsInvalidArgument([&] {
          wakeDue(*adapterB, mismatchedSrc, SHARD_A2, t1, 2000, SHARD_COUNT).wait(wait);
        }), "wakeDue must reject AlarmSource using a different NamespaceRevocations");
        mismatchedSrc.revocations.reset();
        KJ_REQUIRE(throwsInvalidArgument([&] {
          wakeDue(*adapterB, mismatchedSrc, SHARD_A2, t1, 2000, SHARD_COUNT).wait(wait);
        }), "wakeDue must reject AlarmSource with null NamespaceRevocations against ObjectHintStore");
      }

      FakeAlarmSource srcA;
      srcA.shard = SHARD_A;
      srcA.ownedTerm = t1;
      srcA.revocations = mainRevocations;
      srcA.respectAuthorityLoss = false;
      srcA.nowUnixMs = 1000;
      srcA.dbs[OBJ_1] = AuthoritativeDb::synced(1, 5000);
      srcA.dbs[OBJ_2] = AuthoritativeDb::synced(1, 6000);

      FakeAlarmSource srcB;
      srcB.shard = SHARD_A2;
      srcB.ownedTerm = t1;
      srcB.revocations = mainRevocations;
      srcB.nowUnixMs = 2000;
      srcB.holdReadAlarm = true;
      srcB.dbs[OBJ_SHARD_A2] = AuthoritativeDb::synced(1, 1000, true, true);

      // Pause sibling shard B INSIDE readAlarm() on adapterB right before dispatch!
      struct WakeErrHandler final: kj::TaskSet::ErrorHandler {
        void taskFailed(kj::Exception&& e) override { kj::throwFatalException(kj::mv(e)); }
      };
      WakeErrHandler wakeErrHandler;
      kj::TaskSet wakeTasks(wakeErrHandler);
      auto enteredRead = kj::newPromiseAndFulfiller<void>();
      auto wakeBDone = kj::newPromiseAndFulfiller<void>();
      srcB.onReadAlarm = [&](const std::string&) {
        if (enteredRead.fulfiller->isWaiting()) enteredRead.fulfiller->fulfill();
      };
      auto runWakeB = [](HintStore& st, AlarmSource& src, Term t,
          kj::Own<kj::PromiseFulfiller<void>> done) -> kj::Promise<void> {
        co_await wakeDue(st, src, SHARD_A2, t, 2000, SHARD_COUNT);
        done->fulfill();
      };
      wakeTasks.add(runWakeB(*adapterB, srcB, t1, kj::mv(wakeBDone.fulfiller)));
      enteredRead.promise.wait(wait);
      KJ_REQUIRE(srcB.heldReads.size() == 1 && srcB.dbs[OBJ_SHARD_A2].firedCount == 0);

      // Plant `.deleted` and invoke adapterA->latest() DIRECTLY (not through wakeDue)!
      s3.objects[state::key(state::NamespaceKey{NS_A, true})] = FORMAT_BODY;
      KJ_REQUIRE(!adapterA->latest(SHARD_A, t1).wait(wait));
      KJ_REQUIRE(adapterA->namespaceDeleted(NS_A) && adapterB->namespaceDeleted(NS_A) &&
          mainRevocations->isNamespaceDeleted(NS_A));

      // Resume paused sibling shard B on adapterB -> MUST NOT dispatch!
      srcB.releaseAllReads();
      wakeBDone.promise.wait(wait);
      KJ_REQUIRE(srcB.dbs[OBJ_SHARD_A2].opens == 1);
      KJ_REQUIRE(srcB.dbs[OBJ_SHARD_A2].firedCount == 0,
          "paused sibling shard B must NEVER dispatch after adapterA's direct latest() saw .deleted");

      // adapterB MUST also immediately refuse partner hint writes with ZERO HTTP requests!
      const uint64_t reqsBeforePartner = s3.totalRequests;
      KJ_REQUIRE(throwsStorageFailure([&] {
        publishPartnerHint(*adapterB, SHARD_A2, Database{Object{NS_A, OBJ_SHARD_A2}, 0},
            t1, 2, SHARD_COUNT, alwaysValidLease()).wait(wait);
      }), "adapterB must refuse partner hint writes after adapterA observed .deleted");
      KJ_REQUIRE(s3.totalRequests == reqsBeforePartner,
          "revoked partner hint write must emit zero HTTP requests");

      // Scan 2 on adapterA when OBJ_1's alarm becomes due (t=5000): ZERO opens, ZERO dispatches!
      srcA.nowUnixMs = 5000;
      wakeDue(*adapterA, srcA, SHARD_A, t1, 5000, SHARD_COUNT).wait(wait);
      KJ_REQUIRE(srcA.dbs[OBJ_1].opens == 0, "Scan 2 must not open OBJ_1 after .deleted");
      KJ_REQUIRE(srcA.dbs[OBJ_1].firedCount == 0, "Scan 2 must NEVER dispatch after .deleted");
      KJ_REQUIRE(srcA.dbs[OBJ_2].opens == 0);

      // Also refuses further creates and removes under NS_A on both adapters.
      KJ_REQUIRE(throwsStorageFailure([&] { adapterA->createOnce(AlarmHint{SHARD_A, OBJ_3, t1, 1, 100}).wait(wait); }));
      KJ_REQUIRE(throwsStorageFailure([&] { adapterB->remove(AlarmHint{SHARD_A2, OBJ_SHARD_A2, t1, 0, 0}).wait(wait); }));
    }
  }

  // 2. Real ObjectLocatorStore over RawLoopbackS3Server with ALL GET/HEAD denied (403)
  //    under alarm-wake/ (Items 14 & 18)!
  {
    s3.objects.clear();
    s3.deniedReadCalls = 0;
    bool leaseAlive = true;
    auto locStore = makeLocatorStore(objectStore, [&]() { return leaseAlive; });

    const AlarmLocator locPersisted{"node-1", 5, SHARD_A, 3, std::string(32, 'a')};
    const AlarmLocator locDropEmptyPage{"node-1", 5, SHARD_A, 2, std::string(32, 'd')};
    const AlarmLocator locAbsent{"node-1", 5, SHARD_A, 4, std::string(32, 'b')};
    const AlarmLocator locLive{"node-2", 6, SHARD_B, 7, std::string(32, 'c')};

    // 503 + persisted -> confirmed via exact List only (ZERO GET/HEAD!).
    s3.failPutWith503OnceKey = key(locPersisted);
    s3.persistOnFailedPut = true;
    const uint64_t putsBefore503 = s3.putCalls;
    locStore->createLocator(locPersisted).wait(wait);
    KJ_REQUIRE(s3.putCalls == putsBefore503 + 1);
    KJ_REQUIRE(s3.deniedReadCalls == 0);
    KJ_REQUIRE(locStore->locatorPresent(locPersisted).wait(wait));
    KJ_REQUIRE(s3.deniedReadCalls == 0);

    // Items 14 & 18: Persist locator, DROP the TCP reply (0 HTTP bytes -> status == 0),
    // return an EMPTY page 1 with NextContinuationToken and the exact key on page 2!
    // BOTH createLocator() AND locatorPresent() MUST follow the continuation token!
    s3.dropReplyOnceKey = key(locDropEmptyPage);
    s3.persistOnFailedPut = true;
    s3.injectEmptyFirstPageForPrefix = key(locDropEmptyPage);
    const uint64_t listsBeforeEmptyFollow = s3.listCalls;
    const uint64_t putsBeforeDropOk = s3.putCalls;
    locStore->createLocator(locDropEmptyPage).wait(wait);
    KJ_REQUIRE(s3.putCalls == putsBeforeDropOk + 1);
    KJ_REQUIRE(s3.listCalls >= listsBeforeEmptyFollow + 2,
        "createLocator must follow continuation across empty page 1 to page 2");
    KJ_REQUIRE(s3.deniedReadCalls == 0);

    const uint64_t listsBeforePresent = s3.listCalls;
    KJ_REQUIRE(locStore->locatorPresent(locDropEmptyPage).wait(wait),
        "locatorPresent must follow continuation across empty page 1 to page 2");
    KJ_REQUIRE(s3.listCalls == listsBeforePresent + 2);
    KJ_REQUIRE(s3.deniedReadCalls == 0);
    s3.injectEmptyFirstPageForPrefix.reset();
    locStore->removeLocator(locDropEmptyPage).wait(wait);

    // Item 14: TRUE dropped TCP reply (0 HTTP bytes) + absent ->
    // MUST throw genuine transport disconnect with status == 0 (NOT HTTP 500!), single PUT!
    s3.dropReplyOnceKey = key(locAbsent);
    s3.persistOnFailedPut = false;
    const uint64_t putsBeforeDropMiss = s3.putCalls;
    bool caughtLocDrop = false;
    try {
      locStore->createLocator(locAbsent).wait(wait);
    } catch (const kj::Exception& e) {
      caughtLocDrop = true;
      KJ_REQUIRE(isStorageFailure(e));
      const auto info = describeObjectCreateFailure(e);
      KJ_REQUIRE(info.status == 0, "dropped locator PUT reply must report status == 0 (not 500)", info.status);
      KJ_REQUIRE(info.category == "disconnected" || info.category == "reset", info.category.c_str());
    }
    KJ_REQUIRE(caughtLocDrop);
    KJ_REQUIRE(s3.putCalls == putsBeforeDropMiss + 1);
    KJ_REQUIRE(s3.deniedReadCalls == 0);
    KJ_REQUIRE(!locStore->locatorPresent(locAbsent).wait(wait));

    // Item 23: 503 + absent -> assert EXACT status == 503, single PUT, ZERO GET/HEAD!
    s3.failPutWith503OnceKey = key(locAbsent);
    s3.persistOnFailedPut = false;
    const uint64_t putsBefore503Miss = s3.putCalls;
    bool caughtLoc503 = false;
    try {
      locStore->createLocator(locAbsent).wait(wait);
    } catch (const kj::Exception& e) {
      caughtLoc503 = true;
      KJ_REQUIRE(isStorageFailure(e));
      const auto info = describeObjectCreateFailure(e);
      KJ_REQUIRE(info.status == 503, "503 locator failure must report status == 503", info.status);
    }
    KJ_REQUIRE(caughtLoc503);
    KJ_REQUIRE(s3.putCalls == putsBefore503Miss + 1);
    KJ_REQUIRE(s3.deniedReadCalls == 0);

    // Item 23: Expired lease blocks locator write AND remove before any HTTP PUT or DELETE!
    leaseAlive = false;
    const uint64_t putsBeforeExpired = s3.putCalls;
    const uint64_t deletesBeforeExpired = s3.deleteCalls;
    KJ_REQUIRE(throwsStorageFailure([&] { locStore->createLocator(locLive).wait(wait); }));
    KJ_REQUIRE(throwsStorageFailure([&] { locStore->removeLocator(locPersisted).wait(wait); }));
    KJ_REQUIRE(s3.putCalls == putsBeforeExpired, "expired lease must emit zero HTTP PUTs");
    KJ_REQUIRE(s3.deleteCalls == deletesBeforeExpired, "expired lease must emit zero HTTP DELETEs");

    // Re-enable lease: create locLive, run delimiter-based discovery over real HTTP!
    leaseAlive = true;
    locStore->createLocator(locLive).wait(wait);
    std::vector<AlarmLocator> found;
    discoverLostOwnerLocators(*locStore,
        [](const std::string& node, uint64_t epoch) { return node == "node-1" && epoch == 5; },
        [&](AlarmLocator loc) { found.push_back(loc); }).wait(wait);
    KJ_REQUIRE(found.size() == 1 && found[0] == locPersisted);
    KJ_REQUIRE(s3.deniedReadCalls == 0);

    locStore->removeLocator(locPersisted).wait(wait);
    KJ_REQUIRE(!locStore->locatorPresent(locPersisted).wait(wait));
    KJ_REQUIRE(s3.deniedReadCalls == 0);
  }
}

}  // namespace
}  // namespace coworkerd::data

int main() {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  coworkerd::data::testOwnHints(wait);
  coworkerd::data::testRejectedContinuation(io);
  coworkerd::data::testAlarmRestartProgress(io);
  coworkerd::data::testHintFormattingGenerationLeaseAndPlacement(wait);
  coworkerd::data::testEarliestDueAcrossPagesSplitObjectsAndColdObjects(wait);
  coworkerd::data::testMarkDueTakeoverBoundedCountsLeaseExpiryAndFacets(wait);
  coworkerd::data::testPublishHintsBeforeUploadBorrowAndReplacement(wait);
  coworkerd::data::testConfirmedAlarm(wait);
  coworkerd::data::testReconcileOrderingLocalVsUploadedNamespaceDeletionAndErrors(wait);
  coworkerd::data::testSnapshotAndMergedLogSeparateBucketModels(wait);
  coworkerd::data::testCancelReconcileTakeoverAndReplacement(wait);
  coworkerd::data::testExhaustiveInterleavings(wait);
  coworkerd::data::testScaleAndStreamingReconcile(wait);
  coworkerd::data::testSparseScanResumptionAndCycleDetection(wait);
  coworkerd::data::testColdTenantResolutionLocatorLifecycleIsolationAndOwnerBinding(wait);
  coworkerd::data::testRealObjectStoreHintAndLocatorAdapters(io);
  return 0;
}
