#include "alarm-hints.h"
#include "state/keys.h"

#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstdint>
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

const std::string NS_A(64, 'a');
const std::string NS_B(64, 'b');
const std::string OBJ_1 = "0000000000000001000000000000000000000000000000000000000000000001";
const std::string OBJ_2 = "0000000000000001000000000000000000000000000000000000000000000002";
const std::string OBJ_3 = "0000000000000001000000000000000000000000000000000000000000000003";
const std::string OBJ_COLD = "00000000000000010000000000000000000000000000000000000000000000ff";
const Shard SHARD_A{NS_A, 1};
const Shard SHARD_B{NS_B, 2};
const std::string FORMAT_BODY = R"({"format":7})";

std::string makeObjectId(uint64_t n) {
  static constexpr char HEX[] = "0123456789abcdef";
  std::string out(64, '0');
  for (int i = 0; i < 16; ++i) {
    out[63 - i] = HEX[(n >> (i * 4)) & 0xf];
  }
  return out;
}

template <typename Fn>
bool throwsAny(Fn&& fn) {
  try {
    fn();
    return false;
  } catch (...) {
    return true;
  }
}

struct Event {
  std::string kind;  // "create", "list", "latest", "remove"
  std::string key;
};

// In-memory fake HintStore supporting paging, unknown keys, create-if-absent
// immutability, bounded-concurrency tracking, deferred operations, and
// lease/term hooks.
class FakeHintStore final: public HintStore {
public:
  std::map<std::string, std::string> objects;
  std::map<std::pair<std::string, uint32_t>, uint64_t> latestTerms;
  std::set<std::string> deletedNamespaces;
  std::vector<Event> events;

  size_t pageSize = 1000;
  size_t currentInFlightCreates = 0;
  size_t peakInFlightCreates = 0;
  bool holdCreates = false;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> heldCreates;
  std::optional<std::string> failCreateKey;
  bool failAllLists = false;
  std::function<void(const std::string&)> onBeforeCreate;
  std::function<void(const std::string&)> onAfterLatest;
  std::function<void(const std::string&)> onBeforeRemove;
  std::function<void(const std::string&)> onAfterRemove;

  void setLatest(const Shard& shard, uint64_t termNumber) {
    latestTerms[{shard.namespaceId, shard.number}] = termNumber;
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

    events.push_back({"create", k});
    // Immutable create-if-absent: never overwrites an existing key.
    objects.try_emplace(k, FORMAT_BODY);
  }

  kj::Promise<ObjectListingPage> list(Shard shard, std::string continuation) override {
    const auto prefix = alarmsPrefix(shard);
    events.push_back({"list", prefix + "|" + continuation});
    if (failAllLists) failStorage("injected list failure");

    std::vector<std::string> matching;
    for (const auto& [k, _] : objects) {
      if (k.starts_with(prefix)) matching.push_back(k);
    }

    size_t start = 0;
    if (!continuation.empty()) {
      start = std::stoull(continuation);
    }
    ObjectListingPage page;
    page.dateUnixMs = 10000;
    const size_t end = std::min(matching.size(), start + std::max<size_t>(1, pageSize));
    for (size_t i = start; i < end; ++i) {
      page.objects.push_back(ListedObject{matching[i], 9000, "\"e\"", objects.at(matching[i]).size(), 10000});
    }
    if (end < matching.size()) {
      page.nextToken = std::to_string(end);
    }
    co_return page;
  }

  kj::Promise<bool> latest(Shard shard, Term term) override {
    const auto tag = shard.namespaceId + "/" + std::to_string(shard.number) + "@" + std::to_string(term.number);
    events.push_back({"latest", tag});
    const bool deleted = deletedNamespaces.contains(shard.namespaceId);
    const auto it = latestTerms.find({shard.namespaceId, shard.number});
    const bool ok = !deleted && it != latestTerms.end() && it->second == term.number;
    if (onAfterLatest) onAfterLatest(tag);
    co_return ok;
  }

  kj::Promise<void> remove(AlarmHint hint) override {
    const auto k = key(hint);
    if (onBeforeRemove) onBeforeRemove(k);
    events.push_back({"remove", k});
    objects.erase(k);
    if (onAfterRemove) onAfterRemove(k);
    co_return;
  }

  std::vector<AlarmHint> hintsFor(const Shard& shard, const std::string& objectId) const {
    std::vector<AlarmHint> result;
    const auto prefix = alarmsPrefix(shard, objectId);
    for (const auto& [k, _] : objects) {
      if (!k.starts_with(prefix)) continue;
      if (auto parsed = parseKey(k)) {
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
    if (holdReadAlarm) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      heldReads.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
    if (db.failOpen) {
      failStorage("injected database open failure for " + object.objectId);
    }
    // The database decides whether to fire or schedule.
    if (db.alarmDueUnixMs && *db.alarmDueUnixMs <= nowUnixMs) {
      ++db.firedCount;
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

void testHintFormattingAndUnknownSkipping(kj::WaitScope& wait) {
  FakeHintStore store;
  store.setLatest(SHARD_A, 3);
  const Term t3{WRITE_GENERATION, 3};

  // Invalid inputs rejected cleanly.
  KJ_REQUIRE(throwsAny([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, {0, 1}, 0, 0}).wait(wait);
  }));
  KJ_REQUIRE(throwsAny([&] {
    publishHint(store, AlarmHint{SHARD_A, OBJ_1, {1, 0}, 0, 0}).wait(wait);
  }));
  KJ_REQUIRE(throwsAny([&] {
    publishHint(store, AlarmHint{SHARD_A, "not-hex", t3, 1, 100}).wait(wait);
  }));

  // Immutable create-if-absent: second write to same name succeeds and preserves format-only body.
  const AlarmHint h{SHARD_A, OBJ_1, t3, 5, 1234};
  publishHint(store, h).wait(wait);
  publishHint(store, h).wait(wait);
  KJ_REQUIRE(store.objects.size() == 1);
  KJ_REQUIRE(store.objects.at(key(h)) == FORMAT_BODY);

  // Unknown names below alarms/ must be skipped (never parsed, never deleted).
  const std::string unknown1 = alarmsPrefix(SHARD_A) + "future-entry";
  const std::string unknown2 = alarmsPrefix(SHARD_A, OBJ_1) + "v2-extra-fields";
  store.objects[unknown1] = R"({"format":99})";
  store.objects[unknown2] = R"({"format":99})";

  FakeAlarmSource source;
  source.ownedTerm = t3;
  source.nowUnixMs = 2000;
  source.dbs[OBJ_1] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = 1234, .cutReady = true};

  wakeDue(store, source, SHARD_A, t3, 2000).wait(wait);
  KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 1);
  KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty());
  KJ_REQUIRE(store.objects.contains(unknown1), "unknown shard key must be untouched");
  KJ_REQUIRE(store.objects.contains(unknown2), "unknown object key must be untouched");

  // publishOwnerHint refuses without mutating when ownership is lost.
  source.owner = false;
  const AlarmHint blocked{SHARD_A, OBJ_2, t3, 1, 500};
  KJ_REQUIRE(!publishOwnerHint(store, source, blocked).wait(wait));
  KJ_REQUIRE(!store.objects.contains(key(blocked)));
}

void testEarliestDueAcrossPagesAndColdObjects(kj::WaitScope& wait) {
  FakeHintStore store;
  store.pageSize = 2;  // Force multi-page listing across alarms/.
  store.setLatest(SHARD_A, 2);
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};

  // OBJ_1 has a later-position future hint AND an earlier-position due hint (and vice versa across pages).
  publishHint(store, AlarmHint{SHARD_A, OBJ_1, t1, 1, 9000}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_1, t2, 4, 100}).wait(wait);
  // OBJ_2 has a higher-position hint with future time 9000, and an earlier-position due hint 200.
  publishHint(store, AlarmHint{SHARD_A, OBJ_2, t1, 2, 200}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_2, t2, 5, 9000}).wait(wait);
  // OBJ_3 has only future hints (800 and 2000) -> must stay COLD at now=500.
  publishHint(store, AlarmHint{SHARD_A, OBJ_3, t2, 1, 800}).wait(wait);
  publishHint(store, AlarmHint{SHARD_A, OBJ_3, t2, 2, 2000}).wait(wait);

  FakeAlarmSource source;
  source.ownedTerm = t2;
  source.nowUnixMs = 500;
  // Database decides! OBJ_1 actually rescheduled to 7000 (must NOT fire from stale hint due=100!).
  source.dbs[OBJ_1] = AuthoritativeDb{.commit = 4, .alarmDueUnixMs = 7000, .cutReady = true};
  // OBJ_2 has a real due alarm at 200 (fires!).
  source.dbs[OBJ_2] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = 200, .cutReady = true};
  // OBJ_3 has a real alarm at 800 (not due yet).
  source.dbs[OBJ_3] = AuthoritativeDb{.commit = 2, .alarmDueUnixMs = 800, .cutReady = true};
  // OBJ_COLD has no hints -> must never open.
  source.dbs[OBJ_COLD] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = std::nullopt, .cutReady = true};

  wakeDue(store, source, SHARD_A, t2, 500).wait(wait);

  KJ_REQUIRE(source.dbs[OBJ_1].opens == 1);
  KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0, "must never fire from stale hint alone when DB rescheduled");
  KJ_REQUIRE(source.dbs[OBJ_1].scheduledWakeUnixMs == 7000);
  // OBJ_1 reconciled to exact (t2, 4, 7000) and cleaned older hints.
  const auto hints1 = store.hintsFor(SHARD_A, OBJ_1);
  KJ_REQUIRE(hints1.size() == 1 && hints1[0] == (AlarmHint{SHARD_A, OBJ_1, t2, 4, 7000}));

  KJ_REQUIRE(source.dbs[OBJ_2].opens == 1);
  KJ_REQUIRE(source.dbs[OBJ_2].firedCount == 1);
  KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_2).empty());

  // Cold objects were never opened!
  KJ_REQUIRE(source.dbs[OBJ_3].opens == 0, "future-due object must stay cold");
  KJ_REQUIRE(source.dbs[OBJ_COLD].opens == 0, "unrelated object must never open");

  // Advance time to 800: now OBJ_3 wakes and fires, while OBJ_1 stays cold until 7000.
  source.nowUnixMs = 800;
  wakeDue(store, source, SHARD_A, t2, 800).wait(wait);
  KJ_REQUIRE(source.dbs[OBJ_3].opens == 1 && source.dbs[OBJ_3].firedCount == 1);
  KJ_REQUIRE(source.dbs[OBJ_1].opens == 1, "OBJ_1 must stay cold until rescheduled 7000");
  KJ_REQUIRE(source.dbs[OBJ_COLD].opens == 0);
}

void testMarkDueTakeoverBoundedAndSkipsFacets(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};

  // Verify bounded concurrency, facet filtering, deduplication, and preserving earlier hints.
  {
    FakeHintStore store;
    store.holdCreates = true;
    const AlarmHint preExisting{SHARD_A, makeObjectId(1), t1, 7, 5000};
    store.objects[key(preExisting)] = FORMAT_BODY;

    std::vector<Database> page;
    for (uint64_t i = 1; i <= 24; ++i) {
      page.push_back(Database{Object{NS_A, makeObjectId(i)}, 0});
      if (i % 3 == 0) page.push_back(Database{Object{NS_A, makeObjectId(i)}, 0});  // duplicate
      page.push_back(Database{Object{NS_A, makeObjectId(i)}, 1});  // facet on same object
    }
    // 10 objects with ONLY facet databases (number > 0) — must produce ZERO hints.
    for (uint64_t i = 100; i < 110; ++i) {
      page.push_back(Database{Object{NS_A, makeObjectId(i)}, 1});
      page.push_back(Database{Object{NS_A, makeObjectId(i)}, 2});
    }

    auto promise = markDue(store, SHARD_A, t2, std::move(page), /*maxInFlight=*/4);
    while (!promise.poll(wait)) {
      KJ_REQUIRE(store.currentInFlightCreates <= 4, store.currentInFlightCreates);
      if (!store.heldCreates.empty()) store.releaseOneHeldCreate();
    }
    promise.wait(wait);

    KJ_REQUIRE(store.peakInFlightCreates == 4, store.peakInFlightCreates);
    // Earlier hint preserved untouched alongside new (t2, commit 0, due 0) hint.
    KJ_REQUIRE(store.objects.contains(key(preExisting)));
    for (uint64_t i = 1; i <= 24; ++i) {
      const AlarmHint expected{SHARD_A, makeObjectId(i), t2, 0, 0};
      KJ_REQUIRE(store.objects.contains(key(expected)));
    }
    for (uint64_t i = 100; i < 110; ++i) {
      KJ_REQUIRE(store.hintsFor(SHARD_A, makeObjectId(i)).empty(),
          "facet-only object must never receive an alarm hint");
    }
  }

  // Default MARK_DUE_MAX_IN_FLIGHT bound with 40 databases.
  {
    FakeHintStore store;
    store.holdCreates = true;
    std::vector<Database> page;
    for (uint64_t i = 1; i <= 40; ++i) {
      page.push_back(Database{Object{NS_A, makeObjectId(i)}, 0});
    }
    auto promise = markDue(store, SHARD_A, t2, std::move(page));
    while (!promise.poll(wait)) {
      KJ_REQUIRE(store.currentInFlightCreates <= MARK_DUE_MAX_IN_FLIGHT);
      if (!store.heldCreates.empty()) store.releaseOneHeldCreate();
    }
    promise.wait(wait);
    KJ_REQUIRE(store.peakInFlightCreates == MARK_DUE_MAX_IN_FLIGHT);
  }

  // Failed hint write must reject markDue (never counts as success).
  {
    FakeHintStore store;
    const AlarmHint failTarget{SHARD_A, makeObjectId(3), t2, 0, 0};
    store.failCreateKey = key(failTarget);
    std::vector<Database> page;
    for (uint64_t i = 1; i <= 5; ++i) {
      page.push_back(Database{Object{NS_A, makeObjectId(i)}, 0});
    }
    KJ_REQUIRE(throwsAny([&] {
      markDue(store, SHARD_A, t2, std::move(page), 2).wait(wait);
    }));
  }
}

void testReconcileOrderingAndSafetyRaces(kj::WaitScope& wait) {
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
  //    Leaves hints strictly above (term, commit) AND other objects untouched.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 2);
    const AlarmHint oldTermHint{SHARD_A, OBJ_1, t1, 99, 5000};
    const AlarmHint sameTimeLowerCommit{SHARD_A, OBJ_1, t2, 4, 5000};  // SAME due time, lower commit!
    const AlarmHint partnerDueNow{SHARD_A, OBJ_1, t2, 5, 0};            // SAME commit, partner due=0
    const AlarmHint higherCommit{SHARD_A, OBJ_1, t2, 6, 7000};          // ABOVE position -> must keep!
    const AlarmHint higherTerm{SHARD_A, OBJ_1, t3, 0, 0};               // ABOVE position -> must keep!
    const AlarmHint otherObjHint{SHARD_A, OBJ_2, t1, 1, 100};           // Other object -> must keep!
    for (const auto& h : {oldTermHint, sameTimeLowerCommit, partnerDueNow, higherCommit, higherTerm, otherObjHint}) {
      publishHint(store, h).wait(wait);
    }
    store.events.clear();

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = 5000, .cutReady = true};

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, 5000}).wait(wait);

    const AlarmHint exact{SHARD_A, OBJ_1, t2, 5, 5000};
    // Verify strict event order: list -> create(exact) -> latest -> remove(old <= pos).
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

    // Verify exact final bucket contents.
    KJ_REQUIRE(store.objects.contains(key(exact)));
    KJ_REQUIRE(!store.objects.contains(key(oldTermHint)));
    KJ_REQUIRE(!store.objects.contains(key(sameTimeLowerCommit)));
    KJ_REQUIRE(!store.objects.contains(key(partnerDueNow)));
    KJ_REQUIRE(store.objects.contains(key(higherCommit)), "hint above owner commit must not be deleted");
    KJ_REQUIRE(store.objects.contains(key(higherTerm)), "hint above owner term must not be deleted");
    KJ_REQUIRE(store.objects.contains(key(otherObjHint)), "other object's hint must not be deleted");

    // Simulate a late delete of this owner from earlier position (t2, 4, 5000) arriving now:
    // exact (t2, 5, 5000) survives completely untouched!
    store.remove(sameTimeLowerCommit).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(exact)));
  }

  // 3. Term no longer latest -> ZERO removes.
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 3);  // Superseded by term 3!
    const AlarmHint stale{SHARD_A, OBJ_1, t1, 2, 100};
    publishHint(store, stale).wait(wait);
    store.events.clear();

    FakeAlarmSource source;
    source.ownedTerm = t2;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 5, .alarmDueUnixMs = std::nullopt, .cutReady = true};

    reconcileHints(store, source, SHARD_A, obj1, t2, AlarmState{5, std::nullopt}).wait(wait);
    KJ_REQUIRE(store.objects.contains(key(stale)), "superseded owner must not delete hints");
    for (const auto& e : store.events) KJ_REQUIRE(e.kind != "remove");
  }

  // 4. Lease lost right after latest() -> ZERO removes.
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
    KJ_REQUIRE(store.objects.contains(key(stale)), "must recheck lease before every remove");
  }

  // 5. Owner + partner writing hints for same commit (two names), and two partners writing same hint (one name).
  {
    FakeHintStore store;
    const Database rootDb{obj1, 0};
    const Database facetDb{obj1, 1};
    const AlarmHint ownerHint{SHARD_A, OBJ_1, t1, 8, 9000};
    publishHint(store, ownerHint).wait(wait);
    publishPartnerHint(store, SHARD_A, rootDb, t1, 8).wait(wait);
    publishPartnerHint(store, SHARD_A, rootDb, t1, 8).wait(wait);  // second partner -> same name
    publishPartnerHint(store, SHARD_A, facetDb, t1, 8).wait(wait); // facet -> ignored

    const auto hints = store.hintsFor(SHARD_A, OBJ_1);
    KJ_REQUIRE(hints.size() == 2);
    KJ_REQUIRE(store.objects.contains(key(ownerHint)));
    KJ_REQUIRE(store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 8, 0})));
  }

  // 6. Failed open in wakeDue leaves ALL hints intact for retry and does not starve other due objects.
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

    KJ_REQUIRE(throwsAny([&] {
      wakeDue(store, source, SHARD_A, t1, 500).wait(wait);
    }));
    KJ_REQUIRE(store.objects.contains(key(hintBroken)), "failed read must never clear hint");
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 0);
    KJ_REQUIRE(source.dbs[OBJ_2].firedCount == 1, "healthy object must still wake despite sibling read error");
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_2).empty());

    // Retry after DB recovers -> succeeds and reconciles!
    source.dbs[OBJ_1].failOpen = false;
    wakeDue(store, source, SHARD_A, t1, 500).wait(wait);
    KJ_REQUIRE(source.dbs[OBJ_1].firedCount == 1);
    KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty());
  }

  // 7. Delayed open completing after ownership loss -> abandons cleanly without deleting any hint!
  {
    FakeHintStore store;
    store.setLatest(SHARD_A, 1);
    const AlarmHint h{SHARD_A, OBJ_1, t1, 1, 100};
    publishHint(store, h).wait(wait);

    FakeAlarmSource source;
    source.ownedTerm = t1;
    source.nowUnixMs = 500;
    source.holdReadAlarm = true;
    source.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 100, .cutReady = true};

    auto wake = wakeDue(store, source, SHARD_A, t1, 500);
    KJ_REQUIRE(!wake.poll(wait));
    // Shard changes hands while readAlarm is suspended!
    source.owner = false;
    store.setLatest(SHARD_A, 2);
    source.releaseAllReads();
    wake.wait(wait);

    KJ_REQUIRE(store.objects.contains(key(h)), "delayed open after ownership loss must not remove hints");
  }
}

// Helper modeling upload pipeline ordering: hint publication MUST complete before file visibility.
struct UploadHarness {
  FakeHintStore store;
  FakeAlarmSource ownerSource;
  std::vector<std::string> publishedFiles;

  kj::Promise<bool> publishFile(std::string fileLabel, const Database& db, Term term,
      uint64_t endCommit, uint64_t alreadyPublishedThrough,
      std::vector<AlarmCommit> sets, std::optional<AlarmCommit> surviving = std::nullopt) {
    const bool ok = co_await publishHintsBeforeUpload(store, ownerSource, SHARD_A, db, term,
        endCommit, alreadyPublishedThrough, std::move(sets), surviving);
    if (!ok) co_return false;
    publishedFiles.push_back(std::move(fileLabel));
    co_return true;
  }
};

void testSnapshotAndMergedLogPreUpload(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};
  const Database db0{Object{NS_A, OBJ_1}, 0};

  // Both snapshot and merged-log paths must await hint for alarm set before start,
  // exclude alarm set after start, and leave cold database discoverable after owner loss.
  for (const std::string kind : {"snapshot", "merged-log"}) {
    UploadHarness h;
    h.store.setLatest(SHARD_A, 1);
    h.ownerSource.ownedTerm = t1;
    h.store.holdCreates = true;

    // Commit 1 sets alarm A (due=1000) just before upload read starts;
    // Commit 2 sets alarm B (due=2000) just after upload starts (outside fileEndCommit=1).
    std::vector<AlarmCommit> sets = {
      AlarmCommit{t1, 1, 1000},
      AlarmCommit{t1, 2, 2000},
    };

    auto uploadPromise = h.publishFile(kind + "-1", db0, t1, /*endCommit=*/1,
        /*alreadyPublishedThrough=*/0, sets);

    // While hint for commit 1 is still held in flight, file MUST NOT be published!
    KJ_REQUIRE(!uploadPromise.poll(wait));
    KJ_REQUIRE(h.publishedFiles.empty(), "file must not publish before its alarm hint completes");
    KJ_REQUIRE(h.store.heldCreates.size() == 1);

    // Release hint 1 -> upload finishes; commit 2's hint must NOT have been written by this file.
    h.store.releaseAllHeldCreates();
    KJ_REQUIRE(uploadPromise.wait(wait));
    KJ_REQUIRE(h.publishedFiles.size() == 1 && h.publishedFiles[0] == kind + "-1");
    KJ_REQUIRE(h.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 1, 1000})));
    KJ_REQUIRE(!h.store.objects.contains(key(AlarmHint{SHARD_A, OBJ_1, t1, 2, 2000})));

    // Owner is replaced before any small log was uploaded!
    // Cold successor takes term 2 (with NO partner answer for commit 1, only bucket file + hint)
    // and wakes alarm A in the cold database!
    h.store.setLatest(SHARD_A, 2);
    FakeAlarmSource successor;
    successor.ownedTerm = t2;
    successor.nowUnixMs = 1000;
    successor.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 1000, .cutReady = true};
    wakeDue(h.store, successor, SHARD_A, t2, 1000).wait(wait);
    KJ_REQUIRE(successor.dbs[OBJ_1].opens == 1);
    KJ_REQUIRE(successor.dbs[OBJ_1].firedCount == 1, "cold database must discover alarm from pre-upload hint");
  }
}

void testCancelReconcileTakeoverAndReplacement(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};
  const Object obj1{NS_A, OBJ_1};
  const Database db0{obj1, 0};

  UploadHarness h;
  h.store.setLatest(SHARD_A, 1);
  h.ownerSource.ownedTerm = t1;
  h.ownerSource.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = 1000, .cutReady = true};

  // Commit 1 sets alarm A (due=1000); small log 1..1 published.
  KJ_REQUIRE(h.publishFile("small-1", db0, t1, 1, 0, {AlarmCommit{t1, 1, 1000}}).wait(wait));
  const AlarmHint cancelledHint{SHARD_A, OBJ_1, t1, 1, 1000};
  KJ_REQUIRE(h.store.objects.contains(key(cancelledHint)));

  // Commit 2 cancels alarm A; small log 2..2 published; reconcile in order removes obsolete hint.
  KJ_REQUIRE(h.publishFile("small-2", db0, t1, 2, 1, {AlarmCommit{t1, 1, 1000}}).wait(wait));
  reconcileHints(h.store, h.ownerSource, SHARD_A, obj1, t1, AlarmState{2, std::nullopt}).wait(wait);
  KJ_REQUIRE(!h.store.objects.contains(key(cancelledHint)), "obsolete cancelled hint must be removed");

  // Commit 3 sets alarm B (due=5000); small log 3..3 published.
  const AlarmCommit survivingSet{t1, 3, 5000};
  KJ_REQUIRE(h.publishFile("small-3", db0, t1, 3, 2, {AlarmCommit{t1, 1, 1000}, survivingSet}).wait(wait));
  const AlarmHint survivingHint{SHARD_A, OBJ_1, t1, 3, 5000};
  KJ_REQUIRE(h.store.objects.contains(key(survivingHint)));

  // Takeover to term 2, then replace small logs 1..3 with a merged log / snapshot.
  h.store.setLatest(SHARD_A, 2);
  h.ownerSource.ownedTerm = t2;
  KJ_REQUIRE(h.publishFile("replacement-1-3", db0, t2, /*endCommit=*/3, /*alreadyPublishedThrough=*/3,
      {AlarmCommit{t1, 1, 1000}, survivingSet}, survivingSet).wait(wait));

  // Obsolete cancelled hint must NOT be recreated; surviving alarm B stays live!
  KJ_REQUIRE(!h.store.objects.contains(key(cancelledHint)), "replacement must never recreate retired cancelled hint");
  KJ_REQUIRE(h.store.objects.contains(key(survivingHint)), "surviving alarm B must remain protected");

  // At t=1000 (cancelled alarm A's old time), DB stays cold! At t=5000, alarm B wakes and fires!
  FakeAlarmSource successor;
  successor.ownedTerm = t2;
  successor.nowUnixMs = 1000;
  successor.dbs[OBJ_1] = AuthoritativeDb{.commit = 3, .alarmDueUnixMs = 5000, .cutReady = true};
  wakeDue(h.store, successor, SHARD_A, t2, 1000).wait(wait);
  KJ_REQUIRE(successor.dbs[OBJ_1].opens == 0, "no obsolete hint may cause spurious wake at cancelled time");

  successor.nowUnixMs = 5000;
  wakeDue(h.store, successor, SHARD_A, t2, 5000).wait(wait);
  KJ_REQUIRE(successor.dbs[OBJ_1].opens == 1 && successor.dbs[OBJ_1].firedCount == 1);
  KJ_REQUIRE(h.store.hintsFor(SHARD_A, OBJ_1).empty());
}

void testExhaustiveInterleavings(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  const Term t2{WRITE_GENERATION, 2};
  const Term t3{WRITE_GENERATION, 3};
  const Object obj1{NS_A, OBJ_1};
  const Database db0{obj1, 0};
  const Database dbFacet{obj1, 1};

  enum class Scenario { SET_ONLY, SET_THEN_RESCHEDULE, SET_THEN_CANCEL, SET_CANCEL_REUSE_SAME_TIME };
  const std::array<Scenario, 4> scenarios = {
    Scenario::SET_ONLY,
    Scenario::SET_THEN_RESCHEDULE,
    Scenario::SET_THEN_CANCEL,
    Scenario::SET_CANCEL_REUSE_SAME_TIME,
  };

  // Exhaust combinations of:
  // - alarm scenario (set / reschedule / cancel / cancel+set-same-time),
  // - hint publication timing (published before crash vs lost before crash, only in partner),
  // - which partner holds db0 (remote partner only, local successor-partner only, or both),
  // - whether a second takeover starts immediately after successor 1 opens term 2,
  // - whether a late hint write and a late hint delete from term 1 arrive after takeover.
  for (const auto scenario : scenarios) {
    for (const bool ownerPublishedHint : {false, true}) {
      for (const int partnerMode : {0, 1, 2}) {  // 0: remote only, 1: local partner only, 2: both partners
        for (const bool secondTakeoverImmediate : {false, true}) {
          for (const bool lateOldOwnerWriteAndDelete : {false, true}) {
            FakeHintStore store;
            store.setLatest(SHARD_A, 1);

            // Authoritative database state at the time owner 1 crashes.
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

            // Owner 1 is lost. Successor 1 takes term 2:
            // Collect answers from two partners (including local partner counted locally!).
            std::vector<Database> remotePartnerPage;
            std::vector<Database> localPartnerPage;
            if (partnerMode == 0 || partnerMode == 2) remotePartnerPage.push_back(db0);
            if (partnerMode == 1 || partnerMode == 2) localPartnerPage.push_back(db0);
            // Facet activity on another object must NOT create hints or open it.
            remotePartnerPage.push_back(Database{Object{NS_A, OBJ_COLD}, 1});
            localPartnerPage.push_back(dbFacet);

            // Successor 1 writes markDue hints BEFORE creating OPEN for term 2.
            bool term2Opened = false;
            auto runPartnerAnswer = [&](std::vector<Database> page) {
              KJ_REQUIRE(!term2Opened, "markDue must finish before OPEN");
              markDue(store, SHARD_A, t2, std::move(page)).wait(wait);
            };
            runPartnerAnswer(remotePartnerPage);
            runPartnerAnswer(localPartnerPage);
            store.setLatest(SHARD_A, 2);
            term2Opened = true;

            Term activeTerm = t2;
            if (secondTakeoverImmediate) {
              // Successor 1 stops right after OPEN before waking any database!
              // Successor 2 takes term 3 without any partner answers for term 2 (term 2 wrote no commits),
              // relying strictly on term 2's pre-OPEN hints already in the bucket!
              store.setLatest(SHARD_A, 3);
              activeTerm = t3;
            }

            // Late hint write and late hint delete from replaced owner 1 arrive now.
            if (lateOldOwnerWriteAndDelete) {
              const AlarmHint lateWrite{SHARD_A, OBJ_1, t1, 1, 500};
              publishHint(store, lateWrite).wait(wait);
              if (!oldOwnerHints.empty()) {
                // Earlier owner's delayed delete removes its own old hint (t1, 1, ...),
                // never touching successor's (t2, 0, 0) hint!
                store.remove(oldOwnerHints.front()).wait(wait);
              }
            }

            // Active owner runs wakeDue at t=500 (before 1000), t=1000, and t=3000.
            FakeAlarmSource activeOwner;
            activeOwner.ownedTerm = activeTerm;
            activeOwner.dbs[OBJ_1] = AuthoritativeDb{.commit = commit, .alarmDueUnixMs = dbAlarm, .cutReady = true};
            activeOwner.dbs[OBJ_COLD] = AuthoritativeDb{.commit = 0, .alarmDueUnixMs = std::nullopt, .cutReady = true};

            for (const uint64_t now : {500ull, 1000ull, 3000ull}) {
              activeOwner.nowUnixMs = now;
              wakeDue(store, activeOwner, SHARD_A, activeTerm, now).wait(wait);
            }

            // Verify authoritative outcome matches the database in every single interleaving!
            const auto& finalDb = activeOwner.dbs[OBJ_1];
            if (dbAlarm.has_value()) {
              KJ_REQUIRE(finalDb.firedCount == 1, "live alarm must fire exactly once");
              KJ_REQUIRE(finalDb.scheduledWakeUnixMs == *dbAlarm, "alarm must fire at authoritative DB time");
            } else {
              KJ_REQUIRE(finalDb.firedCount == 0, "cancelled alarm must never fire");
            }
            KJ_REQUIRE(store.hintsFor(SHARD_A, OBJ_1).empty(), "all obsolete hints cleaned after terminal state");
            KJ_REQUIRE(activeOwner.dbs[OBJ_COLD].opens == 0, "unrelated cold object must never be opened");
          }
        }
      }
    }
  }
}

class FakeTenantResolver final: public TenantResolver {
public:
  std::map<std::string, std::string> loaded;
  std::map<std::string, ResolvedNamespace> registrations;
  std::set<std::string> deleted;
  uint64_t bucketReads = 0;

  std::optional<std::string> loadedTenant(const std::string& ns) const override {
    const auto it = loaded.find(ns);
    return it == loaded.end() ? std::nullopt : std::optional<std::string>(it->second);
  }

  kj::Promise<std::optional<ResolvedNamespace>> resolveRegistration(std::string ns) override {
    ++bucketReads;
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

  kj::Promise<void> createLocator(AlarmLocator locator) override {
    objects.try_emplace(key(locator), "");
    co_return;
  }

  kj::Promise<ObjectListingPage> listLocators(std::string prefix, std::string continuation) override {
    std::vector<std::string> matching;
    for (const auto& [k, _] : objects) {
      if (k.starts_with(prefix)) matching.push_back(k);
    }
    const size_t start = continuation.empty() ? 0 : std::stoull(continuation);
    const size_t end = std::min(matching.size(), start + pageSize);
    ObjectListingPage page;
    page.dateUnixMs = 10000;
    for (size_t i = start; i < end; ++i) {
      page.objects.push_back(ListedObject{matching[i], 9000, "\"e\"", 0, 10000});
    }
    if (end < matching.size()) page.nextToken = std::to_string(end);
    co_return page;
  }

  kj::Promise<void> removeLocator(AlarmLocator locator) override {
    objects.erase(key(locator));
    co_return;
  }
};

void testColdTenantResolutionAndLocators(kj::WaitScope& wait) {
  // 1. Cold tenant resolution via namespace registration.
  {
    FakeTenantResolver resolver;
    resolver.loaded[NS_A] = "tenant-hot";
    resolver.registrations[NS_B] = ResolvedNamespace{"tenant-cold", 1024};

    const auto hot = resolveAlarmTenant(resolver, NS_A).wait(wait);
    KJ_REQUIRE(hot == "tenant-hot" && resolver.bucketReads == 0);

    const auto cold = resolveAlarmTenant(resolver, NS_B).wait(wait);
    KJ_REQUIRE(cold == "tenant-cold" && resolver.bucketReads == 1);

    resolver.deleted.insert(NS_B);
    const auto gone = resolveAlarmTenant(resolver, NS_B).wait(wait);
    KJ_REQUIRE(!gone.has_value(), "deleted namespace must resolve to nullopt");
  }

  // 2. alarm-wake/by-owner/ locators working with terms; discovery confers no ownership.
  {
    FakeLocatorStore locStore;
    FakeAlarmSource owner1;
    owner1.shard = SHARD_A;
    owner1.ownedTerm = Term{WRITE_GENERATION, 5};
    const std::string p1(32, '1');
    const std::string p2(32, '2');
    const std::string p3(32, '3');

    const AlarmLocator locDead{"node-1", 10, SHARD_A, 5, p1};
    const AlarmLocator locAlive{"node-2", 20, SHARD_B, 7, p2};
    const AlarmLocator locHigher{"node-3", 30, SHARD_A, 9, p3};

    KJ_REQUIRE(publishLocator(locStore, owner1, locDead).wait(wait));
    owner1.owner = false;
    KJ_REQUIRE(!publishLocator(locStore, owner1, AlarmLocator{"node-1", 10, SHARD_A, 5, p2}).wait(wait));

    // Insert living node's locator, a higher-term locator, and an unknown key under alarm-wake/by-owner/.
    locStore.createLocator(locAlive).wait(wait);
    locStore.createLocator(locHigher).wait(wait);
    locStore.objects[alarmWakePrefix() + "unknown/garbage"] = "";

    const auto lost = discoverLostOwnerLocators(locStore, [](const std::string& node, uint64_t epoch) {
      return (node == "node-2" && epoch == 20) || (node == "node-3" && epoch == 30);
    }).wait(wait);
    KJ_REQUIRE(lost.size() == 1 && lost[0] == locDead);

    // Discovery alone confers no ownership: owner2 holds term 6 (lower than locHigher=9),
    // retires only obsolete locDead (5 < 6), and never touches locHigher (9 >= 6) or locAlive (other shard).
    FakeAlarmSource owner2;
    owner2.shard = SHARD_A;
    owner2.ownedTerm = Term{WRITE_GENERATION, 6};
    retireObsoleteLocators(locStore, owner2, SHARD_A, owner2.ownedTerm, {locDead, locAlive, locHigher}).wait(wait);
    KJ_REQUIRE(!locStore.objects.contains(key(locDead)));
    KJ_REQUIRE(locStore.objects.contains(key(locAlive)));
    KJ_REQUIRE(locStore.objects.contains(key(locHigher)));
    KJ_REQUIRE(locStore.objects.contains(alarmWakePrefix() + "unknown/garbage"));
  }
}

// Minimal in-process S3 HTTP service for testing makeHintStore and makeLocatorStore
// through real coworkerd::ObjectStore HTTP calls.
class MiniS3Service final: public kj::HttpService {
public:
  std::map<std::string, std::string> objects;
  std::optional<std::string> return409OnceForKey;
  size_t putIfNoneMatchCount = 0;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::AsyncInputStream& requestBody,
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
          // Minimal percent-decoding for '/', '%2F', '%3A', etc.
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

    if (method == kj::HttpMethod::GET && objKey.empty()) {
      const auto prefix = queryParam("prefix");
      const auto startAfter = queryParam("start-after");
      const auto token = queryParam("continuation-token");
      std::vector<std::string> matched;
      for (const auto& [k, _] : objects) {
        if (!k.starts_with(prefix)) continue;
        if (!startAfter.empty() && !(k > startAfter)) continue;
        matched.push_back(k);
      }
      const size_t start = token.empty() ? 0 : std::stoull(token);
      const size_t pageMax = 2;
      const size_t end = std::min(matched.size(), start + pageMax);
      std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>";
      xml += "<IsTruncated>";
      xml += (end < matched.size() ? "true" : "false");
      xml += "</IsTruncated>";
      if (end < matched.size()) {
        xml += "<NextContinuationToken>" + std::to_string(end) + "</NextContinuationToken>";
      }
      for (size_t i = start; i < end; ++i) {
        xml += "<Contents><Key>" + matched[i] + "</Key>"
               "<LastModified>2026-12-13T11:59:00.000Z</LastModified>"
               "<ETag>\"abc\"</ETag><Size>" + std::to_string(objects.at(matched[i]).size()) +
               "</Size></Contents>";
      }
      xml += "</ListBucketResult>";
      co_await sendReply(200, "OK", std::move(xml));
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
      const bool ifNoneMatch = headers.get(ifNoneMatchHeader) != kj::none;
      KJ_REQUIRE(ifNoneMatch, "alarm hints and locators must never overwrite in place");
      ++putIfNoneMatchCount;
      if (return409OnceForKey && *return409OnceForKey == objKey) {
        return409OnceForKey.reset();
        co_await sendReply(409, "Conflict", "");
        co_return;
      }
      if (objects.contains(objKey)) {
        co_await sendReply(412, "Precondition Failed", "");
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
  kj::HttpHeaderId ifNoneMatchHeader = tableBuilder.add("If-None-Match");
  kj::Own<kj::HttpHeaderTable> tableOwned = tableBuilder.build();
  const kj::HttpHeaderTable& table = *tableOwned;
};

void testObjectStoreAdapters(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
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

  // Empty format body must be rejected.
  KJ_REQUIRE(throwsAny([&] { (void)makeHintStore(objectStore, ""); }));

  auto hintStore = makeHintStore(objectStore, FORMAT_BODY);
  const Term t2{WRITE_GENERATION, 2};
  const AlarmHint h1{SHARD_A, OBJ_1, t2, 1, 1000};
  const AlarmHint h2{SHARD_A, OBJ_1, t2, 2, 2000};
  const AlarmHint h3{SHARD_A, OBJ_2, t2, 1, 3000};

  // Create-if-absent: 200 on first create, 412 on duplicate (succeeds idempotently),
  // 409 when key already exists succeeds via probe, 409 when key stays absent fails.
  hintStore->createOnce(h1).wait(wait);
  hintStore->createOnce(h1).wait(wait);  // 412 -> OK
  KJ_REQUIRE(s3.objects.at(key(h1)) == FORMAT_BODY);

  s3.return409OnceForKey = key(h1);
  hintStore->createOnce(h1).wait(wait);  // 409 + exists == true -> OK

  s3.return409OnceForKey = key(h2);
  KJ_REQUIRE(throwsAny([&] { hintStore->createOnce(h2).wait(wait); }));  // 409 + exists == false -> fails
  hintStore->createOnce(h2).wait(wait);
  hintStore->createOnce(h3).wait(wait);

  // Multi-page listing via ObjectStore::listPage.
  auto p1 = hintStore->list(SHARD_A, "").wait(wait);
  KJ_REQUIRE(p1.objects.size() == 2 && !p1.nextToken.empty());
  auto p2 = hintStore->list(SHARD_A, p1.nextToken).wait(wait);
  KJ_REQUIRE(p2.objects.size() == 1 && p2.nextToken.empty());

  // latest() checks: missing own term -> false; own term + .start + .released -> true;
  // newer term (across pages) -> false; deleted namespace -> false.
  KJ_REQUIRE(!hintStore->latest(SHARD_A, t2).wait(wait));
  s3.objects[key(EpochKey{SHARD_A, 2, EpochKey::TERM})] = R"({"format":7})";
  s3.objects[key(EpochKey{SHARD_A, 2, EpochKey::START})] = R"({"format":7})";
  s3.objects[key(EpochKey{SHARD_A, 2, EpochKey::RELEASED})] = R"({"format":7})";
  KJ_REQUIRE(hintStore->latest(SHARD_A, t2).wait(wait));

  // Add newer term 3 (will appear on page 2 after .released and .start because pageMax=2!).
  s3.objects[key(EpochKey{SHARD_A, 3, EpochKey::TERM})] = R"({"format":7})";
  KJ_REQUIRE(!hintStore->latest(SHARD_A, t2).wait(wait));
  KJ_REQUIRE(hintStore->latest(SHARD_A, Term{WRITE_GENERATION, 3}).wait(wait));

  // Namespace deletion mark invalidates latest() even for the highest term!
  s3.objects[state::key(state::NamespaceKey{NS_A, true})] = R"({"format":7})";
  KJ_REQUIRE(!hintStore->latest(SHARD_A, Term{WRITE_GENERATION, 3}).wait(wait));

  // Remove hint.
  hintStore->remove(h2).wait(wait);
  KJ_REQUIRE(!s3.objects.contains(key(h2)));

  // LocatorStore adapter end-to-end.
  auto locStore = makeLocatorStore(objectStore);
  const AlarmLocator loc{"node-1", 5, SHARD_A, 3, std::string(32, 'a')};
  locStore->createLocator(loc).wait(wait);
  locStore->createLocator(loc).wait(wait);  // 412 -> OK
  auto locPage = locStore->listLocators(alarmWakePrefix(), "").wait(wait);
  KJ_REQUIRE(locPage.objects.size() == 1 && locPage.objects[0].key == key(loc));
  locStore->removeLocator(loc).wait(wait);
  KJ_REQUIRE(!s3.objects.contains(key(loc)));
}

// Per docs/durable-data-format.md §12 (#575): a repeated continuation token
// within a scan — including a multi-page cycle across empty pages — must stop
// immediately with a storage failure.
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
    else page.nextToken = "tok-a";  // 2-step cycle across empty pages
    co_return page;
  }
  kj::Promise<bool> latest(Shard, Term) override { co_return true; }
  kj::Promise<void> remove(AlarmHint) override { co_return; }
};

class CyclingLocatorStore final: public LocatorStore {
public:
  uint64_t listCalls = 0;

  kj::Promise<void> createLocator(AlarmLocator) override { co_return; }
  kj::Promise<ObjectListingPage> listLocators(std::string, std::string continuation) override {
    ++listCalls;
    KJ_REQUIRE(listCalls <= 4, "cycle detection failed to stop locator scan");
    ObjectListingPage page;
    if (continuation.empty()) page.nextToken = "loc-a";
    else if (continuation == "loc-a") page.nextToken = "loc-b";
    else page.nextToken = "loc-a";
    co_return page;
  }
  kj::Promise<void> removeLocator(AlarmLocator) override { co_return; }
};

void testContinuationTokenCycleDetection(kj::WaitScope& wait) {
  const Term t1{WRITE_GENERATION, 1};
  FakeAlarmSource source;
  source.ownedTerm = t1;
  source.dbs[OBJ_1] = AuthoritativeDb{.commit = 1, .alarmDueUnixMs = std::nullopt, .cutReady = true};

  {
    CyclingHintStore cyclic;
    KJ_REQUIRE(throwsAny([&] { wakeDue(cyclic, source, SHARD_A, t1, 1000).wait(wait); }));
    KJ_REQUIRE(cyclic.listCalls == 3);
  }
  {
    CyclingHintStore cyclic;
    KJ_REQUIRE(throwsAny([&] {
      reconcileHints(cyclic, source, SHARD_A, Object{NS_A, OBJ_1}, t1, AlarmState{1, std::nullopt}).wait(wait);
    }));
    KJ_REQUIRE(cyclic.listCalls == 3);
  }
  {
    CyclingLocatorStore cyclic;
    KJ_REQUIRE(throwsAny([&] {
      (void)discoverLostOwnerLocators(cyclic, [](const std::string&, uint64_t) { return false; }).wait(wait);
    }));
    KJ_REQUIRE(cyclic.listCalls == 3);
  }
}

}  // namespace
}  // namespace coworkerd::data

int main() {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  coworkerd::data::testHintFormattingAndUnknownSkipping(wait);
  coworkerd::data::testEarliestDueAcrossPagesAndColdObjects(wait);
  coworkerd::data::testMarkDueTakeoverBoundedAndSkipsFacets(wait);
  coworkerd::data::testReconcileOrderingAndSafetyRaces(wait);
  coworkerd::data::testSnapshotAndMergedLogPreUpload(wait);
  coworkerd::data::testCancelReconcileTakeoverAndReplacement(wait);
  coworkerd::data::testExhaustiveInterleavings(wait);
  coworkerd::data::testColdTenantResolutionAndLocators(wait);
  coworkerd::data::testObjectStoreAdapters(io);
  coworkerd::data::testContinuationTokenCycleDetection(wait);
  return 0;
}
