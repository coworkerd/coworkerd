#include "namespace-owner.h"

#include "../alarm-schedule.h"
#include "../durable-shards.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <thread>
#include <iostream>
#include <stdexcept>
#include <vector>

namespace coworkerd::catalog {
struct NamespaceDispatchTest {
  static uint64_t builds(const NamespaceDispatch& dispatch) { return dispatch.bindingBuilds; }
};

namespace {
using Registration = state::NamespaceRegistration;
const std::string id(64, 'd'), other(64, 'a');
const data::Object object{id, std::string(64, 'e')};
const data::Shard shard{id, data::shardOf(object.objectId, 1024)};
const data::Term term{3};
bool yes() { return true; }

kj::Promise<OwnerLookup> adopt(NamespaceDispatch& dispatch, data::Shard shard, data::Term term,
    std::function<bool()> eligible) {
  return dispatch.adopt(shard, term, dispatch.beginGrant(shard, term), std::move(eligible));
}

void check(bool condition, const char* failure) {
  if (!condition) throw std::runtime_error(failure);
}

bool error(const OwnerLookup& result, LookupError expected) {
  auto value = std::get_if<LookupError>(&result);
  return value && *value == expected;
}

NamespaceOwner owner(OwnerLookup result) {
  check(std::holds_alternative<NamespaceOwner>(result), "expected a namespace owner");
  return std::get<NamespaceOwner>(std::move(result));
}

// Suspend after capturing an answer, so resuming reads can actually be stale.
struct Gate {
  ~Gate() noexcept = default;
  unsigned calls = 0, pauseAt = 0;
  kj::Own<kj::PromiseFulfiller<void>> pending;
  kj::Promise<void> step() {
    if (++calls == pauseAt) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      pending = kj::mv(pair.fulfiller);
      co_await pair.promise;
    }
  }
  void resume() {
    check(pending.get() != nullptr, "expected an outstanding read");
    auto saved = kj::mv(pending);
    saved->fulfill();
  }
};

struct Reader final: state::NamespaceReader {
  std::optional<Registration> record = Registration{id, "blue", Registration::CLASS, 1024, 10};
  bool marked = false, unavailable = false, markUnavailable = false, failReply = false;
  Gate records, marks;
  unsigned failMark = 0;
  kj::Promise<std::optional<Registration>> registration(std::string key) override {
    check(key == id, "unrelated registration read");
    if (unavailable) failStorage("registration unavailable");
    auto snapshot = record;
    co_await records.step();
    if (failReply) failStorage("registration response lost");
    co_return snapshot;
  }
  kj::Promise<bool> deleted(std::string key) override {
    check(key == id, "unrelated mark read");
    if (markUnavailable || marks.calls + 1 == failMark) failStorage("mark unavailable");
    auto snapshot = marked;
    co_await marks.step();
    if (failReply) failStorage("mark response lost");
    co_return snapshot;
  }
};

std::shared_ptr<LoadedTenant> view(std::string name = "Count", uint64_t revision = 1,
    std::string ns = id, std::string declared = "", std::string worker = "work", bool assetsOnly = false) {
  auto tenant = std::make_shared<LoadedTenant>();
  auto& m = tenant->manifest;
  m.tenantId = "blue";
  m.status = "active";
  m.revision = revision;
  m.computation = {};
  m.computation[0] = revision;
  auto& w = m.workers["work"];
  w.namespaces[name] = {ns, 1, "active", 1024};
  VersionDefinition v;
  v.versionId = "v" + std::to_string(revision);
  v.compatibilityDate = "2025-01-01";
  v.mainModule = assetsOnly ? "" : "entry.js";
  v.assets = assetsOnly;
  v.contentHash = std::string(64, 'f');
  v.declaredClasses = {declared.empty() ? name : declared};
  auto def = state::definition(m.tenantId, worker, v);
  w.versions[v.versionId] = {def.key.hash, revision};
  w.active = ManifestPointer{v.versionId, def.key.hash, {}};
  tenant->content = std::make_shared<const std::vector<state::CodeObject>>(
      std::vector<state::CodeObject>{std::move(def)});
  return tenant;
}

struct Catalog final: TenantAccess {
  Tenant current = view();
  std::optional<LookupError> failure;
  Gate loads;
  bool resident = false, evictAtPin = false;
  unsigned unrelated = 0;
  int pins = 0;
  kj::Promise<Lookup> byId(std::string key) override {
    if (key != "blue") {
      ++unrelated;
      co_return LookupError::NOT_FOUND;
    }
    Lookup answer = failure ? Lookup(*failure) : Lookup(current);
    co_await loads.step();
    if (std::holds_alternative<Tenant>(answer)) resident = true;
    co_return answer;
  }
  bool isCurrent(const Tenant& tenant) const override {
    return resident && tenant && tenant == current;
  }
  void pin(const Tenant& tenant) override {
    KJ_REQUIRE(resident && !evictAtPin && tenant->manifest.tenantId == "blue");
    ++pins;
  }
  void unpin(std::string tenant) override {
    check(tenant == "blue", "foreign unpin");
    --pins;
  }
};

struct Fixture {
  Reader reader;
  Catalog catalog;
  data::NamespaceRevocations revoked;
  data::NamespaceRevocations::Proof observation = revoked.watch(id);
  NamespaceDispatch dispatch{reader, catalog, revoked};
};

void cold(kj::WaitScope& wait) {
  Fixture f;
  check(!f.catalog.resident, "ordinary catalog starts empty");
  auto tenant = data::resolveAlarmTenant(f.dispatch, id).wait(wait);
  check(tenant == "blue" && f.catalog.resident, "cold alarm discovery must load by registration");
  auto resolved = owner(namespaceOwner(f.reader, f.catalog, id).wait(wait));
  check(resolved.tenant == f.catalog.current && resolved.worker == "blue/work" &&
      resolved.classOrDatabase == "Count" && !resolved.database() && resolved.active() &&
      resolved.registration == *f.reader.record, "resolve exact Worker and class");
  check(resolved.version && resolved.version->workerId == "blue/work" && resolved.version->versionId == "v1" &&
      resolved.version->definitionHash == f.catalog.current->manifest.workers.at("work").active->definitionHash,
      "preserve the selected definition pin");
  check(f.catalog.unrelated == 0 && f.catalog.pins == 0, "no tenant scan, fallback or speculative pin");
  check(f.reader.marks.calls && f.reader.records.calls, "read both registration and mark");
  auto reads = f.reader.records.calls;
  check(error(f.dispatch.resolve("bad").wait(wait), LookupError::NOT_FOUND) && f.reader.records.calls == reads,
      "invalid namespace must not reach storage");
  f.catalog.current = view("Count", 2, other);
  check(error(f.dispatch.resolve(id).wait(wait), LookupError::NOT_FOUND) &&
      !data::resolveAlarmTenant(f.dispatch, id).wait(wait), "a reused name cannot revive the old id");
  auto orphan = view();
  orphan->manifest.workers.clear();
  f.catalog.current = orphan;
  check(error(f.dispatch.resolve(id).wait(wait), LookupError::NOT_FOUND), "registration alone is not ownership");
  orphan = view();
  orphan->manifest.status = "deleting";
  f.catalog.current = orphan;
  check(error(f.dispatch.resolve(id).wait(wait), LookupError::NOT_FOUND), "deleting tenant");
}

// A node without a shard of the namespace sends requests to its owner. It
// reads the registration once. Afterwards only the manifest in memory, a
// deletion or a lost notice changes the answer, and no lookup waits for the
// store while it does not answer.
void kept(kj::WaitScope& wait) {
  Fixture f;
  auto& d = f.dispatch;
  owner(d.resolve(id).wait(wait));
  auto reads = [&] { return f.reader.records.calls + f.reader.marks.calls; };
  auto before = reads();
  f.reader.unavailable = f.reader.markUnavailable = true;
  auto again = d.resolve(id);
  check(again.poll(wait), "a kept registration waited");
  check(owner(again.wait(wait)).registration == *f.reader.record && reads() == before, "a kept registration read the store");
  // A rename and a deletion in a new manifest count at once, without the store.
  f.catalog.current = view("Next", 2);
  check(owner(d.resolve(id).wait(wait)).classOrDatabase == "Next" && reads() == before, "kept a stale binding");
  auto deleting = view("Next", 3);
  deleting->manifest.workers.at("work").namespaces.at("Next").status = "deleting";
  f.catalog.current = deleting;
  check(error(d.resolve(id).wait(wait), LookupError::NOT_FOUND) && reads() == before, "used a namespace that is being deleted");
  // What the manifest no longer lists is not kept either.
  check(error(d.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), "kept an unlisted registration");
  f.reader.unavailable = f.reader.markUnavailable = false;
  f.catalog.current = view("Next", 4);

  // The check of an owner or a partner never uses it.
  owner(d.resolve(id).wait(wait));
  before = reads();
  owner(namespaceOwner(d.checkedReader(), f.catalog, id).wait(wait));
  check(reads() > before, "an ownership check used the kept registration");

  // A lost notice may have named a deletion.
  owner(d.resolve(id).wait(wait));
  f.reader.marked = true;
  before = reads();
  owner(d.resolve(id).wait(wait));
  check(reads() == before, "read before the notice was lost");
  f.revoked.watch(id);
  d.forgetKept();
  check(std::holds_alternative<NamespaceDeleted>(d.resolve(id).wait(wait)) && reads() > before,
      "a lost notice left a deleted namespace usable");

  // A notice ends it in the same turn, also under a lookup that has begun, and it does not come back.
  Fixture g;
  owner(g.dispatch.resolve(id).wait(wait));
  g.catalog.loads.pauseAt = g.catalog.loads.calls + 1;
  auto pending = g.dispatch.resolve(id);
  check(!pending.poll(wait), "pause a lookup of a kept registration");
  g.reader.marked = true;
  g.dispatch.noticeDeletion(id);
  g.catalog.loads.resume();
  check(std::holds_alternative<NamespaceDeleted>(pending.wait(wait)) &&
      std::holds_alternative<NamespaceDeleted>(g.dispatch.resolve(id).wait(wait)), "a deleted namespace came back");
  g.observation = nullptr;
  check(std::holds_alternative<NamespaceDeleted>(g.dispatch.resolve(id).wait(wait)), "forgot the deletion with its watcher");

  // It outlives the shards of this node.
  Fixture h;
  owner(adopt(h.dispatch, shard, term, yes).wait(wait));
  h.dispatch.release(shard, term);
  check(!h.catalog.pins, "a kept registration pinned the tenant");
  h.reader.unavailable = true;
  owner(h.dispatch.resolve(id).wait(wait));
}

void reuseBinding(kj::WaitScope& wait) {
  Fixture f;
  auto& d = f.dispatch;
  auto builds = [&] { return NamespaceDispatchTest::builds(d); };
  auto pin = owner(d.resolve(id).wait(wait)).version;
  auto before = f.catalog.loads.calls;
  for (unsigned i = 0; i < 4; ++i) {
    auto next = owner(d.resolve(id).wait(wait));
    check(next.tenant == f.catalog.current && next.worker == "blue/work" &&
        next.classOrDatabase == "Count" && next.version == pin, "changed the cached binding");
  }
  check(builds() == 1 && f.catalog.loads.calls == before + 4, "rebuild once, check the catalog on every use");

  // A second publication can have the same revision and computation.
  // Its bytes still need their own validation, even with the old view live.
  auto old = f.catalog.current;
  f.catalog.current = view("Count", 1, id, "Count", "foreign");
  check(error(d.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), "trusted a different publication");
  std::weak_ptr<const LoadedTenant> retired = old;
  old.reset();
  check(retired.expired(), "kept the retired tenant alive");
  f.catalog.current.reset();
  check(error(d.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), "expired binding matched a null view");
  f.catalog.current = view();
  check(owner(d.resolve(id).wait(wait)).version == pin && builds() == 2, "failed to bind a new publication");
  check(owner(d.resolve(id).wait(wait)).tenant == f.catalog.current && builds() == 2, "rebuilt after recheck");
}

// The table has a limit, and the one that was used least recently goes first.
void keptLimit(kj::WaitScope& wait) {
  struct Any final: state::NamespaceReader {
    unsigned calls = 0;
    kj::Promise<std::optional<Registration>> registration(std::string key) override {
      ++calls;
      co_return Registration{key, "blue", Registration::CLASS, 1024, 10};
    }
    kj::Promise<bool> deleted(std::string) override { co_return false; }
  } reader;
  Catalog catalog;
  data::NamespaceRevocations revoked;
  NamespaceDispatch d(reader, catalog, revoked);
  auto name = [](unsigned i) {
    auto digits = std::to_string(i);
    return std::string(64 - digits.size(), '0') + digits;
  };
  auto use = [&](unsigned i) {
    catalog.current = view("Count", 1, name(i));
    auto before = reader.calls;
    owner(d.resolve(name(i)).wait(wait));
    return reader.calls != before;
  };
  constexpr unsigned LIMIT = 16384;
  for (unsigned i = 0; i < LIMIT; ++i) check(use(i), "never read");
  check(!use(0) && !use(LIMIT - 1), "evicted below the limit");
  check(use(LIMIT) && !use(0) && use(1), "did not evict the least recently used");
}

void malformed(kj::WaitScope& wait) {
  for (auto bad : {Registration{other, "blue", Registration::CLASS, 1024, 10},
                   Registration{id, "../", Registration::CLASS, 1024, 10},
                   Registration{id, "blue", Registration::CLASS, 1, 10}}) {
    Fixture f;
    f.reader.record = bad;
    check(error(f.dispatch.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE) &&
        !f.catalog.loads.calls && !f.catalog.unrelated, "bad registration must not choose a tenant");
  }
  auto reject = [&](auto change, const char* why) {
    Fixture f;
    auto t = view();
    change(*t);
    f.catalog.current = t;
    check(error(f.dispatch.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), why);
  };
  reject([](auto& t) { t.manifest.tenantId = "red"; }, "foreign manifest");
  reject([](auto& t) { t.manifest.workers.at("work").namespaces.at("Count").shards = 1; }, "wrong count");
  reject([](auto& t) { t.manifest.workers.at("work").namespaces["Twin"] = {id, 1}; }, "ambiguous id");
  reject([](auto& t) { t.manifest.workers.at("work").active->definitionHash = other; }, "unbound pin");
  reject([](auto& t) { t.content.reset(); }, "missing closure");
  reject([](auto& t) {
    auto broken = std::make_shared<std::vector<state::CodeObject>>(*t.content);
    broken->front().bytes += "x";
    t.content = broken;
  }, "wrong definition bytes");
  Fixture f;
  f.catalog.current = view("Count", 1, id, "Count", "foreign");
  check(error(f.dispatch.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), "definition from another Worker");
  f.reader.record->kind = Registration::DATABASE;
  f.catalog.current = view();
  check(error(f.dispatch.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), "wrong kind");
}

void unavailable(kj::WaitScope& wait) {
  Fixture f;
  using Status = AlarmNamespace::Status;
  f.reader.unavailable = true;
  check(alarmNamespace(f.dispatch.resolve(id).wait(wait)).status == Status::UNKNOWN, "alarm waits on outage");
  check(error(f.dispatch.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), "registration outage");
  f.reader.unavailable = false;
  f.reader.markUnavailable = true;
  check(error(f.dispatch.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), "mark outage");
  bool failed = false;
  try {
    data::resolveAlarmTenant(f.dispatch, id).wait(wait);
  } catch (const kj::Exception&) {
    failed = true;
  }
  check(failed, "cold discovery propagates unavailable storage");
  f.reader.markUnavailable = false;
  for (auto e : {LookupError::MISS_LIMIT, LookupError::CACHE_FULL, LookupError::STORAGE_UNAVAILABLE,
                 LookupError::NOT_FOUND}) {
    f.catalog.failure = e;
    check(error(f.dispatch.resolve(id).wait(wait), e), "catalog outcome preserved");
    check(alarmNamespace(f.dispatch.resolve(id).wait(wait)).status == Status::UNKNOWN, "unresolved alarm waits");
    check(!f.revoked.isNamespaceDeleted(id), "outage must not retire an alarm");
    f.catalog.failure.reset();
    check(data::resolveAlarmTenant(f.dispatch, id).wait(wait) == "blue", "retry discovery");
  }
  f.dispatch.forgetKept();
  f.reader.record.reset();
  check(error(f.dispatch.resolve(id).wait(wait), LookupError::NOT_FOUND), "cold miss is unresolved");
  f.reader.marked = true;
  check(std::holds_alternative<NamespaceDeleted>(f.dispatch.resolve(id).wait(wait)), "mark without registration");
  check(alarmNamespace(f.dispatch.resolve(id).wait(wait)).status == Status::DELETED, "drop only deleted alarms");
  f.reader.unavailable = true;
  check(std::holds_alternative<NamespaceDeleted>(f.dispatch.resolve(id).wait(wait)), "observed deletion is final");
}

void admissions(kj::WaitScope& wait) {
  Fixture f;
  auto& d = f.dispatch;
  auto current = owner(d.resolve(id).wait(wait));
  check(!d.alarm(current, shard, term, object, "blue"), "no dispatch before OPEN");
  auto adopted = owner(adopt(d, shard, term, yes).wait(wait));
  auto pin = *adopted.version;
  auto target = adopted.deployment();
  check(f.catalog.pins == 1 && target.active() && target.tenant == "blue" && target.className == "Count" &&
      target.workerId == "blue/work" && !target.isDatabase(), "adoption pins a live tenant");
  check(d.alarm(adopted, shard, term, object, "blue") && d.socket(adopted, shard, term, object, "blue", pin) &&
      d.forwarded(adopted, shard, term, object, target, &pin), "admit checked local events");
  check(!d.alarm(adopted, shard, term, object, "red"), "foreign alarm tenant");
  check(!d.socket(adopted, shard, term, object, "red", pin), "foreign socket tenant");
  check(!d.alarm(adopted, shard, term, {other, object.objectId}, "blue") &&
      !d.alarm(adopted, shard, term, {id, "bad"}, "blue"), "wrong object identity");
  check(!d.alarm(adopted, shard, 4, object, "blue") && !d.alarm(adopted, shard, 2, object, "blue"),
      "wrong term");
  for (auto member : {&decltype(target)::tenant, &decltype(target)::workerId, &decltype(target)::className,
                      &decltype(target)::database, &decltype(target)::status}) {
    auto wrong = target;
    wrong.*member = "red";
    check(!d.forwarded(adopted, shard, term, object, wrong, &pin), "substituted forward target");
  }
  auto wrong = target;
  wrong.shards = 1;
  check(!d.forwarded(adopted, shard, term, object, wrong, &pin), "wrong shard count");
  auto changed = pin;
  changed.definitionHash = other;
  check(!d.forwarded(adopted, shard, term, object, target, &changed) &&
      !d.socket(adopted, shard, term, object, "blue", changed), "do not replace a supplied pin");
  auto reads = f.reader.records.calls;
  f.reader.unavailable = true;
  check(data::resolveAlarmTenant(d, id).wait(wait) == "blue" &&
      d.alarm(owner(d.resolve(id).wait(wait)), shard, term, object, "blue") && f.reader.records.calls == reads,
      "pinned ownership continues during bucket outage");
  check(error(adopt(d, shard, 101, yes).wait(wait), LookupError::STORAGE_UNAVAILABLE),
      "a pin cannot authorize a new term during outage");
  f.reader.unavailable = false;
  auto wrongTenant = view();
  wrongTenant->manifest.tenantId = "red";
  f.catalog.current = wrongTenant;
  check(error(d.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE),
      "pinned registration cannot authorize a foreign manifest");
  auto next = view("Next", 2);
  f.catalog.current = next;
  auto fresh = owner(d.resolve(id).wait(wait));
  check(fresh.classOrDatabase == "Next" && fresh.version != pin && adopted.tenant != fresh.tenant &&
      adopted.version == pin && adopted.tenant->manifest.revision == 1, "in-flight request keeps its version");
  check(!d.forwarded(fresh, shard, term, object, target, nullptr) &&
      !d.socket(fresh, shard, term, object, "blue", pin), "late event cannot use old name or pin");
  check(d.forwarded(fresh, shard, term, object, fresh.deployment(), &*fresh.version), "dispatch renamed class");
  check(!d.alarm(adopted, shard, term, object, "blue") &&
      !d.socket(adopted, shard, term, object, "blue", pin), "previously selected view is stale after rename");
  f.catalog.loads.pauseAt = f.catalog.loads.calls + 1;
  auto pending = d.resolve(id);
  check(!pending.poll(wait), "suspend a pre-deletion event");
  auto deleting = view("Next", 3);
  deleting->manifest.workers.at("work").namespaces.at("Next").status = "deleting";
  f.catalog.current = deleting;
  check(error(d.resolve(id).wait(wait), LookupError::NOT_FOUND) && !d.loadedTenant(id) &&
      !d.alarm(fresh, shard, term, object, "blue"), "stop on a deleting manifest before the mark");
  f.catalog.loads.resume();
  check(!std::holds_alternative<NamespaceOwner>(pending.wait(wait)) &&
      !d.alarm(fresh, shard, term, object, "blue"), "old reply cannot undo deleting revision");
}

void ownership(kj::WaitScope& wait) {
  Reader reader;
  Catalog catalog;
  data::NamespaceRevocations revoked;
  {
    NamespaceDispatch d(reader, catalog, revoked);
    catalog.evictAtPin = true;
    check(error(adopt(d, shard, term, yes).wait(wait), LookupError::STORAGE_UNAVAILABLE) && !catalog.pins,
        "eviction before pin");
    catalog.evictAtPin = false;
    auto wrong = data::Shard{id, (shard.number + 1) % 1024};
    auto first = owner(adopt(d, shard, term, yes).wait(wait));
    owner(adopt(d, shard, term, yes).wait(wait));
    check(catalog.pins == 1, "repeat OPEN does not double pin");
    owner(adopt(d, wrong, term, yes).wait(wait));
    check(catalog.pins == 1 && !d.alarm(first, wrong, term, object, "blue"), "wrong but also held shard");
    check(!first.owns({id, 1024}) && !first.owns({other, 0}), "invalid shard");
    data::Term replacement{101};
    owner(adopt(d, shard, replacement, yes).wait(wait));
    check(error(adopt(d, shard, term, yes).wait(wait), LookupError::NOT_FOUND), "late earlier grant");
    d.release(shard, term);
    check(catalog.pins == 1 && d.alarm(first, shard, replacement, object, "blue"), "late release of old term");
    auto delayed = d.beginGrant(wrong, term);
    d.release(wrong, term);
    d.release(wrong, term);
    check(catalog.pins == 1 && error(d.adopt(wrong, term, delayed, yes).wait(wait), LookupError::NOT_FOUND),
        "released grant cannot return");
    revoked.revokeTerm(shard, replacement);
    check(!d.alarm(first, shard, replacement, object, "blue") &&
        !d.socket(first, shard, replacement, object, "blue", *first.version), "lost authority before delivery");
  }
  check(!catalog.pins, "unpin remaining shard on shutdown");
}

void grantLifetime(kj::WaitScope& wait) {
  Reader reader;
  Catalog catalog;
  data::NamespaceRevocations registry, foreign;
  NamespaceDispatch dispatch(reader, catalog, registry);
  check(kj::runCatchingExceptions([&] { NamespaceDispatch duplicate(reader, catalog, registry); }) != kj::none,
      "second holder replaced the observer");
  for (auto proof: {NamespaceDispatch::Proof{}, foreign.begin(shard, term), registry.begin(shard, 4),
           registry.begin({other, shard.number}, term)}) {
    check(error(dispatch.adopt(shard, term, proof, yes).wait(wait), LookupError::NOT_FOUND) && !catalog.pins,
        "missing or unrelated proof granted ownership");
  }

  auto late = dispatch.beginGrant(shard, term);
  owner(adopt(dispatch, shard, term, yes).wait(wait));
  reader.records.pauseAt = reader.records.calls + 1;
  auto pending = dispatch.adopt(shard, term, late, yes);
  check(!pending.poll(wait), "grant did not pause");
  dispatch.release(shard, term);
  check(!catalog.pins && !registry.isRevoked(shard, term) && !registry.valid(late, shard, term),
      "release must cancel the proof independently of the term index");
  for (uint64_t i = 1; i <= 1024; ++i) {
    auto name = std::to_string(i);
    data::Shard next{name, 0};
    auto temporary = registry.begin(next, i);
    registry.revokeTerm(next, i);
    auto released = registry.begin(shard, 100 + i);
    registry.revokeTerm(shard, 100 + i);
    dispatch.noticeDeletion(name);
    check(!registry.valid(temporary, next, i) && !registry.valid(released, shard, 100 + i) &&
        registry.tracked() == 2, "unbounded registry");
  }
  auto fresh = dispatch.beginGrant(shard, term);
  reader.records.resume();
  check(error(pending.wait(wait), LookupError::NOT_FOUND) &&
      error(dispatch.adopt(shard, term, late, yes).wait(wait), LookupError::NOT_FOUND) &&
      registry.valid(fresh, shard, term) && !catalog.pins, "retired grant returned on an unconditional callback");
  late.reset();
  check(registry.valid(fresh, shard, term), "old proof erased the new term");
  dispatch.noticeDeletion(id);
  check(!registry.valid(fresh, shard, term), "deletion left a candidate eligible");
  fresh.reset();
  check(!registry.tracked(), "last cancelled proof left history");
}

void logObservation() {
  data::NamespaceRevocations registry;
  auto proof = registry.hold(shard, term);
  std::atomic<bool> ready = false, done = false;
  bool observed = false;
  std::thread log([&] {
    auto lease = registry.watch(id);
    ready = true;
    do {
      auto concurrent = registry.watch(id);
      (void)registry.isRevoked(shard, term);
    } while (!done);
    observed = registry.isNamespaceDeleted(id) && !registry.valid(proof, shard, term);
  });
  while (!ready) std::this_thread::yield();
  registry.revokeNamespaceDeleted(id);
  done = true;
  log.join();
  proof.reset();
  check(observed && !registry.tracked(), "LOG lost the deletion or retained the observation");
}

void paused(kj::WaitScope& wait) {
  using Status = AlarmNamespace::Status;
  for (bool active : {false, true}) {
    Fixture f;
    auto paused = view("Count", 1, id, "Different");
    if (!active) paused->manifest.workers.at("work").active.reset();
    f.catalog.current = paused;
    auto result = adopt(f.dispatch, shard, term, yes).wait(wait);
    auto ns = alarmNamespace(result);
    auto p = owner(result);
    check(ns.status == Status::PAUSED && ns.tenant == "blue" && !p.active() && !p.deployment().active(),
        "retain alarm while paused");
    check(!f.dispatch.alarm(p, shard, term, object, "blue") &&
        !f.dispatch.forwarded(p, shard, term, object, p.deployment(), nullptr), "paused cannot execute");
    f.catalog.current = view("Count", 2);
    result = f.dispatch.resolve(id).wait(wait);
    check(alarmNamespace(result).status == Status::ACTIVE &&
        f.dispatch.alarm(owner(result), shard, term, object, "blue"), "resume waiting alarm");
  }
}

void database(kj::WaitScope& wait) {
  Fixture f;
  auto t = view();
  t->manifest.workers.clear();
  auto& db = t->manifest.databases["items"];
  db = {{id, 1, "active", 1024}, {}};
  f.catalog.current = t;
  auto& d = f.dispatch;
  check(error(d.resolve(id).wait(wait), LookupError::STORAGE_UNAVAILABLE), "class registration for database");
  f.reader.record->kind = Registration::DATABASE;
  auto key = data::Object{id, durableObjectIdFromName(id, DATABASE_OBJECT_NAME)};
  auto dbShard = data::Shard{id, data::shardOf(key.objectId, 1024)};
  auto wrong = data::Shard{id, (dbShard.number + 1) % 1024};
  check(error(adopt(d, wrong, term, yes).wait(wait), LookupError::NOT_FOUND), "wrong database shard");
  auto root = owner(adopt(d, dbShard, term, yes).wait(wait));
  auto builds = NamespaceDispatchTest::builds(d);
  auto again = owner(d.resolve(id).wait(wait));
  check(again.database() && again.classOrDatabase == "items" && !again.version &&
      NamespaceDispatchTest::builds(d) == builds, "rebuilt the database binding");
  auto target = root.deployment();
  check(root.database() && root.active() && root.classOrDatabase == "items" && target.database == "items" &&
      target.tenant == "blue" && target.workerId == "blue/__databases" && target.className == DATABASE_CLASS_NAME &&
      target.platformClass == PlatformClassRef{"coworkerd:platform", "SqlDatabase"}, "D1 platform and accounting");
  check(d.forwarded(root, dbShard, term, key, target, nullptr), "active D1 forward");
  target.platformClass.reset();
  check(d.forwarded(root, dbShard, term, key, target, nullptr), "derive platform on receiver");
  auto fake = key;
  fake.objectId.back() = fake.objectId.back() == 'a' ? 'b' : 'a';
  check(!d.forwarded(root, dbShard, term, fake, target, nullptr), "another object on the database shard");
  check(!d.socket(root, dbShard, term, key, "blue", VersionPin{}), "database socket");
  target.platformClass = PlatformClassRef{"other", "SqlDatabase"};
  check(!d.forwarded(root, dbShard, term, key, target, nullptr), "forged D1 platform");
  target = root.deployment();
  target.database = "other";
  check(!d.forwarded(root, dbShard, term, key, target, nullptr), "wrong database name");
  d.release(dbShard, term);
  check(!f.catalog.pins, "last release unpins the namespace");
  db.status = "restoring";
  db.restore.emplace();
  check(error(adopt(d, dbShard, 4, yes).wait(wait), LookupError::NOT_FOUND) && !f.catalog.pins,
      "inactive restore cannot take over");
  db.status = "active";
  check(error(d.resolve(id).wait(wait), LookupError::NOT_FOUND), "pending restore intent cannot execute");
  db.status = "deleting";
  db.restore.reset();
  check(error(d.resolve(id).wait(wait), LookupError::NOT_FOUND), "deleting database");
}

void acquisition(kj::WaitScope& wait) {
  Fixture f;
  auto& d = f.dispatch;
  int attempts = 0;
  auto create = [&]() -> kj::Promise<bool> {
    ++attempts;
    co_return true;
  };
  check(!d.createTerm(shard, "red", create).wait(wait) && !attempts, "no term for a foreign tenant");
  check(!d.createTerm({id, 1024}, "blue", create).wait(wait) && !attempts, "no term for invalid shard");
  f.catalog.current = view("Count", 2, other);
  check(!d.createTerm(shard, "blue", create).wait(wait) && !attempts, "no term for orphan");
  f.catalog.current = view();
  check(d.createTerm(shard, "blue", create).wait(wait) && attempts == 1 && !f.catalog.pins, "term is not OPEN");
  Fixture cancelled;
  check(!cancelled.dispatch.createTerm(shard, "blue", [&]() -> kj::Promise<bool> {
    // Exercise the shared reader's own cancellation, independently
    // of the final node-wide revocation check.
    cancelled.dispatch.checkedReader().noticeDeletion(id);
    co_return true;
  }).wait(wait), "reader notice while the conditional create is in flight");
  check(!d.createTerm(shard, "blue", []() -> kj::Promise<bool> { co_return false; }).wait(wait),
      "lost conditional term create");
  check(!d.createTerm(shard, "blue", [&]() -> kj::Promise<bool> {
    f.catalog.current = view("Count", 2, other);
    co_return true;
  }).wait(wait), "lost mapping while acquiring");
  f.catalog.current = view();
  check(!d.createTerm(shard, "blue", [&]() -> kj::Promise<bool> {
    f.reader.marked = true;
    co_return true;
  }).wait(wait), "mark during create prevents OPEN");
  check(!d.createTerm(shard, "blue", create).wait(wait) && attempts == 1, "no term after deletion");
  check(std::holds_alternative<NamespaceDeleted>(adopt(d, shard, term, yes).wait(wait)) && !f.catalog.pins,
      "delayed OPEN is not a grant");

  Fixture g;
  g.reader.marked = true;
  check(!g.dispatch.createTerm(shard, "blue", create).wait(wait) &&
      !g.catalog.loads.calls && attempts == 1, "mark before create prevents tenant load");
  Fixture local;
  auto& grant = local.dispatch;
  check(error(adopt(grant, shard, term, [] { return false; }).wait(wait), LookupError::NOT_FOUND),
      "lease expired at local grant");
  check(error(adopt(grant, shard, 0, yes).wait(wait), LookupError::NOT_FOUND) &&
      error(adopt(grant, shard, 0, yes).wait(wait), LookupError::NOT_FOUND), "invalid term");
  adopt(grant, shard, term, [&] {
    grant.noticeDeletion(id);
    return true;
  }).wait(wait);
  check(!local.catalog.pins, "synchronous deletion at local grant");
}

void markDuringTerm(kj::WaitScope& wait) {
  Fixture f;
  auto& d = f.dispatch;
  bool queued = false;
  d.onDeletion = [&](const std::string& name) {
    check(name == id && !f.catalog.pins && f.revoked.isNamespaceDeleted(id),
        "cleanup notified before withdrawal or for another namespace");
    queued = true;
  };
  auto a = owner(adopt(d, shard, term, yes).wait(wait));
  data::Shard b{id, (shard.number + 1) % 1024};
  check(!d.createTerm(b, "blue", [&]() -> kj::Promise<bool> {
    f.reader.marked = true;  // no change-list notification
    co_return true;
  }).wait(wait), "mark prevents the second OPEN");
  check(queued && !f.catalog.pins && f.revoked.isNamespaceDeleted(id) &&
      !d.alarm(a, shard, term, object, "blue") && !d.loadedTenant(id) &&
      std::holds_alternative<NamespaceDeleted>(d.resolve(id).wait(wait)),
      "observing the mark in term creation must revoke the first shard");
}

void routedDeletion(kj::WaitScope& wait) {
  for (bool notice : {false, true}) {
    Fixture f;
    auto& d = f.dispatch;
    auto a = owner(adopt(d, shard, term, yes).wait(wait));
    data::Shard b{id, (shard.number + 1) % 1024};
    f.catalog.loads.pauseAt = f.catalog.loads.calls + 2;
    auto pending = adopt(d, b, term, yes);
    check(!pending.poll(wait), "pause a dispatch check during its final load");
    if (notice) {
      d.noticeDeletion(id);
    } else {
      // The conditional create itself can observe deletion and decline,
      // so confirm() need never reach its post-create check.
      check(!d.createTerm(b, "blue", [&]() -> kj::Promise<bool> {
        f.reader.marked = true;
        check(co_await d.checkedReader().deleted(id), "conditional create observed deletion");
        check(!f.catalog.pins && f.revoked.isNamespaceDeleted(id), "release before returning to the caller");
        co_return false;
      }).wait(wait), "create declined");
    }
    check(!f.catalog.pins && !d.alarm(a, shard, term, object, "blue") && !d.loadedTenant(id),
        "stop the held shard before the suspended grant resumes");
    auto reads = f.reader.marks.calls;
    f.reader.marked = false;
    f.reader.markUnavailable = true;
    f.catalog.loads.resume();
    check(std::holds_alternative<NamespaceDeleted>(pending.wait(wait)) &&
        d.checkedReader().deleted(id).wait(wait) && reads == f.reader.marks.calls && !f.catalog.pins,
        "no stale grant or new mark read after a positive observation");
  }
}

void registrationRetirement(kj::WaitScope& wait) {
  for (bool fail : {false, true}) {
    Fixture f;
    auto& d = f.dispatch;
    auto a = owner(adopt(d, shard, term, yes).wait(wait));
    data::Shard b{id, (shard.number + 1) % 1024};
    // Suspend B's last exact GET after it captured a positive record.
    f.reader.records.pauseAt = 2 * f.reader.records.calls;
    auto grant = adopt(d, b, term, yes);
    check(!grant.poll(wait), "suspend the final registration reply");

    f.reader.unavailable = true;
    bool failed = false;
    try {
      d.checkedReader().registration(id).wait(wait);
    } catch (const kj::Exception&) {
      failed = true;
    }
    check(failed && !f.revoked.isNamespaceDeleted(id) && f.catalog.pins == 1 &&
        d.alarm(a, shard, term, object, "blue"), "a failed registration read is inconclusive");
    f.reader.unavailable = false;

    // Both records are gone. The exact registration result alone is
    // conclusive, even if a subsequent mark check would hang or fail.
    f.reader.record.reset();
    auto marks = f.reader.marks.calls;
    if (fail) f.reader.markUnavailable = true;
    else f.reader.marks.pauseAt = marks + 1;
    auto retired = d.checkedReader().registration(id);
    check(retired.poll(wait) && !retired.wait(wait) && f.revoked.isNamespaceDeleted(id) &&
        !f.catalog.pins && !d.alarm(a, shard, term, object, "blue") && !d.loadedTenant(id),
        "retiring a known registration must revoke before the exact read returns");
    f.reader.records.resume();
    check(grant.poll(wait) && std::holds_alternative<NamespaceDeleted>(grant.wait(wait)) &&
        !f.catalog.pins && f.reader.marks.calls == marks, "stale registration cannot grant B");
  }

  Fixture cold;
  cold.catalog.loads.pauseAt = 1;
  auto first = adopt(cold.dispatch, shard, term, yes);
  check(!first.poll(wait), "pause after confirming a cold registration");
  cold.reader.record.reset();
  cold.reader.markUnavailable = true;
  cold.catalog.loads.resume();
  check(std::holds_alternative<NamespaceDeleted>(first.wait(wait)) && !cold.catalog.pins,
      "a pending first grant already has registration evidence");

  Fixture creating;
  check(!creating.dispatch.createTerm(shard, "blue", [&]() -> kj::Promise<bool> {
    creating.reader.record.reset();
    creating.reader.markUnavailable = true;
    co_return true;
  }).wait(wait) && creating.revoked.isNamespaceDeleted(id), "retain registration evidence across term creation");

  Fixture unknown;
  auto registration = unknown.reader.record;
  unknown.reader.record.reset();
  unknown.reader.records.pauseAt = 1;
  auto absent = unknown.dispatch.checkedReader().registration(id);
  check(!absent.poll(wait), "delay a first miss before registration");
  unknown.reader.record = registration;
  auto live = owner(adopt(unknown.dispatch, shard, term, yes).wait(wait));
  unknown.reader.records.resume();
  check(!absent.wait(wait) && !unknown.revoked.isNamespaceDeleted(id) && unknown.catalog.pins == 1 &&
      unknown.dispatch.alarm(live, shard, term, object, "blue"), "a miss begun before registration proves nothing");
}

void firstMark(kj::WaitScope& wait) {
  for (bool afterLoad : {false, true}) for (bool fail : {false, true}) {
    Fixture f;
    auto& d = f.dispatch;
    auto a = owner(adopt(d, shard, term, yes).wait(wait));
    data::Shard b{id, (shard.number + 1) % 1024};
    auto positive = f.reader.marks.calls + (afterLoad ? 2 : 1);
    if (fail) f.reader.failMark = positive + 1;
    else f.reader.marks.pauseAt = positive + 1;
    if (afterLoad) f.catalog.loads.pauseAt = f.catalog.loads.calls + 1;
    else f.reader.marked = true;
    auto pending = adopt(d, b, term, yes);
    if (afterLoad) {
      check(!pending.poll(wait), "pause between registration checks");
      f.reader.marked = true;
      f.catalog.loads.resume();
    }
    check(pending.poll(wait), "revocation must not wait for a second mark read");
    check(std::holds_alternative<NamespaceDeleted>(pending.wait(wait)) && !f.catalog.pins &&
        f.revoked.isNamespaceDeleted(id) && !d.alarm(a, shard, term, object, "blue") &&
        std::holds_alternative<NamespaceDeleted>(d.resolve(id).wait(wait)) && f.reader.marks.calls == positive,
        "first positive mark survives a failed repeat read");
  }
}

void confirmationEvidence(kj::WaitScope& wait) {
  Reader reader;
  unsigned notices = 0;
  auto observe = [&] { ++notices; };
  auto expected = reader.record;
  check(!reader.confirm(id, "blue", [&]() -> kj::Promise<bool> {
    reader.noticeDeletion(id);
    co_return true;
  }, expected, observe).wait(wait) && notices == 0, "cancellation alone is not a positive mark");

  ++expected->createdUnixMs;
  check(!reader.confirm(id, "blue", {}, expected, observe).wait(wait) && notices == 0,
      "registration mismatch is not a positive mark");

  check(!reader.confirm(id, "blue", [&]() -> kj::Promise<bool> {
    reader.marked = true;
    co_return true;
  }, reader.record, observe).wait(wait) && notices == 1, "report the post-create mark exactly once");
}

void ordinaryMark(kj::WaitScope& wait) {
  for (bool duringLoad : {false, true}) {
    Fixture f;
    if (duringLoad) f.catalog.loads.pauseAt = 1;
    else f.reader.marked = true;
    f.reader.failMark = duringLoad ? 3 : 2;
    auto pending = namespaceOwner(f.reader, f.catalog, id);
    if (duringLoad) {
      check(!pending.poll(wait), "pause the standalone lookup between mark checks");
      f.reader.marked = true;
      f.catalog.loads.resume();
    }
    auto result = pending.wait(wait);
    check(std::holds_alternative<NamespaceDeleted>(result) &&
        alarmNamespace(result).status == AlarmNamespace::Status::DELETED &&
        f.reader.marks.calls == (duringLoad ? 2u : 1u), "ordinary reader lost the first positive mark");
  }
}

void staleDispatchMiss(kj::WaitScope& wait) {
  Fixture f;
  auto& d = f.dispatch;
  auto registration = f.reader.record;
  f.reader.record.reset();
  f.reader.records.pauseAt = 1;
  auto absent = d.resolve(id);
  check(!absent.poll(wait), "hold an unknown-id response");
  f.reader.record = registration;
  auto live = owner(adopt(d, shard, term, yes).wait(wait));
  f.catalog.loads.pauseAt = f.catalog.loads.calls + 1;
  auto event = d.resolve(id);
  check(!event.poll(wait), "hold an event admitted after registration");
  f.reader.records.resume();
  check(error(absent.wait(wait), LookupError::NOT_FOUND), "old request keeps its own miss");
  f.reader.unavailable = true;
  check(d.loadedTenant(id) == "blue" && data::resolveAlarmTenant(d, id).wait(wait) == "blue" &&
      d.alarm(live, shard, term, object, "blue"), "a late miss disabled the newer grant");
  f.catalog.loads.resume();
  check(d.alarm(owner(event.wait(wait)), shard, term, object, "blue") && f.catalog.pins == 1,
      "a late miss cancelled the newer event");
}

void standaloneRetirement(kj::WaitScope& wait) {
  Fixture sample;
  owner(namespaceOwner(sample.dispatch.checkedReader(), sample.catalog, id).wait(wait));
  Fixture f;
  auto& reader = f.dispatch.checkedReader();
  f.reader.records.pauseAt = sample.reader.records.calls;
  auto old = namespaceOwner(reader, f.catalog, id);
  check(!old.poll(wait), "delay standalone final registration reply");
  f.reader.record.reset();
  check(!reader.registration(id).wait(wait) && f.revoked.isNamespaceDeleted(id),
      "standalone check forgot its positive registration");
  f.reader.records.resume();
  check(std::holds_alternative<NamespaceDeleted>(old.wait(wait)) && !f.catalog.pins,
      "stale standalone answer after proven retirement");
}

void sharedMarkDuringRead(kj::WaitScope& wait) {
  for (bool fail : {false, true}) {
    Fixture f;
    auto& d = f.dispatch;
    auto a = owner(adopt(d, shard, term, yes).wait(wait));
    f.reader.marks.pauseAt = f.reader.marks.calls + 1;
    f.reader.records.pauseAt = f.reader.records.calls + 1;
    auto negative = d.checkedReader().deleted(id);
    auto positive = d.checkedReader().registration(id);
    check(!negative.poll(wait) && !positive.poll(wait), "hold two pre-deletion replies");
    f.revoked.revokeNamespaceDeleted(id);
    f.reader.failReply = fail;
    f.reader.marks.resume();
    check(negative.wait(wait) && !f.catalog.pins && !d.loadedTenant(id) &&
        !d.alarm(a, shard, term, object, "blue"), "a late mark read kept the tenant pinned");
    f.reader.records.resume();
    check(!positive.wait(wait) && !f.catalog.pins, "shared deletion must win over a late registration read");
  }
}

// Exercise the real resident table with a paused class and no content.
struct Bucket final: CatalogSource {
  uint64_t now = 0;
  unsigned reads = 0;
  Gate contents;
  uint64_t monotonicMs() const override { return now; }
  kj::Promise<std::optional<state::Manifest>> read(std::string tenant) override {
    ++reads;
    check(tenant == "blue", "unexpected catalog read");
    state::Manifest m{};
    m.tenantId = tenant;
    m.status = "active";
    m.writer = "0000000000000001";
    m.revision = now + 1;
    m.computation[0] = m.revision;
    m.workers["work"].namespaces["Count"] = {id, 1, now == 2 ? "deleting" : "active", 1024};
    co_return m;
  }
  kj::Promise<std::optional<Registration>> registration(std::string key) override {
    ++reads;
    check(key == id, "unexpected namespace");
    co_return Registration{id, "blue", Registration::CLASS, 1024, 10};
  }
  kj::Promise<std::vector<state::CodeObject>> content(const state::Manifest&) override {
    ++reads;
    co_await contents.step();
    co_return std::vector<state::CodeObject>{};
  }
  kj::Promise<std::optional<state::Claim>> latest(std::string) override {
    throw std::runtime_error("unexpected hostname lookup");
  }
  bool matchesDefinition(const state::Manifest& m, const state::CodeObject& o) const override {
    return state::matchesDefinition(m, o);
  }
  Tenant selectRoute(std::string_view, std::string_view, std::span<const Tenant>) const override {
    throw std::runtime_error("unexpected route lookup");
  }
};

void catalogResidency(kj::WaitScope& wait) {
  Bucket bucket;
  state::ManifestContentGraph graph;
  TenantCatalog catalog(bucket, {4096, 8, 100, 10, 100, 1}, "base.test", graph);
  const TenantAccess& access = catalog;
  auto current = [&](const Tenant& view) {
    auto reads = bucket.reads;
    bool result = access.isCurrent(view);
    check(bucket.reads == reads, "admission performed storage I/O");
    return result;
  };

  auto first = std::get<Tenant>(catalog.byId("blue").wait(wait));
  check(current(first) && !current({}), "only a resident view can be current");
  catalog.evict();
  check(!current(first), "evicted view is stale");

  auto second = std::get<Tenant>(catalog.byId("blue").wait(wait));
  check(current(second) && !current(first), "a reload cannot restore an evicted view");
  catalog.pin(second);
  ++bucket.now;
  catalog.recheckDue().wait(wait);
  auto replacement = std::get<Tenant>(catalog.byId("blue").wait(wait));
  check(replacement->manifest.revision == 2 && current(replacement) && !current(second),
      "a pin must not keep a replaced revision current");

  // The deleting revision withdraws its predecessor before loading
  // content. The same view still occupies the pinned slot at this point.
  ++bucket.now;
  bucket.contents.pauseAt = bucket.contents.calls + 1;
  auto refresh = catalog.recheckDue();
  check(!refresh.poll(wait) && catalog.loadedIds() == std::vector<std::string>{"blue"} &&
      !current(replacement), "withdrawn view in a resident slot is stale");
  bucket.contents.resume();
  refresh.wait(wait);
  catalog.unpin("blue");
}

void refreshDuringGrant(kj::WaitScope& wait) {
  Fixture sample;
  owner(adopt(sample.dispatch, shard, term, yes).wait(wait));
  for (bool deleting : {true, false}) {
    Fixture f;
    f.reader.records.pauseAt = sample.reader.records.calls;
    auto grant = adopt(f.dispatch, shard, term, yes);
    check(!grant.poll(wait), "pause the grant's final registration read");
    auto next = view("New", 2);
    if (deleting) next->manifest.workers.at("work").namespaces.at("New").status = "deleting";
    f.catalog.current = next;  // periodic catalog refresh without a dispatch lookup
    f.reader.records.resume();
    check(!std::holds_alternative<NamespaceOwner>(grant.wait(wait)) && !f.catalog.pins,
        "a grant must check the installed view after its last wait");
    if (!deleting)
      check(owner(adopt(f.dispatch, shard, term, yes).wait(wait)).classOrDatabase == "New",
          "a fresh grant can use the renamed class");
  }
  Fixture held;
  auto a = owner(adopt(held.dispatch, shard, term, yes).wait(wait));
  data::Shard b{id, (shard.number + 1) % 1024};
  auto another = adopt(held.dispatch, b, term, [&] {
    held.catalog.current = view("New", 2);
    return true;
  }).wait(wait);
  check(error(another, LookupError::STORAGE_UNAVAILABLE) && held.catalog.pins == 1,
      "check the resident after eligibility even for a second shard");
  check(!held.dispatch.alarm(a, shard, term, object, "blue"),
      "a replaced view cannot dispatch a held event");
  held.dispatch.release(shard, term);
  check(!held.catalog.pins, "a stale grant must not retain a second shard");
}

void refreshDuringTerm(kj::WaitScope& wait) {
  Fixture sample;
  unsigned beforeCreate = 0;
  check(sample.dispatch.createTerm(shard, "blue", [&]() -> kj::Promise<bool> {
    beforeCreate = sample.reader.records.calls;
    co_return true;
  }).wait(wait), "measure the checks around a successful term creation");
  for (bool before : {true, false}) {
    Fixture f;
    f.reader.records.pauseAt = before ? beforeCreate : sample.reader.records.calls;
    bool created = false;
    auto acquire = f.dispatch.createTerm(shard, "blue", [&]() -> kj::Promise<bool> {
      created = true;
      co_return true;
    });
    check(!acquire.poll(wait), "hold the final registration reply on either side of create");
    auto next = view("Count", 2);
    next->manifest.workers.at("work").namespaces.at("Count").status = "deleting";
    f.catalog.current = next;
    f.reader.records.resume();
    check(!acquire.wait(wait) && created == !before, "refresh must fence both checks around create");
  }
}

// A periodic recheck installs a new view of the same revision. Taking a
// first term across that replacement is not a namespace change.
void unchangedRecheck(kj::WaitScope& wait) {
  Fixture sample;
  owner(adopt(sample.dispatch, shard, term, yes).wait(wait));
  Fixture f;
  f.reader.records.pauseAt = sample.reader.records.calls;
  auto grant = adopt(f.dispatch, shard, term, yes);
  check(!grant.poll(wait), "pause the grant's final registration read");
  auto selected = f.catalog.current;
  f.catalog.current = std::make_shared<LoadedTenant>(*selected);
  f.reader.records.resume();
  auto granted = owner(grant.wait(wait));
  check(granted.tenant == f.catalog.current && f.catalog.pins == 1, "an unchanged recheck refused a grant");
  check(f.dispatch.alarm(granted, shard, term, object, "blue"), "the grant must hold the resident view");
  f.dispatch.release(shard, term);

  Fixture measured;
  unsigned beforeCreate = 0;
  check(measured.dispatch.createTerm(shard, "blue", [&]() -> kj::Promise<bool> {
    beforeCreate = measured.reader.records.calls;
    co_return true;
  }).wait(wait), "measure the reads around a term creation");
  for (bool before : {true, false}) {
    Fixture t;
    t.reader.records.pauseAt = before ? beforeCreate : measured.reader.records.calls;
    bool created = false;
    auto acquire = t.dispatch.createTerm(shard, "blue", [&]() -> kj::Promise<bool> {
      created = true;
      co_return true;
    });
    check(!acquire.poll(wait), "hold a registration reply on either side of create");
    t.catalog.current = std::make_shared<LoadedTenant>(*t.catalog.current);
    t.reader.records.resume();
    check(acquire.wait(wait) && created, "an unchanged recheck refused a term creation");
  }
}

void firstGrant(kj::WaitScope& wait) {
  for (bool deleting : {true, false}) {
    Fixture f;
    f.catalog.loads.pauseAt = 2;
    auto first = adopt(f.dispatch, shard, term, yes);
    check(!first.poll(wait), "suspend the last answer before the first grant");
    auto next = view("New", 2);
    if (deleting) next->manifest.workers.at("work").namespaces.at("New").status = "deleting";
    f.catalog.current = next;
    auto latest = f.dispatch.resolve(id).wait(wait);
    check(deleting ? error(latest, LookupError::NOT_FOUND) : owner(latest).classOrDatabase == "New",
        "observe the new revision before any shard is held");
    f.catalog.loads.resume();
    check(!std::holds_alternative<NamespaceOwner>(first.wait(wait)) && !f.catalog.pins,
        "first grant cannot install a superseded revision");
    if (!deleting) {
      check(owner(adopt(f.dispatch, shard, term, yes).wait(wait)).classOrDatabase == "New" && f.catalog.pins == 1,
          "a fresh first grant can still pin");
    }
  }
}

void finalCatalogNotice(kj::WaitScope& wait) {
  Fixture f;
  f.catalog.loads.pauseAt = 2;
  auto pending = namespaceOwner(f.reader, f.catalog, id);
  check(!pending.poll(wait), "suspend the standalone resolver's final load");
  f.reader.noticeDeletion(id);
  f.catalog.loads.resume();
  auto result = pending.wait(wait);
  check(!std::holds_alternative<NamespaceOwner>(result) &&
      alarmNamespace(result).status != AlarmNamespace::Status::ACTIVE, "notice during the last catalog read");
}

void residentOutage(kj::WaitScope& wait) {
  Fixture f;
  auto& d = f.dispatch;
  auto a = owner(adopt(d, shard, term, yes).wait(wait));
  f.catalog.loads.pauseAt = f.catalog.loads.calls + 1;
  auto event = d.resolve(id);
  check(!event.poll(wait), "suspend a held event");
  f.reader.unavailable = true;
  data::Shard b{id, (shard.number + 1) % 1024};
  check(error(adopt(d, b, term, yes).wait(wait), LookupError::STORAGE_UNAVAILABLE),
      "registration outage prevents new adoption");
  check(d.loadedTenant(id) == "blue" && data::resolveAlarmTenant(d, id).wait(wait) == "blue" &&
      d.alarm(a, shard, term, object, "blue"), "failed adoption must not evict a verified resident");
  f.catalog.loads.resume();
  check(d.alarm(owner(event.wait(wait)), shard, term, object, "blue") && f.catalog.pins == 1,
      "registration outage must not cancel a held event");
}

void assetsOnly(kj::WaitScope& wait) {
  Fixture f;
  f.catalog.current = view("Count", 1, id, "Count", "work", true);
  auto result = adopt(f.dispatch, shard, term, yes).wait(wait);
  auto a = owner(result);
  check(!a.version && alarmNamespace(result).status == AlarmNamespace::Status::PAUSED &&
      !f.dispatch.alarm(a, shard, term, object, "blue"), "assets-only class must wait");
}

void delayed(kj::WaitScope& wait) {
  Fixture sample;
  owner(sample.dispatch.resolve(id).wait(wait));
  // Observe a mark in a different task during every pending read. The
  // last raw GET and the final catalog selection can still return success.
  for (int which : {0, 1, 2}) {
    auto gate = [&](Fixture& f) -> Gate& {
      return which == 0 ? f.reader.records : which == 1 ? f.reader.marks : f.catalog.loads;
    };
    for (unsigned i = 1; i <= gate(sample).calls; ++i) {
      Fixture f;
      gate(f).pauseAt = i;
      auto grant = adopt(f.dispatch, shard, term, yes);
      check(!grant.poll(wait), "expected suspended OPEN");
      f.dispatch.noticeDeletion(id);
      gate(f).resume();
      check(std::holds_alternative<NamespaceDeleted>(grant.wait(wait)) && !f.catalog.pins,
          "late read must not reinstate a deleted namespace");
    }
  }
  Fixture f;
  f.catalog.loads.pauseAt = 1;
  auto cold = namespaceOwner(f.reader, f.catalog, id);
  check(!cold.poll(wait), "expected suspended load");
  f.reader.record.reset();  // both records retired, never saw the mark
  f.catalog.loads.resume();
  check(std::holds_alternative<NamespaceDeleted>(cold.wait(wait)), "retired registration after a cold load");

  Fixture g;
  g.catalog.loads.pauseAt = 1;
  auto pending = g.dispatch.resolve(id);
  check(!pending.poll(wait), "expected pending resolution");
  g.reader.record->createdUnixMs++;
  g.catalog.loads.resume();
  check(error(pending.wait(wait), LookupError::STORAGE_UNAVAILABLE), "immutable registration changed");

  Fixture h;
  h.reader.records.pauseAt = sample.reader.records.calls;
  auto before = namespaceOwner(h.reader, h.catalog, id);
  check(!before.poll(wait), "expected final registration GET");
  h.reader.noticeDeletion(id);
  h.reader.records.resume();
  check(!std::holds_alternative<NamespaceOwner>(before.wait(wait)), "reader notice cancels pending check");

  Fixture race;
  owner(adopt(race.dispatch, shard, term, yes).wait(wait));
  race.catalog.loads.pauseAt = race.catalog.loads.calls + 1;
  auto original = race.dispatch.resolve(id);
  check(!original.poll(wait), "delayed catalog answer");
  race.catalog.current = view("New", 2);
  auto latest = owner(race.dispatch.resolve(id).wait(wait));
  race.catalog.loads.resume();
  check(error(original.wait(wait), LookupError::STORAGE_UNAVAILABLE) &&
      race.dispatch.alarm(latest, shard, term, object, "blue"), "older answer cannot displace a newer selection");

  Fixture l;
  auto adopted = owner(adopt(l.dispatch, shard, term, yes).wait(wait));
  l.catalog.loads.pauseAt = l.catalog.loads.calls + 1;
  auto delivery = l.dispatch.resolve(id);
  check(!delivery.poll(wait), "delayed event");
  l.revoked.revokeNamespaceDeleted(id);
  l.catalog.loads.resume();
  check(std::holds_alternative<NamespaceDeleted>(delivery.wait(wait)) &&
      !l.dispatch.socket(adopted, shard, term, object, "blue", *adopted.version) && !l.catalog.pins,
      "deletion observed by another adapter revokes a late delivery");
}

// The three reads/grants are causally ordered. Enumerate every placement
// of rename, deletion and delivery around them, including delivery before
// adoption. The first registration and tenant replies retain their old bytes.
void orders(kj::WaitScope& wait) {
  enum Action { READ, LOAD, ADOPT, RENAME, DELETE_ID, DELIVER };
  std::array<Action, 6> order{READ, LOAD, ADOPT, RENAME, DELETE_ID, DELIVER};
  unsigned count = 0;
  do {
    auto pos = [&](Action a) { return std::find(order.begin(), order.end(), a); };
    if (pos(READ) > pos(LOAD) || pos(LOAD) > pos(ADOPT)) continue;
    Fixture f;
    auto& d = f.dispatch;
    bool renamed = false, deleted = false, granted = false;
    std::optional<kj::Promise<OwnerLookup>> request;
    for (auto action : order) {
      switch (action) {
        case READ:
          if (!deleted) {
            f.reader.records.pauseAt = f.reader.records.calls + 1;
            request.emplace(adopt(d, shard, term, yes));
            check(!request->poll(wait), "pause first registration");
          }
          break;
        case LOAD:
          if (request) {
            f.catalog.loads.pauseAt = f.catalog.loads.calls + 1;
            f.reader.records.resume();
            if (!deleted) check(!request->poll(wait), "pause cold tenant load");
          }
          break;
        case ADOPT:
          if (request && f.catalog.loads.pending.get()) f.catalog.loads.resume();
          if (!request) request.emplace(adopt(d, shard, term, yes));
          if (deleted) {
            check(std::holds_alternative<NamespaceDeleted>(request->wait(wait)), "late adoption won over deletion");
          } else {
            auto grant = owner(request->wait(wait));
            check(grant.classOrDatabase == (renamed ? "New" : "Count"), "rename during adoption");
            granted = true;
          }
          break;
        case RENAME:
          renamed = true;
          f.catalog.current = view("New", 2);
          break;
        case DELETE_ID:
          deleted = f.reader.marked = true;
          d.noticeDeletion(id);
          granted = false;
          break;
        case DELIVER: {
          auto result = d.resolve(id).wait(wait);
          if (deleted) {
            check(std::holds_alternative<NamespaceDeleted>(result), "late delivery after deletion");
          } else {
            auto at = owner(result);
            check(at.classOrDatabase == (renamed ? "New" : "Count") &&
                d.alarm(at, shard, term, object, "blue") == granted &&
                d.socket(at, shard, term, object, "blue", *at.version) == granted,
                "event must use the current name and a locally held term");
          }
          break;
        }
      }
      check(f.catalog.pins == (granted ? 1 : 0) && !f.catalog.unrelated, "pin lifetime in every order");
    }
    ++count;
  } while (std::next_permutation(order.begin(), order.end()));
  check(count == 120, "all causal orders");
}

}  // namespace
}  // namespace coworkerd::catalog

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  using namespace coworkerd::catalog;
  try {
    cold(wait);
    kept(wait);
    reuseBinding(wait);
    keptLimit(wait);
    malformed(wait);
    unavailable(wait);
    admissions(wait);
    ownership(wait);
    grantLifetime(wait);
    logObservation();
    paused(wait);
    database(wait);
    markDuringTerm(wait);
    acquisition(wait);
    firstMark(wait);
    routedDeletion(wait);
    registrationRetirement(wait);
    confirmationEvidence(wait);
    ordinaryMark(wait);
    staleDispatchMiss(wait);
    standaloneRetirement(wait);
    sharedMarkDuringRead(wait);
    catalogResidency(wait);
    refreshDuringGrant(wait);
    refreshDuringTerm(wait);
    unchangedRecheck(wait);
    firstGrant(wait);
    finalCatalogNotice(wait);
    residentOutage(wait);
    assetsOnly(wait);
    delayed(wait);
    orders(wait);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
  } catch (const kj::Exception& e) {
    std::cerr << e.getDescription().cStr() << '\n';
  }
  return 1;
}
