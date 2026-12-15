#include "tenant-maintenance.h"

#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstdio>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::state;

void check(bool ok, const std::string& reason) {
  if (!ok) throw std::runtime_error(reason);
}

template <typename T>
kj::Exception fails(kj::Promise<T> request, kj::WaitScope& wait) {
  try {
    request.wait(wait);
  } catch (const kj::Exception& error) {
    return error.clone();
  }
  throw std::runtime_error("request unexpectedly succeeded");
}

bool mentions(const kj::Exception& error, std::string_view text) {
  return std::string_view(error.getDescription().cStr()).find(text) != std::string_view::npos;
}

constexpr uint64_t AGE = 100, OLD = 10000, WINDOW = 50;
const std::string writerA(16, 'a'), writerB(16, 'b');
std::string nsid(char c) { return std::string(64, c); }
std::string tag(const std::string& id) { return id.substr(0, 1); }

// One deployed version: a definition, its package and one module.
struct Version {
  CodeObject script, directory, root;
};
Version version(const std::string& tenant, const std::string& text, const std::string& label) {
  auto script = module(tenant, text);
  auto directory = package(tenant, {{{"entry", "esm", script.key.hash, script.bytes.size()}}});
  VersionDefinition definitionFields;
  definitionFields.compatibilityDate = "2025-01-01";
  definitionFields.versionId = label;
  definitionFields.mainModule = "entry";
  definitionFields.contentHash = directory.key.hash;
  return {script, directory, definition(tenant, "worker", definitionFields)};
}

bool maps(const Manifest& m, const std::string& id) {
  for (auto& [name, db]: m.databases) {
    if (db.id == id) return true;
  }
  for (auto& [name, worker]: m.workers) {
    for (auto& [cls, entry]: worker.namespaces) {
      if (entry.id == id) return true;
    }
  }
  return false;
}

struct Bucket {
  std::map<std::string, std::map<uint64_t, Manifest>> history;
  std::map<std::string, uint64_t> hints;
  std::set<std::string> tenants, deleted;
  std::map<std::string, CodeObject> content;
  std::map<std::string, NamespaceRegistration> namespaces;
  std::set<std::string> marks, nonempty;
  // One clock for store ages and local elapsed time. Ages grow with it.
  // Local time runs behind the store's by lag. With wholeSeconds the store
  // reports Date minus Last-Modified, both truncated to whole seconds.
  uint64_t now = 0, lag = 0;
  bool wholeSeconds = false;
  std::map<std::string, int64_t> written;  // store write time by key
  void setAge(const std::string& name, uint64_t age) { written[name] = int64_t(now) - int64_t(age); }
  uint64_t age(const std::string& name) {
    auto second = [&](int64_t t) { return wholeSeconds ? (t >= 0 ? t / 1000 : -((999 - t) / 1000)) * 1000 : t; };
    return uint64_t(second(int64_t(now)) - second(written[name]));
  }

  void put(const CodeObject& o, uint64_t age = OLD) {
    content.insert_or_assign(key(o.key), o);
    setAge(key(o.key), age);
  }
  void deploy(const Version& v, uint64_t age = OLD) {
    put(v.script, age);
    put(v.directory, age);
    put(v.root, age);
  }
  // The next revision copies the latest one, as a writer's edit does.
  Manifest& commit(const std::string& tenant, uint64_t revision, const std::string& writer = writerA) {
    tenants.insert(tenant);
    auto& revisions = history[tenant];
    Manifest m = revisions.empty() ? Manifest{} : revisions.rbegin()->second;
    m.tenantId = tenant;
    m.status = "active";
    m.deletion = "null";
    m.writer = writer;
    m.revision = revision;
    hints[tenant] = revision;
    return revisions.insert_or_assign(revision, m).first->second;
  }
  void registerNamespace(const std::string& id, const std::string& tenant, uint64_t age = OLD,
      NamespaceRegistration::Kind kind = NamespaceRegistration::CLASS) {
    namespaces.insert_or_assign(id, NamespaceRegistration{id, tenant, kind, 1024, 1});
    setAge(key(NamespaceKey{id, false}), age);
  }
  void purgeTenant(const std::string& tenant) {
    deleted.insert(tenant);
    history.erase(tenant);
    hints.erase(tenant);
    std::erase_if(content, [&](auto& entry) { return entry.second.key.tenantId == tenant; });
  }
};

void addVersion(Manifest& m, const Version& v, const std::string& label) {
  m.workers["worker"].versions[label] = {v.root.key.hash, m.revision};
}

// Each operation can be held before it takes effect, and a hook can change
// the bucket at that point.
struct Trace {
  std::vector<std::string> ops;
  std::string pauseAt;
  kj::Own<kj::PromiseFulfiller<void>> pending;
  std::map<std::string, std::function<void()>> on;

  kj::Promise<void> visit(std::string name) {
    ops.push_back(name);
    if (!pauseAt.empty() && name == pauseAt) {
      pauseAt.clear();
      auto pair = kj::newPromiseAndFulfiller<void>();
      pending = kj::mv(pair.fulfiller);
      co_await pair.promise;
    }
    if (auto it = on.find(name); it != on.end()) {
      auto run = std::move(it->second);
      on.erase(it);
      run();
    }
  }
  bool paused() const { return pending.get() != nullptr; }
  void resume() {
    auto turn = kj::mv(pending);
    turn->fulfill();
  }
  long count(std::string_view prefix, size_t from = 0) const {
    return std::count_if(ops.begin() + from, ops.end(), [&](auto& op) { return op.starts_with(prefix); });
  }
  size_t position(std::string_view op, size_t from = 0) const {
    return std::find(ops.begin() + from, ops.end(), op) - ops.begin();
  }
};

struct Storage final: TenantStorage {
  Bucket& b;
  Trace& io;
  size_t pageSize = 100;
  Storage(Bucket& b, Trace& io): b(b), io(io) {}
  uint64_t manifestReadBudget() const override { return ManifestLimits{}.encodedBytes; }
  kj::Promise<void> checkWriter() override { co_await io.visit("writer check"); }
  ComputationId randomComputation() override { KJ_UNREACHABLE; }
  kj::Promise<bool> registered(std::string id) override {
    co_await io.visit("registered " + id);
    co_return b.tenants.contains(id);
  }
  kj::Promise<bool> deleted(std::string id) override {
    co_await io.visit("deleted " + id);
    co_return b.deleted.contains(id);
  }
  kj::Promise<std::optional<uint64_t>> current(std::string id) override {
    co_await io.visit("hint " + id);
    auto it = b.hints.find(id);
    if (it == b.hints.end()) co_return std::nullopt;
    co_return it->second;
  }
  kj::Promise<std::optional<StoredManifest>> read(ManifestKey k) override {
    co_await io.visit("read " + k.tenantId + "/" + std::to_string(*k.revision));
    auto& revisions = b.history[k.tenantId];
    auto it = revisions.find(*k.revision);
    if (it == revisions.end()) co_return std::nullopt;
    co_return StoredManifest{it->second, "", ""};
  }
  kj::Promise<ObjectListingPage> listRevisions(std::string id, uint64_t after, std::string cursor) override {
    co_await io.visit("list " + id + ">" + std::to_string(after) + (cursor.empty() ? "" : "@" + cursor));
    ObjectListingPage page;
    auto& revisions = b.history[id];
    auto it = revisions.upper_bound(cursor.empty() ? after : std::stoull(cursor));
    while (it != revisions.end() && page.objects.size() < pageSize) {
      auto n = it++->first;
      page.objects.push_back({key(ManifestKey{id, n})});
      page.nextToken = it == revisions.end() ? "" : std::to_string(n);
    }
    page.objects.push_back({key(ManifestKey{id, {}})});
    co_return page;
  }
  kj::Promise<TenantPage> list(std::string, uint32_t) override { KJ_UNREACHABLE; }
  uint64_t sweepAgeMs() const override { return AGE; }
  uint64_t monotonicMs() const override { return b.now - b.lag; }
  kj::Promise<std::optional<uint64_t>> ageMs(Key k) override {
    auto name = key(k);
    co_await io.visit("age " + name);
    if (auto ns = std::get_if<NamespaceKey>(&k)) {
      if (!b.namespaces.contains(ns->namespaceId)) co_return std::nullopt;
    } else if (auto manifest = std::get_if<ManifestKey>(&k)) {
      if (!b.history[manifest->tenantId].contains(manifest->revision.value())) co_return std::nullopt;
      co_return OLD;
    } else if (auto tenant = std::get_if<TenantIdKey>(&k)) {
      // Created once at time zero and never rewritten.
      if (tenant->deleted || !b.tenants.contains(tenant->tenantId)) co_return std::nullopt;
    } else if (!b.content.contains(name)) {
      co_return std::nullopt;
    }
    co_return b.age(name);
  }
  kj::Promise<void> upload(CodeObject object) override {
    auto name = key(object.key);
    co_await io.visit("w upload " + name);
    b.put(object, 0);
  }
  kj::Promise<std::optional<StoredCode>> fetch(CodeKey k) override {
    auto name = key(k);
    co_await io.visit("fetch " + name);
    auto it = b.content.find(name);
    if (it == b.content.end()) co_return std::nullopt;
    co_return StoredCode{it->second, b.age(name)};
  }
  std::string encode(const Manifest&, ManifestLimits) const override { KJ_UNREACHABLE; }
  kj::Promise<CreatedRevision> createRevision(ManifestKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> publishCurrent(ManifestKey k) override {
    co_await io.visit("w hint " + k.tenantId + "/" + std::to_string(*k.revision));
    b.hints[k.tenantId] = *k.revision;
  }
};

struct Maintenance final: TenantMaintenanceStorage {
  Bucket& b;
  Trace& io;
  ManifestContentGraph graph;
  Maintenance(Bucket& b, Trace& io): b(b), io(io) {}

  std::function<MaintenancePage(const std::string&)> script;
  uint64_t sweepWindowMs() const override { return WINDOW; }
  // Code objects of this tenant, its manifests and the registrations naming
  // it, in key order. The continuation is the last key returned.
  kj::Promise<MaintenancePage> scan(std::string tenant, std::string cursor, uint32_t limit) override {
    co_await io.visit("scan " + tenant);
    if (script) co_return script(cursor);
    std::map<std::string, MaintenanceEntry> names;
    for (auto& [name, object]: b.content) {
      if (object.key.tenantId == tenant) names.emplace(name, MaintenanceEntry{object.key, b.age(name)});
    }
    for (auto& [n, m]: b.history[tenant]) {
      names.emplace(key(ManifestKey{tenant, n}), MaintenanceEntry{ManifestKey{tenant, n}, OLD});
    }
    for (auto& [id, record]: b.namespaces) {
      NamespaceKey k{id, false};
      if (record.tenantId == tenant) names.emplace(key(k), MaintenanceEntry{k, b.age(key(k))});
    }
    MaintenancePage page;
    auto it = names.upper_bound(cursor);
    while (it != names.end() && page.entries.size() < limit) {
      page.entries.push_back(it->second);
      page.continuation = it++->first;
    }
    if (it == names.end()) page.continuation.clear();
    co_return page;
  }
  bool reachable(const CodeKey& target) {
    auto& revisions = b.history[target.tenantId];
    if (revisions.empty() || b.deleted.contains(target.tenantId)) return false;
    auto pending = graph.references(revisions.rbegin()->second);
    std::set<std::string> seen;
    while (!pending.empty()) {
      auto name = key(pending.back());
      pending.pop_back();
      if (!seen.insert(name).second) continue;
      if (name == key(target)) return true;
      if (auto it = b.content.find(name); it != b.content.end()) {
        for (auto& child: graph.references(it->second)) pending.push_back(child);
      }
    }
    return false;
  }
  kj::Promise<bool> latestReferences(CodeKey k) override {
    co_await io.visit("refs " + key(k));
    co_return reachable(k);
  }
  std::set<std::string> retained;  // references from other retained revisions
  unsigned slowCalls = 0;          // reference listings that outlast the window
  kj::Promise<bool> retainedReferences(std::string id) override {
    co_await io.visit("retained " + tag(id));
    if (slowCalls) {
      --slowCalls;
      b.now += WINDOW + 1;
    }
    if (retained.contains(id)) co_return true;
    for (auto& [tenant, revisions]: b.history) {
      for (auto& [n, m]: revisions) {
        if (maps(m, id)) co_return true;
      }
    }
    co_return false;
  }
  kj::Promise<bool> dataEmpty(std::string id) override {
    co_await io.visit("data " + tag(id));
    co_return !b.nonempty.contains(id);
  }
  std::vector<std::string> missing, damaged, unreferenced;
  void reportMissing(std::string tenant, std::string worker, std::string label, CodeKey k) override {
    missing.push_back(tenant + " " + worker + "/" + label + " " + key(k));
  }
  void reportDeleted(std::string tenant, std::string id) override { damaged.push_back(tenant + " " + tag(id)); }
  void reportUnreferenced(CodeKey k, uint64_t) override { unreferenced.push_back(key(k)); }
  std::vector<uint64_t> removals;
  std::set<uint64_t> stuck;  // accepted removals that do not take effect
  bool loseAnswer = false;
  kj::Promise<void> removeRevision(std::string tenant, uint64_t n) override {
    co_await io.visit("w remove " + tenant + "/" + std::to_string(n));
    removals.push_back(n);
    if (!stuck.contains(n)) b.history[tenant].erase(n);
    if (std::exchange(loseAnswer, false)) {
      auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("answer lost"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
  }
};

struct Names final: NamespaceStore {
  Bucket& b;
  Trace& io;
  Names(Bucket& b, Trace& io): b(b), io(io) {}
  std::vector<std::string> ids;
  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    co_await io.visit("ns " + tag(id));
    auto it = b.namespaces.find(id);
    if (it == b.namespaces.end()) co_return std::nullopt;
    co_return it->second;
  }
  kj::Promise<bool> deleted(std::string id) override {
    co_await io.visit("mark? " + tag(id));
    co_return b.marks.contains(id);
  }
  std::string randomId() override {
    KJ_REQUIRE(!ids.empty(), "no namespace id left");
    auto id = ids.front();
    ids.erase(ids.begin());
    return id;
  }
  kj::Promise<bool> registerOnce(NamespaceRegistration r) override {
    co_await io.visit("w register " + tag(r.namespaceId));
    bool created = b.namespaces.emplace(r.namespaceId, r).second;
    if (created) b.setAge(key(NamespaceKey{r.namespaceId, false}), 0);
    co_return created;
  }
  kj::Promise<void> markDeleting(NamespaceRegistration) override { KJ_UNREACHABLE; }
  bool uncertain = false, lost = false;
  kj::Promise<void> markDeletedOnce(NamespaceDeletion d) override {
    co_await io.visit("w mark " + tag(d.namespaceId));
    if (!std::exchange(lost, false)) {
      KJ_REQUIRE(b.marks.insert(d.namespaceId).second, "mark already present");
    }
    if (std::exchange(uncertain, false)) {
      auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("mark answer lost"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
  }
  kj::Promise<void> announceDeletion(NamespaceRegistration r) override {
    co_await io.visit("announce " + tag(r.namespaceId));
  }
  kj::Promise<void> stopServing(NamespaceRegistration r) override { co_await io.visit("stop " + tag(r.namespaceId)); }
  kj::Promise<void> purgeData(std::string id) override {
    co_await io.visit("w purge " + tag(id));
    b.nonempty.erase(id);
  }
  kj::Promise<void> abortUploads(std::string id) override { co_await io.visit("w abort " + tag(id)); }
  kj::Promise<void> removeFromManifest(NamespaceRegistration r) override {
    co_await io.visit("w unmap " + tag(r.namespaceId));
  }
  kj::Promise<void> removeRecords(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<bool> permanentlyDeleted(std::string tenant) override {
    co_await io.visit("permanent " + tenant);
    co_return b.deleted.contains(tenant);
  }
  kj::Promise<bool> hasDataOrUploads(std::string id) override {
    co_await io.visit("data " + tag(id));
    co_return b.nonempty.contains(id);
  }
};

struct World {
  Bucket b;
  Trace io;
  Storage storage{b, io};
  Maintenance maintenance{b, io};
  Names names{b, io};
  ManifestContentGraph graph;
  std::unique_ptr<TenantMaintenance> job = std::make_unique<TenantMaintenance>(storage, maintenance, names, graph);

  void restart() { job = std::make_unique<TenantMaintenance>(storage, maintenance, names, graph); }
  // One complete sweep pass. Returns the number of pages.
  unsigned pass(kj::WaitScope& wait, const std::string& tenant, uint32_t limit = 100) {
    std::string token;
    unsigned pages = 0;
    do {
      token = job->sweep(tenant, token, limit).wait(wait);
      ++pages;
    } while (!token.empty());
    return pages;
  }
};

const std::string X = nsid('d'), Y = nsid('e');

// §7.2 system hint repair: only the hint, only from a verified revision,
// and a publication that overtakes the repair wins.
void repairs(kj::WaitScope& wait) {
  {
    World w;
    w.b.commit("default", 1);
    w.b.hints.erase("default");
    w.io.pauseAt = "w hint default/1";
    auto repair = w.job->repair("default", "", 10);
    repair.poll(wait);
    check(w.io.paused(), "repair did not reach its hint write");
    w.b.commit("default", 2);
    w.io.resume();
    check(repair.wait(wait).empty(), "repair returned a continuation");
    check(w.b.hints.at("default") == 2, "a stale repair left the hint at 1");
    check(w.b.history.at("default").size() == 2, "repair changed a manifest");
  }
  {
    World w;
    w.b.commit("a", 1);
    w.b.commit("a", 2);
    w.b.hints["a"] = 1;
    w.job->repair("a", "", 10).wait(wait);
    check(w.b.hints.at("a") == 2, "repair trusted a stale hint");
    auto writes = w.io.count("w ");
    w.job->repair("a", "", 10).wait(wait);
    check(w.io.count("w ") == writes, "repair rewrote a correct hint");
  }
  for (int stop = 0; stop < 3; ++stop) {
    World w;
    w.b.commit("a", 1);
    if (stop == 0) w.b.commit("a", 2).status = "deleting";
    if (stop == 1) w.b.deleted.insert("a");
    if (stop == 2) w.b.tenants.erase("a");
    w.b.hints.erase("a");
    check(w.job->repair("a", "", 10).wait(wait).empty() && w.io.count("w ") == 0, "repair of a stopped tenant wrote");
  }
}

// A repair overtaken at every hint write stops after four writes. The §5
// read still finds the latest revision and a later repair writes its hint.
void hintRounds(kj::WaitScope& wait) {
  World w;
  w.b.commit("a", 1);
  w.b.hints.erase("a");
  for (uint64_t n = 1; n <= MAINTENANCE_HINT_ROUNDS + 1; ++n) {
    w.io.on["w hint a/" + std::to_string(n)] = [&w, n] { w.b.commit("a", n + 1); };
  }
  check(w.job->repair("a", "", 10).wait(wait).empty(), "repair returned a continuation");
  check(w.io.count("w hint") == MAINTENANCE_HINT_ROUNDS, "repair did not stop after four writes");
  uint64_t latest = MAINTENANCE_HINT_ROUNDS + 1;
  check(w.b.hints.at("a") == latest - 1 && w.b.history.at("a").rbegin()->first == latest, "repair was not overtaken");
  w.io.on.clear();
  check(w.job->repair("a", "", 10).wait(wait).empty(), "repair returned a continuation");
  check(w.b.hints.at("a") == latest && w.io.count("w hint") == MAINTENANCE_HINT_ROUNDS + 1,
      "the §5 read lost the latest revision");
  check(w.b.history.at("a").size() == latest, "repair changed a manifest");
}

// §7.2: every page is admitted by its own check of the tenant. A deleting
// revision stops ordinary pages, and the deletion cleanup still runs.
void admission(kj::WaitScope& wait) {
  for (bool duringPage: {true, false}) {
    World w;
    auto v = version("a", "one", "v");
    w.b.deploy(v);
    addVersion(w.b.commit("a", 1), v, "v");
    w.b.put(module("a", "old-1"));
    w.b.put(module("a", "old-2"));
    w.b.registerNamespace(X, "a");
    auto deleting = [&] { w.b.commit("a", 2).status = "deleting"; };
    if (duringPage) w.io.on["scan a"] = deleting;
    auto token = w.job->sweep("a", "", 1).wait(wait);
    check(!token.empty(), "the first page ended the pass");
    if (!duringPage) deleting();
    auto scans = w.io.count("scan a");
    check(w.job->sweep("a", token, 1).wait(wait).empty(), "a deleting tenant kept its pass");
    check(w.io.count("scan a") == scans, "an ordinary page after a deleting revision");
    check(w.io.count("w ") == 0, "a deleting tenant got a write");
    // The permanent mark and the purge of the manifests leave the
    // registration to the deletion cleanup, which stays enabled.
    w.b.purgeTenant("a");
    w.restart();
    w.pass(wait, "a", 1);
    check(w.b.marks.contains(X) && w.io.count("announce d") == 1, "deletion cleanup did not run");
  }
}

// S1 guard: one guard for the whole pass, across calls and restarts.
void repeats(kj::WaitScope& wait) {
  World w;
  w.b.commit("a", 1);
  w.b.registerNamespace(X, "a");
  std::map<std::string, std::string> next{{"", "A"}, {"A", "B"}, {"B", "A"}};
  w.maintenance.script = [&](const std::string& cursor) {
    MaintenancePage page;
    page.continuation = next.at(cursor);
    return page;
  };
  check(w.job->sweep("a", "", 10).wait(wait) == "A", "first continuation");
  check(w.job->sweep("a", "A", 10).wait(wait) == "B", "second continuation");
  check(mentions(fails(w.job->sweep("a", "B", 10), wait), "repeats a cursor"), "A -> B -> A passed the guard");
  w.restart();
  check(w.job->sweep("a", "A", 10).wait(wait) == "B", "resumed continuation");
  check(mentions(fails(w.job->sweep("a", "B", 10), wait), "repeats a cursor"), "a resumed pass lost its seed");
  check(w.maintenance.unreferenced.empty() && w.b.marks.empty() && w.io.count("w ") == 0,
      "a partial listing settled something");
}

// Pruning: one removal at a time from the smallest, each confirmed gone
// before the next, never the latest two. A late low PUT goes next time.
void pruning(kj::WaitScope& wait) {
  for (uint64_t latest = 3; latest <= 6; ++latest) {
    for (size_t pageSize = 1; pageSize <= 3; ++pageSize) {
      World w;
      w.storage.pageSize = pageSize;
      for (uint64_t n = 1; n <= latest; ++n) w.b.commit("a", n, n % 2 ? writerA : writerB);
      auto late = w.b.history.at("a").at(1);
      bool secondPage = pageSize + 2 <= latest;
      w.io.on["list a>0@" + std::to_string(pageSize)] = [&] { w.b.history["a"].emplace(1, late); };
      // A paused sweep of the same tenant does not take part.
      w.io.pauseAt = "scan a";
      auto sweep = w.job->sweep("a", "", 100);
      sweep.poll(wait);
      check(w.io.paused(), "sweep did not pause");
      w.job->prune("a", 2).wait(wait);
      std::vector<uint64_t> expected;
      for (uint64_t n = 1; n + 2 <= latest; ++n) expected.push_back(n);
      check(w.maintenance.removals == expected, "removed the wrong revisions or out of order");
      // Each removal is confirmed gone before the next is sent.
      std::vector<std::string> order;
      for (auto& op: w.io.ops) {
        if (op.starts_with("w remove ") || op.starts_with("age " + manifestsPrefix("a"))) order.push_back(op);
      }
      for (size_t i = 0; i < expected.size(); ++i) {
        check(order.size() == 2 * expected.size() && order[2 * i] == "w remove a/" + std::to_string(expected[i]) &&
            order[2 * i + 1] == "age " + key(ManifestKey{"a", expected[i]}), "removal not confirmed in turn");
      }
      auto& kept = w.b.history.at("a");
      check(kept.contains(latest) && kept.contains(latest - 1), "pruned one of the latest two");
      check(kept.contains(1) == secondPage, "the late PUT was not where expected");
      w.io.resume();
      sweep.wait(wait);
      w.maintenance.removals.clear();
      w.io.on.clear();
      w.job->prune("a", 2).wait(wait);
      check(w.maintenance.removals == (secondPage ? std::vector<uint64_t>{1} : std::vector<uint64_t>{}),
          "the late low revision stayed");
      check(kept.size() == 2, "history not pruned to the latest two");
    }
  }
  // A lost answer is not resent. A removal that did not take effect stops the job.
  World w;
  for (uint64_t n = 1; n <= 5; ++n) w.b.commit("a", n);
  w.io.on["w remove a/1"] = [&] { w.maintenance.loseAnswer = true; };
  fails(w.job->prune("a", 2), wait);
  check(w.maintenance.removals == std::vector<uint64_t>{1}, "a lost removal was resent");
  w.maintenance.stuck.insert(2);
  check(mentions(fails(w.job->prune("a", 2), wait), "still listed"), "an unconfirmed removal passed");
  check(w.maintenance.removals == (std::vector<uint64_t>{1, 2}), "removal past an unconfirmed one");
  w.maintenance.stuck.clear();
  w.job->prune("a", 2).wait(wait);
  check(w.maintenance.removals == (std::vector<uint64_t>{1, 2, 2, 3}), "pruning did not resume in order");
  check(mentions(fails(w.job->prune("a", 1), wait), "latest two"), "kept fewer than two");
}

// A writer under §6.1. It reads its base, refreshes each new object that
// is missing or older than half the sweep age, and confirms every hash. It
// creates the next revision only if absent, and after a definite loss it
// prepares again against the new base. Its second look reads every new
// object back, verifies it and uploads it again if missing or corrupt.
// Only then does it publish current. Every object here is new to its base.
struct Writer {
  World& w;
  std::string name, id, label;
  Version v;
  uint64_t base = 0, revision = 0;
  unsigned reuploads = 0;
  std::array<const CodeObject*, 3> objects() const { return {&v.script, &v.directory, &v.root}; }
  kj::Promise<void> prepare() {
    co_await w.io.visit(name + " prepare");
    base = w.b.history.at("a").rbegin()->first;
    for (auto object: objects()) {
      auto age = co_await w.storage.ageMs(object->key);
      if (!age || *age > AGE / 2) co_await w.storage.upload(*object);
      auto stored = co_await w.storage.fetch(object->key);
      check(stored && verifyContent(stored->content), "preparation found no verified copy");
    }
  }
  // False after a definite loss.
  kj::Promise<bool> commit() {
    co_await w.io.visit(name + " commit");
    auto& revisions = w.b.history.at("a");
    if (revisions.contains(base + 1)) co_return false;
    Manifest m = revisions.at(base);
    m.revision = base + 1;
    m.writer = id;
    addVersion(m, v, label);
    revisions.emplace(base + 1, m);
    revision = base + 1;
    co_return true;
  }
  kj::Promise<void> look() {
    co_await w.io.visit(name + " second look");
    for (auto object: objects()) {
      auto stored = co_await w.storage.fetch(object->key);
      if (!stored || key(stored->content.key) != key(object->key) || !verifyContent(stored->content)) {
        ++reuploads;
        co_await w.storage.upload(*object);
      }
    }
  }
  kj::Promise<void> publish() { return w.storage.publishCurrent(ManifestKey{"a", revision}); }
};

// Old unreferenced content is reported after an age check, a reference
// check and a second age read. Two writers introduce that staged content
// under §6.1 while a sweep is paused on one of its objects. The second
// writer loses revision 2 and prepares again. The sweep resumes before,
// between and after every step. Nothing in the sweep deletes content.
void writers(kj::WaitScope& wait) {
  for (char target: {'A', 'B'}) {
    for (std::string pause: {"age ", "refs "}) {
      for (int resumeAt = 0; resumeAt <= 10; ++resumeAt) {
        World w;
        auto v1 = version("a", "one", "v1");
        auto a = version("a", "first", "va");
        auto b = version("a", "second", "vb");
        w.b.deploy(v1);
        addVersion(w.b.commit("a", 1), v1, "v1");
        // Staged code of interrupted changes, old and unreferenced.
        w.b.deploy(a);
        w.b.deploy(b);
        auto young = module("a", "young");
        w.b.put(young, AGE / 2);
        std::map<std::string, char> staged;
        for (auto object: {&a.script, &a.directory, &a.root}) staged[key(object->key)] = 'A';
        for (auto object: {&b.script, &b.directory, &b.root}) staged[key(object->key)] = 'B';
        Writer first{w, "first", writerA, "va", a}, second{w, "second", writerB, "vb", b};
        auto paused = key((target == 'A' ? a : b).script.key);
        w.io.pauseAt = pause + paused;
        auto sweep = w.job->sweep("a", "", 100);
        sweep.poll(wait);
        check(w.io.paused(), "sweep did not pause");
        auto lost = [](bool won) { check(!won, "a stale commit won"); };
        auto won = [](bool won) { check(won, "a commit lost"); };
        std::function<kj::Promise<void>()> steps[] = {
            [&] { return first.prepare(); },
            [&] { return second.prepare(); },
            [&] { return first.commit().then(won); },
            [&] { return second.commit().then(lost); },
            [&] { return second.prepare(); },
            [&] { return second.commit().then(won); },
            [&] { return first.look(); },
            [&] { return second.look(); },
            [&] { return first.publish(); },
            [&] { return second.publish(); }};
        for (int step = 0; step <= 10; ++step) {
          if (step == resumeAt) {
            w.io.resume();
            check(sweep.wait(wait).empty(), "one page expected");
            check(w.maintenance.removals.empty() && w.b.marks.empty(), "the sweep submitted a delete");
          }
          if (step < 10) steps[step]().wait(wait);
        }
        // An object read before the pause was old and unreferenced. One
        // read at the resume is reported only before its writer's refresh
        // (step 0 for the first writer, step 1 for the second).
        std::vector<std::string> expected;
        for (auto& [name, writer]: staged) {
          bool atResume = name >= paused;
          bool refreshed = resumeAt > (writer == 'A' ? 0 : 1);
          if (!atResume || !refreshed) expected.push_back(name);
          bool firstReadAtResume = name > paused || (name == paused && pause == "age ");
          if (firstReadAtResume && refreshed) {
            check(w.io.count("refs " + name) == 0, "a refreshed object went to the reference check");
          }
        }
        check(w.maintenance.unreferenced == expected, "wrong unreferenced report");
        if (w.io.count("refs " + paused)) {
          check(w.io.position("age " + paused) < w.io.position("refs " + paused), "references checked first");
        }
        check(w.io.count("age " + key(young.key)) == 0 && w.io.count("refs " + key(young.key)) == 0,
            "young content was checked");
        check(first.reuploads == 0 && second.reuploads == 0, "a second look found content missing");
        for (auto& [name, writer]: staged) {
          check(w.b.content.contains(name) && verifyContent(w.b.content.at(name)), "content went missing");
        }
        check(first.revision == 2 && second.revision == 3 && w.b.hints.at("a") == 3, "unexpected publication");
        check(w.maintenance.removals.empty() && w.io.count("w remove") == 0 && w.b.marks.empty(),
            "the sweep submitted a delete");
      }
    }
  }
  // A concurrent purge of the tenant leaves another tenant's copy alone.
  World w;
  auto v1 = version("a", "one", "v1");
  auto stale = version("a", "stale", "v2");
  auto shared = version("b", "stale", "v");
  w.b.deploy(v1);
  w.b.put(stale.script);
  addVersion(w.b.commit("a", 1), v1, "v1");
  w.b.deploy(shared);
  addVersion(w.b.commit("b", 1), shared, "v");
  auto bytesOf = [&](const std::string& tenant) {
    std::map<std::string, std::string> out;
    for (auto& [name, object]: w.b.content) {
      if (object.key.tenantId == tenant) out[name] = object.bytes;
    }
    return out;
  };
  auto before = bytesOf("b");
  w.io.pauseAt = "refs " + key(stale.script.key);
  auto sweep = w.job->sweep("a", "", 100);
  sweep.poll(wait);
  check(w.io.paused(), "sweep did not pause");
  w.b.purgeTenant("a");
  w.io.resume();
  sweep.wait(wait);
  w.pass(wait, "b");
  check(bytesOf("b") == before && w.maintenance.unreferenced.empty(), "another tenant changed or was reported");
  check(w.maintenance.removals.empty() && w.io.count("w ") == 0, "the sweep submitted a delete");
}

// The graph walked before page one filters candidates only while its
// revision is the latest. After that the latest references decide, for
// content that aged while referenced too.
void staleFilter(kj::WaitScope& wait) {
  World w;
  auto v0 = version("a", "zero", "v0");
  auto v1 = version("a", "one", "v1");
  w.b.deploy(v0);
  w.b.deploy(v1);
  auto& m = w.b.commit("a", 1);
  addVersion(m, v0, "v0");
  addVersion(m, v1, "v1");
  DatabaseEntry db;
  db.id = nsid('1');
  db.createdRevision = 1;
  m.databases["db"] = db;
  w.b.registerNamespace(nsid('1'), "a", OLD, NamespaceRegistration::DATABASE);
  auto token = w.job->sweep("a", "", 1).wait(wait);
  auto M = key(v1.script.key);
  check(!token.empty() && w.io.count("age " + M) == 0, "the module was on page one");
  w.b.commit("a", 2).workers["worker"].versions.erase("v1");
  while (!token.empty()) token = w.job->sweep("a", token, 1).wait(wait);
  auto& reported = w.maintenance.unreferenced;
  check(std::find(reported.begin(), reported.end(), M) != reported.end(), "a dropped reference was trusted");
  for (auto object: {&v0.script, &v0.directory, &v0.root}) {
    auto name = key(object->key);
    check(w.io.count("refs " + name) == 1, "kept content skipped the reference check");
    check(std::find(reported.begin(), reported.end(), name) == reported.end(), "referenced content was reported");
  }
}

// X is published young in revision 2 and ages while referenced. After the
// sweep's first age read, one writer uploads identical X again and another
// drops its last reference in revision 3, so the reference check finds
// none. The first writer publishes X again 10 ms after its refresh, and the
// second age read comes when that copy is older than the first read was.
// X was never old and unreferenced at once. Store ages have whole-second
// resolution, so the ages are seconds apart.
void replacedDuringCheck(kj::WaitScope& wait) {
  World w;
  auto v1 = version("a", "one", "v1");
  auto x = version("a", "x", "vx");
  w.b.deploy(v1);
  auto& m = w.b.commit("a", 1);
  addVersion(m, v1, "v1");
  DatabaseEntry db;
  db.id = nsid('1');
  db.createdRevision = 1;
  m.databases["db"] = db;
  w.b.registerNamespace(nsid('1'), "a", OLD, NamespaceRegistration::DATABASE);
  auto token = w.job->sweep("a", "", 1).wait(wait);
  check(!token.empty(), "one page only");
  w.b.deploy(x, 0);
  addVersion(w.b.commit("a", 2), x, "vx");
  w.b.now += 5000;
  auto X1 = key(x.script.key);
  w.io.pauseAt = "refs " + X1;
  bool interleaved = false;
  while (!token.empty()) {
    auto page = w.job->sweep("a", token, 1);
    page.poll(wait);
    if (w.io.paused()) {
      interleaved = true;
      w.storage.upload(x.script).wait(wait);
      w.b.commit("a", 3, writerB).workers["worker"].versions.erase("vx");
      w.io.on["age " + X1] = [&] {
        w.b.now += 10;
        addVersion(w.b.commit("a", 4), x, "vx");
        w.b.now += 4991;
      };
      w.io.resume();
    }
    token = page.wait(wait);
  }
  auto& reported = w.maintenance.unreferenced;
  check(interleaved && w.io.count("age " + X1) == 2 && w.b.age(X1) == 5001, "the order did not happen");
  check(std::find(reported.begin(), reported.end(), X1) == reported.end(),
      "reported an object that was never old and unreferenced at once");
}

// Store ages are whole seconds. A writer refreshes staged X 1 ms before a
// second boundary, and the sweep reads its age 50 ms later. X reads as one
// second old but is not old, so it is not reported. The version's other
// staged content is old and is reported.
void roundedAges(kj::WaitScope& wait) {
  World w;
  w.b.wholeSeconds = true;
  w.b.now = 19999;
  auto v1 = version("a", "one", "v1");
  auto x = version("a", "x", "vx");
  w.b.deploy(v1);
  w.b.deploy(x);
  addVersion(w.b.commit("a", 1), v1, "v1");
  auto X1 = key(x.script.key);
  w.storage.upload(x.script).wait(wait);
  w.b.now += 50;
  w.pass(wait, "a");
  auto& reported = w.maintenance.unreferenced;
  check(w.b.age(X1) == 1000 && w.io.count("refs " + X1) == 1, "the order did not happen");
  check(std::find(reported.begin(), reported.end(), key(x.directory.key)) != reported.end(),
      "old unreferenced content was not reported");
  check(std::find(reported.begin(), reported.end(), X1) == reported.end(), "a copy written 51 ms ago was reported");
}

// The store clock runs 200 ms ahead of the local clock during the check.
// Revision 2 lands while the page is listed, so the walked graph filters
// nothing. The reference check of old, referenced X starts at store time
// 20.980 s. X is refreshed and dropped at 20.990 s, the check finds no
// reference, and X is published again. The second age read comes at
// 22.000 s, when 820 local ms have passed. X was unreferenced only while
// young and is not reported.
void fastStoreClock(kj::WaitScope& wait) {
  World w;
  w.b.wholeSeconds = true;
  w.b.now = 20980;
  auto x = version("a", "x", "vx");
  w.b.deploy(x);
  addVersion(w.b.commit("a", 1), x, "vx");
  auto X1 = key(x.script.key);
  w.maintenance.script = [&](const std::string&) {
    addVersion(w.b.commit("a", 2), x, "vx");
    MaintenancePage page;
    page.entries = {{x.script.key, w.b.age(X1)}};
    return page;
  };
  w.io.pauseAt = "refs " + X1;
  auto sweep = w.job->sweep("a", "", 100);
  sweep.poll(wait);
  check(w.io.paused(), "the reference check was not reached");
  auto start = w.storage.monotonicMs();
  w.b.now += 10;
  w.storage.upload(x.script).wait(wait);
  w.b.commit("a", 3).workers["worker"].versions.erase("vx");
  w.io.on["age " + X1] = [&] {
    addVersion(w.b.commit("a", 4), x, "vx");
    w.b.now += 1010;
    w.b.lag += 200;
  };
  w.io.resume();
  sweep.wait(wait);
  check(w.b.age(X1) == 2000 && w.storage.monotonicMs() - start == 820 && w.io.count("age " + X1) == 2,
      "the order did not happen");
  check(w.maintenance.unreferenced.empty(), "reported an object that was unreferenced only while young");
}

// The page is admitted and the graph walked under revision 1, which refers
// to old X and not to old Y. Before the listing, revision 2 drops X and
// revision 3 publishes a refreshed Y, which then ages. The page returns Y
// before X.
void changeBeforeListing(kj::WaitScope& wait) {
  World w;
  auto vx = version("a", "x", "vx");
  auto vy = version("a", "y", "vy");
  w.b.deploy(vx);
  w.b.deploy(vy);
  addVersion(w.b.commit("a", 1), vx, "vx");
  auto X1 = key(vx.script.key), Y1 = key(vy.script.key);
  w.maintenance.script = [&](const std::string&) {
    w.b.commit("a", 2).workers["worker"].versions.erase("vx");
    w.b.deploy(vy, 0);
    addVersion(w.b.commit("a", 3), vy, "vy");
    w.b.now += OLD;
    MaintenancePage page;
    page.entries = {{vy.script.key, w.b.age(Y1)}, {vx.script.key, w.b.age(X1)}};
    return page;
  };
  w.pass(wait, "a");
  check(w.io.count("refs " + Y1) == 1, "Y skipped the reference check");
  check(w.maintenance.unreferenced == std::vector<std::string>{X1}, "the walked graph hid a dropped reference");
}

// Corrupt bytes under the same key and age are damage of every version
// that reaches them.
void corruption(kj::WaitScope& wait) {
  World w;
  auto v2 = version("a", "two", "v2");
  auto v3 = version("a", "two", "v3");
  w.b.deploy(v2);
  w.b.deploy(v3);
  auto& m = w.b.commit("a", 1);
  addVersion(m, v2, "v2");
  addVersion(m, v3, "v3");
  w.b.content.at(key(v2.script.key)).bytes = "tampered";
  w.pass(wait, "a");
  check(w.maintenance.missing ==
      std::vector<std::string>{"a worker/v2 " + key(v2.script.key), "a worker/v3 " + key(v2.script.key)},
      "corrupt content not reported for each version");
}

// A deletion committed in the manifest still names its namespace until the
// §9 flow removes the mapping. Each such reference is reported.
void deletingMappings(kj::WaitScope& wait) {
  World w;
  auto& m = w.b.commit("a", 1);
  m.workers["worker"].namespaces["Gone"] = {nsid('5'), 1, "deleting", 1024};
  m.workers["worker"].namespaces["Absent"] = {nsid('7'), 1, "deleting", 1024};
  DatabaseEntry db;
  db.id = nsid('6');
  db.createdRevision = 1;
  db.status = "deleting";
  m.databases["old"] = db;
  w.b.registerNamespace(nsid('5'), "a");
  w.b.registerNamespace(nsid('6'), "a", OLD, NamespaceRegistration::DATABASE);
  w.b.marks = {nsid('5'), nsid('6')};
  w.maintenance.script = [](const std::string&) { return MaintenancePage{}; };
  w.pass(wait, "a");
  auto reported = w.maintenance.damaged;
  std::sort(reported.begin(), reported.end());
  check(reported == (std::vector<std::string>{"a 5", "a 6", "a 7"}), "a deleting mapping was not reported");
  check(w.io.count("w ") == 0, "the sweep wrote");
}

// A deleting mapping's mark is retired with its registration (§9 steps 5
// and 6) between the sweep's registration read and its mark lookup. The
// registration was never usable during the pass.
void retiredDuringCheck(kj::WaitScope& wait) {
  World w;
  auto& m = w.b.commit("a", 1);
  m.workers["worker"].namespaces["Gone"] = {nsid('5'), 1, "deleting", 1024};
  w.b.registerNamespace(nsid('5'), "a");
  w.b.marks = {nsid('5')};
  w.maintenance.script = [](const std::string&) { return MaintenancePage{}; };
  w.io.pauseAt = "mark? 5";
  auto sweep = w.job->sweep("a", "", 100);
  sweep.poll(wait);
  check(w.io.paused(), "the mark lookup was not reached");
  w.b.marks.erase(nsid('5'));
  w.b.namespaces.erase(nsid('5'));
  w.io.resume();
  sweep.wait(wait);
  check(w.maintenance.damaged == std::vector<std::string>{"a 5"}, "a retired registration was taken as usable");
}

// Every pass reports damage of the latest revision even with an empty
// candidate page, and later pages read nothing for it.
void damage(kj::WaitScope& wait) {
  World w;
  auto v1 = version("a", "one", "v1");
  auto v2 = version("a", "two", "v2");
  w.b.deploy(v1);
  w.b.deploy(v2);
  auto& m = w.b.commit("a", 1);
  addVersion(m, v1, "v1");
  addVersion(m, v2, "v2");
  DatabaseEntry db;
  db.id = nsid('1');
  db.createdRevision = 1;
  m.databases["db"] = db;
  DatabaseEntry marked = db;
  marked.id = nsid('4');
  m.databases["marked"] = marked;
  m.workers["worker"].namespaces["Missing"] = {nsid('2'), 1, "active", 1024};
  m.workers["worker"].namespaces["Foreign"] = {nsid('3'), 1, "active", 1024};
  w.b.registerNamespace(nsid('1'), "a", OLD, NamespaceRegistration::DATABASE);
  w.b.registerNamespace(nsid('3'), "b");
  w.b.registerNamespace(nsid('4'), "a", OLD, NamespaceRegistration::DATABASE);
  w.b.marks.insert(nsid('4'));  // earlier damage: a mark on a live namespace
  w.b.content.erase(key(v1.script.key));
  auto damaged = std::vector<std::string>{"a 4", "a 2", "a 3"};
  std::sort(damaged.begin(), damaged.end());
  auto sorted = [](std::vector<std::string> values) {
    std::sort(values.begin(), values.end());
    return values;
  };

  for (bool empty: {false, true}) {
    w.maintenance.missing.clear();
    w.maintenance.damaged.clear();
    if (empty) w.maintenance.script = [](const std::string&) { return MaintenancePage{}; };
    std::string token;
    unsigned pages = 0;
    do {
      auto from = w.io.ops.size();
      token = w.job->sweep("a", token, 1).wait(wait);
      if (pages++ == 0) continue;
      for (size_t i = from; i < w.io.ops.size(); ++i) {
        auto& op = w.io.ops[i];
        check(op.starts_with("deleted a") || op.starts_with("registered a") || op.starts_with("hint a") ||
            op.starts_with("read a/") || op.starts_with("list a>") || op == "writer check" || op == "scan a",
            "unrelated operation on a later page: " + op);
      }
    } while (!token.empty());
    check(empty ? pages == 1 : pages > 5, "unexpected page count");
    check(w.maintenance.missing == std::vector<std::string>{"a worker/v1 " + key(v1.script.key)}, "missing content");
    check(sorted(w.maintenance.damaged) == damaged, "registration damage");
  }
  w.maintenance.script = nullptr;
  check(w.io.count("w ") == 0 && w.b.marks.size() == 1, "the sweep wrote");

  // An interrupted repair re-adds one object, and another goes missing late.
  w.b.put(v1.script);
  w.b.content.erase(key(v2.directory.key));
  w.maintenance.missing.clear();
  w.maintenance.damaged.clear();
  w.pass(wait, "a", 3);
  check(w.maintenance.missing == std::vector<std::string>{"a worker/v2 " + key(v2.directory.key)}, "late damage");
  check(sorted(w.maintenance.damaged) == damaged, "damage reported once");
  // Redeploying and re-adding clears every report.
  w.b.put(v2.directory);
  w.b.registerNamespace(nsid('2'), "a");
  auto& fixed = w.b.commit("a", 2);
  fixed.databases.erase("marked");
  fixed.workers["worker"].namespaces.erase("Foreign");
  w.maintenance.missing.clear();
  w.maintenance.damaged.clear();
  w.pass(wait, "a", 3);
  check(w.maintenance.missing.empty() && w.maintenance.damaged.empty(), "repaired damage still reported");
  check(w.io.count("w ") == 0, "the sweep wrote");
}

// The tenant revision an introducing writer reads as its base.
struct Bases final: NamespaceRevisions {
  Bucket& b;
  explicit Bases(Bucket& b): b(b) {}
  kj::Promise<NamespaceBase> current(std::string tenant) override {
    auto& revisions = b.history[tenant];
    co_return NamespaceBase{revisions.empty() ? 0 : revisions.rbegin()->first, b.deleted.contains(tenant)};
  }
};

// Publishes the next revision after its base with the new class mapped,
// once the test releases it, unless another writer took that slot.
struct Introduction {
  World& w;
  kj::Own<kj::PromiseFulfiller<void>> release;
  PublishNamespace publish() {
    return [this](uint64_t base, NamespaceRegistration r) -> kj::Promise<std::optional<NamespaceRegistration>> {
      auto pair = kj::newPromiseAndFulfiller<void>();
      release = kj::mv(pair.fulfiller);
      return pair.promise.then([this, base, r]() -> std::optional<NamespaceRegistration> {
        if (w.b.history.at("a").contains(base + 1)) return std::nullopt;
        w.b.commit("a", base + 1).workers["worker"].namespaces["Counter"] = {r.namespaceId, base + 1, "active", r.shards};
        return r;
      });
    };
  }
  kj::Promise<std::optional<NamespaceRegistration>> start(Bases& bases) {
    return introduceNamespace(w.names, bases, "a", NamespaceRegistration::CLASS, 1024, 5, publish());
  }
};

// §6.1 orphan registrations of a live tenant wait for a later revision.
void introductions(kj::WaitScope& wait) {
  {
    // The introduction held against revision 1 wins after the sweep observed it.
    World w;
    Bases bases(w.b);
    Introduction intro{w};
    w.b.commit("a", 1);
    w.names.ids = {X};
    auto attempt = intro.start(bases);
    attempt.poll(wait);
    check(intro.release.get() != nullptr, "introduction not held");
    w.b.setAge(key(NamespaceKey{X, false}), OLD);
    w.pass(wait, "a");
    check(w.io.count("w mark") == 0, "marked before a later revision");
    intro.release->fulfill();
    auto won = attempt.wait(wait);
    check(won && won->namespaceId == X && maps(w.b.history.at("a").at(2), X), "the introduction did not win");
    w.b.commit("a", 3, writerB);
    check(maps(w.b.history.at("a").at(3), X), "the second client's write lost the mapping");
    w.b.nonempty.insert(X);  // a second client writes data to X
    w.pass(wait, "a");
    check(w.b.marks.empty() && w.io.count("w mark") == 0, "marked an introduced namespace");
    check(w.b.nonempty.contains(X) && w.io.count("w purge d") == 0, "the second client's data did not survive");
    check(w.maintenance.damaged.empty(), "damage reported for a live namespace");
    w.b.namespaces.erase(X);
    w.pass(wait, "a");
    check(w.maintenance.damaged == std::vector<std::string>{"a d"}, "a missing registration was not reported");
  }
  {
    // A competitor takes revision 2, the held attempt is delivered and
    // loses, and an unrelated revision 3 permits cleanup after rechecks.
    World w;
    Bases bases(w.b);
    Introduction intro{w};
    w.b.commit("a", 1);
    w.names.ids = {X, Y};
    auto stale = intro.start(bases);
    stale.poll(wait);
    check(intro.release.get() != nullptr, "introduction not held");
    w.b.setAge(key(NamespaceKey{X, false}), OLD);
    w.b.commit("a", 2, writerB);
    w.pass(wait, "a");
    intro.release->fulfill();
    check(!stale.wait(wait), "the stale attempt won");
    w.pass(wait, "a");
    check(w.io.count("w mark") == 0, "marked without a later revision");
    w.b.commit("a", 3, writerB);
    w.io.pauseAt = "w mark d";
    auto sweep = w.job->sweep("a", "", 100);
    sweep.poll(wait);
    check(w.io.paused(), "no mark after an unrelated revision");
    auto mark = w.io.ops.size() - 1;
    auto age = w.io.position("age " + key(NamespaceKey{X, false}));
    check(age < w.io.position("data d") && w.io.position("data d") < w.io.position("retained d") &&
        w.io.position("retained d") < mark, "orphan checks out of order");
    // The writer recomputes against revision 3 while the mark waits.
    auto again = intro.start(bases);
    again.poll(wait);
    check(intro.release.get() != nullptr, "recomputation not held");
    intro.release->fulfill();
    auto proposal = again.wait(wait);
    auto& four = w.b.history.at("a").at(4);
    check(proposal && proposal->namespaceId == Y && maps(four, Y) && !maps(four, X), "the new proposal kept X");
    check(w.io.count("w register d") == 1, "a second create for X was sent");
    w.io.resume();
    sweep.wait(wait);
    check(w.b.marks == std::set<std::string>{X} && w.io.count("announce d") == 1, "orphan not marked once");
    check(w.io.count("w unmap d") == 1, "the deletion flow skipped the manifest step");
  }
}

std::string numbered(unsigned n) {
  static const char digits[] = "0123456789abcdef";
  std::string id(64, '0');
  for (auto i = id.size(); n; n /= 16) id[--i] = digits[n % 16];
  return id;
}

// A full candidate table never lets one tenant's orphans keep another
// tenant's from being checked.
void crowding(kj::WaitScope& wait) {
  const auto C = MAINTENANCE_ORPHAN_CANDIDATES;
  {
    // Tenant A holds C old empty orphans and B one. Both advance between
    // passes, and every orphan is cleaned.
    World w;
    w.b.commit("a", 1);
    w.b.commit("b", 1);
    for (unsigned n = 1; n <= C; ++n) w.b.registerNamespace(numbered(n), "a");
    w.b.registerNamespace(numbered(C + 1), "b");
    for (uint64_t round = 2; round <= 8 && w.b.marks.size() < C + 1; ++round) {
      w.pass(wait, "a", 1000);
      w.pass(wait, "b", 1000);
      w.b.commit("a", round);
      w.b.commit("b", round);
    }
    check(w.b.marks.size() == C + 1, "orphans starved in a full table");
  }
  {
    // Quiet A holds 2C orphans in two halves. A is swept once, then B, A,
    // A, A repeat while only B advances. B is cleaned, and so is all of A
    // once A advances.
    World w;
    w.b.commit("a", 1);
    w.b.commit("b", 1);
    for (unsigned n = 1; n <= 2 * C; ++n) w.b.registerNamespace(numbered(n), "a");
    auto other = numbered(2 * C + 1);
    w.b.registerNamespace(other, "b");
    w.pass(wait, "a", 1000);
    for (uint64_t round = 2; round <= 6 && !w.b.marks.contains(other); ++round) {
      w.pass(wait, "b", 1000);
      w.b.commit("b", round);
      for (int i = 0; i < 3; ++i) w.pass(wait, "a", 1000);
    }
    check(w.b.marks == std::set<std::string>{other}, "a quiet tenant starved another");
    for (uint64_t round = 2; round <= 8 && w.b.marks.size() < 2 * C + 1; ++round) {
      w.b.commit("a", round);
      w.pass(wait, "a", 1000);
    }
    check(w.b.marks.size() == 2 * C + 1, "the quiet tenant was not cleaned after advancing");
  }
  {
    // C quiet tenants hold one candidate each. A tenant with a permanent
    // deletion mark needs no slot (§6.3).
    World w;
    for (unsigned n = 1; n <= C; ++n) {
      auto tenant = "t" + std::to_string(n);
      w.b.commit(tenant, 1);
      w.b.registerNamespace(numbered(n), tenant);
      w.pass(wait, tenant, 10);
    }
    auto gone = numbered(C + 1);
    w.b.commit("d", 1);
    w.b.registerNamespace(gone, "d");
    w.b.purgeTenant("d");
    w.pass(wait, "d", 10);
    check(w.b.marks == std::set<std::string>{gone}, "a deleted tenant's orphan waited for a slot");
    // A live newcomer waits and takes no tenant's last candidate. The
    // first tenant advances, its candidate is checked, and the newcomer
    // gets the freed slot.
    auto late = numbered(C + 2);
    w.b.commit("n", 1);
    w.b.registerNamespace(late, "n");
    w.pass(wait, "n", 10);
    w.b.commit("t1", 2);
    w.pass(wait, "t1", 10);
    check(w.b.marks.contains(numbered(1)), "a newcomer took another tenant's last candidate");
    w.pass(wait, "n", 10);
    w.b.commit("n", 2);
    w.pass(wait, "n", 10);
    check(w.b.marks.contains(late), "the newcomer was not checked once a slot was free");
  }
}

// §6.3: a permanent tenant mark stands in for the later revision, even
// with every manifest purged and after a restart. Each check still holds.
void deletedTenant(kj::WaitScope& wait) {
  enum Variant { MARKABLE, NO_MARK, YOUNG, DATA, REFERENCED };
  for (auto variant: {MARKABLE, NO_MARK, YOUNG, DATA, REFERENCED}) {
    World w;
    w.b.commit("a", 1);
    w.b.registerNamespace(X, "a", variant == YOUNG ? AGE / 2 : OLD);
    if (variant == DATA) w.b.nonempty.insert(X);
    if (variant == REFERENCED) w.maintenance.retained.insert(X);
    if (variant == NO_MARK) {
      w.b.history.erase("a");
    } else {
      w.b.purgeTenant("a");
    }
    w.restart();
    w.pass(wait, "a", 1);
    w.pass(wait, "a", 1);
    bool marked = variant == MARKABLE;
    check(w.b.marks.contains(X) == marked && w.io.count("w mark d") == marked, "wrong orphan mark");
    check(w.io.count("announce d") == marked && w.io.count("w unmap") == 0, "deletion flow not run once");
  }
}

// On an admitted page, a deleting revision counts as the later revision for
// the orphan check (§6.1). X is observed at revision 1. The next page is
// admitted at revision 1, and the deletion commits revision 2 before the
// check reads the tenant. X is marked inside that page. The §6.3 revisit
// after the permanent mark then completes with X's mark already present.
void deletionInsidePage(kj::WaitScope& wait) {
  World w;
  w.b.commit("a", 1);
  w.b.registerNamespace(X, "a");
  w.pass(wait, "a");
  check(w.b.marks.empty() && w.io.count("w mark") == 0, "marked without a later revision");
  w.io.on["ns d"] = [&] { w.b.commit("a", 2).status = "deleting"; };
  w.pass(wait, "a");
  check(w.b.history.at("a").at(2).status == "deleting", "the deletion did not commit inside the page");
  check(w.b.marks == std::set<std::string>{X} && w.io.count("w mark d") == 1 && w.io.count("announce d") == 1,
      "the admitted page did not mark X");
  w.b.purgeTenant("a");
  check(revisitDeletedNamespace(w.names, "a", X, 0).wait(wait), "the tenant deletion did not finish X");
  check(w.io.count("w mark d") == 1 && w.io.count("w purge d") == 2, "the tenant deletion marked X again");
  auto writes = w.io.count("w ");
  w.pass(wait, "a");
  check(w.io.count("w ") == writes, "a pass after the tenant deletion wrote");
}

// The checks restart when the local window expires, and an uncertain mark
// is never replayed without the checks.
void window(kj::WaitScope& wait) {
  {
    World w;
    w.b.tenants.insert("a");
    w.b.registerNamespace(X, "a");
    w.b.purgeTenant("a");
    w.maintenance.slowCalls = 2;
    w.pass(wait, "a");
    check(w.b.marks.empty() && w.io.count("retained d") == 2, "marked after a slow reference listing");
    w.maintenance.slowCalls = 1;
    w.pass(wait, "a");
    check(w.b.marks.contains(X) && w.io.count("retained d") == 4, "no restart after the window");
  }
  for (bool landed: {false, true}) {
    World w;
    w.b.tenants.insert("a");
    w.b.registerNamespace(X, "a");
    w.b.purgeTenant("a");
    w.names.uncertain = true;
    w.names.lost = !landed;
    check(isWriteOutcomeUnknown(fails(w.job->sweep("a", "", 100), wait)), "uncertain mark hidden");
    check(w.io.count("w mark d") == 1, "an uncertain mark was replayed");
    auto from = w.io.ops.size();
    w.pass(wait, "a");
    if (landed) {
      check(w.io.count("w mark d") == 1, "a present mark was sent again");
      continue;
    }
    auto again = w.io.position("w mark d", from);
    check(again < w.io.ops.size() && w.io.position("age " + key(NamespaceKey{X, false}), from) < again &&
        w.io.position("retained d", from) < again, "mark resent without its checks");
    check(w.b.marks.contains(X), "orphan not marked after the uncertain attempt");
  }
}
}  // namespace

// An optional argument runs only the named test.
int main(int argc, char** argv) {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  const std::pair<std::string_view, void (*)(kj::WaitScope&)> tests[] = {
      {"repairs", repairs},
      {"hintRounds", hintRounds},
      {"admission", admission},
      {"repeats", repeats},
      {"pruning", pruning},
      {"writers", writers},
      {"staleFilter", staleFilter},
      {"replacedDuringCheck", replacedDuringCheck},
      {"roundedAges", roundedAges},
      {"fastStoreClock", fastStoreClock},
      {"changeBeforeListing", changeBeforeListing},
      {"corruption", corruption},
      {"deletingMappings", deletingMappings},
      {"retiredDuringCheck", retiredDuringCheck},
      {"damage", damage},
      {"introductions", introductions},
      {"crowding", crowding},
      {"deletedTenant", deletedTenant},
      {"deletionInsidePage", deletionInsidePage},
      {"window", window},
  };
  bool ran = false;
  for (auto& [name, test]: tests) {
    if (argc < 2 || name == argv[1]) {
      test(wait);
      ran = true;
    }
  }
  if (!ran) {
    fprintf(stderr, "no test named %s\n", argv[1]);
    return 1;
  }
}
