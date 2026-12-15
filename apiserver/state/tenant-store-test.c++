#include "tenant-store.h"
#include "tenant-identity.h"

#include "support.h"

#include <kj/debug.h>

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>

// Claims and change publication are isolated here. Content fixtures and
// validation use the same manifest codec as the control library.
namespace coworkerd::state {
bool ownsHostname(const Claim& claim, const Manifest& m) {
  auto it = m.hostnames.find(claim.hostname);
  return m.status == "active" && m.tenantId == claim.tenantId && it != m.hostnames.end() &&
      it->second == HostnamePair{claim.number, claim.sequence};
}

kj::Promise<ClaimResult> repairHostname(ClaimStore& store, std::string id, std::string host) {
  auto ours = co_await store.current(id);
  if (!ours || !ours->hostnames.contains(host)) co_return ClaimResult::RELEASED;
  auto pair = ours->hostnames.at(host);
  Claim c{host, id, pair.number, pair.sequence};
  auto original = co_await store.readClaim(host, c.sequence);
  if (original) {
    if (ownsHostname(*original, *ours)) co_return ClaimResult::CLAIMED;
    auto last = co_await store.largest(host);
    KJ_REQUIRE(last.has_value(), "missing original claim");
    auto owner = co_await store.current(last->tenantId);
    if (owner && ownsHostname(*last, *owner)) {
      co_await store.removePair(c);
      co_return ClaimResult::TAKEN;
    }
    Claim replacement{host, id, store.randomNumber(), last->sequence + 1};
    if (!(co_await store.replacePair(c, replacement))) co_return ClaimResult::PENDING;
    c = std::move(replacement);
  }
  if (!(co_await store.createOnce(c))) co_return ClaimResult::PENDING;
  co_await store.publishHints(c);
  co_return ClaimResult::CLAIMED;
}

kj::Promise<void> appendChange(ChangeStore& store, ChangeKey k, Change change) {
  if (!(co_await store.createOnce(k, change))) {
    auto previous = co_await store.read(k);
    KJ_REQUIRE(previous.has_value() && previous->revisions == change.revisions &&
        previous->claimedHostnames == change.claimedHostnames && previous->deletedNamespaces == change.deletedNamespaces,
        "change position reused");
  }
}
}  // namespace coworkerd::state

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

const std::string writerId(16, 'a'), secondId(16, 'b');
const std::string nsId(64, 'c'), placeholder(64, 'b');
const std::string host = "app.example";
// The three 512-byte A, B, C pages from the manifest codec fixture.
const RestorePosition sourcePoint{databaseRootId(std::string(64, 'd')), 0, 10, 16908839861277043643ull,
    "95aeb9a3b5838e489bc6203b4c4d5e71a00a105230144250f58acfdfc9ddfb1e"};
CodeObject makeDefinition(const CodeObject& directory, std::string label = "v", bool assets = false,
    std::string main = "entry", std::string worker = "worker") {
  VersionDefinition version;
  version.compatibilityDate = "2025-01-01";
  version.versionId = label;
  version.mainModule = main;
  version.contentHash = directory.key.hash;
  version.assets = assets;
  return definition(directory.key.tenantId, worker, version);
}

const auto script = module("a", "test");
const auto directory = package("a", {{{"entry", "esm", script.key.hash, script.bytes.size()}}});
const auto root = makeDefinition(directory);
const auto definitionHash = root.key.hash;

Manifest initial(std::string id, uint64_t revision = 1) {
  Manifest m{};
  m.tenantId = std::move(id);
  m.status = "active";
  m.deletion = "null";
  m.writer = secondId;
  m.revision = revision;
  return m;
}

struct BucketFacts {
  std::map<std::string, std::map<uint64_t, Manifest>> history;
  std::map<std::string, uint64_t> hints;
  std::set<std::string> registrations, deleted;
  std::map<std::string, std::string> content;
  std::map<std::string, uint64_t> ages;
  std::map<std::string, NamespaceRegistration> namespaces;
  std::set<std::string> deletedNamespaces;
  std::map<std::string, std::map<uint64_t, Claim>> claims;
  std::map<std::string, Change> changes;
  uint64_t computations = 0;
  unsigned ids = 0;

  void put(const CodeObject& o) { content[key(o.key)] = o.bytes; }

  void seed(Manifest m) {
    registrations.insert(m.tenantId);
    hints[m.tenantId] = m.revision;
    history[m.tenantId].emplace(m.revision, m);
  }
};

// Each operation can be stopped before it takes effect. The pending step
// describes the fact accessed, so independent operations can commute.
struct Step {
  std::string name;
  bool write;
  bool conflicts(const Step& other) const {
    if (!write && !other.write) return false;
    return name == other.name || (name.ends_with('/') && other.name.starts_with(name)) ||
        (other.name.ends_with('/') && name.starts_with(other.name));
  }
};
struct Trace {
  BucketFacts& bucket;
  std::vector<Step> steps;
  bool paused = false;
  kj::Own<kj::PromiseFulfiller<void>> pending;
  std::function<void(const Step&)> before;
  std::function<void()> deliverLate;

  kj::Promise<void> visit(std::string name, bool write = false) {
    steps.push_back({std::move(name), write});
    if (paused) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      pending = kj::mv(pair.fulfiller);
      co_await pair.promise;
    }
    if (before) before(steps.back());
  }
  void resume() {
    auto turn = kj::mv(pending);
    turn->fulfill();
  }
  auto count(const std::string& name) const {
    return std::count_if(steps.begin(), steps.end(), [&](auto& op) { return op.name == name; });
  }
};

struct Storage final: TenantStorage {
  Trace& io;
  explicit Storage(Trace& io): io(io) {}
  std::function<void()> afterCreate, afterReadBytes;
  bool bareFalse = false, bothFlags = false;
  bool useManifestCodec = false;
  mutable unsigned manifestEncodes = 0;
  bool compatible = true, conditional = true, singleWriter = false;
  kj::Promise<void> checkWriter() override {
    co_await io.visit("writer check");
    KJ_REQUIRE(compatible && (conditional || singleWriter), "writer refused");
  }
  kj::Promise<bool> registered(std::string id) override {
    co_await io.visit(key(TenantIdKey{id, false}));
    co_return io.bucket.registrations.contains(id);
  }
  kj::Promise<bool> deleted(std::string id) override {
    co_await io.visit(key(TenantIdKey{id, true}));
    co_return io.bucket.deleted.contains(id);
  }
  // Object metadata lets the fake check the budget before decoding.
  uint64_t readLimit = 8 * 1024 * 1024;
  uint64_t manifestReadBudget() const override { return readLimit; }
  std::map<std::string, uint64_t> lengths;
  void checkBudget(const ManifestKey& object) const {
    auto it = lengths.find(key(object));
    if (it == lengths.end() || it->second <= readLimit) return;
    auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("read budget exceeded"));
    error.setDetail(OVERSIZED_CANDIDATE_DETAIL, kj::heapArray<kj::byte>(0));
    kj::throwFatalException(kj::mv(error));
  }
  kj::Promise<std::optional<uint64_t>> current(std::string id) override {
    co_await io.visit(key(ManifestKey{id, {}}));
    checkBudget(ManifestKey{id, {}});
    auto it = io.bucket.hints.find(id);
    if (it == io.bucket.hints.end()) co_return std::nullopt;
    co_return it->second;
  }
  kj::Promise<std::optional<StoredManifest>> read(ManifestKey k) override {
    co_await io.visit(key(k));
    auto& history = io.bucket.history[k.tenantId];
    auto it = history.find(k.revision.value());
    if (it == history.end()) co_return std::nullopt;
    checkBudget(k);
    auto bytes = useManifestCodec ? encodeManifest(it->second, {}) : bytesOf(it->second);
    StoredManifest stored{it->second, bytes, sha256Hex(bytes)};
    if (afterReadBytes && *k.revision == 2) afterReadBytes();
    co_return stored;
  }
  std::vector<uint64_t> starts;
  size_t pageSize = 100;
  bool includeUnrelatedKeys = true;
  size_t lastPageSize = 0;
  std::optional<uint64_t> cycleAfter;
  unsigned cyclePages = 0;
  kj::Promise<ObjectListingPage> listRevisions(std::string id, uint64_t after, std::string cursor) override {
    co_await io.visit(manifestsPrefix(id));
    starts.push_back(after);
    ObjectListingPage page;
    if (cycleAfter == after) {
      ++cyclePages;
      KJ_REQUIRE(cyclePages <= 3, "listing did not stop within three requests");
      page.nextToken = cyclePages == 2 ? "B" : "A";
      if (after == 2 && cyclePages > 1) page.objects.push_back({key(ManifestKey{id, after + cyclePages})});
      co_return page;
    }
    auto& history = io.bucket.history[id];
    auto it = history.upper_bound(cursor.empty() ? after : std::stoull(cursor));
    while (it != history.end() && page.objects.size() < pageSize) {
      auto n = it++->first;
      page.objects.push_back({key(ManifestKey{id, n})});
      if (it != history.end()) page.nextToken = std::to_string(n);
      else page.nextToken.clear();
    }
    if (includeUnrelatedKeys) {
      page.objects.push_back({key(ManifestKey{"other", 1000})});
      page.objects.push_back({key(ManifestKey{id, {}})});
    }
    lastPageSize = page.objects.size();
    co_return page;
  }
  kj::Promise<TenantPage> list(std::string cursor, uint32_t limit) override {
    co_await io.visit("registrations");
    TenantPage page;
    auto& ids = io.bucket.registrations;
    auto it = ids.upper_bound(cursor);
    while (it != ids.end() && page.tenantIds.size() < limit) page.tenantIds.push_back(*it++);
    if (it != ids.end()) page.continuation = page.tenantIds.back();
    co_return page;
  }
  ComputationId randomComputation() override {
    auto n = ++io.bucket.computations;
    ComputationId result{};
    for (auto& byte: result) {
      byte = n & 255;
      n >>= 8;
    }
    return result;
  }
  bool missingAge = false;
  uint64_t minimumAge = 100;
  uint64_t sweepAgeMs() const override { return minimumAge; }
  uint64_t elapsed = 0;
  uint64_t monotonicMs() const override { return elapsed; }
  kj::Promise<std::optional<uint64_t>> ageMs(Key k) override {
    co_await io.visit("age-" + key(k));
    KJ_REQUIRE(!missingAge, "missing age");
    if (auto ns = std::get_if<NamespaceKey>(&k)) {
      if (!io.bucket.namespaces.contains(ns->namespaceId)) co_return std::nullopt;
    } else if (!io.bucket.content.contains(key(k))) {
      co_return std::nullopt;
    }
    co_return io.bucket.ages[key(k)];
  }
  kj::Promise<void> upload(CodeObject object) override {
    auto name = key(object.key);
    co_await io.visit(name, true);
    io.bucket.content[name] = object.bytes;
    io.bucket.ages[name] = 0;
  }
  kj::Promise<std::optional<StoredCode>> fetch(CodeKey k) override {
    auto name = key(k);
    co_await io.visit(name);
    auto it = io.bucket.content.find(name);
    if (it == io.bucket.content.end()) co_return std::nullopt;
    KJ_REQUIRE(!missingAge, "missing store age");
    co_return StoredCode{{k, it->second}, io.bucket.ages[name]};
  }

  // Keep typed values behind opaque bytes. A writer id alone is
  // insufficient: the read-back tests change the payload independently.
  mutable std::map<std::string, Manifest> encoded;
  static std::string bytesOf(const Manifest& m) {
    std::string bytes = m.writer + m.tenantId + std::to_string(m.revision) + ":" + m.note.value_or("");
    bytes.append(reinterpret_cast<const char*>(m.computation.data()), m.computation.size());
    for (auto& [name, db]: m.databases) bytes += db.id;
    for (auto& [name, pair]: m.hostnames) {
      KJ_REQUIRE(pair.sequence > 0, "missing claim sequence in stored bytes");
      bytes += name + "/" + pair.number + "/" + std::to_string(pair.sequence);
    }
    return bytes;
  }
  std::string encode(const Manifest& m, ManifestLimits limits) const override {
    if (useManifestCodec) {
      ++manifestEncodes;
      return TenantStorage::encode(m, limits);
    }
    size_t total = 0;
    for (auto& [name, worker]: m.workers) {
      total += worker.versions.size();
      KJ_REQUIRE(total <= limits.versions && worker.versions.size() <= m.quotas.versionsPerWorker, "quota");
    }
    auto bytes = bytesOf(m);
    encoded[bytes] = m;
    return bytes;
  }
  std::vector<std::string> creates;
  kj::Promise<CreatedRevision> createRevision(ManifestKey k, std::string bytes) override {
    creates.push_back(bytes);
    auto m = useManifestCodec ? decodeManifest(bytes, k.tenantId, k.revision.value(), readLimit)
                              : encoded.at(bytes);
    check(k.tenantId == m.tenantId && k.revision == m.revision, "wrong revision key");
    io.deliverLate = [&b = io.bucket, m] { b.history[m.tenantId].emplace(m.revision, m); };
    co_await io.visit(key(ManifestKey{m.tenantId, m.revision}), true);
    bool created = io.bucket.history[m.tenantId].emplace(m.revision, m).second;
    if (afterCreate) afterCreate();
    if (std::exchange(bareFalse, false)) co_return CreatedRevision{false, {}};
    co_return CreatedRevision{created, created ? sha256Hex(bytes) : "", !created || std::exchange(bothFlags, false)};
  }
  kj::Promise<void> publishCurrent(ManifestKey k) override {
    io.deliverLate = [&b = io.bucket, k] { b.hints[k.tenantId] = k.revision.value(); };
    co_await io.visit(key(ManifestKey{k.tenantId, {}}), true);
    io.bucket.hints[k.tenantId] = k.revision.value();
  }
};

struct Names: NamespaceStore {
  Trace& io;
  explicit Names(Trace& io): io(io) {}
  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    co_await io.visit(key(NamespaceKey{id, false}));
    auto& records = io.bucket.namespaces;
    if (!records.contains(id)) co_return std::nullopt;
    co_return records.at(id);
  }
  kj::Promise<bool> deleted(std::string id) override {
    co_await io.visit(key(NamespaceKey{id, true}));
    co_return io.bucket.deletedNamespaces.contains(id);
  }
  kj::Promise<bool> registerOnce(NamespaceRegistration r) override {
    io.deliverLate = [&b = io.bucket, r] { b.namespaces.emplace(r.namespaceId, r); };
    co_await io.visit(key(NamespaceKey{r.namespaceId, false}), true);
    co_return io.bucket.namespaces.emplace(r.namespaceId, r).second;
  }
  std::string randomId() override {
    auto n = io.bucket.ids++;
    return n == 0 ? nsId : std::string(64, '0' + n);
  }
  kj::Promise<void> markDeleting(NamespaceRegistration) override { KJ_UNREACHABLE; }
  kj::Promise<void> markDeletedOnce(NamespaceDeletion) override { KJ_UNREACHABLE; }
  kj::Promise<void> announceDeletion(NamespaceRegistration) override { KJ_UNREACHABLE; }
  kj::Promise<void> stopServing(NamespaceRegistration) override { KJ_UNREACHABLE; }
  kj::Promise<void> purgeData(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> abortUploads(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFromManifest(NamespaceRegistration) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeRecords(std::string) override { KJ_UNREACHABLE; }
};

struct Claims final: ClaimStore {
  Trace& io;
  explicit Claims(Trace& io): io(io) {}
  bool loseResponse = false;
  std::string defaultHost = "base.example";
  bool isDefaultHostname(std::string_view name) const override { return name == defaultHost; }
  std::string randomNumber() override { return "fresh-" + std::to_string(io.steps.size()); }
  kj::Promise<std::optional<Claim>> largest(std::string host) override {
    co_await io.visit(hostnamePrefix(host));
    auto& claims = io.bucket.claims[host];
    if (claims.empty()) co_return std::nullopt;
    co_return claims.rbegin()->second;
  }
  kj::Promise<std::optional<Claim>> readClaim(std::string host, uint64_t seq) override {
    co_await io.visit(key(HostnameKey{host, seq}));
    auto& claims = io.bucket.claims[host];
    if (!claims.contains(seq)) co_return std::nullopt;
    co_return claims.at(seq);
  }
  kj::Promise<std::optional<Manifest>> current(std::string id) override {
    co_await io.visit(manifestsPrefix(id));
    auto& history = io.bucket.history[id];
    if (history.empty() || io.bucket.deleted.contains(id)) co_return std::nullopt;
    co_return history.rbegin()->second;
  }
  kj::Promise<bool> createOnce(Claim c) override {
    io.deliverLate = [&b = io.bucket, c] { b.claims[c.hostname].emplace(c.sequence, c); };
    co_await io.visit(hostnamePrefix(c.hostname), true);
    bool created = io.bucket.claims[c.hostname].emplace(c.sequence, c).second;
    KJ_REQUIRE(!loseResponse, "claim response lost");
    co_return created;
  }
  kj::Promise<bool> listPair(Claim) override { KJ_UNREACHABLE; }
  kj::Promise<bool> replacePair(Claim expected, Claim replacement) override {
    if (expected.hostname != replacement.hostname || expected.tenantId != replacement.tenantId ||
        expected.number == replacement.number || replacement.sequence <= expected.sequence) co_return false;
    co_await io.visit(manifestsPrefix(expected.tenantId), true);
    auto& history = io.bucket.history[expected.tenantId];
    if (history.empty() || io.bucket.deleted.contains(expected.tenantId)) co_return false;
    auto current = history.rbegin()->second;
    if (!ownsHostname(expected, current)) co_return false;
    current.hostnames.at(expected.hostname) = {replacement.number, replacement.sequence};
    ++current.revision;
    co_return history.emplace(current.revision, current).second;
  }
  unsigned removeConflicts = 0;
  kj::Promise<bool> removePair(Claim c) override {
    co_await io.visit(manifestsPrefix(c.tenantId), true);
    if (removeConflicts) {
      --removeConflicts;
      co_return false;
    }
    auto& history = io.bucket.history[c.tenantId];
    if (history.empty() || io.bucket.deleted.contains(c.tenantId)) co_return false;
    auto current = history.rbegin()->second;
    if (!ownsHostname(c, current)) co_return false;
    current.hostnames.erase(c.hostname);
    ++current.revision;
    co_return history.emplace(current.revision, current).second;
  }
  std::vector<Claim> published;
  kj::Promise<void> publishHints(Claim c) override {
    co_await io.visit(key(HostnameKey{c.hostname, {}}), true);
    published.push_back(c);
  }
};

struct ChangesLog final: ChangeStore {
  Trace& io;
  explicit ChangesLog(Trace& io): io(io) {}
  kj::Promise<bool> createOnce(ChangeKey k, Change c) override {
    io.deliverLate = [&b = io.bucket, k, c] { b.changes.emplace(key(k), c); };
    co_await io.visit(key(k), true);
    co_return io.bucket.changes.emplace(key(k), c).second;
  }
  kj::Promise<std::optional<Change>> read(ChangeKey k) override {
    co_await io.visit(key(k));
    auto it = io.bucket.changes.find(key(k));
    if (it == io.bucket.changes.end()) co_return std::nullopt;
    co_return it->second;
  }
  kj::Promise<Cursor> heads() override { KJ_UNREACHABLE; }
  kj::Promise<Cursor> firstKept() override { KJ_UNREACHABLE; }
};

struct Graph final: ContentGraph {
  ManifestContentGraph real;
  std::map<std::string, std::vector<CodeKey>> overrides;
  std::vector<CodeKey> references(const Manifest& m) const override {
    return real.references(m);
  }
  std::vector<CodeKey> references(const CodeObject& object) const override {
    auto it = overrides.find(key(object.key));
    if (it != overrides.end()) return it->second;
    return real.references(object);
  }
};

struct Client {
  Trace io;
  Storage storage{io};
  Names namespaces{io};
  Claims claims{io};
  ChangesLog changes{io};
  Graph graph;
  TenantStore store;
  kj::Promise<Manifest> commit(std::string id, Edit edit) {
    std::optional<Publication> attempt;
    auto result = co_await store.commit(id, std::move(edit), attempt);
    KJ_REQUIRE(std::holds_alternative<Manifest>(result), "late revision");
    co_return std::get<Manifest>(std::move(result));
  }
  explicit Client(BucketFacts& bucket, std::string writer = writerId, uint64_t writeLimit = 8192)
      : io{bucket}, store(storage, namespaces, claims, changes, {writer, 1}, {writeLimit, 2, 3}, graph) {}
};

void reads(kj::WaitScope& wait) {
  BucketFacts b;
  for (unsigned i = 1; i <= 5; ++i) b.seed(initial("a", i));
  b.seed(initial("b"));
  Client client(b);
  b.hints["a"] = 1;
  b.history["a"].erase(2);
  b.history["a"].erase(3);
  check(client.store.read("a").wait(wait)->revision == 5, "trusted stale hint or stopped at gap");
  check(client.io.count(key(ManifestKey{"a", 2})) == 0 && client.io.count(key(ManifestKey{"a", 4})) == 0,
      "probed through manifest revisions");
  check(client.storage.starts == std::vector<uint64_t>{1, 5}, "did not confirm the selected revision");
  client.storage.starts.clear();
  b.hints.clear();
  client.storage.pageSize = 1;
  check(client.store.read("a").wait(wait)->revision == 5, "missing hint with pruned history");
  check(client.storage.starts == std::vector<uint64_t>{0, 0, 0, 5}, "did not read all listing pages");
  client.storage.pageSize = 100;
  b.hints["a"] = 8;
  check(client.store.read("a").wait(wait)->revision == 5, "hint ahead of facts");
  b.hints["a"] = 3;
  check(client.store.read("a").wait(wait)->revision == 5, "hint pointing into gap");
  b.hints.clear();
  b.history["a"].erase(1);
  check(client.store.read("a").wait(wait)->revision == 5, "prefix pruned");
  client.io.before = [](const Step& op) {
    KJ_REQUIRE(op.name != manifestsPrefix("a"), "uncertain manifest listing");
  };
  fails(client.store.read("a"), wait);
  client.io.before = nullptr;
  b.hints["a"] = 5;
  b.history["a"][5].tenantId = "b";
  fails(client.store.read("a"), wait);
  b.history["a"][5].tenantId = "a";
  client.io.before = [&](const Step& op) {
    if (op.name == manifestsPrefix("a")) b.deleted.insert("a");
  };
  check(!client.store.read("a").wait(wait), "deletion during listing");
  check(!client.store.read("a").wait(wait), "late facts after deletion");
  for (auto& op: client.io.steps) {
    check(!op.write && op.name != "registrations" && op.name.find("/b") == std::string::npos,
        "read touched another tenant, listed or wrote");
  }
}

void replacementDuringRead(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  b.seed(initial("a", 2));
  b.hints["a"] = 1;
  Client client(b);
  client.io.before = [&](const Step& op) {
    if (op.name == key(ManifestKey{"a", 2})) {
      b.seed(initial("a", 3));
      b.seed(initial("a", 4));
      b.history["a"].erase(1);
      b.history["a"].at(2).note = "late";
    }
  };
  auto m = client.store.read("a").wait(wait);
  check(m->revision == 4 && !m->note && client.storage.starts == std::vector<uint64_t>{1, 2, 4},
      "accepted bytes read after a listing without confirming them");
}

void hintedReadAndDeletion(kj::WaitScope& wait) {
  for (bool deleted: {true, false}) {
    BucketFacts b;
    b.seed(initial("a", 2));
    Client c(b);
    c.storage.afterReadBytes = [&] {
      check(c.storage.starts.empty(), "listed the hint before the GET");
      if (!deleted) {
        b.seed(initial("a", 3));
        b.seed(initial("a", 4));
        auto& history = b.history.at("a");
        history.erase(2);
        history.emplace(2, initial("a", 2)).first->second.note = "late";
      }
    };
    c.io.before = [&](auto& op) {
      if (deleted && op.name == key(TenantIdKey{"a", true}) && !c.storage.starts.empty()) b.deleted.insert("a");
    };
    auto m = c.store.read("a").wait(wait);
    if (deleted) check(!m && b.deleted.contains("a"), "missed a mark after the last list");
    else check(m && m->revision == 4 && !m->note && c.storage.starts == std::vector<uint64_t>{2, 4},
        "a pruned and reused hint hid the latest revision");
  }
}

void independentBudgets(kj::WaitScope& wait) {
  for (bool successor: {false, true}) {
    BucketFacts b;
    b.seed(initial("a", 2));
    if (successor) b.seed(initial("a", 4));
    b.hints["a"] = 2;
    Client c(b);
    constexpr uint64_t limit = 128;
    c.storage.readLimit = limit;
    c.storage.lengths[key(ManifestKey{"a", {}})] = limit;
    c.storage.lengths[key(ManifestKey{"a", 2})] = limit;
    if (successor) c.storage.lengths[key(ManifestKey{"a", 4})] = limit;
    auto head = c.store.read("a").wait(wait);
    auto expected = successor ? std::vector<uint64_t>{2, 4} : std::vector<uint64_t>{2};
    check(head && head->revision == expected.back() && c.storage.starts == expected &&
        c.io.count(key(ManifestKey{"a", {}})) == 1 && c.io.count(key(ManifestKey{"a", 2})) == 1,
        "the hint and each revision need their full, independent byte allowance");
  }
}

void oversizedCandidates(kj::WaitScope& wait) {
  for (bool badHint: {false, true}) {
    BucketFacts b;
    b.seed(initial("a", 2));
    Client c(b);
    b.seed(initial("a", 3));
    b.seed(initial("a", 4));
    b.hints["a"] = 2;
    b.history.at("a").erase(2);
    b.history.at("a").emplace(2, initial("a", 2)).first->second.note = "oversized late create";
    c.storage.readLimit = 128;
    c.storage.lengths[key(ManifestKey{"a", 2})] = 129;
    if (badHint) c.storage.lengths[key(ManifestKey{"a", {}})] = 129;
    c.storage.pageSize = 1;
    auto head = c.store.read("a").wait(wait);
    auto expected = badHint ? std::vector<uint64_t>{0, 0, 0, 4} : std::vector<uint64_t>{2, 2, 4};
    check(head && head->revision == 4 && c.storage.starts == expected &&
        c.io.count(key(ManifestKey{"a", 2})) == (badHint ? 0 : 1), "oversized hint or revision hid a newer head");
  }
  for (bool deleted: {false, true}) {
    BucketFacts b;
    b.seed(initial("a", 1));
    b.seed(initial("a", 2));
    b.hints["a"] = 1;
    Client c(b);
    c.storage.readLimit = 128;
    c.storage.lengths[key(ManifestKey{"a", 2})] = 129;
    c.io.before = [&](const Step& op) {
      if (deleted && op.name == key(TenantIdKey{"a", true}) && c.storage.starts.size() == 2) {
        b.deleted.insert("a");
      }
    };
    if (deleted) {
      check(!c.store.read("a").wait(wait) && b.deleted.contains("a"), "size error took precedence over deletion");
    } else {
      auto error = fails(c.store.read("a"), wait);
      check(error.getDetail(TenantStorage::OVERSIZED_CANDIDATE_DETAIL) != kj::none,
          "oversized live head was not a size failure");
    }
    check(c.storage.starts == std::vector<uint64_t>{1, 2} &&
        c.io.steps.back().name == key(TenantIdKey{"a", true}), "failed to confirm oversized head");
  }
  for (auto name: {key(ManifestKey{"a", {}}), key(ManifestKey{"a", 1})}) {
    BucketFacts b;
    b.seed(initial("a"));
    b.seed(initial("a", 2));
    b.hints["a"] = 1;
    Client c(b);
    c.io.before = [&](const Step& op) {
      if (op.name == name) failStorage("unavailable");
    };
    auto error = fails(c.store.read("a"), wait);
    check(isStorageFailure(error) && c.storage.starts.empty(), "ignored an ordinary read error");
  }
}

void listingCycles(kj::WaitScope& wait) {
  for (bool duringConfirmation: {false, true}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    c.storage.cycleAfter = duringConfirmation ? 2 : 1;
    std::optional<Publication> attempt;
    bool failed = false;
    try {
      if (duringConfirmation) {
        c.store.commit("a", [](auto& base) { return Revision{base}; }, attempt).wait(wait);
      } else {
        c.store.read("a").wait(wait);
      }
    } catch (const kj::Exception& ex) {
      failed = isStorageFailure(ex);
    }
    check(failed && c.storage.cyclePages == 3 && b.changes.empty() && b.hints.at("a") == 1,
        "repeated token was consumed or was not a bounded storage failure");
    c.storage.cycleAfter.reset();
    if (duringConfirmation) {
      check(attempt && !attempt->confirmed, "invalid page confirmed a revision");
      auto done = c.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, attempt).wait(wait);
      check(std::get<Manifest>(done).revision == 2, "a fresh scan did not recover the proposal");
    } else {
      check(c.store.read("a").wait(wait)->revision == 1, "failed listing leaked a cursor");
    }
  }
}

void pages(kj::WaitScope& wait) {
  BucketFacts b;
  b.registrations = {"a", "b", "c", "d", "e"};
  b.deleted = {"a", "b", "d"};
  Client client(b);
  auto first = client.store.list("", 2).wait(wait);
  check(first.tenantIds.empty() && first.continuation == "b", "empty filtered page lost continuation");
  auto second = client.store.list(first.continuation, 2).wait(wait);
  check(second.tenantIds == std::vector<std::string>{"c"} && second.continuation == "d", "middle page");
  auto last = client.store.list(second.continuation, 2).wait(wait);
  check(last.tenantIds == std::vector<std::string>{"e"} && last.continuation.empty(), "last page");
  check(client.io.count("registrations") == 3, "listing ran ahead");
}
Revision addVersion(const Manifest& base) {
  Revision r{base};
  r.manifest.workers["worker"].versions["v"] = {definitionHash, base.revision + 1};
  r.content = {root, directory, script};
  return r;
}

Revision deploy(const Manifest& base) {
  auto r = addVersion(base);
  r.manifest.databases["db"] = {{placeholder, base.revision + 1, "active", 1024}, {}};
  r.registrations.push_back({placeholder, base.tenantId, NamespaceRegistration::DATABASE, 1024, 9});
  r.manifest.hostnames[host] = {"request", 0};
  r.claims.push_back({host, base.tenantId, "request", 0});
  return r;
}

Edit append(std::string suffix) {
  return [suffix](const Manifest& base) {
    Revision r{base};
    r.manifest.note = base.note.value_or("") + suffix;
    return r;
  };
}

void prepares(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  auto content = key(CodeKey{"a", CodeKey::DEFINITION, definitionHash});
  auto commit = key(ManifestKey{"a", 2});
  auto change = key(ChangeKey{writerId, 1});
  c.io.before = [&](const Step& op) {
    if (op.name == commit && op.write) {
      check(b.content.contains(content) && b.namespaces.contains(nsId) && c.io.count(content) == 2,
          "committed before upload, verification and registration");
      check(b.claims[host].empty(), "claimed before manifest");
    }
    if (op.name == hostnamePrefix(host) && op.write) {
      check(b.history.at("a").contains(2) && b.hints.at("a") == 1, "claim order");
    }
    if (op.name == change) {
      check(b.hints.at("a") == 2 && b.claims.at(host).at(1).number == "request", "announced too early");
    }
  };
  auto result = c.commit("a", deploy).wait(wait);
  check(result.revision == 2 && b.history.at("a").size() == 2 && result.writer == writerId, "not next");
  check(b.changes.at(change).claimedHostnames == std::vector<std::string>{host} &&
      b.changes.at(change).revisions.at("a") == 2, "claim notification missing");
  c.io.before = nullptr;
  c.commit("a", append("next")).wait(wait);
  check(b.changes.at(key(ChangeKey{writerId, 2})).revisions.at("a") == 3, "writer sequence");
}

void rejects(kj::WaitScope& wait) {
  auto reject = [&](auto mutate) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    fails(c.commit("a", [&](auto& m) {
      auto r = deploy(m);
      mutate(b, r);
      return r;
    }), wait);
    check(b.history["a"].size() == 1 && b.changes.empty() && b.claims[host].empty(), "published invalid edit");
    check(!b.content.contains(key(CodeKey{"b", CodeKey::DEFINITION, definitionHash})), "wrote foreign content");
  };
  reject([](auto&, auto& r) { r.manifest.tenantId = "b"; });
  reject([](auto&, auto& r) { r.content.front().key.tenantId = "b"; });
  reject([](auto&, auto& r) { r.content.front().bytes = "corrupt"; });
  reject([](auto&, auto& r) { r.content.clear(); });
  reject([](auto&, auto& r) {
    auto& workers = r.manifest.workers;
    workers["other"] = std::move(workers.at("worker"));
    workers.erase("worker");
  });
  reject([](auto&, auto& r) {
    auto& versions = r.manifest.workers.at("worker").versions;
    versions["different"] = versions.at("v");
    versions.erase("v");
  });
  reject([](auto&, auto& r) { r.registrations.clear(); });
  reject([](auto&, auto& r) { r.registrations.front().tenantId = "b"; });
  reject([](auto&, auto& r) { r.registrations.front().shards = 2; });
  reject([](auto& b, auto& r) {
    b.namespaces[nsId] = {nsId, "b", NamespaceRegistration::DATABASE, 1024, 9};
  });
  reject([](auto& b, auto&) { b.deletedNamespaces.insert(nsId); });
  reject([](auto& b, auto& r) {
    auto source = std::string(64, 'd');
    auto& db = r.manifest.databases.at("db");
    db.status = "restoring";
    db.restore = RestoreIntent{"Restore-00000001", source, int64_t{8}, sourcePoint};
    b.namespaces[source] = {source, "b", NamespaceRegistration::DATABASE, 1024, 8};
  });
  reject([](auto& b, auto& r) {
    auto source = std::string(64, 'd');
    auto& db = r.manifest.databases.at("db");
    db.status = "restoring";
    db.restore = RestoreIntent{"Restore-00000001", source, int64_t{8}, sourcePoint};
    b.namespaces[source] = {source, "a", NamespaceRegistration::DATABASE, 1024, 8};
    b.deletedNamespaces.insert(source);
  });
  reject([](auto&, auto& r) { r.claims.clear(); });
  reject([](auto&, auto& r) { r.claims.front().number = "other"; });
  reject([](auto& b, auto&) { b.deleted.insert("a"); });

  BucketFacts b;
  b.seed(initial("a"));
  b.content[key(CodeKey{"b", CodeKey::DEFINITION, definitionHash})] = root.bytes;
  Client c(b);
  fails(c.commit("a", [](auto& m) {
    auto r = addVersion(m);
    r.content.clear();
    return r;
  }), wait);
  check(b.history["a"].size() == 1 && b.content.size() == 1, "accepted another tenant's hash");
}

void firstRevision(kj::WaitScope& wait) {
  for (bool late: {true, false}) {
    BucketFacts b;
    b.registrations.insert("a");
    Client c(b);
    check(!c.store.read("a").wait(wait) && c.io.steps.back().name == key(TenantIdKey{"a", true}),
        "missing revision accepted without checking the deleted mark after the listing");
    if (late) {
      c.io.before = [&](auto& op) {
        if (op.write && op.name == key(ManifestKey{"a", 1})) {
          b.seed(initial("a", 5));
          b.seed(initial("a", 6));
        }
      };
    }
    std::optional<Publication> context;
    auto result = c.store.commit("a", [](auto& m) {
      check(m.revision == 0 && m.tenantId == "a", "wrong initial base");
      return Revision{initial("a")};
    }, context).wait(wait);
    if (late) {
      check(std::get<LateRevision>(result).key == ManifestKey{"a", 1} && b.hints.at("a") == 6 &&
          b.changes.empty() && b.history["a"].contains(1), "published or deleted a late first revision");
    } else {
      check(std::get<Manifest>(result).revision == 1 && b.hints.at("a") == 1 && b.changes.size() == 1,
          "incomplete creation was not completed");
    }
  }
}

void writerChecks(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  b.registrations.clear();
  check(!c.store.read("a").wait(wait), "unregistered tenant visible");
  fails(c.commit("a", deploy), wait);
  b.registrations.insert("a");
  c.storage.compatible = false;
  fails(c.commit("a", deploy), wait);
  c.storage.compatible = true;
  c.storage.conditional = false;
  fails(c.commit("a", deploy), wait);
  check(b.content.empty() && b.history["a"].size() == 1, "incompatible writer changed storage");
  c.storage.singleWriter = true;
  check(c.commit("a", deploy).wait(wait).revision == 2, "single writer was refused");

  b.namespaces.at(nsId).tenantId = "b";
  fails(c.commit("a", append("bad namespace")), wait);
  check(b.history["a"].size() == 2, "inherited foreign namespace");

  BucketFacts raced;
  raced.seed(initial("a"));
  Client other(raced);
  other.io.before = [&](auto& op) {
    if (op.write && op.name == key(ManifestKey{"a", 2})) {
      raced.seed(initial("a", 2));
      other.storage.compatible = false;
    }
  };
  fails(other.commit("a", append("x")), wait);
  check(raced.history.at("a").size() == 2, "skipped writer check after conflict");
}

void readOnlyManifest(kj::WaitScope& wait) {
  BucketFacts b;
  auto base = initial("a");
  base.readOnly = true;
  b.seed(base);
  Client c(b);
  check(c.store.read("a").wait(wait)->readOnly, "could not read a manifest with unknown fields");
  unsigned edits = 0;
  fails(c.commit("a", [&](const Manifest&) {
    ++edits;
    return Revision{initial("a")};
  }), wait);
  check(!edits && b.history.at("a").size() == 1 && b.changes.empty(), "rewrote a read-only base");
}

void contentClosure(kj::WaitScope& wait) {
  auto asset = module("a", "asset");
  PackageContents contents{{{"entry", "esm", script.key.hash, 4}, {"alias", "text", script.key.hash, 4}}};
  contents.assets.push_back({"/asset", asset.key.hash, "text/plain", asset.bytes.size()});
  auto dir = package("a", contents);
  auto def = makeDefinition(dir, "v", true);
  auto other = CodeKey{"b", CodeKey::MODULE, asset.key.hash};
  for (unsigned fault = 0; fault < 5; ++fault) {
    BucketFacts b;
    auto base = initial("a");
    base.workers["worker"].versions["v"] = {def.key.hash, 1};
    b.seed(base);
    for (auto& object: {def, dir, script, asset}) b.put(object);
    Client c(b);
    switch (fault) {
      case 1: b.content.erase(key(dir.key)); break;
      case 2: b.content[key(script.key)] = "corrupt"; break;
      case 3: b.content.erase(key(asset.key)); break;
      case 4:
        c.graph.overrides[key(dir.key)] = {script.key, other};
        b.content[key(other)] = asset.bytes;
        break;
    }
    if (fault) {
      fails(c.commit("a", append("change")), wait);
      check(b.history["a"].size() == 1 && c.io.count(key(other)) == 0,
          "accepted incomplete graph or fetched a foreign key");
    } else {
      c.commit("a", append("change")).wait(wait);
      check(c.io.count(key(script.key)) == 1 && c.io.count(key(asset.key)) == 1, "omitted or repeated a leaf");
    }
  }
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  c.graph.overrides[key(directory.key)] = {other};
  b.content[key(other)] = asset.bytes;
  fails(c.commit("a", addVersion), wait);
  check(b.history.at("a").size() == 1 && c.io.count(key(other)) == 0, "fetched foreign asset in new version");
}

void inconsistentGraph(kj::WaitScope& wait) {
  enum Fault { NONE, SHORT, ALIAS, TEXT, MISSING_MAIN, ASSETS };
  for (auto fault: {NONE, SHORT, ALIAS, TEXT, MISSING_MAIN, ASSETS}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    PackageContents contents{{{"entry", "esm", script.key.hash, 4}}};
    if (fault == SHORT) contents.modules.front().bytes = 3;
    if (fault == TEXT) contents.modules.front().type = "text";
    if (fault == ALIAS) contents.assets.push_back({"/alias", script.key.hash, "text/plain", 3});
    auto dir = package("a", contents);
    auto def = makeDefinition(dir, "v", fault == ALIAS || fault == ASSETS,
        fault == MISSING_MAIN ? "absent" : "entry");
    for (auto& part: {def, dir, script}) check(verifyContent(part), "invalid individual fixture hash");
    auto request = c.commit("a", [&](const Manifest& base) {
      Revision r{base};
      r.manifest.workers["worker"].versions["v"] = {def.key.hash, 2};
      r.content = {def, dir, script};
      return r;
    });
    if (fault == NONE) {
      check(request.wait(wait).revision == 2, "rejected a consistent package");
    } else {
      fails(kj::mv(request), wait);
      check(b.history.at("a").size() == 1 && b.changes.empty(), "committed inconsistent package metadata");
    }
  }
}

void renewOldContent(kj::WaitScope& wait) {
  auto shared = module("a", "shared");
  auto oldDir = package("a", {{{"entry", "esm", shared.key.hash, shared.bytes.size()}}});
  auto old = makeDefinition(oldDir, "old");
  auto dir = package("a", {{{"entry", "esm", script.key.hash, 4},
                             {"shared", "text", shared.key.hash, shared.bytes.size()}}});
  auto def = makeDefinition(dir);
  for (bool missingAge: {false, true}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    b.history["a"][1].workers["worker"].versions["old"] = {old.key.hash, 1};
    c.storage.missingAge = missingAge;
    c.storage.minimumAge = 201;
    for (auto& object: {old, oldDir, shared, def, dir, script}) b.put(object);
    b.ages = {{key(def.key), 100}, {key(dir.key), 30}, {key(script.key), 101}, {key(shared.key), 201}};
    auto useStored = [&](auto& base) {
      Revision r{base};
      r.manifest.workers["worker"].versions["v"] = {def.key.hash, base.revision + 1};
      return r;
    };
    if (missingAge) {
      fails(c.commit("a", useStored), wait);
      check(b.history.at("a").size() == 1, "missing age treated as young");
      continue;
    }
    unsigned renewals = 0;
    c.io.before = [&](auto& op) {
      if (op.write && op.name == key(script.key)) ++renewals;
      if (op.write && op.name == key(ManifestKey{"a", 2})) {
        check(renewals == 1 && b.ages.at(key(script.key)) == 0 && b.content.at(key(script.key)) == script.bytes,
            "did not refresh stored bytes before create");
        auto concurrent = b.history.at("a").at(1);
        concurrent.revision = 2;
        b.seed(concurrent);
        b.ages[key(script.key)] = 150;
      }
    };
    c.commit("a", useStored).wait(wait);
    check(renewals == 2 && b.ages.at(key(shared.key)) == 201 && b.ages.at(key(def.key)) == 100,
        "refresh missed conflict or renewed referenced or young content");
  }

  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  for (auto& object: {root, directory, script}) b.put(object);
  b.ages[key(root.key)] = 50;
  c.commit("a", [](auto& base) {
    auto r = addVersion(base);
    r.content.clear();
    return r;
  }).wait(wait);
  check(b.ages.at(key(root.key)) == 50, "refreshed at exactly half the sweep age");
}

void concurrentRefresh(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  b.put(directory);
  b.put(script);
  b.ages[key(directory.key)] = 130;
  Client first(b), second(b, secondId);
  auto prepare = [&](Client& c, std::string label) {
    auto def = makeDefinition(directory, label);
    b.put(def);
    c.io.paused = true;
    auto writing = c.commit("a", [label, hash = def.key.hash](auto& base) {
      Revision r{base};
      r.manifest.workers["worker"].versions[label] = {hash, base.revision + 1};
      return r;
    });
    for (;;) {
      check(!writing.poll(wait), "missed a refresh");
      const auto& op = c.io.steps.back();
      if (op.write && op.name == key(directory.key)) break;
      c.io.resume();
    }
    return writing;
  };
  auto a = prepare(first, "first");
  auto d = prepare(second, "second");
  first.io.paused = second.io.paused = false;
  first.io.resume();
  a.wait(wait);
  second.io.resume();
  d.wait(wait);
  auto latest = first.store.read("a").wait(wait);
  check(latest && latest->workers.at("worker").versions.size() == 2 &&
      b.content.at(key(directory.key)) == directory.bytes && b.ages.at(key(directory.key)) == 0,
      "concurrent refresh deleted or lost a version");
}

void guardedMappings(kj::WaitScope& wait) {
  const std::string cls(64, 'd'), other(64, 'e');
  enum Action { DROP, REPLACE, REACTIVATE, RENAME };
  for (bool database: {false, true}) {
    for (auto action: {DROP, REPLACE, REACTIVATE, RENAME}) {
      for (bool marked: {false, true}) {
        BucketFacts b;
        auto m = initial("a");
        m.databases["db"] = {{nsId, 1, "deleting", 1024}, {}};
        m.workers["w"].namespaces["class"] = {cls, 1, "deleting", 1024};
        b.namespaces[nsId] = {nsId, "a", NamespaceRegistration::DATABASE, 1024, 8};
        b.namespaces[cls] = {cls, "a", NamespaceRegistration::CLASS, 1024, 9};
        b.seed(m);
        if (marked) b.deletedNamespaces = {nsId, cls};  // Data gone, uploads still pending.
        Client c(b);
        fails(c.commit("a", [&](auto& base) {
          Revision r{base};
          auto modify = [&](auto& entries, std::string name, NamespaceRegistration::Kind kind) {
            auto& entry = entries.at(name);
            if (action == REPLACE) {
              entry.id = other;
              entry.createdRevision = 2;
              entry.status = "active";
              r.registrations.push_back({other, "a", kind, 1024, 11});
            } else if (action == REACTIVATE) {
              entry.status = "active";
            } else {
              if (action == RENAME) entries["new"] = entry;
              entries.erase(name);
            }
          };
          if (database) modify(r.manifest.databases, "db", NamespaceRegistration::DATABASE);
          else modify(r.manifest.workers.at("w").namespaces, "class", NamespaceRegistration::CLASS);
          return r;
        }), wait);
        check(b.history.at("a").size() == 1 && b.namespaces.size() == 2 && b.computations == 0,
            "ordinary edit released or reactivated a deleting namespace");
      }
    }
  }
  BucketFacts b;
  auto m = initial("a");
  m.workers["w"].namespaces["class"] = {cls, 1, "active", 1024};
  b.namespaces[cls] = {cls, "a", NamespaceRegistration::CLASS, 1024, 9};
  b.seed(m);
  Client c(b);
  auto renamed = c.commit("a", [](auto& base) {
    Revision r{base};
    auto& entries = r.manifest.workers.at("w").namespaces;
    entries["new"] = entries.at("class");
    entries.erase("class");
    return r;
  }).wait(wait);
  check(renamed.workers.at("w").namespaces.at("new").id == cls && b.namespaces.size() == 1,
      "active class rename changed the namespace");
}

Manifest reservation(BucketFacts& b) {
  auto m = initial("a");
  std::string source(64, 'd');
  RestoreIntent intent{"Restore-00000001", source, int64_t{8}, sourcePoint};
  m.databases["target"] = {{nsId, 1, "restoring", 1024}, intent};
  b.namespaces[nsId] = {nsId, "a", NamespaceRegistration::DATABASE, 1024, 10};
  b.namespaces[source] = {source, "a", NamespaceRegistration::DATABASE, 1024, 8};
  return m;
}

void restoreReservation(kj::WaitScope& wait) {
  enum Change { REQUEST, RESOLVED, CHECKSUM, DIGEST, TARGET };
  for (auto change: {REQUEST, RESOLVED, CHECKSUM, DIGEST, TARGET}) {
    for (bool conflict: {false, true}) {
      BucketFacts b;
      auto original = reservation(b);
      b.seed(original);
      Client c(b);
      unsigned edits = 0;
      c.io.before = [&](const Step& op) {
        if (conflict && op.write && op.name == key(ManifestKey{"a", 2})) {
          auto winner = original;
          winner.revision = 2;
          winner.note = "winner";
          winner.computation[0] = 42;
          b.seed(winner);
        }
      };
      fails(c.commit("a", [&](auto& base) {
        ++edits;
        auto r = append("note")(base);
        if (conflict && base.revision == 1) return r;
        auto& db = r.manifest.databases.at("target");
        switch (change) {
          case REQUEST: db.restore->requested = int64_t{20}; break;
          case RESOLVED: db.restore->resolved.through = 20; break;
          case CHECKSUM: db.restore->resolved.checksum ^= 1; break;
          case DIGEST: db.restore->resolved.imageSha256[0] = '0'; break;
          case TARGET:
            db.id = std::string(64, 'e');
            db.createdRevision = base.revision + 1;
            r.registrations.push_back({db.id, "a", NamespaceRegistration::DATABASE, 1024, 13});
            break;
        }
        return r;
      }), wait);
      check(edits == (conflict ? 2 : 1) && b.history.at("a").rbegin()->second.databases == original.databases &&
          b.namespaces.size() == 2 && b.changes.empty(), "rewrote a pending restore");
    }
  }

  BucketFacts b;
  auto m = reservation(b);
  auto source = m.databases.at("target").restore->sourceNamespaceId;
  m.databases["source"] = {{source, 1, "deleting", 1024}, {}};
  b.seed(m);
  b.deletedNamespaces.insert(source);
  Client c(b);
  // Stop after the source data and outstanding uploads have been removed.
  // The release, and all subsequent edits, must carry the target unchanged.
  std::optional<Publication> release;
  auto removed = std::get<Manifest>(c.store.removeAfterPurge(b.namespaces.at(source), release).wait(wait));
  m.databases.erase("source");
  check(removed.databases == m.databases && removed.revision == 2, "restore blocked source release");
  b.namespaces.erase(source);
  b.deletedNamespaces.erase(source);
  c.io.steps.clear();
  auto noted = c.commit("a", append("unrelated")).wait(wait);
  check(noted.databases == m.databases && noted.note == "unrelated" &&
      !c.io.count(key(NamespaceKey{source, false})), "unchanged restore needed a live source");
}

void receiptTransitions(kj::WaitScope& wait) {
  BucketFacts b;
  auto m = reservation(b);
  auto intent = m.databases.at("target").restore;
  b.seed(m);
  Client c(b);
  auto activate = [](const Manifest& base) {
    Revision r{base};
    auto& db = r.manifest.databases.at("target");
    db.status = "active";
    db.restoreReceipt = std::exchange(db.restore, std::nullopt);
    db.restoredAtUnixMs = 100;
    return r;
  };
  // Neither activation nor a later edit may drop or replace the proof.
  for (bool activated: {false, true}) {
    for (bool drop: {false, true}) {
      fails(c.commit("a", [&](const Manifest& base) {
        auto r = activated ? append("note")(base) : activate(base);
        auto& receipt = r.manifest.databases.at("target").restoreReceipt;
        if (drop) receipt.reset();
        else receipt->operationId += "-changed";
        return r;
      }), wait);
    }
    if (!activated) c.commit("a", activate).wait(wait);
  }
  auto next = c.commit("a", append("note")).wait(wait);
  check(next.revision == 3 && next.databases.at("target").restoreReceipt == intent &&
      next.databases.at("target").restoredAtUnixMs == 100u, "lost the receipt on an unrelated edit");
  // Nor may a later edit move the restore time recorded with it (decision 136).
  fails(c.commit("a", [](const Manifest& base) {
    auto r = append("note")(base);
    r.manifest.databases.at("target").restoredAtUnixMs = 99;
    return r;
  }), wait);
  // The first draw is already the seeded destination. A registration
  // collision must not mask acceptance of a fabricated receipt.
  b.ids = 1;
  fails(c.commit("a", [](const Manifest& base) {
    Revision r{base};
    auto& db = r.manifest.databases["new"];
    db = base.databases.at("target");
    db.id = std::string(64, 'e');
    db.createdRevision = base.revision + 1;
    db.restoreReceipt->operationId += "-new";
    r.registrations.push_back({db.id, "a", NamespaceRegistration::DATABASE, 1024, 13});
    return r;
  }), wait);
  check(b.ids == 1, "fabricated receipt reached registration");
  auto deleted = c.commit("a", [](const Manifest& base) {
    Revision r{base};
    r.manifest.status = "deleting";
    auto& db = r.manifest.databases.at("target");
    db.status = "deleting";
    db.restoreReceipt.reset();
    db.restoredAtUnixMs.reset();
    return r;
  }).wait(wait);
  check(deleted.revision == 4 && !deleted.databases.at("target").restoreReceipt,
      "tenant deletion retained the receipt");
}

void releaseAfterPurge(kj::WaitScope& wait) {
  {
    BucketFacts b;
    auto m = initial("a");
    m.databases["name"] = {{nsId, 1, "active", 1024}, {}};
    b.seed(m);
    b.namespaces[nsId] = {nsId, "a", NamespaceRegistration::DATABASE, 1024, 8};
    b.deletedNamespaces.insert(nsId);
    Client c(b);
    std::optional<Publication> attempt;
    fails(c.store.removeAfterPurge(b.namespaces.at(nsId), attempt), wait);
    check(!attempt && b.history.at("a").size() == 1, "released an active mapping");
  }
  {
    BucketFacts b;
    auto m = initial("a");
    m.databases["name"] = {{nsId, 1, "deleting", 1024}, {}};
    b.seed(m);
    auto reg = NamespaceRegistration{nsId, "a", NamespaceRegistration::DATABASE, 1024, 8};
    b.namespaces[nsId] = reg;
    b.deletedNamespaces.insert(nsId);
    Client c(b);
    c.io.before = [&](const Step& op) {
      if (!op.write || op.name != key(ManifestKey{"a", 2})) return;
      auto winner = m;
      winner.revision = 2;
      winner.note = "other edit";
      winner.computation[0] = 2;
      b.seed(winner);
      b.namespaces.at(nsId).tenantId = "b";
    };
    std::optional<Publication> attempt;
    fails(c.store.removeAfterPurge(reg, attempt), wait);
    check(b.history.at("a").rbegin()->first == 2 && c.io.count(key(NamespaceKey{nsId, false})) == 2 &&
        b.changes.empty(), "release did not recheck registration ownership after losing a race");
  }
  for (bool database: {true, false}) {
    for (bool conflict: {true, false}) {
      BucketFacts b;
      auto m = initial("a");
      auto kind = database ? NamespaceRegistration::DATABASE : NamespaceRegistration::CLASS;
      NamespaceRegistration reg{nsId, "a", kind, 1024, 8};
      b.namespaces[nsId] = reg;
      auto set = [&](Manifest& m, const std::string& id, std::string status) {
        ManifestNamespace ns{id, m.revision, status, 1024};
        if (database) m.databases["name"] = {ns, {}};
        else m.workers["w"].namespaces["name"] = ns;
      };
      set(m, nsId, "deleting");
      b.seed(m);
      Client c(b);
      std::optional<Publication> attempt;
      fails(c.store.removeAfterPurge(reg, attempt), wait);
      b.deletedNamespaces.insert(nsId);
      auto mismatch = reg;
      ++mismatch.createdUnixMs;
      fails(c.store.removeAfterPurge(mismatch, attempt), wait);
      check(!attempt && b.history.at("a").size() == 1, "released without matching deletion evidence");
      c.io.before = [&](const Step& op) {
        if (!conflict || !op.write || op.name != key(ManifestKey{"a", 2})) return;
        // Another purger finished, then a new use of the same name won.
        auto other = initial("a", 2);
        b.seed(other);
        other.revision = 3;
        other.computation[0] = 3;
        std::string fresh(64, 'd');
        set(other, fresh, "active");
        b.namespaces[fresh] = {fresh, "a", kind, 1024, 12};
        b.seed(other);
      };
      auto released = std::get<Manifest>(c.store.removeAfterPurge(reg, attempt).wait(wait));
      if (conflict) {
        auto& entry = database ? static_cast<ManifestNamespace&>(released.databases.at("name")) :
            released.workers.at("w").namespaces.at("name");
        check(released.revision == 3 && entry.id == std::string(64, 'd') && b.changes.empty(),
            "release removed a new use of the same name");
      } else {
        check(released.revision == 2 && released.databases.empty() &&
            (database || released.workers.at("w").namespaces.empty()) && b.changes.size() == 1,
            "purged namespace still reserved");
      }
    }
  }
}

void tenantDeletion(kj::WaitScope& wait) {
  BucketFacts system;
  system.seed(initial("default"));
  Client admin(system);
  auto erase = [](const Manifest& base) {
    Revision r{base};
    r.manifest.status = "deleting";
    r.manifest.hostnames.clear();
    return r;
  };
  fails(admin.commit("default", erase), wait);
  check(system.history.at("default").size() == 1, "deleted the system tenant");

  BucketFacts b;
  auto m = initial("a");
  m.databases["old"] = {{nsId, 1, "active", 1024}, {}};
  b.namespaces[nsId] = {nsId, "a", NamespaceRegistration::DATABASE, 1024, 8};
  b.seed(m);
  Client c(b);
  c.commit("a", erase).wait(wait);
  // The tenant mark covers step 1 only. Step 5 still needs evidence
  // for the exact registration, even while the entry reads active.
  std::optional<Publication> premature;
  auto record = b.namespaces.at(nsId);
  fails(c.store.removeAfterPurge(record, premature), wait);
  auto other = b;
  other.deletedNamespaces.insert(nsId);
  Client mismatch(other);
  ++record.createdUnixMs;
  fails(mismatch.store.removeAfterPurge(record, premature), wait);
  check(!premature && b.history.at("a").size() == 2 && other.history.at("a").size() == 2,
      "tenant mark bypassed namespace evidence");
  auto marked = c.commit("a", [](auto& base) {
    Revision r{base};
    r.manifest.databases.at("old").status = "deleting";
    return r;
  }).wait(wait);
  check(marked.revision == 3 && marked.status == "deleting" &&
      marked.databases.at("old").status == "deleting", "blocked tenant cleanup");
  // The purge owner has finished its scan. No new work may slip in.
  for (bool database: {false, true}) {
    fails(c.commit("a", [&](auto& base) {
      Revision r{base};
      std::string id(64, 'd');
      if (database) r.manifest.databases["new"] = {{id, 4, "active", 1024}, {}};
      else r.manifest.workers["w"].namespaces["new"] = {id, 4, "active", 1024};
      auto kind = database ? NamespaceRegistration::DATABASE : NamespaceRegistration::CLASS;
      r.registrations.push_back({id, "a", kind, 1024, 11});
      return r;
    }), wait);
  }
  fails(c.commit("a", addVersion), wait);
  fails(c.commit("a", append("ordinary work")), wait);
  check(b.history.at("a").size() == 3 && b.namespaces.size() == 1 && b.content.empty() &&
      b.computations == 2, "accepted new work during tenant deletion");
  b.deletedNamespaces.insert(nsId);
  std::optional<Publication> attempt;
  auto released = std::get<Manifest>(c.store.removeAfterPurge(b.namespaces.at(nsId), attempt).wait(wait));
  check(released.status == "deleting" && released.databases.empty(), "blocked release during tenant deletion");
}

void refreshRegistrations(kj::WaitScope& wait) {
  auto age = key(NamespaceKey{nsId, false});
  auto classId = std::string(64, '1');
  auto classPlaceholder = std::string(64, 'f');
  for (bool slow: {false, true}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    auto edit = [&](auto& base) {
      auto r = deploy(base);
      r.manifest.workers["w"].namespaces["class"] = {classPlaceholder, 2, "active", 1024};
      r.registrations.push_back({classPlaceholder, "a", NamespaceRegistration::CLASS, 1024, 9});
      b.ages[age] = 50;
      b.ages[key(NamespaceKey{classId, false})] = 51;
      return r;
    };
    c.io.before = [&](auto& op) {
      if (slow && op.name == key(TenantIdKey{"a", true}) && c.io.count(op.name) == 3) {
        c.storage.elapsed += 50;
        b.ages[age] = 100;
      }
    };
    auto m = c.commit("a", edit).wait(wait);
    auto db = m.databases.at("db").id;
    auto cls = m.workers.at("w").namespaces.at("class").id;
    check((db == nsId) == !slow && cls != classId && b.namespaces.contains(nsId) && b.namespaces.contains(classId) &&
        b.namespaces.at(cls).shards == 1024 && b.namespaces.at(db).kind == NamespaceRegistration::DATABASE &&
        b.ids == (slow ? 4 : 3), "did not replace expired registrations throughout proposal");
  }

  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  std::optional<Publication> attempt;
  c.io.before = [](auto& op) {
    if (op.write && op.name == key(ManifestKey{"a", 2})) KJ_FAIL_REQUIRE("outstanding PUT");
  };
  fails(c.store.commit("a", deploy, attempt), wait);
  auto bytes = attempt->bytes;
  auto late = std::move(c.io.deliverLate);
  b.ages[age] = 51;
  c.io.before = nullptr;
  auto noEdit = [](auto&) -> Revision { KJ_UNREACHABLE; };
  fails(c.store.commit("a", noEdit, attempt), wait);
  check(attempt->bytes == bytes && !attempt->confirmed && b.ids == 1 &&
      b.computations == 1 && b.history.at("a").size() == 1, "changed an outstanding proposal");
  late();
  auto committed = std::get<Manifest>(c.store.commit("a", noEdit, attempt).wait(wait));
  check(committed.databases.at("db").id == nsId && attempt->confirmed && attempt->bytes == bytes,
      "lost an outstanding proposal after registration expiry");
}

void interruptedRegistration(kj::WaitScope& wait) {
  enum Outcome { REGISTERED, RETIRED, OUTSTANDING };
  for (auto outcome: {REGISTERED, RETIRED, OUTSTANDING}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    std::optional<Publication> attempt;
    auto slot = key(NamespaceKey{nsId, false});
    c.io.before = [&](const Step& op) {
      if (outcome == OUTSTANDING && op.write && op.name == slot) KJ_FAIL_REQUIRE("unanswered registration");
      if (op.name == key(TenantIdKey{"a", true}) && b.namespaces.contains(nsId)) {
        KJ_FAIL_REQUIRE("stopped before creating the revision");
      }
    };
    fails(c.store.commit("a", deploy, attempt), wait);
    check(!attempt && b.ids == 1 && b.namespaces.contains(nsId) == (outcome != OUTSTANDING),
        "wrong boundary before dispatch");
    auto late = std::move(c.io.deliverLate);
    if (outcome == RETIRED) {
      // A sweep observes X, a competing revision settles X's slot,
      // and both the registration and mark are eventually retired.
      b.seed(initial("a", 2));
      b.deletedNamespaces.insert(nsId);
      b.namespaces.erase(nsId);
      b.deletedNamespaces.erase(nsId);
    }
    bool delivered = false;
    c.io.before = [&](const Step& op) {
      if (outcome == OUTSTANDING && op.write && op.name.starts_with(namespacesPrefix()) && !delivered) {
        delivered = true;
        late();  // After preflight, just before the new registration arrives.
      }
    };
    auto done = c.store.commit("a", deploy, attempt).wait(wait);
    auto writes = std::count_if(c.io.steps.begin(), c.io.steps.end(), [&](const Step& op) {
      return op.write && op.name == slot;
    });
    const auto& current = std::get<Manifest>(done);
    auto id = current.databases.at("db").id;
    check(writes == 1 && b.ids == 2 && id != nsId && id != placeholder && b.namespaces.contains(id) &&
        b.namespaces.contains(nsId) == (outcome != RETIRED) && delivered == (outcome == OUTSTANDING) &&
        current.revision == (outcome == RETIRED ? 3 : 2), "reused a registration after interruption");
  }
}

void namespaceRebase(kj::WaitScope& wait) {
  for (bool ambiguous: {true, false}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    std::optional<Publication> attempt;
    unsigned edits = 0;
    auto change = [&](const Manifest& m) {
      ++edits;
      return deploy(m);
    };
    c.io.before = [&](const Step& op) {
      if (op.write && op.name == key(ManifestKey{"a", 2})) {
        auto winner = initial("a", 2);
        winner.note = "winner";
        b.seed(winner);
        if (ambiguous) {
          // Read-back is interrupted as well. Recompute only on retry.
          KJ_FAIL_REQUIRE("competing create, reply lost");
        }
      }
      if (ambiguous && !op.write && op.name == key(ManifestKey{"a", 2})) {
        KJ_FAIL_REQUIRE("read-back failed");
      }
      if (op.write && op.name == key(ManifestKey{"a", 3})) KJ_FAIL_REQUIRE("second PUT delayed");
    };
    if (ambiguous) {
      fails(c.store.commit("a", change, attempt), wait);
      check(attempt && edits == 1 && attempt->addedRegistrations[0].namespaceId == nsId, "wrong first proposal");
      ambiguous = false;
    }
    fails(c.store.commit("a", change, attempt), wait);
    check(attempt && !attempt->confirmed && edits == 2 && b.namespaces.size() == 2, "did not replace registration");
    auto id = attempt->revision.manifest.databases.at("db").id;
    auto bytes = attempt->bytes;
    check(id != nsId && b.namespaces.contains(id) && attempt->addedRegistrations.at(0).namespaceId == id,
        "reused namespace id on a new base");
    c.io.before = nullptr;
    auto done = std::get<Manifest>(c.store.commit("a", change, attempt).wait(wait));
    check(edits == 2 && done.note == "winner" && done.revision == 3 && done.databases.at("db").id == id &&
        attempt->bytes == bytes && Storage::bytesOf(b.history.at("a").at(3)) == bytes,
        "retry of recomputed proposal changed namespace id or bytes");
  }
}

void retiredRegistration(kj::WaitScope& wait) {
  for (bool fresh: {true, false}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    auto id = fresh ? nsId : std::string(64, '1');
    b.deletedNamespaces.insert(id);
    if (!fresh) b.ages[key(NamespaceKey{nsId, false})] = 51;
    fails(c.commit("a", deploy), wait);
    check(!b.namespaces.contains(id) && b.history.at("a").size() == 1, "registered an id with a deletion mark");
  }

  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  c.storage.afterCreate = [&] {
    if (b.history.at("a").size() != 2) return;
    b.deletedNamespaces.insert(nsId);
    c.io.before = [&](const Step& op) {
      // Both records retire while the reader holds an older positive registration.
      if (op.name == key(NamespaceKey{nsId, true})) {
        b.namespaces.erase(nsId);
        b.deletedNamespaces.erase(nsId);
      }
    };
  };
  fails(c.commit("a", deploy), wait);
  check(b.history.at("a").at(3).databases.empty() && b.claims[host].empty() && b.changes.size() == 1,
      "registration retired during mark lookup was accepted as live");
}

void registrationFactsAfterCommit(kj::WaitScope& wait) {
  enum Fault { ABSENT, TENANT, SHARDS, STAMP, UNREADABLE, MARK_UNREADABLE };
  for (auto fault: {ABSENT, TENANT, SHARDS, STAMP, UNREADABLE, MARK_UNREADABLE}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    c.storage.afterCreate = [&] {
      switch (fault) {
        case ABSENT:
          b.namespaces.erase(nsId);
          b.deletedNamespaces.erase(nsId);
          break;
        case TENANT: b.namespaces.at(nsId).tenantId = "foreign"; break;
        case SHARDS: ++b.namespaces.at(nsId).shards; break;
        case STAMP: ++b.namespaces.at(nsId).createdUnixMs; break;
        case UNREADABLE:
        case MARK_UNREADABLE:
          c.io.before = [&](const Step& op) {
            if (op.name == key(NamespaceKey{nsId, fault == MARK_UNREADABLE})) {
              KJ_FAIL_REQUIRE("registration status uncertain");
            }
          };
          break;
      }
    };
    std::optional<Publication> attempt;
    fails(c.store.commit("a", deploy, attempt), wait);
    auto& history = b.history.at("a");
    check(attempt && attempt->confirmed && b.claims[host].empty(), "invalid repair order");
    if (fault == UNREADABLE || fault == MARK_UNREADABLE) {
      check(history.size() == 2 && history.at(2).databases.at("db").id == nsId && b.changes.empty(),
          "uncertain read triggered a removal");
      c.io.before = nullptr;
      auto result = c.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, attempt).wait(wait);
      check(std::get<Manifest>(result).revision == 2 && b.changes.size() == 1, "failed to resume after uncertainty");
    } else {
      check(history.size() == 3 && history.at(3).databases.empty() && history.at(3).workers.contains("worker") &&
          b.changes.size() == 1 && b.changes.begin()->second.revisions.at("a") == 3,
          "retained missing or mismatched registration");
    }
  }
}

void resumeSecondLook(kj::WaitScope& wait) {
  for (bool replace: {false, true}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    auto reused = script.key;
    b.put(script);
    c.io.before = [&](auto& op) {
      if (!op.write && op.name == key(reused) && b.history.at("a").contains(2)) KJ_FAIL_REQUIRE("second look lost");
    };
    std::optional<Publication> attempt;
    fails(c.store.commit("a", [](auto& base) {
      auto r = deploy(base);
      r.content.pop_back();  // Reuse the existing leaf.
      return r;
    }, attempt), wait);
    check(attempt->confirmed && attempt->addedContent.size() == 3 && attempt->addedRegistrations.size() == 1,
        "did not retain new references across confirmation");
    auto later = b.history.at("a").at(2);
    later.note = "other edit";
    later.revision = 3;
    if (replace) later.databases.at("db").id = std::string(64, 'f');
    b.seed(later);
    b.history.at("a").erase(1);
    b.deletedNamespaces.insert(nsId);
    b.content.erase(key(reused));
    c.io.before = nullptr;
    fails(c.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, attempt), wait);
    auto& result = b.history.at("a").rbegin()->second;
    check(result.note == "other edit" && b.content.at(key(reused)) == script.bytes && b.claims[host].empty() &&
        (replace ? result.databases.at("db").id == std::string(64, 'f') : result.databases.empty()),
        "retry needed the pruned base or removed a replacement");
  }
}

void namespaceLostAfterCommit(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  c.storage.afterCreate = [&] { b.deletedNamespaces.insert(nsId); };
  fails(c.commit("a", deploy), wait);
  auto& history = b.history.at("a");
  check(history.at(2).databases.at("db").id == nsId && history.at(3).databases.empty() &&
      history.at(3).workers.contains("worker") && b.claims[host].empty(), "did not abandon the marked registration");
}

void deletionDuringRepair(kj::WaitScope& wait) {
  enum Change { DELETING, REPLACED, OTHER_EDIT };
  for (auto change: {DELETING, REPLACED, OTHER_EDIT}) {
    for (bool beforeRead: {true, false}) {
      BucketFacts b;
      b.seed(initial("a"));
      Client c(b);
      auto& history = b.history.at("a");
      auto advance = [&] {
        auto next = history.at(2);
        next.note = "other edit";
        next.revision = 3;
        auto& entry = next.databases.at("db");
        if (change == DELETING) entry.status = "deleting";
        if (change == REPLACED) entry.id = std::string(64, 'd');
        b.seed(next);
      };
      c.storage.afterCreate = [&] {
        if (history.rbegin()->first != 2) return;
        b.deletedNamespaces.insert(nsId);
        if (beforeRead) advance();
      };
      c.io.before = [&](const Step& op) {
        if (!beforeRead && op.write && op.name == key(ManifestKey{"a", 3})) advance();
      };
      // Deletion has purged data, but is paused before aborting the
      // remaining multipart uploads. The mapping still consumes quota.
      std::optional<Publication> original;
      fails(c.store.commit("a", deploy, original), wait);
      const auto& latest = history.rbegin()->second;
      check(latest.note == "other edit" && b.claims[host].empty(), "announced an invalid edit");
      if (change == OTHER_EDIT) {
        check(latest.revision == 4 && latest.databases.empty() && b.changes.size() == 1,
            "did not recompute correction on the latest base");
      } else {
        const auto& entry = latest.databases.at("db");
        check(latest.revision == 3 && b.changes.empty() && (change == DELETING
            ? entry.id == nsId && entry.status == "deleting" : entry.id == std::string(64, 'd')),
            "released a name and quota before purge or removed a replacement namespace");
        if (change == DELETING) {
          // Resume the deletion actor. Only after multipart cleanup does
          // it publish the release, followed by a new use of the name.
          auto released = latest;
          ++released.revision;
          released.databases.clear();
          b.seed(released);
          ++released.revision;
          auto newId = std::string(64, 'e');
          b.namespaces[newId] = {newId, "a", NamespaceRegistration::DATABASE, 1024, 20};
          released.databases["db"] = {{newId, released.revision, "active", 1024}, {}};
          b.seed(released);
          c.io.before = nullptr;
          fails(c.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, original), wait);
          check(history.rbegin()->first == 5 && history.at(5).databases.at("db").id == newId &&
              b.changes.empty(), "repeated correction removed a new use of the name");
        }
      }
    }
  }
}

void interruptedNamespaceRepair(kj::WaitScope& wait) {
  enum Cut { OUTSTANDING, DELIVERED, CURRENT, CHANGE, PRUNED };
  for (auto cut: {OUTSTANDING, DELIVERED, CURRENT, CHANGE, PRUNED}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    auto& history = b.history.at("a");
    const auto slot = key(ManifestKey{"a", 3});
    const auto position = key(ChangeKey{writerId, 1});
    c.storage.afterCreate = [&] { b.deletedNamespaces.insert(nsId); };
    c.io.before = [&](const Step& op) {
      if (!op.write) return;
      if (cut == CURRENT && op.name == key(ManifestKey{"a", {}})) KJ_FAIL_REQUIRE("current interrupted");
      if (cut == CHANGE && op.name == position) KJ_FAIL_REQUIRE("change interrupted");
      if (cut != CURRENT && cut != CHANGE && op.name == slot) {
        auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("correction outstanding"));
        markWriteOutcomeUnknown(error);
        kj::throwFatalException(kj::mv(error));
      }
    };
    auto add = [](const Manifest& base) {
      Revision r{base};
      r.manifest.workers["w"].namespaces["class"] = {placeholder, 2, "active", 1024};
      r.registrations.push_back({placeholder, "a", NamespaceRegistration::CLASS, 1024, 9});
      return r;
    };
    std::optional<Publication> attempt;
    auto error = fails(c.store.commit("a", add, attempt), wait);
    auto late = std::move(c.io.deliverLate);
    check(attempt && attempt->confirmed && history.at(2).workers.at("w").namespaces.size() == 1 &&
        c.storage.creates.size() == 2 && b.changes.empty(), "wrong correction boundary");
    if (cut == CURRENT || cut == CHANGE) {
      check(history.contains(3) && b.hints.at("a") == (cut == CURRENT ? 1 : 3), "wrong publication boundary");
      if (cut == CHANGE) late();  // Slot exists when the retry tries to publish the entry.
    } else {
      check(isWriteOutcomeUnknown(error) && !history.contains(3), "repair was not outstanding");
      if (cut != OUTSTANDING) late();
    }
    c.io.before = nullptr;
    auto noEdit = [](auto&) -> Revision { KJ_UNREACHABLE; };
    if (cut == PRUNED) {
      for (auto rev: {4, 5}) {
        auto successor = history.at(3);
        successor.revision = rev;
        successor.computation[0] = rev;
        b.seed(successor);
      }
      history.erase(1);
      history.erase(2);
      history.erase(3);
      auto result = c.store.commit("a", noEdit, attempt).wait(wait);
      check(std::get<LateRevision>(result).key.revision == 3 && b.changes.empty() && b.computations == 2,
          "replayed or announced an uncertain correction");
      continue;
    }
    auto retry = fails(c.store.commit("a", noEdit, attempt), wait);
    if (cut == OUTSTANDING) late();
    check(kj::str(retry.getDescription()).contains("new namespace unavailable after commit") &&
        b.computations == 2 && c.storage.creates.size() == (cut == OUTSTANDING ? 3 : 2) &&
        c.storage.creates.at(1) == c.storage.creates.back() &&
        history.rbegin()->first == 3 && history.at(3).workers.at("w").namespaces.empty() &&
        b.hints.at("a") == 3 && b.changes.size() == 1 && b.changes.at(position).revisions.at("a") == 3,
        "changed correction bytes, lost publication, or reported the edit as successful");
  }
}

void restoreAfterCommit(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  b.put(directory);
  b.put(script);
  c.storage.afterCreate = [&] { b.content.clear(); };
  c.io.before = [&](auto& op) {
    if (op.write && op.name == hostnamePrefix(host)) {
      check(b.content.at(key(root.key)) == root.bytes && b.content.at(key(directory.key)) == directory.bytes &&
          b.content.at(key(script.key)) == script.bytes, "announced before restoring missing content");
    }
  };
  c.commit("a", [](auto& base) {
    auto r = deploy(base);
    r.content.resize(1);
    return r;
  }).wait(wait);
  check(b.content.size() == 3, "post-commit check missed a staged module");
}

// Use the wire sizes of a GCM nonce and tag. This fake never decrypts.
SealedSecret sealed(std::string bytes) {
  return {std::string(12, 'a'), {json::base64(std::string(12, 'n')), json::base64(bytes + std::string(16, 't')), 1}};
}

Edit addSecret(std::string name) {
  return [name](const Manifest& m) {
    Revision r{m};
    r.manifest.workers["w"].secrets[name] = sealed("α");
    return r;
  };
}

void checkRefusal(const kj::Exception& error, unsigned status, const std::string& reason) {
  auto refusal = tenantRefusal(error);
  check(refusal && refusal->status == status && refusal->reason == reason &&
      refusal->code == (status == 422 ? "QUOTA_EXCEEDED" : "MANIFEST_TOO_LARGE"), "expected " + reason +
      ", got " + (refusal ? refusal->reason : error.getDescription().cStr()));
}

void budgets(kj::WaitScope& wait) {
  auto m = initial("a", 9);
  check(m.quotas.secretBytes == 2 * 1024 * 1024 && m.quotas.secrets == 1000 &&
      ManifestLimits{}.encodedBytes == 8 * 1024 * 1024, "tenant defaults");
  m.quotas.secrets = 2;
  m.quotas.secretBytes = 59;
  m.workers["old"].secrets["OLD"] = sealed("a");
  m = addSecret("NEW")(m).manifest;
  check(sealedBytes(m.workers.at("w").secrets.at("NEW")) == 30, "charge UTF-8 and seal overhead");
  auto accepted = encodeTenantWrite(m, {});
  BucketFacts backing;
  Client tool(backing);
  check(tool.storage.TenantStorage::encode(m, {}) == accepted, "storage and tool encoded different revisions");
  auto refused = [](const Manifest& m, ManifestLimits limits, unsigned status, std::string reason) {
    try {
      encodeTenantWrite(m, limits);
      throw std::runtime_error("accepted over-limit tool write");
    } catch (const kj::Exception& e) {
      checkRefusal(e, status, reason);
    }
  };
  --m.quotas.secrets;
  refused(m, {}, 422, "secrets: attempted 2, limit 1");
  ++m.quotas.secrets;
  --m.quotas.secretBytes;
  refused(m, {}, 422, "secretBytes: attempted 59, limit 58");
  ++m.quotas.secretBytes;
  check(encodeTenantWrite(m, {}) == accepted, "lost exact fit");
  m.note = std::string(5000, '"');
  auto size = encodeManifest(m, {}).size();
  auto mark = m;
  markTenantDeleting(mark);
  ++mark.revision;
  auto required = encodeManifest(mark, {}).size();
  check(required == size + 3, "deletion status and revision width");
  check(encodeTenantWrite(m, {required}).size() == size &&
      encodeTenantWrite(mark, {required}).size() == required, "rejected exact deletion fit");
  refused(m, {required - 1}, 413, "deleting manifest bytes: attempted " + std::to_string(required) +
      ", limit " + std::to_string(required - 1));
  auto claimed = m;
  claimed.hostnames[host] = {"request", 1};
  auto claimedSize = encodeManifest(claimed, {}).size();
  check(encodeTenantWrite(claimed, {claimedSize}).size() == claimedSize,
      "reserved released hostnames in the deletion revision");
  auto system = initial("default", 9);
  auto systemSize = encodeManifest(system, {}).size();
  check(encodeTenantWrite(system, {systemSize}).size() == systemSize,
      "reserved a deletion for the permanent system tenant");
  markTenantDeleting(system);
  try {
    encodeTenantWrite(system, {});
    throw std::runtime_error("tool accepted deletion of the system tenant");
  } catch (const kj::Exception&) {}
  auto last = initial("a", UINT64_MAX);
  try {
    encodeTenantWrite(last, {});
    throw std::runtime_error("deletion revision wrapped around");
  } catch (const kj::Exception&) {}
  markTenantDeleting(last);
  check(encodeTenantWrite(last, {}) == encodeManifest(last, {}), "reserved a second deletion");
  auto first = initial("a");
  first.deletion = R"({"steps":[]})";
  auto initialSize = encodeManifest(first, {}).size();
  refused(first, {initialSize}, 413, "deleting manifest bytes: attempted " + std::to_string(initialSize + 2) +
      ", limit " + std::to_string(initialSize));
  ++m.revision;
  refused(m, {size}, 413, "manifest bytes: attempted " + std::to_string(size + 1) +
      ", limit " + std::to_string(size));

  BucketFacts b;
  m.note.reset();
  b.seed(m);
  Client c(b);
  auto replace = [](const Manifest& base) {
    Revision r{base};
    r.manifest.workers["w"].secrets["NEW"] = sealed("xy");
    return r;
  };
  auto previous = c.commit("a", replace).wait(wait);
  auto larger = [](const Manifest& base) {
    Revision r{base};
    r.manifest.workers["w"].secrets["NEW"] = sealed("xyz");
    return r;
  };
  checkRefusal(fails(c.commit("a", larger), wait), 422, "secretBytes: attempted 60, limit 59");
  check(c.store.read("a").wait(wait) == previous, "refusal changed previous revision");
  c.commit("a", [](const Manifest& base) {
    Revision r{base};
    r.manifest.workers.at("old").secrets.clear();
    return r;
  }).wait(wait);
  check(c.commit("a", larger).wait(wait).revision == previous.revision + 2, "removal did not credit bytes");
}

// Exercise both deletion drivers and the real conditional writer. There
// is no room for another status change after marking the tenant.
void purgeAtReadBudget(kj::WaitScope& wait) {
  struct Purge final: Names {
    TenantStore& store;
    std::string steps;
    bool interrupt;
    Purge(Client& c, TenantStore& store, bool interrupt): Names(c.io), store(store), interrupt(interrupt) {}

    kj::Promise<bool> permanentlyDeleted(std::string id) override { co_return io.bucket.deleted.contains(id); }
    kj::Promise<void> markDeleting(NamespaceRegistration r) override {
      std::optional<Publication> attempt;
      auto result = co_await store.commit(r.tenantId, [r](const Manifest& m) -> std::optional<Revision> {
        const ManifestNamespace& entry = r.kind == NamespaceRegistration::DATABASE
            ? m.databases.at("name")
            : m.workers.at("w").namespaces.at("name");
        KJ_REQUIRE(entry.id == r.namespaceId && entry.shards == r.shards && entry.status == "active");
        KJ_REQUIRE(m.status == "deleting");
        return std::nullopt;  // The tenant already covered §9 step 1.
      }, attempt);
      KJ_REQUIRE(std::get<Manifest>(result).revision == 10);
      steps += "check ";
    }
    kj::Promise<void> markDeletedOnce(NamespaceDeletion mark) override {
      io.bucket.deletedNamespaces.insert(mark.namespaceId);
      steps += "mark ";
      co_return;
    }
    kj::Promise<void> announceDeletion(NamespaceRegistration) override { steps += "announce "; co_return; }
    kj::Promise<void> stopServing(NamespaceRegistration) override { steps += "stop "; co_return; }
    kj::Promise<void> abortUploads(std::string) override { steps += "abort "; co_return; }
    kj::Promise<void> purgeData(std::string) override {
      KJ_REQUIRE(!std::exchange(interrupt, false), "interrupted purge");
      steps += "purge ";
      co_return;
    }
    kj::Promise<void> removeFromManifest(NamespaceRegistration r) override {
      std::optional<Publication> attempt;
      auto result = co_await store.removeAfterPurge(r, attempt);
      KJ_REQUIRE(std::get<Manifest>(result).revision == 11);
      steps += "release ";
    }
  };

  struct Registry final: TenantRegistry {
    Purge& purge;
    explicit Registry(Purge& purge): purge(purge) {}
    kj::Promise<std::optional<TenantRegistration>> registration(std::string id) override {
      co_return TenantRegistration{id, 1};
    }
    kj::Promise<std::optional<TenantDeletion>> deletion(std::string id) override {
      if (!purge.io.bucket.deleted.contains(id)) co_return std::nullopt;
      co_return TenantDeletion{id, 20};
    }
    kj::Promise<unsigned> successors(std::string id, uint64_t after) override {
      co_return purge.io.bucket.history.at(id).rbegin()->first > after ? 1u : 0u;
    }
    kj::Promise<void> markDeleting(std::string id) override {
      std::optional<Publication> attempt;
      auto result = co_await purge.store.commit(id, [](const Manifest& base) -> std::optional<Revision> {
        if (base.status == "deleting") return std::nullopt;
        Revision edit{base};
        markTenantDeleting(edit.manifest);
        return edit;
      }, attempt);
      KJ_REQUIRE(std::get<Manifest>(result).status == "deleting");
    }
    kj::Promise<void> deleteNamespaces(std::string) override {
      co_await deleteNamespace(purge, purge.io.bucket.namespaces.at(nsId), 20);
    }
    kj::Promise<void> removeCredentials(std::string) override { purge.steps += "credentials "; co_return; }
    kj::Promise<void> markDeletedOnce(TenantDeletion mark) override {
      purge.io.bucket.deleted.insert(mark.tenantId);
      purge.steps += "permanent ";
      co_return;
    }
    kj::Promise<void> removeDirectory(std::string) override { purge.steps += "directory"; co_return; }
    kj::Promise<bool> registerOnce(TenantRegistration) override { KJ_UNREACHABLE; }
    kj::Promise<bool> initialManifest(std::string, InitialState) override { KJ_UNREACHABLE; }
    kj::Promise<std::optional<bool>> readInitialManifest(std::string) override { KJ_UNREACHABLE; }
    kj::Promise<void> publish(ManifestKey) override { KJ_UNREACHABLE; }
    kj::Promise<DeletedTenantPage> listDeleted(std::string, uint32_t) override { KJ_UNREACHABLE; }
    kj::Promise<TenantNamespacePage> listNamespaces(std::string, uint32_t) override { KJ_UNREACHABLE; }
    kj::Promise<void> revisitNamespace(NamespaceRegistration) override { KJ_UNREACHABLE; }
  };

  for (bool database: {true, false}) {
    for (bool lower: {false, true}) {
      BucketFacts b;
      auto base = initial("a", 9);
      auto kind = database ? NamespaceRegistration::DATABASE : NamespaceRegistration::CLASS;
      b.namespaces[nsId] = {nsId, "a", kind, 1024, 8};
      if (database) {
        base.databases["name"] = {{nsId, 1, "active", 1024}, {}};
      } else {
        base.workers["w"].namespaces["name"] = {nsId, 1, "active", 1024};
        base.workers["w"].routes = {{"*", "/a"}, {"*", "/b"}};
      }
      base.note = "";
      base.note->assign(8189 - encodeManifest(base, {}).size(), 'x');
      check(encodeTenantWrite(base, {8192}).size() == 8189, "missing deletion reservation");
      b.seed(base);
      Client c(b);
      c.storage.useManifestCodec = true;
      c.storage.readLimit = 8192;
      auto limits = lower ? ManifestLimits{4096, 1, 1} : ManifestLimits{8192};
      TenantStore store(c.storage, c.namespaces, c.claims, c.changes, {writerId, 1}, limits, c.graph);
      Purge purge(c, store, lower);
      Registry registry(purge);
      if (lower) {
        fails(deleteTenant(registry, "a", 20), wait);
        check(purge.steps == "check mark announce stop abort " && b.deleted.empty() &&
            c.storage.creates.size() == 1, "interruption lost the mapping or credentials");
        purge.steps.clear();
      }
      deleteTenant(registry, "a", 20).wait(wait);
      check(c.storage.creates.size() == 2 && c.storage.creates.front().size() == 8192,
          "purge required another manifest write");
      auto extra = decodeManifest(c.storage.creates.front(), "a", 10, 8192);
      ++extra.revision;
      if (database) extra.databases.at("name").status = "deleting";
      else extra.workers.at("w").namespaces.at("name").status = "deleting";
      check(encodedManifestSize(extra) == 8194, "individual mapping mark unexpectedly fit");

      auto released = decodeManifest(c.storage.creates.back(), "a", 11, 8192);
      auto expected = base;
      markTenantDeleting(expected);
      expected.revision = 11;
      expected.writer = released.writer;
      expected.computation = released.computation;
      if (database) expected.databases.clear();
      else expected.workers.at("w").namespaces.clear();
      std::string prefix = lower ? "" : "check mark ";
      check(released == expected && b.deleted.contains("a") &&
          purge.steps == prefix + "announce stop abort purge release credentials permanent directory",
          "tenant deletion changed retained fields or skipped a purge step");
    }
  }
}

void loweredDeletionBudget(kj::WaitScope& wait) {
  auto base = initial("a", 9);
  base.updatedAtUnixMs = 1;
  base.deletion = R"({"steps":[]})";
  base.workers["w"].secrets["VALUE"] = sealed("abc");
  base.note = "";
  base.note->assign(8189 - encodeManifest(base, {}).size(), 'x');
  check(encodeTenantWrite(base, {8192}).size() == 8189, "previous write did not reserve the mark");
  auto mark = [](const Manifest& m) {
    Revision edit{m};
    markTenantDeleting(edit.manifest);
    return edit;
  };
  BucketFacts b;
  b.seed(base);
  Client c(b, writerId, 4096);
  c.storage.useManifestCodec = true;
  c.storage.readLimit = 8192;
  checkRefusal(fails(c.commit("a", [](const Manifest& m) { return Revision{m}; }), wait),
      413, "manifest bytes: attempted 8190, limit 4096");
  // A timestamp change is allowed by the transition rules, but is not
  // the exact first mark reserved on the original write.
  checkRefusal(fails(c.commit("a", [&](const Manifest& m) {
    auto r = mark(m);
    ++r.manifest.updatedAtUnixMs;
    return r;
  }), wait), 413, "manifest bytes: attempted 8192, limit 4096");
  check(c.storage.creates.empty() && c.store.read("a").wait(wait) == base, "ordinary limit bypass");

  auto result = c.commit("a", mark).wait(wait);
  auto expected = mark(base).manifest;
  ++expected.revision;
  expected.writer = result.writer;
  expected.computation = result.computation;
  check(result == expected && c.storage.creates.size() == 1 && c.storage.creates[0].size() == 8192 &&
      b.hints.at("a") == 10 && b.changes.size() == 1, "mark compacted or not published");
  Client restarted(b, secondId, 4096);
  restarted.storage.useManifestCodec = true;
  restarted.storage.readLimit = 8192;
  check(decodeManifest(c.storage.creates[0], "a", 10, 8192) == expected &&
      restarted.store.read("a").wait(wait) == expected, "unreadable deletion mark after restart");
  checkRefusal(fails(restarted.commit("a", mark), wait), 413, "manifest bytes: attempted 8192, limit 4096");
  check(restarted.storage.creates.empty(), "later edit used first mark budget");

  // The higher allowance belongs to one proposal, not to the writer.
  auto other = base;
  other.tenantId = "b";
  b.seed(other);
  checkRefusal(fails(c.commit("b", [](const Manifest& m) { return Revision{m}; }), wait),
      413, "manifest bytes: attempted 8190, limit 4096");
  check(c.storage.creates.size() == 1 && c.store.read("b").wait(wait) == other, "leaked read allowance");

  // Lose the first PUT to a new active revision. Recompute the exact
  // mark from the winner, including its note and the wider revision.
  BucketFacts race;
  auto earlier = base;
  earlier.revision = 8;
  earlier.note->front() = 'y';
  race.seed(earlier);
  Client retry(race, writerId, 4096);
  retry.storage.useManifestCodec = true;
  retry.storage.readLimit = 8192;
  retry.io.before = [&](const Step& step) {
    if (step.write && step.name == key(ManifestKey{"a", 9})) race.seed(base);
  };
  auto won = retry.commit("a", mark).wait(wait);
  check(won.revision == 10 && won.note == base.note && won.status == "deleting" &&
      retry.storage.creates.size() == 2 && retry.storage.creates[0].size() == 8191 &&
      retry.storage.creates[1].size() == 8192, "lost deletion budget on conflict");

  // A nonconforming historical writer filled the entire read budget.
  BucketFacts bad;
  base.note->append("xxx");
  bad.seed(base);
  Client limited(bad, writerId, 4096);
  limited.storage.useManifestCodec = true;
  limited.storage.readLimit = 8192;
  checkRefusal(fails(limited.commit("a", mark), wait), 413,
      "deleting manifest bytes (read budget): attempted 8195, limit 8192");
  check(limited.storage.creates.empty() && limited.store.read("a").wait(wait) == base,
      "mark above the read budget displaced a readable revision");
}

void versionAndRouteLimits(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  c.storage.useManifestCodec = true;
  auto previous = c.commit("a", [](const Manifest& base) {
    auto r = addVersion(base);
    auto second = makeDefinition(directory, "second");
    r.manifest.workers.at("worker").versions["second"] = {second.key.hash, base.revision + 1};
    r.content.push_back(second);
    r.manifest.workers.at("worker").routes = {{"*", "/a"}, {"*", "/b"}};
    r.manifest.workers["other"].routes = {{"*", "/c"}};
    return r;
  }).wait(wait);
  auto refused = [&](Edit edit, const char* reason) {
    checkRefusal(fails(c.commit("a", edit), wait), 422, reason);
    check(c.store.read("a").wait(wait) == previous && c.storage.creates.size() == 1,
        "count refusal changed retained versions or routes");
    auto candidate = edit(previous).manifest;
    ++candidate.revision;
    try {
      encodeTenantWrite(candidate, {8192, 2, 3});
      throw std::runtime_error("tool accepted excessive version or route count");
    } catch (const kj::Exception& e) {
      checkRefusal(e, 422, reason);
    }
  };
  refused([](const Manifest& base) {
    Revision r{base};
    r.manifest.quotas.versionsPerWorker = 1;
    return r;
  }, "versionsPerWorker: attempted 2, limit 1");
  refused([](const Manifest& base) {
    Revision r{base};
    auto extra = makeDefinition(directory, "third", false, "entry", "other");
    r.manifest.workers.at("other").versions["third"] = {extra.key.hash, base.revision + 1};
    r.content.push_back(extra);
    return r;
  }, "versions: attempted 3, limit 2");
  refused([](const Manifest& base) {
    Revision r{base};
    r.manifest.workers.at("other").routes.push_back({"*", "/d"});
    r.manifest.workers["z"].routes.push_back({"*", "/e"});
    return r;
  }, "routes: attempted 5, limit 3");

  // Lower each aggregate limit independently. Retaining the existing
  // entries on the exact deletion mark is mandatory. No edit inherits it.
  for (bool versions: {true, false}) {
    auto retained = b;
    Client lower(retained, secondId);
    lower.storage.useManifestCodec = true;
    auto limits = versions ? ManifestLimits{8192, 1, 3} : ManifestLimits{8192, 2, 2};
    TenantStore store(lower.storage, lower.namespaces, lower.claims, lower.changes, {secondId, 1}, limits, lower.graph);
    auto reason = versions ? "versions: attempted 2, limit 1" : "routes: attempted 3, limit 2";
    auto mark = [](const Manifest& m) {
      Revision r{m};
      markTenantDeleting(r.manifest);
      return r;
    };
    std::optional<Publication> attempt;
    checkRefusal(fails(store.commit("a", [&](const Manifest& m) {
      auto r = mark(m);
      ++r.manifest.updatedAtUnixMs;
      return r;
    }, attempt), wait), 422, reason);
    check(!attempt && lower.storage.creates.empty(), "ordinary edit bypassed reduced count limit");
    auto result = std::get<Manifest>(store.commit("a", mark, attempt).wait(wait));
    check(result.status == "deleting" && result.workers == previous.workers &&
        decodeManifest(lower.storage.creates.at(0), "a", result.revision, 8192) == result,
        "deletion after count reduction changed the retained inventory");
    attempt.reset();
    checkRefusal(fails(store.commit("a", mark, attempt), wait), 422, reason);
    check(lower.storage.creates.size() == 1, "count exception leaked to a later edit");
  }
}

void encodedRetry(kj::WaitScope& wait, bool successorOnly) {
  // At revision 8 the first mark fits exactly. After a conflict the
  // candidate still fits at 9, but its deletion would need revision 10.
  // Also exercise the original candidate check against a legacy winner.
  const uint64_t contested = successorOnly ? 8 : 9;
  auto base = initial("a", contested - 1);
  base.workers["w"].secrets["NEW"] = sealed("α");
  base.note = "";
  const size_t firstSize = successorOnly ? 8190 : 8189;
  base.note->assign(firstSize - encodeManifest(base, {}).size(), 'x');
  BucketFacts b;
  b.seed(base);
  Client c(b);
  c.storage.useManifestCodec = true;
  auto winner = base;
  winner.revision = contested;
  if (!successorOnly) winner.note->append("xxx");
  auto winnerBytes = encodeManifest(winner, {});
  check(winnerBytes.size() == (successorOnly ? 8190 : 8192), "unexpected winner size");
  ManifestKey slot{"a", contested};
  c.io.before = [&](const Step& step) {
    if (step.write && step.name == key(slot)) b.history["a"].emplace(contested, winner);
  };
  unsigned edits = 0;
  auto error = fails(c.commit("a", [&](const Manifest& m) {
    ++edits;
    return Revision{m};
  }), wait);
  const auto reason = successorOnly ? "deleting manifest bytes: attempted 8193, limit 8192"
                                    : "manifest bytes: attempted 8193, limit 8192";
  checkRefusal(error, 413, reason);
  check(edits == 2 && c.storage.creates.size() == 1 && c.store.read("a").wait(wait) == winner,
      "encoded limit retry changed the winner");
  check(c.storage.manifestEncodes == 1, "over-budget retry escaped staging");
  auto stored = c.storage.read(slot).wait(wait);
  check(stored && stored->bytes == winnerBytes && c.storage.creates.front().size() == firstSize &&
      decodeManifest(c.storage.creates.front(), "a", contested).workers == base.workers, "wrong conflict bytes");
  // Staging rejects the retry first. Independently check the storage
  // encoder with the same candidate and caller-supplied write limit.
  ++winner.revision;
  try {
    c.storage.encode(winner, {8192});
    throw std::runtime_error("storage encoder ignored write limit");
  } catch (const kj::Exception& error) {
    checkRefusal(error, 413, reason);
  }
}

void conflicts(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  c.io.before = [&](const Step& step) {
    if (step.write && step.name == key(ManifestKey{"a", 2})) {
      auto other = initial("a", 2);
      other.quotas.versionsPerWorker = 1;
      auto first = makeDefinition(directory, "first");
      b.put(first);
      other.workers["worker"].versions["first"] = {first.key.hash, 2};
      b.history["a"].emplace(2, other);
    }
  };
  unsigned calls = 0;
  checkRefusal(fails(c.commit("a", [&](auto& m) {
    ++calls;
    return addVersion(m);
  }), wait), 422, "versionsPerWorker: attempted 2, limit 1");
  check(calls == 2 && b.history["a"].size() == 2 && b.changes.empty(), "quota not checked after conflict");

  for (bool ours: {true, false}) {
    BucketFacts facts;
    facts.seed(initial("a"));
    Client writer(facts);
    calls = 0;
    writer.storage.afterCreate = [&] {
      if (calls == 1) {
        if (!ours) facts.history["a"].at(2).note = "winner";
        KJ_FAIL_REQUIRE("lost revision response");
      }
    };
    auto m = writer.commit("a", [&](auto& base) {
      ++calls;
      return append("x")(base);
    }).wait(wait);
    check(calls == (ours ? 1 : 2) && m.revision == calls + 1 &&
        m.note == (ours ? "x" : "winnerx"), "lost response confused with conflict");
    check(facts.hints.at("a") == m.revision && facts.changes.size() == 1, "unfinished publication");
  }
  BucketFacts uncertain;
  uncertain.seed(initial("a"));
  Client writer(uncertain);
  writer.io.before = [&](auto& op) {
    if (op.write) KJ_FAIL_REQUIRE("request still outstanding");
  };
  calls = 0;
  auto error = fails(writer.commit("a", [&](auto& base) {
    ++calls;
    return append("x")(base);
  }), wait);
  check(isWriteOutcomeUnknown(error) && calls == 1 && uncertain.changes.empty() &&
      writer.storage.starts == std::vector<uint64_t>{1, 2}, "unresolved create was replayed or misclassified");
}

void delayedClaims(kj::WaitScope& wait) {
  for (bool completedByPeer: {true, false}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    c.claims.loseResponse = !completedByPeer;
    c.io.before = [&](auto& op) {
      if (op.write && op.name == hostnamePrefix(host) && completedByPeer) {
        b.claims[host][1] = {host, "a", "request", 1};
      }
      if (!completedByPeer && op.name == key(HostnameKey{host, 1})) {
        auto successor = b.history.at("a").at(2);
        successor.revision = 3;
        successor.hostnames.clear();
        b.seed(successor);
        successor.revision = 4;
        successor.hostnames[host] = {"new", 2};
        b.seed(successor);
        b.claims[host][2] = {host, "a", "new", 2};
      }
    };
    auto request = c.commit("a", deploy);
    if (completedByPeer) {
      check(request.wait(wait).hostnames.at(host) == HostnamePair{"request", 1} && b.claims[host].size() == 1,
          "rejected the same pair completed by a peer");
    } else {
      fails(kj::mv(request), wait);
      check(b.hints.at("a") == 4 && b.history.at("a").at(4).hostnames.at(host) == HostnamePair{"new", 2} &&
          c.io.count(key(HostnameKey{host, {}})) == 0 && b.changes.at(key(ChangeKey{writerId, 1})).claimedHostnames.empty(),
          "historical success replaced or announced as current");
    }
    check(c.io.count(key(HostnameKey{host, 1})) == 1, "did not read the original claim position");
  }

  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  std::optional<Publication> attempt;
  c.io.before = [](auto& op) {
    if (op.write && op.name == hostnamePrefix(host)) KJ_FAIL_REQUIRE("claim delayed");
  };
  fails(c.store.commit("a", deploy, attempt), wait);
  auto original = std::move(c.io.deliverLate);
  check(attempt->revision.claims.at(0).sequence == 1 && b.claims[host].empty(), "abandoned pending sequence");
  c.io.before = nullptr;
  original();
  auto result = c.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, attempt).wait(wait);
  check(std::get<Manifest>(result).revision == 2 && b.claims[host].size() == 1 &&
      b.claims[host].at(1).number == "request", "retargeted delayed claim");
}

void deleteWithPendingClaim(kj::WaitScope& wait) {
  for (bool occupied: {false, true}) {
    BucketFacts b;
    auto m = initial("red", 9);
    m.hostnames[host] = {"pending", 1};
    m.note = "";
    m.note->assign(8192 - encodeManifest(m, {}).size(), 'x');
    check(encodeTenantWrite(m, {8192}).size() == 8192, "active revision not at limit");
    auto replacement = m;
    replacement.hostnames[host] = {"another", 2};
    ++replacement.revision;
    check(encodedManifestSize(replacement) == 8193, "repair still fits");
    b.seed(m);
    b.seed(initial("blue"));
    if (occupied) b.claims[host][1] = {host, "blue", "other", 1};
    Client c(b, writerId, 4096);
    c.storage.readLimit = 8192;
    c.storage.useManifestCodec = true;
    c.io.before = [&](const Step& step) {
      // Repair cannot replace the losing pair at this limit. Even with
      // a vacant slot, deletion must not acquire the name first.
      check(!step.write || (step.name != manifestsPrefix("red") && step.name != hostnamePrefix(host)),
          "deletion attempted a hostname repair");
      if (!occupied || !step.write || step.name != key(ManifestKey{"red", 10})) return;
      auto winner = m;
      ++winner.revision;
      winner.note->pop_back();
      winner.hostnames[host].number = "changed";
      b.seed(winner);
    };
    auto removed = c.commit("red", [](const Manifest& base) {
      Revision edit{base};
      markTenantDeleting(edit.manifest);
      return edit;
    }).wait(wait);
    check(removed.status == "deleting" && removed.hostnames.empty() && removed.revision == (occupied ? 11 : 10) &&
        removed.note == b.history.at("red").at(removed.revision - 1).note &&
        b.claims[host].size() == (occupied ? 1 : 0) && (!occupied || b.claims[host].at(1).tenantId == "blue") &&
        b.changes.size() == 1 && b.changes.begin()->second.claimedHostnames.empty(),
        "deletion failed to withdraw only the current manifest's pending pairs");
  }
}

void claimSlots(kj::WaitScope& wait) {
  for (bool occupied: {false, true}) {
    BucketFacts b;
    auto m = initial("a");
    m.hostnames[host] = {"pending", 5};
    b.seed(m);
    b.seed(initial("b"));
    b.claims[host][4] = {host, "b", "former", 4};
    if (occupied) b.claims[host][5] = {host, "b", "released", 5};
    Client c(b);
    // Race the first ordinary PUT after repair, independently of when
    // the store computes the edit on the pending pair.
    c.io.before = [&](const Step& step) {
      if (!step.write || step.name != key(ManifestKey{"a", occupied ? 3u : 2u})) return;
      auto other = b.history.at("a").rbegin()->second;
      ++other.revision;
      other.note = "other";
      b.seed(other);
    };
    auto result = c.commit("a", append(" edit")).wait(wait);
    auto pair = result.hostnames.at(host);
    check(c.storage.creates.size() == 2 && result.note == "other edit" && pair.sequence == (occupied ? 6 : 5) &&
        (pair.number != "pending") == occupied && ownsHostname(b.claims.at(host).at(pair.sequence), result) &&
        c.io.count(key(HostnameKey{host, 5})) > 0, "lost the intended claim slot across repair or recomputation");
    if (occupied) {
      check(result.revision == 4 && b.history.at("a").at(2).hostnames.at(host) == pair,
          "repair did not conditionally replace in one revision");
    }
    fails(c.commit("a", [](auto& base) {
      auto invalid = Revision{base};
      ++invalid.manifest.hostnames.at(host).sequence;
      return invalid;
    }), wait);
  }

  BucketFacts b;
  auto m = initial("a");
  m.hostnames[host] = {"old", 5};
  b.seed(m);
  Client c(b);
  Claim from{host, "a", "old", 5}, to{host, "a", "next", 6};
  for (auto changed: {Claim{host, "a", "other", 5}, Claim{host, "a", "old", 4}}) {
    check(!c.claims.replacePair(changed, to).wait(wait) && !c.claims.removePair(changed).wait(wait),
        "conditional edit ignored a changed pair");
  }
  for (auto invalid: {Claim{host, "b", "next", 6}, Claim{"other.example", "a", "next", 6},
           Claim{host, "a", "old", 6}, Claim{host, "a", "next", 5}}) {
    check(!c.claims.replacePair(from, invalid).wait(wait), "invalid replacement");
  }
  check(c.claims.replacePair(from, to).wait(wait) && !c.claims.replacePair(from, to).wait(wait) &&
      b.history.at("a").size() == 2 && ownsHostname(to, b.history.at("a").at(2)), "not one conditional revision");
}

void delayedLoser(kj::WaitScope& wait) {
  for (unsigned conflicts: {0, 1}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    c.claims.removeConflicts = conflicts;
    unsigned tries = 0;
    c.io.before = [&](const Step& op) {
      if (!op.write) return;
      if (op.name == hostnamePrefix(host)) {
        auto winner = initial("b");
        winner.hostnames[host] = {"winner", 1};
        b.seed(winner);
        b.claims[host][1] = {host, "b", "winner", 1};
      }
      if (op.name != manifestsPrefix("a")) return;
      auto next = b.history.at("a").rbegin()->second;
      ++next.revision;
      if (++tries <= conflicts) {
        next.note = "intervening edit";
        b.seed(next);
        return;
      }
      // B releases. A helper changes the still-pending pair and claims
      // the next sequence with a different number before removal lands.
      b.seed(initial("b", 2));
      next.hostnames[host] = {"fresh", 2};
      b.seed(next);
      b.claims[host][2] = {host, "a", "fresh", 2};
    };
    std::optional<Publication> attempt;
    fails(c.store.commit("a", deploy, attempt), wait);
    check(tries == conflicts + 1 && ownsHostname(b.claims.at(host).at(2), b.history.at("a").rbegin()->second),
        "loser removed the helper's new number after release");
    c.io.before = nullptr;
    fails(c.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, attempt), wait);
    check(ownsHostname(b.claims.at(host).at(2), b.history.at("a").rbegin()->second) &&
        b.changes.size() == 1 && b.changes.begin()->second.claimedHostnames.empty(),
        "retry undid a different claim or announced a loss");
  }
}

void concurrentSameTenantClaim(kj::WaitScope& wait) {
  for (bool combined: {true, false}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    bool advanced = false;
    c.io.before = [&](const Step& op) {
      if (op.name != hostnamePrefix(host) || op.write || advanced) return;
      advanced = true;
      auto winner = initial("a", 2);
      winner.hostnames[host] = {"winner", 1};
      b.seed(winner);
      b.claims[host][1] = {host, "a", "winner", 1};
    };
    auto result = c.commit("a", [&](const Manifest& base) {
      Revision r{base};
      r.manifest.hostnames[host] = {"mine", 0};
      r.claims.push_back({host, "a", "mine", 0});
      if (combined) r.manifest.note = "other work";
      return r;
    }).wait(wait);
    check(advanced && result.revision == (combined ? 3 : 2) &&
        result.hostnames.at(host) == HostnamePair{"winner", 1} && b.claims.at(host).size() == 1 &&
        c.claims.published.size() == 1 && c.claims.published.front().number == "winner" &&
        (combined ? result.note == "other work" : b.history.at("a").size() == 2),
        "same-tenant add failed to preserve and announce the winning pair");
  }
}

void forgedDeletion(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  b.namespaces[nsId] = {nsId, "b", NamespaceRegistration::DATABASE, 1024, 1};
  Client c(b);
  fails(c.commit("a", [](const Manifest& base) {
    auto r = append("note")(base);
    r.change.deletedNamespaces.push_back(nsId);
    return r;
  }), wait);
  check(b.history.at("a").size() == 1 && b.changes.empty(), "published a foreign namespace deletion");
}

void claimRaces(kj::WaitScope& wait) {
  {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    c.claims.defaultHost = host;
    fails(c.commit("a", deploy), wait);
    check(b.history.at("a").size() == 1 && b.content.empty(), "claimed the default hostname");
  }
  {
    BucketFacts b;
    b.seed(initial("a"));
    b.seed(initial("b"));
    b.claims[host][4] = {host, "b", "released", 4};
    Client c(b);
    c.claims.loseResponse = true;
    auto result = c.commit("a", deploy).wait(wait);
    check(result.revision == 2 && result.hostnames.at(host) == HostnamePair{"request", 5} &&
        b.claims[host].at(5).number == "request" &&
        c.io.count(key(HostnameKey{host, {}})) == 1 &&
        b.changes.at(key(ChangeKey{writerId, 1})).claimedHostnames == std::vector<std::string>{host},
        "lost claim response");
    fails(c.commit("a", [](auto& m) {
      Revision r{m};
      r.manifest.hostnames[host] = {"replaced", 5};
      return r;
    }), wait);
  }
  for (bool winBeforeRead: {true, false}) {
    BucketFacts b;
    b.seed(initial("a"));
    auto compete = [&] {
      auto other = initial("b");
      other.hostnames[host] = {"winner", 1};
      b.seed(other);
      b.claims[host][1] = {host, "b", "winner", 1};
    };
    Client c(b);
    if (winBeforeRead) compete();
    else c.io.before = [&](auto& op) {
      if (op.write && op.name == hostnamePrefix(host)) {
        compete();
        auto concurrent = b.history["a"].at(2);
        concurrent.revision = 3;
        concurrent.note = "later";
        b.history["a"].emplace(3, concurrent);
      }
    };
    fails(c.commit("a", deploy), wait);
    auto& latest = b.history["a"].rbegin()->second;
    check(latest.hostnames.empty() && b.claims[host].size() == 1, "retained a losing pair");
    if (winBeforeRead) check(latest.revision == 1 && b.content.empty(), "did not preflight owner");
    else check(latest.revision == 4 && latest.note == "later" && b.hints["a"] == 4 &&
        b.changes.size() == 1 && b.changes.begin()->second.claimedHostnames.empty(), "rollback overwrote unrelated changes");
  }
  {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    c.io.before = [&](auto& op) {
      if (op.name == hostnamePrefix(host) && op.write) {
        b.claims[host][1] = {host, "a", "other", 1};
      }
    };
    fails(c.commit("a", deploy), wait);
    check(b.history.at("a").at(3).hostnames.empty() && b.claims[host].at(1).number == "other",
        "confused two claims by the same tenant");
  }
  for (bool taken: {true, false}) {
    BucketFacts b;
    auto ours = initial("a");
    ours.hostnames[host] = {"pending", 1};
    b.seed(ours);
    if (taken) {
      auto owner = initial("b");
      owner.hostnames[host] = {"winner", 1};
      b.seed(owner);
      b.claims[host][1] = {host, "b", "winner", 1};
    }
    Client c(b);
    auto m = c.commit("a", append("edit")).wait(wait);
    check(m.hostnames.empty() == taken && b.claims.at(host).at(1).number == (taken ? "winner" : "pending"),
        "failed to reconcile interrupted claim");
  }
}
// Enumerate serial histories of individual storage operations. When two
// pending steps commute, sleeping the first until a conflicting step of
// the second avoids replaying equivalent permutations of independent I/O.
// Every prefix is reconstructed with fresh clients, including their edits.
enum class Race { SAME, DIFFERENT, DELETE_TENANT, LAST_BYTES };

kj::Promise<Manifest> erase(Client& c) {
  auto m = co_await c.commit("a", [](auto& base) {
    Revision r{base};
    r.manifest.status = "deleting";
    return r;
  });
  co_await c.io.visit(key(TenantIdKey{"a", true}), true);
  c.io.bucket.deleted.insert("a");
  co_await c.io.visit(tenantPrefix("a"), true);
  c.io.bucket.history.erase("a");
  c.io.bucket.hints.erase("a");
  co_return m;
}

// The winning revision and its successor both disappear. The delayed
// conditional create really succeeds at the old number, so no successor
// count or collision can substitute for the final permanent mark read.
void createAfterPurge(kj::WaitScope& wait, bool extraKeys) {
  BucketFacts b;
  b.seed(initial("a"));
  Client slow(b), other(b, secondId);
  slow.io.paused = true;
  std::optional<Publication> attempt;
  auto add = slow.store.commit("a", [](const Manifest& base) {
    Revision edit{base};
    edit.manifest.hostnames[host] = {"late", 0};
    edit.claims.push_back({host, "a", "late", 0});
    return edit;
  }, attempt);
  for (;;) {
    check(!add.poll(wait), "add finished before manifest dispatch");
    auto& step = slow.io.steps.back();
    if (step.write && step.name == key(ManifestKey{"a", 2})) break;
    slow.io.resume();
  }
  check(other.commit("a", append("winner")).wait(wait).revision == 2 &&
      erase(other).wait(wait).revision == 3 && b.deleted.contains("a") &&
      !b.history.contains("a") && !b.hints.contains("a"), "missing competing commit or purge");
  auto changes = b.changes.size();
  // Exercise both a truly empty final page and one with no successors
  // after the unrelated keys are filtered out.
  slow.storage.includeUnrelatedKeys = extraKeys;
  slow.io.paused = false;
  slow.io.resume();
  auto error = fails(kj::mv(add), wait);
  auto& history = b.history.at("a");
  check(history.size() == 1 && history.at(2).hostnames.at(host) == HostnamePair{"late", 1} &&
      slow.storage.starts == std::vector<uint64_t>{1, 2} &&
      slow.storage.lastPageSize == (extraKeys ? 2u : 0u) &&
      slow.io.steps.back().name == key(TenantIdKey{"a", true}) &&
      attempt && !attempt->confirmed && !isWriteOutcomeUnknown(error),
      "late create did not fail at the mark after the empty listing");
  check(b.claims[host].empty() && slow.claims.published.empty() && !b.hints.contains("a") &&
      b.changes.size() == changes && !other.store.read("a").wait(wait), "published after tenant deletion");
}

size_t schedules(kj::WaitScope& wait, Race race, const std::string& prefix = "", bool sleeping = false) {
  BucketFacts b;
  auto initialA = initial("a");
  if (race == Race::LAST_BYTES) initialA.quotas.secretBytes = 30;
  b.seed(initialA);
  b.seed(initial("b"));
  Client x(b, writerId), y(b, secondId);
  x.io.paused = y.io.paused = true;
  auto first = race == Race::LAST_BYTES ? x.commit("a", addSecret("X")) : x.commit("a", [](const Manifest& base) {
    KJ_REQUIRE(base.status == "active", "tenant deleting");
    return append("x")(base);
  });
  auto second = race == Race::LAST_BYTES ? y.commit("a", addSecret("Y"))
      : race == Race::DELETE_TENANT ? erase(y)
      : y.commit(race == Race::SAME ? "a" : "b", append("y"));
  auto ready = [&] { first.poll(wait); second.poll(wait); };
  ready();
  for (char step: prefix) {
    (step == 'x' ? x.io : y.io).resume();
    ready();
  }
  bool a = !first.poll(wait), d = !second.poll(wait);
  if (a || d) {
    size_t count = 0;
    if (a && !sleeping) count += schedules(wait, race, prefix + 'x');
    if (d) {
      bool commute = a && !x.io.steps.back().conflicts(y.io.steps.back());
      count += schedules(wait, race, prefix + 'y', commute);
    }
    return count;
  }
  x.io.paused = y.io.paused = false;
  if (race == Race::LAST_BYTES) {
    auto current = x.store.read("a").wait(wait).value();
    const auto& secrets = current.workers.at("w").secrets;
    check(current.revision == 2 && secrets.size() == 1 && b.changes.size() == 1, "one last-byte winner");
    bool won = secrets.contains("X");
    check((won ? first : second).wait(wait) == current, "winner mismatch");
    const std::string reason = "secretBytes: attempted 60, limit 30";
    checkRefusal(fails(kj::mv(won ? second : first), wait), 422, reason);
    // Reapply both edits as fresh commits. Only the winner can replace itself.
    for (bool retryX: {true, false}) {
      auto& client = retryX ? x : y;
      auto retry = client.commit("a", addSecret(retryX ? "X" : "Y"));
      if (retryX == won) current = retry.wait(wait);
      else checkRefusal(fails(kj::mv(retry), wait), 422, reason);
      check(client.store.read("a").wait(wait) == current && current.workers.at("w").secrets.size() == 1,
          "late retry replaced committed state");
    }
    return 1;
  }
  auto other = second.wait(wait);
  if (race == Race::DELETE_TENANT) {
    bool committed = false;
    try {
      first.wait(wait);
      committed = true;
    } catch (const kj::Exception&) {}
    check(!x.store.read("a").wait(wait), "late edit became visible after deletion");
    check(!committed || other.note == "x", "edit succeeded after delete");
  } else {
    auto ours = first.wait(wait);
    auto latest = x.store.read("a").wait(wait).value();
    check(b.changes.size() == 2 && b.changes.at(key(ChangeKey{writerId, 1})).revisions.at("a") == ours.revision &&
        b.changes.at(key(ChangeKey{secondId, 1})).revisions.at(other.tenantId) == other.revision, "lost a change");
    if (race == Race::SAME) {
      auto& history = b.history.at("a");
      check(history.size() == 3 && latest.revision == 3 && history.at(2).note == latest.note->substr(0, 1) &&
          (latest.note == "xy" || latest.note == "yx"), "non-serial tenant history");
      check(b.history.at("b").size() == 1, "modified cold tenant");
    } else {
      check(latest.note == "x" && other.note == "y" && latest.revision == 2 && other.revision == 2, "mixed tenants");
      for (auto* client: {&x, &y}) {
        std::string unrelated = client == &x ? "b" : "a";
        for (auto& op: client->io.steps) {
          check(!op.name.starts_with(tenantPrefix(unrelated)) &&
              !op.name.starts_with(key(TenantIdKey{unrelated, false})) && op.name != "registrations",
              "unrelated I/O");
        }
      }
    }
  }
  return 1;
}

// Cancel with a real request in flight. At every boundary of the retry,
// let the original PUT reach the bucket. Neither missing bytes nor an
// already occupied key can by themselves decide whether to rerun Edit.
void retries(kj::WaitScope& wait) {
  for (auto target: {key(ManifestKey{"a", 2}), hostnamePrefix(host), key(ManifestKey{"a", {}}),
           key(ChangeKey{writerId, 1})}) {
    for (size_t delay = 0;; ++delay) {
      BucketFacts b;
      b.seed(initial("a"));
      Client client(b);
      client.io.paused = true;
      std::optional<Publication> attempt;
      unsigned calls = 0;
      auto edit = [&](const Manifest& base) {
        ++calls;
        return deploy(base);
      };
      {
        auto original = client.store.commit("a", edit, attempt);
        for (;;) {
          check(!original.poll(wait), "missed interruption");
          auto& op = client.io.steps.back();
          if (op.write && op.name == target) break;
          client.io.resume();
        }
      }
      check(attempt.has_value(), "no retained proposal");
      auto writer = attempt->revision.manifest.writer;
      auto bytes = attempt->bytes;
      auto late = std::move(client.io.deliverLate);
      auto retry = client.store.commit("a", edit, attempt);
      size_t steps = 0;
      while (!retry.poll(wait)) {
        if (steps++ == delay) late();
        client.io.resume();
      }
      auto done = std::get<Manifest>(retry.wait(wait));
      if (delay == steps) late();
      check(attempt->confirmed && b.computations == 1 && attempt->bytes == bytes &&
          Storage::bytesOf(b.history.at("a").at(2)) == bytes, "retried with different bytes");
      check(calls == 1 && done.writer == writer && done.revision == 2 && b.history.at("a").size() == 2 &&
          b.hints.at("a") == 2 && b.changes.size() == 1 && b.claims.at(host).size() == 1 &&
          b.changes.at(key(ChangeKey{writerId, 1})).claimedHostnames == std::vector<std::string>{host},
          "retry changed committed identity or repeated mutation");
      if (delay >= steps) break;
    }
  }
}

void interruptedPreparation(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  std::optional<Publication> context;
  unsigned calls = 0;
  auto mutation = [&](auto& base) {
    ++calls;
    return addVersion(base);
  };
  c.io.before = [](auto& op) {
    if (op.write && op.name == key(ManifestKey{"a", 2})) KJ_FAIL_REQUIRE("delayed PUT");
  };
  fails(c.store.commit("a", mutation, context), wait);
  auto deliver = std::move(c.io.deliverLate);
  check(context.has_value(), "dispatched context lost");
  auto bytes = Storage::bytesOf(context->revision.manifest);
  c.io.before = [](auto& op) {
    if (op.write) KJ_FAIL_REQUIRE("retry upload failed");
  };
  fails(c.store.commit("a", mutation, context), wait);
  check(context.has_value() && Storage::bytesOf(context->revision.manifest) == bytes,
      "lost an uncertain proposal before redispatch");
  c.io.before = nullptr;
  deliver();
  auto outcome = c.store.commit("a", mutation, context).wait(wait);
  check(std::get<Manifest>(outcome).revision == 2 && calls == 1, "repeated a delayed mutation");
}

void identicalEdits(kj::WaitScope& wait) {
  for (bool sent: {false, true}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client client(b);
    client.io.paused = true;
    std::optional<Publication> first, second;
    {
      auto a = client.store.commit("a", append("x"), first);
      for (;;) {
        check(!a.poll(wait), "missed first request");
        auto& op = client.io.steps.back();
        if (sent && op.write && op.name == key(ManifestKey{"a", 2})) break;
        if (!sent && op.name == key(TenantIdKey{"a", true}) && client.io.count(op.name) == 3) break;
        client.io.resume();
      }
    }
    check(first.has_value() == sent, "unissued proposal retained or dispatched proposal forgotten");
    auto delayed = std::move(client.io.deliverLate);
    client.io.paused = false;
    auto success = client.store.commit("a", append("x"), second).wait(wait);
    check(std::get<Manifest>(success).note == "x", "independent writer did not commit");
    second.reset();
    if (sent) delayed();
    auto moved = std::move(first);
    first.reset();
    auto retried = client.store.commit("a", append("x"), moved).wait(wait);
    if (!sent) {
      check(std::get<Manifest>(retried).note == "xx", "unissued retry adopted independent edit");
      continue;
    }
    check(std::holds_alternative<Manifest>(retried) && b.history.at("a").contains(3) &&
        b.history.at("a").at(2).computation != b.history.at("a").at(3).computation,
        "definite same-writer loss did not produce a fresh computation");
    check(std::get<Manifest>(retried).note == "xx" && b.history.at("a").rbegin()->second.note == "xx",
        "independent identical edits collapsed");
  }
  // The canceled PUT can instead land while the second caller is
  // waiting for its own PUT. Its response is lost after the first wins.
  BucketFacts b;
  b.seed(initial("a"));
  Client client(b);
  client.io.paused = true;
  std::optional<Publication> first, second;
  {
    auto a = client.store.commit("a", append("x"), first);
    while (!a.poll(wait)) {
      auto& op = client.io.steps.back();
      if (op.write && op.name == key(ManifestKey{"a", 2})) break;
      client.io.resume();
    }
  }
  auto late = std::move(client.io.deliverLate);
  client.io.paused = false;
  client.io.before = [&](auto& op) {
    if (op.write && op.name == key(ManifestKey{"a", 2})) late();
  };
  client.storage.afterCreate = [] { KJ_FAIL_REQUIRE("second reply lost"); };
  auto result = client.store.commit("a", append("x"), second).wait(wait);
  check(std::get<Manifest>(result).note == "xx", "second writer adopted the first writer's delayed edit");
  check(b.history.at("a").at(2).computation != b.history.at("a").at(3).computation &&
      b.history.at("a").at(2).computation == first->revision.manifest.computation && b.computations == 3,
      "recomputation reused a random value");
}

void ambiguousHistories(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  c.io.before = [&](auto& op) {
    if (op.write && op.name == key(ManifestKey{"a", 2})) {
      auto other = initial("a", 2);
      other.writer = writerId;
      other.note = "x";
      b.seed(other);
    }
  };
  auto result = c.commit("a", append("x")).wait(wait);
  check(result.note == "xx" && result.revision == 3, "treated a definite loss as own success");

  BucketFacts pruned;
  pruned.seed(initial("a"));
  Client writer(pruned);
  std::optional<Publication> attempt;
  writer.storage.afterCreate = [&] {
    writer.io.before = [](auto&) { KJ_FAIL_REQUIRE("read-back unavailable"); };
    KJ_FAIL_REQUIRE("lost reply");
  };
  fails(writer.store.commit("a", append("x"), attempt), wait);
  writer.io.before = nullptr;
  writer.storage.afterCreate = nullptr;
  pruned.seed(initial("a", 3));
  pruned.seed(initial("a", 4));
  pruned.history.at("a").erase(1);
  pruned.history.at("a").erase(2);
  pruned.history["a"].emplace(2, initial("a", 2));
  auto uncertain = writer.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, attempt).wait(wait);
  check(std::holds_alternative<LateRevision>(uncertain) && pruned.history["a"].size() == 3 &&
      pruned.changes.empty(), "replayed an edit after a different revision replaced its original");
}

void lateCreates(kj::WaitScope& wait) {
  enum Interruption { PRUNED, REPLACED_PARENT, SUCCESSOR, REPLACED_CHILD };
  for (auto order: {PRUNED, REPLACED_PARENT, SUCCESSOR, REPLACED_CHILD}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    c.storage.pageSize = 1;
    auto& history = b.history["a"];
    auto advance = [&](uint64_t last) {
      for (uint64_t n = history.rbegin()->first + 1; n <= last; ++n) b.seed(initial("a", n));
      while (history.size() > 2) history.erase(history.begin());
    };
    auto original = history.at(1);
    c.io.before = [&](auto& op) {
      if (!op.write || op.name != key(ManifestKey{"a", 2}) || order == SUCCESSOR) return;
      advance(4);
      if (order == REPLACED_PARENT) {
        original.writer = writerId;
        history.emplace(1, original);
      }
    };
    c.storage.afterCreate = [&] {
      if (order == SUCCESSOR) {
        auto next = history.at(2);
        next.revision = 3;
        b.seed(next);
        history.erase(1);
      }
      if (order == REPLACED_CHILD) KJ_FAIL_REQUIRE("lost response");
    };
    c.storage.afterReadBytes = [&] {
      if (order == REPLACED_CHILD) {
        history.erase(2);
        history.emplace(2, initial("a", 2)).first->second.note = "replacement";
      }
    };
    unsigned calls = 0;
    std::optional<Publication> attempt;
    auto outcome = c.store.commit("a", [&](auto& m) {
      ++calls;
      return deploy(m);
    }, attempt).wait(wait);
    if (order == SUCCESSOR) {
      check(std::get<Manifest>(outcome).revision == 2 && history.contains(2) && b.hints.at("a") == 3 &&
          b.changes.size() == 1, "rejected one successor after pruning the predecessor");
      continue;
    }
    check(std::get<LateRevision>(outcome).key == ManifestKey{"a", 2} &&
        c.storage.starts == std::vector<uint64_t>{1, 2, 2}, "did not check the second successor page");
    check(calls == 1 && history.contains(2) && b.claims[host].empty() && b.changes.empty() &&
        b.hints.at("a") == 4, "published or deleted after failed confirmation");
    if (order == REPLACED_CHILD) check(history.at(2).note == "replacement", "deleted a replacement");
    check(c.store.read("a").wait(wait)->revision == b.hints.at("a"), "late create became current");
  }
}

void confirmationRaces(kj::WaitScope& wait) {
  for (bool markAfterListing: {true, false}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    std::optional<Publication> attempt;
    c.io.before = [&](const Step& op) {
      if (!markAfterListing && op.write && op.name == key(ManifestKey{"a", 2})) {
        b.seed(initial("a", 2));
        b.deleted.insert("a");
        b.history.erase("a");
        b.hints.erase("a");
      }
      if (markAfterListing && op.name == key(TenantIdKey{"a", true}) && c.storage.starts.size() == 2) {
        b.deleted.insert("a");
      }
    };
    if (markAfterListing) {
      c.storage.afterCreate = [&] {
        c.io.before = [](auto&) { KJ_FAIL_REQUIRE("read-back offline"); };
        KJ_FAIL_REQUIRE("response lost");
      };
      auto interleave = c.io.before;
      fails(c.store.commit("a", deploy, attempt), wait);
      check(attempt && !attempt->confirmed && b.history.at("a").contains(2), "not an ambiguous create");
      c.io.before = interleave;
      c.storage.afterCreate = nullptr;
    }
    fails(c.store.commit("a", deploy, attempt), wait);
    check(b.deleted.contains("a") && c.storage.starts == std::vector<uint64_t>{1, 2} &&
        !attempt->confirmed && b.claims[host].empty() && b.changes.empty() &&
        b.hints["a"] < 2, "published a late create despite permanent deletion");
  }
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  c.storage.pageSize = 1;
  c.storage.afterCreate = [&] {
    b.seed(initial("a", 3));
    b.seed(initial("a", 4));
    b.history.at("a").erase(1);
    b.history.at("a").at(2) = initial("a", 2);
    KJ_FAIL_REQUIRE("ambiguous create with reused position");
  };
  unsigned calls = 0;
  std::optional<Publication> attempt;
  auto result = c.store.commit("a", [&](auto& base) {
    check(++calls == 1, "recomputed after reading different bytes below retained history");
    return append("x")(base);
  }, attempt).wait(wait);
  check(std::holds_alternative<LateRevision>(result) && c.storage.starts == std::vector<uint64_t>{1, 2, 2} &&
      b.hints.at("a") == 4 && b.changes.empty(), "missed a second page after reading back other bytes");
}

void oversizedFailures(kj::WaitScope& wait) {
  for (bool mark: {false, true}) {
    BucketFacts b;
    b.seed(initial("a", 2));
    if (!mark) {
      b.seed(initial("a", 3));
      b.seed(initial("a", 4));
      b.hints["a"] = 2;
    }
    Client c(b);
    c.storage.lengths[key(ManifestKey{"a", 2})] = c.storage.readLimit + 1;
    c.storage.pageSize = 1;
    auto target = mark ? key(TenantIdKey{"a", true}) : manifestsPrefix("a");
    c.io.before = [&](const Step& op) {
      if (op.name == target && c.storage.starts.size() == 1) failStorage("confirmation unavailable");
    };
    auto error = fails(c.store.read("a"), wait);
    check(isStorageFailure(error) && error.getDetail(TenantStorage::OVERSIZED_CANDIDATE_DETAIL) == kj::none &&
        c.io.steps.back().name == target, "reported size before the final listing or deletion check");
  }

  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  auto name = key(ManifestKey{"a", 2});
  c.storage.afterCreate = [&] {
    c.storage.lengths[name] = c.storage.readLimit + 1;
    KJ_FAIL_REQUIRE("reply lost");
  };
  unsigned edits = 0;
  std::optional<Publication> attempt;
  auto edit = [&](const Manifest& base) {
    ++edits;
    return append("x")(base);
  };
  for (unsigned retry = 0; retry < 2; ++retry) {
    auto error = fails(c.store.commit("a", edit, attempt), wait);
    check(isWriteOutcomeUnknown(error) && attempt && !attempt->confirmed && edits == 1 &&
        b.history.at("a").size() == 2 && b.changes.empty() && b.hints.at("a") == 1,
        "an oversized read-back settled an unanswered create");
  }
  c.storage.lengths.clear();
  c.storage.lengths[key(ManifestKey{"a", {}})] = c.storage.readLimit + 1;
  auto result = c.store.commit("a", edit, attempt).wait(wait);
  check(edits == 1 && std::get<Manifest>(result).note == "x" && b.changes.size() == 1 &&
      b.hints.at("a") == 2, "could not finish publication with an oversized hint");
}

void uncertainConflict(kj::WaitScope& wait) {
  for (bool markFailure: {true, false}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    unsigned edits = 0;
    size_t boundary = 0;
    c.storage.afterCreate = [&] {
      b.history.at("a").at(2).note = "other bytes";
      boundary = c.io.steps.size();
      KJ_FAIL_REQUIRE("lost create response");
    };
    c.io.before = [&](const Step& op) {
      if (!boundary) return;
      auto target = markFailure ? key(TenantIdKey{"a", true}) : manifestsPrefix("a");
      if (op.name == target) KJ_FAIL_REQUIRE("position or deletion status unavailable");
    };
    std::optional<Publication> attempt;
    auto error = fails(c.store.commit("a", [&](const Manifest& base) {
      ++edits;
      return append("x")(base);
    }, attempt), wait);
    check(isWriteOutcomeUnknown(error) && boundary && edits == 1 && attempt && !attempt->confirmed &&
        b.changes.empty() && b.hints.at("a") == 1 &&
        std::none_of(c.io.steps.begin() + boundary, c.io.steps.end(), [](auto& op) { return op.write; }),
        "uncertain position or mark was treated as a conflict");
  }
}

void delayedBetweenReads(kj::WaitScope& wait) {
  enum Delivery { LIVE, PURGED, UNAVAILABLE };
  for (auto delivery: {LIVE, PURGED, UNAVAILABLE}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    auto slot = key(ManifestKey{"a", 2});
    std::optional<Publication> attempt;
    c.io.before = [&](const Step& op) {
      if (op.write && op.name == slot) {
        auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("delayed manifest"));
        markWriteOutcomeUnknown(error);
        kj::throwFatalException(kj::mv(error));
      }
    };
    fails(c.store.commit("a", append("x"), attempt), wait);
    auto late = std::move(c.io.deliverLate);
    unsigned gets = 0;
    c.io.before = [&](const Step& op) {
      if (gets == 1 && late && op.name == manifestsPrefix("a")) {
        late();
        late = nullptr;
      }
      if (op.write || op.name != slot || ++gets != 3) return;
      // First read-back missed. latest() has now read the delayed PUT.
      if (delivery == PURGED) {
        b.deleted.insert("a");
        b.history.erase("a");
        b.hints.erase("a");
      }
      if (delivery == UNAVAILABLE) failStorage("second read-back unavailable");
    };
    auto request = c.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, attempt);
    if (delivery == LIVE) {
      check(std::get<Manifest>(request.wait(wait)).note == "x" && b.changes.size() == 1,
          "failed to recognize the delayed create");
    } else {
      auto error = fails(kj::mv(request), wait);
      if (delivery == UNAVAILABLE) {
        check(isStorageFailure(error) && isWriteOutcomeUnknown(error), "lost uncertainty at the second GET");
      } else {
        check(c.io.steps.back().name == key(TenantIdKey{"a", true}) && b.deleted.contains("a"),
            "missed permanent deletion at second read-back");
      }
      check(b.changes.empty() && attempt && !attempt->confirmed, "published an unresolved retry");
    }
    check(gets == 3 && !late, "did not deliver the create during retry");
  }
}

// A store may resolve a lost PUT reply internally, find different
// bytes after pruning and return just false. It has not proved a loss.
void bareCreateResult(kj::WaitScope& wait) {
  enum Reply { MISSING, DIFFERENT, CONFLICT_UNKNOWN };
  for (bool correction: {false, true}) {
    for (auto reply: {MISSING, DIFFERENT, CONFLICT_UNKNOWN}) {
      for (bool marked: {false, true}) {
        BucketFacts b;
        b.seed(initial("a"));
        Client c(b);
        c.storage.pageSize = 1;
        auto& history = b.history.at("a");
        uint64_t revision = correction ? 3 : 2;
        auto slot = key(ManifestKey{"a", revision});
        auto mark = key(TenantIdKey{"a", true});
        size_t boundary = 0;
        unsigned edits = 0;
        c.storage.afterCreate = [&] {
          if (boundary) return;
          if (correction && !history.contains(3)) {
            b.deletedNamespaces.insert(nsId);
            return;
          }
          auto next = history.at(revision);
          check(correction ? next.databases.empty() : next.note == "x", "first PUT did not apply");
          for (unsigned i = 1; i <= 2; ++i) {
            next.revision = revision + i;
            next.computation[0] = next.revision + 10;
            if (marked && i == 2) {
              next.status = "deleting";
              next.hostnames.clear();
            }
            b.seed(next);
          }
          while (history.size() > 2) history.erase(history.begin());
          if (reply != MISSING) {
            auto replacement = initial("a", revision);
            replacement.note = "late";
            replacement.computation[0] = 9;
            history.emplace(revision, replacement);
          }
          boundary = c.io.steps.size();
          if (reply == CONFLICT_UNKNOWN) {
            auto error = KJ_EXCEPTION(FAILED, "rejection after ambiguous create");
            error.setDetail(WRITE_CONFLICT_DETAIL, kj::heapArray<kj::byte>(0));
            markWriteOutcomeUnknown(error);
            kj::throwFatalException(kj::mv(error));
          }
          c.storage.bareFalse = true;
        };
        c.io.before = [&](const Step& op) {
          if (boundary && marked && op.name == mark) b.deleted.insert("a");
        };
        std::optional<Publication> attempt;
        auto request = c.store.commit("a", [&](auto& base) {
          check(++edits == 1, "recomputed after an unresolved result");
          return correction ? deploy(base) : append("x")(base);
        }, attempt);
        if (marked) {
          fails(kj::mv(request), wait);
          check(b.deleted.contains("a"), "missed permanent deletion after an uncertain create");
        } else {
          auto result = request.wait(wait);
          auto uncertain = std::get_if<LateRevision>(&result);
          check(uncertain && uncertain->key == ManifestKey{"a", revision}, "bare false was taken as a loss");
        }
        const auto& ops = c.io.steps;
        check(boundary && ops.size() == boundary + 4 && ops[boundary].name == slot &&
            ops[boundary + 1].name == manifestsPrefix("a") && ops[boundary + 2].name == manifestsPrefix("a") &&
            ops[boundary + 3].name == mark && edits == 1 && attempt && attempt->confirmed == correction &&
            history.contains(revision) == (reply != MISSING) && b.hints.at("a") == revision + 2 &&
            b.computations == revision - 1 && b.changes.empty() && b.claims[host].empty(),
            "uncertain create bypassed read-back, position, or deletion");
      }
    }
  }
}

void contradictoryCreate(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client c(b);
  c.storage.bothFlags = true;
  std::optional<Publication> attempt;
  auto error = fails(c.store.commit("a", append("x"), attempt), wait);
  check(isStorageFailure(error) && isWriteOutcomeUnknown(error) && attempt && !attempt->confirmed &&
      b.changes.empty() && b.hints.at("a") == 1, "trusted conflicting create results");
  c.storage.bothFlags = false;
  auto result = c.store.commit("a", [](auto&) -> Revision { KJ_UNREACHABLE; }, attempt).wait(wait);
  check(std::get<Manifest>(result).note == "x" && b.computations == 1, "lost the ambiguous proposal");
}

// The store can reject a first create or a retry of a request still in
// flight. Delay the rejection until the contested revision is pruned.
void rejectedCreates(kj::WaitScope& wait) {
  for (bool retry: {true, false}) {
    for (bool marked: {false, true}) {
      for (bool exception: {false, true}) {
        BucketFacts b;
        b.seed(initial("a"));
        Client c(b);
        c.storage.pageSize = 1;
        auto slot = key(ManifestKey{"a", 2});
        auto mark = key(TenantIdKey{"a", true});
        std::function<void()> late;
        size_t boundary = 0;
        unsigned edits = 0;
        c.io.before = [&](const Step& op) {
          if (boundary) {
            if (marked && op.name == mark) b.deleted.insert("a");
            return;
          }
          if (!op.write || op.name != slot) return;
          if (!retry) {
            auto winner = initial("a", 2);
            winner.note = "winner";
            b.seed(winner);
          } else if (!late) {
            late = std::move(c.io.deliverLate);
            KJ_FAIL_REQUIRE("original request still in flight");
          } else {
            late();  // The original create wins just before its retry.
          }
        };
        c.storage.afterCreate = [&] {
          if (boundary) return;
          auto& history = b.history.at("a");
          auto next = history.at(2);
          check(next.note == (retry ? "x" : "winner"), "wrong writer won the slot");
          next.revision = 3;
          b.seed(next);
          next.revision = 4;
          b.seed(next);
          history.erase(1);
          history.erase(2);
          boundary = c.io.steps.size();
          if (exception) failConflict("slot taken");
        };
        std::optional<Publication> attempt;
        auto edit = [&](const Manifest& base) {
          ++edits;
          return append("x")(base);
        };
        if (retry) {
          auto error = fails(c.store.commit("a", edit, attempt), wait);
          check(isWriteOutcomeUnknown(error) && attempt && !attempt->confirmed && late && !boundary,
              "did not pause at an unresolved first attempt");
        }
        auto request = c.store.commit("a", edit, attempt);
        if (marked) {
          fails(kj::mv(request), wait);
          check(b.deleted.contains("a") && c.io.steps.back().name == mark, "missed deletion after a rejection");
        } else if (retry) {
          auto result = request.wait(wait);
          auto lateResult = std::get_if<LateRevision>(&result);
          check(lateResult && lateResult->key == ManifestKey{"a", 2}, "treated retry rejection as definite loss");
        } else {
          auto result = request.wait(wait);
          auto committed = std::get_if<Manifest>(&result);
          check(committed && committed->revision == 5 && committed->note == "winnerx" && edits == 2 &&
              b.changes.size() == 1,
              "a definite first loss failed to rebase on the latest revision");
        }
        check(boundary && !b.history.at("a").contains(2), "did not prune the attempted revision");
        if (retry) {
          const auto& ops = c.io.steps;
          check(ops.size() == boundary + 4 && ops[boundary].name == slot &&
              ops[boundary + 1].name == manifestsPrefix("a") && ops[boundary + 2].name == manifestsPrefix("a") &&
              ops[boundary + 3].name == mark, "rejected retry skipped read-back, a successor page or deletion");
        }
        if (retry || marked) {
          check(edits == 1 && b.changes.empty() && b.hints.at("a") == 4 &&
              std::none_of(c.io.steps.begin() + boundary, c.io.steps.end(), [](auto& op) { return op.write; }),
              "recomputed or published after an uncertain or deleted create");
        }
      }
    }
  }
}

void conflictingSignals(kj::WaitScope& wait) {
  for (bool pruned: {false, true}) {
    BucketFacts b;
    b.seed(initial("a"));
    Client c(b);
    c.storage.pageSize = 1;
    std::optional<Publication> attempt;
    c.storage.afterCreate = [&] {
      if (pruned) {
        b.seed(initial("a", 3));
        b.seed(initial("a", 4));
        b.history.at("a").erase(1);
        b.history.at("a").erase(2);
      }
      auto error = KJ_EXCEPTION(FAILED, "ambiguous write with a conflict indication");
      error.setDetail(WRITE_CONFLICT_DETAIL, kj::heapArray<kj::byte>(0));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    };
    unsigned edits = 0;
    auto result = c.store.commit("a", [&](const Manifest& base) {
      check(++edits == 1, "replayed a write with an unknown outcome");
      return append("x")(base);
    }, attempt).wait(wait);
    if (pruned) {
      check(std::get<LateRevision>(result).key == ManifestKey{"a", 2} &&
          c.storage.starts == std::vector<uint64_t>{1, 2, 2} && b.changes.empty() && b.hints.at("a") == 4,
          "missing read-back skipped position check");
      check(c.store.read("a").wait(wait)->revision == 4, "could not reread current state");
    } else {
      check(std::get<Manifest>(result).note == "x" && b.changes.size() == 1 &&
          c.io.count(key(ManifestKey{"a", 2})) == 2, "conflict took precedence over uncertainty");
    }
  }
}

void readBackPosition(kj::WaitScope& wait) {
  for (bool same: {true, false}) {
    for (unsigned successors: {0, 1, 2}) {
      BucketFacts b;
      b.seed(initial("a"));
      Client c(b);
      c.storage.pageSize = 1;
      unsigned edits = 0;
      auto& history = b.history.at("a");
      c.io.before = [&](const Step& op) {
        if (!same && successors < 2 && op.write && op.name == key(ManifestKey{"a", 2})) {
          auto winner = initial("a", 2);
          winner.note = "winner";
          b.seed(winner);
        }
      };
      size_t boundary = 0;
      c.storage.afterCreate = [&] {
        if (edits != 1) return;
        auto original = history.at(2);
        for (unsigned i = 0; i < successors; ++i) {
          auto next = history.rbegin()->second;
          ++next.revision;
          b.seed(next);
        }
        if (successors == 2) {
          history.erase(1);
          history.erase(2);
          history.emplace(2, same ? original : initial("a", 2));
        }
        boundary = c.io.steps.size();
        KJ_FAIL_REQUIRE("reply lost before read-back");
      };
      std::optional<Publication> attempt;
      auto result = c.store.commit("a", [&](const Manifest& base) {
        ++edits;
        return append("x")(base);
      }, attempt).wait(wait);
      if (successors == 2) {
        check(std::holds_alternative<LateRevision>(result) && edits == 1 &&
            c.storage.starts == std::vector<uint64_t>{1, 2, 2} && b.changes.empty() && b.hints.at("a") == 4 &&
            std::none_of(c.io.steps.begin() + boundary, c.io.steps.end(), [](auto& op) { return op.write; }),
            "read-back below retained history caused another write");
      } else {
        auto& m = std::get<Manifest>(result);
        check(edits == (same ? 1 : 2) && m.note == (same ? "x" : "winnerx") &&
            m.revision == (same ? 2 : 3 + successors) && b.changes.size() == 1,
            "failed to distinguish a retained win from a proven loss");
      }
    }
  }
}

void retryAfterSuccessor(kj::WaitScope& wait) {
  BucketFacts b;
  b.seed(initial("a"));
  Client writer(b), other(b, secondId);
  std::optional<Publication> attempt;
  unsigned edits = 0;
  auto edit = [&](const Manifest& m) {
    ++edits;
    return append("x")(m);
  };
  writer.io.before = [&](auto& op) {
    if (op.write && op.name == key(ManifestKey{"a", {}})) KJ_FAIL_REQUIRE("interrupted publication");
  };
  fails(writer.store.commit("a", edit, attempt), wait);
  check(b.history.at("a").at(2).note == "x" && b.changes.empty(), "wrong interruption point");
  writer.io.before = nullptr;
  other.commit("a", append("y")).wait(wait);
  b.history.at("a").erase(1);
  auto restored = std::get<Manifest>(writer.store.commit("a", edit, attempt).wait(wait));
  check(edits == 1 && restored.revision == 2 && b.hints.at("a") == 3 &&
      b.history.at("a").size() == 2 && b.history.at("a").at(3).note == "xy" &&
      b.changes.at(key(ChangeKey{writerId, 1})).revisions.at("a") == 2, "retry rewound a successor");
}

void stopAtEveryOperation(kj::WaitScope& wait) {
  std::set<std::string> delayed;
  for (size_t cut = 0;; ++cut) {
    BucketFacts b;
    b.seed(initial("a"));
    Client writer(b);
    writer.io.paused = true;
    Step at;
    {
      auto request = writer.commit("a", deploy);
      for (size_t i = 0; i < cut; ++i) {
        check(!request.poll(wait), "returned before the final change");
        writer.io.resume();
      }
      if (request.poll(wait)) {
        request.wait(wait);
        check(b.changes.size() == 1, "done before change");
        break;
      }
      at = writer.io.steps.back();
      check(b.changes.empty(), "unexpected change before last operation");
    }
    Client restarted(b, secondId);
    auto m = restarted.store.read("a").wait(wait).value();
    check(m.revision == b.history.at("a").size(), "partial write visible");
    if (m.revision == 2) {
      check(m.databases.at("db").id == nsId && m.hostnames.at(host) == HostnamePair{"request", 1} &&
          b.namespaces.contains(nsId) && b.content.size() == 3, "torn revision");
    }
    if (!at.write || !writer.io.deliverLate) continue;
    if (at.name == key(ManifestKey{"a", 2}) || at.name == hostnamePrefix(host) ||
        at.name == key(ManifestKey{"a", {}})) {
      delayed.insert(at.name);
      auto winner = restarted.commit("a", append("later")).wait(wait);
      writer.io.deliverLate();
      auto after = restarted.store.read("a").wait(wait).value();
      check(after.revision == winner.revision && after.note == "later", "delayed write undid a later edit");
      if (after.hostnames.contains(host)) {
        check(b.claims[host].size() == 1 && b.claims[host].at(1).number == "request", "duplicate claim");
      }
    }
  }
  check(delayed.size() == 3, "missed a late request");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  delayedBetweenReads(wait);
  bareCreateResult(wait);
  contradictoryCreate(wait);
  rejectedCreates(wait);
  reads(wait);
  replacementDuringRead(wait);
  hintedReadAndDeletion(wait);
  pages(wait);
  independentBudgets(wait);
  oversizedCandidates(wait);
  oversizedFailures(wait);
  listingCycles(wait);
  prepares(wait);
  rejects(wait);
  firstRevision(wait);
  writerChecks(wait);
  readOnlyManifest(wait);
  inconsistentGraph(wait);
  contentClosure(wait);
  renewOldContent(wait);
  restoreAfterCommit(wait);
  namespaceLostAfterCommit(wait);
  interruptedNamespaceRepair(wait);
  deletionDuringRepair(wait);
  guardedMappings(wait);
  restoreReservation(wait);
  receiptTransitions(wait);
  releaseAfterPurge(wait);
  tenantDeletion(wait);
  refreshRegistrations(wait);
  concurrentRefresh(wait);
  resumeSecondLook(wait);
  namespaceRebase(wait);
  interruptedRegistration(wait);
  registrationFactsAfterCommit(wait);
  retiredRegistration(wait);
  budgets(wait);
  loweredDeletionBudget(wait);
  purgeAtReadBudget(wait);
  versionAndRouteLimits(wait);
  encodedRetry(wait, false);
  encodedRetry(wait, true);
  conflicts(wait);
  concurrentSameTenantClaim(wait);
  forgedDeletion(wait);
  claimRaces(wait);
  delayedClaims(wait);
  delayedLoser(wait);
  deleteWithPendingClaim(wait);
  claimSlots(wait);
  stopAtEveryOperation(wait);
  retries(wait);
  retryAfterSuccessor(wait);
  lateCreates(wait);
  for (bool extraKeys: {false, true}) createAfterPurge(wait, extraKeys);
  confirmationRaces(wait);
  readBackPosition(wait);
  uncertainConflict(wait);
  conflictingSignals(wait);
  ambiguousHistories(wait);
  interruptedPreparation(wait);
  identicalEdits(wait);
  check(schedules(wait, Race::LAST_BYTES) > 1, "last-byte schedules");
  check(schedules(wait, Race::SAME) > 1, "same tenant schedules");
  check(schedules(wait, Race::DIFFERENT) == 1, "independent tenant schedules");
  check(schedules(wait, Race::DELETE_TENANT) > 1, "delete schedules");
}
