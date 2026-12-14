#include "restore-reservation.h"
#include "support.h"

#include <kj/debug.h>

#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>

namespace coworkerd::state {
// This tenant has no hostnames. Publication does not deliver notifications.
bool ownsHostname(const Claim&, const Manifest&) { KJ_UNREACHABLE; }
kj::Promise<ClaimResult> repairHostname(ClaimStore&, std::string, std::string) { KJ_UNREACHABLE; }
kj::Promise<void> appendChange(ChangeStore&, ChangeKey, Change) { return kj::READY_NOW; }
}  // namespace coworkerd::state

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

template<class T>
void refuses(kj::Promise<T> action, kj::WaitScope& wait, const char* why) {
  try {
    action.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error(why);
}

const std::string sourceId(64, 'd');
const data::Database source{{sourceId, std::string(64, 'a')}, 0};
const RestoreOperation request{"org", "copy", "Restore-00000001", source, int64_t{30}};
const data::Bookmark first{source, 3, 0x8dfd500013266fffull,
    "ea6401b825a6b27f88f57b8db55e64068d0c4a2126a2a3182640f91ece599452"};

struct Neighbours final: ClaimStore, ChangeStore, ContentGraph {
  std::vector<CodeKey> references(const Manifest&) const override { return {}; }
  std::vector<CodeKey> references(const CodeObject&) const override { KJ_UNREACHABLE; }
  std::string randomNumber() override { KJ_UNREACHABLE; }
  bool isDefaultHostname(std::string_view) const override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<Claim>> largest(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<Claim>> readClaim(std::string, uint64_t) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<Manifest>> current(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<bool> listPair(Claim) override { KJ_UNREACHABLE; }
  kj::Promise<bool> replacePair(Claim, Claim) override { KJ_UNREACHABLE; }
  kj::Promise<bool> removePair(Claim) override { KJ_UNREACHABLE; }
  kj::Promise<bool> createOnce(Claim) override { KJ_UNREACHABLE; }
  kj::Promise<void> publishHints(Claim) override { KJ_UNREACHABLE; }
  kj::Promise<bool> createOnce(ChangeKey, Change) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<Change>> read(ChangeKey) override { KJ_UNREACHABLE; }
  kj::Promise<Cursor> heads() override { KJ_UNREACHABLE; }
  kj::Promise<Cursor> firstKept() override { KJ_UNREACHABLE; }
};

struct Names final: NamespaceStore {
  std::map<std::string, NamespaceRegistration> entries;
  std::set<std::string> marks;
  std::vector<std::string> draws;
  bool loseRegistration = false;
  std::function<void()> onRead;
  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    if (onRead) std::exchange(onRead, {})();
    if (!entries.contains(id)) co_return std::nullopt;
    co_return entries.at(id);
  }
  kj::Promise<bool> deleted(std::string id) override { co_return marks.contains(id); }
  std::string randomId() override {
    draws.push_back(sha256Hex("draw-" + std::to_string(draws.size())));
    return draws.back();
  }
  kj::Promise<bool> registerOnce(NamespaceRegistration r) override {
    bool inserted = entries.emplace(r.namespaceId, r).second;
    KJ_REQUIRE(!std::exchange(loseRegistration, false), "lost registration reply");
    co_return inserted;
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

// Only the encoded revisions survive a client restart. Every read decodes
// the actual bytes. No shadow map of proposals can supply a missing digest.
struct Bucket final: TenantStorage {
  Names names;
  std::map<uint64_t, std::string> revisions;
  bool removed = false, loseReply = false, offline = false;
  unsigned computations = 0, selections = 0;
  std::function<void()> beforeCreate, afterCreate;
  std::function<void()> late;

  Bucket() {
    Manifest m{};
    m.tenantId = "org";
    m.status = "active";
    m.revision = 1;
    m.deletion = "null";
    m.writer = std::string(16, 'a');
    m.databases["original"] = {{sourceId, 1, "active", 1024}, {}};
    names.entries[sourceId] = {sourceId, "org", NamespaceRegistration::DATABASE, 1024, 1};
    revisions.emplace(1, encodeManifest(m, {}));
  }
  Manifest latest() const {
    return decodeManifest(revisions.rbegin()->second, "org", revisions.rbegin()->first);
  }
  void edit(std::function<void(Manifest&)> change) {
    auto m = latest();
    ++m.revision;
    change(m);
    revisions.emplace(m.revision, encodeManifest(m, {}));
  }
  void prune() {
    for (std::string note: {"a", "b"}) edit([&](Manifest& m) { m.note = note; });
    revisions.erase(revisions.begin(), revisions.find(revisions.rbegin()->first - 1));
  }
  kj::Promise<void> checkWriter() override { return kj::READY_NOW; }
  ComputationId randomComputation() override {
    ComputationId id{};
    id.front() = ++computations;
    return id;
  }
  kj::Promise<bool> registered(std::string id) override { co_return id == "org"; }
  kj::Promise<bool> deleted(std::string) override { co_return removed; }
  kj::Promise<std::optional<uint64_t>> current(std::string) override { co_return revisions.rbegin()->first; }
  kj::Promise<std::optional<StoredManifest>> read(ManifestKey k) override {
    KJ_REQUIRE(!offline, "client stopped after create");
    auto it = revisions.find(*k.revision);
    if (it == revisions.end()) co_return std::nullopt;
    co_return StoredManifest{decodeManifest(it->second, k.tenantId, it->first), it->second, sha256Hex(it->second)};
  }
  kj::Promise<ObjectListingPage> listRevisions(std::string id, uint64_t after, std::string) override {
    ObjectListingPage page;
    for (auto& [rev, bytes]: revisions) {
      if (rev > after) page.objects.push_back({key(ManifestKey{id, rev})});
    }
    co_return page;
  }
  kj::Promise<TenantPage> list(std::string, uint32_t) override { KJ_UNREACHABLE; }
  uint64_t sweepAgeMs() const override { return 100; }
  uint64_t monotonicMs() const override { return 1; }
  kj::Promise<std::optional<uint64_t>> ageMs(Key) override { co_return 1; }
  kj::Promise<void> upload(CodeObject) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<StoredCode>> fetch(CodeKey) override { KJ_UNREACHABLE; }
  std::string encode(const Manifest& m, ManifestLimits limits) const override { return encodeManifest(m, limits); }
  kj::Promise<CreatedRevision> createRevision(ManifestKey k, std::string bytes) override {
    if (beforeCreate) std::exchange(beforeCreate, {})();
    auto create = [this, rev = *k.revision, bytes] { return revisions.emplace(rev, bytes).second; };
    late = create;
    bool won = create();
    if (afterCreate) std::exchange(afterCreate, {})();
    if (std::exchange(loseReply, false)) {
      offline = true;
      KJ_FAIL_REQUIRE("lost reservation reply");
    }
    co_return CreatedRevision{won, sha256Hex(bytes), !won};
  }
  kj::Promise<void> publishCurrent(ManifestKey) override { return kj::READY_NOW; }
};

struct Client {
  Bucket& b;
  Neighbours other;
  TenantStore store{b, b.names, other, other, {std::string(16, 'b'), 1}, {}, other};
  data::Bookmark point = first;
  kj::Promise<RestoreBinding> reserve(RestoreOperation op = request,
      std::optional<data::RestoreIO::Reservation> expected = {}) {
    return reserveRestore(store, b.names, std::move(op), [this](data::Database db, RestorePoint requested)
        -> kj::Promise<std::optional<data::RestoreRequest>> {
      ++b.selections;
      co_return data::RestoreRequest{db.object.namespaceId, requested, point};
    }, std::move(expected));
  }
};

void admission(kj::WaitScope& wait) {
  for (auto error: {"name", "tenant", "operation", "registration", "class", "mark", "quota", "deleting"}) {
    Bucket b;
    Client c{b};
    auto op = request;
    std::string_view bad(error);
    if (bad == "name") op.name = "Bad/name";
    if (bad == "tenant") op.tenantId = "other";
    if (bad == "operation") op.operationId = "short";
    if (bad == "registration") b.names.entries.at(sourceId).tenantId = "other";
    if (bad == "class") b.names.entries.at(sourceId).kind = NamespaceRegistration::CLASS;
    if (bad == "mark") b.names.marks.insert(sourceId);
    if (bad == "deleting") b.edit([](Manifest& m) { m.status = "deleting"; });
    if (bad == "quota") b.edit([](Manifest& m) {
      m.quotas.durableObjectNamespaces = 2;
      m.workers["worker"].namespaces["class"] = {std::string(64, 'b'), 1, "deleting", 1024};
    });
    refuses(c.reserve(op), wait, error);
    check(b.selections == 0 && b.names.draws.empty(), "invalid request reached history or registration");
  }
}

void restart(kj::WaitScope& wait) {
  Bucket b;
  b.loseReply = true;
  {
    Client writer{b};
    refuses(writer.reserve(), wait, "lost reservation reply returned a candidate");
  }
  b.offline = false;
  check(b.latest().revision == 2 && b.names.draws.size() == 1, "failed to commit before restart");
  b.prune();
  Client retry{b};
  ++retry.point.through;
  auto result = retry.reserve().wait(wait);
  check(!result.active && result.reservation.resolved == first && b.selections == 1 &&
      result.reservation.target.object.namespaceId == b.names.draws.front() &&
      b.names.draws.size() == 1, "retry reselected or allocated a second destination");
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  try {
    admission(wait);
    restart(wait);
    return 0;
  } catch (const kj::Exception& e) {
    std::cerr << e.getDescription().cStr() << '\n';
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
  }
  return 1;
}
