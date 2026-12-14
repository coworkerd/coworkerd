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
  // Fake the adjacent copy and purge modules at their commit boundaries.
  void activate(const std::string& name, const std::string& id) {
    edit([&](Manifest& m) {
      auto& db = m.databases.at(name);
      check(db.status == "restoring" && db.id == id, "activated a different binding");
      db.restoreReceipt = std::exchange(db.restore, std::nullopt);
      db.status = "active";
    });
  }
  void abandon(const std::string& name) {
    edit([&](Manifest& m) {
      auto& db = m.databases.at(name);
      db.status = "deleting";
      db.restore.reset();
      db.restoreReceipt.reset();
    });
  }
  void purge(const std::string& name) {
    edit([&](Manifest& m) {
      auto& db = m.databases.at(name);
      check(db.status == "deleting", "released an active name");
      names.marks.insert(db.id);
      m.databases.erase(name);
    });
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

void mismatches(Client& c, const RestoreBinding& binding, kj::WaitScope& wait) {
  for (auto field: {"id", "name", "source", "object", "database", "kind", "time", "tenant"}) {
    std::string_view change(field);
    auto other = request;
    if (change == "id") other.operationId[0] = 'r';
    if (change == "name") other.name = "other";
    if (change == "source") other.source.object.namespaceId[0] = 'e';
    if (change == "object") other.source.object.objectId[0] = 'e';
    if (change == "database") ++other.source.number;
    if (change == "kind") other.requested = first;
    if (change == "time") other.requested = int64_t{31};
    if (change == "tenant") other.tenantId = "other";
    refuses(c.reserve(other), wait, field);
  }
  for (auto field: {"target", "end", "checksum", "digest"}) {
    std::string_view change(field);
    auto expected = binding.reservation;
    if (change == "target") expected.target.object.namespaceId = sourceId;
    if (change == "end") ++expected.resolved.through;
    if (change == "checksum") ++expected.resolved.checksum;
    if (change == "digest") expected.resolved.imageSha256.front() = '0';
    refuses(c.reserve(request, expected), wait, field);
  }
  check(c.b.selections == 1 && c.b.names.draws.size() == 1, "mismatch reached new selection");
}

void receipts(kj::WaitScope& wait) {
  Bucket b;
  Client c{b};
  auto binding = c.reserve().wait(wait);
  auto id = binding.reservation.target.object.namespaceId;
  mismatches(c, binding, wait);
  // A second writer completes the same binding during the retry's final
  // registration check. Lose its answer and prune both relevant revisions.
  b.names.onRead = [&] { b.activate("copy", id); b.prune(); };
  auto raced = c.reserve().wait(wait);
  check(raced.active && raced.reservation.target == binding.reservation.target, "missed concurrent activation");
  Client retry{b};
  auto done = retry.reserve(request, binding.reservation).wait(wait);
  check(done.active && done.reservation.target == binding.reservation.target &&
      done.reservation.resolved == first && b.latest().revision == 5, "activation lost across edits");
  mismatches(retry, binding, wait);
  b.names.entries.at(id).tenantId = "foreign";
  refuses(retry.reserve(), wait, "foreign destination");
  b.names.entries.at(id).tenantId = "org";
  b.names.marks.insert(id);
  refuses(retry.reserve(), wait, "marked destination");
  b.names.marks.clear();
  b.removed = true;
  refuses(retry.reserve(), wait, "permanently deleted tenant");
  b.removed = false;

  b.abandon("copy");
  refuses(c.reserve(), wait, "reused the deleting name while the operation was free");
  auto y = request;
  y.name = "other";
  auto second = c.reserve(y).wait(wait);
  auto other = second.reservation.target.object.namespaceId;
  check(!second.active && other != id, "did not release the operation id at deletion");
  refuses(c.reserve(), wait, "returned Y for deleting X");
  b.purge("copy");
  refuses(c.reserve(), wait, "operation still belongs to Y");
  b.abandon("other");
  refuses(c.reserve(request, binding.reservation), wait, "continued old copy after release");
  auto fresh = c.reserve().wait(wait);
  auto again = c.reserve().wait(wait);
  check(!fresh.active && fresh.reservation.target == again.reservation.target &&
      fresh.reservation.target.object.namespaceId != id && fresh.reservation.target.object.namespaceId != other &&
      b.names.draws.size() == 3 && b.selections == 3, "identical retries after name release");
  b.activate("copy", fresh.reservation.target.object.namespaceId);
  refuses(c.reserve(request, binding.reservation), wait, "matched a different active destination by name");
  b.abandon("copy");
  b.purge("copy");
  auto unrelated = request;
  unrelated.operationId += "-new";
  unrelated.requested = first;
  auto direct = c.reserve(unrelated).wait(wait);
  check(!direct.active && c.reserve(unrelated).wait(wait).reservation.resolved == first,
      "exact bookmark reservation failed");
  refuses(c.reserve(), wait, "another operation reused the name");
  std::get<data::Bookmark>(unrelated.requested).imageSha256[0] = '0';
  refuses(c.reserve(unrelated), wait, "changed bookmark digest");
}

void rebase(kj::WaitScope& wait) {
  Bucket b;
  Client c{b};
  b.beforeCreate = [&] {
    // A different revision wins. The orphan has no data or retained
    // reference and the sweep retires it before our delayed create lands.
    b.edit([](Manifest& m) { m.note = "concurrent edit"; });
    b.names.entries.erase(b.names.draws.front());
  };
  auto result = c.reserve().wait(wait);
  check(b.names.draws.size() == 2 && b.names.draws[0] != b.names.draws[1] &&
      b.names.draws[1] == result.reservation.target.object.namespaceId && b.latest().note == "concurrent edit",
      "reused an uncommitted id after rebase");
  check(c.reserve().wait(wait).reservation.target == result.reservation.target && b.selections == 1,
      "replaced the committed id");
  for (bool win: {true, false}) {
    Bucket late;
    Client writer{late};
    if (!win) late.beforeCreate = [&] { late.edit([](Manifest& m) { m.note = "winner"; }); };
    late.afterCreate = [&] { late.prune(); };
    late.loseReply = true;
    refuses(writer.reserve(), wait, "exposed a candidate without a read-back");
    late.offline = false;
    auto deliver = std::move(late.late);
    auto retry = writer.reserve().wait(wait);
    deliver();
    auto bound = retry.reservation.target.object.namespaceId;
    check((bound == late.names.draws.front()) == win && late.latest().databases.at("copy").id == bound &&
        writer.reserve().wait(wait).reservation.target == retry.reservation.target,
        "late create changed the committed result");
  }
}

namespace images {
using namespace coworkerd::data;

struct Rules final: ReadRules {
  std::unique_ptr<ReadPlanner> newPlanner() const override { return data::newPlanner(); }
  std::optional<ReadFailure> verify(const ReadPlan& plan,
      const std::function<Verification(const File&)>& inspect) const override {
    return data::verify(plan, inspect);
  }
  std::vector<Covered> coveredFiles(std::span<const ListedFile> page, Term owner,
      CoverageState& state) const override {
    return data::coveredFiles(page, owner, state);
  }
};

// Same two images as imageIdentity in the selector tests. The checksum
// and end do not distinguish the exchanged pages. The digest must.
struct History final: RestoreSource {
  const File original{File::SNAPSHOT, 1, 3, {1, 1}};
  const File replacement{File::SNAPSHOT, 1, 3, {1, 2}};
  const File cut{File::CUT, 2, 2, {1, 2}};
  uint64_t now = 5;
  unsigned streams = 0;
  Rules rules;
  struct Memory final: Scratch {
    std::vector<Page> pages;
    kj::Promise<void> append(Page page) override {
      pages.push_back(std::move(page));
      return kj::READY_NOW;
    }
    kj::Promise<Page> read(size_t i) override { co_return pages.at(i); }
  };
  std::unique_ptr<Scratch> newScratch() override { return std::make_unique<Memory>(); }
  kj::Promise<ObjectListingPage> list(std::string prefix, std::string token) override {
    check(prefix == databasePrefix(source) && token.empty(), "unexpected restore listing");
    ObjectListingPage page;
    page.dateUnixMs = now;
    page.objects.push_back({key(FileKey{source, original}), 1, "v1"});
    if (now == 21) page.objects.push_back({key(FileKey{source, cut}), 10, "v1"});
    if (now >= 21) page.objects.push_back({key(FileKey{source, replacement}), 20, "v1"});
    std::ranges::sort(page.objects, {}, &ListedObject::key);
    co_return page;
  }
  kj::Promise<End> inspect(FileKey k, std::string tag) override {
    check(k.database == source && tag == "\"v1\"", "wrong snapshot inspection");
    if (k.file == cut) co_return End{20, 1, 2};
    co_return End{30, 0, first.checksum};
  }
  kj::Promise<void> streamImage(const Database& db, std::span<const Part> parts,
      RestoreImageDigest& sink) override {
    check(db == source && parts.size() == 1 &&
        parts.front().file == (now == 5 ? original : replacement), "wrong snapshot replayed");
    ++streams;
    std::string image = now == 5 ? "HAB" : "HBA";
    sink.begin(512, 3);
    for (unsigned i = 0; i < 3; ++i) sink.page(i + 1, std::string(512, image[i]));
    return kj::READY_NOW;
  }
};

void exchangePages(kj::WaitScope& wait) {
  Bucket b;
  b.loseReply = true;
  {
    Client writer{b};
    History history;
    refuses(reserveRestore(writer.store, b.names, request, [&](Database db, RestorePoint wanted) {
      return selectRestore(history, history.rules, db, wanted, 100);
    }), wait, "reported a destination after losing the write and read-back");
    check(history.streams == 1 && b.offline, "lost reply did not follow a real lookup and create");
  }
  b.offline = false;
  b.late = {};
  b.prune();
  History later;
  later.now = 21;
  auto changed = selectRestore(later, later.rules, source, request.requested, 100).wait(wait);
  check(changed && changed->resolved.through == first.through && changed->resolved.checksum == first.checksum &&
      changed->resolved.imageSha256 != first.imageSha256, "replacement did not exchange pages");
  later.now = 120;
  Client retry{b};
  auto binding = reserveRestore(retry.store, b.names, request, {}).wait(wait);
  check(!binding.active && binding.reservation.resolved == first && b.names.draws.size() == 1 &&
      binding.reservation.target.object.namespaceId == b.names.draws.front(), "lost saved image identity");
  auto reopened = selectRestore(later, later.rules, source, binding.reservation.resolved, 100).wait(wait);
  check(!reopened && later.streams == 2, "recovered bookmark accepted exchanged pages after pruning");
}
}  // namespace images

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
    receipts(wait);
    rebase(wait);
    images::exchangePages(wait);
    return 0;
  } catch (const kj::Exception& e) {
    std::cerr << e.getDescription().cStr() << '\n';
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
  }
  return 1;
}
