#include "restore-reservation.h"
#include "support.h"
#include "tenant-identity.h"

#include <kj/debug.h>

#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>

namespace coworkerd::state {
// This tenant has no hostnames. Exercise the real change writer.
bool ownsHostname(const Claim&, const Manifest&) { KJ_UNREACHABLE; }
kj::Promise<ClaimResult> repairHostname(ClaimStore&, std::string, std::string) { KJ_UNREACHABLE; }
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

// Independent D1 vectors: SHA-256 of bytes 00..1f or 20..3f followed
// by the ASCII bytes of "namedatabase".
const std::string sourceId = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
const data::Database source{{sourceId, "6b1d5035c91891582ce47ec249b3401a4cea4af35f2f30d0e499c413691e6fc5"}, 0};
const data::Database target{{"202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f",
    "02e0c8bfc177d55cad1b178d12a07e70241d64c2c40f9269c78caa081adb2eb8"}, 0};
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
  kj::Promise<void>* pauseAppend = nullptr;
  std::vector<std::pair<ChangeKey, Change>> appends;
  kj::Promise<bool> createOnce(ChangeKey at, Change change) override {
    appends.emplace_back(at, change);
    if (auto gate = std::exchange(pauseAppend, nullptr)) co_await *gate;
    co_return true;
  }
  unsigned expiredReads = 0;
  kj::Promise<std::optional<Change>> read(ChangeKey) override {
    ++expiredReads;
    co_return std::nullopt;
  }
  kj::Promise<Cursor> heads() override { KJ_UNREACHABLE; }
  kj::Promise<Cursor> firstKept() override { KJ_UNREACHABLE; }
};

struct Names final: NamespaceStore {
  std::map<std::string, NamespaceRegistration> entries;
  std::set<std::string> marks;
  std::vector<std::string> draws;
  bool loseRegistration = false;
  std::function<void()> lateRegistration;
  std::function<void()> onRead;
  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    if (onRead) std::exchange(onRead, {})();
    if (!entries.contains(id)) co_return std::nullopt;
    co_return entries.at(id);
  }
  kj::Promise<bool> deleted(std::string id) override { co_return marks.contains(id); }
  std::string randomId() override {
    draws.push_back(draws.empty() ? target.object.namespaceId : sha256Hex("draw-" + std::to_string(draws.size())));
    return draws.back();
  }
  kj::Promise<bool> registerOnce(NamespaceRegistration r) override {
    if (std::exchange(loseRegistration, false)) {
      lateRegistration = [this, r] {
        check(entries.emplace(r.namespaceId, r).second, "late registration already present");
      };
      KJ_FAIL_REQUIRE("lost registration reply before delivery");
    }
    co_return entries.emplace(r.namespaceId, r).second;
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
  uint64_t manifestReadBudget() const override { return ManifestLimits{}.encodedBytes; }
  Names names;
  std::map<uint64_t, std::string> revisions;
  bool removed = false, loseReply = false, offline = false;
  unsigned computations = 0, selections = 0;
  bool delayCreate = false;
  std::vector<std::string> puts;
  std::function<bool()> deliver;
  std::function<void()> beforeCreate, afterCreate, afterList;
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
      db.restoredAtUnixMs = 1000;
      db.status = "active";
    });
  }
  void reserveElsewhere(bool activateNow) {
    auto id = std::string(64, 'e');
    names.entries[id] = {id, "org", NamespaceRegistration::DATABASE, 1024, 2};
    edit([&](Manifest& m) {
      RestorePosition p{source.object.objectId, 0, first.through, first.checksum, first.imageSha256};
      m.databases[request.name] = {{id, m.revision, "restoring", 1024},
          RestoreIntent{request.operationId, sourceId, int64_t{30}, p}};
    });
    if (activateNow) activate(request.name, id);
  }
  void abandon(const std::string& name) {
    edit([&](Manifest& m) {
      auto& db = m.databases.at(name);
      db.status = "deleting";
      db.restore.reset();
      db.restoreReceipt.reset();
      db.restoredAtUnixMs.reset();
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
    if (afterList) std::exchange(afterList, {})();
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
    puts.push_back(bytes);
    if (std::exchange(delayCreate, false)) {
      deliver = create;
      KJ_FAIL_REQUIRE("lost revision reply before delivery");
    }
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
  ManifestLimits limits{};
  Neighbours other;
  TenantStore store{b, b.names, other, other, {std::string(16, 'b'), 1}, limits, other};
  RestoreReservations reservations{store, b.names};
  data::Bookmark point = first;
  std::function<void()> onSelection;
  kj::Promise<RestoreBinding> reserve(RestoreOperation op = request,
      std::optional<data::RestoreIO::Reservation> expected = {}) {
    return reservations.reserve(std::move(op), [this](data::Database db, RestorePoint requested)
        -> kj::Promise<std::optional<data::RestoreRequest>> {
      ++b.selections;
      if (onSelection) {
        std::exchange(onSelection, {})();
        co_return std::nullopt;
      }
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

void d1Addresses(kj::WaitScope& wait) {
  for (bool direct: {false, true}) {
    for (bool facet: {false, true}) {
      Bucket b;
      Client c{b};
      auto op = request;
      if (facet) op.source.number = 1;
      else op.source.object.objectId = target.object.objectId;
      c.point.database = op.source;
      if (direct) op.requested = c.point;
      refuses(c.reserve(op), wait, "accepted a different D1 source");
      check(b.selections == 0 && b.names.draws.empty() && b.puts.empty(),
          "invalid D1 request reached history or publication");
    }
    Bucket b;
    auto op = request;
    if (direct) op.requested = first;
    b.loseReply = true;
    {
      Client writer{b};
      refuses(writer.reserve(op), wait, "lost D1 reply returned a candidate");
    }
    b.offline = false;
    Client retry{b};
    auto r = retry.reserve(op).wait(wait);
    check(!r.active && r.reservation.target == target && r.reservation.resolved == first,
        "D1 source or destination differs from independent vector");
    b.activate(op.name, target.object.namespaceId);
    b.prune();
    auto done = retry.reserve(op).wait(wait);
    check(done.active && done.reservation.target == target && done.reservation.resolved == first &&
        b.selections == 1 && b.names.draws.size() == 1, "D1 receipt changed the source or destination");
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
  check(!b.latest().databases.contains("copy") && b.names.draws.size() == 2 && b.selections == 2,
      "a stale continuation created a fresh reservation");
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
    if (!win) {
      refuses(writer.reserve(), wait, "recomputed a late revision without a binding");
      check(late.puts.size() == 1 && late.names.draws.size() == 1, "late resolution published again");
    }
    auto retry = writer.reserve().wait(wait);
    deliver();
    auto bound = retry.reservation.target.object.namespaceId;
    check((bound == late.names.draws.front()) == win && late.latest().databases.at("copy").id == bound &&
        writer.reserve().wait(wait).reservation.target == retry.reservation.target,
        "late create changed the committed result");
  }
}

// The first PUT is still in flight when the read-back reports absence.
// Deliver it immediately before or after the second PUT reaches the bucket.
void unresolved(kj::WaitScope& wait) {
  for (bool registration: {false, true}) {
    for (bool originalFirst: {false, true}) {
      Bucket b;
      Client c{b};
      if (registration) {
        b.names.loseRegistration = true;
        refuses(c.reserve(), wait, "returned a delayed registration");
        check(b.names.draws.size() == 1 && !b.names.entries.contains(b.names.draws[0]) &&
            b.puts.empty(), "registration already visible");
      }
      check(b.computations == unsigned(registration), "wrong preparation count before first PUT");
      b.delayCreate = true;
      refuses(c.reserve(), wait, "returned a delayed revision");
      auto id = b.names.draws.back();
      check(b.revisions.size() == 1 && b.puts.size() == 1 && b.names.entries.contains(id),
          "first create already visible");
      ++c.point.through;
      if (originalFirst) b.beforeCreate = [&] { check(b.deliver(), "original did not win"); };
      auto r = c.reserve().wait(wait);
      if (!originalFirst) check(!b.deliver(), "late delivery replaced the retry");
      check(b.puts.size() == 2, "did not resend the absent revision");
      check(b.puts[0] == b.puts[1] && b.revisions.at(2) == b.puts[0], "changed unresolved bytes");
      check(b.computations == 1 + registration, "recomputed unresolved revision");
      check(b.selections == 1 + registration, "reselected unresolved point");
      check(b.names.draws.size() == 1 + registration, "replaced pending registration");
      check(r.reservation.target.object.namespaceId == id && r.reservation.resolved == first,
          "returned the wrong retry binding");
      if (registration) {
        b.names.lateRegistration();
        auto orphan = b.names.draws.front();
        check(orphan != id && b.names.entries.size() == 3 && b.names.entries.at(orphan).namespaceId == orphan &&
            b.names.entries.at(id).namespaceId == id, "lost late or selected registration");
      }
      auto again = c.reserve().wait(wait);
      check(again.reservation.target == r.reservation.target && again.reservation.resolved == first &&
          b.latest().databases.at("copy").id == id && b.puts.size() == 2 && b.selections == 1 + registration,
          "late delivery changed the next retry");
    }
  }
}

void namesAndExpiry(kj::WaitScope& wait) {
  for (auto name: {"routes", "generation"}) {
    Bucket b;
    auto op = request;
    op.name = name;
    Client writer{b};
    auto fresh = writer.reserve(op).wait(wait);
    auto id = fresh.reservation.target.object.namespaceId;
    b.activate(name, id);
    Client retry{b};
    auto done = retry.reserve(op).wait(wait);
    check(!fresh.active && done.active && done.reservation.target == fresh.reservation.target &&
        b.selections == 1 && b.puts.size() == 1, "database name rejected or reselected");
  }
  for (bool winner: {false, true}) {
    Bucket b;
    Client a{b};
    auto op = request;
    op.requested = first;
    auto id = std::string(64, 'e');
    a.onSelection = [&] {
      if (!winner) return;
      b.names.entries[id] = {id, "org", NamespaceRegistration::DATABASE, 1024, 2};
      b.edit([&](Manifest& m) {
        RestorePosition p{source.object.objectId, 0, first.through, first.checksum, first.imageSha256};
        m.databases[op.name] = {{id, m.revision, "restoring", 1024}, RestoreIntent{op.operationId, sourceId, p, p}};
      });
      b.activate(op.name, id);
    };
    if (winner) {
      auto done = a.reserve(op).wait(wait);
      check(done.active && done.reservation.target.object.namespaceId == id &&
          done.reservation.resolved == first, "missed receipt during selection");
    } else {
      refuses(a.reserve(op), wait, "restored a missing point without a receipt");
    }
    check(b.selections == 1 && b.puts.empty() && b.names.draws.empty(), "expiry published a reservation");
  }
}

void exactWinner(kj::WaitScope& wait) {
  for (auto mode: {"exact", "short", "releaseOnRead", "releaseOnWrite"}) {
    Bucket b;
    while (b.latest().revision < 7) b.edit([](Manifest&) {});
    auto winner = b.latest();
    winner.revision = 8;
    auto id = std::string(64, 'e');
    RestorePosition p{source.object.objectId, 0, first.through, first.checksum, first.imageSha256};
    winner.databases["copy"] = {{id, 8, "restoring", 1024}, RestoreIntent{request.operationId, sourceId, int64_t{30}, p}};
    auto bytes = encodeManifest(winner, {});
    // The winner at 8 fits exactly with its deletion mark at 9. Writing
    // another revision instead of accepting the winner would need room for 10.
    auto mark = winner;
    markTenantDeleting(mark);
    ++mark.revision;
    auto limit = encodeManifest(mark, {}).size();
    ++mark.revision;
    check(encodeManifest(mark, {}).size() == limit + 1, "wrong deletion boundary");
    std::string_view race(mode);
    if (race == "short") {
      Client c{b, ManifestLimits{limit - 1}};
      try {
        c.reserve().wait(wait);
        throw std::runtime_error("reserved without deletion space");
      } catch (const kj::Exception& error) {
        auto refusal = tenantRefusal(error);
        check(refusal && refusal->status == 413 && refusal->code == "MANIFEST_TOO_LARGE" &&
            refusal->reason == "deleting manifest bytes: attempted " + std::to_string(limit) +
            ", limit " + std::to_string(limit - 1), "wrong restore size refusal");
      }
      check(b.puts.empty() && b.latest().revision == 7 && b.names.entries.size() == 1,
          "oversized reservation published a revision or namespace");
      continue;
    }
    Client c{b, race == "exact" ? ManifestLimits{limit} : ManifestLimits{}};
    auto release = [&] { b.abandon("copy"); b.purge("copy"); };
    b.beforeCreate = [&] {
      b.names.entries[id] = {id, "org", NamespaceRegistration::DATABASE, 1024, 2};
      b.revisions.emplace(8, bytes);
      if (race == "releaseOnRead") b.names.onRead = release;
      if (race == "releaseOnWrite") b.beforeCreate = release;
    };
    if (race == "releaseOnRead") {
      refuses(c.reserve(), wait, "returned the winner after purge");
      check(!b.latest().databases.contains("copy"), "release did not race verification");
    } else {
      auto result = c.reserve().wait(wait);
      check(result.reservation.target.object.namespaceId == id && b.latest().revision == 8,
          "published over the winning revision");
    }
    check(b.computations == 1 && b.puts.size() == 1 && b.names.draws.size() == 1,
        "retried the edit after observing the winner");
  }
}

void interruptions(kj::WaitScope& wait) {
  Bucket b;
  Client c{b};
  for (unsigned i = 0; i < 3; ++i) {
    auto op = request;
    op.name += std::to_string(i);
    op.operationId += std::to_string(i);
    auto gate = kj::newPromiseAndFulfiller<void>();
    c.other.pauseAppend = &gate.promise;
    {
      auto writing = c.reserve(op);
      check(!writing.poll(wait) && !c.other.pauseAppend, "missed change dispatch");
    }
    auto before = b.latest();
    auto done = c.reserve(op).wait(wait);
    auto& writes = c.other.appends;
    check(writes.size() == 2 * (i + 1) && writes[2 * i] == writes[2 * i + 1] &&
        writes.back().first.sequence == i + 1 && writes.back().second.revisions.at("org") == before.revision,
        "interrupted publication lost its change position or content");
    check(done.reservation.target.object.namespaceId == before.databases.at(op.name).id &&
        b.puts.size() == i + 1 && b.selections == i + 1, "repeated the reservation on append retry");
  }

  auto gate = kj::newPromiseAndFulfiller<void>();
  c.other.pauseAppend = &gate.promise;
  auto a = c.reserve();
  check(!a.poll(wait) && !c.other.pauseAppend, "missed shared change dispatch");
  auto sibling = c.reserve();
  check(!sibling.poll(wait), "second caller bypassed publication");
  a = nullptr;
  gate.fulfiller->fulfill();
  auto r = sibling.wait(wait);
  check(c.other.appends.size() == 7 && b.selections == 4 && b.puts.size() == 4 &&
      r.reservation.target.object.namespaceId == b.latest().databases.at("copy").id,
      "cancelled a sibling or duplicated the shared publication");
}

void cancelledDelivery(kj::EventLoop& loop, kj::WaitScope& wait) {
  bool covered = false;
  for (unsigned turns = 0; turns <= 16; ++turns) {
    Bucket b;
    Client c{b};
    auto gate = kj::newPromiseAndFulfiller<void>();
    c.other.pauseAppend = &gate.promise;
    bool delivered = false;
    {
      auto writing = c.reserve();
      check(!writing.poll(wait) && !c.other.pauseAppend, "missed pending append");
      b.names.onRead = [&] { delivered = true; };
      gate.fulfiller->fulfill();
      loop.run(turns);
    }
    if (delivered) continue;
    b.names.onRead = {};
    bool confirmed = c.other.locallyConfirmed(c.other.appends.front().first);
    // Reads of the original hint now see an expired position. Advance
    // the writer too, so retaining only its highest digest cannot help.
    auto other = request;
    other.name += "2";
    other.operationId += "2";
    c.reserve(other).wait(wait);
    auto retry = c.reserve().wait(wait);
    check(retry.reservation.target == target && b.puts.size() == 2 && b.selections == 2 &&
        c.other.expiredReads == 0, "retried a confirmed change after expiry");
    check(c.other.appends.size() == (confirmed ? 2 : 3), "lost an unconfirmed append or replayed a confirmed one");
    covered |= confirmed;
  }
  check(covered, "missed confirmation before delivery");
}

void retiredCorrection(kj::WaitScope& wait) {
  for (bool replaced: {false, true}) {
    Bucket b;
    Client a{b};
    b.afterCreate = [&] {
      b.abandon("copy");
      b.names.marks.insert(target.object.namespaceId);
    };
    refuses(a.reserve(), wait, "returned a deleting reservation");
    check(b.latest().revision == 3 && b.latest().databases.at("copy").status == "deleting" &&
        a.other.appends.empty(), "correction released the name before purge");
    b.purge("copy");
    if (replaced) b.reserveElsewhere(true);
    auto fresh = a.reserve().wait(wait);
    check(fresh.active == replaced && fresh.reservation.target != target &&
        fresh.reservation.target.object.namespaceId == b.latest().databases.at("copy").id &&
        b.puts.size() == (replaced ? 1 : 2), "resumed a retired correction");
  }
}

void replacedFlight(kj::WaitScope& wait) {
  Bucket b;
  Client a{b};
  auto gate = kj::newPromiseAndFulfiller<void>();
  a.other.pauseAppend = &gate.promise;
  auto original = a.reserve();
  check(!original.poll(wait) && !a.other.pauseAppend, "missed original append");
  b.abandon("copy");
  b.purge("copy");
  b.reserveElsewhere(true);
  auto fresh = a.reserve();
  check(fresh.poll(wait), "joined the old destination's append");
  auto winner = fresh.wait(wait);
  check(winner.active && winner.reservation.target.object.namespaceId == b.latest().databases.at("copy").id &&
      winner.reservation.target != target && b.puts.size() == 1, "missed replacement receipt");
  gate.fulfiller->fulfill();
  refuses(kj::mv(original), wait, "redirected the original caller to a new destination");
}

void releasedConflict(kj::WaitScope& wait) {
  for (bool retry: {true, false}) {
    Bucket b;
    Client a{b};
    auto conflict = [&] {
      b.reserveElsewhere(false);
      b.abandon("copy");
      ++a.point.through;
      // Only revision 3 follows the disputed revision 2 in the listing.
      // Purge then releases the name before the conflict reload.
      b.afterList = [&] { b.purge("copy"); };
    };
    b.delayCreate = true;
    if (retry) {
      refuses(a.reserve(), wait, "lost create returned a reservation");
      conflict();
    } else {
      b.beforeCreate = conflict;
    }
    auto fresh = a.reserve().wait(wait);
    check(fresh.reservation.resolved == a.point && b.selections == 2 &&
        fresh.reservation.target != target && fresh.reservation.target.object.namespaceId != std::string(64, 'e') &&
        b.latest().databases.at("copy").restore->resolved.through == 4 && !b.deliver(),
        "reused the old timestamp selection after release");
  }
}

void lateConfirmation(kj::WaitScope& wait) {
  for (bool keep: {false, true}) {
    Bucket b;
    Client c{b};
    b.afterCreate = [&] {
      if (keep) b.prune();
      else {
        b.abandon("copy");
        b.purge("copy");
      }
    };
    if (keep) {
      auto r = c.reserve().wait(wait);
      check(!r.active && r.reservation.target.object.namespaceId == b.latest().databases.at("copy").id,
          "late confirmation missed the current reservation");
    } else {
      refuses(c.reserve(), wait, "returned a purged late proposal");
    }
    check(!b.offline && b.latest().revision == 4 && c.other.appends.empty() &&
        b.puts.size() == 1 && b.names.draws.size() == 1, "published or recomputed a late create");
  }
}

void interruptedRelease(kj::WaitScope& wait) {
  Bucket b;
  Client c{b};
  b.loseReply = true;
  refuses(c.reserve(), wait, "lost reservation reply returned a binding");
  b.offline = false;
  b.abandon("copy");
  auto next = request;
  next.name = "second";
  auto fresh = c.reserve(next).wait(wait);
  check(fresh.reservation.target.object.namespaceId != b.names.draws.front() && b.names.draws.size() == 2,
      "an interrupted request retained the released operation id");
  refuses(c.reserve(), wait, "resumed another name after release");
  check(b.puts.size() == 2, "stale retry created another destination");
}

void competingWriter(kj::WaitScope& wait) {
  for (bool sameName: {false, true}) {
    for (bool active: {false, true}) {
      Bucket b;
      Client c{b};
      auto winner = std::string(64, 'e');
      auto name = sameName ? "copy" : "other";
      b.beforeCreate = [&] {
        b.names.entries[winner] = {winner, "org", NamespaceRegistration::DATABASE, 1024, 2};
        b.edit([&](Manifest& m) {
          RestorePosition p{source.object.objectId, 0, 4, first.checksum, first.imageSha256};
          RestoreIntent saved{request.operationId, sourceId, int64_t{30}, p};
          m.databases[name] = {{winner, m.revision, "restoring", 1024}, saved};
        });
        if (active) b.activate(name, winner);
      };
      if (sameName) {
        auto r = c.reserve().wait(wait);
        check(r.active == active && r.reservation.target.object.namespaceId == winner &&
            r.reservation.resolved.through == 4, "returned losing proposal instead of winner");
      } else {
        refuses(c.reserve(), wait, "one operation id under two names");
      }
      check(b.names.draws.size() == 1 && b.latest().databases.size() == 2 &&
          b.latest().databases.at(name).id == winner, "racing loser allocated again");
    }
  }
}

// Enumerate the externally visible boundaries. R, U and A are the first
// request's reservation, upload and activation. B retries the request,
// C competes for its operation id at a different name, D abandons X.
// Register/create races inside R are exercised separately above.
void schedules(kj::WaitScope& wait) {
  unsigned cases = 0;
  std::string order = "ABCDRU";
  do {
    if (order.find('R') > order.find('U') || order.find('U') > order.find('A')) continue;
    for (unsigned lost = 0; lost < 16; ++lost) {
      Bucket b;
      std::optional<data::RestoreIO::Reservation> pending;
      std::string uploaded;
      bool uploadAck = false, activated = false;
      std::function<void()> delayed;
      auto attempt = [&](RestoreOperation op, bool primary) {
        Client c{b};
        auto before = b.latest();
        auto it = before.databases.find(op.name);
        bool blocked = it != before.databases.end() && it->second.status == "deleting";
        for (const auto& [name, db]: before.databases) {
          if (name != op.name && (db.restore || db.restoreReceipt)) blocked = true;
        }
        if (blocked) {
          refuses(c.reserve(op), wait, "resumed an abandoned or competing binding");
          return;
        }
        bool fresh = it == before.databases.end();
        if (primary && fresh && (lost & 3)) {
          b.names.loseRegistration = lost & 1;
          b.loseReply = !b.names.loseRegistration;
          refuses(c.reserve(op), wait, "exposed uncertain reservation");
          if (lost & 1) {
            check(!b.latest().databases.contains(op.name), "failed registration published a reservation");
            delayed = std::move(b.names.lateRegistration);
          } else {
            check(b.offline && b.latest().databases.contains(op.name), "did not lose a committed reply");
            b.offline = false;
            delayed = std::move(b.late);
          }
          return;
        }
        auto r = c.reserve(op).wait(wait);
        auto db = b.latest().databases.at(op.name);
        check(db.id == r.reservation.target.object.namespaceId && b.names.entries.contains(db.id) &&
            r.reservation.resolved == first && r.active == (db.status == "active") &&
            (fresh || db.id == it->second.id), "returned an uncommitted or changed destination");
        if (op.name == "copy" && !r.active) pending = r.reservation;
      };
      for (char event: order) {
        if (event == 'R' || event == 'B') attempt(request, event == 'R');
        if (event == 'C') {
          auto other = request;
          other.name = "other";
          attempt(other, false);
        }
        if (event == 'D' && b.latest().databases.contains("copy")) b.abandon("copy");
        if (event == 'U') {
          attempt(request, false);
          if (!pending) continue;
          Client writer{b};
          if (b.latest().databases.at("copy").status == "deleting") {
            refuses(writer.reserve(request, pending), wait, "upload after abandonment");
            continue;
          }
          auto r = writer.reserve(request, pending).wait(wait);
          check(!r.active && uploaded.empty(), "copied into an active or already seeded destination");
          uploaded = r.reservation.target.object.namespaceId;
          uploadAck = !(lost & 4);
        }
        if (event == 'A' && !uploaded.empty()) {
          Client next{b};
          if (!uploadAck) pending.reset();
          if (b.latest().databases.at("copy").status == "deleting") {
            refuses(next.reserve(request, pending), wait, "activation after abandonment");
            continue;
          }
          auto r = next.reserve(request, pending).wait(wait);
          check(!r.active && r.reservation.target.object.namespaceId == uploaded,
              "verified upload belongs to another binding");
          b.activate("copy", uploaded);
          activated = true;
          if (lost & 8) {
            pending.reset();
            b.prune();
            attempt(request, false);
            check(!pending, "lost activation caused a second copy");
          }
        }
      }
      attempt(request, false);
      auto saved = b.latest();
      if (delayed) {
        delayed();
        if (lost & 1) {
          for (const auto& id: b.names.draws) check(b.names.entries.contains(id), "missing late registration");
        }
      }
      check(saved == b.latest(), "late create replaced the winner");
      auto x = saved.databases.find("copy");
      if (x != saved.databases.end() && x->second.status != "deleting") {
        check(activated && x->second.restoreReceipt && x->second.id == uploaded, "unfinished surviving X");
      }
      ++cases;
    }
  } while (std::next_permutation(order.begin(), order.end()));
  check(cases == 1920, "missing restore schedules");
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
  std::function<void()> onInspect;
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
    page.objects.push_back({key(FileKey{source, original}), 1, "v1", 1700});
    if (now == 21) page.objects.push_back({key(FileKey{source, cut}), 10, "v1"});
    if (now >= 21) page.objects.push_back({key(FileKey{source, replacement}), 20, "v1", 1701});
    std::ranges::sort(page.objects, {}, &ListedObject::key);
    co_return page;
  }
  kj::Promise<End> inspect(FileKey k, std::string tag, uint64_t listedBytes) override {
    check(k.database == source && tag == "\"v1\"", "wrong snapshot inspection");
    check(listedBytes == (k.file == original ? 1700 : 1701), "wrong snapshot length");
    if (onInspect) onInspect();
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

void sourceFailure(kj::WaitScope& wait, bool registration) {
  for (bool winner: {true, false}) {
    Bucket b;
    Client a{b};
    History history;
    auto race = [&] {
      if (winner) b.reserveElsewhere(true);
      if (!registration) KJ_FAIL_REQUIRE("snapshot pruned during inspection");
      b.abandon("original");
      b.purge("original");
    };
    if (registration) b.names.onRead = race;
    else history.onInspect = race;
    auto action = a.reservations.reserve(request, [&](Database db, RestorePoint wanted) {
      return selectRestore(history, history.rules, db, wanted, 100);
    });
    if (winner) {
      auto done = action.wait(wait);
      check(done.active && done.reservation.resolved == first &&
          done.reservation.target.object.namespaceId == b.latest().databases.at("copy").id,
          "source failure hid the receipt");
    } else {
      refuses(kj::mv(action), wait, "ignored a source failure without a winner");
    }
    check(b.puts.empty() && history.streams == 0 && b.names.draws.empty(), "copied after source failure");
  }
}

void exchangePages(kj::WaitScope& wait) {
  Bucket b;
  b.loseReply = true;
  {
    Client writer{b};
    History history;
    refuses(writer.reservations.reserve(request, [&](Database db, RestorePoint wanted) {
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
  auto binding = retry.reservations.reserve(request, {}).wait(wait);
  check(!binding.active && binding.reservation.resolved == first && b.names.draws.size() == 1 &&
      binding.reservation.target.object.namespaceId == b.names.draws.front(), "lost saved image identity");
  auto reopened = selectRestore(later, later.rules, source, binding.reservation.resolved, 100).wait(wait);
  check(!reopened && later.streams == 2, "recovered bookmark accepted exchanged pages after pruning");
}
}  // namespace images

// Decision 136 with the order of review item 14 on the restore copy: the
// source was itself restored through 3 at 100, a later owner committed 4
// with its clock at 90, and a snapshot through 4 carries 90. Asked for 95
// or 99 it has no point, before and after its first file is pruned, and
// no selection runs. At 100, and for a bookmark, it has.
void restoreTime(kj::WaitScope& wait) {
  for (bool pruned: {false, true}) {
    Bucket b;
    b.edit([](Manifest& m) {
      auto& db = m.databases.at("original");
      auto earlier = std::string(64, 'd');
      RestorePosition p{databaseRootId(earlier), 0, 3, uint64_t{1} << 63, std::string(64, 'b')};
      db.restoreReceipt = RestoreIntent{"Restore-00000009", earlier, int64_t{20}, p};
      db.restoredAtUnixMs = 100;
    });
    const data::Bookmark snapshot{source, 4, (uint64_t{1} << 63) | 4, std::string(64, 'c')};
    std::vector<std::pair<data::Bookmark, int64_t>> files{{first, 100}, {snapshot, 90}};
    if (pruned) files.erase(files.begin());
    // Timestamp selection over the listed files, as in restore.c++.
    SelectRestore select = [&](data::Database db, RestorePoint requested)
        -> kj::Promise<std::optional<data::RestoreRequest>> {
      ++b.selections;
      std::optional<data::Bookmark> found;
      if (auto exact = std::get_if<data::Bookmark>(&requested)) found = *exact;
      for (const auto& [file, at]: files) {
        auto time = std::get_if<int64_t>(&requested);
        if (time && at <= *time && (!found || file.through > found->through)) found = file;
      }
      if (!found) co_return std::nullopt;
      co_return data::RestoreRequest{db.object.namespaceId, requested, *found};
    };
    Client c{b};
    for (int64_t asked: {int64_t{95}, int64_t{99}}) {
      auto op = request;
      op.requested = asked;
      refuses(c.reservations.reserve(op, select), wait, "a time before the restore found a point");
    }
    check(b.selections == 0 && !b.latest().databases.contains("copy"), "selected or reserved before the restore");
    auto op = request;
    op.requested = int64_t{100};
    check(c.reservations.reserve(op, select).wait(wait).reservation.resolved == snapshot,
        "at the restore time the latest eligible point");
    auto exact = request;
    exact.name = "exact";
    exact.operationId = "Restore-00000002";
    exact.requested = snapshot;
    check(c.reservations.reserve(exact, select).wait(wait).reservation.resolved == snapshot,
        "a bookmark is not a time request");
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
    d1Addresses(wait);
    admission(wait);
    unresolved(wait);
    interruptions(wait);
    cancelledDelivery(loop, wait);
    retiredCorrection(wait);
    replacedFlight(wait);
    images::sourceFailure(wait, true);
    images::sourceFailure(wait, false);
    releasedConflict(wait);
    lateConfirmation(wait);
    interruptedRelease(wait);
    exactWinner(wait);
    namesAndExpiry(wait);
    restart(wait);
    restoreTime(wait);
    receipts(wait);
    rebase(wait);
    competingWriter(wait);
    schedules(wait);
    images::exchangePages(wait);
    return 0;
  } catch (const kj::Exception& e) {
    std::cerr << e.getDescription().cStr() << '\n';
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
  }
  return 1;
}
