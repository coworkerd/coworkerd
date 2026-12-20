#include "tenant-ids.h"
#include "manifest.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace {
using namespace coworkerd::state;

[[noreturn]] void lostReply() {
  auto error = coworkerd::storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost reply"));
  coworkerd::markWriteOutcomeUnknown(error);
  kj::throwFatalException(kj::mv(error));
}

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

template <typename T>
void fails(kj::Promise<T> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("expected operation to fail");
}

template <typename T>
void uncertain(kj::Promise<T> promise, kj::WaitScope& wait, ManifestKey expected) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception& error) {
    check(coworkerd::isWriteOutcomeUnknown(error) && coworkerd::isWriteConflict(error),
        "ambiguous revision needs both conflict and uncertainty");
    auto attempt = tenantWriteAttempt(error);
    check(attempt && attempt->tenantId == expected.tenantId && attempt->revision == expected.revision,
        "wrong reread target");
    return;
  }
  throw std::runtime_error("expected an unknown write outcome");
}

template <typename T>
void storageFailure(kj::Promise<T> promise, kj::WaitScope& wait, bool unknown,
    std::optional<TenantWriteAttempt> expected = std::nullopt) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception& error) {
    check(coworkerd::isStorageFailure(error) && !coworkerd::isWriteConflict(error) &&
        coworkerd::isWriteOutcomeUnknown(error) == unknown,
        "lost storage or outcome detail");
    auto attempt = tenantWriteAttempt(error);
    if (expected) check(attempt && attempt->tenantId == expected->tenantId &&
        attempt->revision == expected->revision, "wrong storage failure reread target");
    else if (!unknown) check(!attempt, "unrelated error named a tenant write");
    return;
  }
  throw std::runtime_error("expected storage failure");
}

void records() {
  auto start = encodeRegistration(TenantRegistration{"a-1", UINT64_MAX});
  auto end = encodeDeletion(TenantDeletion{"a-1", 0});
  check(start == R"({"format":2,"tenantId":"a-1","createdUnixMs":"18446744073709551615"})", "registration bytes");
  check(end == R"({"format":2,"tenantId":"a-1","deletedUnixMs":"0"})", "mark bytes");
  auto r = decodeTenantRegistration(start);
  auto d = decodeTenantDeletion(end);
  check(r && r->tenantId == "a-1" && r->createdUnixMs == UINT64_MAX, "registration round trip");
  check(d && d->tenantId == "a-1" && d->deletedUnixMs == 0, "deletion round trip");
  check(!decodeTenantRegistration(end) && !decodeTenantDeletion(start), "wrong record type");
  check(decodeTenantRegistration(R"({"optional":[],"tenantId":"default","createdUnixMs":"1","format":2})")
      .has_value(), "optional field or storage id");
  for (auto bytes: {"", "[", "[]", "{}", R"({"tenantId":"a","createdUnixMs":"1"})",
           R"({"format":1,"tenantId":"a","createdUnixMs":"1"})",
           R"({"format":2,"format":2,"tenantId":"a","createdUnixMs":"1"})",
           R"({"format":2,"tenantId":"a","tenantId":"b","createdUnixMs":"1"})",
           R"({"format":2,"tenantId":"a","createdUnixMs":"1","createdUnixMs":"2"})",
           R"({"format":2,"tenantId":"a"})", R"({"format":2,"createdUnixMs":"1"})",
           R"({"format":2,"tenantId":"a\u0000b","createdUnixMs":"1"})",
           R"({"format":2,"tenantId":"A","createdUnixMs":"1"})",
           R"({"format":2,"tenantId":"a","createdUnixMs":1})",
           R"({"format":2,"tenantId":"a","createdUnixMs":"18446744073709551616"})",
           R"({"format":2,"tenantId":"a","createdUnixMs":"1x"})"}) {
    check(!decodeTenantRegistration(bytes), "accepted malformed registration");
  }
  check(!decodeTenantDeletion(R"({"format":2,"tenantId":"a","deletedUnixMs":"-1"})"), "negative time");
  check(!decodeTenantRegistration(start + '\0' + "garbage"), "ignored bytes after NUL");
  for (auto format: {"2.0000000000000001", "2.", "2e0", "01", "2e", "20"})
    check(!decodeTenantDeletion(std::string(R"({"tenantId":"a","deletedUnixMs":"1","format":)") + format + "}"),
        "rounded or malformed version");
  auto extra = [&](std::string value) {
    return decodeTenantRegistration("{\"extra\":" + value + "," + start.substr(1));
  };
  check(extra(std::string(512, '[') + R"({"format":9,"nested":[-1.2e+4,0,true,null,false,"a\"b",{}]})" +
      std::string(512, ']')).has_value(), "ignored field limited record depth");
  for (auto bad: {"[1,]", "[1 2]", "[1}", "{\"a\" 1}", "1.", "1e+", "01", "-", "\"a\tb\"", "\"\\x\""})
    check(!extra(bad), "malformed optional value");
  check(!extra(std::string("\"") + char(0xff) + "\""), "invalid UTF-8");
  auto escaped = decodeTenantRegistration(R"({"for\u006dat":2,"tenantId":"\u0061","createdUnixMs":"\u0030"})");
  check(escaped && escaped->tenantId == "a" && !escaped->createdUnixMs, "escaped record fields");
  try {
    encodeDeletion(TenantDeletion{"a/b", 0});
    throw std::runtime_error("encoded invalid tenant");
  } catch (const std::invalid_argument&) {}
}

// Seeded history uses computation zero. New proposals take a fresh
// deterministic stand-in for the random computation id, even on one writer.
struct Revision {
  int writer;
  unsigned computation;
  bool deleting;
  Revision(int writer = 0, unsigned computation = 0, bool deleting = false)
      : writer(writer), computation(computation), deleting(deleting) {}
  bool operator==(const Revision&) const = default;
};

struct Row {
  std::optional<uint64_t> registered, deleted;
  std::map<uint64_t, Revision> revisions;
  bool credentials = false, content = false, hint = false;
  std::string note;
  int visible() const {
    if (deleted || revisions.empty()) return 0;
    auto& head = revisions.rbegin()->second;
    return head.deleting ? 0 : head.writer;
  }
  bool clean() const {
    return revisions.empty() && !credentials && !content && !hint;
  }
};

using Kind = NamespaceRegistration::Kind;
std::string namespaceId(char digit) {
  return std::string(64, digit);
}

struct Bucket {
  std::map<std::string, Row> rows;
  std::optional<Manifest> manifest;
  std::vector<std::string> purged;
  std::vector<std::string> claims;
  unsigned changes = 0;
  unsigned computations = 0;
  Revision compute(int writer, bool deleting) {
    return {writer, ++computations, deleting};
  }
  struct Namespace {
    std::string tenant;
    Kind kind;
    bool marked, data, uploading;
  };
  std::map<std::string, Namespace> namespaces;
  std::map<std::string, std::set<std::string>> mapped, completed;
  std::string mapNamespace(std::string tenant, Kind kind, std::string id) {
    namespaces[id] = {tenant, kind, false, true, true};
    mapped[tenant].insert(id);
    return id;
  }
};

enum class Op: char {
  RESERVE, REGISTERED, MARK, LIST, CREATE, READ, PUBLISH, STOP, NAMESPACES, CREDENTIALS, DELETE, DIRECTORY, PAGE,
  REVISIT, FIRST_CLASS, NAMESPACE_PAGE
};

struct Store final: TenantRegistry {
  Bucket& bucket;
  int writer;
  std::vector<std::string> draws;
  unsigned drawn = 0;
  std::vector<Op> trace;
  std::function<void(Op)> before, after;
  std::function<void()> late;
  std::optional<Op> delay, lose;
  bool inFlight = false;
  std::optional<std::string> registrationBytes, deletionBytes;
  Revision proposal;
  std::function<DeletedTenantPage(std::string, uint32_t)> page;
  std::function<TenantNamespacePage(std::string, uint32_t)> namespacePage;
  bool paused = false;
  kj::Own<kj::PromiseFulfiller<void>> pending;
  std::string observations;
  explicit Store(Bucket& bucket, int writer = 1): bucket(bucket), writer(writer) {}
  ~Store() noexcept override = default;

  kj::Promise<void> visit(Op op) {
    trace.push_back(op);
    if (paused) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      pending = kj::mv(pair.fulfiller);
      co_await pair.promise;
    }
    if (before) before(op);
  }
  void resume() { kj::mv(pending)->fulfill(); }

  // Dispatch and reply are independent. A held request owns its arguments
  // after the failing coroutine has been destroyed.
  template <typename F>
  bool write(Op op, F apply) {
    if (delay == op) {
      late = std::move(apply);
      lostReply();
    }
    bool result = apply();
    if (after) after(op);
    if (lose == op) lostReply();
    return result;
  }

  std::string randomId() override {
    check(drawn < draws.size(), "unexpected id draw");
    return draws[drawn++];
  }
  kj::Promise<bool> registerOnce(TenantRegistration r) override {
    co_await visit(Op::RESERVE);
    if (inFlight) co_return false;
    bool inserted = write(Op::RESERVE, [this, r] {
      auto& time = bucket.rows[r.tenantId].registered;
      if (time) return false;
      time = r.createdUnixMs;
      return true;
    });
    observations += inserted;
    co_return inserted;
  }
  kj::Promise<std::optional<TenantRegistration>> registration(std::string id) override {
    co_await visit(Op::REGISTERED);
    if (registrationBytes) {
      auto record = decodeTenantRegistration(*registrationBytes);
      coworkerd::requireStorage(record.has_value(), "malformed registration");
      co_return record;
    }
    auto time = bucket.rows[id].registered;
    if (!time) co_return std::nullopt;
    co_return TenantRegistration{id, *time};
  }
  kj::Promise<std::optional<TenantDeletion>> deletion(std::string id) override {
    co_await visit(Op::MARK);
    if (deletionBytes) {
      auto mark = decodeTenantDeletion(*deletionBytes);
      coworkerd::requireStorage(mark.has_value(), "malformed deletion");
      co_return mark;
    }
    auto time = bucket.rows[id].deleted;
    if (!time) co_return std::nullopt;
    co_return TenantDeletion{id, *time};
  }
  kj::Promise<unsigned> successors(std::string id, uint64_t afterRevision) override {
    co_await visit(Op::LIST);
    auto& revisions = bucket.rows[id].revisions;
    unsigned count = 0;
    for (auto i = revisions.upper_bound(afterRevision); i != revisions.end() && count < 2; ++i) ++count;
    observations += count;
    if (after) after(Op::LIST);
    co_return count;
  }
  kj::Promise<bool> initialManifest(std::string id, InitialState state) override {
    proposal = bucket.compute(writer, state == InitialState::DELETING);
    co_await visit(Op::CREATE);
    bool created = write(Op::CREATE, [this, id, value = proposal] {
      auto& row = bucket.rows[id];
      check(row.registered.has_value(), "manifest before registration");
      bool won = row.revisions.emplace(1, value).second;
      if (won && !value.deleting) row.note = "same display note";
      return won;
    });
    observations += created;
    co_return created;
  }
  kj::Promise<std::optional<bool>> readInitialManifest(std::string id) override {
    co_await visit(Op::READ);
    auto& revisions = bucket.rows[id].revisions;
    if (!revisions.contains(1)) co_return std::nullopt;
    co_return revisions.at(1) == proposal;
  }
  kj::Promise<void> publish(ManifestKey key) override {
    co_await visit(Op::PUBLISH);
    write(Op::PUBLISH, [this, key] {
      if (!proposal.deleting) bucket.claims.push_back(key.tenantId);
      bucket.rows[key.tenantId].hint = true;
      ++bucket.changes;
      return true;
    });
  }
  kj::Promise<void> markDeleting(std::string id) override {
    co_await visit(Op::STOP);
    auto& row = bucket.rows[id];
    if (!row.visible()) co_return;
    auto next = row.revisions.rbegin()->first + 1;
    auto value = bucket.compute(writer, true);
    write(Op::STOP, [this, id, next, value] {
      auto& revisions = bucket.rows[id].revisions;
      if (!revisions.emplace(next, value).second) return false;
      if (bucket.manifest) markTenantDeleting(*bucket.manifest);
      return true;
    });
  }
  void finishNamespace(const std::string& name) {
    auto& ns = bucket.namespaces.at(name);
    ns.marked = true;
    ns.uploading = false;
    ns.data = false;
    bucket.purged.push_back(name);
  }
  void finishMapping(const std::string& tenant, const std::string& name, Kind kind) {
    finishNamespace(name);
    const auto& ns = bucket.namespaces.at(name);
    check(ns.tenant == tenant && ns.kind == kind && ns.marked && !ns.uploading && !ns.data,
        "removed mapping before namespace cleanup");
    bucket.completed[tenant].insert(name);
  }
  kj::Promise<void> deleteNamespaces(std::string id) override {
    co_await visit(Op::NAMESPACES);
    check(!bucket.rows[id].visible(), "namespace cleanup on a live tenant");
    if (!bucket.manifest) co_return;
    auto& m = *bucket.manifest;
    check(m.tenantId == id && m.status == "deleting" && m.hostnames.empty(), "tenant still serving");
    for (auto& [name, worker]: m.workers) {
      for (auto& [className, ns]: worker.namespaces) finishMapping(id, ns.id, Kind::CLASS);
      worker.namespaces.clear();
      if (lose == Op::FIRST_CLASS) coworkerd::failStorage("stopped between namespace deletions");
    }
    for (auto& [name, db]: m.databases) finishMapping(id, db.id, Kind::DATABASE);
    m.databases.clear();
    if (after) after(Op::NAMESPACES);
    KJ_REQUIRE(lose != Op::NAMESPACES, "lost namespace reply");
  }
  kj::Promise<TenantNamespacePage> listNamespaces(std::string cursor, uint32_t limit) override {
    co_await visit(Op::NAMESPACE_PAGE);
    if (namespacePage) co_return namespacePage(cursor, limit);
    TenantNamespacePage result;
    auto i = bucket.namespaces.upper_bound(cursor);
    while (i != bucket.namespaces.end() && result.registrations.size() < limit) {
      auto& ns = i->second;
      result.registrations.push_back({i->first, ns.tenant, ns.kind, 1024, 0});
      cursor = i++->first;
    }
    if (i != bucket.namespaces.end()) result.continuation = cursor;
    co_return result;
  }
  kj::Promise<void> revisitNamespace(NamespaceRegistration record) override {
    co_await visit(Op::REVISIT);
    key(NamespaceKey{record.namespaceId, false});
    auto& ns = bucket.namespaces.at(record.namespaceId);
    check(ns.kind == record.kind && ns.tenant == record.tenantId && bucket.rows[ns.tenant].deleted,
        "wrong namespace registration or live tenant");
    if (ns.marked || ns.data || ns.uploading) finishNamespace(record.namespaceId);
  }
  kj::Promise<void> removeCredentials(std::string id) override {
    co_await visit(Op::CREDENTIALS);
    if (bucket.manifest) {
      check(bucket.manifest->databases.empty(), "credentials removed before databases");
      for (auto& [name, worker]: bucket.manifest->workers)
        check(worker.namespaces.empty(), "credentials removed before classes");
    }
    // Late writes can already have arrived. Only the mapped namespaces
    // needed to finish §9 step 4 before their entries were removed.
    check(bucket.completed[id] == bucket.mapped[id], "missing cleanup evidence before credentials");
    write(Op::CREDENTIALS, [this, id] {
      bucket.rows[id].credentials = false;
      return true;
    });
  }
  kj::Promise<void> markDeletedOnce(TenantDeletion mark) override {
    co_await visit(Op::DELETE);
    write(Op::DELETE, [this, mark] {
      auto& row = bucket.rows[mark.tenantId];
      check(row.registered && !row.credentials, "early or unregistered deletion");
      if (!row.deleted) row.deleted = mark.deletedUnixMs;
      return true;
    });
  }
  kj::Promise<void> removeDirectory(std::string id) override {
    co_await visit(Op::DIRECTORY);
    write(Op::DIRECTORY, [this, id] {
      auto& row = bucket.rows[id];
      check(row.deleted.has_value(), "directory removed before mark");
      row.revisions.clear();
      row.note.clear();
      row.content = row.hint = false;
      bucket.manifest.reset();
      return true;
    });
  }
  kj::Promise<DeletedTenantPage> listDeleted(std::string cursor, uint32_t limit) override {
    co_await visit(Op::PAGE);
    if (page) co_return page(cursor, limit);
    DeletedTenantPage result;
    auto i = bucket.rows.upper_bound(cursor);
    while (i != bucket.rows.end()) {
      if (i->second.deleted) result.tenantIds.push_back(i->first);
      cursor = i++->first;
      if (result.tenantIds.size() == limit) break;
    }
    if (i != bucket.rows.end()) result.continuation = cursor;
    co_return result;
  }
};

void sweep(Store& store, kj::WaitScope& wait) {
  std::string cursor;
  do {
    cursor = revisitDeletedTenants(store, cursor, 1).wait(wait);
  } while (!cursor.empty());
}

void creation(kj::WaitScope& wait) {
  Bucket b;
  Store a(b), other(b, 2);
  auto generated = a.TenantRegistry::randomId();
  check(validTenantId(generated) && generated != "default" && generated != a.TenantRegistry::randomId(),
      "generated id");
  for (std::string id: std::vector<std::string>{"", "default", "A", "-x", "x-", "a.b", "a/b", "a_b",
           std::string(64, 'a')}) {
    check(createTenant(a, id, 10).wait(wait).result == Creation::INVALID_ID, "accepted invalid id");
    fails(deleteTenant(a, id, 11), wait);
  }
  a.draws = {"default"};
  check(createTenant(a, {}, 10).wait(wait).result == Creation::INVALID_ID && a.trace.empty(), "reserved draw");
  auto exact = std::string(60, 'a') + "--7";
  check(createTenant(a, exact, 10).wait(wait).result == Creation::CREATED, "exact DNS label limit");
  b.rows["partial"].registered = 12;
  check(createTenant(other, "partial", 13).wait(wait).result == Creation::CREATED &&
      b.rows["partial"].registered == 12 && b.rows["partial"].visible() == 2, "finish interrupted reservation");
  b.rows["partial"].revisions = {{7, 2}, {8, 2}};
  check(createTenant(a, "partial", 14).wait(wait).result == Creation::ALREADY_EXISTS &&
      !b.rows["partial"].revisions.contains(1), "used a pruned revision");
  b.rows["gone"] = {2, 3};
  b.rows["half"].registered = 1;
  a.draws = {"partial", "gone", "half", "7", "another"};
  a.drawn = 0;
  check(createTenant(a, {}, 15).wait(wait).tenantId == "7" && b.rows["half"].clean(), "generated collision");
  check(createTenant(a, {}, 16).wait(wait).tenantId == "another", "new generated request");
  deleteTenant(a, "unknown", 17).wait(wait);
  check(!b.rows["unknown"].deleted, "burned unused id");
  deleteTenant(a, "half", 18).wait(wait);
  other.trace.clear();
  check(createTenant(other, "half", 19).wait(wait).result == Creation::DELETED, "deleted incomplete id");
  check(!std::ranges::count(other.trace, Op::LIST), "read the directory of a permanently marked id");

  for (auto refused: {Op::RESERVE, Op::CREATE}) {
    Bucket facts;
    Store request(facts);
    request.before = [&](Op op) { if (op == refused) coworkerd::failStorage("unsent"); };
    fails(createTenant(request, "t", 1), wait);
    check(request.trace.back() == refused, "read back a request never sent");
  }

  for (auto op: {Op::RESERVE, Op::CREATE}) {
    Bucket facts;
    Store request(facts);
    request.lose = op;
    auto result = createTenant(request, "t", 1).wait(wait);
    auto expected = op == Op::RESERVE ? Op::REGISTERED : Op::READ;
    check(result.result == Creation::CREATED && std::ranges::count(request.trace, expected) == 1 &&
        facts.changes == 1, "lost reply not reconciled");
    check(createTenant(request, "t", 2).wait(wait).result == Creation::ALREADY_EXISTS &&
        facts.rows["t"].registered == 1 && facts.changes == 1, "retry claimed an existing tenant");
  }
  enum class ReadBack { COMPETITOR, SAME, REUSED, MARKED, DEFINITE_LOSS };
  for (auto reply: {ReadBack::COMPETITOR, ReadBack::SAME, ReadBack::REUSED, ReadBack::MARKED,
           ReadBack::DEFINITE_LOSS}) {
    Bucket facts;
    Store request(facts);
    auto& row = facts.rows["t"];
    if (reply != ReadBack::DEFINITE_LOSS) request.lose = Op::CREATE;
    request.before = [&](Op op) {
      if (op == Op::CREATE && (reply == ReadBack::COMPETITOR || reply == ReadBack::DEFINITE_LOSS))
        row.revisions[1] = 2;
      if (op == Op::READ && reply != ReadBack::COMPETITOR) {
        row.revisions.emplace(2, 2);
        row.revisions.emplace(3, 2);
        if (reply == ReadBack::REUSED || reply == ReadBack::MARKED) {
          row.revisions.erase(1);
          row.revisions.emplace(1, 3);
        }
        if (reply == ReadBack::MARKED) row.deleted = 9;
      }
    };
    auto result = createTenant(request, "t", 1);
    if (reply == ReadBack::REUSED || reply == ReadBack::SAME) uncertain(kj::mv(result), wait, {"t", 1});
    else if (reply == ReadBack::MARKED)
      check(result.wait(wait).result == Creation::DELETED, "uncertainty hid a permanent mark");
    else check(result.wait(wait).result == Creation::ALREADY_EXISTS, "adopted competing bytes");
    check(std::ranges::count(request.trace, Op::CREATE) == 1 && std::ranges::count(request.trace, Op::READ) == 1 &&
        facts.changes == 0 && facts.claims.empty() && !row.hint, "recomputed or published disputed revision");
  }
}

void evidence(kj::WaitScope& wait) {
  for (bool generated: {false, true}) {
    Bucket b;
    Store s(b);
    s.inFlight = true;
    s.draws = {"t"};
    auto id = generated ? std::nullopt : std::optional<std::string>("t");
    storageFailure(createTenant(s, id, 0), wait, false);
    check(!b.rows["t"].registered && b.rows["t"].clean() && !std::ranges::count(s.trace, Op::CREATE),
        "in-flight registration admitted a manifest");
  }
  for (bool collision: {false, true}) {
    Bucket b;
    Store s(b);
    s.draws = {"t", "u", "v", "w", "x"};
    if (collision) b.rows["t"].registered = 0;
    s.lose = Op::RESERVE;
    storageFailure(createTenant(s, {}, 0), wait, true, TenantWriteAttempt{"t", {}});
    check(s.drawn == 1 && b.rows.size() == 1 && b.rows["t"].registered == 0 && b.rows["t"].clean(),
        "redrew after an ambiguous reservation");
  }
  {
    Bucket b;
    Store s(b);
    s.draws = {"a", "b", "c", "d", "free"};
    for (auto id: {"a", "b", "c", "d"}) b.rows[id].registered = 0;
    fails(createTenant(s, {}, 0), wait);
    check(s.drawn == 4 && b.rows.size() == 4, "unbounded generated collisions");
  }
  for (auto failure: {Op::REGISTERED, Op::READ, Op::LIST, Op::MARK, Op::PUBLISH}) {
    Bucket b;
    Store s(b);
    if (failure == Op::REGISTERED) s.lose = Op::RESERVE;
    if (failure == Op::READ) s.lose = Op::CREATE;
    s.before = [&](Op op) {
      if (op == failure && (op == Op::REGISTERED || b.rows["t"].visible())) coworkerd::failStorage("read failed");
    };
    s.draws = {"t"};
    storageFailure(createTenant(s, {}, 0), wait, true,
        TenantWriteAttempt{"t", failure == Op::REGISTERED ? std::nullopt : std::optional<uint64_t>(1)});
    check(s.trace.back() == failure && !b.changes, "continued past unresolved write");
  }
  {
    Bucket b;
    Store s(b);
    auto& row = b.rows["t"];
    row = {1, {}, {{1, 2}}, false, true};
    s.after = [&](Op op) { if (op == Op::DELETE) row.deleted.reset(); };
    storageFailure(deleteTenant(s, "t", 2), wait, false);
    check(row.content && !std::ranges::count(s.trace, Op::DIRECTORY), "purge without proof of the mark");
  }
  {
    Bucket b;
    Store s(b);
    s.before = [&](Op op) {
      if (op == Op::CREATE) b.rows["t"].revisions.emplace(1, 2);
      if (op == Op::READ) b.rows["t"].revisions = {{2, 2}, {3, 2}};
    };
    check(createTenant(s, "t", 0).wait(wait).result == Creation::ALREADY_EXISTS &&
        b.rows["t"].visible() == 2 && !b.changes, "pruning obscured a definite loss");
  }
  {
    Bucket b;
    Store s(b);
    auto& row = b.rows["t"];
    s.registrationBytes = encodeRegistration(TenantRegistration{"another", 0});
    row.registered = 0;
    storageFailure(createTenant(s, "t", 0), wait, false);
    check(row.clean(), "used foreign reservation");
    s.registrationBytes.reset();
    row = {0, 0, {{1, 2}}, true, true, true};
    s.deletionBytes = encodeDeletion(TenantDeletion{"another", 0});
    storageFailure(deleteTenant(s, "t", 1), wait, false);
    storageFailure(revisitDeletedTenants(s, "", 1), wait, false);
    check(row.content && row.credentials && !std::ranges::count(s.trace, Op::REVISIT), "purged on foreign mark");
    s.deletionBytes.reset();
    deleteTenant(s, "t", 1).wait(wait);
    check(row.deleted == 0 && row.registered == 0 && row.clean() &&
        createTenant(s, "t", 2).wait(wait).result == Creation::DELETED, "lost time-zero facts");
  }
}

void recoveryTargets(kj::WaitScope& wait) {
  enum class Outcome { SLOW, PRUNED, MARKED, ONE_SUCCESSOR };
  for (auto outcome: {Outcome::SLOW, Outcome::PRUNED, Outcome::MARKED, Outcome::ONE_SUCCESSOR}) {
    Bucket b;
    Store s(b);
    s.draws = {"chosen", "spare"};
    auto& row = b.rows["chosen"];
    if (outcome == Outcome::ONE_SUCCESSOR) s.delay = Op::CREATE;
    else if (outcome != Outcome::SLOW) s.lose = Op::CREATE;
    s.after = [&](Op op) {
      if (op == Op::CREATE) {
        row.revisions.emplace(2, 2);
        row.revisions.emplace(3, 2);
      }
      if (op == Op::LIST && outcome == Outcome::MARKED && row.visible()) row.deleted = 3;
    };
    s.before = [&](Op op) {
      if (outcome == Outcome::ONE_SUCCESSOR) {
        if (op == Op::READ) check(s.late && row.revisions.empty(), "first create was not delayed");
        if (op == Op::LIST && s.late) {
          // A missed its delayed create. B now commits 1 and 2.
          row.revisions.emplace(1, b.compute(2, false));
          row.revisions.emplace(2, b.compute(2, false));
        }
      } else if (op == Op::READ) {
        check(row.revisions.contains(2) && row.revisions.contains(3), "pruned a retained revision");
        row.revisions.erase(1);
      }
    };
    auto result = createTenant(s, {}, 1);
    if (outcome == Outcome::MARKED)
      check(result.wait(wait).result == Creation::DELETED, "missed permanent mark after pruning");
    else if (outcome == Outcome::ONE_SUCCESSOR)
      storageFailure(kj::mv(result), wait, true, TenantWriteAttempt{"chosen", 1});
    else uncertain(kj::mv(result), wait, {"chosen", 1});
    check(s.drawn == 1 && b.rows.size() == 1 && !row.hint && !b.changes && b.claims.empty() &&
        std::ranges::count(s.trace, Op::CREATE) == 1 && std::ranges::count(s.trace, Op::LIST) == 2 &&
        s.trace.back() == Op::MARK, "redrew, recomputed, published or skipped confirmation");
    if (outcome == Outcome::ONE_SUCCESSOR) {
      s.late();
      check(row.revisions.size() == 2 && row.revisions.at(1).writer == 2 && !b.changes,
          "delayed first create replaced another writer");
    }
  }
}

void firstSlot(kj::WaitScope& wait) {
  {
    Bucket b;
    b.rows["t"].registered = 1;
    Store s(b);
    s.delay = Op::CREATE;
    fails(s.initialManifest("t", InitialState::DELETING), wait);
    auto original = s.proposal;
    s.late();
    s.late();  // Retry delivery of the same computation.
    check(s.readInitialManifest("t").wait(wait) == true && b.rows["t"].revisions.at(1) == original &&
        b.computations == 1, "retry changed the proposal");
    s.delay.reset();
    check(!s.initialManifest("t", InitialState::DELETING).wait(wait) && s.proposal != original &&
        s.readInitialManifest("t").wait(wait) == false, "new computation reused proposal bytes");
  }
  {
    Bucket b;
    b.rows["t"].registered = 1;
    Store a(b, 1), other(b, 1);
    a.paused = other.paused = true;
    other.lose = Op::CREATE;
    auto winner = deleteTenant(a, "t", 2);
    auto loser = deleteTenant(other, "t", 3);
    while (!loser.poll(wait) && other.trace.back() != Op::CREATE) other.resume();
    check(!loser.poll(wait), "second deleter did not propose revision one");
    while (!winner.poll(wait) && a.trace.back() != Op::NAMESPACES) a.resume();
    check(!winner.poll(wait) && b.changes == 1, "first deleter did not publish");
    other.paused = false;
    other.resume();
    loser.wait(wait);
    check(a.proposal.deleting && other.proposal.deleting && a.proposal.writer == other.proposal.writer &&
        a.proposal.computation != other.proposal.computation &&
        std::ranges::count(other.trace, Op::READ) && !std::ranges::count(other.trace, Op::PUBLISH),
        "lost reply adopted another deleting proposal");
    a.paused = false;
    a.resume();
    winner.wait(wait);
    check(b.rows["t"].deleted == 3 && b.changes == 1, "second deletion replaced a permanent fact");
  }
  for (bool creatorFirst: {true, false}) {
    Bucket b;
    Store creator(b), deletion(b, 2);
    auto& row = b.rows["t"];
    row.registered = 11;
    deletion.paused = true;
    auto removing = deleteTenant(deletion, "t", 10);
    auto stop = creatorFirst ? Op::CREATE : Op::CREDENTIALS;
    while (!removing.poll(wait) && deletion.trace.back() != stop) deletion.resume();
    check(!removing.poll(wait) && deletion.trace.back() == stop, "did not reach deletion barrier");
    auto answer = createTenant(creator, "t", 12).wait(wait);
    if (creatorFirst) {
      // The deleter listed no manifest. Revision one now wins and a
      // database has data by the time the deleting proposal arrives.
      check(answer.result == Creation::CREATED, "creator did not take revision one");
      row.revisions.emplace(2, 1);
      auto& m = b.manifest.emplace();
      m.tenantId = "t";
      m.databases["db"].id = b.mapNamespace("t", Kind::DATABASE, namespaceId('1'));
    } else {
      // After an empty namespace pass there can be no first live revision.
      check(answer.result == Creation::ALREADY_EXISTS && !row.visible() && row.revisions.at(1).deleting,
          "created a live tenant after empty namespace pass");
    }
    deletion.paused = false;
    deletion.resume();
    removing.wait(wait);
    check(row.deleted == 10 && row.registered == 11 && row.clean(), "deletion request timestamp");
    if (creatorFirst) {
      auto& ns = b.namespaces.at(namespaceId('1'));
      check(b.purged == std::vector<std::string>{namespaceId('1')} && ns.marked && !ns.data &&
          !ns.uploading, "missed concurrent database");
    }
  }

  for (bool paged: {false, true}) {
    Bucket b;
    auto& row = b.rows["t"];
    // Recovery can see just the permanent facts and a registration with
    // late data. No retained manifest can identify the namespace for it.
    row = {0, 0};
    auto data = namespaceId('1'), empty = namespaceId('2'), marked = namespaceId('3');
    auto other = namespaceId('4'), upload = namespaceId('5');
    b.namespaces = {{data, {"t", Kind::CLASS, false, true, false}},
        {upload, {"t", Kind::DATABASE, false, false, true}}, {marked, {"t", Kind::CLASS, true, false, false}},
        {empty, {"t", Kind::DATABASE, false, false, false}}, {other, {"u", Kind::DATABASE, false, true, false}}};
    Store restart(b);
    if (paged) sweep(restart, wait);
    else deleteTenant(restart, "t", 22).wait(wait);
    check(!std::ranges::count(restart.trace, Op::NAMESPACE_PAGE), "tenant retry scanned all namespaces");
    auto cursor = revisitTenantNamespaces(restart, "", 2).wait(wait);
    check(!cursor.empty() && b.purged.size() == 1, "namespace page budget");
    cursor = revisitTenantNamespaces(restart, cursor, 2).wait(wait);
    check(!cursor.empty() && b.purged.size() == 2, "namespace page continuation");
    check(revisitTenantNamespaces(restart, cursor, 2).wait(wait).empty(), "namespace scan did not end");
    check(b.purged == std::vector<std::string>{data, marked, upload} && !b.namespaces[data].data &&
        !b.namespaces[upload].uploading && !b.namespaces[empty].marked && b.namespaces[other].data,
        "lost late namespace or removed an orphan or neighbour");
    b.namespaces[data].data = true;
    check(revisitTenantNamespaces(restart, "").wait(wait).empty(), "namespace restart");
    check(!b.namespaces[data].data && row.clean() && row.deleted == 0, "late namespace data survived");
  }
}

void pagedVisits(kj::WaitScope& wait) {
  Bucket b;
  Store s(b);
  for (auto id: {"a", "b", "c", "d"}) b.rows[id] = {0, 0, {}, true, true};
  s.page = [](std::string cursor, uint32_t limit) {
    check(limit == 2, "ignored page budget");
    if (cursor.empty()) return DeletedTenantPage{{"a", "b"}, "next"};
    if (cursor == "next") return DeletedTenantPage{{}, "last"};
    check(cursor == "last", "invalid continuation");
    return DeletedTenantPage{{"c", "d"}, ""};
  };
  auto token = revisitDeletedTenants(s, "", 2).wait(wait);
  check(token == "next" && b.rows["a"].clean() && b.rows["b"].clean() && b.rows["c"].content, "first page");
  token = revisitDeletedTenants(s, token, 2).wait(wait);
  check(token == "last" && b.rows["c"].content, "filtered page");
  check(revisitDeletedTenants(s, token, 2).wait(wait).empty() && b.rows["c"].clean() &&
      b.rows["d"].clean(), "full final page");

  auto one = namespaceId('a'), two = namespaceId('b'), system = namespaceId('c');
  b.namespaces = {{one, {"a", Kind::CLASS, false, true, true}}, {two, {"d", Kind::DATABASE, false, true, false}},
      {system, {"default", Kind::CLASS, false, true, false}}};
  b.rows["default"].deleted = 0;
  fails(revisitTenantNamespaces(s, "", 0), wait);
  s.namespacePage = [&](std::string cursor, uint32_t limit) {
    check(limit == 2, "ignored namespace budget");
    if (cursor.empty()) return TenantNamespacePage{{}, "next"};
    if (cursor == "same") return TenantNamespacePage{{}, "same"};
    if (cursor == "bad") return TenantNamespacePage{{{one, "../tenant", Kind::CLASS, 1024, 0}}, ""};
    return TenantNamespacePage{{{one, "a", Kind::CLASS, 1024, 0}, {two, "d", Kind::DATABASE, 1024, 0},
        {system, "default", Kind::CLASS, 1024, 0}}, ""};
  };
  check(revisitTenantNamespaces(s, "", 2).wait(wait) == "next", "ended on a filtered namespace page");
  for (auto cursor: {"same", "bad", "oversized"})
    storageFailure(revisitTenantNamespaces(s, cursor, 2), wait, false);
  s.namespacePage = {};
  s.deletionBytes = encodeDeletion(TenantDeletion{"another", 0});
  storageFailure(revisitTenantNamespaces(s, ""), wait, false);
  check(!std::ranges::count(s.trace, Op::REVISIT), "processed an invalid namespace page");
  s.deletionBytes.reset();
  check(revisitTenantNamespaces(s, "").wait(wait).empty() && b.purged == std::vector<std::string>{one, two} &&
      b.namespaces[system].data, "namespace scan crossed tenants");
}

void deletion(kj::WaitScope& wait) {
  for (auto op: {Op::STOP, Op::FIRST_CLASS, Op::NAMESPACES, Op::CREDENTIALS, Op::DELETE, Op::DIRECTORY}) {
    Bucket b;
    auto& row = b.rows["app"];
    row = {1, {}, {{1, 1}}, true, true, true};
    b.rows["app2"] = row;
    b.claims = {"old", "current"};
    auto& m = b.manifest.emplace();
    m.tenantId = "app";
    m.hostnames.try_emplace("example.test");
    auto first = namespaceId('a'), second = namespaceId('b'), db = namespaceId('c'), copy = namespaceId('d');
    m.workers["one"].namespaces["class"].id = b.mapNamespace("app", Kind::CLASS, first);
    m.workers["two"].namespaces["class"].id = b.mapNamespace("app", Kind::CLASS, second);
    m.databases["database"].id = b.mapNamespace("app", Kind::DATABASE, db);
    m.databases["copy"].id = b.mapNamespace("app", Kind::DATABASE, copy);
    m.databases["copy"].status = "restoring";
    Store original(b);
    original.lose = op;
    fails(deleteTenant(original, "app", 2), wait);
    if (op == Op::FIRST_CLASS) {
      check(row.credentials && !row.deleted && b.purged == std::vector<std::string>{first} &&
          !m.databases.empty(), "advanced past interrupted namespace deletion");
    }
    check(!row.visible(), "tenant still active after stop");
    if (op != Op::DIRECTORY) check(row.content, "removed directory too soon");
    if (op == Op::NAMESPACES) check(row.credentials && !row.deleted, "credentials before namespace cleanup");
    Store restart(b);
    deleteTenant(restart, "app", 3).wait(wait);
    check(row.registered == 1 && row.deleted == (op == Op::DELETE || op == Op::DIRECTORY ? 2 : 3) && row.clean(),
        "could not resume deletion");
    check(b.purged == std::vector<std::string>{first, second, copy, db}, "namespace cleanup");
    check(b.claims == std::vector<std::string>{"old", "current"}, "lost claim history");
    check(b.rows["app2"].visible() && b.rows["app2"].credentials && b.rows["app2"].content, "neighbour");
    row.revisions[3] = 9;
    row.credentials = true;
    check(createTenant(restart, "app", 4).wait(wait).result == Creation::DELETED, "late manifest revived tenant");
    deleteTenant(restart, "app", 5).wait(wait);
    check(row.clean(), "retry skipped late keys");
  }
}

void lateUpload(kj::WaitScope& wait) {
  Bucket b;
  auto& row = b.rows["t"];
  row = {1, {}, {{1, 1}}, true, true, true};
  auto& m = b.manifest.emplace();
  m.tenantId = "t";
  auto mapped = namespaceId('1'), orphan = namespaceId('2');
  m.databases["db"].id = b.mapNamespace("t", Kind::DATABASE, mapped);
  // An interrupted writer registered this class too recently for §6.1.
  b.namespaces[orphan] = {"t", Kind::CLASS, false, false, false};
  Store s(b);
  s.after = [&](Op op) {
    if (op != Op::NAMESPACES) return;
    auto& ns = b.namespaces.at(mapped);
    check(ns.marked && !ns.uploading && !ns.data && m.databases.empty() && row.credentials &&
        b.completed["t"].contains(mapped), "missing mapped namespace cleanup");
    ns.uploading = true;  // §9 step 6 must handle this late arrival.
  };
  deleteTenant(s, "t", 2).wait(wait);
  check(row.deleted && row.clean() && b.namespaces.at(mapped).uploading && !b.namespaces.at(orphan).marked,
      "late upload or young orphan blocked tenant deletion");
  Store restart(b);
  check(revisitTenantNamespaces(restart, "").wait(wait).empty() && !b.namespaces.at(mapped).uploading &&
      !b.namespaces.at(orphan).marked && b.purged == std::vector<std::string>{mapped, mapped},
      "recovery skipped the late upload or claimed the young orphan");
}

void publication(kj::WaitScope& wait) {
  {
    Bucket b;
    Store a(b);
    fails(publishTenantRevision(a, {"app", {}}), wait);
    fails(publishTenantRevision(a, {"app", 0}), wait);
    fails(publishTenantRevision(a, {"../app", 2}), wait);
    check(a.trace.empty(), "invalid revision reached storage");
  }
  for (int successors: {0, 1, 2}) {
    Bucket b;
    Store a(b);
    auto& row = b.rows["app"];
    row = {1, {}, {{2, 1}}};
    for (int i = 0; i < successors; ++i) row.revisions[3 + i] = 2;
    auto result = publishTenantRevision(a, {"app", 2});
    if (successors == 2) uncertain(kj::mv(result), wait, {"app", 2});
    else check(result.wait(wait), "rejected retained revision");
    check(b.changes == (successors < 2) && row.hint == (successors < 2), "published uncertain revision");
  }
  for (bool beforeListing: {true, false}) {
    Bucket b;
    Store a(b), other(b, 2);
    auto& row = b.rows["app"];
    row = {1, {}, {{1, 1}, {2, 2}}};
    // Writer two took n+1. Writer one's delayed create can take that slot
    // again after deletion. Also put the mark between LIST and its reply.
    if (beforeListing) {
      deleteTenant(other, "app", 3).wait(wait);
      check(row.clean(), "purge incomplete");
      row.revisions.emplace(2, 1);
    } else {
      row.revisions[2] = 1;
      a.after = [&](Op op) { if (op == Op::LIST) row.deleted = 3; };
    }
    check(!publishTenantRevision(a, {"app", 2}).wait(wait) && b.claims.empty() && !row.hint &&
        !b.changes, "published after permanent mark");
  }
  for (bool lost: {false, true}) {
    Bucket b;
    Store a(b);
    if (lost) a.lose = Op::CREATE;
    a.after = [&](Op op) {
      if (op == Op::LIST && b.rows["app"].visible()) b.rows["app"].deleted = 2;
    };
    check(createTenant(a, "app", 1).wait(wait).result == Creation::DELETED && b.changes == 0,
        "missed deletion during first revision confirmation");
  }
  for (bool exists: {true, false}) {
    Bucket b;
    Store a(b);
    if (exists) b.rows["app"] = {1, {}, {{1, 2}}};
    a.after = [&](Op op) { if (op == Op::LIST) b.rows["app"].deleted = 3; };
    check(createTenant(a, "app", 2).wait(wait).result == Creation::DELETED &&
        !std::ranges::count(a.trace, Op::CREATE), "missed deletion at end of read");
  }
  {
    Bucket b;
    Store a(b);
    a.draws = {"app", "fallback"};
    a.after = [&](Op op) { if (op == Op::CREATE) b.rows["app"].deleted = 3; };
    check(createTenant(a, {}, 1).wait(wait).result == Creation::DELETED && a.drawn == 1 &&
        !b.changes, "retried a marked change under another id");
  }
}

void maintenance(kj::WaitScope& wait) {
  Bucket b;
  Store a(b), other(b, 2);
  auto& row = b.rows["app"];
  row = {1, {}, {{1, 1}, {2, 1}}, true, true};
  a.delay = Op::PUBLISH;
  fails(publishTenantRevision(a, {"app", 2}), wait);
  check(a.trace == std::vector<Op>{Op::LIST, Op::MARK, Op::PUBLISH}, "wrong publication order");
  deleteTenant(other, "app", 3).wait(wait);
  sweep(other, wait);
  check(row.clean(), "first purge incomplete");
  row.credentials = row.content = true;
  a.late();
  check(row.hint && row.credentials && row.content && !row.visible(), "missing delayed writes");
  b.rows["a"] = {1, 2, {{1, 3}}, true};
  b.rows["z"] = {1, 2, {{1, 4}}, true};
  b.rows["app2"] = {1, {}, {{1, 2}}, true};
  Store restart(b);
  sweep(restart, wait);
  check(row.registered == 1 && row.deleted == 3 && row.clean() && b.rows["a"].clean() && b.rows["z"].clean() &&
      b.rows["app2"].credentials && b.rows["app2"].visible() == 2, "paged late cleanup");
  check(b.claims.size() == 1, "purge deleted a claim");
  restart.page = [](std::string, uint32_t) { return DeletedTenantPage{{}, "more"}; };
  check(revisitDeletedTenants(restart, "", 1).wait(wait) == "more", "ended on a filtered page");
  fails(revisitDeletedTenants(restart, "", 0), wait);
  restart.page = [](std::string, uint32_t) { return DeletedTenantPage{{}, "same"}; };
  fails(revisitDeletedTenants(restart, "same", 1), wait);
  restart.page = [](std::string, uint32_t) { return DeletedTenantPage{{"a", "z"}, ""}; };
  fails(revisitDeletedTenants(restart, "", 1), wait);
  for (std::string id: {"app2", "default", "../app"}) {
    b.rows["default"].deleted = b.rows["../app"].deleted = 3;
    restart.page = [&](std::string, uint32_t) { return DeletedTenantPage{{id}, ""}; };
    fails(revisitDeletedTenants(restart, "", 1), wait);
  }
  check(b.rows["app2"].credentials, "unmarked credentials removed");
}


// Explore the actual coroutines one store operation at a time. Replay a
// prefix to fork it. Two prefixes with the same bucket, suspended calls and
// answers have identical continuations, including outstanding late writes.
enum class Mode { SUPPLIED, GENERATED, RESERVED, SHARED_NOTE };

kj::Promise<void> creator(Store& store, std::string id, Mode mode, bool retry) {
  for (int attempt = 0; attempt <= retry; ++attempt) {
    std::optional<std::string> request = id;
    if (mode == Mode::GENERATED && !attempt) {
      request.reset();
      store.draws = {id, store.writer == 1 ? "a" : "b"};
    }
    auto result = co_await createTenant(store, request, store.writer + attempt * 2);
    id = result.tenantId;
    auto& row = store.bucket.rows[id];
    if (mode == Mode::RESERVED) {
      check(result.result == Creation::INVALID_ID && store.trace.empty(), "reserved tenant reached store");
    } else if (result.result == Creation::CREATED) {
      check(!attempt && row.registered && (row.deleted || row.revisions.at(1) == store.proposal),
          "wrong creator or successful retry");
    } else if (result.result == Creation::ALREADY_EXISTS) {
      check(row.registered && !row.revisions.empty() && !row.deleted, "false already exists");
    } else {
      check(result.result == Creation::DELETED && row.deleted, "false permanent refusal");
    }
    store.observations += static_cast<char>(result.result);
  }
}

kj::Promise<void> erase(Store& store, std::string id) {
  try {
    co_await deleteTenant(store, id, 7);
    check(id != "default", "deleted reserved id");
  } catch (const kj::Exception&) {
    if (id != "default") throw;
  }
}

struct Schedules {
  Mode mode;
  std::optional<Op> delayed;
  std::unordered_set<std::string> visited;
  size_t finished = 0;

  void explore(kj::WaitScope& wait, std::string prefix = {}) {
    Bucket b;
    const std::string id = mode == Mode::RESERVED ? "default" : "t";
    Store stopped(b, 4);
    if (delayed) {
      stopped.delay = delayed;
      if (*delayed == Op::RESERVE || *delayed == Op::CREATE) {
        std::optional<std::string> request = id;
        if (mode == Mode::GENERATED) {
          stopped.draws = {id};
          request.reset();
        }
        fails(createTenant(stopped, request, 4), wait);
        check(stopped.drawn == (mode == Mode::GENERATED), "wrong delayed request kind");
        check(b.rows[id].clean() && !b.changes, "unanswered create published");
      } else {
        b.rows[id] = {4, {}, {{1, 4}}, true, true, true};
        fails(deleteTenant(stopped, id, 5), wait);
      }
      check(bool(stopped.late), "did not capture delayed request");
    }
    Store a(b, 1), second(b, 2), d(b, 3);
    std::array<Store*, 3> actors{&a, &second, &d};
    for (auto actor: actors) actor->paused = true;
    std::array<kj::Promise<void>, 3> jobs{
      creator(a, id, mode, true), creator(second, mode == Mode::SHARED_NOTE ? "u" : id, mode, false), erase(d, id)
    };
    std::array<bool, 3> done{};
    std::map<std::string, int> winners;
    for (size_t step = 0;; ++step) {
      for (size_t i = 0; i < jobs.size(); ++i) {
        if (!done[i] && jobs[i].poll(wait)) {
          jobs[i].wait(wait);
          done[i] = true;
        }
      }
      for (auto& [name, row]: b.rows) {
        check(row.registered || (!row.deleted && row.clean()), "unregistered state");
        if (row.deleted) {
          check(!row.visible(), "marked tenant visible");
        } else if (row.visible()) {
          auto [it, fresh] = winners.emplace(name, row.visible());
          check(fresh || it->second == row.visible(), "changed creator");
        }
      }
      if (step == prefix.size()) break;
      auto actor = prefix[step];
      if (actor == 'L') std::exchange(stopped.late, {})();
      else actors[actor - '0']->resume();
    }

    // Small fixture ids are letters. All counters and operation codes
    // below fit in a byte, with '/' separating variable-length fields.
    std::string state;
    state += b.computations;
    for (auto& [name, row]: b.rows) {
      state += name;
      state += row.registered.value_or(255);
      state += row.deleted.value_or(255);
      state += row.hint;
      state += row.credentials;
      state += row.content;
      for (auto [revision, owner]: row.revisions) {
        state += revision;
        state += owner.writer;
        state += owner.computation;
        state += owner.deleting;
      }
      state += '/';
    }
    for (size_t i = 0; i < actors.size(); ++i) {
      auto actor = actors[i];
      state += done[i];
      state += actor->drawn;
      state += actor->proposal.computation;
      for (auto op: actor->trace) state += static_cast<char>(op);
      state += '/';
      state += actor->observations;
      state += '/';
    }
    state += bool(stopped.late);
    state += b.changes;
    for (auto& claim: b.claims) state += claim;
    if (!visited.insert(std::move(state)).second) return;

    if (stopped.late) explore(wait, prefix + 'L');
    for (size_t i = 0; i < actors.size(); ++i) {
      if (!done[i]) explore(wait, prefix + static_cast<char>('0' + i));
    }
    if (stopped.late || !std::ranges::all_of(done, [](bool value) { return value; })) return;
    ++finished;
    Store restart(b);
    sweep(restart, wait);
    for (auto& [name, row]: b.rows) {
      if (row.deleted) check(row.clean() && row.registered, "residue after restart");
      else if (mode == Mode::RESERVED) check(row.clean() && !row.registered, "reserved id allocated");
      else if (mode == Mode::GENERATED && name == id && row.revisions.empty()) {
        // A delayed reservation can outlive its caller. Generated
        // collisions skip it, but the next explicit create must finish it.
        check(row.registered && createTenant(restart, id, 9).wait(wait).result == Creation::CREATED,
            "unrecoverable late reservation");
      } else check(row.visible() && row.registered, "unresolved registration");
    }
    if (mode == Mode::SHARED_NOTE) {
      check(b.rows["u"].visible() == 2 && b.rows["u"].note == "same display note", "shared note affected neighbour");
      if (!b.rows[id].deleted) check(b.rows[id].note == b.rows["u"].note, "distinct ids need distinct notes");
    }
  }
};

void schedules(kj::WaitScope& wait) {
  for (auto mode: {Mode::SUPPLIED, Mode::GENERATED, Mode::RESERVED, Mode::SHARED_NOTE}) {
    Schedules runs{mode, {}};
    runs.explore(wait);
    check(runs.finished > (mode == Mode::RESERVED ? 0 : 1), "missing schedules");
  }
  for (auto mode: {Mode::SUPPLIED, Mode::GENERATED}) {
    for (auto op: {Op::RESERVE, Op::CREATE, Op::STOP, Op::CREDENTIALS, Op::DELETE, Op::DIRECTORY}) {
      Schedules runs{mode, op};
      runs.explore(wait);
      check(runs.finished > 0, "missing late delivery");
    }
  }
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  records();
  creation(wait);
  evidence(wait);
  recoveryTargets(wait);
  firstSlot(wait);
  pagedVisits(wait);
  deletion(wait);
  lateUpload(wait);
  publication(wait);
  maintenance(wait);
  schedules(wait);
}
