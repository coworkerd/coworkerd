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
void uncertain(kj::Promise<T> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception& error) {
    check(coworkerd::isWriteOutcomeUnknown(error) && coworkerd::isWriteConflict(error),
        "ambiguous revision needs both conflict and uncertainty");
    return;
  }
  throw std::runtime_error("expected an unknown write outcome");
}

template <typename T>
void storageFailure(kj::Promise<T> promise, kj::WaitScope& wait, bool unknown) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception& error) {
    check(coworkerd::isStorageFailure(error) && coworkerd::isWriteOutcomeUnknown(error) == unknown,
        "lost storage or outcome detail");
    return;
  }
  throw std::runtime_error("expected storage failure");
}

void records() {
  auto start = encodeRegistration(TenantRegistration{"a-1", UINT64_MAX});
  auto end = encodeDeletion(TenantDeletion{"a-1", 0});
  check(start == R"({"format":1,"tenantId":"a-1","createdUnixMs":"18446744073709551615"})", "registration bytes");
  check(end == R"({"format":1,"tenantId":"a-1","deletedUnixMs":"0"})", "mark bytes");
  auto r = decodeTenantRegistration(start);
  auto d = decodeTenantDeletion(end);
  check(r && r->tenantId == "a-1" && r->createdUnixMs == UINT64_MAX, "registration round trip");
  check(d && d->tenantId == "a-1" && d->deletedUnixMs == 0, "deletion round trip");
  check(!decodeTenantRegistration(end) && !decodeTenantDeletion(start), "wrong record type");
  check(decodeTenantRegistration(R"({"optional":[],"tenantId":"default","createdUnixMs":"1","format":1})")
      .has_value(), "optional field or storage id");
  for (auto bytes: {"", "[", "[]", "{}", R"({"tenantId":"a","createdUnixMs":"1"})",
           R"({"format":2,"tenantId":"a","createdUnixMs":"1"})",
           R"({"format":1,"format":1,"tenantId":"a","createdUnixMs":"1"})",
           R"({"format":1,"tenantId":"a","tenantId":"b","createdUnixMs":"1"})",
           R"({"format":1,"tenantId":"a","createdUnixMs":"1","createdUnixMs":"2"})",
           R"({"format":1,"tenantId":"a"})", R"({"format":1,"createdUnixMs":"1"})",
           R"({"format":1,"tenantId":"a\u0000b","createdUnixMs":"1"})",
           R"({"format":1,"tenantId":"A","createdUnixMs":"1"})",
           R"({"format":1,"tenantId":"a","createdUnixMs":1})",
           R"({"format":1,"tenantId":"a","createdUnixMs":"18446744073709551616"})",
           R"({"format":1,"tenantId":"a","createdUnixMs":"1x"})"}) {
    check(!decodeTenantRegistration(bytes), "accepted malformed registration");
  }
  check(!decodeTenantDeletion(R"({"format":1,"tenantId":"a","deletedUnixMs":"-1"})"), "negative time");
  check(!decodeTenantRegistration(start + '\0' + "garbage"), "ignored bytes after NUL");
  for (auto format: {"1.0000000000000001", "1.", "1e0", "01", "1e", "10"})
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
  auto escaped = decodeTenantRegistration(R"({"for\u006dat":1,"tenantId":"\u0061","createdUnixMs":"\u0030"})");
  check(escaped && escaped->tenantId == "a" && !escaped->createdUnixMs, "escaped record fields");
  try {
    encodeDeletion(TenantDeletion{"a/b", 0});
    throw std::runtime_error("encoded invalid tenant");
  } catch (const std::invalid_argument&) {}
}

// Each positive writer number stands for different proposal bytes, even
// when the note is identical. A deleting revision uses writer zero.
struct Row {
  std::optional<uint64_t> registered, deleted;
  std::map<uint64_t, int> revisions;
  bool credentials = false, content = false, hint = false;
  std::string note;
  int visible() const {
    return deleted || revisions.empty() ? 0 : revisions.rbegin()->second;
  }
  bool clean() const {
    return revisions.empty() && !credentials && !content && !hint;
  }
};

struct Bucket {
  std::map<std::string, Row> rows;
  std::optional<Manifest> manifest;
  std::vector<std::string> purged;
  std::vector<std::string> claims;
  unsigned changes = 0;
  struct Namespace {
    std::string tenant;
    bool marked, data, uploading;
  };
  std::map<std::string, Namespace> namespaces;
};

enum class Op: char {
  RESERVE, REGISTERED, MARK, LIST, CREATE, READ, PUBLISH, STOP, NAMESPACES, CREDENTIALS, DELETE, DIRECTORY, PAGE,
  REVISIT, FIRST_CLASS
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
  int proposal = writer;
  std::function<DeletedTenantPage(std::string, uint32_t)> page;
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
    proposal = state == InitialState::ACTIVE ? writer : 0;
    co_await visit(Op::CREATE);
    bool created = write(Op::CREATE, [this, id, value = proposal] {
      auto& row = bucket.rows[id];
      check(row.registered.has_value(), "manifest before registration");
      bool won = row.revisions.emplace(1, value).second;
      if (won && value) row.note = "same display note";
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
      if (proposal) bucket.claims.push_back(key.tenantId);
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
    write(Op::STOP, [this, id, next] {
      auto& revisions = bucket.rows[id].revisions;
      if (!revisions.emplace(next, 0).second) return false;
      if (bucket.manifest) markTenantDeleting(*bucket.manifest);
      return true;
    });
  }
  kj::Promise<void> deleteNamespaces(std::string id) override {
    co_await visit(Op::NAMESPACES);
    check(!bucket.rows[id].visible(), "namespace cleanup on a live tenant");
    if (!bucket.manifest) co_return;
    auto& m = *bucket.manifest;
    check(m.tenantId == id && m.status == "deleting" && m.hostnames.empty(), "tenant still serving");
    for (auto& [name, worker]: m.workers) {
      for (auto& [className, ns]: worker.namespaces) bucket.purged.push_back(ns.id);
      worker.namespaces.clear();
      if (lose == Op::FIRST_CLASS) coworkerd::failStorage("stopped between namespace deletions");
    }
    for (auto& [name, db]: m.databases) {
      bucket.purged.push_back(db.id);
      if (auto ns = bucket.namespaces.find(db.id); ns != bucket.namespaces.end()) {
        ns->second.marked = true;
        ns->second.data = false;
      }
    }
    m.databases.clear();
    if (after) after(Op::NAMESPACES);
    KJ_REQUIRE(lose != Op::NAMESPACES, "lost namespace reply");
  }
  kj::Promise<void> revisitNamespaces(std::string id) override {
    co_await visit(Op::REVISIT);
    for (auto& [name, ns]: bucket.namespaces) {
      if (ns.tenant != id || (!ns.marked && !ns.data && !ns.uploading)) continue;
      ns.marked = true;
      ns.uploading = ns.data = false;
      bucket.purged.push_back(name);
    }
  }
  kj::Promise<void> removeCredentials(std::string id) override {
    co_await visit(Op::CREDENTIALS);
    if (bucket.manifest) {
      check(bucket.manifest->databases.empty(), "credentials removed before databases");
      for (auto& [name, worker]: bucket.manifest->workers)
        check(worker.namespaces.empty(), "credentials removed before classes");
    }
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
    if (reply == ReadBack::REUSED || reply == ReadBack::SAME) uncertain(kj::mv(result), wait);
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
    storageFailure(createTenant(s, {}, 0), wait, true);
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
    storageFailure(createTenant(s, "t", 0), wait, true);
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

void firstSlot(kj::WaitScope& wait) {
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
      m.databases["db"].id = "n";
      b.namespaces["n"] = {"t", false, true, false};
    } else {
      // After an empty namespace pass there can be no first live revision.
      check(answer.result == Creation::ALREADY_EXISTS && !row.visible() && row.revisions.at(1) == 0,
          "created a live tenant after empty namespace pass");
    }
    deletion.paused = false;
    deletion.resume();
    removing.wait(wait);
    check(row.deleted == 10 && row.registered == 11 && row.clean(), "deletion request timestamp");
    if (creatorFirst) check(b.purged == std::vector<std::string>{"n"} && b.namespaces["n"].marked &&
        !b.namespaces["n"].data, "missed concurrent database");
  }

  for (bool paged: {false, true}) {
    Bucket b;
    auto& row = b.rows["t"];
    // Recovery can see just the permanent facts and a registration with
    // late data. No retained manifest can identify the namespace for it.
    row = {0, 0};
    b.namespaces = {{"data", {"t", false, true, false}}, {"upload", {"t", false, false, true}},
        {"marked", {"t", true, false, false}}, {"empty", {"t", false, false, false}},
        {"other", {"u", false, true, false}}};
    Store restart(b);
    if (paged) sweep(restart, wait);
    else deleteTenant(restart, "t", 22).wait(wait);
    check(b.purged == std::vector<std::string>{"data", "marked", "upload"} && !b.namespaces["data"].data &&
        !b.namespaces["upload"].uploading && !b.namespaces["empty"].marked && b.namespaces["other"].data,
        "lost late namespace or removed an orphan or neighbour");
    b.namespaces["data"].data = true;
    sweep(restart, wait);
    check(!b.namespaces["data"].data && row.clean() && row.deleted == 0, "late namespace data survived");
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
    m.workers["one"].namespaces["class"].id = "class-a";
    m.workers["two"].namespaces["class"].id = "class-b";
    m.databases["database"].id = "db";
    m.databases["copy"].id = "restoring";
    m.databases["copy"].status = "restoring";
    Store original(b);
    original.lose = op;
    fails(deleteTenant(original, "app", 2), wait);
    if (op == Op::FIRST_CLASS) {
      check(row.credentials && !row.deleted && b.purged == std::vector<std::string>{"class-a"} &&
          !m.databases.empty(), "advanced past interrupted namespace deletion");
    }
    check(!row.visible(), "tenant still active after stop");
    if (op != Op::DIRECTORY) check(row.content, "removed directory too soon");
    if (op == Op::NAMESPACES) check(row.credentials && !row.deleted, "credentials before namespace cleanup");
    Store restart(b);
    deleteTenant(restart, "app", 3).wait(wait);
    check(row.registered == 1 && row.deleted == (op == Op::DELETE || op == Op::DIRECTORY ? 2 : 3) && row.clean(),
        "could not resume deletion");
    check(b.purged == std::vector<std::string>{"class-a", "class-b", "restoring", "db"}, "namespace cleanup");
    check(b.claims == std::vector<std::string>{"old", "current"}, "lost claim history");
    check(b.rows["app2"].visible() && b.rows["app2"].credentials && b.rows["app2"].content, "neighbour");
    row.revisions[3] = 9;
    row.credentials = true;
    check(createTenant(restart, "app", 4).wait(wait).result == Creation::DELETED, "late manifest revived tenant");
    deleteTenant(restart, "app", 5).wait(wait);
    check(row.clean(), "retry skipped late keys");
  }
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
    if (successors == 2) uncertain(kj::mv(result), wait);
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
      check(!attempt && row.registered && (row.deleted || row.revisions.at(1) == store.writer),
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
        fails(createTenant(stopped, id, 4), wait);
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
    for (auto& [name, row]: b.rows) {
      state += name;
      state += row.registered.value_or(255);
      state += row.deleted.value_or(255);
      state += row.hint;
      state += row.credentials;
      state += row.content;
      for (auto [revision, owner]: row.revisions) {
        state += revision;
        state += owner;
      }
      state += '/';
    }
    for (size_t i = 0; i < actors.size(); ++i) {
      auto actor = actors[i];
      state += done[i];
      state += actor->drawn;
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
  firstSlot(wait);
  pagedVisits(wait);
  deletion(wait);
  publication(wait);
  maintenance(wait);
  schedules(wait);
}
