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
  try {
    encodeDeletion(TenantDeletion{"a/b", 0});
    throw std::runtime_error("encoded invalid tenant");
  } catch (const std::invalid_argument&) {}
}

// Each positive writer number stands for different proposal bytes, even
// when the note is identical. A deleting revision uses writer zero.
struct Row {
  uint64_t registered = 0, deleted = 0;
  std::map<uint64_t, int> revisions;
  bool credentials = false, content = false, hint = false;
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
};

enum class Op: char {
  RESERVE, REGISTERED, MARK, LIST, CREATE, READ, PUBLISH, STOP, NAMESPACES, CREDENTIALS, DELETE, DIRECTORY, PAGE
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
  std::function<DeletedTenantPage(std::string, uint32_t)> page;
  bool paused = false;
  kj::Own<kj::PromiseFulfiller<void>> pending;
  std::string observations;
  explicit Store(Bucket& bucket, int writer = 1): bucket(bucket), writer(writer) {}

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
    bool inserted = write(Op::RESERVE, [this, r] {
      auto& time = bucket.rows[r.tenantId].registered;
      if (time) return false;
      time = r.createdUnixMs;
      return true;
    });
    observations += inserted;
    co_return inserted;
  }
  kj::Promise<bool> registered(std::string id) override {
    co_await visit(Op::REGISTERED);
    co_return bucket.rows[id].registered != 0;
  }
  kj::Promise<bool> deleted(std::string id) override {
    co_await visit(Op::MARK);
    co_return bucket.rows[id].deleted != 0;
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
  kj::Promise<bool> initialManifest(std::string id) override {
    co_await visit(Op::CREATE);
    bool created = write(Op::CREATE, [this, id] {
      auto& row = bucket.rows[id];
      check(row.registered, "manifest before registration");
      return row.revisions.emplace(1, writer).second;
    });
    observations += created;
    co_return created;
  }
  kj::Promise<std::optional<bool>> readInitialManifest(std::string id) override {
    co_await visit(Op::READ);
    auto& revisions = bucket.rows[id].revisions;
    if (!revisions.contains(1)) co_return std::nullopt;
    co_return revisions.at(1) == writer;
  }
  kj::Promise<void> publish(ManifestKey key) override {
    co_await visit(Op::PUBLISH);
    write(Op::PUBLISH, [this, key] {
      bucket.claims.push_back(key.tenantId);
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
    if (!bucket.manifest) co_return;
    auto& m = *bucket.manifest;
    check(m.tenantId == id && m.status == "deleting" && m.hostnames.empty(), "tenant still serving");
    for (auto& [name, worker]: m.workers) {
      for (auto& [className, ns]: worker.namespaces) bucket.purged.push_back(ns.id);
      worker.namespaces.clear();
    }
    for (auto& [name, db]: m.databases) bucket.purged.push_back(db.id);
    m.databases.clear();
    if (after) after(Op::NAMESPACES);
    KJ_REQUIRE(lose != Op::NAMESPACES, "lost namespace reply");
  }
  kj::Promise<void> removeCredentials(std::string id) override {
    co_await visit(Op::CREDENTIALS);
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
      check(row.deleted, "directory removed before mark");
      row.revisions.clear();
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
  check(createTenant(other, "half", 19).wait(wait).result == Creation::DELETED, "deleted incomplete id");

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
  for (bool pruned: {false, true}) {
    Bucket facts;
    Store request(facts);
    request.lose = Op::CREATE;
    request.before = [&](Op op) {
      if (op == Op::CREATE) facts.rows["t"].revisions[1] = 2;
      if (op == Op::READ && pruned) facts.rows["t"].revisions = {{1, 3}, {4, 2}, {5, 2}};
    };
    auto result = createTenant(request, "t", 1);
    if (pruned) fails(kj::mv(result), wait);
    else check(result.wait(wait).result == Creation::ALREADY_EXISTS, "adopted competing bytes");
    check(facts.changes == 0, "published a different writer's proposal");
  }
}

void deletion(kj::WaitScope& wait) {
  for (auto op: {Op::STOP, Op::NAMESPACES, Op::CREDENTIALS, Op::DELETE, Op::DIRECTORY}) {
    Bucket b;
    auto& row = b.rows["app"];
    row = {1, 0, {{1, 1}}, true, true, true};
    b.rows["app2"] = row;
    b.claims = {"old", "current"};
    auto& m = b.manifest.emplace();
    m.tenantId = "app";
    m.hostnames["example.test"] = {};
    m.workers["one"].namespaces["class"].id = "class-a";
    m.workers["two"].namespaces["class"].id = "class-b";
    m.databases["database"].id = "db";
    m.databases["copy"].id = "restoring";
    m.databases["copy"].status = "restoring";
    Store original(b);
    original.lose = op;
    fails(deleteTenant(original, "app", 2), wait);
    check(!row.visible(), "tenant still active after stop");
    if (op != Op::DIRECTORY) check(row.content, "removed directory too soon");
    Store restart(b);
    deleteTenant(restart, "app", 3).wait(wait);
    check(row.registered == 1 && row.deleted == (op >= Op::DELETE ? 2 : 3) && row.clean(),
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
  for (int successors: {0, 1, 2}) {
    Bucket b;
    Store a(b);
    auto& row = b.rows["app"];
    row = {1, 0, {{2, 1}}};
    for (int i = 0; i < successors; ++i) row.revisions[3 + i] = 2;
    auto result = publishTenantRevision(a, {"app", 2});
    if (successors == 2) fails(kj::mv(result), wait);
    else check(result.wait(wait), "rejected retained revision");
    check(b.changes == (successors < 2) && row.hint == (successors < 2), "published uncertain revision");
  }
  for (bool beforeListing: {true, false}) {
    Bucket b;
    Store a(b), other(b, 2);
    auto& row = b.rows["app"];
    row = {1, 0, {{1, 1}, {2, 2}}};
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
}

void maintenance(kj::WaitScope& wait) {
  Bucket b;
  Store a(b), other(b, 2);
  auto& row = b.rows["app"];
  row = {1, 0, {{1, 1}, {2, 1}}, true, true};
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
  b.rows["app2"] = {1, 0, {{1, 2}}, true};
  Store restart(b);
  sweep(restart, wait);
  check(row.registered == 1 && row.deleted == 3 && row.clean() && b.rows["a"].clean() && b.rows["z"].clean() &&
      b.rows["app2"].credentials && b.rows["app2"].visible() == 2, "paged late cleanup");
  check(b.claims.size() == 1, "purge deleted a claim");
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

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  records();
  creation(wait);
  deletion(wait);
  publication(wait);
  maintenance(wait);
}
