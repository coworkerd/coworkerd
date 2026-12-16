#include "namespace-requests.h"
#include "bucket-test-support.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

const Caller owner{false, "a", "key"}, admin{true, {}, {}};

struct Request {
  Rig rig;
  Objects& o = rig.o;
  BucketWriter<Objects> api{o, o.marker, o.local, {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes,
      [this] { return o.writerAllowed; }, [this](Record record) {
    o.events.push_back("stop " + record.namespaceId);
    return kj::Promise<void>(kj::READY_NOW);
  }}};
  kj::WaitScope& wait;

  explicit Request(kj::WaitScope& wait, MemberFeatures::Role role = MemberFeatures::CONTROL_PLANE)
      : rig(role), wait(wait) {
    rig.seed();
    o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
    api.check().wait(wait);
  }

  ApiAnswer remove(std::optional<std::string> worker = {}, std::string name = "db",
      Caller caller = owner, std::string tenant = "a") {
    return deleteTenantNamespace(api, caller, tenant, worker, name, 30).wait(wait);
  }

  ChangeKey receipt(const ApiAnswer& answer, uint64_t revision) {
    check(answer.status == 200 && answer.body.contains(R"("revision":")" + std::to_string(revision) + '"') &&
        !answer.body.contains("tenantIndexRevision"), "missing namespace release revision");
    check(decodeCurrentHint(CurrentHint::TENANT, o.data.at(directory)) == revision, "missing release hint");
    for (auto& [k, v]: o.data) {
      if (!k.starts_with(changesPrefix())) continue;
      auto entry = decodeChange(v);
      if (!entry || entry->revisions != Cursor{{"a", revision}} || !entry->deletedNamespaces.empty()) continue;
      auto position = std::get<ChangeKey>(*parseKey(k));
      if (answer.body.contains(R"("change":{"writer":")" + position.writer +
          R"(","sequence":")" + std::to_string(position.sequence) + R"("})")) return position;
    }
    throw std::runtime_error("answer did not name the published release");
  }
};

void records(kj::WaitScope& wait) {
  Request r(wait);
  auto& o = r.o;
  auto create = [&](std::string name) {
    return createTenantDatabase(r.api, owner, "a", name, 1000).wait(wait);
  };
  auto read = [&](std::optional<std::string> worker = {}, std::optional<std::string> name = {}) {
    return readTenantNamespaces(r.api, owner, "a", worker, name).wait(wait);
  };
  o.events.clear();
  check(readTenantNamespaces(r.api, owner, "b").wait(wait).response.status == 403 &&
      createTenantDatabase(r.api, admin, "default", "x", 10).wait(wait).status == 403 &&
      create("BAD").status == 400 && o.events.empty(), "read outside tenant scope");
  check(read().response.body.contains(db) && read("worker").response.body.contains(cls) &&
      read("worker", "class").activeId == cls && read({}, "db").activeId == db &&
      read({}, "missing").response.status == 404, "lost a scoped record");
  auto made = create("books");
  auto first = r.receipt(made, 2);
  auto database = o.revision(2).databases.at("books");
  auto registered = key(NamespaceKey{database.id, false});
  auto record = decodeNamespaceRegistration(o.data.at(registered));
  check(made.body.contains(database.id) && database.createdRevision == 2 &&
      database.shards == 1024 && record && record->kind == Record::DATABASE && record->tenantId == "a" &&
      read({}, "books").activeId == database.id, "response did not use the installed registration");
  auto again = create("books");
  check(again.body.contains(database.id) && !again.body.contains(first.writer + R"(","sequence":")" +
      std::to_string(first.sequence) + '"') && !o.data.contains(key(ManifestKey{"a", 3})) &&
      o.count("write " + registered) == 1, "database retry replaced the original or reused the notice");
  auto closing = o.revision(2);
  closing.revision = 3;
  closing.quotas.durableObjectNamespaces = 3;
  closing.databases.at("books").status = "deleting";
  o.seed(closing);
  check(create("books").status == 409 && create("more").code == "QUOTA_EXCEEDED" &&
      !read({}, "books").activeId && !o.data.contains(key(ManifestKey{"a", 4})), "released a deleting database");
  auto foreign = *record;
  foreign.namespaceId = db;
  foreign.tenantId = "b";
  o.add(foreign);
  auto invalid = read({}, "db");
  check(invalid.response.status == 503 && !invalid.activeId, "accepted a foreign registration");
  foreign.tenantId = "a";
  foreign.kind = Record::CLASS;
  o.add(foreign);
  auto wrong = read({}, "db");
  check(wrong.response.status == 503 && !wrong.activeId, "accepted a class as a database");
  o.data[key(NamespaceKey{cls, true})] = encodeDeletion(NamespaceDeletion{cls, 1000});
  auto marked = read("worker", "class");
  check(marked.response.status == 503 && !marked.activeId, "returned an active class after deletion");
}

void restoreProgress(kj::WaitScope& wait) {
  Request r(wait);
  auto& o = r.o;
  auto read = [&](std::string operation = restoreIntent.operationId) {
    return readRestoreProgress(r.api, owner, "a", operation).wait(wait);
  };
  o.events.clear();
  check(read("short").status == 400 &&
      readRestoreProgress(r.api, owner, "b", restoreIntent.operationId).wait(wait).status == 403 &&
      o.events.empty(), "read restore outside tenant scope");
  check(read().body == R"({"known":false})", "ordinary database matched an operation");

  auto head = o.revision(1);
  auto& target = head.databases.at("db");
  head.revision = 2;
  target.status = "restoring";
  target.restore = restoreIntent;
  o.seed(head);
  RestoreTarget expected{"db", target.id, restoreIntent};
  auto completion = [&] {
    return readRestoreProgress(r.api, owner, "a", restoreIntent.operationId, &expected).wait(wait);
  };
  check(completion().status == 503, "answered a copy with only a reservation");
  auto pending = read();
  check(pending.status == 200 && pending.body.contains(R"("phase":"started")") && !pending.body.contains("change") &&
      pending.body.contains(R"("database":"db")") && pending.body.contains(db) &&
      readTenantNamespaces(r.api, owner, "a", {}, "db").wait(wait).response.status == 404,
      "missing reservation or served a restoring database");

  // No source registration or data remains. The destination's own first
  // file time is different from the source time and must not replace it.
  head.revision = 3;
  target.status = "active";
  target.restoreReceipt = std::exchange(target.restore, std::nullopt);
  target.restoredAtUnixMs = 250;
  o.seed(head);
  auto complete = read();
  r.receipt(complete, 3);
  expected.id = other;
  check(completion().status == 409, "a different destination completed this restore");
  check(!o.data.contains(key(ManifestKey{"a", 4})), "progress rewrote the restored database");
  auto bookmark = "cwk2_" + other + ".2.9223372036854775825." + db;
  check(complete.status == 200 && complete.body.contains(R"("phase":"completed")") &&
      complete.body.contains(restoreIntent.operationId) && complete.body.contains(R"("revision":"2")") &&
      complete.body.contains(bookmark) && pending.body.contains(bookmark) && !complete.body.contains("writtenAtUnixMs") &&
      read("restore-00000001").body == R"({"known":false})", "lost the exact source point or operation id");
  o.data.erase(key(NamespaceKey{db, false}));
  check(read().status == 503, "confirmed an unregistered destination");
  o.add(database);
  head.revision = 4;
  target.status = "deleting";
  target.restoreReceipt.reset();
  target.restoredAtUnixMs.reset();
  o.seed(head);
  check(read().body == R"({"known":false})", "served a released restore receipt");
}

void scope(kj::WaitScope& wait) {
  Request r(wait);
  auto& o = r.o;
  auto before = o.data;
  auto reads = o.events.size();
  check(r.remove({}, "db", owner, "b").status == 403 && r.remove({}, "db", admin, "default").status == 403 &&
      r.remove("worker", "class", admin, "default").status == 403, "unauthorized deletion");
  check(r.remove({}, "db", admin, "a-").status == 400 && r.remove({}, "BAD").status == 400 &&
      r.remove("", "db").status == 400 && r.remove("worker", "bad-class").status == 400 &&
      o.events.size() == reads, "touched storage before validation");
  Request tool(wait, MemberFeatures::TOOL);
  check(tool.remove().status == 403, "accepted a tool as the API");
  check(r.remove({}, "db", admin, "b").code == "TENANT_NOT_FOUND" && r.remove({}, "absent").status == 404 &&
      r.remove("missing", "class").status == 404 && r.remove("worker", "db").status == 404 &&
      o.data == before, "wrong missing target or changed storage");
  auto closing = o.revision(1);
  closing.status = "deleting";
  closing.revision = 2;
  o.seed(closing);
  check(r.remove().status == 409 && !o.data.contains(mark), "accepted a closing tenant");
}

void release(kj::WaitScope& wait) {
  Request r(wait);
  auto& o = r.o;
  auto removed = r.remove("worker", "class", admin);
  auto first = r.receipt(removed, 3);
  check(removed.body.contains(R"("worker":"worker","namespace":{"name":"class","namespaceId":")" + cls + '"') &&
      removed.body.contains(R"("status":"deleting","shards":1024,"createdRevision":"1")") &&
      o.revision(2).workers.at("worker").namespaces.at("class").status == "deleting" &&
      o.revision(3).workers.at("worker").namespaces.empty() && o.count("stop " + cls) == 1 &&
      o.data.contains(prefix + "data") && !o.uploads.empty(), "class deletion crossed the database boundary");
  auto next = r.remove();
  check(r.receipt(next, 5) != first && next.body.contains(R"("database":{"name":"db","namespaceId":")" + db + '"') &&
      !next.body.contains("worker") && o.revision(4).databases.at("db").status == "deleting" &&
      o.revision(5).databases.empty() && !o.data.contains(prefix + "data") && o.uploads.empty() &&
      o.count("stop " + db) == 1 && r.remove().status == 404, "database release or stream reuse");
}

void interrupted(kj::WaitScope& wait) {
  for (bool missing: {false, true}) {
    Request r(wait);
    if (missing) r.o.data.erase(reg);
    else r.o.add({db, "b", Record::DATABASE, 1024, 5});
    auto before = r.o.data;
    check(r.remove().status == 503 && r.o.data == before && r.o.count("get " + reg) == 1 &&
        !r.o.count("get " + mark), "continued past a missing or foreign registration");
  }
  for (bool abort: {false, true}) {
    Request r(wait);
    auto& o = r.o;
    o.failAbort = abort;
    o.failDelete = !abort;
    auto answer = r.remove();
    check(answer.status == 503 && !answer.body.contains("change") && o.data.contains(mark) &&
        o.data.contains(prefix + "data") && !o.data.contains(key(ManifestKey{"a", 3})),
        "released before uploads and data were gone");
    o.failAbort = o.failDelete = false;
    r.receipt(r.remove(), 3);
    check(o.uploads.empty() && !o.data.contains(prefix + "data"), "incomplete purge retry");
  }
  for (bool hint: {false, true}) {
    Request r(wait);
    auto release = key(ManifestKey{"a", 3});
    if (hint) r.o.failHint = 3;
    else r.o.beforeCreate = [&](auto k) {
      if (k.starts_with(changesPrefix()) && r.o.data.contains(release)) failStorage("unpublished release");
    };
    auto answer = r.remove();
    check(answer.status == 503 && answer.code == "DEPLOYMENT_OUTCOME_UNKNOWN" &&
        answer.body.contains(R"("attemptedRevision":"3")") && !answer.body.contains("change") &&
        r.o.count("write " + release) == 1, "interrupted release publication answered or replayed");
  }
}

void reuse(kj::WaitScope& wait) {
  Request r(wait);
  auto& o = r.o;
  // Another writer finishes the purge and releases the name while this
  // request is waiting for the original id's registration. Its subsequent
  // create has lost the hint and change. Repair that verified winner.
  bool replaced = false;
  o.beforeRead = [&](auto k) {
    if (k != reg || std::exchange(replaced, true)) return;
    auto head = o.revision(1);
    head.databases.at("db").status = "deleting";
    head.revision = 2;
    o.seed(head);
    o.data[mark] = encodeDeletion(NamespaceDeletion{db, 20});
    o.data.erase(prefix + "data");
    o.uploads.clear();
    head.databases.clear();
    head.revision = 3;
    o.seed(head);
    o.add({other, "a", Record::DATABASE, 1024, 29});
    head.databases["db"] = {{other, 4, "active", 1024}, {}};
    head.revision = 4;
    o.seed(head);
    o.data[dataPrefix(other) + "data"] = "new";
  };
  auto answer = r.remove();
  auto position = r.receipt(answer, 4);
  check(replaced && position.writer != o.revision(4).writer && answer.body.contains(db) &&
      !answer.body.contains(other) && !o.data.contains(key(NamespaceKey{other, true})) &&
      !o.data.contains(key(ManifestKey{"a", 5})) && o.data.contains(dataPrefix(other) + "data") &&
      !o.count("stop " + other) && o.count("stop " + db) == 1, "followed a reused name or inferred the position");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  records(wait);
  restoreProgress(wait);
  scope(wait);
  release(wait);
  interrupted(wait);
  reuse(wait);
  return 0;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
}
