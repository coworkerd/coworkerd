#include "bucket-restore.h"
#include "bucket-maintenance.h"
#include "bucket-test-support.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using namespace coworkerd::state;

std::string rev(uint64_t n) { return key(ManifestKey{"a", n}); }

// Resume a complete target under a fresh grant. Each call has its own
// destination and recorded source point, including during overlapping calls.
struct Complete final: data::RestoreCopy {
  data::RestoreImage image;
  data::Bookmark point;
  data::Database target;
  std::string bytes;
  uint64_t grants = 0;
  int64_t time;

  explicit Complete(uint64_t through, int64_t time)
      : image{512, 1, through, (uint64_t{1} << 63) | through}, bytes(512, char(through)), time(time) {
    data::RestoreImageDigest digest;
    digest.begin(512, 1);
    digest.page(1, bytes);
    point = {{{db, databaseRootId(db)}, 0}, through, image.checksum, digest.finish()};
  }
  kj::Promise<Grant> fence(const data::Database& destination) override {
    check(target == destination, "another copy's destination");
    co_return ++grants;
  }
  kj::Promise<Progress> progress(const data::Database& destination) override {
    check(target == destination, "wrong target progress");
    co_return Progress{image, 2, true, time};
  }
  kj::Promise<void> readTarget(const data::Database& destination, uint32_t past,
      data::RestorePages& pages) override {
    check(target == destination && past == UINT32_MAX, "wrong target verification");
    co_await pages.begin(image);
    co_await pages.page(1, bytes);
  }
  kj::Promise<bool> readSource(const data::Bookmark&, data::RestorePages&) override { KJ_UNREACHABLE; }
  kj::Promise<bool> stage(const data::Database&, Grant, const data::RestoreImage&, uint32_t,
      std::string_view) override { KJ_UNREACHABLE; }
  kj::Promise<bool> finish(const data::Database&, Grant, const data::RestoreImage&,
      std::function<int64_t()>) override { KJ_UNREACHABLE; }
};

void sweepSource(kj::WaitScope& wait, Rig& r, const data::RestoreCall& call, Complete& copy) {
  struct Reports {
    void reportMissing(std::string, std::string, std::string, CodeKey) { KJ_UNREACHABLE; }
    void reportDeleted(std::string, std::string) { KJ_UNREACHABLE; }
    void reportUnreferenced(CodeKey, uint64_t) { KJ_UNREACHABLE; }
  } reports;
  BucketMaintenance maintenance(r.names, reports, 500);
  auto& o = r.o;
  auto sweep = [&] {
    std::string cursor;
    do {
      cursor = maintenance.jobs.sweep("a", cursor, 100).wait(wait);
    } while (!cursor.empty());
  };

  // The source is now unmapped and empty. Its old mapping and the last
  // outstanding reservation still protect it until pruning.
  auto head = o.revision(5);
  head.databases.erase("db");
  o.data.erase(prefix + "data");
  o.uploads.clear();
  o.date = 101000;
  head.revision = 6;
  o.seed(head);
  sweep();
  head.revision = 7;
  o.seed(head);
  sweep();
  check(o.data.contains(reg) && !o.data.contains(mark) && maintenance.retainedReferences(db).wait(wait),
      "swept a retained source");
  maintenance.jobs.prune("a", 2).wait(wait);
  check(!o.data.contains(rev(4)) && !o.data.contains(rev(5)) && !maintenance.retainedReferences(db).wait(wait),
      "receipt kept the source live");

  auto retry = [&] {
    o.events.clear();
    BucketRestore service(r.names.tenants, r.names, {});
    check(data::restore(service, copy, service, r.names, call, {}).wait(wait) == copy.target &&
        copy.grants == 2 && !o.data.contains(rev(8)), "receipt did not return the original destination");
    for (const auto& name: {reg, mark})
      check(!o.count("get " + name) && !o.count("head " + name), "receipt looked up the source namespace");
    check(!o.count("list " + prefix), "receipt searched source data");
  };
  retry();
  sweep();
  check(o.data.contains(reg) && o.data.contains(mark), "receipt blocked the orphan mark");
  retry();
  r.registry.sweepNamespaceMarks(10, 20, 30).wait(wait);
  check(!o.data.contains(reg) && !o.data.contains(mark), "source did not retire");
  retry();
}

void copies(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  Complete one(3, 251), two(4, 369);
  data::RestoreCall x{"a", "copy", "Restore-00000001", one.point.database, int64_t(113)};
  data::RestoreCall y{"a", "other", "Restore-00000002", two.point.database, two.point};
  unsigned selected = 0;
  BucketRestore service(r.names.tenants, r.names,
      [&](data::Database source, RestorePoint requested) -> kj::Promise<std::optional<data::RestoreRequest>> {
    check(source == x.source && (requested == x.requested || requested == y.requested), "wrong selection");
    ++selected;
    co_return data::RestoreRequest{db, requested, requested == x.requested ? one.point : two.point};
  });
  one.target = service.reserve(x).wait(wait).target;
  two.target = service.reserve(y).wait(wait).target;
  auto before = r.o.revision(3);
  auto first = data::restore(service, one, service, r.names, x, {});
  auto second = data::restore(service, two, service, r.names, y, {});
  check(first.wait(wait) == one.target && second.wait(wait) == two.target &&
      one.target != two.target && one.grants == 2 && two.grants == 2, "overlapping restore calls");
  auto activated = r.o.revision(5);
  auto verify = [&](const auto& call, const Complete& copy) {
    auto& entry = activated.databases.at(call.name);
    check(entry.id == copy.target.object.namespaceId && entry.status == "active" &&
        !entry.restore && entry.restoreReceipt == before.databases.at(call.name).restore &&
        entry.restoredAtUnixMs == uint64_t(copy.time), "wrong activation receipt");
  };
  verify(x, one);
  verify(y, two);
  check(selected == 2 && r.o.changes.size() == 4, "selection or notice repeated");

  // A restart after pruning has only the surviving receipt and a stale
  // hint. Republish that revision without selecting history or copying.
  Rig restart;
  restart.o.data = r.o.data;
  for (unsigned i = 1; i < 5; ++i) restart.o.data.erase(rev(i));
  restart.o.data[directory] = encodeCurrentHint(CurrentHint::TENANT, 3);
  BucketRestore again(restart.names.tenants, restart.names, {});
  check(data::restore(again, one, again, restart.names, x, {}).wait(wait) == one.target &&
      one.grants == 2 && !restart.o.data.contains(rev(6)) &&
      restart.o.data.at(directory) == encodeCurrentHint(CurrentHint::TENANT, 5) &&
      restart.o.changes.at(key(ChangeKey{writer, 1})).revisions.at("a") == 5, "unpublished surviving receipt");
  sweepSource(wait, r, x, one);
}

void seed(Rig& r) {
  r.seed();
  auto m = r.o.revision(1);
  auto& entry = m.databases.at("db");
  entry.status = "restoring";
  entry.restore = restoreIntent;
  r.o.seed(m);
}

void conditional(kj::WaitScope& wait) {
  Rig r;
  seed(r);
  BucketRestore service(r.names.tenants, r.names, {});
  auto activate = [&](int64_t time) { return service.activate("a", "db", db, restoreIntent, time); };
  activate(0).wait(wait);
  activate(-1).wait(wait);
  auto different = restoreIntent;
  ++different.resolved.through;
  service.activate("a", "db", db, different, 200).wait(wait);
  service.activate("a", "db", cls, restoreIntent, 200).wait(wait);
  service.activate("a", "other", db, restoreIntent, 200).wait(wait);
  check(!r.o.data.contains(rev(2)) && r.o.changes.empty(), "unverified activation");

  // The latest read matched, but a concurrent deletion wins the PUT.
  r.o.beforeCreate = [&](auto k) {
    if (k != rev(2)) return;
    auto next = r.o.revision(1);
    next.revision = 2;
    next.databases.at("db").status = "deleting";
    next.databases.at("db").restore.reset();
    r.o.seed(next);
  };
  activate(250).wait(wait);
  check(r.o.count("write " + rev(2)) == 1 && !r.o.data.contains(rev(3)) &&
      r.o.revision(2).databases.at("db").status == "deleting" && r.o.changes.empty(),
      "activation replaced deletion");
  r.o.data[dead] = encodeDeletion(TenantDeletion{"a", 7});
  failed(wait, service.live("a"));

  Rig closing;
  seed(closing);
  auto head = closing.o.revision(1);
  markTenantDeleting(head);
  closing.o.seed(head);
  BucketRestore closed(closing.names.tenants, closing.names, {});
  closed.activate("a", "db", db, restoreIntent, 250).wait(wait);
  check(closing.o.changes.empty() && !closing.o.data.contains(rev(2)), "activated under tenant deletion");
}

void uncertain(kj::WaitScope& wait) {
  Rig r;
  seed(r);
  BucketRestore service(r.names.tenants, r.names, {});
  auto call = [&](int64_t time) { return service.activate("a", "db", db, restoreIntent, time); };
  r.o.beforeCreate = [&](auto k) {
    if (k != rev(2)) return;
    auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("missing activation reply"));
    markWriteOutcomeUnknown(error);
    kj::throwFatalException(kj::mv(error));
  };
  check(isWriteOutcomeUnknown(failed(wait, call(250))), "activation loss treated as rejection");
  r.o.beforeCreate = {};
  call(0).wait(wait);
  check(!r.o.data.contains(rev(2)) && r.o.changes.empty(), "receipt check reused old verification");
  failed(wait, call(251));
  check(!r.o.data.contains(rev(2)) && r.o.changes.empty(), "retry changed the verified time");
  call(250).wait(wait);
  check(r.o.revision(2).databases.at("db").restoredAtUnixMs == 250 && r.o.changes.size() == 1,
      "verified retry did not resolve activation");
}

void publication(kj::WaitScope& wait) {
  Rig r;
  seed(r);
  auto m = r.o.revision(1);
  auto intent = restoreIntent;
  intent.operationId = "Restore-00000002";
  const std::string target(64, 'e');
  m.databases["second"] = {{target, 1, "restoring", 1024}, intent};
  r.o.add({target, "a", Record::DATABASE, 1024, 6});
  r.o.seed(m);
  BucketRestore a(r.names.tenants, r.names, {});
  auto first = [&](int64_t time) { return a.activate("a", "db", db, restoreIntent, time); };
  r.o.failHint = 2;
  failed(wait, first(250));
  check(r.o.revision(2).databases.at("db").restoredAtUnixMs == 250 && r.o.changes.empty(),
      "activation did not wait for publication");
  {
    BucketRestore b(r.names.tenants, r.names, {});
    r.o.failHint = 3;
    failed(wait, b.activate("a", "second", target, intent, 300));
  }
  r.o.failHint = 0;
  r.o.writerAllowed = false;
  failed(wait, a.activate("a", "second", target, intent, 0));
  r.o.writerAllowed = true;
  auto different = intent;
  different.resolved.imageSha256 = cls;
  a.activate("a", "second", target, different, 0).wait(wait);
  check(r.o.changes.empty(), "published another receipt");
  a.activate("a", "second", target, intent, 0).wait(wait);
  first(0).wait(wait);
  check(r.o.changes.size() == 2 && r.o.changes.at(key(ChangeKey{writer, 1})).revisions.at("a") == 3 &&
      r.o.changes.at(key(ChangeKey{writer, 2})).revisions.at("a") == 2 &&
      r.o.data.at(directory) == encodeCurrentHint(CurrentHint::TENANT, 3) &&
      !r.o.data.contains(rev(4)), "one restore consumed another binding's publication");
}

struct Notices final: ChangeStore {
  kj::Promise<void>* hold = nullptr;
  std::vector<ChangeKey> attempts;
  bool unavailable = false;
  std::optional<Change> saved;
  kj::Promise<bool> createOnce(ChangeKey at, Change change) override {
    attempts.push_back(at);
    if (hold) co_await kj::mv(*std::exchange(hold, nullptr));
    if (saved) co_return false;
    saved = std::move(change);
    if (unavailable) {
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost notice"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return true;
  }
  kj::Promise<std::optional<Change>> read(ChangeKey) override {
    if (unavailable) failStorage("lost read-back");
    co_return saved;
  }
  kj::Promise<Cursor> heads() override { KJ_UNREACHABLE; }
  kj::Promise<Cursor> firstKept() override { KJ_UNREACHABLE; }
};

void concurrent(kj::WaitScope& wait) {
  for (bool restart: {false, true}) {
    Rig r;
    seed(r);
    if (restart) {
      BucketRestore prior(r.names.tenants, r.names, {});
      r.o.failHint = 2;
      failed(wait, prior.activate("a", "db", db, restoreIntent, 250));
      r.o.failHint = 0;
    }
    Notices notices;
    TenantStore store(r.storage, r.names, r.claims, notices, {writer, 1}, {}, r.graph);
    BucketRestore service(store, r.names, {});
    auto call = [&](int64_t time) { return service.activate("a", "db", db, restoreIntent, time); };
    auto gate = kj::newPromiseAndFulfiller<void>();
    notices.hold = &gate.promise;
    notices.unavailable = true;
    auto first = call(restart ? 0 : 250);
    check(!first.poll(wait) && notices.attempts.size() == 1, "publication gate missed");
    auto readCount = r.o.events.size();
    auto second = call(0);
    check(!second.poll(wait) && notices.attempts.size() == 1 && r.o.events.size() == readCount,
        "independent publication for one binding");
    if (!restart) {
      auto conflict = call(251);
      check(conflict.poll(wait), "joined publication for a different first file");
      failed(wait, kj::mv(conflict));
    }
    gate.fulfiller->fulfill();
    failed(wait, kj::mv(first));
    failed(wait, kj::mv(second));
    auto newer = r.o.revision(2);
    newer.revision = 3;
    r.o.seed(newer);
    notices.unavailable = false;
    call(0).wait(wait);
    check(notices.attempts == std::vector<ChangeKey>{{writer, 1}, {writer, 1}} &&
        notices.saved->revisions.at("a") == 2 && r.o.count("write " + rev(2)) == 1,
        "retry changed activation bytes or position");
  }

  Rig r;
  seed(r);
  BucketRestore service(r.names.tenants, r.names, {});
  auto checkOnly = service.activate("a", "db", db, restoreIntent, 0);
  auto verified = service.activate("a", "db", db, restoreIntent, 250);
  checkOnly.wait(wait);
  verified.wait(wait);
  check(r.o.changes.size() == 1 && r.o.revision(2).databases.at("db").restoredAtUnixMs == 250,
      "verified call lost behind receipt check");
}

void late(kj::WaitScope& wait) {
  for (bool abandoned: {false, true}) {
    Rig r;
    seed(r);
    BucketRestore service(r.names.tenants, r.names, {});
    r.o.afterCreate = [&](const auto& k) {
      if (k != rev(2)) return;
      auto next = r.o.revision(2);
      if (abandoned) {
        auto& entry = next.databases.at("db");
        entry.status = "deleting";
        entry.restoreReceipt.reset();
        entry.restoredAtUnixMs.reset();
      }
      for (auto revision: {3, 4}) {
        next.revision = revision;
        r.o.seed(next);
      }
      r.o.data.erase(k);
    };
    auto request = service.activate("a", "db", db, restoreIntent, 250);
    if (abandoned) {
      auto error = failed(wait, kj::mv(request));
      auto attempted = tenantWriteAttempt(error);
      check(attempted && attempted->tenantId == "a" && attempted->revision == 2,
          "lost late restore revision");
      check(isWriteOutcomeUnknown(error) && isWriteConflict(error) && r.o.changes.empty(),
          "late abandoned restore published");
    } else {
      request.wait(wait);
      check(r.o.changes.size() == 1 && r.o.changes.at(key(ChangeKey{writer, 1})).revisions.at("a") == 4,
          "published late revision instead of live receipt");
    }
    check(r.o.count("head " + rev(4)) && !r.o.data.contains(rev(5)), "late activation repeated an edit");
  }
}

}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  copies(wait);
  conditional(wait);
  uncertain(wait);
  publication(wait);
  concurrent(wait);
  late(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
