#include "deployment-write.h"
#include "bucket-test-support.h"
#include "state/deployment-status.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using namespace coworkerd::state;

std::string rev(uint64_t n) { return key(ManifestKey{"a", n}); }
Revision update(const Manifest& base) { return Revision{base}; }

void receipt(const kj::Exception& error, uint64_t revision = 2) {
  auto attempt = tenantWriteAttempt(error);
  check(isWriteOutcomeUnknown(error) && attempt && attempt->tenantId == "a" && attempt->revision == revision,
      "uncertain write lost the attempted revision");
}

void positions(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  unsigned edits = 0;
  auto write = r.registry.beginDeployment("a", [&](const Manifest& base) {
    ++edits;
    return update(base);
  });
  o.failPublication = 2;
  auto hintError = failed(wait, write.publish());
  receipt(hintError);
  check(isStorageFailure(hintError), "lost hint storage error");
  check(o.data.contains(rev(2)) && o.changes.empty(), "announced without hint");
  o.failPublication = 0;
  o.loseRevision = true;
  receipt(failed(wait, write.publish()));
  auto notice = key(ChangeKey{writer, 1});
  check(o.changes.size() == 1 && o.changes.at(notice).revisions.at("a") == 2,
      "wrong notice after interrupted hint");
  auto done = write.publish().wait(wait);
  check(edits == 1 && o.changes.size() == 1 && o.count("write " + rev(2)) == 1 &&
      done.manifest == o.revision(2) && done.change && key(*done.change) == notice &&
      done.changeJson() == R"({"writer":"dddddddddddddddd","sequence":"1"})", "lost publication identity");
  auto reads = o.events.size();
  failed(wait, write.publish());
  check(o.events.size() == reads, "resumed completed publication");

  auto noop = r.registry.beginDeployment("a", [](const Manifest&) -> std::optional<Revision> {
    return std::nullopt;
  });
  auto same = noop.publish().wait(wait);
  check(!same.change && same.changeJson() == "null" && same.manifest == done.manifest &&
      o.changes.size() == 1, "unchanged edit invented a position");
  auto next = r.registry.beginDeployment("a", update);
  auto later = next.publish().wait(wait);
  check(later.manifest.revision == 3 && later.change && later.change->writer == writer &&
      later.change->sequence == 2 && o.changes.at(key(*later.change)).revisions.at("a") == 3,
      "reused position or substituted revision");

  for (auto bad: {ChangeKey{writer, 0}, ChangeKey{"bad\"", 1}}) {
    try {
      PublishedTenant{done.manifest, bad}.changeJson();
      check(false, "invalid position serialized");
    } catch (const std::invalid_argument&) {}
  }
  auto high = catalog::deploymentQuery("writer=" + notices + "&sequence=9999999999");
  check(high && PublishedTenant{done.manifest, high}.changeJson() ==
      R"({"writer":"eeeeeeeeeeeeeeee","sequence":"9999999999"})", "lossy decimal position");
  check(!catalog::deploymentQuery("writer=" + notices + "&sequence=10000000000"), "oversized position");
}

void suspended(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  auto gate = kj::newPromiseAndFulfiller<void>();
  o.publishing = &gate.promise;
  auto write = r.registry.beginDeployment("a", update);
  auto task = write.publish();
  check(!task.poll(wait) && !o.publishing && o.changes.size() == 1, "acknowledged before notice reply");
  auto reads = o.events.size();
  failed(wait, write.publish());
  check(o.events.size() == reads, "concurrent publication");
  gate.fulfiller->fulfill();
  auto done = task.wait(wait);
  check(done.change && done.change->sequence == 1 && done.manifest.revision == 2, "lost held publication");
}

void deniedCreate(kj::WaitScope& wait) {
  for (bool uncertainFirst: {false, true}) {
    Rig r;
    r.seed();
    auto& o = r.o;
    unsigned edits = 0;
    auto write = r.registry.beginDeployment("a", [&](const Manifest& base) {
      ++edits;
      return update(base);
    });
    bool lost = uncertainFirst;
    o.beforeCreate = [&](auto k) {
      if (k != rev(2)) return;
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("manifest create failed"));
      if (std::exchange(lost, false)) markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    };
    if (uncertainFirst) receipt(failed(wait, write.publish()));
    auto refused = failed(wait, write.publish());
    check(isStorageFailure(refused) && !o.data.contains(rev(2)) && o.changes.empty() && edits == 1,
        "a refused create published or recomputed");
    if (uncertainFirst) receipt(refused);
    else check(!isWriteOutcomeUnknown(refused) && !tenantWriteAttempt(refused) && !o.count("get " + rev(2)),
        "first refusal invented an uncertain revision");
    o.beforeCreate = {};
    auto done = write.publish().wait(wait);
    check(done.change && done.manifest.revision == 2 && edits == (uncertainFirst ? 1 : 2),
        "resumed a refused proposal or replaced an uncertain one");
  }
}

void uncertain(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  std::string bytes;
  o.afterCreate = [&](auto k) {
    if (k != rev(2)) return;
    bytes = o.data.at(k);
    o.data.erase(k);
    auto e = storageFailure(kj::Exception::Type::FAILED, kj::str("lost revision reply"));
    markWriteOutcomeUnknown(e);
    kj::throwFatalException(kj::mv(e));
  };
  unsigned edits = 0;
  auto write = r.registry.beginDeployment("a", [&](const Manifest& base) {
    ++edits;
    return update(base);
  });
  receipt(failed(wait, write.publish()));
  o.writerAllowed = false;
  receipt(failed(wait, write.publish()));
  o.writerAllowed = true;
  check(o.changes.empty() && !bytes.empty(), "announced uncertain revision");
  o.afterCreate = {};
  o.data[rev(2)] = bytes;
  auto done = write.publish().wait(wait);
  check(edits == 1 && done.change && done.manifest == o.revision(2) &&
      o.count("write " + rev(2)) == 1 && !o.data.contains(rev(3)), "recomputed uncertain deployment");
}

void late(kj::WaitScope& wait) {
  for (auto fault: {0, 1, 2}) {
    bool failRead = fault == 1;
    Rig r;
    r.seed();
    auto& o = r.o;
    bool reread = false;
    o.afterCreate = [&](auto k) {
      if (k != rev(2)) return;
      auto head = o.revision(1);
      for (auto n: {3, 4}) {
        head.revision = n;
        o.seed(head);
      }
      o.data.erase(k);
      o.beforeRead = [&](auto name) {
        if (name != key(TenantIdKey{"a", false})) return;
        reread = true;
        if (failRead) failStorage("reread failed");
      };
    };
    if (fault == 2) {
      auto& store = static_cast<NamespaceStore&>(r.names);
      receipt(failed(wait, store.markDeleting(database)));
      auto error = kj::runCatchingExceptions([&] { r.registry.beginDeployment("a", update); });
      check(error != kj::none, "reused a writer with unresolved deletion");
      continue;
    }
    auto write = r.registry.beginDeployment("a", update);
    auto error = failed(wait, write.publish());
    receipt(error);
    check(reread && o.changes.empty() &&
        (failRead ? isStorageFailure(error) : isWriteConflict(error) && o.count("head " + rev(4))),
        "did not reread late deployment as uncertain");
    o.beforeRead = {};
    auto reads = o.events.size();
    failed(wait, write.publish());
    check(o.events.size() == reads && !o.data.contains(rev(5)), "resumed a late edit");
  }
}

void corrected(kj::WaitScope& wait) {
  for (auto fault: {0, 1, 2}) {
    bool hostname = fault != 0;
    std::string delayed;
    Rig r;
    r.seed();
    auto& o = r.o;
    o.afterCreate = [&](const auto& name) {
      if (name != rev(2)) return;
      if (hostname) {
        o.data[key(HostnameKey{"shop.test", 1})] = encodeClaim({"shop.test", "b", "winner", 1});
        if (fault == 2) {
          delayed = o.data.at(name);
          o.data.erase(name);
          auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("late manifest"));
          markWriteOutcomeUnknown(error);
          kj::throwFatalException(kj::mv(error));
        }
      } else {
        auto added = o.revision(2).databases.at("added").id;
        o.data.erase(key(NamespaceKey{added, false}));
      }
    };
    auto write = r.registry.beginDeployment("a", [&](const Manifest& base) {
      Revision edit{base};
      if (hostname) {
        edit.manifest.hostnames["shop.test"] = {"request", 0};
        edit.claims.push_back({"shop.test", "a", "request", 0});
      } else {
        edit.manifest.databases["added"] = {{other, base.revision + 1, "active", 1024}, {}};
        edit.registrations.push_back({other, "a", Record::DATABASE, 1024, 9});
      }
      return edit;
    });
    if (fault == 2) {
      receipt(failed(wait, write.publish()));
      o.data[rev(2)] = delayed;
    }
    auto error = failed(wait, write.publish());
    check(!tenantWriteAttempt(error) && !isWriteOutcomeUnknown(error) && o.data.contains(rev(3)) &&
        !o.revision(3).databases.contains("added") && o.revision(3).hostnames.empty(),
        "settled correction misclassified as uncertain");
    auto reads = o.events.size();
    failed(wait, write.publish());
    check(o.events.size() == reads, "resumed a settled correction");
  }
}

void boundaries(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  for (auto id: {"default", "a/b"}) {
    auto error = kj::runCatchingExceptions([&] { r.registry.beginDeployment(id, update); });
    check(error != kj::none && r.o.events.empty(), "invalid deployment target");
  }
  auto write = r.registry.beginDeployment("a", update);
  r.o.writerAllowed = false;
  auto refused = failed(wait, write.publish());
  check(!tenantWriteAttempt(refused) && !isWriteOutcomeUnknown(refused), "refusal supplied a receipt");
  check(!r.o.data.contains(rev(2)) && r.o.changes.empty(), "published outside the writer fence");

  auto large = storageFailure(kj::Exception::Type::FAILED, kj::str("unreadable"));
  markTenantRevisionUnknown(large, {"a", MAX_COUNTER});
  receipt(large.clone(), MAX_COUNTER);
  for (auto invalid: {ManifestKey{"a", {}}, ManifestKey{"a", 0}, ManifestKey{"a/b", 1}}) {
    auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("unreadable"));
    markTenantRevisionUnknown(error, invalid);
    check(isStorageFailure(error) && isWriteOutcomeUnknown(error) && !tenantWriteAttempt(error),
        "incomplete context fabricated a receipt or cleared uncertainty");
  }

  Rig tool(MemberFeatures::TOOL);
  tool.seed("default");
  auto setup = tool.registry.beginDeployment("default", update);
  auto done = setup.publish().wait(wait);
  check(done.change && done.manifest.tenantId == "default" && done.manifest.revision == 2 &&
      tool.o.changes.at(key(*done.change)).revisions.at("default") == 2, "lost internal deployment");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  positions(wait);
  suspended(wait);
  deniedCreate(wait);
  uncertain(wait);
  late(wait);
  corrected(wait);
  boundaries(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
