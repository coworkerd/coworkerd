#include "bucket-removal.h"
#include "bucket-test-support.h"

template class coworkerd::control::BucketRemoval<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

struct Removal {
  Rig rig;
  Objects& o = rig.o;
  std::function<kj::Promise<void>(Record)> stop;
  BucketWriter<Objects> api{o, o.marker, o.local, {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes,
      [this] { return o.writerAllowed; }, [this](Record r) -> kj::Promise<void> {
    auto name = key(NamespaceKey{r.namespaceId, true});
    check(o.data.contains(name), "stop before durable mark");
    o.events.push_back("stop " + r.namespaceId);
    if (stop) co_await stop(r);
  }}};
  BucketRemoval<Objects> remove{api};

  explicit Removal(kj::WaitScope& wait, MemberFeatures::Role role = MemberFeatures::CONTROL_PLANE,
      std::string tenant = "a"): rig(role) {
    rig.seed(tenant);
    o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
    api.check().wait(wait);
  }
};

void recoverMapping(kj::WaitScope& wait) {
  for (auto target: {database, worker}) {
    Removal r(wait);
    auto& o = r.o;
    auto name = key(NamespaceKey{target.namespaceId, true});
    o.beforeCreate = [&](auto k) { if (k == name) failStorage("mark interrupted"); };
    failed(wait, r.remove.removeNamespace("a", target.kind, target.namespaceId));
    auto marked = o.revision(2);
    check(!o.data.contains(name) && !o.count("stop " + target.namespaceId) &&
        (target == database ? marked.databases.at("db").status :
        marked.workers.at("worker").namespaces.at("class").status) == "deleting",
        "expected only the deleting revision");
    o.beforeCreate = {};
    r.remove.resumeNamespace(target.namespaceId).wait(wait);
    auto released = o.revision(3);
    check(released.databases.empty() == (target == database) &&
        released.workers.at("worker").namespaces.empty() == (target == worker) &&
        o.data.contains(name) && o.count("stop " + target.namespaceId) == 1,
        "recovery repeated the mark revision or lost the mapping");
  }
}

void loseWrite() {
  auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost write reply"));
  markWriteOutcomeUnknown(error);
  kj::throwFatalException(kj::mv(error));
}

void attemptedRevision(kj::WaitScope& wait) {
  for (bool whole: {false, true}) {
    for (uint64_t revision: {2, 3}) {
      for (bool committed: {false, true}) {
        Removal r(wait);
        auto& o = r.o;
        auto name = key(ManifestKey{"a", revision});
        if (committed) {
          o.failHint = revision;
        } else {
          o.beforeCreate = [&](auto k) { if (k == name) loseWrite(); };
        }
        auto error = failed(wait, whole ? r.remove.removeTenant("a") :
            r.remove.removeNamespace("a", Record::DATABASE, db));
        auto attempt = tenantWriteAttempt(error);
        check(isWriteOutcomeUnknown(error) && attempt && attempt->tenantId == "a" &&
            attempt->revision == revision && o.count("write " + name) == 1 &&
            o.data.contains(name) == committed && !o.data.contains(dead),
            "lost deletion attempt or replayed a PUT");
      }
    }
  }

  Removal r(wait);
  r.o.beforeCreate = [](auto k) { if (k == mark) loseWrite(); };
  auto error = failed(wait, r.remove.removeNamespace("a", Record::DATABASE, db));
  check(isWriteOutcomeUnknown(error) && !tenantWriteAttempt(error) && r.o.count("write " + mark) == 1 &&
      !r.o.count("stop " + db), "assigned a revision to the namespace mark or retried it");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  recoverMapping(wait);
  attemptedRevision(wait);
  return 0;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
}
