#include "state/bucket-removal.h"
#include "state/bucket-test-support.h"
#include "state/worker-requests.h"
#include "state/worker-upload.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using namespace coworkerd::state;

struct Deployment {
  Objects o{MemberFeatures::CONTROL_PLANE};
  BucketWriter<Objects> api{o, o.marker, o.local, {"*", {}, 60000, ManifestLimits{}.encodedBytes,
      [this] { return o.writerAllowed; }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  VersionPin pin;

  explicit Deployment(kj::WaitScope& wait) {
    o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
    api.check().wait(wait);
    TenantRegistrationRequest request;
    request.identity.id = "a";
    request.quotas.maxWorkerCpuMs = 1000;
    request.quotas.maxWorkerMemoryMiB = 512;
    std::get<PublishedTenant>(api.create(request).wait(wait));
    auto script = module("a", "export default {}");
    auto contents = package("a", {{{"entry", "esm", script.key.hash, script.bytes.size()}}});
    VersionDefinition source;
    source.versionId = "v1";
    source.compatibilityDate = "2025-01-01";
    source.mainModule = "entry";
    source.contentHash = contents.key.hash;
    auto root = definition("a", "app", source);
    pin = versionPin(readDefinition(root));
    api.publish("a", [&](const Manifest& base) {
      Revision edit{base};
      auto& w = edit.manifest.workers["app"];
      w.versions["v1"] = {root.key.hash, base.revision + 1};
      w.active = ManifestPointer{"v1", root.key.hash, {100, 64}};
      edit.content = {script, contents, root};
      return edit;
    }).wait(wait);
  }
};

void activationDuringDeletion(kj::WaitScope& wait, bool purge) {
  Deployment d(wait);
  WorkerUpload request{"a", "app", "v1", true, true, 0, 0};
  auto build = [&](const Manifest& base) {
    Revision edit{base};
    check(!request.activateIn(edit.manifest, d.pin, "*"), "unexpected activation refusal");
    return edit;
  };
  auto unchanged = d.api.activate("a", "app", true, build, [](auto&, auto&) { return kj::READY_NOW; }).wait(wait);
  check(unchanged.change && unchanged.manifest == d.o.revision(2), "unchanged activation must reannounce");

  // The trial can start on a valid tenant. Its result cannot authorize a
  // publication if deletion has since won, even after the directory is gone.
  request.limits = WorkerLimits{200, 128};
  BucketRemoval<Objects> removal(d.api);
  bool ran = false;
  failed(wait, d.api.activate("a", "app", true, build, [&](const Manifest& base, auto&) -> kj::Promise<void> {
    if (purge) {
      co_await removal.removeTenant("a");
    } else {
      auto closing = base;
      ++closing.revision;
      closing.status = "deleting";
      d.o.seed(closing);
    }
    ran = true;
  }));
  check(ran && !d.o.data.contains(key(ManifestKey{"a", 4})), "activation wrote after deletion");
  if (purge) {
    for (const auto& [name, bytes]: d.o.data)
      check(!name.starts_with("tenants/a/"), "activation recreated a purged object");
  } else {
    auto current = d.o.revision(3);
    check(current.status == "deleting" && current.workers.at("app").active->limits.cpuMs == 100,
        "activation changed a closing tenant");
  }
}

void limitsDuringCeilingChange(kj::WaitScope& wait, bool cpu) {
  Deployment d(wait);
  WorkerRequests requests(d.api, d.o, {}, true);
  Caller owner{false, "a", "key"};
  WorkerTarget target{"a", "app", 42};
  auto lowered = d.o.revision(2);
  ++lowered.revision;
  if (cpu) lowered.quotas.maxWorkerCpuMs = 400;
  else lowered.quotas.maxWorkerMemoryMiB = 128;
  d.o.beforeCreate = [&](auto name) {
    if (name == key(ManifestKey{"a", 3})) d.o.seed(lowered);
  };
  auto update = [&](WorkerLimits limits) {
    return requests.limits(owner, target, R"({"limits":)" + workerLimitsJson(limits) + "}").wait(wait);
  };
  auto answer = update({500, 256});
  auto quota = cpu ? "maxWorkerCpuMs" : "maxWorkerMemoryMiB";
  check(answer.status == 422 && answer.code == "QUOTA_EXCEEDED" && answer.reason.starts_with(quota),
      "expected a refusal under the winning ceiling");
  check(d.o.revision(3) == lowered && !d.o.data.contains(key(ManifestKey{"a", 4})), "refused limits advanced head");
  WorkerLimits boundary{uint32_t(lowered.quotas.maxWorkerCpuMs), uint32_t(lowered.quotas.maxWorkerMemoryMiB)};
  uint64_t revision = 3;
  for (auto limits: {boundary, WorkerLimits{}}) {
    check(update(limits).status == 200 && d.o.revision(++revision).workers.at("app").active->limits == limits,
        "values at the ceilings and explicit inheritance must remain allowed");
  }
}
}  // namespace

int main(int argc, char** argv) try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  if (argc == 2 && std::string_view(argv[1]) == "limits") {
    limitsDuringCeilingChange(wait, true);
    limitsDuringCeilingChange(wait, false);
  } else {
    KJ_REQUIRE(argc == 1);
    activationDuringDeletion(wait, true);
    activationDuringDeletion(wait, false);
  }
  return 0;
} catch (const kj::Exception& error) {
  std::cerr << error.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
