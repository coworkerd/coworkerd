#include "tool-deployment.h"
#include "worker-requests.h"
#include "bucket-test-support.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using namespace coworkerd::state;

struct Input {
  DeploymentInput input;
  DeploymentCode files;

  void add(std::string name, std::string path, std::string label = "v", std::string bound = {}) {
    VersionDefinition v;
    v.workerId = workerFullId("a", name);
    v.versionId = label;
    v.compatibilityDate = "2025-01-01";
    v.format = "v1";
    v.mainModule = "entry";
    std::string script = "export default {}";
    v.contentHash = deploymentSha256(script);
    files.objects["bundles/" + v.contentHash] = script;
    if (!bound.empty()) v.bindings.push_back({"SERVICE", workerFullId("a", bound)});
    v.definitionHash = deploymentSha256(definitionEncoding(v));
    input.versions.emplace(v.key(), std::make_shared<const VersionDefinition>(v));
    input.active.emplace(v.workerId, versionPin(v));
    if (!path.empty()) input.routes.push_back({"*", std::move(path), v.workerId});
  }

  ToolDeployment batch(ToolDeployment::Mode mode = ToolDeployment::UPSERT) const {
    return ToolDeployment("a", mode, input, files);
  }
};

void deploy(kj::WaitScope& wait) {
  Rig rig(MemberFeatures::TOOL);
  rig.seed();
  auto& o = rig.o;
  o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
  BucketWriter<Objects> tool{o, o.marker, o.local, {"*", {}, 60000, ManifestLimits{}.encodedBytes,
      [&] { return o.writerAllowed; }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  tool.check().wait(wait);
  WorkerRequests requests(tool, o, {}, true);
  auto publish = [&](ToolDeployment batch, bool paths) -> kj::Promise<PublishedTenant> {
    co_return co_await tool.activateBatch("a", batch.targets(), paths,
        [&](auto& base) { return batch.propose(base); },
        [&](auto& base, auto& next) -> kj::Promise<void> {
      check(o.revision(base.revision) == base && !o.data.contains(key(ManifestKey{"a", base.revision + 1})),
          "batch visible before the trial");
      co_await requests.checkDeployment(base, next, batch.targets());
    }, 1);
  };
  Input pair;
  pair.add("app", "/a/", "v", "service");
  pair.add("service", "");
  pair.input.limits["a/app"] = {100, 128};
  auto batch = pair.batch();
  auto edit = batch.propose(o.revision(1));
  check(edit.content.size() == 4 && batch.targets().size() == 2, "duplicate shared package or module");
  auto result = publish(std::move(batch), true).wait(wait);
  check(result.change && result.manifest == o.revision(2) && result.manifest.workers.at("app").active &&
      result.manifest.workers.at("service").active, "batch did not publish together");
  failed(wait, publish(pair.batch(), false));
  Input duplicate;
  duplicate.add("other", "/a/");
  failed(wait, publish(duplicate.batch(), true));
  Input missing;
  missing.add("client", "", "v", "absent");
  failed(wait, publish(missing.batch(), true));
  check(!o.data.contains(key(ManifestKey{"a", 3})), "invalid deployment advanced the revision");

  Input partial;
  partial.add("service", "", "v2");
  auto updated = publish(partial.batch(), false).wait(wait);
  check(updated.manifest == o.revision(3) && updated.manifest.workers.at("app") == result.manifest.workers.at("app") &&
      updated.manifest.workers.at("service").active->versionId == "v2", "upsert changed an unrelated path");

  Input whole;
  whole.add("service", "/a/");
  auto replaced = publish(whole.batch(ToolDeployment::APPLY), true).wait(wait);
  auto& app = replaced.manifest.workers.at("app");
  check(replaced.manifest == o.revision(4) && !app.active && app.routes.empty() && app.versions.contains("v") &&
      replaced.manifest.workers.at("service").routes == result.manifest.workers.at("app").routes &&
      replaced.manifest.workers.at("worker").namespaces == result.manifest.workers.at("worker").namespaces,
      "apply lost retained state or did not move the route");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  deploy(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
