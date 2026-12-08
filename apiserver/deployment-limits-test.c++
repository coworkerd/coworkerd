#include "deployment-limits.h"

#include <fstream>
#include <iostream>
#include <unistd.h>

using namespace coworkerd;

namespace {
template <typename F> void refuses(F&& action, std::string_view reason) {
  bool refused = false;
  try { action(); }
  catch (const kj::Exception& e) {
    refused = true;
    KJ_REQUIRE(std::string(e.getDescription().cStr()).find(reason) != std::string::npos, e);
  }
  KJ_REQUIRE(refused, "expected a refusal");
}

void manifestLimits() {
  auto pattern = (std::filesystem::temp_directory_path() / "coworkerd-manifest-limits-XXXXXX").string();
  KJ_REQUIRE(mkdtemp(pattern.data()) != nullptr);
  auto clean = kj::defer([&] { std::filesystem::remove_all(pattern); });
  const auto file = std::filesystem::path(pattern) / "manifest.json";
  auto read = [&](const std::string& extra) {
    std::ofstream out(file);
    out << "{\"compatibilityDate\":\"2026-01-01\",\"workers\":[{\"workerId\":\"app\",\"activeVersion\":\"v1\","
        << "\"versions\":[{\"versionId\":\"v1\",\"mainModule\":\"main.js\",\"contentHash\":\"" << std::string(64, 'a')
        << "\"}]" << extra << "}]}";
    out.close();
    return readDeploymentManifest(file, "tenant");
  };
  auto omitted = read("");
  KJ_REQUIRE(omitted.limits.empty());
  auto supplied = read(",\"limits\":{\"cpuMs\":2000,\"memoryMiB\":256}");
  KJ_REQUIRE(supplied.limits.at("tenant/app") == (WorkerLimits{2000, 256}));
  KJ_REQUIRE(supplied.versions.at("tenant/app@v1")->definitionHash == omitted.versions.at("tenant/app@v1")->definitionHash,
      "Worker limits must not change a version's identity");
  KJ_REQUIRE(read(",\"limits\":{}").limits.at("tenant/app") == WorkerLimits{});
  KJ_REQUIRE(read(",\"limits\":{\"cpuMs\":null,\"memoryMiB\":128}").limits.at("tenant/app") == (WorkerLimits{0, 128}));
  for (const auto* bad : {"null", "[]", "{\"cpuMs\":0}", "{\"memoryMiB\":-1}", "{\"cpuMs\":1.5}",
      "{\"cpuMs\":4294967296}", "{\"subrequests\":5}", "{\"cpuMs\":\"100\"}"})
    refuses([&] { read(std::string(",\"limits\":") + bad); }, "");
}

void activationLimits() {
  TenantManifest manifest;
  manifest.tenant = "tenant";
  manifest.record = TenantRecord{};
  manifest.record->name = "tenant";
  manifest.record->defaultLimits = WorkerLimits{100, 128};
  VersionPin first{"tenant/app", "v1", std::string(64, 'a'), std::string(64, 'b')};
  activateWorker(manifest, first.workerId, first, WorkerLimits{2000, 256});
  auto& active = manifest.workers.at("app").active;
  KJ_REQUIRE(active->versionId == "v1" && active->limits == (WorkerLimits{2000, 256}));
  KJ_REQUIRE(activationTrialLimits(manifest, first.workerId) == active->limits);
  auto next = first; next.versionId = "v2"; next.definitionHash = std::string(64, 'c');
  activateWorker(manifest, first.workerId, next, std::nullopt);
  KJ_REQUIRE(active->versionId == "v2" && active->limits == (WorkerLimits{2000, 256}));
  activateWorker(manifest, first.workerId, first, std::nullopt);
  KJ_REQUIRE(active->versionId == "v1" && active->limits == (WorkerLimits{2000, 256}), "rollback keeps limits");
  activateWorker(manifest, first.workerId, first, WorkerLimits{500, 0});
  KJ_REQUIRE(active->limits == (WorkerLimits{500, 0}), "same-version activation replaces both limits");
  KJ_REQUIRE(activationTrialLimits(manifest, first.workerId) == (WorkerLimits{500, 128}));
  // The tenant ceiling was lowered since the earlier check/trial. No part of this write may apply.
  KJ_REQUIRE(workerLimitsRefusal(*manifest.record, WorkerLimits{500, 0}).empty());
  manifest.record->quotas.maxWorkerCpuMs = 400;
  const auto lowered = tenantManifestJson(manifest);
  refuses([&] { activateWorker(manifest, first.workerId, next, WorkerLimits{500, 0}); }, "maxWorkerCpuMs:");
  KJ_REQUIRE(tenantManifestJson(manifest) == lowered);
  refuses([&] { activateWorker(manifest, first.workerId, next, WorkerLimits{0, 513}); }, "maxWorkerMemoryMiB:");
  KJ_REQUIRE(tenantManifestJson(manifest) == lowered);
  activateWorker(manifest, first.workerId, next, std::nullopt);
  KJ_REQUIRE(active->limits == (WorkerLimits{500, 0}), "omission preserves an existing limit above a lowered ceiling");
  activateWorker(manifest, first.workerId, next, WorkerLimits{});
  KJ_REQUIRE(active->limits.empty() && activationTrialLimits(manifest, first.workerId) == (WorkerLimits{100, 128}));
}
}  // namespace

int main(int argc, char** argv) {
  try {
    KJ_REQUIRE(argc == 2);
    if (std::string_view(argv[1]) == "manifest") manifestLimits();
    else if (std::string_view(argv[1]) == "activation") activationLimits();
    else KJ_FAIL_REQUIRE("unknown test case");
    return 0;
  } catch (const kj::Exception& error) {
    std::cerr << error.getDescription().cStr() << '\n';
    return 1;
  }
}
