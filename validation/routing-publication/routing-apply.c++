#include "deployment.h"

#include <array>
#include <chrono>
#include <iostream>
#include <string_view>

using namespace coworkerd;

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 3);
  const auto tenants = std::stoul(argv[1]);
  const bool retain = std::string_view(argv[2]) == "retained";
  constexpr size_t perTenant = 20, warmup = 32, samples = 128;
  DeploymentState state;
  std::vector<DeploymentState::Change> initial;
  auto define = [&](std::string workerId) {
    VersionDefinition version;
    version.workerId = std::move(workerId);
    version.versionId = "v1";
    version.compatibilityDate = "2025-01-01";
    version.mainModule = "index.js";
    version.contentHash = deploymentSha256(version.key());
    version.definitionHash = deploymentSha256(definitionEncoding(version));
    initial.push_back({deploymentDefinitionKey(version.workerId, version.versionId), definitionJson(version)});
    initial.push_back({deploymentActiveKey(version.workerId), activePointerJson(version.versionId, version.definitionHash)});
  };
  define("tenant-0/second");
  for (size_t t = 0; t < tenants; ++t) {
    const auto tenant = "tenant-" + std::to_string(t);
    define(tenant + "/first");
    for (size_t r = 0; r < perTenant; ++r) {
      auto prefix = "/" + tenant + "/route-" + std::to_string(r);
      initial.push_back({deploymentRouteKey("*", prefix), routeValueJson({"*", prefix, tenant + "/first"})});
    }
  }
  state.apply(initial, true, 1);
  KJ_REQUIRE(state.effectiveRouteCount() == tenants * perTenant);
  const std::string path = "/tenant-0/route-0";
  const std::string slot = deploymentRouteKey("*", path);
  const std::array<std::string, 2> workers = {"tenant-0/first", "tenant-0/second"};
  const std::array<std::vector<DeploymentState::Change>, 2> deltas = {{
    {{slot, routeValueJson({"*", path, workers[0]})}},
    {{slot, routeValueJson({"*", path, workers[1]})}},
  }};
  for (size_t step = 1; step <= warmup + samples; ++step) {
    auto retained = retain ? state.routingView() : nullptr;
    const auto start = std::chrono::steady_clock::now();
    const auto stats = state.apply(deltas[step % 2], false, step + 1);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    KJ_REQUIRE(stats.keys == 1 && stats.routes == 1);
    KJ_REQUIRE(state.routingView()->select("fixture", path, nullptr).workerId == workers[step % 2]);
    KJ_REQUIRE(!retained || retained->select("fixture", path, nullptr).workerId == workers[(step - 1) % 2]);
    if (step > warmup) std::cout << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count() << '\n';
  }
}
