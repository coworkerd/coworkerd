#include "ingress-routing.h"

#include <array>
#include <charconv>
#include <chrono>
#include <iostream>
#include <string_view>

using namespace coworkerd;

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2, "usage: coworkerd-bench-routing-apply TENANTS");
  const std::string_view argument(argv[1]);
  size_t tenants = 0;
  const auto [end, error] = std::from_chars(argument.data(), argument.data() + argument.size(), tenants);
  KJ_REQUIRE(error == std::errc{} && end == argument.data() + argument.size() && tenants > 0);
  constexpr size_t perTenant = 20, warmup = 32, samples = 128;
  constexpr char host[] = "fixture.example";
  constexpr char path[] = "/tenant-0/route-0";
  const std::array<std::string, 2> workers = {"tenant-0/first", "tenant-0/second"};

  DeploymentState state;
  std::vector<DeploymentState::Change> initial;
  auto define = [&](const std::string& workerId) {
    VersionDefinition version;
    version.workerId = workerId;
    version.versionId = "v1";
    version.compatibilityDate = "2025-01-01";
    version.mainModule = "index.js";
    version.contentHash = deploymentSha256(version.key());
    version.definitionHash = deploymentSha256(definitionEncoding(version));
    initial.push_back({deploymentDefinitionKey(workerId, version.versionId), definitionJson(version)});
    initial.push_back({deploymentActiveKey(workerId), activePointerJson(version.versionId, version.definitionHash)});
  };
  define(workers[1]);
  for (size_t t = 0; t < tenants; ++t) {
    const auto tenant = "tenant-" + std::to_string(t);
    define(tenant + "/first");
    for (size_t r = 0; r < perTenant; ++r) {
      const auto prefix = "/" + tenant + "/route-" + std::to_string(r);
      initial.push_back({deploymentRouteKey("*", prefix), routeValueJson({"*", prefix, tenant + "/first"})});
    }
  }
  state.apply(initial, true, 1);
  KJ_REQUIRE(state.effectiveRouteCount() == tenants * perTenant);
  const auto slot = deploymentRouteKey("*", path);
  const std::array<std::vector<DeploymentState::Change>, 2> deltas = {{
    {{slot, routeValueJson({"*", path, workers[0]})}},
    {{slot, routeValueJson({"*", path, workers[1]})}},
  }};
  const auto owners = std::make_shared<const TenantView::HostOwners>(TenantView::HostOwners{{host, "tenant-0"}});
  IngressRoutingPublication publication;
  publication.publish(IngressRoutingView(state.routingView(), owners));
  IngressRoutingPublication::Reader previous(publication), latest(publication);
  for (size_t step = 1; step <= warmup + samples; ++step) {
    const auto* retained = previous.get();
    const auto start = std::chrono::steady_clock::now();
    const auto stats = state.apply(deltas[step % 2], false, step + 1);
    publication.publish(IngressRoutingView(state.routingView(), owners));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    const auto* current = latest.get();
    KJ_REQUIRE(stats.keys == 1 && stats.routes == 1);
    KJ_REQUIRE(retained && previous.revision() == step && retained->select(host, path).workerId == workers[(step - 1) % 2]);
    KJ_REQUIRE(current && latest.revision() == step + 1 && current->select(host, path).workerId == workers[step % 2]);
    if (step > warmup) std::cout << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count() << '\n';
  }
}
