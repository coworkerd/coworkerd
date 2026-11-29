#pragma once

#include "deployment.h"
#include "tenants.h"

namespace coworkerd {

// Capture both publications in one control-loop turn. The view owns only the
// data for selection. Live tenant availability and dispatch stay with their owners.
class IngressRoutingView {
public:
  IngressRoutingView(const DeploymentState& deployment, const TenantView* tenants)
      : routes(deployment.routingView()), owners(tenants ? tenants->hostOwners() : nullptr) {}

  DeploymentState::Selection select(const std::string& rawHost, const std::string& path) const {
    const auto host = requestHost(rawHost);
    const std::string* owner = nullptr;
    if (owners) {
      auto found = owners->find(host);
      if (found != owners->end()) owner = &found->second;
    }
    return routes->select(host, path, owner);
  }

private:
  std::shared_ptr<const DeploymentState::RoutingView> routes;
  std::shared_ptr<const TenantView::HostOwners> owners;
};

}  // namespace coworkerd
