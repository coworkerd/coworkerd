#pragma once

#include "deployment.h"
#include "tenants.h"

#include <memory>
#include <mutex>
#include <utility>

namespace coworkerd {

// Capture both publications in one control-loop turn. The view owns only the
// data for selection. Live tenant availability and dispatch stay with their owners.
class IngressRoutingView {
public:
  IngressRoutingView(const DeploymentState& deployment, const TenantView* tenants)
      : IngressRoutingView(deployment.routingView(), tenants ? tenants->hostOwners() : nullptr) {}
  IngressRoutingView(std::shared_ptr<const DeploymentState::RoutingView> routes,
      std::shared_ptr<const TenantView::HostOwners> owners)
      : routes(std::move(routes)), owners(std::move(owners)) {}
  friend bool operator==(const IngressRoutingView&, const IngressRoutingView&) = default;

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

// One control-loop writer publishes a complete view. Readers copy a handle
// under the mutex, then select or retain it independently of publication.
class IngressRoutingPublication {
public:
  std::shared_ptr<const IngressRoutingView> acquire() const {
    std::lock_guard lock(mutex);
    return current;
  }

  void publish(IngressRoutingView view) {
    if (auto previous = acquire(); previous && *previous == view) return;
    auto next = std::make_shared<const IngressRoutingView>(std::move(view));
    std::lock_guard lock(mutex);
    current.swap(next);
  }

private:
  mutable std::mutex mutex;
  std::shared_ptr<const IngressRoutingView> current;
};

}  // namespace coworkerd
