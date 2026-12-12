#pragma once

#include "deployment.h"
#include "tenants.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <utility>

namespace coworkerd {

// Capture both publications in one control-loop turn. The view owns only the
// routing and tenant data for the accepting loop. Live execution authority
// stays with the control owner.
class IngressRoutingView {
public:
  IngressRoutingView(const DeploymentState& deployment, const TenantView* tenants)
      : IngressRoutingView(deployment.routingView(), tenants ? tenants->ingressView() : TenantView::IngressView{}) {}
  IngressRoutingView(std::shared_ptr<const DeploymentState::RoutingView> routes,
      TenantView::IngressView tenants)
      : routes(std::move(routes)), tenants(std::move(tenants)) {}
  friend bool operator==(const IngressRoutingView&, const IngressRoutingView&) = default;

  DeploymentState::Selection select(const std::string& rawHost, const std::string& path) const {
    const auto host = requestHost(rawHost);
    const std::string* owner = nullptr;
    if (tenants.owners) {
      auto found = tenants.owners->find(host);
      if (found != tenants.owners->end()) owner = &found->second;
    }
    return routes->select(host, path, owner);
  }

  bool mayServeAssets(const std::string& workerId) const {
    return !tenants.available || tenants.available->contains(tenantOf(workerId));
  }

private:
  std::shared_ptr<const DeploymentState::RoutingView> routes;
  TenantView::IngressView tenants;
};

// One control-loop writer publishes a complete view. Each reader belongs to
// one loop and keeps a handle across callbacks.
class IngressRoutingPublication {
public:
  class Reader {
  public:
    explicit Reader(const IngressRoutingPublication& publication): publication(publication) {}
    KJ_DISALLOW_COPY_AND_MOVE(Reader);

    // The pointer is borrowed from this reader until its next refresh.
    const IngressRoutingView* get() {
      if (seen != publication.revision.load(std::memory_order_acquire)) {
        std::shared_ptr<const IngressRoutingView> refreshed;
        {
          std::lock_guard lock(publication.mutex);
          refreshed = publication.current;
          seen = publication.revision.load(std::memory_order_relaxed);
        }
        cached = std::move(refreshed);
      }
      return cached.get();
    }

    uint64_t revision() const { return seen; }

  private:
    const IngressRoutingPublication& publication;
    std::shared_ptr<const IngressRoutingView> cached;
    uint64_t seen = 0;
  };

  void publish(IngressRoutingView view) {
    {
      std::lock_guard lock(mutex);
      if (current && *current == view) return;
    }
    auto next = std::make_shared<const IngressRoutingView>(std::move(view));
    std::lock_guard lock(mutex);
    const auto previous = revision.load(std::memory_order_relaxed);
    KJ_REQUIRE(previous != UINT64_MAX, "ingress routing publication revision exhausted");
    current.swap(next);
    revision.store(previous + 1, std::memory_order_release);
  }

private:
  mutable std::mutex mutex;
  std::shared_ptr<const IngressRoutingView> current;
  std::atomic<uint64_t> revision{0};
};

}  // namespace coworkerd
