#pragma once

#include "invocation-contract.h"

#include <kj/debug.h>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

namespace coworkerd {

// One owner on the current event loop. A dispatch may have several observers
// but owns exactly one reservation for its node, tenant and Worker credits.
class AdmissionCredits {
  using Tenants = std::map<std::string, TenantAdmissionCounts, std::less<>>;
  using Workers = std::map<std::string, uint32_t>;
  struct State {
    Tenants tenants;
    Workers workers;
    uint32_t roots = 0, nested = 0;
    bool stopped = false;
  };

public:
  KJ_DISALLOW_COPY_AND_MOVE(AdmissionCredits);
  AdmissionCredits() = default;

  class Reservation {
  public:
    Reservation(Reservation&&) noexcept = default;
    ~Reservation() { release(); }

    void release() {
      auto active = std::exchange(owner, {}).lock();
      if (!active || active->stopped) return;
      auto& count = root ? active->roots : active->nested;
      KJ_ASSERT(count > 0, "admission count underflow");
      --count;
      if (tenant != active->tenants.end()) {
        auto& charged = tenant->second.active(root);
        KJ_ASSERT(charged > 0, "tenant admission count underflow");
        --charged;
        if (tenant->second.empty()) active->tenants.erase(tenant);
      }
      if (worker != active->workers.end()) {
        KJ_ASSERT(worker->second > 0, "Worker admission count underflow");
        if (--worker->second == 0) active->workers.erase(worker);
      }
    }

  private:
    friend class AdmissionCredits;
    Reservation(const std::shared_ptr<State>& owner, bool root, Tenants::iterator tenant, Workers::iterator worker)
        : owner(owner), root(root), tenant(tenant), worker(worker) {}
    std::weak_ptr<State> owner;
    bool root;
    Tenants::iterator tenant;
    Workers::iterator worker;
  };

  Reservation reserve(bool root, std::string_view tenant, const std::string* worker) {
    KJ_REQUIRE(!state->stopped, "admission owner has stopped");
    auto tenantCount = state->tenants.end();
    if (!tenant.empty()) {
      tenantCount = state->tenants.lower_bound(tenant);
      if (tenantCount == state->tenants.end() || tenantCount->first != tenant)
        tenantCount = state->tenants.try_emplace(tenantCount, std::string(tenant));
    }
    auto workerCount = worker ? state->workers.try_emplace(*worker, 0).first : state->workers.end();
    ++(root ? state->roots : state->nested);
    if (tenantCount != state->tenants.end()) ++tenantCount->second.active(root);
    if (workerCount != state->workers.end()) ++workerCount->second;
    return Reservation(state, root, tenantCount, workerCount);
  }

  void stop() { state->stopped = true; }
  uint32_t roots() const { return state->roots; }
  uint32_t nested() const { return state->nested; }
  uint32_t total() const { return roots() + nested(); }

  const TenantAdmissionCounts* tenant(std::string_view name) const {
    auto found = state->tenants.find(name);
    return found == state->tenants.end() ? nullptr : &found->second;
  }
  const Tenants& tenants() const { return state->tenants; }
  uint32_t worker(std::string const& name) const {
    auto found = state->workers.find(name);
    return found == state->workers.end() ? 0 : found->second;
  }
  void recordTenantRefusal(std::string_view name, bool root, bool busy) {
    auto found = state->tenants.find(name);
    KJ_ASSERT(found != state->tenants.end());
    auto& count = found->second;
    ++(root ? count.rootRejections : count.nestedRejections);
    if (busy) ++(root ? count.rootBusyRejections : count.nestedBusyRejections);
  }

private:
  friend struct AdmissionCreditsTest;
  std::shared_ptr<State> state = std::make_shared<State>();
};

}  // namespace coworkerd
