#pragma once

#include "bucket-removal.h"
#include "maintenance-driver.h"

#include <algorithm>
#include <vector>

namespace coworkerd::control {

// One serial pass on the admitted writer's loop. The rotation is only a
// source of exact ids. Every step still uses the driver's storage checks.
// A tenant is visited after a request for it, again at once while a deletion
// of it is unfinished, and otherwise after a rest: content that lost its last
// reference is reported once it is older than the window. While nothing is due
// nobody asks the store.
template <typename Objects, typename Reports>
class PeriodicMaintenance final {
public:
  PeriodicMaintenance(BucketWriter<Objects>& writer, Reports& reports,
      kj::Timer& timer, kj::Duration budget, uint64_t windowMs)
      : timer(timer), rest(windowMs * kj::MILLISECONDS),
        removal(writer), driver(writer, removal, reports, timer, budget, windowMs) {
    KJ_REQUIRE(writer.servesApi(), "only the control plane runs maintenance");
  }

  // A control plane serving more than 256 distinct tenant paths replaces
  // the earliest entry. No request is refused. A later request can enroll
  // the id again. Replacing an entry never changes an in-flight visit.
  static constexpr size_t CAPACITY = 256;

  void observe(const std::string& id) {
    KJ_REQUIRE(state::validTenantId(id), "invalid maintenance tenant");
    if (auto known = std::ranges::find(tenants, id, &Tenant::id); known != tenants.end()) {
      known->due = timer.now();
    } else if (tenants.size() < CAPACITY) {
      tenants.push_back({id, timer.now()});
    } else {
      tenants[oldest] = {id, timer.now()};
      oldest = (oldest + 1) % CAPACITY;
    }
  }

  kj::Promise<void> tick() {
    if (driver.finished()) {
      size_t looked = 0;
      while (looked < tenants.size() && tenants[next % tenants.size()].due > timer.now()) ++next, ++looked;
      if (looked == tenants.size()) co_return;
      next %= tenants.size();
      visiting = tenants[next++];
      driver.startTenant(visiting.id);
    }
    try {
      if (!co_await driver.step()) co_return;
      // A request during the visit, or another tenant in its place, asks for another one.
      auto entry = std::ranges::find(tenants, visiting.id, &Tenant::id);
      if (entry != tenants.end() && entry->due == visiting.due && !driver.unfinishedDeletion())
        entry->due = timer.now() + rest;
    } catch (const kj::Exception&) {
      // Do not advance a failed listing or let one unavailable tenant
      // block the rotation. A later visit starts with a fresh read.
      driver.reset();
      throw;
    }
  }

private:
  struct Tenant {
    std::string id;
    kj::TimePoint due;
  };
  kj::Timer& timer;
  const kj::Duration rest;
  BucketRemoval<Objects> removal;
  MaintenanceDriver<Objects, BucketRemoval<Objects>, Reports> driver;
  std::vector<Tenant> tenants;
  Tenant visiting{{}, kj::origin<kj::TimePoint>()};
  size_t next = 0, oldest = 0;
};

}  // namespace coworkerd::control
