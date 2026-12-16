#pragma once

#include "bucket-removal.h"
#include "maintenance-driver.h"

#include <algorithm>
#include <vector>

namespace coworkerd::control {

// One serial pass on the admitted writer's loop. The rotation is only a
// source of exact ids. Every step still uses the driver's storage checks.
template <typename Objects, typename Reports>
class PeriodicMaintenance final {
public:
  PeriodicMaintenance(BucketWriter<Objects>& writer, Reports& reports,
      kj::Timer& timer, kj::Duration budget, uint64_t windowMs)
      : removal(writer), driver(writer, removal, reports, timer, budget, windowMs) {
    KJ_REQUIRE(writer.servesApi(), "only the control plane runs maintenance");
  }

  // A control plane serving more than 256 distinct tenant paths replaces
  // the earliest entry. No request is refused. A later request can enroll
  // the id again. Replacing an entry never changes an in-flight visit.
  static constexpr size_t CAPACITY = 256;

  void observe(const std::string& id) {
    KJ_REQUIRE(state::validTenantId(id), "invalid maintenance tenant");
    if (std::ranges::find(ids, id) != ids.end()) return;
    if (ids.size() < CAPACITY) {
      ids.push_back(id);
    } else {
      ids[oldest] = id;
      oldest = (oldest + 1) % CAPACITY;
    }
  }

  kj::Promise<void> tick() {
    if (ids.empty()) co_return;
    if (driver.finished()) {
      if (next == ids.size()) next = 0;
      driver.startTenant(ids[next++]);
    }
    try {
      co_await driver.step();
    } catch (const kj::Exception&) {
      // Do not advance a failed listing or let one unavailable tenant
      // block the rotation. A later visit starts with a fresh read.
      driver.reset();
      throw;
    }
  }

private:
  BucketRemoval<Objects> removal;
  MaintenanceDriver<Objects, BucketRemoval<Objects>, Reports> driver;
  std::vector<std::string> ids;
  size_t next = 0, oldest = 0;
};

}  // namespace coworkerd::control
