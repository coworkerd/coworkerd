#pragma once

#include "../catalog/tenant-catalog.h"

#include <kj/async.h>
#include <algorithm>
#include <list>
#include <memory>

namespace coworkerd::data {

// CONTROL only. The port owns the extra branches, outside the grants and
// shards that an installation itself keeps alive.
class ServingOpens final: private catalog::TenantAccess::WithdrawalObserver {
public:
  ServingOpens(catalog::TenantAccess& tenants, kj::TaskSet& tasks)
      : WithdrawalObserver(tenants), tasks(tasks) {}

  // Reserve room for the whole installation. At capacity there is no
  // queue: callers still share the ordinary request-owned fork.
  static constexpr size_t PER_NODE = 4, PER_TENANT = 2;
  template <typename Route>
  void start(kj::Promise<void> work, std::shared_ptr<Route> route, std::string tenant, std::string space,
      std::string process, uint64_t generation) {
    if (running.size() >= PER_NODE || std::count_if(running.begin(), running.end(),
        [&](auto& entry) { return entry.tenant == tenant; }) >= PER_TENANT) {
      route->opening = work.fork();
      return;
    }
    auto it = running.emplace(running.end(), std::move(tenant), std::move(space),
        std::move(process), generation, kj::newPromiseAndFulfiller<void>());
    // Deletion can be observed inside a catalog call. Release the branch
    // on the event loop, never reenter the catalog from its observer.
    route->opening = work.exclusiveJoin(kj::mv(it->stop.promise)).fork();
    auto done = route->opening.addBranch().catch_([](kj::Exception&&) {});
    tasks.add(done.attach(std::move(route),
        kj::defer([this, it] { running.erase(it); })));
  }

  void ended(const std::string& channel) {
    for (auto& entry: running)
      if (entry.process + "-" + std::to_string(entry.generation) == channel) entry.cancel();
  }
  void started(const std::string& channel, uint64_t generation) {
    for (auto& entry: running)
      if (entry.generation < generation && entry.process + "-" + std::to_string(generation) == channel)
        entry.cancel();
  }
  void deleted(const std::string& space) {
    for (auto& entry: running) if (entry.space == space) entry.cancel();
  }

private:
  struct Entry {
    std::string tenant, space, process;
    uint64_t generation;
    kj::PromiseFulfillerPair<void> stop;
    void cancel() {
      if (stop.fulfiller->isWaiting()) stop.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "serving open revoked"));
    }
  };
  std::list<Entry> running;
  kj::TaskSet& tasks;

  void replaced(const state::Manifest&) noexcept override {}
  void withdrawn(const std::string& id) noexcept override {
    for (auto& entry: running) if (entry.tenant == id) entry.cancel();
  }
};

}  // namespace coworkerd::data
