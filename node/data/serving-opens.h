#pragma once

#include "../catalog/tenant-catalog.h"

#include <kj/timer.h>
#include <list>
#include <memory>

namespace coworkerd::data {

// CONTROL only. The port holds the extra branch outside the grants and
// shards that the installation itself keeps alive.
class ServingOpens final: private catalog::TenantAccess::WithdrawalObserver {
  struct Entry;
public:
  ServingOpens(catalog::TenantAccess& tenants, kj::TaskSet& tasks, kj::Timer& timer)
      : WithdrawalObserver(tenants), tasks(tasks), timer(timer) {}

  static constexpr size_t PER_NODE = 4, PER_TENANT = 2;
  static constexpr auto GRACE = 60 * kj::SECONDS;

  struct Open {
    kj::ForkedPromise<void> result{nullptr};
    std::weak_ptr<Entry> entry;

    void readingFile() {
      if (auto e = entry.lock()) ++e->filesStarted;
    }

    kj::Promise<void> wait() {
      if (auto e = entry.lock()) {
        ++e->waiters;
        e->grace = nullptr;
        e->retained = false;
      }
      return result.addBranch().attach(kj::defer([weak = entry] {
        if (auto e = weak.lock(); e && !--e->waiters) e->lastLeft();
      }));
    }
  };

  // A process SELECT already has a waiter on LOG independent of the HTTP
  // caller. It needs the same retirement signals but no extra branch.
  kj::Promise<void> bind(kj::Promise<void> work, std::string tenant, std::string space,
      std::string object, std::string process, uint64_t generation, Open* open = nullptr) {
    auto e = std::make_shared<Entry>(*this, std::move(tenant), std::move(space), std::move(object),
        std::move(process), generation);
    auto it = running.insert(running.end(), e);
    if (open) open->entry = e;
    // Deletion can be observed inside a catalog call. Release the branch
    // on the event loop, never reenter the catalog from its observer.
    return work.exclusiveJoin(kj::mv(e->stop.promise)).attach(kj::defer([this, it] { running.erase(it); }));
  }

  template <typename Route>
  void start(kj::Promise<void> work, std::shared_ptr<Route> route, std::string tenant, std::string space,
      std::string object, std::string process, uint64_t generation) {
    auto& open = route->opening;
    open.result = bind(kj::mv(work), std::move(tenant), std::move(space), std::move(object),
        std::move(process), generation, &open).fork();
    auto done = open.result.addBranch().catch_([](kj::Exception&&) {});
    tasks.add(done.attach(std::move(route)));
  }

  void ended(const std::string& channel) {
    for (auto& e: running)
      if (e->process + "-" + std::to_string(e->generation) == channel) e->cancel();
  }
  void started(const std::string& channel, uint64_t generation) {
    for (auto& e: running)
      if (e->generation < generation && e->process + "-" + std::to_string(generation) == channel)
        e->cancel();
  }
  void deleted(const std::string& space) {
    for (auto& e: running) if (e->space == space) e->cancel();
  }

private:
  struct Entry {
    ServingOpens& owner;
    std::string tenant, space, object, process;
    uint64_t generation;
    kj::PromiseFulfillerPair<void> stop = kj::newPromiseAndFulfiller<void>();
    size_t waiters = 0, filesStarted = 0;
    bool retained = false;
    kj::Promise<void> grace{nullptr};

    void cancel() {
      if (stop.fulfiller->isWaiting()) stop.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "serving open revoked"));
    }

    // A burst of simultaneous client timeouts must not exhaust the allowance
    // before those clients can rejoin. Only long-abandoned opens count.
    void lastLeft() {
      if (!stop.fulfiller->isWaiting()) return;
      KJ_LOG(INFO, "database opening continues without requests", space.c_str(), object.c_str(), filesStarted);
      grace = owner.timer.afterDelay(GRACE).then([this] {
        size_t node = 0, sameTenant = 0;
        for (auto& other: owner.running) {
          if (!other->retained) continue;
          ++node;
          if (other->tenant == tenant) ++sameTenant;
        }
        if (node < PER_NODE && sameTenant < PER_TENANT) {
          retained = true;
        } else {
          KJ_LOG(WARNING, "abandoned database opening limit reached", space.c_str(), object.c_str(), filesStarted);
          cancel();
        }
      }).eagerlyEvaluate(nullptr);
    }
  };
  std::list<std::shared_ptr<Entry>> running;
  kj::TaskSet& tasks;
  kj::Timer& timer;

  void replaced(const state::Manifest&) noexcept override {}
  void withdrawn(const std::string& id) noexcept override {
    for (auto& e: running) if (e->tenant == id) e->cancel();
  }
};

}  // namespace coworkerd::data
