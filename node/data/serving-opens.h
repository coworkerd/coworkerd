#pragma once

#include "../catalog/tenant-catalog.h"

#include <kj/timer.h>
#include <list>
#include <map>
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

    void selecting(uint32_t database) {
      if (auto e = entry.lock()) e->database = database;
    }
    void planned(size_t files) {
      if (auto e = entry.lock()) e->files = files;
    }

    kj::Promise<void> wait(uint32_t selectSlot = 0) {
      if (auto e = entry.lock()) {
        ++e->waiters;
        e->grace = nullptr;
        e->retained = false;
      }
      return result.addBranch().attach(kj::defer([weak = entry, selectSlot] {
        auto e = weak.lock();
        if (!e) return;
        // A completed installation has already released its entry. LOG
        // dropped just the SELECT branch while this one is still active.
        if (selectSlot && e->stop.fulfiller->isWaiting())
          KJ_LOG(WARNING, "facet SELECT refused", e->space.c_str(), e->object.c_str(),
              selectSlot, e->database, e->files, e->filesStarted);
        if (!--e->waiters) e->lastLeft(selectSlot != 0);
      }));
    }
  };

  kj::Promise<void> bind(kj::Promise<void> work, std::string tenant, std::string space,
      std::string object, std::string process, uint64_t generation, Open* open = nullptr) {
    KJ_REQUIRE(current(process, generation), "retired database process");
    auto e = std::make_shared<Entry>(*this, std::move(tenant), std::move(space), std::move(object),
        std::move(process));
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

  // LOG may already have answered needsRoot when a channel retires.
  // Remember the latest generation per process, as WriterHost::launch
  // does, so a late answer cannot register new work after the sweep.
  bool current(const std::string& process, uint64_t generation) const {
    auto it = processes.find(process);
    return it != processes.end() && it->second.active && it->second.generation == generation;
  }
  // A local drain also fences opens. Only the receiver can say that
  // the channel can no longer supply a close acknowledgement.
  bool lost(const std::string& process, uint64_t generation) const {
    auto it = processes.find(process);
    return it != processes.end() && it->second.generation == generation && it->second.lost;
  }
  void ended(const std::string& channel, bool channelLost = false) {
    auto process = channel.substr(0, channel.rfind('-'));
    auto it = processes.find(process);
    if (it == processes.end() || channel != process + "-" + std::to_string(it->second.generation)) return;
    it->second.active = false;
    it->second.lost |= channelLost;
    for (auto& e: running) if (e->process == process) e->cancel();
  }
  void started(const std::string& channel, uint64_t generation) {
    auto suffix = "-" + std::to_string(generation);
    if (channel.size() <= suffix.size() || !channel.ends_with(suffix)) return;
    auto process = channel.substr(0, channel.size() - suffix.size());
    auto& latest = processes[process];
    if (generation <= latest.generation) return;
    latest = {generation, true};
    for (auto& e: running) if (e->process == process) e->cancel();
  }
  void deleted(const std::string& space) {
    for (auto& e: running) if (e->space == space) e->cancel();
  }

private:
  struct Entry {
    ServingOpens& owner;
    std::string tenant, space, object, process;
    kj::PromiseFulfillerPair<void> stop = kj::newPromiseAndFulfiller<void>();
    uint32_t database = 0;
    size_t waiters = 0, filesStarted = 0, files = 0;
    bool retained = false;
    kj::Promise<void> grace{nullptr};

    void cancel() {
      if (stop.fulfiller->isWaiting()) stop.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "serving open revoked"));
    }

    // A burst of simultaneous client timeouts must not exhaust the allowance
    // before those clients can rejoin. Only long-abandoned opens count.
    void lastLeft(bool reported) {
      if (!stop.fulfiller->isWaiting()) return;
      if (!reported) KJ_LOG(INFO, "database opening continues without requests", space.c_str(), object.c_str(), filesStarted);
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
  struct Process {
    uint64_t generation = 0;
    bool active = false, lost = false;
  };
  std::map<std::string, Process> processes;
  std::list<std::shared_ptr<Entry>> running;
  kj::TaskSet& tasks;
  kj::Timer& timer;

  void replaced(const state::Manifest&) noexcept override {}
  void withdrawn(const std::string& id) noexcept override {
    for (auto& e: running) if (e->tenant == id) e->cancel();
  }
};

}  // namespace coworkerd::data
