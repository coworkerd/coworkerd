#pragma once

#include <cstdint>
#include <functional>
#include <iterator>
#include <list>
#include <memory>
#include <utility>
#include <kj/debug.h>

namespace coworkerd {

class NativeSessionIdleState;
// A dialing loop owns this LRU across all its generation caches. Its descriptor
// share is fixed when the loop starts; callbacks never run on a foreign owner.
class NativeSessionIdleBudget final {
public:
  explicit NativeSessionIdleBudget(uint64_t limit): limit(limit) {}
  uint64_t used() const { return idle.size(); }
private:
  friend class NativeSessionIdleState;
  void park(NativeSessionIdleState& state);
  const uint64_t limit;
  std::list<NativeSessionIdleState*> idle;
};

class NativeSessionIdleState final {
public:
  NativeSessionIdleState() = default;
  ~NativeSessionIdleState() { disable(); }
  NativeSessionIdleState(const NativeSessionIdleState&) = delete;
  NativeSessionIdleState& operator=(const NativeSessionIdleState&) = delete;
  void enable(std::shared_ptr<NativeSessionIdleBudget> budget, std::function<void()> evict) {
    KJ_REQUIRE(!this->budget && uses > 0 && budget && evict,
        "idle caching requires a live registration use");
    this->budget = std::move(budget);
    this->evict = std::move(evict);
  }
  void acquire() {
    KJ_REQUIRE(uses != UINT64_MAX, "native session use count exhausted");
    ++uses;
    releaseIdle();
  }
  void release() {
    KJ_REQUIRE(uses > 0, "native session use released twice");
    if (--uses != 0 || !budget) return;
    auto cache = budget;  // Eviction can release the last session's reference.
    cache->park(*this);
  }
  void disable() {
    releaseIdle();
    budget.reset();
    evict = {};
  }
  uint64_t activeUses() const { return uses; }
private:
  friend class NativeSessionIdleBudget;
  void releaseIdle() {
    if (idle) { budget->idle.erase(position); idle = false; }
  }
  void evictIdle() {
    KJ_REQUIRE(idle && uses == 0);
    releaseIdle();
    auto notify = std::move(evict);
    budget.reset();
    notify();  // Can destroy this state; do not access it afterward.
  }
  uint64_t uses = 0;
  bool idle = false;
  std::list<NativeSessionIdleState*>::iterator position;
  std::shared_ptr<NativeSessionIdleBudget> budget;
  std::function<void()> evict;
};

inline void NativeSessionIdleBudget::park(NativeSessionIdleState& state) {
  KJ_REQUIRE(!state.idle && state.uses == 0);
  idle.push_back(&state);
  state.position = std::prev(idle.end());
  state.idle = true;
  while (idle.size() > limit) idle.front()->evictIdle();
}

}  // namespace coworkerd
