#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <utility>
#include <kj/debug.h>

namespace coworkerd {

// One pool per process generation, shared by all its dialing owners. Only the
// count crosses threads; eviction and RPC teardown stay on the session owner.
class NativeSessionIdleBudget final {
public:
  static constexpr uint32_t LIMIT = 32;
  bool acquire() noexcept {
    auto count = idle.load(std::memory_order_relaxed);
    while (count < LIMIT) {
      if (idle.compare_exchange_weak(count, count + 1, std::memory_order_acq_rel)) return true;
    }
    return false;
  }
  void release() noexcept { idle.fetch_sub(1, std::memory_order_acq_rel); }
  uint32_t used() const noexcept { return idle.load(std::memory_order_acquire); }
private:
  std::atomic<uint32_t> idle{0};
};

// All methods belong to one event loop. Uses count pending callers/questions,
// invocation membranes and exported lifetime capabilities, not shared_ptrs.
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
    idle = budget->acquire();
    if (!idle) {
      auto notify = std::move(evict);
      budget.reset();
      // The callback can erase the cache entry. The releasing use still pins
      // the session until this method returns, including during RPC callbacks.
      notify();
    }
  }
  void disable() {
    releaseIdle();
    budget.reset();
    evict = {};
  }
  uint64_t activeUses() const { return uses; }
private:
  void releaseIdle() {
    if (idle) { idle = false; budget->release(); }
  }
  uint64_t uses = 0;
  bool idle = false;
  std::shared_ptr<NativeSessionIdleBudget> budget;
  std::function<void()> evict;
};

}  // namespace coworkerd
