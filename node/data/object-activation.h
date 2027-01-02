#pragma once

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

namespace coworkerd::data {

// One per installed root, never indexed by a caller-provided object name.
// LOG alone publishes a proven attachment. CONTROL already owns the exact
// opening and must validate its term, process, lease and invocation before
// claiming. There is no snapshot of tenant policy or of a prior decision.
class ObjectActivation {
public:
  class Claim {
  public:
    Claim() = default;
    Claim(const Claim&) = delete;
    Claim& operator=(const Claim&) = delete;
    Claim(Claim&&) noexcept = default;
    Claim& operator=(Claim&& other) noexcept {
      if (this != &other) {
        finish();
        owner = std::move(other.owner);
      }
      return *this;
    }
    ~Claim() { finish(); }
    explicit operator bool() const { return bool(owner); }
    void finish() {
      if (owner) std::exchange(owner, {})->release();
    }
  private:
    friend class ObjectActivation;
    explicit Claim(std::shared_ptr<ObjectActivation> owner): owner(std::move(owner)) {}
    std::shared_ptr<ObjectActivation> owner;
  };

  // A seal and the last admission are ordered by this lock. No I/O, user
  // code, other owner lock or KJ callback may run while it is held. Only
  // the count is read by the existing writer drain and idle checks.
  static Claim claim(const std::shared_ptr<ObjectActivation>& root, const std::string& definition) {
    if (!root || definition.empty()) return {};
    std::lock_guard lock(root->mutex);
    if (root->published != definition || root->count() == std::numeric_limits<uint32_t>::max()) return {};
    root->active.fetch_add(1, std::memory_order_relaxed);
    return Claim(root);
  }
  void publish(const std::string& definition) {
    std::lock_guard lock(mutex);
    if (!retiring && published.empty() && !count()) published = definition;
  }
  void seal() {
    std::lock_guard lock(mutex);
    published.clear();
  }
  // All roots retiring with the same process share one preallocated
  // mailbox receipt. Its last holder posts it, even if nobody is still
  // awaiting the rotation. No promise or pointer to a process crosses
  // threads. Only LOG can retire a root, once per opening.
  using DrainReceipt = std::shared_ptr<const void>;
  bool retire(const DrainReceipt& receipt) {
    std::lock_guard lock(mutex);
    if (retiring) return false;
    retiring = true;
    published.clear();
    if (!count()) return false;
    drained = receipt;
    return true;
  }
  uint32_t count() const { return active.load(std::memory_order_acquire); }

private:
  void release() {
    DrainReceipt notify;
    {
      std::lock_guard lock(mutex);
      if (active.fetch_sub(1, std::memory_order_release) == 1) notify = std::move(drained);
    }
    // Drop the last reference only after unlocking the admission gate.
  }

  std::mutex mutex;
  DrainReceipt drained;
  bool retiring = false;
  std::string published;
  std::atomic<uint32_t> active{0};
};

}  // namespace coworkerd::data
