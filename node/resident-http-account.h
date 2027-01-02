#pragma once
#include "resident-http-stream.h"

#include <atomic>
#include <mutex>
#include <string>
#include <utility>

namespace coworkerd::resident_http {

// Only immutable admission identity and cumulative counters cross event
// loops. The stream itself and all KJ objects stay on the accepting loop.
struct Report {
  Report(std::string worker, std::string process, uint64_t generation, uint64_t resident)
      : worker(std::move(worker)), process(std::move(process)), generation(generation), resident(resident) {}
  const std::string worker, process;
  const uint64_t generation, resident;
  uint32_t allowance = 0;  // Set on ingress before publication.
  std::atomic<bool> available{false}, closed{false};
  std::atomic<uint64_t> sent{0};
  uint64_t collected = 0, chargedCpu = 0, refused = 0;  // CONTROL only.

  void publish(Totals next) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(next.starts >= totals.starts && next.cpuNs >= totals.cpuNs && next.refused >= totals.refused &&
               next.starts <= sent.load() && next.refused <= sent.load() - next.starts);
    totals = next;
  }
  Totals sample() {
    std::lock_guard lock(mutex);
    return totals;
  }

 private:
  std::mutex mutex;
  Totals totals{};
};

struct Admission {
  explicit Admission(uint32_t limit) : limit(limit) {}
  const uint32_t limit;
  std::atomic<uint32_t> running{0};
  std::atomic<bool> ready{false};
  std::atomic<uint64_t> rejected{0}, failures{0}, attempted{0}, responses{0}, registrations{0};
  bool enter() {
    auto n = running.load(std::memory_order_relaxed);
    while (n < limit) {
      if (running.compare_exchange_weak(n, n + 1, std::memory_order_relaxed)) return true;
    }
    ++rejected;
    return false;
  }
  void announce(const std::shared_ptr<Report>& row) {
    std::lock_guard lock(mutex);
    pending.push_back(row);
    ++registrations;
  }
  void collect(std::vector<std::shared_ptr<Report>>& rows) {
    std::lock_guard lock(mutex);
    rows.insert(rows.end(), pending.begin(), pending.end());
    pending.clear();
  }

 private:
  std::mutex mutex;
  std::vector<std::shared_ptr<Report>> pending;
};

}  // namespace coworkerd::resident_http
