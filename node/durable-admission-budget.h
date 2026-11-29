#pragma once

#include "invocation-contract.h"

#include <algorithm>
#include <cstdint>
#include <string_view>

namespace coworkerd {

inline constexpr bool processHasCallCapacity(uint32_t raw, uint32_t admitted, uint32_t slots, bool durable) {
  // poolDescriptors() budgets one raw call per durable slot. The fixed
  // descriptor allowance also covers the generation's own connections.
  return admitted < slots && (!durable || raw < slots);
}

inline constexpr uint32_t settlingPlacementLimit(uint32_t slots) {
  return std::max(1u, slots / 16);
}

// One guard per placement, owned only by the native preface loop. Polling
// keeps its charge across attempts. Ordinary retirement uses its own path.
class SettlingPlacementWait {
public:
  SettlingPlacementWait(uint32_t& waiting, uint32_t limit): waiting(waiting), limit(limit) {}
  SettlingPlacementWait(const SettlingPlacementWait&) = delete;
  SettlingPlacementWait& operator=(const SettlingPlacementWait&) = delete;
  ~SettlingPlacementWait() { release(); }

  PreExecutionRefusal retry(std::string_view resource) {
    if (resource != "home-response-settling") {
      release();
    } else if (!held) {
      if (waiting >= limit) return PreExecutionRefusal::CAPACITY;
      ++waiting;
      held = true;
    }
    return PreExecutionRefusal::NONE;
  }

private:
  void release() {
    if (!held) return;
    --waiting;
    held = false;
  }
  uint32_t& waiting;
  uint32_t limit;
  bool held = false;
};

}  // namespace coworkerd
