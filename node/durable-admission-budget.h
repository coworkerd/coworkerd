#pragma once

#include "eager-call-admission.h"
#include "invocation-contract.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string_view>

namespace coworkerd {

inline constexpr std::optional<uint32_t> processCallCapacityLimit(
    uint32_t raw, uint32_t admitted, uint32_t slots, bool durable) {
  if (admitted >= slots) return slots;
  if (durable && raw >= durableRawCallLimit(slots)) return durableRawCallLimit(slots);
  return std::nullopt;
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
