#pragma once

#include <algorithm>
#include <cstdint>

namespace coworkerd {

struct IngressDescriptorPlan {
  uint32_t requested;
  uint32_t webSockets;
  uint64_t softLimit;
};

inline constexpr uint64_t OTHER_INGRESS_DESCRIPTORS = 256;
// Part of the existing miscellaneous reserve pays for accepted HTTP and
// Binding streams. The rest remains reserved for listeners, storage and files.
inline constexpr uint64_t OTHER_ACCEPTED_STREAM_DESCRIPTORS = 32;
static_assert(OTHER_ACCEPTED_STREAM_DESCRIPTORS < OTHER_INGRESS_DESCRIPTORS);
inline constexpr uint64_t DESCRIPTORS_PER_WEBSOCKET = 2;

// The inputs are effective OS limits. UINT64_MAX represents unlimited. The pool has already been validated.
inline constexpr IngressDescriptorPlan planIngressDescriptors(uint64_t soft, uint64_t hard,
    uint64_t poolDescriptors, uint32_t configured) {
  if (configured == 0) return {0, 0, hard};
  const auto reserve = poolDescriptors + OTHER_INGRESS_DESCRIPTORS;
  const auto available = (hard - std::min(hard, reserve)) / DESCRIPTORS_PER_WEBSOCKET;
  const auto sockets = static_cast<uint32_t>(std::min<uint64_t>(configured, available));
  const auto needed = sockets > 0 ? reserve + sockets * DESCRIPTORS_PER_WEBSOCKET : 0;
  return {configured, sockets, std::max(soft, needed)};
}

}  // namespace coworkerd
