#pragma once

#include <algorithm>
#include <cstdint>

namespace coworkerd {

struct IngressDescriptorPlan {
  uint32_t descriptorWebSockets;
  uint32_t webSockets;
  uint64_t softLimit;
};

inline constexpr uint64_t OTHER_INGRESS_DESCRIPTORS = 256;
// Part of the existing miscellaneous reserve pays for accepted HTTP and
// Binding streams and for peer sessions (e.g. 8 loops with 4 other nodes,
// one session in each direction). The rest remains reserved for listeners,
// storage and files.
inline constexpr uint64_t OTHER_ACCEPTED_STREAM_DESCRIPTORS = 32;
inline constexpr uint64_t OTHER_PEER_SESSION_DESCRIPTORS = 64;
// The public listener may accept this many extra streams for refusals and
// management, plus one already outstanding accept per forwarding loop.
inline constexpr uint64_t INGRESS_REFUSAL_DESCRIPTORS = 16;
static_assert(OTHER_ACCEPTED_STREAM_DESCRIPTORS + OTHER_PEER_SESSION_DESCRIPTORS +
    INGRESS_REFUSAL_DESCRIPTORS < OTHER_INGRESS_DESCRIPTORS);
inline constexpr uint64_t DESCRIPTORS_PER_WEBSOCKET = 2;

// The inputs are effective OS limits. UINT64_MAX represents unlimited. The pool has already been validated.
inline constexpr IngressDescriptorPlan planIngressDescriptors(uint64_t soft, uint64_t hard,
    uint64_t poolDescriptors, uint32_t configured) {
  const auto reserve = poolDescriptors + OTHER_INGRESS_DESCRIPTORS;
  const auto available = hard - std::min(hard, reserve);
  const auto descriptorWebSockets = static_cast<uint32_t>(std::min<uint64_t>(
      available / DESCRIPTORS_PER_WEBSOCKET, UINT32_MAX));
  const auto sockets = configured == 0 ? descriptorWebSockets : std::min(configured, descriptorWebSockets);
  const auto needed = sockets > 0 ? reserve + sockets * DESCRIPTORS_PER_WEBSOCKET : 0;
  return {descriptorWebSockets, sockets, std::max(soft, needed)};
}

}  // namespace coworkerd
