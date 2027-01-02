#pragma once

#include <charconv>
#include <cstdint>
#include <optional>
#include <string_view>

namespace coworkerd {

using PeerCapabilities = uint64_t;
constexpr PeerCapabilities PEER_PROTECTED_APPEND = 1ull << 0;
constexpr PeerCapabilities PEER_MULTIPART_WAL = 1ull << 1;
constexpr PeerCapabilities PEER_SOCKET_HANDOFF = 1ull << 2;
// Advertised in membership only. This is a property of the node, not a stream option.
constexpr PeerCapabilities PEER_KEEPS_COVERED_FILES = 1ull << 3;
// Negotiated only on a peer RPC session.
constexpr PeerCapabilities PEER_SHORT_OBJECT = 1ull << 5;
constexpr PeerCapabilities PEER_JOINED_METHOD = 1ull << 7;
constexpr PeerCapabilities KNOWN_PEER_CAPABILITIES =
    PEER_PROTECTED_APPEND | PEER_MULTIPART_WAL | PEER_SOCKET_HANDOFF | PEER_KEEPS_COVERED_FILES;

inline std::optional<PeerCapabilities> parsePeerCapabilities(std::string_view text) {
  if (text.empty()) return std::nullopt;
  PeerCapabilities bits = 0;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), bits);
  if (result.ec != std::errc{} || result.ptr != text.data() + text.size()) return std::nullopt;
  return bits;
}

inline bool peerStreamAcceptsMultipart(bool protectedAppend, PeerCapabilities local, PeerCapabilities remote) {
  constexpr auto required = PEER_PROTECTED_APPEND | PEER_MULTIPART_WAL;
  return protectedAppend && (local & remote & required) == required;
}

}  // namespace coworkerd
