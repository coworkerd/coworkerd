#pragma once

#include <charconv>
#include <cstdint>
#include <optional>
#include <string_view>

namespace coworkerd {

using PeerCapabilities = uint64_t;
constexpr PeerCapabilities PEER_PROTECTED_APPEND = 1ull << 0;
constexpr PeerCapabilities PEER_MULTIPART_WAL = 1ull << 1;
constexpr PeerCapabilities KNOWN_PEER_CAPABILITIES = PEER_PROTECTED_APPEND | PEER_MULTIPART_WAL;

inline std::optional<PeerCapabilities> parsePeerCapabilities(std::string_view text) {
  if (text.empty()) return std::nullopt;
  PeerCapabilities bits = 0;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), bits);
  if (result.ec != std::errc{} || result.ptr != text.data() + text.size()) return std::nullopt;
  return bits;
}

// The CONNECT masks only decide what can be offered. The dialing end must also check the
// holder's explicit answer on this authenticated log stream before sending a multipart record.
inline bool peerStreamAcceptsMultipart(bool protectedAppend, PeerCapabilities local, PeerCapabilities remote) {
  constexpr auto required = PEER_PROTECTED_APPEND | PEER_MULTIPART_WAL;
  return protectedAppend && (local & remote & required) == required;
}

}  // namespace coworkerd
