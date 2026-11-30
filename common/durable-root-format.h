#pragma once

#include <string_view>

namespace coworkerd {

inline constexpr const char* DO_ROOT_FORMAT_KEY = "cluster/format/do-root-1";
inline constexpr const char* DO_ROOT_FORMAT_BYTES = "coworkerd-do-root-1\n";
inline constexpr const char* DO_ROOT_MULTIPART_BYTES = "coworkerd-do-root-2\n";
enum class DurableRootFormat { UNKNOWN = 0, LEGACY = 1, MULTIPART = 2 };

inline DurableRootFormat parseDurableRootFormat(std::string_view bytes) {
  if (bytes == DO_ROOT_FORMAT_BYTES) return DurableRootFormat::LEGACY;
  if (bytes == DO_ROOT_MULTIPART_BYTES) return DurableRootFormat::MULTIPART;
  return DurableRootFormat::UNKNOWN;
}

}  // namespace coworkerd
