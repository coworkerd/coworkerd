#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace coworkerd::state {

// §4.1. The key supplies the tenant or hostname. An unusable hint,
// including an unknown version, starts a full §5 directory listing.
enum class CurrentHint { TENANT, HOSTNAME };

std::string encodeCurrentHint(CurrentHint, uint64_t position);
std::optional<uint64_t> decodeCurrentHint(CurrentHint, std::string_view bytes);

}  // namespace coworkerd::state
