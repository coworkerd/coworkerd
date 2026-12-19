#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace coworkerd::state {

// An unusable hostname hint starts a full §5 claim directory listing.
std::string encodeCurrentHint(uint64_t sequence);
std::optional<uint64_t> decodeCurrentHint(std::string_view bytes);

}  // namespace coworkerd::state
