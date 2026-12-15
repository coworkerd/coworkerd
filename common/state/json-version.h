#pragma once

#include <charconv>
#include <cstdint>
#include <string_view>

namespace coworkerd::state::jsonVersion {

// Compare with 1 before conversion to binary64. Exactly one significant
// digit may be nonzero. Its place must cancel the decimal exponent.
inline bool one(std::string_view token) {
  auto split = token.find_first_of("eE");
  auto mantissa = token.substr(0, split);
  auto point = mantissa.find('.');
  if (point == mantissa.npos) point = mantissa.size();
  auto digit = mantissa.find('1');
  if (digit == mantissa.npos || mantissa.find_first_not_of("0.") != digit ||
      mantissa.find_first_not_of("0.", digit + 1) != mantissa.npos) return false;
  int64_t exponent = 0;
  if (split != token.npos) {
    auto power = token.substr(split + 1);
    if (power.starts_with('+')) power.remove_prefix(1);
    auto end = power.data() + power.size();
    auto [p, ec] = std::from_chars(power.data(), end, exponent);
    if (ec != std::errc{} || p != end) return false;
  }
  return exponent == int64_t(digit) - int64_t(point) + (digit < point);
}

// JsonCodec supplies the structure and unescapes names. Locate the raw
// numeric token by the index of its top-level member. Nested values and
// colons inside strings do not count.
inline bool versionOne(std::string_view bytes, size_t index) {
  size_t depth = 0;
  bool quoted = false, match = false;
  for (size_t i = 0; i < bytes.size(); ++i) {
    char c = bytes[i];
    if (quoted && c == '\\') ++i;
    else if (c == '"') quoted = !quoted;
    else if (quoted) {
      if (static_cast<unsigned char>(c) < 0x20) return false;
    } else if (c == '{' || c == '[') ++depth;
    else if (c == '}' || c == ']') --depth;
    else if (c == '.' && (i + 1 == bytes.size() || bytes[i + 1] < '0' || bytes[i + 1] > '9')) return false;
    else if (depth == 1 && c == ':' && index-- == 0) {
      auto start = bytes.find_first_not_of(" \t\n\r", i + 1);
      auto end = bytes.find_first_of(" \t\n\r,}", start);
      if (end == bytes.npos) return false;
      match = one(bytes.substr(start, end - start));
    }
  }
  return match;
}

}  // namespace coworkerd::state::jsonVersion
