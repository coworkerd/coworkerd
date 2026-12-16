#pragma once

#include <kj/encoding.h>

#include <charconv>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace coworkerd::control {

struct ListQuery {
  uint32_t limit = 1000;
  std::string cursor;
};

// Take the raw query before conversion to a map. Split before form
// decoding, keeping literal '+', '&', '=' and '%' in opaque cursors.
inline std::optional<ListQuery> listQuery(std::string_view raw) {
  ListQuery result;
  bool limit = false, cursor = false;
  while (!raw.empty()) {
    auto end = raw.find('&');
    auto part = raw.substr(0, end);
    raw.remove_prefix(end == raw.npos ? raw.size() : end + 1);
    if (part.empty()) continue;
    auto equals = part.find('=');
    if (equals == part.npos) return {};
    auto name = kj::decodeWwwForm(kj::arrayPtr(part.data(), equals));
    auto value = kj::decodeWwwForm(kj::arrayPtr(part.data() + equals + 1, part.size() - equals - 1));
    if (name.hadErrors || value.hadErrors) return {};
    std::string_view field(name.begin(), name.size());
    if (field == "limit" && !limit) {
      auto [p, ec] = std::from_chars(value.begin(), value.end(), result.limit);
      if (ec != std::errc{} || p != value.end() || !result.limit || result.limit > 1000) return {};
      limit = true;
    } else if (field == "cursor" && !cursor) {
      result.cursor.assign(value.begin(), value.size());
      if (result.cursor.find('\0') != result.cursor.npos || kj::encodeUtf16(value.asArray()).hadErrors) return {};
      cursor = true;
    } else {
      return {};
    }
  }
  return result;
}

}  // namespace coworkerd::control
