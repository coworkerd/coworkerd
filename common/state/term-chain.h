#pragma once

#include <charconv>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace coworkerd::state {

// Relative to one shard's terms/ prefix. Data files and alarm hints have
// their own term widths. Ignore unknown names even between the two keys.
struct TermPosition {
  uint32_t number;
  bool ended;
};

inline std::optional<TermPosition> parseTermPosition(std::string_view name) {
  bool ended = name.ends_with(".end");
  if (ended) name.remove_suffix(4);
  if (name.size() != 8 || name.find_first_not_of("0123456789abcdef") != name.npos) return {};
  uint32_t number;
  auto parsed = std::from_chars(name.data(), name.data() + name.size(), number, 16);
  if (parsed.ec != std::errc{} || !number) return {};
  return TermPosition{number, ended};
}

// Carry this state through the last page. A new complete scan starts
// afresh. Keep the validator and time of the term even at an ended tip.
struct TermChain {
  uint64_t number = 0;
  bool ended = true;
  bool damaged = false;
  std::string validator;
  uint64_t acquired = 0;

  void observe(TermPosition key, std::string_view etag, uint64_t modified) {
    if (key.number != number + ended || key.ended == ended) damaged = true;
    number = key.number;
    ended = key.ended;
    if (!ended) {
      validator = etag;
      acquired = modified;
    }
  }
};

}  // namespace coworkerd::state
