#pragma once

#include "json.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string_view>

// JsonValue keeps numbers as binary64, so 1.00000000000000001 reads as 1 and
// 2^53 + 1 as 2^53. Readers of the bucket compare a format or a count by its
// original token instead (bucket-format.md, sections 4 and 4.1).
namespace coworkerd::state {

// The original token of each number in a decoded value. `text` is the input
// the value was decoded from; joining escaped surrogate pairs in strings
// first changes no number.
class NumberTokens {
public:
  NumberTokens(std::string_view text, json::Json::Reader root);
  // The token of a number within `root`; throws for any other value.
  std::string_view operator()(json::Json::Reader number) const;

private:
  std::map<const void*, std::string_view> tokens;
};

// The exact value of a JSON number token that is an integer from 0 through
// 2^64 - 1: "1", "1.0", "1e0" and "10e-1" are all 1. Nothing for a fraction
// such as "1.00000000000000001", a negative or larger value, or a spelling
// that is not JSON, such as "1." or "01".
std::optional<uint64_t> exactInteger(std::string_view token);
}  // namespace coworkerd::state
