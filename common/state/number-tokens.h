#pragma once

#include "json.h"

#include <cstdint>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

// JsonValue keeps numbers as binary64, so 1.00000000000000001 reads as 1 and
// 2^53 + 1 as 2^53. Readers of the bucket compare a format or a count by its
// original token instead (bucket-format.md, sections 4 and 4.1).
namespace coworkerd::state {

// The original token of each number in a decoded value. `text` is the input
// the value was decoded from; joining escaped surrogate pairs in strings
// first changes no number. The constructor refuses a number that is not
// JSON, such as "1.", which the pinned decoder accepts (section 4).
class NumberTokens {
public:
  NumberTokens(std::string_view text, json::Json::Reader root);
  // The token of a number within `root`; throws for any other value.
  // The constructor scans the whole input to check every token. Lookups
  // in document order resume one walk, which scans the input once more.
  // A lookup of an earlier number, as a schema-order read of reordered
  // fields makes, indexes all numbers, 16 bytes each, for binary search.
  std::string_view operator()(json::Json::Reader number) const;

private:
  struct Frame {
    json::Json::Reader value;
    uint32_t next;
  };
  std::optional<json::Json::Reader> next() const;

  std::string_view text;
  json::Json::Reader root;
  size_t count = 0;
  mutable bool started = false;
  mutable std::vector<Frame> frames;  // the open arrays and objects of the walk
  mutable size_t at = 0;              // the end of the token last walked past
  mutable std::vector<std::pair<const void*, size_t>> index;
};

// The exact value of a JSON number token that is an integer from 0 through
// 2^64 - 1: "1", "1.0", "1e0" and "10e-1" are all 1. Nothing for a fraction
// such as "1.00000000000000001", a negative or larger value, or a spelling
// that is not JSON, such as "1." or "01".
std::optional<uint64_t> exactInteger(std::string_view token);

// Whether a token follows the JSON number grammar: "1.5e3" does, "1." and
// "01" do not.
bool jsonNumber(std::string_view token);

// Whether a JSON number token is an integer of 1 or more, of any size:
// "2", "2.0", "18446744073709551616" and "1e400" are; "0", "-1", "1.5" and
// "1." are not.
bool positiveInteger(std::string_view token);
}  // namespace coworkerd::state
