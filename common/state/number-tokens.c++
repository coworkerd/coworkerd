#include "number-tokens.h"

#include <capnp/any.h>
#include <kj/debug.h>

#include <algorithm>
#include <charconv>
#include <string>
#include <vector>

namespace coworkerd::state {
namespace {
// Each decoded value has its own data section, which holds the number.
const void* identity(json::Json::Reader value) {
  return capnp::AnyStruct::Reader(value).getDataSection().begin();
}

void assign(json::Json::Reader value, const std::vector<std::string_view>& found, size_t& next,
    std::map<const void*, std::string_view>& tokens) {
  if (value.isNumber()) {
    KJ_REQUIRE(next < found.size(), "JSON number without a token");
    tokens.emplace(identity(value), found[next++]);
  } else if (value.isArray()) {
    for (auto item : value.getArray()) assign(item, found, next, tokens);
  } else if (value.isObject()) {
    for (auto entry : value.getObject()) assign(entry.getValue(), found, next, tokens);
  }
}
}  // namespace

// Outside strings only a number starts with '-' or a digit. The decoder
// keeps fields and elements in input order, as this walk visits them.
NumberTokens::NumberTokens(std::string_view text, json::Json::Reader root) {
  std::vector<std::string_view> found;
  bool quoted = false;
  for (size_t i = 0; i < text.size(); ++i) {
    char c = text[i];
    if (quoted) {
      if (c == '\\') ++i;
      else if (c == '"') quoted = false;
    } else if (c == '"') {
      quoted = true;
    } else if (c == '-' || (c >= '0' && c <= '9')) {
      auto end = std::min(text.find_first_not_of("+-.0123456789eE", i), text.size());
      found.push_back(text.substr(i, end - i));
      i = end - 1;
    }
  }
  size_t next = 0;
  assign(root, found, next, tokens);
  KJ_REQUIRE(next == found.size(), "JSON token without a number");
}

std::string_view NumberTokens::operator()(json::Json::Reader number) const {
  KJ_REQUIRE(number.isNumber(), "expected a JSON number");
  auto it = tokens.find(identity(number));
  KJ_REQUIRE(it != tokens.end(), "JSON number of another value");
  return it->second;
}

std::optional<uint64_t> exactInteger(std::string_view token) {
  // -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?
  const auto size = token.size();
  auto digits = [&] {
    auto run = token.substr(0, std::min(token.find_first_not_of("0123456789"), token.size()));
    token.remove_prefix(run.size());
    return run;
  };
  bool negative = token.starts_with('-');
  if (negative) token.remove_prefix(1);
  auto whole = digits();
  if (whole.empty() || (whole.size() > 1 && whole.front() == '0')) return std::nullopt;
  std::string_view fraction;
  if (token.starts_with('.')) {
    token.remove_prefix(1);
    fraction = digits();
    if (fraction.empty()) return std::nullopt;
  }
  bool below = false;
  uint64_t exponent = 0;
  if (token.starts_with('e') || token.starts_with('E')) {
    token.remove_prefix(1);
    below = token.starts_with('-');
    if (below || token.starts_with('+')) token.remove_prefix(1);
    auto power = digits();
    if (power.empty()) return std::nullopt;
    auto parsed = std::from_chars(power.data(), power.data() + power.size(), exponent);
    if (parsed.ec != std::errc{}) exponent = UINT64_MAX;
  }
  if (!token.empty()) return std::nullopt;
  // The value is the significant digits times a power of ten.
  auto all = std::string(whole) + std::string(fraction);
  auto first = all.find_first_not_of('0');
  if (first == all.npos) return 0;
  if (negative) return std::nullopt;
  auto last = all.find_last_not_of('0');
  // A nonzero value moved further than the token is long is a fraction or
  // has more than 20 digits.
  if (exponent > size + 20) return std::nullopt;
  auto shift = (below ? -static_cast<int64_t>(exponent) : static_cast<int64_t>(exponent)) -
      static_cast<int64_t>(fraction.size()) + static_cast<int64_t>(all.size() - 1 - last);
  if (shift < 0 || static_cast<int64_t>(last - first + 1) + shift > 20) return std::nullopt;
  uint64_t value;
  auto parsed = std::from_chars(all.data() + first, all.data() + last + 1, value);
  if (parsed.ec != std::errc{}) return std::nullopt;
  for (; shift > 0; --shift) {
    if (value > UINT64_MAX / 10) return std::nullopt;
    value *= 10;
  }
  return value;
}
}  // namespace coworkerd::state
