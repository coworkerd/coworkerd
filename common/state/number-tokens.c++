#include "number-tokens.h"

#include <capnp/any.h>
#include <kj/debug.h>

#include <algorithm>
#include <charconv>
#include <string>

namespace coworkerd::state {
namespace {
// Each decoded value has its own data section, which holds the number.
const void* identity(json::Json::Reader value) {
  return capnp::AnyStruct::Reader(value).getDataSection().begin();
}

struct Value {
  bool zero = false, negative = false, integer = false;
  std::optional<uint64_t> exact;  // an integer from 0 through 2^64 - 1
};

// -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?, and with `value` set the
// value's kind and exact integer.
std::optional<Value> parse(std::string_view token, bool value = true) {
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
  if (!value) return Value{};
  // The value is the significant digits times a power of ten.
  auto all = std::string(whole) + std::string(fraction);
  auto first = all.find_first_not_of('0');
  if (first == all.npos) return Value{true, negative, true, 0};
  auto last = all.find_last_not_of('0');
  // A nonzero value moved further than the token is long is a fraction
  // when moved down and has more than 20 digits when moved up.
  if (exponent > size + 20) return Value{false, negative, !below, std::nullopt};
  auto shift = (below ? -static_cast<int64_t>(exponent) : static_cast<int64_t>(exponent)) -
      static_cast<int64_t>(fraction.size()) + static_cast<int64_t>(all.size() - 1 - last);
  if (shift < 0) return Value{false, negative, false, std::nullopt};
  Value result{false, negative, true, std::nullopt};
  if (negative || static_cast<int64_t>(last - first + 1) + shift > 20) return result;
  uint64_t exact;
  auto parsed = std::from_chars(all.data() + first, all.data() + last + 1, exact);
  if (parsed.ec != std::errc{}) return result;
  for (; shift > 0; --shift) {
    if (exact > UINT64_MAX / 10) return result;
    exact *= 10;
  }
  result.exact = exact;
  return result;
}

// Calls `found(offset, token)` for each number token in document order
// until it returns true. Outside strings only a number starts with '-' or
// a digit.
template <typename Found>
void scan(std::string_view text, Found found) {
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
      if (found(i, text.substr(i, end - i))) return;
      i = end - 1;
    }
  }
}

// Calls `visit(number)` for each number in document order; the decoder
// keeps fields and elements in input order.
template <typename Visit>
void walk(json::Json::Reader value, Visit& visit) {
  if (value.isNumber()) visit(value);
  if (value.isArray()) {
    for (auto item : value.getArray()) walk(item, visit);
  } else if (value.isObject()) {
    for (auto entry : value.getObject()) walk(entry.getValue(), visit);
  }
}

std::string_view tokenAt(std::string_view text, size_t offset) {
  auto end = std::min(text.find_first_not_of("+-.0123456789eE", offset), text.size());
  return text.substr(offset, end - offset);
}
}  // namespace

NumberTokens::NumberTokens(std::string_view text, json::Json::Reader root): text(text), root(root) {
  scan(text, [&](size_t, std::string_view token) {
    KJ_REQUIRE(jsonNumber(token), "JSON number token is not JSON");
    ++count;
    return false;
  });
  size_t numbers = 0;
  auto counter = [&](json::Json::Reader) { ++numbers; };
  walk(root, counter);
  KJ_REQUIRE(numbers == count, "JSON numbers and tokens differ");
}

// The next number of the walk in document order.
std::optional<json::Json::Reader> NumberTokens::next() const {
  if (!started) {
    started = true;
    if (root.isNumber()) return root;
    if (root.isArray() || root.isObject()) frames.push_back({root, 0});
  }
  while (!frames.empty()) {
    auto& top = frames.back();
    auto array = top.value.isArray();
    auto size = array ? top.value.getArray().size() : top.value.getObject().size();
    if (top.next == size) {
      frames.pop_back();
      continue;
    }
    auto child = array ? top.value.getArray()[top.next] : top.value.getObject()[top.next].getValue();
    ++top.next;
    if (child.isNumber()) return child;
    if (child.isArray() || child.isObject()) frames.push_back({child, 0});
  }
  return std::nullopt;
}

std::string_view NumberTokens::operator()(json::Json::Reader number) const {
  KJ_REQUIRE(number.isNumber(), "expected a JSON number");
  auto target = identity(number);
  if (index.empty()) {
    while (auto value = next()) {
      std::optional<std::string_view> token;
      scan(text.substr(at), [&](size_t offset, std::string_view found) {
        token = found;
        at += offset + found.size();
        return true;
      });
      KJ_ASSERT(token.has_value());
      if (identity(*value) == target) return *token;
    }
    // An earlier number, or one of another value: index all numbers. Both
    // orders match one to one, as the constructor checked.
    index.reserve(count);
    auto adder = [&](json::Json::Reader value) { index.emplace_back(identity(value), 0); };
    walk(root, adder);
    size_t ordinal = 0;
    scan(text, [&](size_t offset, std::string_view) {
      index[ordinal++].second = offset;
      return false;
    });
    std::ranges::sort(index);
  }
  auto it = std::ranges::lower_bound(index, std::pair{target, size_t{0}});
  KJ_REQUIRE(it != index.end() && it->first == target, "JSON number of another value");
  return tokenAt(text, it->second);
}

std::optional<uint64_t> exactInteger(std::string_view token) {
  auto value = parse(token);
  if (!value || !value->integer || (value->negative && !value->zero)) return std::nullopt;
  return value->exact;
}

bool jsonNumber(std::string_view token) { return parse(token, false).has_value(); }

bool positiveInteger(std::string_view token) {
  auto value = parse(token);
  return value && value->integer && !value->zero && !value->negative;
}
}  // namespace coworkerd::state
