#include "current-hint.h"

#include "json.h"

#include <capnp/message.h>
#include <kj/encoding.h>

#include <charconv>
#include <stdexcept>

namespace coworkerd::state {
namespace {
std::string_view field(CurrentHint kind) {
  return kind == CurrentHint::TENANT ? "revision" : "sequence";
}

// Compare with 1 before conversion to binary64. Exactly one significant
// digit may be nonzero. Its place must cancel the decimal exponent.
bool one(std::string_view token) {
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
bool versionOne(std::string_view bytes, size_t index) {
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
}  // namespace

std::string encodeCurrentHint(CurrentHint kind, uint64_t position) {
  if (!position) throw std::invalid_argument("missing hint position");
  return "{\"format\":1,\"" + std::string(field(kind)) + "\":\"" + std::to_string(position) + "\"}";
}

std::optional<uint64_t> decodeCurrentHint(CurrentHint kind, std::string_view bytes) {
  try {
    if (bytes.empty() || bytes.find('\0') != bytes.npos) return std::nullopt;
    auto input = kj::arrayPtr(bytes.data(), bytes.size());
    if (kj::encodeUtf16(input).hadErrors) return std::nullopt;
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(input, root);
    if (!root.isObject()) return std::nullopt;
    auto fields = root.asReader().getObject();
    bool version = false;
    std::optional<uint64_t> position;
    for (auto i: kj::indices(fields)) {
      auto name = fields[i].getName();
      std::string_view key(name.begin(), name.size());
      auto value = fields[i].getValue();
      if (key == "format") {
        if (version || !value.isNumber() || !versionOne(bytes, i)) return std::nullopt;
        version = true;
      } else if (key == field(kind)) {
        if (position || !value.isString()) return std::nullopt;
        auto text = value.getString();
        if (!text.size() || text[0] == '0') return std::nullopt;
        uint64_t n;
        auto [end, ec] = std::from_chars(text.begin(), text.end(), n);
        if (ec != std::errc{} || end != text.end()) return std::nullopt;
        position = n;
      }
    }
    if (version) return position;
  } catch (const kj::Exception&) {
    // Malformed JSON cannot establish a starting position.
  }
  return std::nullopt;
}

}  // namespace coworkerd::state
