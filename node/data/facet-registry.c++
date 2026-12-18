#include "facet-registry.h"

#include "json.h"
#include "support.h"

#include <capnp/message.h>

#include <charconv>
#include <set>

namespace coworkerd::data {

std::string encodeFacet(const FacetName& facet, uint64_t format) {
  return "{\"format\":" + std::to_string(format) + ",\"parent\":" + std::to_string(facet.parent) +
      ",\"name\":\"" + jsonEscape(facet.name) + "\"}";
}

namespace {
// JsonValue converts numbers to double. Use the original integer tokens
// for the two identities so neither can round to a neighbouring value.
// The JSON decoder has already checked the structure and field order.
std::string_view nextField(std::string_view& rest) {
  unsigned nested = 0;
  while (!rest.empty()) {
    char c = rest.front();
    rest.remove_prefix(1);
    if (c == '"') {
      while (!rest.empty()) {
        auto ch = rest.front();
        rest.remove_prefix(1);
        if (ch == '"') break;
        if (ch == '\\' && !rest.empty()) rest.remove_prefix(1);
      }
    } else if (c == '[' || c == '{') {
      ++nested;
    } else if (c == ']' || c == '}') {
      if (!nested) break;
      --nested;
    } else if (!nested && c == ':') {
      auto start = rest.find_first_not_of(" \t\r\n");
      if (start == rest.npos) break;
      auto value = rest.substr(start);
      return value.substr(0, value.find_first_of(",} \t\r\n"));
    }
  }
  return {};
}

template <typename T>
bool readNumber(std::string_view token, T& out) {
  if (token.empty()) return false;
  auto end = token.data() + token.size();
  auto parsed = std::from_chars(token.data(), end, out);
  return parsed.ec == std::errc{} && parsed.ptr == end;
}
}  // namespace

std::optional<FacetName> decodeFacet(std::string_view bytes, uint64_t format) {
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    if (!root.isObject()) return std::nullopt;
    auto rest = bytes.substr(bytes.find('{') + 1);
    std::set<std::string_view> fields;
    FacetName entry{};
    for (auto field: root.asReader().getObject()) {
      auto key = field.getName();
      std::string_view name(key.begin(), key.size());
      if (!fields.insert(name).second) return std::nullopt;
      auto token = nextField(rest);
      auto value = field.getValue();
      if (name == "format") {
        uint64_t actual;
        if (!value.isNumber() || !readNumber(token, actual) || actual != format) return std::nullopt;
      } else if (name == "parent") {
        if (!value.isNumber() || !readNumber(token, entry.parent)) return std::nullopt;
      } else if (name == "name") {
        if (!value.isString()) return std::nullopt;
        auto text = value.getString();
        entry.name.assign(text.begin(), text.size());
      }
    }
    if (fields.contains("format") && fields.contains("parent") && fields.contains("name")) return entry;
  } catch (const kj::Exception&) {
    // Malformed input is distinct from a missing registration.
  }
  return std::nullopt;
}

}  // namespace coworkerd::data
