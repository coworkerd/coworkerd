#include "current-hint.h"

#include "record-json.h"

#include <capnp/message.h>

#include <charconv>
#include <stdexcept>

namespace coworkerd::state {
namespace {
std::string_view field(CurrentHint kind) {
  return kind == CurrentHint::TENANT ? "revision" : "sequence";
}
}  // namespace

std::string encodeCurrentHint(CurrentHint kind, uint64_t position) {
  if (!position) throw std::invalid_argument("missing hint position");
  return "{\"format\":2,\"" + std::string(field(kind)) + "\":\"" + std::to_string(position) + "\"}";
}

std::optional<uint64_t> decodeCurrentHint(CurrentHint kind, std::string_view bytes) {
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    auto tokens = decodeRecordJson(bytes, root);
    if (!tokens) return std::nullopt;
    auto fields = root.asReader().getObject();
    bool version = false;
    std::optional<uint64_t> position;
    for (auto i: kj::indices(fields)) {
      auto name = fields[i].getName();
      std::string_view key(name.begin(), name.size());
      auto value = fields[i].getValue();
      if (key == "format") {
        if (version || !value.isNumber() || exactInteger((*tokens)(value)) != 2) return std::nullopt;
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
