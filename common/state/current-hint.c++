#include "current-hint.h"

#include "record-json.h"

#include <capnp/message.h>

#include "keys.h"
#include <stdexcept>

namespace coworkerd::state {
std::string encodeCurrentHint(uint64_t sequence) {
  if (!sequence || sequence > MAX_COUNTER) throw std::invalid_argument("invalid hostname sequence");
  return "{\"format\":2,\"sequence\":" + std::to_string(sequence) + "}";
}

std::optional<uint64_t> decodeCurrentHint(std::string_view bytes) {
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
      } else if (key == "sequence") {
        if (position || !value.isNumber()) return std::nullopt;
        position = exactInteger((*tokens)(value));
        if (!position || !*position || *position > MAX_COUNTER) return std::nullopt;
      }
    }
    if (version) return position;
  } catch (const kj::Exception&) {
    // Malformed JSON cannot establish a starting position.
  }
  return std::nullopt;
}

}  // namespace coworkerd::state
