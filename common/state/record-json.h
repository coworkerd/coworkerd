#pragma once

#include "number-tokens.h"

#include <kj/encoding.h>

namespace coworkerd::state {

// Current hints and usage records. The tokens borrow the input and message.
// JsonCodec accepts literal controls inside strings. Escaped controls are
// ordinary string data, including in ignored fields.
inline std::optional<NumberTokens> decodeRecordJson(std::string_view bytes, json::Json::Builder root) {
  if (bytes.empty() || bytes.find('\0') != bytes.npos) return std::nullopt;
  auto input = kj::arrayPtr(bytes.data(), bytes.size());
  if (kj::encodeUtf16(input).hadErrors) return std::nullopt;
  bool quoted = false;
  for (size_t i = 0; i < bytes.size(); ++i) {
    char c = bytes[i];
    if (quoted && c == '\\') ++i;
    else if (c == '"') quoted = !quoted;
    else if (quoted && static_cast<unsigned char>(c) < 0x20) return std::nullopt;
  }
  try {
    capnp::JsonCodec().decodeRaw(input, root);
    if (!root.isObject()) return std::nullopt;
    return NumberTokens(bytes, root.asReader());
  } catch (const kj::Exception&) {
    return std::nullopt;
  }
}

}  // namespace coworkerd::state
