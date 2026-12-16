#pragma once

#include "restore-source.h"
#include "json.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <charconv>

namespace coworkerd::data {

// The copy request names an existing reservation. No bookmark or
// destination data can be supplied by the peer.
inline std::optional<std::string> restoreOperation(std::string_view suffix, std::string_view body) {
  if (!suffix.starts_with("/restore/") || !body.empty()) return {};
  suffix.remove_prefix(std::string_view("/restore/").size());
  if (!state::validRestoreOperationId(suffix)) return {};
  return std::string(suffix);
}

// The authenticated path alone selects the source database. Accept
// exactly a time or one complete bookmark, never a JSON number.
inline RestoreAddress restoreAddress(const Database& source, std::string_view body) {
  capnp::MallocMessageBuilder message;
  auto json = message.initRoot<capnp::JsonValue>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), json);
  auto object = json.asReader();
  KJ_REQUIRE(object.isObject(), "expected a restore address");
  auto text = [&](const char* key) {
    auto value = coworkerd::json::field(object, key);
    KJ_REQUIRE(value.isString(), "expected a restore field");
    auto s = value.getString();
    return std::string(s.begin(), s.size());
  };
  auto decimal = [&](const char* key) {
    auto s = text(key);
    uint64_t number = 0;
    auto end = s.data() + s.size();
    auto parsed = std::from_chars(s.data(), end, number);
    KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == end, "invalid restore number");
    return number;
  };
  auto count = object.getObject().size();
  if (count == 1) {
    auto time = decimal("timestamp");
    KJ_REQUIRE(time <= INT64_MAX, "invalid restore time");
    return int64_t(time);
  }
  KJ_REQUIRE(count == 3, "ambiguous restore address");
  Bookmark point{source, decimal("through"), decimal("checksum"), text("imageSha256")};
  KJ_REQUIRE(point.through && (point.checksum >> 63) && point.hasImageDigest(), "invalid restore bookmark");
  return point;
}

// The destination's first file sets a permanent lower bound, even
// after pruning or a change of owner with an earlier clock.
inline bool beforeFirstFile(const RestoreAddress& address, std::optional<uint64_t> first) {
  auto time = std::get_if<int64_t>(&address);
  return time && first && (*time < 0 || uint64_t(*time) < *first);
}

inline std::string restorePointJson(const RestoreSnapshot& snapshot) {
  auto& point = snapshot.request.resolved;
  return "{\"namespaceId\":" + json::quote(point.database.object.namespaceId) +
      ",\"through\":\"" + std::to_string(point.through) + "\",\"checksum\":\"" +
      std::to_string(point.checksum) + "\",\"imageSha256\":" + json::quote(point.imageSha256) +
      ",\"writtenAtUnixMs\":\"" + std::to_string(snapshot.unixMs) + "\"}";
}

}  // namespace coworkerd::data
