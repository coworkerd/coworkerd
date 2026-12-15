#include "usage-records.h"

#include "json-version.h"
#include "json.h"
#include "object-store.h"

#include <capnp/message.h>
#include <kj/encoding.h>

#include <charconv>
#include <cmath>
#include <format>

namespace coworkerd::state {
namespace {

template <typename Id>
std::string encode(const Id& id, const UsageCounts& c) {
  key(id);
  requireStorage(std::isfinite(c.cpuMs) && c.cpuMs >= 0 && std::isfinite(c.isolateMs) && c.isolateMs >= 0,
      "invalid usage time");
  std::string out = "{\"format\":1,\"nodeId\":" + json::quote(id.nodeId) + ",\"tenantId\":" +
      json::quote(id.tenantId) + ",\"hour\":" + json::quote(id.hour);
  if constexpr (requires { id.revision; }) out += ",\"revision\":\"" + std::to_string(id.revision) + "\"";
  return out + ",\"requests\":\"" + std::to_string(c.requests) + "\",\"logLines\":\"" +
      std::to_string(c.logLines) + "\",\"egressBytes\":\"" + std::to_string(c.egressBytes) +
      "\",\"cpuMs\":" + std::format("{}", c.cpuMs) + ",\"isolateMs\":" + std::format("{}", c.isolateMs) + "}";
}

std::string_view text(json::Json::Reader value) {
  requireStorage(value.isString(), "expected usage string");
  auto s = value.getString();
  return {s.begin(), s.size()};
}

uint64_t integer(json::Json::Reader value) {
  auto s = text(value);
  requireStorage(!s.empty() && (s.size() == 1 || s.front() != '0'), "invalid usage counter");
  uint64_t count;
  auto last = s.data() + s.size();
  auto [end, error] = std::from_chars(s.data(), last, count);
  requireStorage(error == std::errc{} && end == last, "invalid usage counter");
  return count;
}

double milliseconds(json::Json::Reader value) {
  requireStorage(value.isNumber() && std::isfinite(value.getNumber()) && value.getNumber() >= 0,
      "invalid usage time");
  return value.getNumber();
}

template <typename Id>
UsageCounts decode(const Id& id, std::string_view bytes) {
  key(id);
  requireStorage(!bytes.empty() && bytes.find('\0') == bytes.npos, "invalid usage record");
  auto input = kj::arrayPtr(bytes.data(), bytes.size());
  requireStorage(!kj::encodeUtf16(input).hadErrors, "invalid usage encoding");
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  try {
    capnp::JsonCodec().decodeRaw(input, root);
  } catch (const kj::Exception&) {
    failStorage("invalid usage JSON");
  }
  requireStorage(root.isObject(), "expected usage record");
  auto fields = root.asReader().getObject();
  auto index = [&](std::string_view field, bool required = true) {
    auto found = fields.size();
    for (auto i: kj::indices(fields)) {
      auto s = fields[i].getName();
      if (std::string_view(s.begin(), s.size()) != field) continue;
      requireStorage(found == fields.size(), "duplicate usage field");
      found = i;
    }
    requireStorage(!required || found != fields.size(), "missing usage field");
    return found;
  };
  auto get = [&](std::string_view name) { return fields[index(name)].getValue(); };
  auto version = index("format");
  requireStorage(fields[version].getValue().isNumber() && jsonVersion::versionOne(bytes, version),
      "unsupported usage format");
  requireStorage(text(get("nodeId")) == id.nodeId && text(get("tenantId")) == id.tenantId &&
      text(get("hour")) == id.hour, "wrong usage identity");
  if constexpr (requires { id.revision; }) {
    requireStorage(integer(get("revision")) == id.revision, "wrong usage revision");
  } else {
    requireStorage(index("revision", false) == fields.size(), "replacement cannot serve as proof");
  }
  return {integer(get("requests")), integer(get("logLines")), integer(get("egressBytes")),
      milliseconds(get("cpuMs")), milliseconds(get("isolateMs"))};
}
}  // namespace

std::string encodeUsageRecord(const UsageRowKey& id, const UsageCounts& c) { return encode(id, c); }
std::string encodeUsageRecord(const UsageProofKey& id, const UsageCounts& c) { return encode(id, c); }
UsageCounts decodeUsageRecord(const UsageRowKey& id, std::string_view bytes) { return decode(id, bytes); }
UsageCounts decodeUsageRecord(const UsageProofKey& id, std::string_view bytes) { return decode(id, bytes); }

}  // namespace coworkerd::state
