#include "bucket-marker.h"

#include "json.h"
#include "support.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <kj/encoding.h>
#include <openssl/rand.h>

#include <algorithm>
#include <charconv>
#include <stdexcept>

namespace coworkerd::state {
namespace {
using Error = std::optional<BucketError>;
using json::Json;

bool validId(std::string_view id) {
  return id.size() == 32 && id.find_first_not_of("0123456789abcdef") == id.npos;
}

bool validFeature(const Feature& feature) {
  if (feature.kind != Feature::MAY_IGNORE && feature.kind != Feature::MUST_UNDERSTAND) return false;
  try {
    key(FeatureKey{feature.name});
    return true;
  } catch (const std::invalid_argument&) {
    return false;
  }
}

// JsonValue represents numbers as doubles. Use its validated structure and
// field order, but read the format token exactly, even above 2^53. Count
// only top-level colons, skipping strings and nested optional fields.
uint64_t formatNumber(std::string_view bytes, unsigned index) {
  unsigned depth = 0;
  bool quoted = false;
  for (size_t i = 0; i < bytes.size(); ++i) {
    char c = bytes[i];
    if (quoted && c == '\\') ++i;
    else if (c == '"') quoted = !quoted;
    else if (quoted) continue;
    else if (c == '{' || c == '[') ++depth;
    else if (c == '}' || c == ']') --depth;
    else if (depth == 1 && c == ':' && index-- == 0) {
      auto start = bytes.find_first_not_of(" \t\n\r", i + 1);
      auto end = bytes.find_first_of(" \t\n\r,}", start);
      KJ_REQUIRE(end != bytes.npos, "unterminated bucket format");
      uint64_t result;
      auto parsed = std::from_chars(bytes.data() + start, bytes.data() + end, result);
      KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == bytes.data() + end, "invalid bucket format");
      return result;
    }
  }
  KJ_FAIL_REQUIRE("missing bucket format");
}

std::string text(Json::Reader object, const char* name) {
  auto value = json::field(object, name);
  KJ_REQUIRE(value.isString(), "expected a string", name);
  auto s = value.getString();
  return {s.begin(), s.size()};
}

template <typename T, typename Read>
std::optional<T> decode(std::string_view bytes, Read read) {
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    if (!root.isObject()) return std::nullopt;
    std::set<std::string_view> names;
    std::optional<uint64_t> format;
    auto fields = root.asReader().getObject();
    for (auto i: kj::indices(fields)) {
      auto name = fields[i].getName();
      if (!names.emplace(name.begin(), name.size()).second) return std::nullopt;
      if (name == "format") {
        if (!fields[i].getValue().isNumber()) return std::nullopt;
        format = formatNumber(bytes, i);
      }
    }
    if (format) return read(root.asReader(), *format);
  } catch (const kj::Exception&) {
    // Bad JSON or an invalid field.
  }
  return std::nullopt;
}

kj::Promise<bool> legacy(MarkerStore& store) {
  if (co_await store.exists(Marker::LEGACY_CLUSTER)) co_return true;
  co_return co_await store.exists(Marker::LEGACY_ROOT);
}

// The caller keeps the output alive across this whole round. A failed
// transport read rejects the promise, distinct from a confirmed absence.
kj::Promise<Error> readRound(MarkerStore& store, uint64_t supportedFormat,
    std::optional<Bucket> previous, Access access, const MemberFeatures& local,
    std::vector<Feature>& registered) {
  auto bucket = co_await store.read();
  if (co_await legacy(store)) co_return BucketError::LEGACY_MARKER;
  if (!bucket) co_return BucketError::MISSING;
  if (bucket->format != supportedFormat || !validId(bucket->clusterId)) co_return BucketError::FORMAT;
  if (previous && *previous != *bucket) co_return BucketError::CHANGED;
  if (!local.clusterId.empty() && !sameCluster(*bucket, local)) co_return BucketError::WRONG_CLUSTER;

  registered = co_await store.features();
  for (auto& feature: registered) {
    if (feature.format != supportedFormat) co_return BucketError::FORMAT;
  }
  if (auto error = checkFeatures(access, registered, local)) co_return error;

  // Do this after the last await. A concurrent first join may have pinned
  // another cluster while the feature listing was in flight.
  auto saved = store.localClusterId();
  if (saved && *saved != bucket->clusterId) co_return BucketError::WRONG_CLUSTER;
  if (!saved) store.rememberClusterId(bucket->clusterId);
  co_return std::nullopt;
}
}  // namespace

Bucket newBucket(uint64_t supportedFormat) {
  kj::byte id[16];
  KJ_REQUIRE(RAND_bytes(id, sizeof(id)) == 1, "cannot draw cluster id");
  return {supportedFormat, kj::encodeHex(kj::arrayPtr(id, sizeof(id))).cStr()};
}

std::string encodeBucket(const Bucket& bucket) {
  KJ_REQUIRE(validId(bucket.clusterId), "invalid cluster id");
  return "{\"format\":" + std::to_string(bucket.format) + ",\"clusterId\":\"" + bucket.clusterId + "\"}";
}

std::string formatOnlyBody(uint64_t format) {
  return "{\"format\":" + std::to_string(format) + "}";
}

std::optional<Bucket> decodeBucket(std::string_view bytes) {
  return decode<Bucket>(bytes, [](Json::Reader object, uint64_t format) {
    auto id = text(object, "clusterId");
    KJ_REQUIRE(validId(id), "invalid cluster id");
    return Bucket{format, kj::mv(id)};
  });
}

std::string encodeFeature(const Feature& feature) {
  KJ_REQUIRE(validFeature(feature), "invalid feature");
  auto kind = feature.kind == Feature::MAY_IGNORE ? "may-ignore" : "must-understand";
  return "{\"format\":" + std::to_string(feature.format) + ",\"name\":\"" + feature.name +
      "\",\"kind\":\"" + kind + "\"}";
}

std::optional<Feature> decodeFeature(std::string_view bytes) {
  return decode<Feature>(bytes, [](Json::Reader object, uint64_t format) {
    auto kind = text(object, "kind");
    KJ_REQUIRE(kind == "may-ignore" || kind == "must-understand", "invalid feature kind");
    Feature feature{text(object, "name"),
        kind == "may-ignore" ? Feature::MAY_IGNORE : Feature::MUST_UNDERSTAND, format};
    KJ_REQUIRE(validFeature(feature), "invalid feature name");
    return feature;
  });
}

Error checkFeatures(Access access, std::span<const Feature> registered, const MemberFeatures& local) {
  for (auto& feature: registered) {
    if (!validFeature(feature)) return BucketError::FORMAT;
    if (access == Access::READ && feature.kind == Feature::MAY_IGNORE) continue;
    if (!local.known.contains(feature.name)) return BucketError::UNKNOWN_FEATURE;
  }
  return std::nullopt;
}

bool sameCluster(const Bucket& bucket, const MemberFeatures& peer) {
  return validId(bucket.clusterId) && bucket.clusterId == peer.clusterId;
}

bool canRegister(const Feature& feature, std::span<const MemberFeatures> members) {
  if (!validFeature(feature) || members.empty()) return false;
  Bucket expected{feature.format, members.front().clusterId};
  bool node = false, plane = false, tool = false;
  for (auto& member: members) {
    if (member.memberId.empty() || !sameCluster(expected, member) || !member.known.contains(feature.name)) {
      return false;
    }
    switch (member.role) {
      case MemberFeatures::NODE: node = true; break;
      case MemberFeatures::CONTROL_PLANE: plane = true; break;
      case MemberFeatures::TOOL: tool = true; break;
    }
  }
  return node && plane && tool;
}

kj::Promise<bool> prepareRegistration(NodeDirectory& directory, NodeRegistration next) {
  if (!nodeIdName(next.nodeId) || next.instance.empty() || next.epoch == 0) co_return false;
  auto bound = directory.boundNodeId();
  if (bound && *bound != next.nodeId) co_return false;
  auto newest = co_await directory.newest(next.nodeId);
  if (newest) {
    if (!bound || newest->nodeId != next.nodeId || !directory.recorded(*newest)) co_return false;
    if (newest->epoch >= next.epoch && *newest != next) co_return false;
  }
  if (co_await directory.retired(next.nodeId)) co_return false;
  co_await directory.bindAndFlush(kj::mv(next));
  co_return true;
}

kj::Promise<Error> initialize(MarkerStore& store, Bucket proposal) {
  if (!validId(proposal.clusterId)) co_return BucketError::FORMAT;
  if (!(co_await store.clusterEmpty())) co_return BucketError::NONEMPTY;
  // A lost reply may still have created the object. Never retry a PUT here.
  std::optional<kj::Exception> lost;
  try {
    if (!(co_await store.createOnce(proposal))) co_return BucketError::NONEMPTY;
  } catch (kj::Exception& error) {
    lost.emplace(kj::mv(error));
  }
  auto winner = co_await store.read();
  if (!winner && lost) kj::throwRecoverableException(kj::mv(*lost));
  if (!winner) co_return BucketError::MISSING;
  if (*winner != proposal) co_return BucketError::CHANGED;
  if (co_await legacy(store)) co_return BucketError::LEGACY_MARKER;
  co_return std::nullopt;
}

kj::Promise<Error> checkBucket(MarkerStore& store, uint64_t supportedFormat,
    std::optional<Bucket> previous, Access access, MemberFeatures local) {
  std::vector<Feature> registered;
  co_return co_await readRound(store, supportedFormat, kj::mv(previous), access, local, registered);
}

kj::Promise<Error> registerFeature(MarkerStore& store, Feature feature, std::vector<MemberFeatures> members) {
  if (!canRegister(feature, members)) co_return BucketError::MEMBER_NOT_READY;
  std::vector<Feature> registered;
  if (auto error = co_await readRound(store, feature.format, std::nullopt, Access::READ,
          members.front(), registered)) co_return error;
  for (auto& member: members) {
    auto access = member.role == MemberFeatures::NODE ? Access::READ : Access::REWRITE;
    if (auto error = checkFeatures(access, registered, member)) co_return error;
  }
  for (auto& existing: registered) {
    if (existing.name == feature.name) {
      if (existing != feature) co_return BucketError::CHANGED;
      co_return std::nullopt;
    }
  }
  co_await store.registerOnce(kj::mv(feature));
  co_return std::nullopt;
}

kj::Promise<Error> checkFeatureWrite(MarkerStore& store, Bucket expected, MemberFeatures local,
    Feature field, std::optional<FeatureObservation> evidence, uint64_t roundMs,
    std::function<uint64_t()> monotonicMs) {
  std::vector<Feature> registered;
  if (auto error = co_await readRound(store, expected.format, expected, Access::REWRITE, local, registered)) {
    co_return error;
  }
  if (!evidence || evidence->bucket != expected || evidence->feature != field ||
      std::ranges::find(registered, field) == registered.end() || !monotonicMs) {
    co_return BucketError::FEATURE_NOT_READY;
  }
  auto now = monotonicMs();
  if (now < evidence->observedMs || now - evidence->observedMs <= roundMs) {
    co_return BucketError::FEATURE_NOT_READY;
  }
  co_return std::nullopt;
}
}  // namespace coworkerd::state
