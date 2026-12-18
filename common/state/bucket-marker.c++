#include "bucket-marker.h"

#include "json.h"
#include "object-store.h"
#include "support.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <kj/encoding.h>
#include <openssl/rand.h>

#include <algorithm>
#include <charconv>
#include <map>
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

// The JSON decoder accepts literal control characters inside strings and
// numbers ending in a decimal point. Exclude both, including in ignored fields.
bool validTokens(std::string_view bytes) {
  if (bytes.find('\0') != bytes.npos) return false;
  bool quoted = false;
  for (size_t i = 0; i < bytes.size(); ++i) {
    auto c = bytes[i];
    if (quoted && c == '\\') ++i;  // The decoder validates the escape.
    else if (c == '"') quoted = !quoted;
    else if (quoted && static_cast<unsigned char>(c) < 0x20) return false;
    else if (!quoted && c == '.' && (i + 1 == bytes.size() || bytes[i + 1] < '0' || bytes[i + 1] > '9')) {
      return false;
    }
  }
  return !kj::encodeUtf16(kj::arrayPtr(bytes.data(), bytes.size())).hadErrors;
}

template <typename T, typename Read>
std::optional<T> decode(std::string_view bytes, std::initializer_list<std::string_view> known, Read read) {
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<Json>();
    if (!validTokens(bytes)) return std::nullopt;
    capnp::JsonCodec codec;
    codec.setMaxNestingDepth(128);
    codec.decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    if (!root.isObject()) return std::nullopt;
    std::set<std::string_view> names;
    std::optional<uint64_t> format;
    auto fields = root.asReader().getObject();
    for (auto i: kj::indices(fields)) {
      auto field = fields[i].getName();
      std::string_view name(field.begin(), field.size());
      if (name != "format" && std::ranges::find(known, name) == known.end()) continue;
      if (!names.insert(name).second) return std::nullopt;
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

// Retain only requested registrations, never the whole listing. A failed
// transport read rejects the promise, distinct from a confirmed absence.
struct Lookup {
  std::string name;
  std::optional<Feature> found;
};
kj::Promise<Error> readRound(MarkerStore& store, uint64_t supportedFormat,
    std::optional<Bucket> previous, Access access, const MemberFeatures& local,
    Lookup* lookup = nullptr, std::map<std::string, Feature>* unmatched = nullptr) {
  auto bucket = co_await store.read();
  if (co_await legacy(store)) co_return BucketError::LEGACY_MARKER;
  if (!bucket) co_return BucketError::MISSING;
  // Section 11: the marker can represent zero, but object data never starts on it.
  if (bucket->format == 0 || bucket->format != supportedFormat || !validId(bucket->clusterId))
    co_return BucketError::FORMAT;
  if (previous && *previous != *bucket) co_return BucketError::CHANGED;
  if (!local.clusterId.empty() && !sameCluster(*bucket, local)) co_return BucketError::WRONG_CLUSTER;

  Error error;
  auto registryAccess = access == Access::HASHED_OBJECT ? Access::READ : access;
  co_await store.visitFeatures([&](const Feature& feature) {
    if (error) return;
    if (feature.format != supportedFormat) error = BucketError::FORMAT;
    else error = checkFeatures(registryAccess, {&feature, 1}, local);
    if (lookup && feature.name == lookup->name) lookup->found = feature;
    if (unmatched && !error) {
      auto it = unmatched->find(feature.name);
      if (it != unmatched->end()) {
        error = checkFeatures(Access::HASHED_OBJECT, {&it->second, 1}, local, {&feature, 1});
        unmatched->erase(it);
      }
    }
  });
  if (error) co_return error;
  if (unmatched && !unmatched->empty()) co_return BucketError::FEATURE_NOT_READY;
  // The reader must not pin A after listing B. The adapter also binds
  // dispatch to the expected bucket, including while a PUT is outstanding.
  auto current = co_await store.read();
  if (!current) co_return BucketError::MISSING;
  if (*current != *bucket) co_return BucketError::CHANGED;
  if (co_await legacy(store)) co_return BucketError::LEGACY_MARKER;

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
  return decode<Bucket>(bytes, {"clusterId"}, [](Json::Reader object, uint64_t format) {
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
  return decode<Feature>(bytes, {"name", "kind"}, [](Json::Reader object, uint64_t format) {
    auto kind = text(object, "kind");
    KJ_REQUIRE(kind == "may-ignore" || kind == "must-understand", "invalid feature kind");
    Feature feature{text(object, "name"),
        kind == "may-ignore" ? Feature::MAY_IGNORE : Feature::MUST_UNDERSTAND, format};
    KJ_REQUIRE(validFeature(feature), "invalid feature name");
    return feature;
  });
}

Error checkFeatures(Access access, std::span<const Feature> features, const MemberFeatures& local,
    std::span<const Feature> registrations) {
  for (auto& feature: features) {
    if (!validFeature(feature)) return BucketError::FORMAT;
    if (access == Access::READ && feature.kind == Feature::MAY_IGNORE) continue;
    if (!local.known.contains(feature.name)) return BucketError::UNKNOWN_FEATURE;
    if (access == Access::HASHED_OBJECT && feature.kind != Feature::MUST_UNDERSTAND) {
      return BucketError::OPTIONAL_HASH_FIELD;
    }
    if (access == Access::HASHED_OBJECT && std::ranges::find(registrations, feature) == registrations.end()) {
      return BucketError::FEATURE_NOT_READY;
    }
  }
  return std::nullopt;
}

bool sameCluster(const Bucket& bucket, const MemberFeatures& peer) {
  return validId(bucket.clusterId) && bucket.clusterId == peer.clusterId;
}

bool canRegister(const Feature& feature, std::span<const MemberFeatures> members) {
  if (!validFeature(feature) || members.empty()) return false;
  Bucket expected{feature.format, members.front().clusterId};
  bool plane = false, tool = false;
  for (auto& member: members) {
    if (member.memberId.empty() || !sameCluster(expected, member) || !member.known.contains(feature.name)) {
      return false;
    }
    switch (member.role) {
      case MemberFeatures::NODE: break;
      case MemberFeatures::CONTROL_PLANE: plane = true; break;
      case MemberFeatures::TOOL: tool = true; break;
    }
  }
  return plane && tool;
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
  co_return co_await directory.bindAndFlush(kj::mv(next));
}

kj::Promise<bool> registrationActive(NodeDirectory& directory, NodeRegistration registration) {
  if (directory.boundNodeId() != registration.nodeId || !directory.recorded(registration)) co_return false;
  if ((co_await directory.newest(registration.nodeId)) != registration) co_return false;
  if (co_await directory.retired(registration.nodeId)) co_return false;
  co_return directory.activateIfCurrent(registration);
}

kj::Promise<Error> initialize(MarkerStore& store, Bucket proposal) {
  // No release admits a zero marker (section 11), and the create cannot be
  // undone, so a zero proposal is refused before anything is sent.
  if (proposal.format == 0 || !validId(proposal.clusterId)) co_return BucketError::FORMAT;
  if (!(co_await store.clusterEmpty())) co_return BucketError::NONEMPTY;
  // A lost reply may still have created the object. Never retry a PUT here.
  std::optional<kj::Exception> lost;
  try {
    if (!(co_await store.createOnce(proposal))) co_return BucketError::NONEMPTY;
  } catch (kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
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
  co_return co_await readRound(store, supportedFormat, kj::mv(previous), access, local);
}

kj::Promise<Error> checkHashedObject(MarkerStore& store, Bucket expected,
    MemberFeatures local, std::vector<Feature> extensions) {
  std::map<std::string, Feature> unmatched;
  for (auto& extension: extensions) {
    auto [it, inserted] = unmatched.emplace(extension.name, extension);
    if (!inserted && it->second != extension) co_return BucketError::FORMAT;
  }
  co_return co_await readRound(store, expected.format, expected, Access::READ, local, nullptr, &unmatched);
}

kj::Promise<Error> admitMember(MarkerStore& store, MemberAdmission& admission,
    Bucket expected, MemberFeatures local) {
  if (!sameCluster(expected, local) || local.memberId.empty()) co_return BucketError::WRONG_CLUSTER;
  if (!admission.heldFor(store, expected, local)) co_return BucketError::MEMBER_NOT_READY;
  if (auto error = co_await checkBucket(store, expected.format, expected, Access::READ, local)) co_return error;
  if (!admission.heldFor(store, expected, local)) co_return BucketError::MEMBER_NOT_READY;
  co_await admission.publish(kj::mv(expected), kj::mv(local));
  co_return std::nullopt;
}

kj::Promise<Error> registerFeature(MarkerStore& store, Feature feature, MemberFeatures tool,
    std::vector<MemberFeatures> members) {
  if (tool.role != MemberFeatures::TOOL || !canRegister(feature, members)) {
    co_return BucketError::MEMBER_NOT_READY;
  }
  const MemberFeatures* issuer = nullptr;
  for (auto& member: members) {
    if (member.role != tool.role || member.clusterId != tool.clusterId || member.memberId != tool.memberId) {
      continue;
    }
    if (issuer) co_return BucketError::MEMBER_NOT_READY;
    issuer = &member;
  }
  if (!issuer || issuer->known != tool.known) co_return BucketError::MEMBER_NOT_READY;
  Bucket expected{feature.format, tool.clusterId};
  Lookup lookup{feature.name};
  if (auto error = co_await readRound(store, feature.format, expected, Access::REWRITE, tool, &lookup)) {
    co_return error;
  }
  if (lookup.found) {
    if (*lookup.found != feature) co_return BucketError::CHANGED;
    co_return std::nullopt;
  }
  co_return co_await store.registerOnce(kj::mv(expected), kj::mv(feature), kj::mv(members));
}

FeatureObservation::FeatureObservation(Bucket bucket, Feature feature, MemberFeatures local, FeatureClock clock)
    : bucket(kj::mv(bucket)), feature(kj::mv(feature)), memberId(kj::mv(local.memberId)), role(local.role),
      observedMs((*clock)()), clock(kj::mv(clock)) {}

kj::Promise<std::variant<FeatureObservation, BucketError>> FeatureObservation::read(
    MarkerStore& store, Bucket expected, MemberFeatures local, Feature field, FeatureClock clock) {
  if (local.memberId.empty() || !sameCluster(expected, local)) co_return BucketError::WRONG_CLUSTER;
  if (!clock || !*clock) co_return BucketError::FEATURE_NOT_READY;
  Lookup lookup{field.name};
  if (auto error = co_await readRound(store, expected.format, expected, Access::READ, local, &lookup)) {
    co_return *error;
  }
  if (lookup.found != field) co_return BucketError::FEATURE_NOT_READY;
  co_return FeatureObservation(kj::mv(expected), kj::mv(field), kj::mv(local), kj::mv(clock));
}

kj::Promise<Error> checkFeatureWrite(MarkerStore& store, Bucket expected, MemberFeatures local,
    Access destination, Feature field, std::optional<FeatureObservation> evidence, uint64_t roundMs,
    FeatureClock monotonicMs, FeatureRule rule) {
  if (destination == Access::READ) co_return BucketError::FEATURE_NOT_READY;
  Lookup lookup{field.name};
  if (auto error = co_await readRound(store, expected.format, expected, Access::REWRITE, local, &lookup)) {
    co_return error;
  }
  if (!lookup.found) co_return BucketError::FEATURE_NOT_READY;
  if (auto error = checkFeatures(destination, {&field, 1}, local, {&*lookup.found, 1})) co_return error;
  if (!evidence || evidence->bucket != expected || evidence->feature != field ||
      evidence->memberId != local.memberId || evidence->role != local.role || !sameCluster(expected, local) ||
      lookup.found != field || !monotonicMs || !*monotonicMs || evidence->clock != monotonicMs) {
    co_return BucketError::FEATURE_NOT_READY;
  }
  auto now = (*monotonicMs)();
  if (now < evidence->observedMs || now - evidence->observedMs <= roundMs) {
    co_return BucketError::FEATURE_NOT_READY;
  }
  if (rule.requirement == FeatureRule::EVERY_MEMBER &&
      (!rule.observedByAll || !rule.observedByAll(expected, field))) {
    co_return BucketError::FEATURE_NOT_READY;
  }
  co_return std::nullopt;
}
}  // namespace coworkerd::state
