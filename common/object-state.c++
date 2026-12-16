#include "object-state.h"
#include "state/deployment-status.h"
#include "state/keys.h"
#include "json.h"
#include "log-cleaning.h"
#include "tenancy.h"
#include "tenant-manifest.h"
#include "support.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/debug.h>
#include <openssl/rand.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cctype>
#include <ctime>
#include <set>
#include <sstream>
#include <variant>

namespace coworkerd {
namespace {
std::string padded(uint64_t value) {
  const auto digits = std::to_string(value);
  return std::string(REVISION_DIGITS - digits.size(), '0') + digits;
}
// A key segment that is exactly a 20-digit epoch, or none.
std::optional<uint64_t> epochSegment(std::string_view text) {
  if (text.size() != REVISION_DIGITS) return std::nullopt;
  uint64_t value = 0;
  for (char c : text) {
    if (!std::isdigit(static_cast<unsigned char>(c))) return std::nullopt;
    const uint64_t digit = c - '0';
    if (value > (UINT64_MAX - digit) / 10) return std::nullopt;
    value = value * 10 + digit;
  }
  if (value == 0) return std::nullopt;
  return value;
}
}  // namespace

std::string revisionKey(const std::string& prefix, uint64_t revision) {
  return prefix + '/' + padded(revision);
}

std::optional<uint64_t> parseRevision(const std::string& key, const std::string& prefix) {
  if (key.size() != prefix.size() + 1 + REVISION_DIGITS || !key.starts_with(prefix) || key[prefix.size()] != '/')
    return std::nullopt;
  return epochSegment(std::string_view(key).substr(prefix.size() + 1));
}

uint64_t latestRevision(const ObjectListing& listing, const std::string& prefix) {
  uint64_t latest = 0;
  for (const auto& object : listing.objects) {
    if (auto revision = parseRevision(object.key, prefix)) latest = std::max(latest, *revision);
  }
  return latest;
}

kj::Promise<AppendResult> appendRevision(ObjectStore& store, kj::Timer& timer, std::string prefix, std::string bytes,
    uint32_t maxAttempts) {
  KJ_REQUIRE(maxAttempts > 0, "a revision sequence needs at least one attempt");
  for (uint32_t attempt = 1;; ++attempt) {
    auto listing = co_await store.list(prefix + '/');
    const auto next = latestRevision(listing, prefix) + 1;
    auto result = co_await store.create(revisionKey(prefix, next), bytes);
    if (result.created) co_return AppendResult{next, attempt, result.dateUnixMs};
    if (attempt >= maxAttempts)
      failConflict("revision sequence " + prefix + ": every attempt met a revision another writer created first (" +
          std::to_string(attempt) + " attempts)");
    uint32_t random = 0;
    KJ_REQUIRE(RAND_bytes(reinterpret_cast<unsigned char*>(&random), sizeof(random)) == 1, "cannot draw a retry pause");
    const uint32_t ceiling = std::min<uint32_t>(160, 5u << std::min<uint32_t>(attempt, 5));
    co_await timer.afterDelay((5 + random % (ceiling - 4)) * kj::MILLISECONDS);
  }
}

kj::Promise<std::optional<uint64_t>> readHintRevision(ObjectStore& store, std::string hintKey) {
  auto response = co_await store.get(hintKey);
  if (response.status == 404) co_return std::nullopt;
  requireStorage(response.status == 200, "object store read failed: HTTP " + std::to_string(response.status) + " (" + hintKey + ")");
  co_return parseHint(response.bytes);
}

kj::Promise<LatestRevision> readLatestRevision(ObjectStore& store, std::string prefix, std::string hintKey, uint64_t floor,
    bool probe) {
  LatestRevision result;
  auto hint = co_await readHintRevision(store, hintKey);
  auto listLatest = [&]() -> kj::Promise<uint64_t> {
    result.listed = true;
    co_return latestRevision(co_await store.list(prefix + '/'), prefix);
  };
  uint64_t candidate = hint && *hint >= floor ? *hint : co_await listLatest();
  if (candidate) {
    auto object = co_await store.get(revisionKey(prefix, candidate));
    // A hint can name a revision that is gone (pruned after a late hint): the listing has the latest.
    if (object.status == 404 && !result.listed) {
      candidate = co_await listLatest();
      if (candidate) object = co_await store.get(revisionKey(prefix, candidate));
    }
    if (candidate) {
      requireStorage(object.status == 200, "object store read failed: HTTP " + std::to_string(object.status) + " (" +
          revisionKey(prefix, candidate) + ")");
      result.bytes = std::move(object.bytes);
    }
  }
  if (probe) {
    while (true) {
      auto next = co_await store.get(revisionKey(prefix, candidate + 1));
      if (next.status == 404) break;
      requireStorage(next.status == 200, "object store read failed: HTTP " + std::to_string(next.status) + " (" +
          revisionKey(prefix, candidate + 1) + ")");
      ++candidate;
      result.bytes = std::move(next.bytes);
    }
  }
  result.revision = candidate;
  co_return result;
}

kj::Promise<uint64_t> publishHint(ObjectStore& store, std::string prefix, std::string hintKey, uint64_t revision) {
  co_await store.put(hintKey, hintJson(revision));
  uint64_t latest = revision;
  while (co_await store.exists(revisionKey(prefix, latest + 1))) ++latest;
  if (latest != revision) co_await store.put(hintKey, hintJson(latest));
  co_return latest;
}

kj::Promise<void> pruneRevision(ObjectStore& store, std::string prefix, uint64_t revision, uint64_t keep) {
  if (keep == 0 || revision <= keep) co_return;
  co_await store.remove(revisionKey(prefix, revision - keep));
}

uint64_t realClockUnixMs() {
  timespec now{};
  KJ_REQUIRE(clock_gettime(CLOCK_REALTIME, &now) == 0, "cannot read the real-time clock");
  return static_cast<uint64_t>(now.tv_sec) * 1000 + static_cast<uint64_t>(now.tv_nsec) / 1000000;
}

ClockCheck checkClock(const ClockSample& sample, uint32_t toleranceMs) {
  ClockCheck check;
  check.readable = sample.dateUnixMs > 0;
  if (!check.readable) return check;
  const auto date = static_cast<int64_t>(sample.dateUnixMs);
  const auto sent = static_cast<int64_t>(sample.sentUnixMs), received = static_cast<int64_t>(sample.receivedUnixMs);
  check.minSkewMs = date - received;
  check.maxSkewMs = date + 1000 - sent;
  check.skewMs = date + 500 - (sent + received) / 2;
  const auto tolerance = static_cast<int64_t>(toleranceMs);
  check.exceeds = check.minSkewMs > tolerance || check.maxSkewMs < -tolerance;
  return check;
}

std::string memberPrefix(const std::string& nodeId) { return std::string(MEMBERS_PREFIX) + nodeId + '/'; }
std::string memberEpochsPrefix(const std::string& nodeId) { return memberPrefix(nodeId) + "epochs"; }
std::string memberRegistrationKey(const std::string& nodeId, uint64_t epoch) {
  return revisionKey(memberEpochsPrefix(nodeId), epoch);
}
std::string memberHeartbeatKey(const std::string& nodeId, uint64_t epoch) { return memberPrefix(nodeId) + padded(epoch); }
std::string memberDrainKey(const std::string& nodeId, uint64_t epoch) { return memberHeartbeatKey(nodeId, epoch) + ".draining"; }
std::string memberSuspectsKey(const std::string& nodeId, uint64_t epoch) { return memberHeartbeatKey(nodeId, epoch) + ".suspects"; }
std::string memberSummaryKey(const std::string& nodeId, uint64_t epoch) { return memberHeartbeatKey(nodeId, epoch) + ".summary"; }
std::string memberProbePrefix(const std::string& nodeId) { return memberPrefix(nodeId) + "probe/"; }
std::string controlPlaneRegistrationKey(const std::string& id) { return std::string(CONTROL_PLANE_KEY_PREFIX) + id; }

std::optional<std::string> parseControlPlaneKey(std::string_view key) {
  const std::string_view prefix(CONTROL_PLANE_KEY_PREFIX);
  if (!key.starts_with(prefix)) return std::nullopt;
  const auto id = key.substr(prefix.size());
  if (id.empty() || id.size() > 128 || id.find('/') != std::string_view::npos) return std::nullopt;
  std::string text(id);
  if (!safeName(text) || text == "." || text == "..") return std::nullopt;
  return text;
}

std::map<std::string, ListedNode> readMemberListing(const ObjectListing& listing, uint64_t* ignored) {
  std::map<std::string, ListedNode> nodes;
  const std::string_view root(MEMBERS_PREFIX);
  const auto tools = state::toolPrefix();
  for (const auto& object : listing.objects) {
    const std::string_view key(object.key);
    if (parseControlPlaneKey(key).has_value()) continue;
    const auto slash = key.find('/', root.size());
    if (slash == key.npos && key.starts_with(tools) && state::parseKey(key)) continue;
    const bool rooted = key.starts_with(root) && slash != std::string_view::npos;
    const std::string id(rooted ? key.substr(root.size(), slash - root.size()) : std::string_view());
    const auto rest = rooted ? key.substr(slash + 1) : std::string_view();
    std::optional<uint64_t> epoch;
    enum { REGISTRATION, HEARTBEAT, DRAINING, SUSPECTS, SUMMARY, NONE } kind = NONE;
    if (rooted && safeName(id) && id != "." && id != "..") {
      if (rest.starts_with("epochs/")) { epoch = epochSegment(rest.substr(7)); kind = REGISTRATION; }
      else if (rest.ends_with(".draining")) { epoch = epochSegment(rest.substr(0, rest.size() - 9)); kind = DRAINING; }
      else if (rest.ends_with(".suspects")) { epoch = epochSegment(rest.substr(0, rest.size() - 9)); kind = SUSPECTS; }
      else if (rest.ends_with(".summary")) { epoch = epochSegment(rest.substr(0, rest.size() - 8)); kind = SUMMARY; }
      else if (rest.starts_with("probe/")) { if (ignored) ++*ignored; continue; }
      else { epoch = epochSegment(rest); kind = HEARTBEAT; }
    }
    if (!epoch || kind == NONE) { if (ignored) ++*ignored; continue; }
    auto& node = nodes[id];
    node.id = id;
    auto& listed = node.epochs[*epoch];
    listed.epoch = *epoch;
    if (kind == REGISTRATION) { listed.registered = true; listed.registeredUnixMs = object.lastModifiedUnixMs; }
    else if (kind == HEARTBEAT) {
      listed.heartbeat = true;
      listed.heartbeatUnixMs = object.lastModifiedUnixMs;
      listed.pageDateUnixMs = object.pageDateUnixMs;
    } else if (kind == DRAINING) { listed.draining = true; listed.drainKeyUnixMs = object.lastModifiedUnixMs; }
    else if (kind == SUSPECTS) {
      listed.suspects = true;
      listed.suspectsUnixMs = object.lastModifiedUnixMs;
      listed.suspectsEtag = object.etag;
    } else {
      listed.summary = true;
      listed.summaryUnixMs = object.lastModifiedUnixMs;
      listed.summaryPageDateUnixMs = object.pageDateUnixMs;
      listed.summaryEtag = object.etag;
    }
  }
  return nodes;
}

std::vector<LiveMember> liveMembers(const std::map<std::string, ListedNode>& nodes, uint32_t ttlSeconds, uint32_t graceMs) {
  std::vector<LiveMember> live;
  const auto limit = static_cast<int64_t>(ttlSeconds) * 1000 + graceMs;
  for (const auto& [id, node] : nodes) {
    for (auto it = node.epochs.rbegin(); it != node.epochs.rend(); ++it) {
      const auto& epoch = it->second;
      if (!epoch.heartbeat) continue;
      // Without a Date header there is no age to judge by: the heartbeat counts as live.
      const int64_t age = epoch.pageDateUnixMs
          ? static_cast<int64_t>(epoch.pageDateUnixMs) - static_cast<int64_t>(epoch.heartbeatUnixMs) : 0;
      if (age > limit) continue;
      live.push_back({id, epoch.epoch, epoch.heartbeatUnixMs, age, epoch.draining});
      break;
    }
  }
  return live;
}

IdentityUse identityUse(const ListedNode& node, uint64_t dateUnixMs, uint32_t ttlSeconds) {
  IdentityUse use;
  uint64_t latestRegistered = 0;
  for (const auto& [number, epoch] : node.epochs) {
    if (epoch.heartbeat && epoch.heartbeatUnixMs > use.freshestUnixMs) {
      use.freshestUnixMs = epoch.heartbeatUnixMs;
      use.freshestEpoch = number;
    }
    if (epoch.registered) latestRegistered = number;
  }
  if (latestRegistered) {
    const auto& registered = node.epochs.at(latestRegistered);
    if (registered.registeredUnixMs > use.freshestUnixMs) {
      use.freshestUnixMs = registered.registeredUnixMs;
      use.freshestEpoch = latestRegistered;
    }
  }
  if (!use.freshestUnixMs) return use;
  use.ageMs = static_cast<int64_t>(dateUnixMs) - static_cast<int64_t>(use.freshestUnixMs);
  use.inUse = use.ageMs < static_cast<int64_t>(ttlSeconds) * 1000;
  return use;
}

std::string memberRecordJson(const MemberRecord& record) {
  using json::quote;
  return "{\"nodeId\":" + quote(record.nodeId) + ",\"epoch\":" + quote(std::to_string(record.epoch)) +
      ",\"address\":" + quote(record.address) + ",\"startedAtUnixMs\":" + std::to_string(record.startedAtUnixMs) +
      ",\"state\":" + quote(record.state) + ",\"writtenAtUnixMs\":" + std::to_string(record.writtenAtUnixMs) +
      ",\"instance\":" + quote(record.instance) + ",\"durableProcesses\":" + std::to_string(record.durableProcesses) +
      ",\"peerCapabilities\":" + quote(std::to_string(record.peerCapabilities)) +
      ",\"interNodeGeneration\":" + std::to_string(record.interNodeGeneration) + "}";
}

std::optional<MemberRecord> parseMemberRecord(const std::string& bytes, std::string* error) {
  try {
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), json);
    auto reader = json.asReader();
    MemberRecord record;
    bool generationSeen = false;
    std::set<std::string_view> identity;
    for (auto entry : reader.getObject()) {
      auto name = std::string_view(entry.getName().begin(), entry.getName().size());
      if (name == "instance" || name == "nodeId" || name == "epoch" || name == "state") {
        auto value = entry.getValue();
        KJ_REQUIRE(identity.insert(name).second && value.isString() &&
            std::string_view(value.getString().begin(), value.getString().size()).find('\0') == std::string_view::npos,
            "invalid member identity");
      }
      if (entry.getName() != "interNodeGeneration") continue;
      auto value = entry.getValue();
      KJ_REQUIRE(!generationSeen && value.isNumber(), "invalid member interNodeGeneration");
      const double number = value.getNumber();
      KJ_REQUIRE(std::isfinite(number) && number >= 0 && number <= UINT32_MAX && std::floor(number) == number,
          "invalid member interNodeGeneration");
      record.interNodeGeneration = static_cast<uint32_t>(number);
      generationSeen = true;
    }
    record.nodeId = json::text(reader, "nodeId");
    const auto epoch = json::text(reader, "epoch");
    KJ_REQUIRE(safeName(record.nodeId), "invalid member nodeId");
    KJ_REQUIRE(!epoch.empty() && epoch.size() <= 20 && std::all_of(epoch.begin(), epoch.end(),
        [](unsigned char c) { return std::isdigit(c); }), "invalid member epoch");
    record.epoch = std::stoull(epoch);
    KJ_REQUIRE(record.epoch > 0, "invalid member epoch");
    record.instance = json::text(reader, "instance");
    KJ_REQUIRE(!record.instance.empty(), "a member record without its instance");
    if (auto address = json::field(reader, "address"); address.isString()) record.address = address.getString().cStr();
    if (auto state = json::field(reader, "state"); state.isString()) record.state = state.getString().cStr();
    KJ_REQUIRE(record.state == "active" || record.state == "draining", "invalid member state");
    for (auto [name, target] : {std::pair{"startedAtUnixMs", &record.startedAtUnixMs},
        std::pair{"writtenAtUnixMs", &record.writtenAtUnixMs}}) {
      auto value = json::field(reader, name);
      if (value.isNumber() && value.getNumber() > 0) *target = static_cast<uint64_t>(value.getNumber());
    }
    if (auto durable = json::field(reader, "durableProcesses"); durable.isNumber()) {
      KJ_REQUIRE(durable.getNumber() >= 0 && durable.getNumber() <= 64, "invalid member durableProcesses");
      record.durableProcesses = static_cast<uint32_t>(durable.getNumber());
    }
    if (auto capabilities = json::field(reader, "peerCapabilities"); capabilities.isString()) {
      const auto text = capabilities.getString();
      record.peerCapabilities = parsePeerCapabilities(std::string_view(text.begin(), text.size())).value_or(0) &
          KNOWN_PEER_CAPABILITIES;
    }
    return record;
  } catch (const kj::Exception& exception) {
    if (error) *error = exception.getDescription().cStr();
    return std::nullopt;
  }
}

kj::Promise<std::vector<StoreMember>> readStoreMembers(ObjectStore& store, uint32_t ttlSeconds, uint32_t graceMs,
    StoreMemberCache* cache) {
  auto listing = co_await store.list(MEMBERS_PREFIX);
  auto nodes = readMemberListing(listing);
  std::vector<StoreMember> members;
  std::set<std::pair<std::string, uint64_t>> seen;
  for (const auto& live : liveMembers(nodes, ttlSeconds, graceMs)) {
    const std::pair<std::string, uint64_t> name{live.id, live.epoch};
    seen.insert(name);
    std::optional<MemberRecord> record;
    if (cache) if (auto found = cache->find(name); found != cache->end()) record = found->second;
    if (!record) {
      auto response = co_await store.get(memberHeartbeatKey(live.id, live.epoch));
      if (response.status == 200) record = parseMemberRecord(response.bytes);
      if (record && (record->nodeId != live.id || record->epoch != live.epoch || record->address.empty() ||
          record->address.find(':') == std::string::npos || record->address.find("://") != std::string::npos)) record.reset();
      if (!record) continue;
      if (cache) (*cache)[name] = *record;
    }
    const auto& listedEpoch = nodes.at(live.id).epochs.at(live.epoch);
    StoreMember entry{live.id, record->address, live.draining ? "draining" : "active", live.epoch, record->startedAtUnixMs,
        live.heartbeatUnixMs, live.ageMs};
    if (listedEpoch.summary) {
      entry.hasSummary = true;
      entry.summaryUnixMs = listedEpoch.summaryUnixMs;
      const uint64_t date = listedEpoch.summaryPageDateUnixMs ? listedEpoch.summaryPageDateUnixMs : listedEpoch.pageDateUnixMs;
      const int64_t rawAge = date > 0
          ? static_cast<int64_t>(date) - static_cast<int64_t>(listedEpoch.summaryUnixMs) : 0;
      entry.summaryAgeMs = std::max<int64_t>(0, rawAge);
      entry.summaryEtag = listedEpoch.summaryEtag;
    }
    if (listedEpoch.suspects) {
      entry.hasSuspects = true;
      entry.suspectsEtag = listedEpoch.suspectsEtag;
    }
    members.push_back(std::move(entry));
  }
  if (cache) std::erase_if(*cache, [&](const auto& entry) { return !seen.contains(entry.first); });
  co_return members;
}

namespace {

std::string formatIsoUtc(uint64_t unixMs) {
  const auto seconds = static_cast<time_t>(unixMs / 1000);
  std::tm utc{};
  gmtime_r(&seconds, &utc);
  char buf[32] = {};
  std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &utc);
  return buf;
}

std::string pickJsonFields(capnp::JsonValue::Reader object, std::initializer_list<const char*> names,
    bool includeNull = false) {
  std::string picked = "{";
  if (object.isObject()) {
    for (auto name : names) {
      auto value = json::field(object, name);
      if (value.isNull() && !includeNull) continue;
      picked += std::string(picked.size() > 1 ? "," : "") + "\"" + name + "\":" +
          capnp::JsonCodec().encodeRaw(value).cStr();
    }
  }
  return picked + "}";
}

uint64_t readSafeInteger(capnp::JsonValue::Reader value, const char* name) {
  auto field = json::field(value, name);
  KJ_REQUIRE(field.isNumber() && std::isfinite(field.getNumber()) && field.getNumber() >= 0 &&
      field.getNumber() <= 9007199254740991.0 && std::floor(field.getNumber()) == field.getNumber(),
      "invalid integer field", name);
  return static_cast<uint64_t>(field.getNumber());
}

}  // namespace

bool validateNodeSummaryJson(const std::string& bytes, const std::string& expectedNodeId, uint64_t expectedEpoch,
    std::string* error) {
  try {
    KJ_REQUIRE(bytes.size() <= NODE_SUMMARY_MAX_BYTES, "node summary exceeds size limit");
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), json);
    auto reader = json.asReader();
    KJ_REQUIRE(reader.isObject(), "node summary is not a JSON object");
    const auto nodeId = json::text(reader, "nodeId");
    const auto epoch = json::text(reader, "epoch");
    const auto instance = json::text(reader, "instance");
    KJ_REQUIRE(nodeId == expectedNodeId, "node summary nodeId mismatch");
    KJ_REQUIRE(epoch == std::to_string(expectedEpoch), "node summary epoch mismatch");
    KJ_REQUIRE(!instance.empty() && instance.size() <= 128, "node summary missing instance");
    KJ_REQUIRE(json::field(reader, "version").isObject(), "node summary missing version");
    KJ_REQUIRE(json::field(reader, "storage").isObject(), "node summary missing storage");
    KJ_REQUIRE(json::field(reader, "server").isObject(), "node summary missing server");
    KJ_REQUIRE(json::field(reader, "drain").isObject(), "node summary missing drain");
    KJ_REQUIRE(json::field(reader, "deployment").isObject(), "node summary missing deployment");
    catalog::readDeploymentProgress(reader);
    auto processes = json::field(reader, "processes");
    KJ_REQUIRE(processes.isArray() && processes.getArray().size() <= NODE_SUMMARY_MAX_PROCESSES,
        "node summary missing or oversized processes array");
    for (auto entry : processes.getArray()) KJ_REQUIRE(entry.isObject(), "node summary process entry is not an object");
    return true;
  } catch (const kj::Exception& exception) {
    if (error) *error = cleanReason(exception.getDescription().cStr());
    return false;
  }
}

std::string MemberSuspectEntry::json() const {
  return "{\"tenant\":" + json::quote(tenant) + ",\"workerId\":" + json::quote(workerId) +
      ",\"sourceNodeId\":" + json::quote(sourceNodeId) + ",\"processId\":" + json::quote(processId) +
      ",\"generation\":" + std::to_string(generation) + ",\"invocationId\":" + json::quote(invocationId) +
      ",\"count\":" + std::to_string(count) + ",\"recognizedAtUnixMs\":" + std::to_string(recognizedAtUnixMs) +
      ",\"expiresAtUnixMs\":" + std::to_string(expiresAtUnixMs) + ",\"durationMs\":" + std::to_string(durationMs) +
      ",\"synced\":true,\"state\":\"suspected\"}";
}

std::optional<std::vector<MemberSuspectEntry>> parseMemberSuspects(const std::string& bytes,
    const std::string& expectedNodeId, std::string* error) {
  try {
    KJ_REQUIRE(bytes.size() <= NODE_SUMMARY_MAX_BYTES, "suspects object exceeds size limit");
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), value);
    KJ_REQUIRE(value.isObject(), "suspects object is not a JSON object");
    std::vector<MemberSuspectEntry> entries;
    for (auto field : value.asReader().getObject()) {
      const std::string tenant(field.getName().cStr());
      auto item = field.getValue();
      if (!item.isObject()) continue;
      try {
        MemberSuspectEntry entry{
            tenant,
            json::text(item, "workerId"),
            json::text(item, "sourceNodeId"),
            json::text(item, "processId"),
            json::text(item, "invocationId"),
            readSafeInteger(item, "generation"),
            readSafeInteger(item, "count"),
            readSafeInteger(item, "recognizedAtUnixMs"),
            readSafeInteger(item, "expiresAtUnixMs"),
            readSafeInteger(item, "durationMs"),
        };
        KJ_REQUIRE(tenantName(entry.tenant) && tenantOf(entry.workerId) == entry.tenant &&
            entry.sourceNodeId == expectedNodeId && !entry.invocationId.empty() &&
            entry.count > 0 && entry.durationMs > 0 &&
            entry.expiresAtUnixMs == entry.recognizedAtUnixMs + entry.durationMs,
            "invalid suspect record");
        entries.push_back(std::move(entry));
      } catch (const kj::Exception&) {
        continue;
      }
    }
    return entries;
  } catch (const kj::Exception& exception) {
    if (error) *error = cleanReason(exception.getDescription().cStr());
    return std::nullopt;
  }
}

std::string renderNodeSummaryJson(const EvaluatedMember& evaluated, bool detail, bool tenantView, uint64_t nowUnixMs) {
  const auto& member = evaluated.member;
  std::string out = "{\"nodeId\":" + json::quote(member.id) +
      ",\"state\":" + json::quote(member.state) +
      ",\"reachable\":" + (evaluated.reachable ? "true" : "false");
  if (!tenantView) {
    out += ",\"address\":" + json::quote(member.address) +
        ",\"epoch\":" + json::quote(std::to_string(member.epoch)) +
        ",\"startedAtUnixMs\":" + std::to_string(member.startedAtUnixMs) +
        ",\"backend\":\"objectStore\",\"lastHeartbeatAgeMs\":" + std::to_string(evaluated.heartbeatAgeMs);
  }
  out += ",\"summaryAgeMs\":" +
      (evaluated.summaryAgeMs ? std::to_string(*evaluated.summaryAgeMs) : std::string("null"));
  if (!evaluated.reachable && !tenantView && !evaluated.problem.empty()) {
    out += ",\"problem\":" + json::quote(evaluated.problem);
  }
  if (!evaluated.summaryJson) return out + "}";
  try {
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(evaluated.summaryJson->data(), evaluated.summaryJson->size()), json);
    auto reader = json.asReader();
    auto version = json::field(reader, "version");
    out += ",\"version\":" + (tenantView
        ? pickJsonFields(version, {"server"})
        : pickJsonFields(version, {"server", "source", "workerdCommit", "workerdUpstream", "patchSeriesSha256"}, true));
    auto progress = catalog::readDeploymentProgress(reader);
    out += ",\"storage\":" + pickJsonFields(json::field(reader, "storage"), {"appliedTenantsRevision"}, progress.has_value());
    if (tenantView) return out + "}";
    out += ",\"server\":" + pickJsonFields(json::field(reader, "server"), {"binarySha256", "pid", "startedAtUnixMs"});
    out += ",\"drain\":" + pickJsonFields(json::field(reader, "drain"), {"draining", "phase"});
    auto deployment = pickJsonFields(json::field(reader, "deployment"), {"revision", "generation", "workerCount",
        "validWorkerCount", "invalidWorkerCount", "routeCount", "effectiveRouteCount", "watchConnected"});
    if (progress) {
      // Only the administrator gets the bounded, checked fields. Never
      // forward unknown fields or the pending ids to a tenant caller.
      deployment.pop_back();
      if (deployment.size() > 1) deployment += ',';
      deployment += "\"progress\":" + progress->progress.json() + "}";
    }
    out += ",\"deployment\":" + deployment;
    out += ",\"processes\":[";
    auto processes = json::field(reader, "processes");
    if (processes.isArray()) {
      size_t index = 0;
      for (auto entry : processes.getArray()) {
        out += std::string(index++ ? "," : "") + pickJsonFields(entry, {"processId", "processClass", "generation", "pid",
            "state", "residentBytes", "inFlight", "restartCount", "rotationCount", "spawnedAtUnixMs", "binarySha256"});
      }
    }
    out += "]";
    if (detail) {
      out += ",\"configuration\":" + pickJsonFields(json::field(reader, "configuration"),
          {"count", "quarantineProcesses", "cpuLimitMs", "memoryLimitMiB"});
      out += ",\"sandbox\":" + pickJsonFields(json::field(reader, "sandbox"), {"mode", "active", "reason"});
      out += ",\"rotation\":" + pickJsonFields(json::field(reader, "rotation"),
          {"maxAgeMs", "maxRequests", "residentBytes", "pending", "completed"});
      out += ",\"suspects\":";
      if (!evaluated.suspects) {
        out += "null";
      } else {
        out += "[";
        size_t suspectIndex = 0;
        for (const auto& entry : *evaluated.suspects) {
          if (nowUnixMs > 0 && entry.expiresAtUnixMs <= nowUnixMs) continue;
          out += std::string(suspectIndex++ ? "," : "") + entry.json();
        }
        out += "]";
      }
      out += ",\"usage\":null,\"tenants\":null";
    }
  } catch (const kj::Exception& error) {
    if (!tenantView && evaluated.problem.empty()) {
      out += ",\"problem\":" + json::quote(cleanReason(error.getDescription().cStr()));
    }
  }
  return out + "}";
}

namespace {
struct CachedSummarySnapshot {
  std::string etag;
  std::string rawJson;
  uint64_t summaryUnixMs = 0;
  uint64_t ageAtListMs = 0;
  double listedAtMonotonicMs = 0;
};

struct CachedSuspectsSnapshot {
  std::string etag;
  std::vector<MemberSuspectEntry> entries;
};

struct MemberFetch {
  LiveMember live;
  ListedEpoch listedEpoch;
  std::optional<MemberRecord> record;
  bool fetchedRecord = false;
  bool recordNotFound = false;
  std::string recordProblem;
  std::optional<CachedSummarySnapshot> cachedSummary;
  bool fetchedSummary = false;
  ObjectFetchResult summaryResult;
  std::optional<CachedSuspectsSnapshot> cachedSuspects;
  bool fetchedSuspects = false;
  ObjectFetchResult suspectsResult;
};

kj::Promise<MemberFetch> fetchMemberObjects(LiveMember item, ListedEpoch listedEpoch,
    std::optional<MemberRecord> cachedRecord,
    std::optional<CachedSummarySnapshot> cachedSummary, bool needSummary,
    std::optional<CachedSuspectsSnapshot> cachedSuspects, bool needSuspects,
    std::function<kj::Promise<ObjectFetchResult>(std::string)> fetch) {
  MemberFetch out{std::move(item), std::move(listedEpoch), std::move(cachedRecord),
      false, false, {}, std::move(cachedSummary), false, {}, std::move(cachedSuspects), false, {}};
  if (!out.record) {
    out.fetchedRecord = true;
    auto response = co_await fetch(memberHeartbeatKey(out.live.id, out.live.epoch));
    if (response.notFound) {
      out.recordNotFound = true;
      co_return out;
    }
    if (response.ok) {
      std::string parseError;
      auto parsed = parseMemberRecord(response.bytes, &parseError);
      if (parsed && parsed->nodeId == out.live.id && parsed->epoch == out.live.epoch &&
          !parsed->address.empty() && parsed->address.find(':') != std::string::npos &&
          parsed->address.find("://") == std::string::npos) {
        out.record = std::move(parsed);
      } else {
        out.recordProblem = "member heartbeat is invalid: " +
            (parseError.empty() ? std::string("mismatched nodeId, epoch, or address") : parseError);
        co_return out;
      }
    } else {
      out.recordProblem = "member heartbeat could not be read: " +
          (response.error.empty() ? std::string("unknown error") : response.error);
      co_return out;
    }
  }
  if (needSummary) {
    out.fetchedSummary = true;
    out.summaryResult = co_await fetch(memberSummaryKey(out.live.id, out.live.epoch));
  }
  if (needSuspects) {
    out.fetchedSuspects = true;
    out.suspectsResult = co_await fetch(memberSuspectsKey(out.live.id, out.live.epoch));
  }
  co_return out;
}

kj::Promise<ObjectFetchResult> fetchStoreObject(ObjectStore& store, std::string key) {
  ObjectFetchResult result;
  try {
    auto response = co_await store.get(std::move(key));
    result.ok = response.status == 200;
    result.notFound = response.status == 404;
    if (result.ok) result.bytes = std::move(response.bytes);
    else if (!result.notFound) result.error = "HTTP " + std::to_string(response.status);
  } catch (const kj::Exception& error) {
    result.error = cleanReason(error.getDescription().cStr());
  }
  co_return result;
}
}  // namespace

kj::Promise<std::vector<EvaluatedMember>> MemberStateDirectory::apply(const ObjectListing& listing, double nowMonotonicMs,
    uint64_t nowUnixMs, std::function<kj::Promise<ObjectFetchResult>(std::string key)> fetch,
    std::function<bool(const std::string& nodeId)> filter, uint64_t refreshSeq) {
  const uint64_t seq = refreshSeq ? refreshSeq : ++nextRefreshSeq;
  auto nodes = readMemberListing(listing);
  auto live = liveMembers(nodes, ttlSeconds, graceMs);
  kj::Vector<kj::Promise<MemberFetch>> pending;
  for (const auto& item : live) {
    if (filter && !filter(item.id)) continue;
    const auto& listedEpoch = nodes.at(item.id).epochs.at(item.epoch);
    const std::pair<std::string, uint64_t> key{item.id, item.epoch};
    std::optional<MemberRecord> cachedRecord;
    if (auto found = memberRecords.find(key); found != memberRecords.end()) cachedRecord = found->second;
    std::optional<CachedSummarySnapshot> cachedSummary;
    bool needSummary = false;
    if (listedEpoch.summary) {
      if (auto found = summaryCache.find(key); found != summaryCache.end()) {
        cachedSummary = CachedSummarySnapshot{found->second.etag, found->second.rawJson,
            found->second.summaryUnixMs, found->second.ageAtListMs, found->second.listedAtMonotonicMs};
      }
      needSummary = (!cachedSummary || listedEpoch.summaryEtag.empty() ||
          cachedSummary->etag != listedEpoch.summaryEtag);
    }
    std::optional<CachedSuspectsSnapshot> cachedSuspects;
    bool needSuspects = false;
    if (listedEpoch.suspects) {
      if (auto found = suspectsCache.find(key); found != suspectsCache.end()) {
        cachedSuspects = CachedSuspectsSnapshot{found->second.etag, found->second.entries};
      }
      needSuspects = (!cachedSuspects || listedEpoch.suspectsEtag.empty() ||
          cachedSuspects->etag != listedEpoch.suspectsEtag);
    }
    pending.add(fetchMemberObjects(item, listedEpoch, std::move(cachedRecord),
        std::move(cachedSummary), needSummary, std::move(cachedSuspects), needSuspects, fetch));
  }
  auto results = co_await kj::joinPromises(pending.releaseAsArray());

  // If a newer refresh already committed while this call was suspended, keep the newer caches and member view.
  if (seq < appliedRefreshSeq) {
    co_return evaluate(nowMonotonicMs, nowUnixMs);
  }
  appliedRefreshSeq = seq;
  storeUnavailableSinceUnixMs.reset();
  lastStoreError.clear();
  std::set<std::pair<std::string, uint64_t>> seen;
  std::vector<TrackedMember> next;
  for (auto& fetched : results) {
    if (fetched.recordNotFound) {
      // Status skips a vanished heartbeat. A deployment still has to
      // account for the node that was present in this listing.
      auto& gone = next.emplace_back();
      gone.member.id = fetched.live.id;
      gone.heartbeatGone = true;
      continue;
    }
    const std::pair<std::string, uint64_t> key{fetched.live.id, fetched.live.epoch};
    seen.insert(key);
    TrackedMember tracked;
    tracked.listedAtMonotonicMs = nowMonotonicMs;
    if (!fetched.record) {
      tracked.member = StoreMember{fetched.live.id, {}, fetched.live.draining ? "draining" : "active",
          fetched.live.epoch, 0, fetched.live.heartbeatUnixMs, fetched.live.ageMs};
      tracked.summaryCurrent = false;
      tracked.summaryProblem = fetched.recordProblem;
      next.push_back(std::move(tracked));
      continue;
    }
    memberRecords[key] = *fetched.record;

    tracked.member = StoreMember{fetched.live.id, fetched.record->address,
        fetched.live.draining ? "draining" : "active", fetched.live.epoch, fetched.record->startedAtUnixMs,
        fetched.live.heartbeatUnixMs, fetched.live.ageMs};

    const auto& listed = fetched.listedEpoch;
    // HTTP Date has whole seconds. LIST can give LastModified to the
    // millisecond, including a heartbeat later in that same second.
    auto dated = [](uint64_t page, uint64_t modified) {
      return page && modified && page / 1000 >= modified / 1000;
    };
    if (fetched.record->state == "active" && dated(listed.pageDateUnixMs, listed.heartbeatUnixMs) &&
        dated(listed.summaryPageDateUnixMs, listed.summaryUnixMs)) {
      tracked.deploymentInstance = fetched.record->instance;
    }
    if (!listed.summary) {
      summaryCache.erase(key);
      tracked.summaryCurrent = false;
      tracked.summaryProblem = "node summary is missing (" + memberSummaryKey(fetched.live.id, fetched.live.epoch) + ")";
    } else {
      const uint64_t date = listed.summaryPageDateUnixMs ? listed.summaryPageDateUnixMs : listed.pageDateUnixMs;
      const int64_t rawAge = date > 0 ? static_cast<int64_t>(date) - static_cast<int64_t>(listed.summaryUnixMs) : 0;
      const uint64_t ageMs = static_cast<uint64_t>(std::max<int64_t>(0, rawAge));
      tracked.member.hasSummary = true;
      tracked.member.summaryUnixMs = listed.summaryUnixMs;
      tracked.member.summaryAgeMs = static_cast<int64_t>(ageMs);
      tracked.member.summaryEtag = listed.summaryEtag;

      if (!fetched.fetchedSummary && fetched.cachedSummary) {
        CachedSummary cached{fetched.cachedSummary->etag, std::move(fetched.cachedSummary->rawJson),
            listed.summaryUnixMs, ageMs, nowMonotonicMs};
        summaryCache[key] = cached;
        tracked.summary = std::move(cached);
        tracked.summaryCurrent = true;
      } else {
        ++summaryReads;
        if (fetched.summaryResult.ok) {
          std::string parseError;
          if (validateNodeSummaryJson(fetched.summaryResult.bytes, fetched.live.id, fetched.live.epoch, &parseError)) {
            CachedSummary cached{listed.summaryEtag, std::move(fetched.summaryResult.bytes),
                listed.summaryUnixMs, ageMs, nowMonotonicMs};
            summaryCache[key] = cached;
            tracked.summary = std::move(cached);
            tracked.summaryCurrent = true;
          } else {
            ++summaryReadFailures;
            tracked.summaryCurrent = false;
            tracked.summaryProblem = "node summary is malformed: " + parseError;
            if (fetched.cachedSummary) {
              CachedSummary fallback{fetched.cachedSummary->etag, fetched.cachedSummary->rawJson,
                  fetched.cachedSummary->summaryUnixMs, fetched.cachedSummary->ageAtListMs,
                  fetched.cachedSummary->listedAtMonotonicMs};
              summaryCache[key] = fallback;
              tracked.summary = std::move(fallback);
            }
          }
        } else if (fetched.summaryResult.notFound) {
          summaryCache.erase(key);
          tracked.member.hasSummary = false;
          tracked.member.summaryAgeMs = -1;
          tracked.summaryCurrent = false;
          tracked.summaryProblem = "node summary is missing (" + memberSummaryKey(fetched.live.id, fetched.live.epoch) + ")";
        } else {
          ++summaryReadFailures;
          tracked.summaryCurrent = false;
          tracked.summaryProblem = "node summary could not be read: " +
              (fetched.summaryResult.error.empty() ? std::string("unknown error") : fetched.summaryResult.error);
          if (fetched.cachedSummary) {
            CachedSummary fallback{fetched.cachedSummary->etag, fetched.cachedSummary->rawJson,
                fetched.cachedSummary->summaryUnixMs, fetched.cachedSummary->ageAtListMs,
                fetched.cachedSummary->listedAtMonotonicMs};
            summaryCache[key] = fallback;
            tracked.summary = std::move(fallback);
          }
        }
      }
    }

    if (!listed.suspects) {
      suspectsCache.erase(key);
      tracked.suspects = std::vector<MemberSuspectEntry>{};
    } else {
      tracked.member.hasSuspects = true;
      tracked.member.suspectsEtag = listed.suspectsEtag;
      if (!fetched.fetchedSuspects && fetched.cachedSuspects) {
        suspectsCache[key] = {fetched.cachedSuspects->etag, fetched.cachedSuspects->entries};
        tracked.suspects = std::move(fetched.cachedSuspects->entries);
      } else {
        ++suspectsReads;
        if (fetched.suspectsResult.ok) {
          if (auto parsed = parseMemberSuspects(fetched.suspectsResult.bytes, fetched.live.id)) {
            suspectsCache[key] = {listed.suspectsEtag, *parsed};
            tracked.suspects = std::move(*parsed);
          } else if (fetched.cachedSuspects) {
            suspectsCache[key] = {fetched.cachedSuspects->etag, fetched.cachedSuspects->entries};
            tracked.suspects = std::move(fetched.cachedSuspects->entries);
          } else {
            tracked.suspects = std::nullopt;
          }
        } else if (fetched.suspectsResult.notFound) {
          suspectsCache.erase(key);
          tracked.suspects = std::vector<MemberSuspectEntry>{};
        } else if (fetched.cachedSuspects) {
          suspectsCache[key] = {fetched.cachedSuspects->etag, fetched.cachedSuspects->entries};
          tracked.suspects = std::move(fetched.cachedSuspects->entries);
        } else {
          tracked.suspects = std::nullopt;
        }
      }
    }

    next.push_back(std::move(tracked));
  }

  std::erase_if(memberRecords, [&](const auto& entry) { return !seen.contains(entry.first); });
  std::erase_if(summaryCache, [&](const auto& entry) { return !seen.contains(entry.first); });
  std::erase_if(suspectsCache, [&](const auto& entry) { return !seen.contains(entry.first); });
  entireMembership = next.size() == live.size();
  lastMembers = std::move(next);
  co_return evaluate(nowMonotonicMs, nowUnixMs);
}

kj::Promise<std::vector<EvaluatedMember>> MemberStateDirectory::refresh(ObjectStore& store, double nowMonotonicMs,
    uint64_t nowUnixMs, std::function<bool(const std::string& nodeId)> filter) {
  const uint64_t seq = ++nextRefreshSeq;
  ObjectListing listing;
  std::optional<std::string> failure;
  try {
    listing = co_await store.list(MEMBERS_PREFIX);
  } catch (const kj::Exception& error) {
    failure = error.getDescription().cStr();
  }
  if (failure) {
    if (auto cached = noteListingFailure(nowMonotonicMs, nowUnixMs, cleanReason(*failure), seq)) co_return *cached;
    failStorage("object store request failed: the members cannot be listed (" + *failure + ")");
  }
  auto fetch = [&store](std::string key) -> kj::Promise<ObjectFetchResult> {
    return fetchStoreObject(store, std::move(key));
  };
  co_return co_await apply(listing, nowMonotonicMs, nowUnixMs, std::move(fetch), std::move(filter), seq);
}

std::optional<std::vector<EvaluatedMember>> MemberStateDirectory::noteListingFailure(double nowMonotonicMs,
    uint64_t nowUnixMs, std::string error, uint64_t refreshSeq) {
  const uint64_t seq = refreshSeq ? refreshSeq : ++nextRefreshSeq;
  if (seq < appliedRefreshSeq) {
    if (!lastMembers) return std::nullopt;
    return evaluate(nowMonotonicMs, nowUnixMs);
  }
  // Fence slower reads of an older listing as well. Until a newer
  // scan succeeds the cache can serve status, never confirmation.
  appliedRefreshSeq = seq;
  if (!storeUnavailableSinceUnixMs) storeUnavailableSinceUnixMs = nowUnixMs;
  lastStoreError = std::move(error);
  if (!lastMembers) return std::nullopt;
  return evaluate(nowMonotonicMs, nowUnixMs);
}

std::vector<EvaluatedMember> MemberStateDirectory::evaluate(double nowMonotonicMs, uint64_t nowUnixMs) const {
  std::vector<EvaluatedMember> out;
  if (!lastMembers) return out;
  const uint64_t limitMs = static_cast<uint64_t>(ttlSeconds) * 1000 + graceMs;
  out.reserve(lastMembers->size());
  for (const auto& tracked : *lastMembers) {
    if (tracked.heartbeatGone) continue;
    EvaluatedMember eval;
    eval.member = tracked.member;
    const uint64_t elapsedSinceListMs = nowMonotonicMs > tracked.listedAtMonotonicMs
        ? static_cast<uint64_t>(nowMonotonicMs - tracked.listedAtMonotonicMs) : 0;
    const uint64_t baseHeartbeatAgeMs = static_cast<uint64_t>(std::max<int64_t>(0, tracked.member.heartbeatAgeMs));
    eval.heartbeatAgeMs = baseHeartbeatAgeMs + elapsedSinceListMs;
    if (tracked.summary) {
      const uint64_t summaryElapsedMs = nowMonotonicMs > tracked.summary->listedAtMonotonicMs
          ? static_cast<uint64_t>(nowMonotonicMs - tracked.summary->listedAtMonotonicMs) : 0;
      eval.summaryAgeMs = tracked.summary->ageAtListMs + summaryElapsedMs;
      eval.summaryJson = tracked.summary->rawJson;
    }
    if (tracked.suspects) {
      std::vector<MemberSuspectEntry> filtered;
      for (const auto& entry : *tracked.suspects) {
        if (nowUnixMs == 0 || entry.expiresAtUnixMs > nowUnixMs) filtered.push_back(entry);
      }
      eval.suspects = std::move(filtered);
    }
    if (storeUnavailableSinceUnixMs && eval.heartbeatAgeMs > limitMs) {
      eval.reachable = false;
      eval.problem = "object store could not be read since " + formatIsoUtc(*storeUnavailableSinceUnixMs);
      if (!lastStoreError.empty()) eval.problem += " (" + lastStoreError + ")";
    } else if (!tracked.summaryCurrent) {
      eval.reachable = false;
      eval.problem = tracked.summaryProblem;
    } else if (eval.heartbeatAgeMs > limitMs) {
      eval.reachable = false;
      eval.problem = "member heartbeat is older than membership TTL plus grace";
    } else {
      eval.reachable = true;
    }
    out.push_back(std::move(eval));
  }
  return out;
}

NodeSummaryPublisher::NodeSummaryPublisher(kj::Timer& timer, NodeSummaryPublisherHooks hooks,
    NodeSummaryPublisherConfig config)
    : timer(timer), hooks(std::move(hooks)), config(config) {}

void NodeSummaryPublisher::notify() {
  if (wake && wake->isWaiting()) wake->fulfill();
}

bool NodeSummaryPublisher::shouldWrite(double now, const std::string& currentEpoch,
    const std::string& currentFingerprint) const {
  if (currentEpoch.empty()) return false;
  const bool epochChanged = !hasWritten || currentEpoch != writtenEpoch;
  const bool structuralChanged = epochChanged || currentFingerprint != writtenFingerprint;
  const bool sameFailedAttempt = consecutiveFailures > 0 && lastFailedEpoch == currentEpoch &&
      lastFailedFingerprint == currentFingerprint;
  if (structuralChanged) {
    if (sameFailedAttempt && now < retryAfterMs) return false;
    return true;
  }
  if (unknownOutcomePending && unknownOutcomeEpoch == currentEpoch) {
    if (!confirmAfterMs) {
      return !(sameFailedAttempt && now < retryAfterMs);
    }
    if (now >= *confirmAfterMs) {
      return !(sameFailedAttempt && now < retryAfterMs);
    }
  }
  if (hasWritten && now - writtenAtMs >= static_cast<double>(config.refreshIntervalMs)) {
    if (consecutiveFailures > 0 && now < retryAfterMs) return false;
    return true;
  }
  return false;
}

double NodeSummaryPublisher::nextWakeDelayMs() const {
  double delay = static_cast<double>(config.checkIntervalMs);
  if (!hooks.isLive || !hooks.isLive()) return delay;
  const double now = hooks.nowMonotonicMs();
  const auto currentEpoch = hooks.epoch();
  const auto currentFingerprint = hooks.structuralFingerprint();
  if (shouldWrite(now, currentEpoch, currentFingerprint)) return 0.0;
  if (consecutiveFailures > 0 && retryAfterMs > now) {
    delay = std::min(delay, retryAfterMs - now);
  }
  if (unknownOutcomePending && confirmAfterMs && *confirmAfterMs > now) {
    delay = std::min(delay, *confirmAfterMs - now);
  }
  if (hasWritten) {
    const double nextRefresh = writtenAtMs + static_cast<double>(config.refreshIntervalMs);
    if (nextRefresh > now) delay = std::min(delay, nextRefresh - now);
  }
  return std::max(1.0, delay);
}

void NodeSummaryPublisher::recordFailure(const std::string& currentEpoch, std::string fingerprint,
    const std::string& reason, bool writeAttempted) {
  const double failedAt = hooks.nowMonotonicMs();
  ++writeFailures;
  ++consecutiveFailures;
  lastError = cleanReason(reason);
  lastFailedEpoch = currentEpoch;
  lastFailedFingerprint = std::move(fingerprint);
  if (writeAttempted) {
    unknownOutcomePending = true;
    unknownOutcomeEpoch = currentEpoch;
    confirmAfterMs.reset();
  }
  const uint32_t shift = std::min<uint32_t>(consecutiveFailures - 1, 4);
  const uint32_t backoff = std::min<uint32_t>(config.retryMaxMs, config.retryBaseMs << shift);
  retryAfterMs = failedAt + static_cast<double>(backoff);
}

kj::Promise<bool> NodeSummaryPublisher::publishOnce() {
  if (inFlight || !hooks.isLive || !hooks.isLive()) co_return false;
  const auto currentEpoch = hooks.epoch();
  if (currentEpoch.empty()) co_return false;
  inFlight = true;
  KJ_DEFER(inFlight = false);
  const double writeStartedAt = hooks.nowMonotonicMs();
  const auto startFingerprint = hooks.structuralFingerprint();
  BuiltNodeSummary built;
  try {
    built = co_await hooks.buildSummary();
  } catch (const kj::Exception& error) {
    recordFailure(currentEpoch, startFingerprint, error.getDescription().cStr(), /*writeAttempted=*/false);
    co_return false;
  } catch (const std::exception& error) {
    recordFailure(currentEpoch, startFingerprint, error.what(), /*writeAttempted=*/false);
    co_return false;
  }
  if (!hooks.isLive() || hooks.epoch() != currentEpoch) co_return false;
  try {
    co_await hooks.writeSummary(std::move(built.body));
  } catch (const kj::Exception& error) {
    recordFailure(currentEpoch, std::move(built.fingerprint), error.getDescription().cStr(), /*writeAttempted=*/true);
    co_return false;
  }
  const double finishedAt = hooks.nowMonotonicMs();
  ++writes;
  lastWriteAtUnixMs = hooks.nowUnixMs();
  lastError.clear();
  consecutiveFailures = 0;
  retryAfterMs = 0;
  lastFailedEpoch.clear();
  lastFailedFingerprint.clear();
  writtenEpoch = currentEpoch;
  writtenFingerprint = std::move(built.fingerprint);
  writtenAtMs = finishedAt;
  hasWritten = true;
  if (unknownOutcomePending) {
    if (unknownOutcomeEpoch != currentEpoch) {
      unknownOutcomePending = false;
      unknownOutcomeEpoch.clear();
      confirmAfterMs.reset();
    } else if (!confirmAfterMs) {
      confirmAfterMs = finishedAt + static_cast<double>(config.unknownOutcomeRewriteMs);
    } else if (writeStartedAt >= *confirmAfterMs) {
      unknownOutcomePending = false;
      unknownOutcomeEpoch.clear();
      confirmAfterMs.reset();
      ++unknownOutcomeConfirmations;
    }
  }
  co_return true;
}

kj::Promise<bool> NodeSummaryPublisher::pollOnce() {
  if (inFlight || !hooks.isLive || !hooks.isLive()) co_return false;
  const double now = hooks.nowMonotonicMs();
  const auto currentEpoch = hooks.epoch();
  const auto currentFingerprint = hooks.structuralFingerprint();
  if (!shouldWrite(now, currentEpoch, currentFingerprint)) co_return false;
  co_return co_await publishOnce();
}

kj::Promise<void> NodeSummaryPublisher::run() {
  while (true) {
    if (hooks.isLive && hooks.isLive()) {
      const double now = hooks.nowMonotonicMs();
      const auto currentEpoch = hooks.epoch();
      const auto currentFingerprint = hooks.structuralFingerprint();
      if (shouldWrite(now, currentEpoch, currentFingerprint)) {
        co_await publishOnce();
        continue;
      }
    }
    const double waitMs = nextWakeDelayMs();
    auto paf = kj::newPromiseAndFulfiller<void>();
    wake = kj::mv(paf.fulfiller);
    co_await paf.promise.exclusiveJoin(timer.afterDelay(static_cast<uint64_t>(waitMs) * kj::MILLISECONDS));
    wake = nullptr;
  }
}

std::string NodeSummaryPublisher::json() const {
  std::ostringstream out;
  out << "{\"refreshIntervalMs\":" << config.refreshIntervalMs
      << ",\"writes\":" << writes
      << ",\"writeFailures\":" << writeFailures
      << ",\"unknownOutcomePending\":" << (unknownOutcomePending ? "true" : "false")
      << ",\"unknownOutcomeConfirmations\":" << unknownOutcomeConfirmations
      << ",\"writtenEpoch\":" << json::quote(writtenEpoch)
      << ",\"lastWriteAtUnixMs\":" << lastWriteAtUnixMs
      << ",\"lastError\":" << json::quote(lastError) << "}";
  return out.str();
}

std::vector<ListedControlPlane> readControlPlaneListing(const ObjectListing& listing) {
  std::vector<ListedControlPlane> result;
  for (const auto& object : listing.objects) {
    auto id = parseControlPlaneKey(object.key);
    if (!id) continue;
    result.push_back({std::move(*id), object.key, object.etag, object.lastModifiedUnixMs, object.pageDateUnixMs});
  }
  return result;
}

std::string controlPlaneRecordJson(const ControlPlaneRecord& record) {
  using json::quote;
  std::string out = "{\"instance\":" + quote(record.instance) + ",\"addresses\":[";
  for (size_t i = 0; i < record.addresses.size(); ++i) out += (i ? "," : "") + quote(record.addresses[i]);
  return out + "]}";
}

std::optional<ControlPlaneRecord> parseControlPlaneRecord(const std::string& bytes, std::string* error) {
  try {
    constexpr size_t LIMIT = 16 * 1024;
    KJ_REQUIRE(bytes.size() <= LIMIT, "a control plane registration is at most 16 KiB");
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), json);
    auto reader = json.asReader();
    ControlPlaneRecord record;
    record.instance = json::text(reader, "instance");
    KJ_REQUIRE(!record.instance.empty() && record.instance.size() <= 128, "invalid control plane instance");
    auto list = json::field(reader, "addresses");
    KJ_REQUIRE(list.isArray() && list.getArray().size() <= CONTROL_PLANE_MAX_ADDRESSES, "invalid control plane addresses");
    for (auto entry : list.getArray()) {
      KJ_REQUIRE(entry.isString(), "invalid control plane address");
      std::string value(entry.getString().cStr());
      KJ_REQUIRE(!value.empty() && value.size() <= 255 && std::all_of(value.begin(), value.end(), [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' ||
            c == ':' || c == '[' || c == ']';
      }), "invalid control plane address");
      // An IPv6 address in brackets, as the egress policy reads HOST[:PORT] entries.
      if (value.find(':') != std::string::npos && !value.starts_with('[')) value = "[" + value + "]";
      record.addresses.push_back(std::move(value));
    }
    return record;
  } catch (const kj::Exception& exception) {
    if (error) *error = exception.getDescription().cStr();
    return std::nullopt;
  }
}

kj::Promise<uint64_t> ControlPlaneDirectory::apply(const ObjectListing& listing, double nowMonotonicMs,
    std::function<kj::Promise<ControlPlaneFetchResult>(const std::string& key)> fetch) {
  if (!listingsSucceededSinceMs) listingsSucceededSinceMs = nowMonotonicMs;
  const bool dropExpired = canDropExpired(nowMonotonicMs);
  auto listed = readControlPlaneListing(listing);
  struct Candidate {
    ListedControlPlane item;
    uint64_t ageMs = 0;
  };
  std::vector<Candidate> candidates;
  candidates.reserve(listed.size());
  for (auto& item : listed) {
    const int64_t rawAge = item.pageDateUnixMs > 0
        ? static_cast<int64_t>(item.pageDateUnixMs) - static_cast<int64_t>(item.lastModifiedUnixMs)
        : 0;
    const bool expired = item.pageDateUnixMs > 0 && rawAge > static_cast<int64_t>(expiryMs);
    if (expired && dropExpired) continue;
    candidates.push_back({std::move(item), rawAge > 0 ? static_cast<uint64_t>(rawAge) : 0});
  }
  std::sort(candidates.begin(), candidates.end(), [](const Candidate& a, const Candidate& b) {
    if (a.item.lastModifiedUnixMs != b.item.lastModifiedUnixMs)
      return a.item.lastModifiedUnixMs > b.item.lastModifiedUnixMs;
    return a.item.key < b.item.key;
  });
  std::map<std::string, ControlPlaneEntry> next;
  uint64_t cycleReadFailures = 0;
  for (const auto& candidate : candidates) {
    if (next.size() >= maxInstances) break;
    const auto& item = candidate.item;
    auto existing = current.find(item.id);
    if (existing != current.end() && !item.etag.empty() && existing->second.etag == item.etag) {
      auto kept = existing->second;
      kept.lastModifiedUnixMs = item.lastModifiedUnixMs;
      kept.ageAtListMs = candidate.ageMs;
      kept.listedAtMonotonicMs = nowMonotonicMs;
      next.emplace(item.id, std::move(kept));
      continue;
    }
    ++reads;
    ControlPlaneFetchResult fetched;
    try {
      fetched = co_await fetch(item.key);
    } catch (const kj::Exception& error) {
      fetched.error = error.getDescription().cStr();
    }
    if (!fetched.ok) {
      if (!fetched.notFound) {
        ++readFailures;
        ++cycleReadFailures;
        if (existing != current.end()) {
          auto kept = existing->second;
          kept.lastModifiedUnixMs = item.lastModifiedUnixMs;
          kept.ageAtListMs = candidate.ageMs;
          kept.listedAtMonotonicMs = nowMonotonicMs;
          next.emplace(item.id, std::move(kept));
        }
      }
      continue;
    }
    auto record = parseControlPlaneRecord(fetched.bytes);
    if (!record) {
      ++refused;
      if (existing != current.end()) {
        auto kept = existing->second;
        kept.lastModifiedUnixMs = item.lastModifiedUnixMs;
        kept.ageAtListMs = candidate.ageMs;
        kept.listedAtMonotonicMs = nowMonotonicMs;
        next.emplace(item.id, std::move(kept));
      }
      continue;
    }
    next.emplace(item.id, ControlPlaneEntry{
        item.id, item.key, item.etag, std::move(record->instance), std::move(record->addresses),
        item.lastModifiedUnixMs, candidate.ageMs, nowMonotonicMs});
  }
  current.swap(next);
  co_return cycleReadFailures;
}

std::vector<std::string> ControlPlaneDirectory::endpoints() const {
  std::vector<std::string> out;
  for (const auto& [id, entry] : current) out.insert(out.end(), entry.addresses.begin(), entry.addresses.end());
  return out;
}

std::string ControlPlaneDirectory::json(double nowMonotonicMs) const {
  using json::quote;
  std::ostringstream out;
  out << "{\"reads\":" << reads << ",\"readFailures\":" << readFailures << ",\"refused\":" << refused
      << ",\"expiryMs\":" << expiryMs << ",\"dropGraceMs\":" << dropGraceMs << ",\"instances\":[";
  size_t index = 0;
  for (const auto& [id, entry] : current) {
    const uint64_t elapsed = nowMonotonicMs > entry.listedAtMonotonicMs
        ? static_cast<uint64_t>(nowMonotonicMs - entry.listedAtMonotonicMs) : 0;
    out << (index++ ? "," : "") << "{\"id\":" << quote(entry.id) << ",\"instance\":" << quote(entry.instance)
        << ",\"addresses\":[";
    for (size_t i = 0; i < entry.addresses.size(); ++i) out << (i ? "," : "") << quote(entry.addresses[i]);
    out << "],\"ageMs\":" << (entry.ageAtListMs + elapsed) << "}";
  }
  out << "]}";
  return out.str();
}

std::string ConditionalPutMeasurement::json() const {
  std::ostringstream out;
  out << "{\"conditionalPutAtomic\":" << (atomic() ? "true" : "false") << ",\"writers\":" << writers << ",\"rounds\":" << rounds
      << ",\"roundsWithExactlyOneCreated\":" << roundsWithExactlyOne << ",\"roundsWithMoreThanOne\":" << roundsWithMore
      << ",\"roundsWithNone\":" << roundsWithNone << ",\"createdPerRound\":[";
  for (size_t i = 0; i < createdPerRound.size(); ++i) out << (i ? "," : "") << createdPerRound[i];
  out << "],\"statuses\":{";
  size_t index = 0;
  for (const auto& [status, count] : statuses) out << (index++ ? "," : "") << json::quote(status) << ":" << count;
  out << "},\"errors\":[";
  for (size_t i = 0; i < errors.size(); ++i) {
    const auto& [round, writer, failure] = errors[i];
    out << (i ? "," : "") << "{\"round\":" << round << ",\"writer\":" << writer
        << ",\"phase\":\"" << (failure.readBack ? "read-back" : "create") << "\"";
    if (failure.status != 0) out << ",\"status\":" << failure.status;
    if (!failure.code.empty()) out << ",\"code\":" << json::quote(failure.code);
    if (!failure.category.empty()) out << ",\"category\":" << json::quote(failure.category);
    if (failure.retries != 0) out << ",\"retries\":" << failure.retries;
    out << "}";
  }
  out << "],\"retriedCreates\":" << retriedCreates << ",\"retryAttempts\":" << retryAttempts << ",\"retriedStatuses\":{";
  index = 0;
  for (const auto& [status, count] : retriedStatuses)
    out << (index++ ? "," : "") << json::quote(status) << ":" << count;
  out << "},\"confirmedAfter503\":" << confirmedAfter503 << ",\"elapsedMs\":" << elapsedMs << "}";
  return out.str();
}

namespace {
using CreateOutcome = std::variant<CreateResult, ObjectCreateFailure>;

kj::Promise<CreateOutcome> createOutcome(ObjectStore& store, std::string key, std::string bytes) {
  try {
    co_return co_await store.create(std::move(key), std::move(bytes));
  } catch (const kj::Exception& error) {
    co_return describeObjectCreateFailure(error);
  }
}
kj::Promise<void> removeQuietly(ObjectStore& store, std::string key) {
  try { co_await store.remove(std::move(key)); } catch (const kj::Exception&) {}
}
}  // namespace

kj::Promise<ConditionalPutMeasurement> measureConditionalPut(ObjectStore& store, std::string prefix, uint32_t writers,
    uint32_t rounds) {
  KJ_REQUIRE(writers >= 2 && rounds >= 1, "a measurement needs two writers and a round");
  std::array<unsigned char, 6> random;
  KJ_REQUIRE(RAND_bytes(random.data(), random.size()) == 1, "cannot name the measurement's keys");
  std::string run;
  for (auto byte : random) { run += "0123456789abcdef"[byte >> 4]; run += "0123456789abcdef"[byte & 15]; }
  const auto started = std::chrono::steady_clock::now();
  std::vector<std::string> keys;
  kj::Vector<kj::Promise<CreateOutcome>> calls;
  for (uint32_t round = 0; round < rounds; ++round) {
    keys.push_back(prefix + run + '-' + std::to_string(round));
    for (uint32_t writer = 0; writer < writers; ++writer) calls.add(createOutcome(store, keys.back(), std::to_string(writer)));
  }
  auto outcomes = co_await kj::joinPromises(calls.releaseAsArray());
  ConditionalPutMeasurement measurement;
  measurement.writers = writers;
  measurement.rounds = rounds;
  for (uint32_t round = 0; round < rounds; ++round) {
    uint32_t created = 0;
    for (uint32_t writer = 0; writer < writers; ++writer) {
      auto& outcome = outcomes[round * writers + writer];
      std::string status;
      uint32_t retries;
      if (const auto* result = std::get_if<CreateResult>(&outcome)) {
        status = std::to_string(result->status);
        retries = result->retries;
        if (result->created) ++created;
        if (result->confirmedAfter503) ++measurement.confirmedAfter503;
      } else {
        auto& failure = std::get<ObjectCreateFailure>(outcome);
        status = "error";
        retries = failure.retries;
        measurement.errors.push_back({round, writer, std::move(failure)});
      }
      ++measurement.statuses[status];
      if (retries != 0) {
        ++measurement.retriedCreates;
        measurement.retryAttempts += retries;
        ++measurement.retriedStatuses[status];
      }
    }
    measurement.createdPerRound.push_back(created);
    if (created == 1) ++measurement.roundsWithExactlyOne;
    else if (created == 0) ++measurement.roundsWithNone;
    else ++measurement.roundsWithMore;
  }
  measurement.elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started).count();
  kj::Vector<kj::Promise<void>> removals;
  for (const auto& key : keys) removals.add(removeQuietly(store, key));
  co_await kj::joinPromises(removals.releaseAsArray());
  co_return measurement;
}

}  // namespace coworkerd
