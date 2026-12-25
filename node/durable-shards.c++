#include "durable-shards.h"
#include "json.h"
#include "object-state.h"
#include "support.h"

#include <kj/debug.h>
#include <openssl/rand.h>

#include <algorithm>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <sstream>

namespace coworkerd {
namespace {
using json::quote;

// A request waits this long for the node's measurement of the store's create-if-absent, made at startup.
constexpr uint64_t ATOMIC_WAIT_MS = 10000;

std::string randomHex(size_t bytes) {
  std::string value(bytes, '\0');
  KJ_REQUIRE(RAND_bytes(reinterpret_cast<unsigned char*>(value.data()), static_cast<int>(bytes)) == 1, "cannot draw random bytes");
  std::string out;
  for (unsigned char byte : value) { out += "0123456789abcdef"[byte >> 4]; out += "0123456789abcdef"[byte & 15]; }
  return out;
}
// A positive decimal number without a sign; 0 for anything else.
uint64_t decimal(const std::string& text) {
  if (text.empty() || text.size() > 20 || !std::all_of(text.begin(), text.end(), [](unsigned char c) { return std::isdigit(c); }))
    return 0;
  try { return std::stoull(text); } catch (...) { return 0; }
}
uint32_t hexDigit(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  KJ_FAIL_REQUIRE("not a hexadecimal digit");
}
double monotonicMs(kj::Timer& timer) { return (timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS / 1e6; }
std::string shortId(const std::string& namespaceId) { return namespaceId.substr(0, 12); }

}  // namespace

std::string durableObjectIdFromName(const std::string& namespaceId, const std::string& name) {
  std::string bytes;
  bytes.reserve(32 + 4 + name.size());
  for (size_t i = 0; i + 1 < namespaceId.size(); i += 2)
    bytes.push_back(char(std::strtoul(namespaceId.substr(i, 2).c_str(), nullptr, 16)));
  bytes += "name";
  bytes += name;
  return sha256Hex(bytes);
}

std::optional<std::string> checkedDurableObjectName(
    const std::string& namespaceId, const std::string& objectId, kj::StringPtr name) {
  if (name.size() > 1024) return std::nullopt;
  std::string value(name.begin(), name.size());
  const bool matches = durableObjectIdFromName(namespaceId, value) == objectId;
  KJ_REQUIRE(matches, "Durable Object name does not match its routed ID");
  return value;
}

uint32_t durableShardOf(const std::string& objectId, uint32_t shards) {
  KJ_REQUIRE(shards > 0 && objectId.size() >= 16, "an object id has 64 hexadecimal digits and a namespace at least one shard");
  uint64_t value = 0;
  for (size_t i = 0; i < 16; ++i) value = value << 4 | hexDigit(objectId[i]);
  return static_cast<uint32_t>(value % shards);
}

DurableShards::DurableShards(Settings settings, const ObjectStoreConfig& storeConfig, kj::Network& network, kj::Timer& timer,
    const MembershipView& membership, std::function<bool()> draining)
    : settings(std::move(settings)), timer(timer), membership(membership), draining(std::move(draining)) {
  if (this->settings.objectStore) store.emplace(storeConfig, network, timer);
}
DurableShards::~DurableShards() noexcept(false) = default;

void DurableShards::taskFailed(kj::Exception&& error) {
  std::cerr << "[do-shard] background write failed node=" << settings.nodeId << " error=" << error.getDescription().cStr() << std::endl;
}

void DurableShards::log(const std::string& event, const std::string& namespaceId, uint32_t shard, const std::string& fields) {
  std::cout << "[do-shard] {\"nodeId\":" << quote(settings.nodeId) << ",\"event\":" << quote(event) << ",\"namespaceId\":"
            << quote(shortId(namespaceId)) << ",\"shard\":" << shard << (fields.empty() ? "" : ",") << fields
            << ",\"observedAtUnixMs\":" << realClockUnixMs() << "}" << std::endl;
}

bool DurableShards::storeAtomic() const { return membership.conditionalPutAtomic == "true"; }

uint64_t DurableShards::ownEpoch() const { return decimal(membership.epoch); }

uint64_t DurableShards::heldHomeTerm(const std::string& ns, uint32_t shard,
    uint64_t dataEpoch, uint64_t homeEpoch) const {
  if (!dataEpoch || homeEpoch != dataEpoch) return 0;
  auto it = held.find({ns, shard});
  if (it == held.end() || it->second.dataEpoch != dataEpoch || it->second.nodeEpoch != ownEpoch()) return 0;
  return it->second.epoch == heldShardEpoch(ns, shard) ? it->second.epoch : 0;
}

bool DurableShards::eligible() const {
  return registeredForData() && !draining();
}

bool DurableShards::registeredForData() const {
  return settings.objectStore && store && settings.processes > 0 && storeAtomic() &&
      !membership.selfExpired && !membership.identityTaken && ownEpoch() > 0;
}

std::string DurableShards::unavailable() const {
  if (!settings.objectStore) return "this node's membership is not on the object store, which a shard's ownership needs";
  if (settings.processes == 0) return "this node runs no durable process (durableObjects.processes 0)";
  if (membership.conditionalPutAtomic == "false")
    return "the object store's create-if-absent did not hold under concurrency (conditionalPutAtomic false)";
  if (!storeAtomic()) return "the object store's create-if-absent has not been measured yet";
  return {};
}

kj::Promise<ShardRoute> DurableShards::waitForAtomic() {
  if (!settings.objectStore || !store)
    co_return ShardRoute::refuse(503, "DO_UNSUPPORTED_STORE", unavailable());
  const auto until = timer.now() + ATOMIC_WAIT_MS * kj::MILLISECONDS;
  while (membership.conditionalPutAtomic != "true" && membership.conditionalPutAtomic != "false" && timer.now() < until)
    co_await timer.afterDelay(50 * kj::MILLISECONDS);
  if (membership.conditionalPutAtomic == "false")
    co_return ShardRoute::refuse(503, "DO_UNSUPPORTED_STORE", "Durable Objects are not supported on this object store: " + unavailable() +
        "; a shard's single owner relies on it");
  if (membership.conditionalPutAtomic != "true")
    co_return ShardRoute::refuse(503, "STORAGE_UNAVAILABLE", unavailable() + " (" + membership.conditionalPutAtomic + ")");
  co_return ShardRoute{ShardRoute::Kind::LOCAL};
}

std::string DurableShards::termNonce() { return randomHex(16); }

kj::Promise<ShardRoute> DurableShards::acceptHome(const std::string& ns, uint32_t shard, uint64_t dataEpoch) {
  if (!routes || !dataEpoch) return mismatch();
  return registeredRoute({ns, shard}, 0, dataEpoch);
}

kj::Promise<ShardRoute> DurableShards::registeredRoute(Key key, std::optional<uint64_t> incoming, uint64_t home) {
  try {
    if (auto atomic = co_await waitForAtomic(); atomic.kind == ShardRoute::Kind::REFUSE) co_return atomic;
    // A partner change owns this OPEN until it succeeds or loses its
    // lease. Do not race it with a foreground O4 recovery or dispatch an
    // event to the closing ledger.
    auto until = timer.now() + 5 * kj::SECONDS;
    while (routes->switching(key)) {
      if (!eligible() || timer.now() >= until)
        co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "changing shard partners");
      co_await timer.afterDelay(10 * kj::MILLISECONDS);
    }
    if (incoming && draining()) co_return mismatch();
    auto current = routes->current(key);
    // A managed delivery can have been prepared before an O2 relay
    // advance. Resolve the physical home after joining the barrier.
    if (home && (!current || heldHomeTerm(key.first, key.second, home, home) != current)) co_return mismatch();
    if (current) {
      ShardRoute local;
      local.kind = ShardRoute::Kind::LOCAL;
      local.nodeId = settings.nodeId;
      local.nodeEpoch = ownEpoch();
      local.epoch = local.dataEpoch = current;
      auto it = held.find(key);
      if (it != held.end() && it->second.epoch == current && it->second.nodeEpoch == local.nodeEpoch)
        local.dataEpoch = it->second.dataEpoch;
      // Only a continuous local partner change retains both identities:
      // every term since the home opened was this registration's. The
      // sender can have kept an earlier one of them. A cold recovery or a
      // lease change gives the home a new number and must refuse.
      if (incoming && *incoming && *incoming != current &&
          !(current > *incoming && *incoming >= local.dataEpoch))
        co_return mismatch();
      co_return local;
    }
    if (!eligible()) {
      if (incoming && *incoming) co_return mismatch();
      co_return ShardRoute::refuse(503, "DO_UNAVAILABLE", "shard service unavailable");
    }

    // Local requests, designated forwards and idle takeover share one
    // proposal. A cancelled first waiter must not erase a later waiter.
    auto expected = incoming.value_or(0);
    auto route = co_await routes->resolve(key, expected);
    if (route.kind == ShardRoute::Kind::LOCAL) {
      if ((incoming && draining()) || !route.epoch || (expected && expected != route.epoch) ||
          route.nodeEpoch != ownEpoch() || route.epoch != routes->current(key))
        co_return mismatch();
    } else if ((incoming || !eligible()) && route.kind == ShardRoute::Kind::FORWARD) {
      co_return mismatch();
    }
    co_return route;
  } catch (const kj::Exception& e) {
    ++acquireFailures;
    const bool storage = isStorageFailure(e);
    // Keep the public response generic. Sample repeated storage failures
    // on the node, including malformed or incomplete ownership listings.
    if (storage && (acquireFailures & (acquireFailures - 1)) == 0) {
      log("unresolved", key.first, key.second, "\"code\":\"STORAGE_UNAVAILABLE\",\"error\":" +
          quote(e.getDescription().cStr()));
    }
    co_return ShardRoute::refuse(503, storage ? "STORAGE_UNAVAILABLE" : "DO_UNAVAILABLE",
        "could not verify shard ownership");
  }
}

kj::Promise<ShardRoute> DurableShards::route(std::string namespaceId, uint32_t shard) {
  const Key key{namespaceId, shard};
  if (routes && (routes->current(key) || routes->switching(key))) owners.drop(key);
  // The owner decides. A node that lost its own registration or its store's guarantee asks nobody. A drain ends the
  // node's own shards and not its requests to others.
  else if (settings.objectStore && store && !closing && storeAtomic() && ownEpoch() > 0 && !membership.selfExpired &&
      !membership.identityTaken) {
    if (auto found = owners.find(key, membership)) {
      ShardRoute route;
      route.kind = ShardRoute::Kind::FORWARD;
      route.nodeId = std::move(found->owner.nodeId);
      route.address = std::move(found->address);
      route.nodeEpoch = found->owner.nodeEpoch;
      route.epoch = route.dataEpoch = found->owner.term;
      route.kept = true;
      co_return route;
    }
  }
  co_return co_await lookUp(std::move(namespaceId), shard);
}

kj::Promise<ShardRoute> DurableShards::lookUp(std::string namespaceId, uint32_t shard) {
  if (routes) {
    const auto epoch = ownEpoch();
    auto result = co_await registeredRoute({namespaceId, shard}, {});
    if (result.kind != ShardRoute::Kind::REFUSE || !draining() || !registeredForData() ||
        epoch != ownEpoch()) co_return result;
    // Drain can start at any await inside the shared acquisition. No
    // event has run. Only a local caller may now look for another node.
    try {
      co_return co_await routes->duringDrain({namespaceId, shard});
    } catch (const kj::Exception& e) {
      ++acquireFailures;
      co_return ShardRoute::refuse(503, isStorageFailure(e) ? "STORAGE_UNAVAILABLE" : "DO_UNAVAILABLE",
          "could not verify shard ownership");
    }
  }
  try {
    if (auto atomic = co_await waitForAtomic(); atomic.kind == ShardRoute::Kind::REFUSE) co_return atomic;
    if (membership.selfExpired || membership.identityTaken)
      co_return ShardRoute::refuse(503, "DO_OWNER_EXPIRED", "this node's membership expired: it holds no shard until it registers again");
    if (!readOnly) co_return ShardRoute::refuse(503, "DO_UNAVAILABLE", "shard service unavailable");
    co_return co_await readOnly(data::Shard{namespaceId, shard});
  } catch (const kj::Exception& error) {
    ++acquireFailures;
    const bool storage = isStorageFailure(error);
    log("unresolved", namespaceId, shard, "\"code\":\"" + std::string(storage ? "STORAGE_UNAVAILABLE" : "DO_UNAVAILABLE") +
        "\",\"error\":" + quote(error.getDescription().cStr()));
    co_return ShardRoute::refuse(503, storage ? "STORAGE_UNAVAILABLE" : "DO_UNAVAILABLE",
        std::string("the owner of the object's shard could not be found: ") + error.getDescription().cStr());
  }
}

kj::Promise<ShardRoute> DurableShards::accept(std::string namespaceId, uint32_t shard, uint64_t expectedEpoch) {
  if (routes) co_return co_await registeredRoute({namespaceId, shard}, expectedEpoch);
  if (auto atomic = co_await waitForAtomic(); atomic.kind == ShardRoute::Kind::REFUSE) co_return atomic;
  co_return ShardRoute::refuse(503, "DO_UNAVAILABLE", readOnly ? unavailable() : "shard service unavailable");
}

void DurableShards::forwarded(const std::string& namespaceId, uint32_t shard, const ShardRoute& route,
    const std::string& outcome) {
  // Term 0 of a kept owner: it took the shard at an earlier request.
  ++forwards[std::string(route.epoch || route.kept ? "" : "designated-") + outcome];
  const Key key{namespaceId, shard};
  const KeptOwners::Owner owner{route.nodeId, route.nodeEpoch, route.epoch};
  if (outcome == "accepted") owners.accepted(key, owner);
  else owners.refused(key, owner, outcome);
}

void DurableShards::countRefusal(const std::string& code) { ++refusals[code]; }

void DurableShards::fenceOwner(const std::string& namespaceId, uint32_t shard, uint64_t through) {
  const Key key{namespaceId, shard};
  auto& fence = ownerFenceThrough[key];
  fence = std::max(fence, through);
  uint64_t gone = 0;
  if (routes) routes->fence(key, through);
  if (auto own = held.find(key); own != held.end() && own->second.epoch <= fence) {
    gone = own->second.epoch;
    held.erase(own);
  }
  log("owner-fenced", namespaceId, shard, "\"throughShardEpoch\":\"" + std::to_string(fence) + "\"");
  if (gone && shardGone) shardGone(key.first, shard, gone, "fenced");
}

void DurableShards::onShardTaken(ShardTaken callback) {
  shardTaken = std::move(callback);
}

uint32_t DurableShards::dropAll(const std::string& reason) {
  const auto count = static_cast<uint32_t>(held.size());
  owners.clear();
  if (routes) routes->drop();
  if (shardGone) {
    for (const auto& [key, entry] : held) shardGone(key.first, key.second, entry.epoch, reason);
  }
  std::ostringstream shards;
  size_t index = 0;
  for (const auto& [key, entry] : held)
    shards << (index++ ? "," : "") << "{\"namespaceId\":" << quote(shortId(key.first)) << ",\"shard\":" << key.second
           << ",\"epoch\":\"" << entry.epoch << "\"}";
  held.clear();
  dropped += count;
  ++drops;
  lastDrop = "{\"reason\":" + quote(reason) + ",\"shards\":" + std::to_string(count) + ",\"atUnixMs\":" +
      std::to_string(realClockUnixMs()) + "}";
  std::cout << "[do-shard] {\"nodeId\":" << quote(settings.nodeId) << ",\"event\":\"dropped\",\"reason\":" << quote(reason)
            << ",\"shards\":" << count << ",\"held\":[" << shards.str() << "],\"observedAtUnixMs\":" << realClockUnixMs() << "}"
            << std::endl;
  return count;
}

std::string DurableShards::Released::json() const {
  std::ostringstream out;
  out << std::setprecision(6) << "{\"shards\":" << shards << ",\"written\":" << written << ",\"failed\":" << failed
      << ",\"elapsedMs\":" << elapsedMs << ",\"atUnixMs\":" << atUnixMs << "}";
  return out.str();
}

kj::Promise<DurableShards::Released> DurableShards::releaseAll(double deadlineMonotonicMs) {
  Released result;
  const auto started = monotonicMs(timer);
  // A node whose id another process took, or whose membership expired, writes nothing: its shards are given up as they
  // are (the other nodes take them over once its membership is gone).
  if (membership.identityTaken || membership.selfExpired) {
    result.shards = static_cast<uint32_t>(held.size());
    result.failed = result.shards;
    dropAll(membership.identityTaken ? "identity-taken" : "membership-expired");
    result.atUnixMs = realClockUnixMs();
    lastRelease = result.json();
    co_return result;
  }
  if (routes) {
    result.shards = static_cast<uint32_t>(held.size());
    auto remaining = deadlineMonotonicMs - monotonicTimeMs();
    if (remaining > 0) {
      try {
        co_await timer.timeoutAfter(int64_t(remaining * 1000) * kj::MICROSECONDS,
            routes->maintain(deadlineMonotonicMs, result));
      } catch (const kj::Exception& e) {
        KJ_LOG(WARNING, "registered shard departure incomplete", e);
      }
    }
    result.failed = result.shards - result.written;
    releases += result.written;
    releaseFailures += result.failed;
    dropAll("maintenance");
  }
  result.elapsedMs = monotonicMs(timer) - started;
  result.atUnixMs = realClockUnixMs();
  lastRelease = result.json();
  if (!routes) {
    std::cout << "[do-shard] {\"nodeId\":" << quote(settings.nodeId) << ",\"event\":\"released-all\",\"release\":" << lastRelease
              << ",\"observedAtUnixMs\":" << realClockUnixMs() << "}" << std::endl;
  }
  co_return result;
}

std::string DurableShards::json() const {
  auto counts = [](const std::map<std::string, uint64_t>& values) {
    std::string out = "{";
    for (const auto& [name, count] : values) out += (out.size() > 1 ? "," : "") + quote(name) + ":" + std::to_string(count);
    return out + "}";
  };
  std::map<std::string, std::vector<std::pair<uint32_t, Held>>> byNamespace;
  for (const auto& [key, entry] : held) byNamespace[key.first].emplace_back(key.second, entry);
  std::ostringstream out;
  const auto reason = unavailable();
  out << "{\"enabled\":" << (reason.empty() ? "true" : "false") << ",\"unavailable\":" << quote(reason)
      << ",\"processes\":" << settings.processes << ",\"conditionalPutAtomic\":" << quote(membership.conditionalPutAtomic)
      << ",\"held\":{\"count\":" << held.size() << ",\"namespaces\":{";
  size_t n = 0;
  for (const auto& [namespaceId, shards] : byNamespace) {
    out << (n++ ? "," : "") << quote(namespaceId) << ":{\"count\":" << shards.size() << ",\"shards\":[";
    for (size_t i = 0; i < shards.size(); ++i) {
      const auto& [shard, entry] = shards[i];
      out << (i ? "," : "") << "{\"shard\":" << shard << ",\"epoch\":\"" << entry.epoch << "\",\"dataEpoch\":\"" << entry.dataEpoch
          << "\",\"nodeEpoch\":\"" << entry.nodeEpoch << "\",\"reason\":" << quote(entry.reason) << ",\"acquiredAtUnixMs\":"
          << entry.acquiredAtUnixMs << "}";
    }
    out << "]}";
  }
  // Keep the state endpoint's existing fields. Registered owners never
  // used the counters for conditional epoch creates.
  out << "}},\"takeovers\":" << counts(takeovers) << ",\"acquireAttempts\":0,\"acquireConflicts\":0"
      << ",\"acquireFailures\":" << acquireFailures << ",\"acquiredAfterReadBack\":0"
      << ",\"releases\":" << releases << ",\"releaseFailures\":" << releaseFailures << ",\"lastRelease\":" << lastRelease
      << ",\"dropped\":" << dropped << ",\"drops\":" << drops << ",\"lastDrop\":" << lastDrop
      << ",\"refusals\":" << counts(refusals) << ",\"forwards\":" << counts(forwards)
      << ",\"cache\":{\"entries\":" << owners.size() << ",\"hits\":" << owners.hits() << ",\"misses\":" << owners.misses()
      << ",\"owners\":[]}"
      << ",\"listings\":0,\"recordReads\":0,\"ownerProbes\":0,\"waits\":" << waits
      << ",\"store\":" << (store ? store->stats().json() : std::string("null")) << "}";
  return out.str();
}

}  // namespace coworkerd
