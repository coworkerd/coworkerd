#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"

#include "websocket-handoff-progress.h"
#include "websocket-transport.h"
#include "binding-rpc.h"
#include "coworkerd.capnp.h"
#include "native-resource-plan.h"
#include "durable-log.h"
#include "parked-websocket.h"
#include "managed-websocket-delivery.h"
#include "process-pool.h"
#include "egress.h"

#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/time.h>
#include <openssl/rand.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace {

// ---- Inbound WebSocket connections (docs/compatibility.md, section 7) ----
// A connection is a request whose Worker answered 101. It has a relay on the node whose ingress holds the client's
// connection and one on the node that executes the Worker. When both roles are local, a single relay can serve both.
// The registry lets a draining node or a retiring process generation tell its relays to go away (1001).
// Ingress upgrades share one allowance across all tenants.
class WebSocketRegistry final {
public:
  enum class Role { INGRESS, EXECUTION };
  static const char* roleName(Role role) { return role == Role::INGRESS ? "ingress" : "execution"; }
  class Relay {
  public:
    virtual void goAway(const std::string& cause) = 0;
    virtual const coworkerd::DurableLog::ObjectIdentity* durableIdentity() const = 0;
    virtual void continueHome(uint64_t term) {}
    virtual std::string_view managedId() const { return {}; }
    virtual const char* managedRoute() const { return "managed"; }
    virtual std::string_view peerNode() const = 0;
    virtual bool parked() const { return false; }
    virtual bool matchesDurableDefinition(const DurableTarget&, std::string_view) const { return false; }
    Role role = Role::INGRESS;
    bool alsoIngress = false;
    bool serves(Role requested) const { return role == requested || (alsoIngress && requested == Role::INGRESS); }
    std::string tenant, processId;
    uint64_t generation = 0;
  protected:
    ~Relay() = default;
  };
  struct HandoffProof {
    Relay* ready = nullptr;
    kj::Maybe<kj::Promise<std::string>> awaitingHome;
    double expiresAt = 0;
    std::shared_ptr<PeerSocketHandoffAttempt> peer;
  };
  // What a relay counted when it ended: the close code its outer side ended with (1006: no close frame), who closed
  // first, why the node ended it, its messages.
  struct Ended {
    uint16_t code = 1006;
    std::string direction, cause;
    uint64_t toWorker = 0, toClient = 0;
  };
  WebSocketRegistry(uint32_t ingressLimit, bool limitedByDescriptors, uint64_t frameLimit,
      std::shared_ptr<coworkerd::NativeExecutionByteBudget> frameMemory)
      : ingressLimit(ingressLimit), limitedByDescriptors(limitedByDescriptors), frames(std::make_shared<coworkerd::DurableSocketFrameBudget>(frameLimit)),
        frameMemory(std::move(frameMemory)) {}
  uint32_t limit() const { return ingressLimit; }
  uint32_t inUse() const { return ingressInUse; }
  const char* fullReason() const {
    return limitedByDescriptors ? "node descriptors" : "the node's ingress WebSocket capacity is full";
  }
  void noteRefusal(const std::string& tenant) { ++refusedByTenant[tenant]; }
  const std::shared_ptr<coworkerd::DurableSocketFrameBudget>& frameBudget() const { return frames; }
  kj::Maybe<kj::WebSocket::Message> copyOutput(rpc::ThreadedSocketFrame::Reader frame) {
    return coworkerd::copyManagedSocketOutput(frame, frameMemory);
  }
  void accountReceive(kj::WebSocket& socket) {
    KJ_REQUIRE(socket.setReceiveAllocator(coworkerd::webSocketReceiveAllocator(frameMemory)),
        "WebSocket endpoint lacks a budgeted decoder");
  }
  // The key of a std::map entry stays put through insertions. Each successful
  // reservation keeps its own tenant's entry alive until the matching release.
  // The place can therefore move through HTTP, a relay and a managed handoff
  // without owning another copy of the tenant or inferring it from a worker.
  const std::string* reserve(const std::string& tenant) {
    if (ingressInUse >= ingressLimit) {
      noteRefusal(tenant);
      return nullptr;
    }
    auto entry = places.try_emplace(tenant, 0).first;
    ++entry->second;
    ++ingressInUse;
    return &entry->first;
  }
  void release(const std::string& tenant) {
    auto found = places.find(tenant);
    KJ_ASSERT(found != places.end() && found->second > 0 && ingressInUse > 0, "WebSocket place underflow");
    if (--found->second == 0) places.erase(found);
    --ingressInUse;
  }
  void opened(Relay& relay) {
    relays.insert(&relay);
    if (const auto id = relay.managedId(); !id.empty()) {
      KJ_ASSERT(managed.emplace(std::string(id), &relay).second);
      auto& object = *relay.durableIdentity();
      byObject[{object.namespaceId, object.objectId}].insert(&relay);
    }
    for (auto role : {Role::INGRESS, Role::EXECUTION}) {
      if (!relay.serves(role)) continue;
      ++open[index(role)][relay.tenant];
      ++openedTotal[index(role)];
    }
  }
  void openLocalIngress(Relay& relay) {
    KJ_ASSERT(relays.contains(&relay) && !relay.serves(Role::INGRESS));
    relay.alsoIngress = true;
    ++open[index(Role::INGRESS)][relay.tenant];
    ++openedTotal[index(Role::INGRESS)];
  }
  void transferLocalIngress(Relay& from, Relay& to) {
    KJ_ASSERT(from.alsoIngress && !to.serves(Role::INGRESS) && from.tenant == to.tenant);
    from.alsoIngress = false;
    to.alsoIngress = true;
  }
  void splicePeerRelay(Relay& original, Relay& replacement) {
    KJ_ASSERT(original.tenant == replacement.tenant && original.managedId().empty() && replacement.managedId().empty());
    auto entry = relays.extract(&original);
    KJ_ASSERT(!entry.empty());
    entry.value() = &replacement;
    KJ_ASSERT(relays.insert(std::move(entry)).inserted);
    for (auto role : {Role::INGRESS, Role::EXECUTION}) {
      if (original.serves(role) && !replacement.serves(role)) {
        auto& tenants = open[index(role)];
        auto found = tenants.find(original.tenant);
        KJ_ASSERT(found != tenants.end());
        if (--found->second == 0) tenants.erase(found);
      } else if (replacement.serves(role) && !original.serves(role)) {
        ++open[index(role)][replacement.tenant];
        ++openedTotal[index(role)];
      }
    }
  }
  void closed(Relay& relay, const Ended& ended, const std::optional<Ended>& localIngress = {},
      bool handedOff = false) {
    relays.erase(&relay);
    if (const auto id = relay.managedId(); !id.empty()) {
      managed.erase(std::string(id));
      auto& object = *relay.durableIdentity();
      auto found = byObject.find({object.namespaceId, object.objectId});
      found->second.erase(&relay);
      if (found->second.empty()) byObject.erase(found);
    }
    for (auto role : {Role::INGRESS, Role::EXECUTION}) {
      if (!relay.serves(role)) continue;
      auto& tenants = open[index(role)];
      if (auto found = tenants.find(relay.tenant); found != tenants.end() && --found->second == 0) tenants.erase(found);
      if (handedOff) continue;
      auto& totals = closedTotals[index(role)];
      const auto& result = role == Role::INGRESS && localIngress ? *localIngress : ended;
      ++totals.codes[std::to_string(result.code)];
      if (!result.cause.empty()) ++totals.causes[result.cause];
      totals.toWorker += result.toWorker;
      totals.toClient += result.toClient;
    }
  }
  Relay* managedSocket(std::string_view id) {
    const auto found = managed.find(id);
    return found == managed.end() ? nullptr : found->second;
  }
  std::string offerHandoff(const SocketHandoffParent& parent, std::shared_ptr<PeerSocketHandoffAttempt> peer = {}) {
    std::array<unsigned char, coworkerd::WEBSOCKET_HANDOFF_NONCE_SIZE / 2> random;
    if (RAND_bytes(random.data(), random.size()) != 1) return {};
    static constexpr char HEX[] = "0123456789abcdef";
    std::string nonce;
    for (auto byte : random) {
      nonce += HEX[byte >> 4];
      nonce += HEX[byte & 15];
    }
    const auto expiresAt = monotonicTimeMs() + double(SOCKET_HANDOFF_OFFER_LIFETIME / kj::MILLISECONDS);
    if (peer) {
      peer->nonce = nonce;
      peer->expiresAt = expiresAt;
    }
    if (!handoffOffers.emplace(nonce, HandoffOffer{parent, expiresAt, std::move(peer)}).second) return {};
    return nonce;
  }
  void expireHandoff(std::string_view nonce) {
    if (auto found = handoffOffers.find(nonce); found != handoffOffers.end()) {
      ++handoffOutcomes["expired"];
      if (found->second.awaitingHome && found->second.awaitingHome->isWaiting()) {
        found->second.awaitingHome->fulfill(std::string());
      }
      handoffOffers.erase(found);
    }
  }
  void acknowledgeHandoffHome(std::string_view nonce, Relay& home) {
    auto offer = currentHandoff(nonce);
    if (offer == handoffOffers.end() || offer->second.peer) return;
    offer->second.home = &home;
    if (offer->second.awaitingHome && offer->second.awaitingHome->isWaiting()) {
      offer->second.awaitingHome->fulfill(std::string(home.managedId()));
    }
    recordHandoffProofs(offer);
  }
  void acknowledgePeerHandoffHome(std::string_view nonce, kj::Maybe<rpc::PeerSocketHandoffTransport::Client> transport) {
    auto offer = currentHandoff(nonce);
    if (offer == handoffOffers.end() || !offer->second.peer || offer->second.peerHome) return;
    offer->second.peerHome = true;
    KJ_IF_SOME(home, transport) {
      offer->second.peer->home = kj::mv(home);
      offer->second.peer->homeReady = true;
      offer->second.peer->readiness.notify();
    }
    recordHandoffProofs(offer);
  }
  bool canPrepareOrdinaryHandoff(
      std::string_view nonce, const std::string& invocation, InvocationLeaseGeneration generation) {
    if (nonce.empty()) return false;
    auto offer = currentHandoff(nonce);
    return offer != handoffOffers.end() && !offer->second.ordinary && offer->second.parent.matches(invocation, generation);
  }
  HandoffProof proveOrdinaryHandoff(
      std::string_view nonce, const std::string& invocation, InvocationLeaseGeneration generation) {
    auto offer = currentHandoff(nonce);
    if (offer == handoffOffers.end()) return {};
    if (!offer->second.parent.matches(invocation, generation)) {
      ++handoffOutcomes["ordinary-attempt-mismatch"];
      return {};
    }
    if (offer->second.ordinary) {
      ++handoffOutcomes["ordinary-replayed"];
      return {};
    }
    offer->second.ordinary = true;
    if (auto peer = offer->second.peer) {
      recordHandoffProofs(offer);
      HandoffProof proof;
      proof.peer = std::move(peer);
      return proof;
    }
    auto* home = offer->second.home;
    const auto expiresAt = offer->second.expiresAt;
    if (home == nullptr) {
      auto ready = kj::newPromiseAndFulfiller<std::string>();
      offer->second.awaitingHome = kj::mv(ready.fulfiller);
      return {nullptr, kj::mv(ready.promise), expiresAt};
    }
    recordHandoffProofs(offer);
    return {home, kj::none, expiresAt};
  }
  void checkReplayedHandoffForTest(std::string_view nonce, const std::string& invocation,
      InvocationLeaseGeneration generation) {
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      std::error_code error;
      if (fs::exists(fs::path(test) / "check-replayed-socket-proof", error)) {
        auto noHandoff = [](const HandoffProof& proof) {
          KJ_REQUIRE(proof.ready == nullptr && proof.awaitingHome == kj::none && !proof.peer,
              "a test replay created a second handoff");
        };
        auto previous = std::exchange(ordinaryHandoffProofForTest, std::string(nonce));
        if (!previous.empty() && previous != nonce) noHandoff(proveOrdinaryHandoff(previous, invocation, generation));
        noHandoff(proveOrdinaryHandoff(nonce, invocation, generation));
      }
    }
  }
  void recordHandoffDisposition(std::string_view disposition) { ++handoffDispositions[std::string(disposition)]; }
  std::optional<std::string> managedSocketState(std::string_view id) const {
    const auto found = managed.find(id);
    if (found == managed.end()) return std::nullopt;
    const auto& relay = *found->second;
    return "{\"id\":\"" + jsonEscape(std::string(id)) + "\",\"route\":\"" + relay.managedRoute() + "\",\"parked\":" +
        (relay.parked() ? "true" : "false") + ",\"peerNodeId\":\"" +
        jsonEscape(std::string(relay.peerNode())) + "\",\"processId\":\"" +
        jsonEscape(relay.processId) + "\"}";
  }
  const std::set<Relay*>& managedObject(const std::string& ns, const std::string& object) const {
    static const std::set<Relay*> empty;
    auto found = byObject.find({ns, object});
    return found == byObject.end() ? empty : found->second;
  }
  bool validateSocketDefinition(const DurableTarget& target, std::string_view definition) {
    bool valid = !target.socket;
    for (auto* relay : managedObject(target.namespaceId, target.objectId)) {
      if (relay->matchesDurableDefinition(target, definition)) {
        if (target.socket && relay->managedId() == target.socket->id) valid = true;
      } else {
        relay->goAway("definition-changed");
      }
    }
    return valid;
  }
  void goAwayNamespaces(const std::vector<std::string>& namespaces) {
    goAwayWhere("definition-changed", [&](const Relay& relay) {
      auto* object = relay.durableIdentity();
      return object && std::find(namespaces.begin(), namespaces.end(), object->namespaceId) != namespaces.end();
    });
  }
  // Every relay here (the drain), or those executing on one process generation (its recovery), told to go away.
  uint32_t goAway(const std::string& cause) { return goAwayWhere(cause, [](const Relay&) { return true; }, true); }
  // Those executing on the durable processes (d0, ...): this node no longer owns their objects.
  uint32_t goAwayDurable(const std::string& cause) {
    return goAwayWhere(cause, [](const Relay& relay) { return relay.role == Role::EXECUTION && relay.processId.starts_with("d"); });
  }
  void goAwayGeneration(const std::string& processId, uint64_t generation, coworkerd::ProcessPool::Retirement why) {
    using Retirement = coworkerd::ProcessPool::Retirement;
    auto attached = [&](const Relay& relay) {
      return relay.role == Role::EXECUTION && relay.processId == processId &&
          relay.generation == generation && !relay.parked();
    };
    // An attached managed socket loses its home on either WAL loss or reap.
    // Other transports observe a crash themselves and drain during recovery.
    if (why != Retirement::RECOVERY) {
      goAwayWhere("worker-lost", [&](const Relay& relay) {
        return attached(relay) && !relay.managedId().empty();
      });
    }
    if (why != Retirement::CRASH) {
      goAwayWhere("recovery", [&](const Relay& relay) {
        return attached(relay) && (why == Retirement::RECOVERY || relay.managedId().empty());
      });
    }
  }
  void continueShard(const std::string& ns, uint32_t shard, uint64_t term, uint64_t prior, uint64_t dataEpoch) {
    for (auto* relay: relays) {
      auto* object = relay->durableIdentity();
      if (object && object->namespaceId == ns && object->shard == shard &&
          object->shardEpoch == prior && object->dataEpoch == dataEpoch) relay->continueHome(term);
    }
  }
  uint32_t goAwayShard(const std::string& namespaceId, uint32_t shard) {
    return goAwayWhere("owner-expired", [&](const Relay& relay) {
      const auto* object = relay.durableIdentity();
      return object && object->namespaceId == namespaceId && object->shard == shard;
    });
  }
  void retireSockets(const coworkerd::DurableLog::ObjectIdentity& root,
      const std::string& process, uint64_t generation) {
    goAwayWhere("actor-reset", [&](const Relay& relay) {
      auto* object = relay.durableIdentity();
      return object && !relay.parked() && relay.processId == process && relay.generation == generation &&
          object->namespaceId == root.namespaceId && object->objectId == root.objectId &&
          object->dataEpoch == root.dataEpoch && object->shardEpoch == root.shardEpoch;
    });
  }
  uint32_t goAwayObject(const auto& target, const std::string& cause = "definition-changed") {
    return goAwayWhere(cause, [&](const Relay& relay) {
      const auto* object = relay.durableIdentity();
      return object && object->namespaceId == target.namespaceId &&
          object->objectId == target.objectId && object->dataEpoch == target.dataEpoch &&
          object->shardEpoch == target.shardEpoch;
    });
  }
  void keepManagedTransport(kj::Promise<void> transport) {
    managedTransports.add(kj::mv(transport));
  }
  void stopManagedTransports() { managedTransports.clear(); }
  void recordHandoffPrepare() { ++handoffPrepareAttempts; }
  void recordSocketWake() { ++socketWakes; }
  size_t openCount() const { return relays.size(); }
  size_t openCount(Role role) const {
    return static_cast<size_t>(std::count_if(relays.begin(), relays.end(), [role](const Relay* relay) { return relay->serves(role); }));
  }
  std::string json() const {
    auto counts = [](const std::map<std::string, uint64_t>& values) {
      std::string out = "{";
      for (const auto& [key, count] : values) out += (out.size() > 1 ? "," : "") + ("\"" + jsonEscape(key) + "\":") + std::to_string(count);
      return out + "}";
    };
    std::string out = "{\"limitPerNode\":" + std::to_string(ingressLimit) + ",\"inUse\":" + std::to_string(ingressInUse) +
        ",\"open\":" + std::to_string(relays.size());
    for (auto role : {Role::INGRESS, Role::EXECUTION}) {
      const auto i = index(role);
      uint64_t total = 0;
      for (const auto& [tenant, count] : open[i]) total += count;
      out += ",\"" + std::string(roleName(role)) + "\":{\"open\":" + std::to_string(total) + ",\"tenants\":" + counts(open[i]) +
          ",\"opened\":" + std::to_string(openedTotal[i]) + ",\"closeCodes\":" + counts(closedTotals[i].codes) +
          ",\"endedBy\":" + counts(closedTotals[i].causes) + ",\"messages\":{\"toWorker\":" + std::to_string(closedTotals[i].toWorker) +
          ",\"toClient\":" + std::to_string(closedTotals[i].toClient) + "}}";
    }
    const auto parked = std::count_if(managed.begin(), managed.end(),
        [](const auto& entry) { return entry.second->parked(); });
    return out + ",\"places\":" + counts({places.begin(), places.end()}) + ",\"refused\":" + counts(refusedByTenant) +
        ",\"toldToGoAway\":" + counts(goneAway) + ",\"parked\":" + std::to_string(parked) +
        ",\"handoffProofs\":" + counts(handoffOutcomes) +
        ",\"handoffDispositions\":" + counts(handoffDispositions) +
        ",\"handoffPrepareAttempts\":" + std::to_string(handoffPrepareAttempts) +
        ",\"socketWakes\":" + std::to_string(socketWakes) +
        ",\"homeFrames\":{\"limitBytes\":" + std::to_string(frames->limitBytes()) +
        ",\"reservedBytes\":" + std::to_string(frames->usedBytes()) +
        ",\"refused\":" + std::to_string(frames->refusals()) + "}}";
  }

private:
  struct HandoffOffer {
    SocketHandoffParent parent;
    double expiresAt;
    std::shared_ptr<PeerSocketHandoffAttempt> peer;
    bool ordinary = false;
    bool peerHome = false;
    Relay* home = nullptr;
    kj::Own<kj::PromiseFulfiller<std::string>> awaitingHome;
  };
  std::string ordinaryHandoffProofForTest;
  using HandoffOffers = std::map<std::string, HandoffOffer, std::less<>>;
  HandoffOffers::iterator currentHandoff(std::string_view nonce) {
    auto offer = handoffOffers.find(nonce);
    if (offer != handoffOffers.end() && offer->second.expiresAt <= monotonicTimeMs()) {
      expireHandoff(nonce);
      return handoffOffers.end();
    }
    return offer;
  }
  void recordHandoffProofs(HandoffOffers::iterator offer) {
    if (!offer->second.ordinary) return;
    if (offer->second.peer) {
      if (!offer->second.peerHome) return;
      ++handoffOutcomes["peer-matched"];
    } else {
      if (!offer->second.home) return;
      ++handoffOutcomes["matched"];
    }
    handoffOffers.erase(offer);
  }
  HandoffOffers handoffOffers;
  std::map<std::string, uint64_t> handoffOutcomes, handoffDispositions;
  static size_t index(Role role) { return role == Role::INGRESS ? 0 : 1; }
  template <typename Which>
  uint32_t goAwayWhere(const std::string& cause, Which which, bool countBothRoles = false) {
    std::vector<Relay*> chosen;
    for (auto* relay : relays) if (which(*relay)) chosen.push_back(relay);
    uint32_t notified = 0;
    for (auto* relay : chosen) {
      notified += 1 + (countBothRoles && relay->alsoIngress);
      relay->goAway(cause);
    }
    goneAway[cause] += notified;
    return notified;
  }
  struct Totals { std::map<std::string, uint64_t> codes, causes; uint64_t toWorker = 0, toClient = 0; };
  const uint32_t ingressLimit;
  const bool limitedByDescriptors;
  const std::shared_ptr<coworkerd::DurableSocketFrameBudget> frames;
  const std::shared_ptr<coworkerd::NativeExecutionByteBudget> frameMemory;
  uint32_t ingressInUse = 0;
  std::set<Relay*> relays;
  std::map<std::string, Relay*, std::less<>> managed;
  std::map<std::pair<std::string, std::string>, std::set<Relay*>> byObject;
  uint64_t socketWakes = 0, handoffPrepareAttempts = 0;
  std::map<std::string, uint32_t> places;
  std::array<std::map<std::string, uint64_t>, 2> open;
  std::array<uint64_t, 2> openedTotal{};
  std::array<Totals, 2> closedTotals;
  std::map<std::string, uint64_t> refusedByTenant, goneAway;
  struct ManagedTransportErrors final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&&) override {}
  } managedTransportErrors;
  kj::TaskSet managedTransports{managedTransportErrors};
};

using coworkerd::binding_rpc::JS_RPC_TARGET_TYPE_ID;
using coworkerd::binding_rpc::JS_RPC_BIND_METHOD;
using coworkerd::binding_rpc::copyCallParams;
using coworkerd::binding_rpc::LeaseMembrane;
using coworkerd::binding_rpc::RpcDescriptorDispatcher;

}  // namespace
