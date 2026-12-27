#pragma once

#include "coworkerd.capnp.h"
#include "member-directory.h"
#include "native-resource-plan.h"
#include "peer-auth.h"
#include "peer-capabilities.h"
#include "peer-liveness.h"
#include "peer-purpose-router.h"
#include "recovery-gate.h"
#include "rpc-clock.h"
#include "support.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/refcount.h>

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <strings.h>
#include <utility>
#include <vector>

namespace coworkerd {

struct SignedPeerConnect {
  uint64_t signingGeneration = 0;
  std::vector<std::pair<std::string, std::string>> headers;
  PeerAuth::ConnectChallenge challenge;
};

// Loop-local auth interface used by PeerSessionPool. CONTROL (and standalone
// tests) bind directly to PeerAuth; worker/forwarding loops bind over their
// private control channel while reading signingGeneration lock-free.
class PeerAuthClient {
public:
  virtual ~PeerAuthClient() noexcept(false) = default;
  virtual uint64_t currentSigningGeneration() const = 0;
  virtual kj::Promise<SignedPeerConnect> signConnect(
      const std::string& targetServerId, PeerCapabilities capabilities) = 0;
  virtual kj::Promise<PeerCapabilities> verifyConnectResponse(
      const SignedPeerConnect& signedConnect,
      const std::vector<std::pair<std::string, std::string>>& responseHeaders) = 0;
};

class DirectPeerAuthClient final: public PeerAuthClient {
public:
  DirectPeerAuthClient(PeerAuth& auth, const kj::HttpHeaderTable& headerTable)
      : auth(auth), headerTable(headerTable) {}

  uint64_t currentSigningGeneration() const override {
    return auth.signingGeneration();
  }

  kj::Promise<SignedPeerConnect> signConnect(
      const std::string& targetServerId, PeerCapabilities capabilities) override {
    SignedPeerConnect out;
    out.signingGeneration = auth.signingGeneration();
    kj::HttpHeaders headers(headerTable);
    out.challenge = auth.signConnect(headers, targetServerId, capabilities);
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      out.headers.emplace_back(std::string(name.cStr(), name.size()),
          std::string(value.cStr(), value.size()));
    });
    return out;
  }

  kj::Promise<PeerCapabilities> verifyConnectResponse(
      const SignedPeerConnect& signedConnect,
      const std::vector<std::pair<std::string, std::string>>& responseHeaders) override {
    kj::HttpHeaders headers(headerTable);
    for (const auto& [name, value] : responseHeaders) {
      headers.addPtrPtr(name.c_str(), value.c_str());
    }
    return auth.verifyConnectCapabilities(
        headers, signedConnect.challenge, PeerAuth::ConnectDirection::RESPONSE);
  }

private:
  PeerAuth& auth;
  const kj::HttpHeaderTable& headerTable;
};

// One established outbound peer Cap'n Proto session owned entirely by the
// event loop that created its PeerSessionPool.
class PeerSession final {
public:
  PeerSession(
      uint64_t generation,
      uint64_t signingGeneration,
      double openedAtMs,
      std::string memberIdentity,
      std::unique_ptr<InvocationSocketCredit> socketCredit,
      kj::Own<kj::NetworkAddress> address,
      kj::Own<kj::HttpClient> connector,
      kj::Own<kj::AsyncIoStream> stream,
      kj::Own<CoarseTwoPartyClient> rpcSystem,
      v1::rpc::PeerServer::Client peer)
      : generation(generation),
        signingGeneration(signingGeneration),
        openedAt(openedAtMs),
        memberIdentity(std::move(memberIdentity)),
        socketCredit(std::move(socketCredit)),
        address(kj::mv(address)),
        connector(kj::mv(connector)),
        stream(kj::mv(stream)),
        rpcSystem(kj::mv(rpcSystem)),
        peer(kj::mv(peer)) {}

  v1::rpc::PeerServer::Client& client() { return peer; }
  uint64_t nextShortAttempt() {
    KJ_REQUIRE(shortSequence != UINT64_MAX, "peer short-call sequence exhausted");
    return ++shortSequence;
  }
  uint64_t getGeneration() const { return generation; }
  uint64_t getSigningGeneration() const { return signingGeneration; }
  double openedAtMs() const { return openedAt; }
  const std::string& identity() const { return memberIdentity; }

  void setOwnerTailSupport(bool supported) { ownerTailSupport = supported; }
  bool supportsOwnerTail() const { return ownerTailSupport; }
  void setPeerCapabilities(PeerCapabilities bits) { peerCapabilities = bits; }
  PeerCapabilities negotiatedPeerCapabilities() const { return peerCapabilities; }

  void watchDisconnect(PeerLivenessClock& clock, kj::Function<void()> observed) {
    auto keepalive = runPeerKeepalive(clock, [this]() {
      return peer.keepAliveRequest().send().ignoreResult();
    });
    disconnectWatch = rpcSystem->onDisconnect().exclusiveJoin(kj::mv(keepalive))
        .catch_([this](kj::Exception&&) {
          kj::runCatchingExceptions([this]() { stream->abortRead(); });
          kj::runCatchingExceptions([this]() { stream->shutdownWrite(); });
        }).then([this, observed = kj::mv(observed)]() mutable {
          if (markDisconnected()) observed();
        }).eagerlyEvaluate(nullptr);
  }

  // Only CONTROL checks this weak observation. It never needs to retain or
  // call the loop's RPC session to validate an outstanding handoff.
  std::weak_ptr<const uint64_t> handoffSigningGeneration() const { return handoffs; }
  void retireHandoffs() { handoffs.reset(); }

  bool isDisconnected() const { return disconnected; }

  bool markDisconnected() {
    if (disconnected) return false;
    disconnected = true;
    retireHandoffs();
    return true;
  }
  // A page of a tail did not come in time: the session is not used for tails any more (DurableTailConnection).
  bool markTailFailed() { return !std::exchange(tailFailed, true); }
  bool canFetchTails() const { return !disconnected && !tailFailed; }

private:
  uint64_t shortSequence = 0;
  // Destroy disconnectWatch -> peer -> rpcSystem -> stream -> connector -> address -> socketCredit.
  const uint64_t generation;
  const uint64_t signingGeneration;
  std::shared_ptr<const uint64_t> handoffs = std::make_shared<const uint64_t>(signingGeneration);
  const double openedAt;
  const std::string memberIdentity;
  std::unique_ptr<InvocationSocketCredit> socketCredit;
  kj::Own<kj::NetworkAddress> address;
  kj::Own<kj::HttpClient> connector;
  kj::Own<kj::AsyncIoStream> stream;
  kj::Own<CoarseTwoPartyClient> rpcSystem;
  v1::rpc::PeerServer::Client peer;
  bool disconnected = false;
  bool tailFailed = false;
  bool ownerTailSupport = false;
  PeerCapabilities peerCapabilities = 0;
  kj::Promise<void> disconnectWatch = kj::READY_NOW;
};

// Opens one outbound peer session: the Cap'n Proto CONNECT to `addressText`, signed for `targetServerId` and naming
// `purpose`, whose 200 answer comes before any Cap'n Proto message, so that the accepting node can hand the socket to
// the loop that owns the purpose. The session's descriptor is counted as PEER_OUTBOUND in `sockets`, when given. No
// timeout of its own: whoever dials bounds it.
inline kj::Promise<kj::Rc<PeerSession>> dialPeerSession(kj::Network& network, kj::Timer& timer,
    const kj::HttpHeaderTable& headerTable, PeerAuthClient& authClient, std::shared_ptr<InvocationSocketBudget> sockets,
    std::string purpose, PeerCapabilities advertisedCapabilities, RpcMessageCounts& rpcMessages,
    std::string targetServerId, std::string addressText, std::string memberIdentity, uint64_t generation) {
  std::unique_ptr<InvocationSocketCredit> socketCredit;
  if (sockets) {
    socketCredit = std::make_unique<InvocationSocketCredit>(sockets, InvocationSocket::PEER_OUTBOUND);
    KJ_REQUIRE(socketCredit->isAcquired(), "node descriptors exhausted for outbound peer session");
  }
  auto signedConnect = co_await authClient.signConnect(targetServerId, advertisedCapabilities);
  auto address = co_await network.parseAddress(addressText.c_str());
  auto connector = kj::newHttpClient(timer, headerTable, *address);
  kj::HttpHeaders connectHeaders(headerTable);
  connectHeaders.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
  if (!purpose.empty()) {
    connectHeaders.addPtrPtr("X-Coworkerd-Peer-Purpose", purpose.c_str());
  }
  for (const auto& [name, value] : signedConnect.headers) {
    connectHeaders.addPtrPtr(name.c_str(), value.c_str());
  }
  auto tunnel = connector->connect("coworkerd-peer", connectHeaders, {});
  // Await the 200 CONNECT response BEFORE creating CoarseTwoPartyClient or
  // sending any Cap'n Proto Bootstrap message. That guarantees zero RPC bytes
  // are pipelined before the peer authenticates and finishes purpose handoff.
  auto status = co_await kj::mv(tunnel.status);
  KJ_REQUIRE(status.statusCode == 200, "peer rejected Cap'n Proto CONNECT", status.statusCode);
  KJ_REQUIRE(peerHeader(*status.headers, "x-coworkerd-peer-protocol") == "2",
      "incompatible peer protocol revision");
  bool tailOwnerSupported = false;
  std::vector<std::pair<std::string, std::string>> responseHeaders;
  status.headers->forEach([&](kj::StringPtr name, kj::StringPtr value) {
    if (strcasecmp(name.cStr(), "x-coworkerd-tail-owner") == 0 && value == "1") {
      tailOwnerSupported = true;
    }
    responseHeaders.emplace_back(std::string(name.cStr(), name.size()),
        std::string(value.cStr(), value.size()));
  });
  const auto remoteCaps = co_await authClient.verifyConnectResponse(signedConnect, responseHeaders);
  auto stream = kj::mv(tunnel.connection);
  auto rpcSystem = kj::heap<CoarseTwoPartyClient>(*stream, rpcMessages);
  auto peerClient = rpcSystem->bootstrap().castAs<v1::rpc::PeerServer>();
  auto session = kj::rc<PeerSession>(
      generation,
      signedConnect.signingGeneration,
      monotonicTimeMs(),
      std::move(memberIdentity),
      std::move(socketCredit),
      kj::mv(address),
      kj::mv(connector),
      kj::mv(stream),
      kj::mv(rpcSystem),
      kj::mv(peerClient));
  session->setOwnerTailSupport(tailOwnerSupported);
  session->setPeerCapabilities(remoteCaps & advertisedCapabilities);
  co_return kj::mv(session);
}

// Loop-agnostic outbound peer session pool. Not coupled to ForwardingLoops so
// forwarding loops, CONTROL, or a dedicated durability loop can each own one
// with its own CONNECT purpose header and keepalive clock.
class PeerSessionPool final {
public:
  struct PeerMetrics {
    bool connected = false;
    bool connecting = false;
    uint64_t connectAttempts = 0;
    uint64_t successfulConnections = 0;
    uint64_t disconnects = 0;
  };
  using MetricsSnapshot = std::map<std::string, PeerMetrics>;

  // Loop-local writer publishes immutable snapshots of PeerSessionPool::metrics()
  // whenever session state or counters change; cross-thread readers (such as
  // GET /__coworkerd/state on CONTROL) read the latest snapshot without waiting
  // on the owning loop.
  class MetricsPublication final {
  public:
    void publish(MetricsSnapshot snapshot) {
      auto next = std::make_shared<const MetricsSnapshot>(std::move(snapshot));
      std::lock_guard lock(mutex);
      current = std::move(next);
    }

    std::shared_ptr<const MetricsSnapshot> snapshot() const {
      std::lock_guard lock(mutex);
      return current;
    }

  private:
    mutable std::mutex mutex;
    std::shared_ptr<const MetricsSnapshot> current;
  };

  struct AggregatedPeerMetrics {
    uint64_t connected = 0;
    uint64_t connecting = 0;
    uint64_t connectAttempts = 0;
    uint64_t successfulConnections = 0;
    uint64_t disconnects = 0;
  };

  static std::map<std::string, AggregatedPeerMetrics> aggregateMetrics(
      const std::vector<std::shared_ptr<MetricsPublication>>& publications) {
    std::map<std::string, AggregatedPeerMetrics> totals;
    for (const auto& publication : publications) {
      if (!publication) continue;
      auto snap = publication->snapshot();
      if (!snap) continue;
      for (const auto& [serverId, item] : *snap) {
        auto& total = totals[serverId];
        if (item.connected) ++total.connected;
        if (item.connecting) ++total.connecting;
        total.connectAttempts += item.connectAttempts;
        total.successfulConnections += item.successfulConnections;
        total.disconnects += item.disconnects;
      }
    }
    return totals;
  }

  static std::string aggregatedMetricsJson(const std::map<std::string, AggregatedPeerMetrics>& totals) {
    std::ostringstream out;
    out << '{';
    size_t index = 0;
    for (const auto& [serverId, item] : totals) {
      if (index++ > 0) out << ',';
      out << '"' << jsonEscape(serverId) << "\":{\"connected\":" << item.connected
          << ",\"connecting\":" << item.connecting
          << ",\"connectAttempts\":" << item.connectAttempts
          << ",\"successfulConnections\":" << item.successfulConnections
          << ",\"disconnects\":" << item.disconnects << '}';
    }
    out << '}';
    return out.str();
  }

  PeerSessionPool(
      kj::Network& network,
      kj::Timer& timer,
      const kj::HttpHeaderTable& headerTable,
      const MemberDirectoryPublication& directory,
      PeerAuthClient& authClient,
      std::shared_ptr<InvocationSocketBudget> sockets,
      std::string purpose,
      PeerCapabilities advertisedCapabilities,
      unsigned maxConcurrentConnects = 4,
      std::shared_ptr<MetricsPublication> publishedMetrics = nullptr)
      : network(network),
        timer(timer),
        headerTable(headerTable),
        directory(directory),
        directoryReader(directory),
        authClient(authClient),
        sockets(std::move(sockets)),
        purpose(std::move(purpose)),
        advertisedCapabilities(advertisedCapabilities),
        peerClock(timer),
        peerConnects(timer, maxConcurrentConnects),
        cleanupTasks(cleanupErrors),
        publishedMetrics(std::move(publishedMetrics)),
        wakeState(std::make_shared<WakeState>()) {
    observerId = directory.addObserver([wake = wakeState]() {
      kj::Maybe<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> notify;
      {
        std::lock_guard lock(wake->mutex);
        if (wake->stopped) return;
        wake->pending = true;
        notify = kj::mv(wake->fulfiller);
        wake->fulfiller = kj::none;
      }
      KJ_IF_SOME(fulfiller, notify) { fulfiller->fulfill(); }
    });
    directoryWatch = watchDirectory().eagerlyEvaluate(nullptr);
  }

  bool allowsShortHttp() const { return (advertisedCapabilities & PEER_SHORT_OBJECT_HTTP) != 0; }

  ~PeerSessionPool() noexcept(false) {
    directory.removeObserver(observerId);
    {
      std::lock_guard lock(wakeState->mutex);
      wakeState->stopped = true;
      wakeState->fulfiller = kj::none;
    }
    directoryWatch = kj::READY_NOW;
    cleanupTasks.clear();
    if (publishedMetrics != nullptr && !peerStates.empty()) {
      for (auto& [_, state] : peerStates) {
        state.connection = kj::none;
        state.connecting = kj::none;
        state.connectingSettled = false;
      }
      publishMetrics();
    }
  }

  KJ_DISALLOW_COPY_AND_MOVE(PeerSessionPool);

  PeerLivenessClock& livenessClock() { return peerClock; }
  RpcMessageCounts& messageCounts() { return rpcMessages; }
  const MemberDirectoryView* currentDirectory() { return directoryReader.get(); }

  void reconcileDirectory() {
    const auto* view = directoryReader.get();
    if (view == nullptr) return;
    const auto signingGen = authClient.currentSigningGeneration();
    bool changed = false;
    for (auto& [targetServerId, state] : peerStates) {
      const auto* current = view->member(targetServerId);
      const std::string latestIdentity = current ? current->memberIdentity() : std::string();
      if (state.memberIdentity != latestIdentity || state.signingGeneration != signingGen) {
        state.retireConnection();
        state.connecting = kj::none;
        state.connectingSettled = false;
        state.stale = false;
        ++state.generation;
        state.memberIdentity = latestIdentity;
        state.signingGeneration = signingGen;
        changed = true;
      }
    }
    if (changed) publishMetrics();
  }

  kj::Promise<kj::Rc<PeerSession>> getSession(
      const std::string& targetServerId,
      const std::string& addressText,
      const std::string& memberIdentity,
      uint32_t timeoutMs) {
    reconcileDirectory();
    if (const auto* view = directoryReader.get(); view != nullptr) {
      const auto* current = view->member(targetServerId);
      KJ_REQUIRE(current != nullptr && current->memberIdentity() == memberIdentity,
          "target peer is no longer in membership at expected identity", targetServerId.c_str());
    }
    auto& state = peerStates[targetServerId];
    const auto signingGen = authClient.currentSigningGeneration();
    if (state.memberIdentity != memberIdentity || state.signingGeneration != signingGen) {
      state.retireConnection();
      state.connecting = kj::none;
      state.connectingSettled = false;
      state.stale = false;
      ++state.generation;
      state.memberIdentity = memberIdentity;
      state.signingGeneration = signingGen;
    }
    bool clearedConnection = false;
    KJ_IF_SOME(connection, state.connection) {
      if (!state.stale && !connection->isDisconnected()) return connection.addRef();
      state.retireConnection();
      clearedConnection = true;
    }
    state.stale = false;
    if (state.connectingSettled) {
      state.connecting = kj::none;
      state.connectingSettled = false;
    }
    KJ_IF_SOME(connecting, state.connecting) {
      if (clearedConnection) publishMetrics();
      return connecting.addBranch();
    }

    const auto generation = ++state.generation;
    const auto dialSigningGen = state.signingGeneration;
    ++state.connectAttempts;
    state.connectingSettled = false;
    auto connected = connectPeer(targetServerId, addressText, memberIdentity, generation, timeoutMs)
        .then([this, targetServerId, memberIdentity, generation, dialSigningGen](kj::Rc<PeerSession>&& session)
                  -> kj::Rc<PeerSession> {
          // Never touch state.connecting inside the fork's own continuation:
          // when every caller waiting on it was cancelled, releasing connecting
          // here destroys the fork while it runs its callback (use after free
          // in KJ's ForkHub). Mark connectingSettled and leave cleanup to
          // getSession(), reconcileDirectory(), or the next-turn cleanup task.
          const auto* view = directoryReader.get();
          const bool memberCurrent = view == nullptr ||
              (view->member(targetServerId) != nullptr &&
               view->member(targetServerId)->memberIdentity() == memberIdentity);
          const auto currentSigning = authClient.currentSigningGeneration();
          const bool keyCurrent = currentSigning == session->getSigningGeneration() &&
              currentSigning == dialSigningGen;
          auto found = peerStates.find(targetServerId);
          if (!memberCurrent || !keyCurrent || found == peerStates.end() ||
              found->second.generation != generation) {
            if (found != peerStates.end() && found->second.generation == generation) {
              found->second.connectingSettled = true;
              scheduleSettledCleanup(targetServerId, generation);
              publishMetrics();
            }
            session->markDisconnected();
            kj::throwRecoverableException(KJ_EXCEPTION(DISCONNECTED,
                "peer identity or signing key changed during connect"));
          }
          found->second.connection = session.addRef();
          found->second.connectingSettled = true;
          ++found->second.successfulConnections;
          scheduleSettledCleanup(targetServerId, generation);
          publishMetrics();
          session->watchDisconnect(peerClock, [this, targetServerId, generation]() {
            auto entry = peerStates.find(targetServerId);
            if (entry == peerStates.end()) return;
            ++entry->second.disconnects;
            if (entry->second.generation == generation) {
              // Never clear entry->second.connection directly inside this
              // callback: if the pool holds the last reference to PeerSession,
              // destroying it here destroys session->disconnectWatch while it
              // is executing its own continuation. PeerSession::markDisconnected()
              // already flipped isDisconnected() to true, so synchronous
              // getSession() callers ignore it and next-turn cleanup drops it.
              scheduleSettledCleanup(targetServerId, generation);
            }
            publishMetrics();
          });
          return kj::mv(session);
        }).catch_([this, targetServerId, generation](kj::Exception&& error)
                      -> kj::Promise<kj::Rc<PeerSession>> {
          auto found = peerStates.find(targetServerId);
          if (found != peerStates.end() && found->second.generation == generation) {
            found->second.connectingSettled = true;
            scheduleSettledCleanup(targetServerId, generation);
            publishMetrics();
          }
          return kj::mv(error);
        }).fork();
    state.connecting = kj::mv(connected);
    publishMetrics();
    return KJ_ASSERT_NONNULL(state.connecting).addBranch();
  }

  void markDisconnected(const std::string& targetServerId, kj::Rc<PeerSession>& session) {
    if (!session->markDisconnected()) return;
    auto found = peerStates.find(targetServerId);
    if (found == peerStates.end()) return;
    ++found->second.disconnects;
    if (found->second.generation == session->getGeneration()) {
      found->second.connection = kj::none;
      if (found->second.connectingSettled) {
        found->second.connecting = kj::none;
        found->second.connectingSettled = false;
      }
      ++found->second.generation;
    }
    publishMetrics();
  }

  std::map<std::string, PeerMetrics> metrics() const {
    std::map<std::string, PeerMetrics> out;
    for (const auto& [serverId, state] : peerStates) {
      PeerMetrics item;
      KJ_IF_SOME(conn, state.connection) { item.connected = !conn->isDisconnected(); }
      KJ_IF_SOME(_pending, state.connecting) { item.connecting = !state.connectingSettled; }
      item.connectAttempts = state.connectAttempts;
      item.successfulConnections = state.successfulConnections;
      item.disconnects = state.disconnects;
      out.emplace(serverId, item);
    }
    return out;
  }

private:
  struct WakeState {
    std::mutex mutex;
    bool pending = false;
    bool stopped = false;
    kj::Maybe<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> fulfiller;
  };

  struct PeerState: PeerConnectionReuse<PeerSession> {
    // An in-flight dispatcher may still hold the old session after the pool
    // replaces it. Let that RPC finish, but forbid a new socket transfer.
    void retireConnection() {
      KJ_IF_SOME(session, connection) { session->retireHandoffs(); }
      connection = kj::none;
    }

    kj::Maybe<kj::ForkedPromise<kj::Rc<PeerSession>>> connecting;
    // The attempt in `connecting` has settled. Its fork is released by the next
    // getSession(), reconcileDirectory(), or a next-turn cleanup task, never
    // from the fork's own continuation: when every caller waiting on it was
    // cancelled, that would destroy the fork while it runs the continuation
    // (a use after free in KJ's ForkHub).
    bool connectingSettled = false;
    uint64_t connectAttempts = 0;
    uint64_t successfulConnections = 0;
    uint64_t disconnects = 0;
    uint64_t signingGeneration = 0;
  };

  struct CleanupErrorHandler final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&&) override {}
  };

  void scheduleSettledCleanup(const std::string& targetServerId, uint64_t generation) {
    cleanupTasks.add(kj::evalLater([this, targetServerId, generation]() {
      auto entry = peerStates.find(targetServerId);
      if (entry == peerStates.end() || entry->second.generation != generation) return;
      if (entry->second.connectingSettled) {
        entry->second.connecting = kj::none;
        entry->second.connectingSettled = false;
      }
      KJ_IF_SOME(conn, entry->second.connection) {
        if (conn->isDisconnected()) {
          entry->second.connection = kj::none;
        }
      }
    }));
  }

  kj::Promise<void> watchDirectory() {
    for (;;) {
      kj::Maybe<kj::Promise<void>> wait;
      {
        std::lock_guard lock(wakeState->mutex);
        if (wakeState->stopped) co_return;
        if (wakeState->pending) {
          wakeState->pending = false;
        } else {
          auto pair = kj::newPromiseAndCrossThreadFulfiller<void>();
          wakeState->fulfiller = kj::mv(pair.fulfiller);
          wait = kj::mv(pair.promise);
        }
      }
      KJ_IF_SOME(promise, wait) {
        co_await kj::mv(promise);
        std::lock_guard lock(wakeState->mutex);
        if (wakeState->stopped) co_return;
        wakeState->pending = false;
      }
      reconcileDirectory();
    }
  }

  kj::Promise<kj::Rc<PeerSession>> connectPeer(
      std::string targetServerId,
      std::string addressText,
      std::string memberIdentity,
      uint64_t generation,
      uint32_t timeoutMs) {
    auto permit = co_await peerConnects.acquire(targetServerId + "@" + addressText);
    co_return co_await timer.timeoutAfter(timeoutMs * kj::MILLISECONDS, dialPeerSession(network, timer, headerTable,
        authClient, sockets, purpose, advertisedCapabilities, rpcMessages, std::move(targetServerId),
        std::move(addressText), std::move(memberIdentity), generation));
  }

  void publishMetrics() const {
    if (publishedMetrics != nullptr) publishedMetrics->publish(metrics());
  }

  kj::Network& network;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
  const MemberDirectoryPublication& directory;
  MemberDirectoryPublication::Reader directoryReader;
  PeerAuthClient& authClient;
  std::shared_ptr<InvocationSocketBudget> sockets;
  const std::string purpose;
  const PeerCapabilities advertisedCapabilities;
  RpcMessageCounts rpcMessages;
  PeerLivenessClock peerClock;
  RecoveryGate peerConnects;
  std::map<std::string, PeerState> peerStates;
  CleanupErrorHandler cleanupErrors;
  kj::TaskSet cleanupTasks;
  std::shared_ptr<MetricsPublication> publishedMetrics;
  std::shared_ptr<WakeState> wakeState;
  uint64_t observerId = 0;
  kj::Promise<void> directoryWatch = kj::READY_NOW;
};

}  // namespace coworkerd
