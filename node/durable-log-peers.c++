#include "durable-log-peers.h"

#include "memory-observation.h"
#include "support.h"

#include <sstream>

namespace coworkerd {

DurableLogPeers::Charge::Charge(uint64_t bytes, std::shared_ptr<Load> all, std::shared_ptr<Load> node)
    : bytes(bytes), loads{std::move(all), std::move(node)} {
  for (auto& load : loads) if (load) { ++load->calls; load->bytes += bytes; }
}

DurableLogPeers::Charge::~Charge() {
  for (auto& load : loads) if (load) { --load->calls; load->bytes -= bytes; }
}

DurableLogPeers::DurableLogPeers(Config configParam, DurableLog& log, Control& control, kj::AsyncIoContext& io)
    : config(std::move(configParam)), log(log), control(control), network(io.provider->getNetwork()),
      timer(io.provider->getTimer()), lowLevel(*io.lowLevelProvider), headerTable(kj::heap<kj::HttpHeaderTable>()),
      refuse(kj::heap<RejectPeerConnect>(*headerTable, 404, "Cap'n Proto CONNECT required")),
      httpServer(timer, *headerTable, *refuse) {}

DurableLogPeers::~DurableLogPeers() noexcept(false) {
  incoming.clear();
  cleanup.clear();
}

void DurableLogPeers::membersChanging(data::PeerRegistrations::View next) {
  for (auto& [id, state]: states) {
    if (registrations->pair(config.nodeId, id).current()) continue;
    state.dataEvents.lost();
    // Also retire a dial which has not yet produced its first event.
    // A late completion must not install the old socket in the new slot.
    if (state.dataDial) {
      ++state.generation;
      state.connection = kj::none;
      state.connecting = kj::none;
      state.connectingSettled = false;
      state.dataDial = false;
    }
  }
  registrations = std::make_shared<const data::PeerRegistrations::View>(std::move(next));
}

kj::Promise<kj::Rc<PeerSession>> DurableLogPeers::session(const std::string& nodeId, const std::string& address,
    const std::string& identity) {
  auto& state = states[nodeId];
  // A session signed with an earlier signing key is not reused (key rotation); its calls in flight finish on it, and
  // it closes once they have.
  const auto signing = control.currentSigningGeneration();
  if (state.memberIdentity != identity || state.signingGeneration != signing) {
    state.dataEvents.lost();
    state.connection = kj::none;
    state.connecting = kj::none;
    state.connectingSettled = false;
    state.stale = false;
    ++state.generation;
    state.memberIdentity = identity;
    state.signingGeneration = signing;
  }
  KJ_IF_SOME(connection, state.connection) {
    if (!state.stale && !connection->isDisconnected()) return connection.addRef();
    state.dataEvents.lost();
    state.connection = kj::none;
  }
  state.stale = false;
  if (state.connectingSettled) {
    state.connecting = kj::none;
    state.connectingSettled = false;
  }
  KJ_IF_SOME(connecting, state.connecting) return connecting.addBranch();
  const auto generation = ++state.generation;
  ++state.connectAttempts;
  state.connecting = dial(nodeId, address, identity, generation).fork();
  return KJ_ASSERT_NONNULL(state.connecting).addBranch();
}

kj::Promise<kj::Rc<PeerSession>> DurableLogPeers::dial(std::string nodeId, std::string address, std::string identity,
    uint64_t generation) {
  return connects.acquire(nodeId + "@" + address).then(
      [this, nodeId, address, identity, generation](kj::Own<RecoveryGate::Permit> permit) {
    return timer.timeoutAfter(config.timeoutMs * kj::MILLISECONDS, dialPeerSession(network, timer, *headerTable,
        control, config.sockets, PEER_PURPOSE_DURABLE_LOG, config.capabilities, rpcMessages, nodeId, address,
        identity, generation)).attach(kj::mv(permit));
  }).then([this, nodeId, generation](kj::Rc<PeerSession>&& session) -> kj::Promise<kj::Rc<PeerSession>> {
    if (auto found = states.find(nodeId); found != states.end() && found->second.generation == generation) {
      found->second.connection = session.addRef();
      found->second.connectingSettled = true;
      ++found->second.successfulConnections;
      dropLater(nodeId, generation);
    }
    session->watchDisconnect(clock, [this, nodeId, generation]() {
      auto found = states.find(nodeId);
      if (found == states.end()) return;
      ++found->second.disconnects;
      if (found->second.generation == generation) {
        found->second.dataEvents.lost();
        dropLater(nodeId, generation);
      }
    });
    return kj::mv(session);
  }, [this, nodeId, generation](kj::Exception&& error) -> kj::Promise<kj::Rc<PeerSession>> {
    if (auto found = states.find(nodeId); found != states.end() && found->second.generation == generation) {
      found->second.connectingSettled = true;
      dropLater(nodeId, generation);
    }
    return kj::mv(error);
  });
}

void DurableLogPeers::dropLater(const std::string& nodeId, uint64_t generation) {
  // In a later turn: what is released here may be what runs now (the attempt's fork, the session's watch).
  cleanup.add(kj::evalLater([this, nodeId, generation]() {
    auto found = states.find(nodeId);
    if (found == states.end() || found->second.generation != generation) return;
    auto& state = found->second;
    if (state.connectingSettled) {
      state.connecting = kj::none;
      state.connectingSettled = false;
    }
    KJ_IF_SOME(connection, state.connection) {
      if (connection->isDisconnected()) state.connection = kj::none;
    }
  }));
}

// The CONNECT of a session that a peer opens here. The control loop judges it; the session is this loop's.
class DurableLogPeers::ConnectService final: public kj::HttpService {
public:
  ConnectService(DurableLogPeers& peers, std::unique_ptr<PeerInboundSessionBudget::Slot> slot)
      : peers(peers), slot(std::move(slot)) {}

  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&, kj::AsyncInputStream&,
      Response& response) override {
    return response.sendError(404, "Cap'n Proto CONNECT required", *peers.headerTable);
  }

  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& headers, kj::AsyncIoStream& connection,
      ConnectResponse& response, kj::HttpConnectSettings) override {
    KJ_REQUIRE(host == "coworkerd-peer", "invalid peer Cap'n Proto CONNECT host");
    std::vector<std::pair<std::string, std::string>> pairs;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      pairs.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
    });
    auto socket = std::make_shared<const uint8_t>(0);
    auto liveness = std::make_shared<PeerReceiveLiveness>(peers.clock);
    auto data = peers.control.dataService(peers.registrations, socket, [liveness] { liveness->receivedPing(); });
    auto authorized = co_await peers.control.authorize(std::move(pairs));
    auto status = authorized.verdict.status;
    if (status == 200 && !authorized.verdict.authenticated) status = 401;
    if (status == 200 && data == kj::none) status = 503;
    if (status != 200) {
      response.reject(status, status == 401 ? "Unauthorized" :
          status == 503 ? "Data registration unavailable" : "Incompatible peer protocol",
          kj::HttpHeaders(*peers.headerTable), uint64_t(0));
      co_return;
    }
    if (slot) slot->promote();
    kj::HttpHeaders accepted(*peers.headerTable);
    for (const auto& [name, value] : authorized.verdict.responseHeaders) accepted.addPtrPtr(name.c_str(), value.c_str());
    response.accept(200, "OK", accepted);
    liveness->receivedPing();  // Start the idle window after authorization.
    CoarseTwoPartyServer server(kj::mv(KJ_ASSERT_NONNULL(data)));
    KJ_DEFER(socket.reset());
    // A session accepted with a key that later leaves the key file ends windowMs after it left.
    co_await server.accept(connection, &peers.rpcMessages).exclusiveJoin(liveness->whenExpired())
        .exclusiveJoin(kj::mv(authorized.retired));
  }

private:
  DurableLogPeers& peers;
  std::unique_ptr<PeerInboundSessionBudget::Slot> slot;
};

void DurableLogPeers::serve(PeerSocketInbox& inbox) {
  incoming.add(drain(inbox));
}

kj::Promise<void> DurableLogPeers::drain(PeerSocketInbox& inbox) {
  for (;;) {
    auto next = co_await inbox.pop();
    KJ_IF_SOME(handoff, next) {
      incoming.add(serveHandoff(kj::mv(handoff)));
    } else {
      co_return;
    }
  }
}

kj::Promise<void> DurableLogPeers::serveHandoff(PeerHandoffSocket handoff) {
  // The request's headers point into the accepting loop's table, which goes last.
  auto table = std::move(handoff.headerTable);
  auto credit = std::move(handoff.socketCredit);
  auto stream = lowLevel.wrapSocketFd(kj::mv(handoff.fd));
  auto slot = std::move(handoff.inboundSlot);
  auto factory = [&](kj::HttpServer::SuspendableRequest&) -> kj::Maybe<kj::Own<kj::HttpService>> {
    return kj::heap<ConnectService>(*this, std::move(slot));
  };
  co_await httpServer.listenHttpCleanDrain(*stream, kj::mv(factory), kj::mv(handoff.suspended));
}

kj::Own<void> DurableLogPeers::holdDataCall(const std::string& id, uint64_t bytes) {
  auto node = nodeLoad(id);
  KJ_REQUIRE(hasRoom(*node) && bytes <= MAX_BYTES_PER_NODE - node->bytes, "full partner receive queue");
  return kj::heap<Charge>(bytes, fromPeers, std::move(node));
}

std::shared_ptr<DurableLogPeers::Load> DurableLogPeers::nodeLoad(const std::string& nodeId) {
  std::erase_if(nodeLoads, [](const auto& entry) { return entry.second.expired(); });
  auto& known = nodeLoads[nodeId];
  auto node = known.lock();
  if (!node) known = node = std::make_shared<Load>();
  return node;
}

std::string DurableLogPeers::json() const {
  std::ostringstream out;
  out << '{';
  bool first = true;
  for (const auto& [nodeId, state] : states) {
    bool connected = false;
    KJ_IF_SOME(connection, state.connection) connected = !connection->isDisconnected();
    const bool connecting = state.connecting != kj::none && !state.connectingSettled;
    out << (first ? "" : ",") << '"' << jsonEscape(nodeId) << "\":{\"connected\":" << (connected ? "true" : "false")
        << ",\"connecting\":" << (connecting ? "true" : "false") << ",\"connectAttempts\":" << state.connectAttempts
        << ",\"successfulConnections\":" << state.successfulConnections << ",\"disconnects\":" << state.disconnects << '}';
    first = false;
  }
  out << '}';
  return out.str();
}

void DurableLogPeers::countMemory(MemoryContainers& containers) const {
  containers.count("callsFromPeers", fromPeers->calls, fromPeers->bytes);
  containers.count("recordsToPeers", toPeers->calls, toPeers->bytes);
}

void DurableLogPeers::taskFailed(kj::Exception&&) {
  // A session that ended: its peer dials again.
}

}  // namespace coworkerd
