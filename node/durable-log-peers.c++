#include "durable-log-peers.h"

#include "durable-tail-rpc.h"
#include "memory-observation.h"
#include "support.h"

#include <sstream>

namespace coworkerd {

namespace rpc = v1::rpc;

DurableLogPeers::Charge::Charge(uint64_t bytes, std::shared_ptr<Load> all, std::shared_ptr<Load> node)
    : bytes(bytes), loads{std::move(all), std::move(node)} {
  for (auto& load : loads) if (load) { ++load->calls; load->bytes += bytes; }
}

DurableLogPeers::Charge::~Charge() {
  for (auto& load : loads) if (load) { --load->calls; load->bytes -= bytes; }
}

// ---- This node's streams to its peers ----

// One peer's end of this node's log: the calls of a stream of their own, so that the records never queue behind an
// object's requests. The session is held for the stream's life.
class DurableLogPeers::SinkClient final: public DurableLog::PeerSink {
public:
  SinkClient(kj::Rc<PeerSession> session, rpc::DurableLogSink::Client sink, std::shared_ptr<Load> toPeers)
      : session(kj::mv(session)), sink(kj::mv(sink)), toPeers(std::move(toPeers)) {}

  kj::Promise<Accepted> append(std::string records, bool partial, uint32_t) override {
    auto request = sink.appendRequest();
    request.setRecords(kj::arrayPtr(reinterpret_cast<const kj::byte*>(records.data()), records.size()));
    request.setPartial(partial);
    return request.send().then([](capnp::Response<rpc::DurableLogSink::AppendResults> response) {
      return Accepted{response.getAccepted(), std::string(response.getRefused().cStr())};
    }).attach(Charge(records.size(), toPeers));
  }
  kj::Promise<void> trim(uint64_t upTo) override {
    auto request = sink.trimRequest();
    request.setUpTo(upTo);
    return request.send().ignoreResult();
  }
  kj::Promise<void> drop(std::vector<uint64_t> sequences) override {
    auto request = sink.dropRequest();
    auto list = request.initSequences(sequences.size());
    for (size_t i = 0; i < sequences.size(); i++) list.set(i, sequences[i]);
    return request.send().ignoreResult();
  }

private:
  kj::Rc<PeerSession> session;
  rpc::DurableLogSink::Client sink;
  std::shared_ptr<Load> toPeers;
};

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

kj::Promise<kj::Own<DurableLog::PeerSink>> DurableLogPeers::openStream(std::string nodeId, uint64_t ownerEpoch,
    uint64_t firstSeq) {
  // The member's current epoch is addressed, and the stream stays on that session.
  const auto& members = log.members().members;
  const auto member = members.find(nodeId);
  KJ_REQUIRE(member != members.end(), "the peer is not in the member table", nodeId.c_str());
  const auto address = member->second.address, epoch = member->second.epoch;
  auto connection = co_await session(nodeId, address, address + "#" + epoch);
  auto request = connection->client().openDurableLogRequest();
  auto stream = request.initSession();
  stream.setNodeId(config.nodeId.c_str());
  stream.setNodeEpoch(ownerEpoch);
  stream.setInstance(config.instance.c_str());
  stream.setDestinationEpoch(epoch.c_str());
  stream.setFirstSeq(firstSeq);
  auto response = co_await request.send();
  KJ_REQUIRE(!response.getPersistentAppend(), "the peer did not agree to the requested append mode");
  kj::Own<DurableLog::PeerSink> sink = kj::heap<SinkClient>(kj::mv(connection), response.getSink(), toPeers);
  co_return kj::mv(sink);
}

kj::Promise<std::shared_ptr<DurableTailConnection>> DurableLogPeers::connectTail(DurableTailTarget target,
    DurableTailRound round) {
  const auto key = target.key();
  const auto now = monotonicTimeMs();
  const auto signingGeneration = control.currentSigningGeneration();
  std::optional<uint64_t> lastFinalTick;
  bool refresh = round.final;
  if (auto found = tails.find(key); found != tails.end() && found->second.signingGeneration == signingGeneration) {
    auto& batch = found->second;
    batch.lastUseMs = now;
    lastFinalTick = batch.lastFinalTick;
    refresh = round.final && (!lastFinalTick || *lastFinalTick < round.tick);
    if (!batch.result->settled || (!refresh && (batch.result->handle && batch.result->handle->usable())) ||
        (!refresh && !batch.result->handle && batch.attemptTick >= round.tick)) {
      if (refresh) batch.lastFinalTick = round.tick;
      return batch.connection.addBranch();
    }
  }
  std::erase_if(tails, [now](const auto& item) {
    return item.second.result->settled && now - item.second.lastUseMs > 2000;
  });
  auto result = std::make_shared<TailDialResult>();
  auto open = openTail(std::move(target), refresh, result).fork();
  auto branch = open.addBranch();
  tails.insert_or_assign(key, TailBatch{kj::mv(open), std::move(result), round.tick,
      refresh ? std::optional(round.tick) : lastFinalTick, now, signingGeneration});
  return branch;
}

kj::Promise<std::shared_ptr<DurableTailConnection>> DurableLogPeers::openTail(DurableTailTarget target, bool refresh,
    std::shared_ptr<TailDialResult> result) {
  const auto done = kj::defer([&]() { result->settled = true; });
  const auto identity = target.address + "#" + target.destinationEpoch;
  if (refresh) {
    if (auto found = states.find(target.nodeId); found != states.end() && found->second.connection != kj::none)
      found->second.markStale(identity, found->second.generation);
  }
  auto connection = co_await session(target.nodeId, target.address, identity);
  const auto nodeId = target.nodeId;
  result->handle = bindDurableTailConnection(std::move(target), std::move(connection), fetchTail,
      [this, nodeId, identity](uint64_t generation) {
    auto found = states.find(nodeId);
    if (found != states.end() && found->second.markStale(identity, generation)) ++found->second.tailFailures;
  });
  co_return result->handle;
}

kj::Promise<DurableTailAnswer> DurableLogPeers::fetchTail(std::shared_ptr<kj::Rc<PeerSession>> transport,
    DurableTailAsk ask, std::string epoch) {
  auto& connection = *transport;
  auto request = connection->client().fetchDurableTailRequest();
  auto parameters = request.initRequest();
  parameters.setNamespaceId(ask.namespaceId.c_str());
  parameters.setShard(ask.shard);
  parameters.setShardEpoch(ask.shardEpoch);
  parameters.setOwnerNodeId(ask.ownerNodeId.c_str());
  parameters.setOwnerNodeEpoch(ask.ownerNodeEpoch);
  parameters.setAfterSeq(ask.afterSeq);
  parameters.setObjectId(ask.objectId.c_str());
  parameters.setDestinationEpoch(epoch.c_str());
  auto response = co_await request.send();
  auto result = response.getResult();
  DurableTailAnswer answer;
  answer.ownerConfirmed = connection->supportsOwnerTail();
  answer.firstSeq = result.getFirstSeq();
  answer.lastSeq = result.getLastSeq();
  answer.droppedTo = result.getDroppedTo();
  answer.count = result.getCount();
  answer.more = result.getMore();
  answer.refusal = result.getRefused().cStr();
  if (answer.refusal.empty()) {
    auto records = result.getRecords();
    std::string error;
    for (const auto& encoded : splitRecords(
             std::string_view(reinterpret_cast<const char*>(records.begin()), records.size()), &error)) {
      auto record = decodeLogRecord(encoded);
      KJ_REQUIRE(record.has_value(), "a peer tail contains an invalid record");
      answer.records.push_back({std::move(*record), std::nullopt});
    }
    KJ_REQUIRE(error.empty(), "a peer tail is truncated", error.c_str());
    KJ_REQUIRE(answer.count == answer.records.size(), "a peer tail's record count does not match");
  }
  co_return answer;
}

// ---- What peers send this node ----

// Another node's log stream. The log holds the records until that node says a segment covers them, also past the
// stream: an owner that died leaves its tail here for whoever takes its shards over.
class DurableLogPeers::SinkServer final: public rpc::DurableLogSink::Server {
public:
  SinkServer(DurableLogPeers& peers, uint64_t stream, bool persistent, std::shared_ptr<Load> node)
      : peers(peers), stream(stream), persistent(persistent), node(std::move(node)) {}

  // The answers keep the order of the calls: the log answers a persistent stream's calls in that order, and holds no
  // other stream's answer back but in tests.
  kj::Promise<void> append(AppendContext context) override {
    auto params = context.getParams();
    const auto records = params.getRecords();
    const bool partial = params.getPartial();
    if (!peers.hasRoom(*node)) {
      gap = true;
      auto results = context.getResults();
      results.setAccepted(0);
      results.setRefused("full: too much of this node waits for the log of its peer");
      co_return;
    }
    Charge charge(records.size(), peers.fromPeers, node);
    if (std::exchange(gap, false)) peers.log.incomingGap(stream);
    const std::string_view bytes(reinterpret_cast<const char*>(records.begin()), records.size());
    DurableLog::AppendResult result;
    if (persistent) {
      result = co_await peers.log.appendPersistentIncoming(stream, bytes, partial, params.getRecordOffset());
    } else {
      auto taken = peers.log.appendIncoming(stream, bytes, partial);
      context.releaseParams();
      const bool holdsRecord = !partial && taken.refusal.empty() && taken.accepted != 0;
      result = co_await peers.holdAckForTest(stream, std::move(taken), holdsRecord);
    }
    auto results = context.getResults();
    results.setAccepted(result.accepted);
    if (!result.refusal.empty()) results.setRefused(result.refusal.c_str());
  }
  kj::Promise<void> trim(TrimContext context) override {
    const auto through = context.getParams().getUpTo();
    if (!peers.hasRoom(*node)) co_return;
    Charge charge(0, peers.fromPeers, node);
    if (persistent) {
      co_await peers.log.trimPersistentIncoming(stream, through);
    } else {
      peers.log.trimIncoming(stream, through);
    }
  }
  kj::Promise<void> drop(DropContext context) override {
    std::vector<uint64_t> sequences;
    for (auto sequence : context.getParams().getSequences()) sequences.push_back(sequence);
    context.releaseParams();
    Charge charge(sequences.size() * sizeof(uint64_t), peers.fromPeers, node);
    if (persistent) {
      co_await peers.log.dropPersistentIncoming(stream, sequences.size(), [&](size_t index) { return sequences[index]; });
    } else {
      peers.log.dropIncoming(stream, sequences);
    }
  }

private:
  DurableLogPeers& peers;
  const uint64_t stream;
  const bool persistent;  // every append is on this node's disk before it is answered
  const std::shared_ptr<Load> node;
  bool gap = false;  // a piece was refused that the log has not heard of
};

class DurableLogPeers::Bootstrap final: public rpc::PeerServer::Server {
public:
  Bootstrap(DurableLogPeers& peers, std::shared_ptr<PeerReceiveLiveness> liveness, bool authenticated)
      : peers(peers), liveness(std::move(liveness)), authenticated(authenticated) {}

  kj::Promise<void> keepAlive(KeepAliveContext) override {
    liveness->receivedPing();
    return kj::READY_NOW;
  }

  kj::Promise<void> openDurableLog(OpenDurableLogContext context) override {
    auto session = context.getParams().getSession();
    const bool persistent = session.getRequirePersistentAppend();
    KJ_REQUIRE(!persistent || authenticated, "protected peer streams need an authenticated CONNECT");
    std::string nodeId = session.getNodeId().cStr();
    auto node = peers.nodeLoad(nodeId);
    KJ_REQUIRE(peers.hasRoom(*node), "full: too many calls of other nodes wait for this node's log");
    KJ_REQUIRE(!persistent || peers.log.persistentPeerControlsEnabled(),
        "protected peer streams need a persistent control lane");
    uint64_t stream = 0;
    const auto refusal = peers.log.openIncoming(nodeId, session.getNodeEpoch(), session.getInstance().cStr(),
        session.getDestinationEpoch().cStr(), session.getFirstSeq(), stream, persistent);
    KJ_REQUIRE(refusal.empty(), "this node does not take that Durable Object log stream", refusal.c_str());
    context.getResults().setSink(kj::heap<SinkServer>(peers, stream, persistent, std::move(node)));
    context.getResults().setPersistentAppend(persistent);
    return kj::READY_NOW;
  }

  kj::Promise<void> fetchDurableTail(FetchDurableTailContext context) override {
    return serveDurableTail([&peers = peers](DurableTailAsk ask, std::string destinationEpoch)
        -> kj::Promise<DurableTailReply> {
      if (peers.fromPeers->calls >= MAX_CALLS) {
        DurableTailReply full;
        full.refusal = "full: too many calls of other nodes wait for this node's log";
        return full;
      }
      return answerDurableTail(peers.log, std::move(ask), std::move(destinationEpoch))
          .attach(Charge(0, peers.fromPeers));
    }, kj::mv(context));
  }

private:
  DurableLogPeers& peers;
  std::shared_ptr<PeerReceiveLiveness> liveness;
  const bool authenticated;
};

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
    if (status == 200 && data != kj::none && !authorized.verdict.authenticated) status = 401;
    if (status != 200) {
      response.reject(status, status == 401 ? "Unauthorized" : "Incompatible peer protocol",
          kj::HttpHeaders(*peers.headerTable), uint64_t(0));
      co_return;
    }
    if (slot) slot->promote();
    kj::HttpHeaders accepted(*peers.headerTable);
    for (const auto& [name, value] : authorized.verdict.responseHeaders) accepted.addPtrPtr(name.c_str(), value.c_str());
    response.accept(200, "OK", accepted);
    liveness->receivedPing();  // Start the idle window after authorization.
    auto bootstrap = [&]() -> rpc::PeerServer::Client {
      KJ_IF_SOME(service, data) return kj::mv(service);
      return kj::heap<Bootstrap>(peers, liveness, authorized.verdict.authenticated);
    };
    CoarseTwoPartyServer server(bootstrap());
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

kj::Promise<DurableLog::AppendResult> DurableLogPeers::holdAckForTest(uint64_t stream, DurableLog::AppendResult result,
    bool holdsRecord) {
  const auto earlier = heldAcksForTest.find(stream);
  const bool earlierPending = earlier != heldAcksForTest.end() && *earlier->second.pending != 0;
  if (!earlierPending && (!holdsRecord || !log.peerAckGateClosedForTest())) return kj::mv(result);
  // Only the answer is held back: the records are taken already. The answers of a stream keep their order, also when
  // a later append arrives while the gate is closed.
  auto& held = heldAcksForTest[stream];
  kj::Promise<void> previous = kj::READY_NOW;
  if (earlierPending) previous = held.last.addBranch();
  ++*held.pending;
  held.last = previous.then([this, holdsRecord]() -> kj::Promise<void> {
    if (holdsRecord) return log.waitForPeerAckGateForTest();
    return kj::READY_NOW;
  }).attach(kj::defer([pending = held.pending]() { --*pending; })).fork();
  return held.last.addBranch().then([result = kj::mv(result)]() mutable { return kj::mv(result); });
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
        << ",\"successfulConnections\":" << state.successfulConnections << ",\"disconnects\":" << state.disconnects
        << ",\"tailFailures\":" << state.tailFailures << '}';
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
