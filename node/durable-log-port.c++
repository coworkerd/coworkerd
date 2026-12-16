#include "durable-log-port.h"

#include "event-loop.h"
#include "data/node-sessions.h"
#include "data/journal-entry.h"
#include "data/local-partner.h"
#include "data/writer-host.h"
#include "data/data-state.h"
#include "event-loop-trace.h"
#include "memory-observation.h"
#include "support.h"

#include <iostream>
#include <pthread.h>

namespace coworkerd {

using LogSide = DurableLogPort::LogSide;

// The two row sets own their shard names, term numbers and missing ids.
template <> inline constexpr bool crossesLoops<data::DataState> = plainStruct<data::DataState>;

// ---- The log's side ----

// The control loop's part of the handshakes of the log's sessions with its peers: it has the cluster key. The signing
// generation is read here.
class LogSide::PeerControl final: public DurableLogPeers::Control {
public:
  PeerControl(LogSide& side, const PeerAuth& auth): side(side), auth(auth) {}

  kj::Maybe<v1::rpc::PeerServer::Client> dataService(
      std::shared_ptr<const data::PeerRegistrations::View> view, std::weak_ptr<const uint8_t> socket,
      std::function<void()> ping) override {
    if (!side.dataBound) return kj::none;
    return side.inbound(std::move(view), std::move(socket), std::move(ping));
  }

  uint64_t currentSigningGeneration() const override { return auth.signingGenerationAtomic(); }
  kj::Promise<SignedPeerConnect> signConnect(const std::string& target, PeerCapabilities capabilities) override {
    return side.end.ask<SignedPeerConnect>(side.shared.toControl,
        [](DurableLogPort& port, std::string target, PeerCapabilities capabilities) {
      return port.signPeer(std::move(target), capabilities);
    }, target, capabilities);
  }
  kj::Promise<PeerCapabilities> verifyConnectResponse(const SignedPeerConnect& signedConnect,
      const std::vector<std::pair<std::string, std::string>>& responseHeaders) override {
    return side.end.ask<PeerCapabilities>(side.shared.toControl, [](DurableLogPort& port, SignedPeerConnect signedConnect,
        std::vector<std::pair<std::string, std::string>> responseHeaders) {
      return port.verifyPeer(std::move(signedConnect), std::move(responseHeaders));
    }, signedConnect, responseHeaders);
  }
  kj::Promise<Authorized> authorize(std::vector<std::pair<std::string, std::string>> headers) override {
    return side.end.ask<PeerVerdict>(side.shared.toControl,
        [](DurableLogPort& port, std::vector<std::pair<std::string, std::string>> headers) {
      return port.authorizePeer(std::move(headers));
    }, std::move(headers)).then([this](PeerVerdict answer) {
      Authorized authorized{std::move(answer.verdict)};
      if (answer.fence) {
        // The session's promise owns its fence: the fence goes back when the session has ended, never before.
        const auto number = answer.fence.number();
        authorized.retired = side.end.ask<void>(side.shared.toControl, [](DurableLogPort& port, uint64_t number) {
          return port.waitPeerRetired(number);
        }, number).attach(kj::mv(answer.fence));
      }
      return authorized;
    });
  }

private:
  LogSide& side;
  const PeerAuth& auth;
};

LogSide::LogSide(Start start, Shared& shared, kj::AsyncIoContext& io)
    : nodeId(start.settings.nodeId), shared(shared), timer(io.provider->getTimer()),
      peerControl(start.peers.auth ? kj::heap<PeerControl>(*this, *start.peers.auth) : kj::Own<PeerControl>()),
      peers(start.peers.auth ? kj::heap<DurableLogPeers>(DurableLogPeers::Config{start.settings.nodeId,
          start.settings.instance, start.settings.peerTimeoutMs, start.peers.capabilities, start.peers.sockets}, log,
          *peerControl, io) : kj::Own<DurableLogPeers>()),
      log(std::move(start.settings), start.store, io.provider->getNetwork(), timer, *io.lowLevelProvider,
          std::move(start.table.members), asking(start)),
      seeds(log, timer), commands(*this), end(*this, shared.toLog, timer, *this) {
  if (peers) peers->membersChanging(std::move(start.table.registrations));
  auto& toControl = *shared.toControl;
  log.setLease(std::move(start.lease), [&toControl](uint64_t epoch) {
    toControl.send([](DurableLogPort& port, uint64_t epoch) {
      if (port.dataControl) port.dataControl->ended(epoch);
      port.events.leaseEnded(epoch);
    }, epoch);
  });
  log.setOwnerFenceHook([&toControl](const std::string& namespaceId, uint32_t shard, uint64_t through) {
    toControl.send([](DurableLogPort& port, std::string namespaceId, uint32_t shard, uint64_t through) {
      port.events.shardLost(namespaceId, shard, through);
    }, namespaceId, shard, through);
  });
  log.setNodeEpochHook([this, &toControl](uint64_t epoch) {
    // When data is bound, publish a positive epoch only after its
    // sessions have been installed on this loop.
    if (dataBound && epoch) return;
    toControl.send([](DurableLogPort& port, uint64_t epoch) { port.events.epochWritten(epoch); }, epoch);
  });
  using Object = DurableLog::ObjectIdentity;
  log.setAlarmReportedHook([this](const Object& object, uint64_t at) {
    tell(object, [at](ObjectNews& news) { news.alarmAtUnixMs = at; });
  });
  log.setObjectLocalHook([this](const Object& object, bool local) {
    tell(object, [local](ObjectNews& news) { news.local = local; });
  });
  log.setActorResetHook([this](const Object& object, std::string_view code) {
    tell(object, [code](ObjectNews& news) { news.reset = code; });
  });
  log.setFacetDeletedHook([this](const Object& object, uint32_t facet) {
    tell(object, [facet](ObjectNews& news) { news.deletedFacets.insert(facet); });
  });
  commands.add(countTurns());
  commands.add(eventLoopTrace::runTimer(timer));
}

LogSide::~LogSide() noexcept(false) {
  if (peers) peers->endIncoming();
}

kj::Promise<void> LogSide::countTurns() {
  for (;;) {
    shared.turns.fetch_add(1, std::memory_order_relaxed);
    co_await timer.afterDelay(TURN_INTERVAL_MS * kj::MILLISECONDS);
  }
}

DurableLog::Hooks LogSide::asking(const Start& start) {
  DurableLog::Hooks hooks;
  hooks.cutWriterForTest = [this](const std::string& channel) {
    return writers ? writers->cutForTest(channel) : std::nullopt;
  };
  if (start.peers.auth) {
    hooks.openStream = [this](std::string node, uint64_t ownerEpoch, uint64_t firstSeq) {
      return peers->openStream(std::move(node), ownerEpoch, firstSeq);
    };
    hooks.connectTail = [this](DurableTailTarget target, DurableTailRound round) {
      return peers->connectTail(std::move(target), round);
    };
  }
  if (start.closesObjects) {
    hooks.closeObjects = [this](std::string reason) {
      return end.ask<void>(shared.toControl, [](DurableLogPort& port, std::string reason) {
        return port.hooks.closeObjects(std::move(reason));
      }, std::move(reason));
    };
  }
  hooks.line = [&shared = shared](std::string line) {
    shared.lines.line(std::move(line));
    shared.linesAdded.raise();
  };
  return hooks;
}

template <typename Change>
void LogSide::tell(const DurableLog::ObjectIdentity& object, Change change) {
  ObjectKey key(object.namespaceId, object.objectId, object.dataEpoch, object.shardEpoch);
  {
    std::lock_guard lock(shared.newsMutex);
    const auto [entry, added] = shared.news.try_emplace(key, ObjectNews{object});
    change(entry->second);
    if (!added) return;
  }
  shared.toControl->send([](DurableLogPort& port, ObjectKey key) {
    const auto news = [&]() {
      std::lock_guard lock(port.shared.newsMutex);
      return std::move(port.shared.news.extract(key).mapped());
    }();
    port.events.objectChanged(news);
  }, std::move(key));
}

kj::Promise<void> LogSide::run() {
  return started.promise.then([this]() { return log.run(); }).exclusiveJoin(kj::mv(failed.promise))
      .exclusiveJoin(end.closed());
}

void LogSide::bindSessions(data::SessionStart start) {
  KJ_REQUIRE(start.current() && start.local.nodeEpoch == requestedEpoch);
  dataStart = start;
  if (peers) {
    dataSessions = peers->dataSessions(start, [this](data::SessionEvent update) {
      shared.toControl->send([](DurableLogPort& port, data::SessionEvent update) {
        port.dataControl->peers.receive(std::move(update));
        port.refreshDataPeers();
      }, std::move(update));
    });
  }
  shared.toControl->send([](DurableLogPort& port, data::SessionStart start) {
    if (!start.current()) return;
    port.dataControl->peers.written(start);
    port.events.epochWritten(start.local.nodeEpoch);
  }, std::move(start));
}

kj::Promise<void> LogSide::rotate(uint64_t epoch, bool checked) {
  requestedEpoch = epoch;
  dataSessions.reset();
  if (checked && epoch) {
    auto start = co_await end.ask<std::optional<data::SessionStart>>(shared.toControl,
        [](DurableLogPort& port, uint64_t epoch) { return port.dataControl->peers.prepare(epoch); }, epoch);
    if (!start || !start->current() || requestedEpoch != epoch) co_return;
    co_await log.setNodeEpoch(epoch);
    if (start->current() && requestedEpoch == epoch) bindSessions(std::move(*start));
  } else {
    co_await log.setNodeEpoch(epoch);
  }
}

kj::Promise<void> LogSide::start(uint64_t nodeEpoch, std::optional<data::SessionStart> data) {
  dataBound = data.has_value();
  requestedEpoch = nodeEpoch;
  KJ_REQUIRE(!data || data->current(), "registration changed before log startup");
  co_await log.setNodeEpoch(nodeEpoch);
  co_await log.start();
  if (data) {
    co_await restoreOwners(*data);
    bindSessions(std::move(*data));
    if (log.enabled()) commands.add(partnerClock());
  }
  started.fulfiller->fulfill();
  if (peers) peers->serve(*shared.peerInbox);
}

kj::Promise<void> LogSide::stop(double sealUntilMs) {
  // A second stop waits for the first one.
  KJ_IF_SOME(running, stopping) return running.addBranch();
  auto& stop = stopping.emplace([](LogSide& side, double sealUntilMs) -> kj::Promise<void> {
    if (side.ending != 0) {
      auto ended = kj::newPromiseAndFulfiller<void>();
      side.allEnded = kj::mv(ended.fulfiller);
      co_await ended.promise;
    }
    co_await side.log.stop(sealUntilMs);
  }(*this, sealUntilMs).fork());
  return stop.addBranch();
}

kj::Promise<void> LogSide::processEnded(const std::string& processId, bool registered) {
  ++ending;
  auto work = (registered ? writerHost().reaped(processId) : log.processEnded(processId)).attach(kj::defer([this]() {
    if (--ending == 0) KJ_IF_SOME(waiting, allEnded) waiting->fulfill();
  }));
  if (!registered) return work;
  // The caller may go away before the final records finish.
  auto running = work.fork();
  commands.add(running.addBranch());
  return running.addBranch();
}

namespace {
std::string deliveryFailed(const std::string& nodeId, const kj::Exception& error) {
  return "[do-log] {\"event\":\"delivery-failed\",\"nodeId\":\"" + jsonEscape(nodeId) + "\",\"reason\":\"" +
      jsonEscape(error.getDescription().cStr()) + "\"}";
}
}  // namespace

void LogSide::taskFailed(kj::Exception&& error) {
  shared.lines.line(deliveryFailed(nodeId, error));
  shared.linesAdded.raise();
}

// ---- The thread ----

void DurableLogPort::runLog(Shared& shared, Start start) {
  class Diagnostics final: public kj::ExceptionCallback {
  public:
    explicit Diagnostics(Shared& shared): shared(shared) {}
    void logMessage(kj::LogSeverity severity, const char* file, int line, int depth, kj::String&& text) override {
      shared.lines.diagnostic(severity, file, line, depth, text);
      shared.linesAdded.raise();
    }

  private:
    Shared& shared;
  } diagnostics(shared);
#ifdef __APPLE__
  pthread_setname_np("cow-durable-log");
#else
  pthread_setname_np(pthread_self(), "cow-durable-log");
#endif
  const auto lost = [&](kj::Exception&& reason) {
    shared.toControl->send([](DurableLogPort& port, kj::Exception reason) {
      port.end.refuse(reason.clone());
      port.lost.fulfiller->reject(kj::mv(reason));
    }, kj::mv(reason));
  };
  KJ_IF_SOME(reason, kj::runCatchingExceptions([&]() {
    auto io = kj::setupAsyncIo();
    configureNodeEventLoop(io.waitScope);
    eventLoopTrace::openTrace(".durable-log");
    LogSide side(std::move(start), shared, io);
    // The reason goes out before this side ends and refuses what it was asked.
    KJ_IF_SOME(reason, kj::runCatchingExceptions([&]() { side.run().wait(io.waitScope); })) lost(kj::mv(reason));
  })) lost(kj::mv(reason));
  shared.toLog->close();
}

// ---- The control loop's side ----

DurableLogPort::DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Timer& timer,
    const MemberTable& members, std::shared_ptr<NodeLease> lease, DurableLog::Hooks hooksParam, PeerSessions peers)
    : nodeId(settings.nodeId), config(settings.config), logEnabled(DurableLog::enabled(settings, store)),
      dataLease(lease), timer(timer),
      hooks(std::move(hooksParam)), peerSessions(std::move(peers)), heartbeatSettled(shared.toLog, [](LogSide& side) { side.log.leaseSettled(); }),
      table(shared.toLog, [](LogSide& side, data::PeerTable&& next) {
        if (side.peers) side.peers->membersChanging(std::move(next.registrations));
        side.log.setMembers(std::move(next.members));
      }),
      catalog(shared.toLog, [](LogSide& side, DurableLog::Catalog&& applied) { side.log.setCatalog(std::move(applied)); }),
      end(*this, shared.toControl, timer, *this), watching(watchTurns().eagerlyEvaluate(nullptr)),
      thread([&shared = shared, start = Start{std::move(settings), store,
          {members, registrations.update(members)}, std::move(lease),
          bool(hooks.closeObjects), peerSessions}]() mutable {
        runLog(shared, std::move(start));
      }) {
  if (peerSessions.auth) peerSigning.emplace(*peerSessions.auth, peerHeaders);
}

DurableLogPort::~DurableLogPort() noexcept(false) {
  if (dataControl) dataControl->rotate(0);
  // No session is handed to the log any more. One that waits for it ends here, on this thread, and one that is handed
  // on later ends on the thread that hands it on (PeerSocketInbox::push).
  if (router) router->clearOwner(PEER_PURPOSE_DURABLE_LOG);
  shared.peerInbox->close();
  end.close();
  shared.toLog->close();
  thread.join();
  shared.lines.write();
}

kj::Promise<void> DurableLogPort::watchTurns() {
  double last = monotonicTimeMs();
  for (uint64_t seen = 0;;) {
    co_await timer.afterDelay(TURN_INTERVAL_MS * kj::MILLISECONDS);
    const auto now = monotonicTimeMs();
    const auto turns = shared.turns.load(std::memory_order_relaxed);
    const bool wasStanding = silent >= standsStillAfterMs();
    silent = turns != seen ? 0 : silent + std::min(now - last, 2.0 * TURN_INTERVAL_MS);
    seen = turns;
    last = now;
    if (silent >= standsStillAfterMs()) {
      if (!wasStanding) standing.fulfiller->fulfill();
    } else if (wasStanding) {
      standing = kj::newPromiseAndFulfiller<void>();
      standsStill = standing.promise.fork();
    }
  }
}

kj::Promise<SignedPeerConnect> DurableLogPort::signPeer(std::string target, PeerCapabilities capabilities) {
  return KJ_ASSERT_NONNULL(peerSigning).signConnect(target, capabilities);
}

kj::Promise<PeerCapabilities> DurableLogPort::verifyPeer(SignedPeerConnect signedConnect,
    std::vector<std::pair<std::string, std::string>> responseHeaders) {
  return KJ_ASSERT_NONNULL(peerSigning).verifyConnectResponse(signedConnect, responseHeaders);
}

DurableLogPort::PeerVerdict DurableLogPort::authorizePeer(std::vector<std::pair<std::string, std::string>> pairs) {
  auto& auth = *peerSessions.auth;
  kj::HttpHeaders headers(peerHeaders);
  for (const auto& [name, value] : pairs) headers.addPtrPtr(name.c_str(), value.c_str());
  // A peer session only with the cluster key's signature (peer-auth.h); refused, nothing of the session exists.
  PeerVerdict answer;
  const auto verdict = auth.verify(headers, "CONNECT", "coworkerd-peer");
  if (!verdict.refusal.empty()) {
    auth.refused("peer", "CONNECT", verdict);
    answer.verdict.status = 401;
    return answer;
  }
  if (peerHeader(headers, "x-coworkerd-peer-protocol") != "2") {
    answer.verdict.status = 409;
    return answer;
  }
  kj::HttpHeaders accepted(peerHeaders);
  accepted.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
  accepted.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
  const auto remote = auth.verifyConnectCapabilities(headers, verdict.connect, PeerAuth::ConnectDirection::REQUEST);
  auth.addConnectCapabilities(accepted, verdict.connect, PeerAuth::ConnectDirection::RESPONSE, peerSessions.capabilities);
  answer.verdict.status = 200;
  answer.verdict.authenticated = !verdict.keyTag.empty();
  answer.verdict.capabilities = peerSessions.capabilities & remote;
  accepted.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    answer.verdict.responseHeaders.emplace_back(std::string(name.cStr(), name.size()),
        std::string(value.cStr(), value.size()));
  });
  if (!verdict.keyTag.empty()) {
    // Registered before the answer: a key that retires while the answer is on its way still ends the session.
    fences.emplace(++lastFence, PeerFence{verdict.keyTag, auth.retired(verdict.keyTag).fork()});
    answer.fence = LoopHandle<DurableLogPort>(shared.toControl,
        [](DurableLogPort& port, uint64_t number) { port.fences.erase(number); }, lastFence);
  }
  return answer;
}

kj::Promise<void> DurableLogPort::waitPeerRetired(uint64_t number) {
  const auto found = fences.find(number);
  if (found == fences.end()) return kj::NEVER_DONE;
  return found->second.retired.addBranch().then([this, keyTag = found->second.keyTag]() {
    peerSessions.auth->sessionRetired(keyTag);
  });
}

void DurableLogPort::guardRoot(ObjectResponse accepted) {
  shared.toLog->send([](LogSide& side, ObjectResponse accepted) {
    side.log.guardRoot(std::move(accepted), [&side]() {
      side.shared.toControl->send([](DurableLogPort& port) { port.events.rootChanged(); });
    });
  }, std::move(accepted));
}

kj::Promise<void> DurableLogPort::start(uint64_t nodeEpoch, std::shared_ptr<PeerPurposeRouter> peerRouter) {
  KJ_REQUIRE(!started, "log already started");
  started = true;
  std::optional<data::SessionStart> data;
  if (dataControl) {
    dataControl->rotate(nodeEpoch);
    data = co_await dataControl->peers.prepare(nodeEpoch);
    KJ_REQUIRE(data.has_value(), "registration lost during data startup");
  }
  co_await end.ask<void>(shared.toLog, [](LogSide& side, uint64_t epoch, std::optional<data::SessionStart> start) {
    return side.start(epoch, std::move(start));
  }, nodeEpoch, data);
  KJ_REQUIRE(!data || data->current(), "registration changed during log startup");
  if (peerRouter && peerSessions.auth) {
    router = std::move(peerRouter);
    router->setOwner(PEER_PURPOSE_DURABLE_LOG, shared.peerInbox);
  }
}

kj::Promise<bool> DurableLogPort::stop(double sealUntilMs) {
  const auto limit = std::max(0.0, sealUntilMs - monotonicTimeMs()) + FLUSH_LIMIT_MS;
  return end.ask<void>(shared.toLog, [](LogSide& side, double sealUntilMs) { return side.stop(sealUntilMs); }, sealUntilMs)
      .then([this]() {
        if (dataControl) dataControl->rotate(0);
        return true;
      })
      .exclusiveJoin(timer.afterDelay(uint64_t(limit) * kj::MILLISECONDS).then([]() { return false; }));
}

void DurableLogPort::setNodeEpoch(uint64_t epoch) {
  if (dataControl) {
    if (!started || !dataControl->rotate(epoch)) return;
  }
  shared.toLog->send([](LogSide& side, uint64_t epoch, bool checked) {
    side.commands.add(side.rotate(epoch, checked).catch_([&side](kj::Exception&& error) {
      side.failed.fulfiller->reject(kj::mv(error));
    }));
  }, epoch, bool(dataControl));
}

void DurableLogPort::shardEpochLearned(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    std::shared_ptr<const ObjectResponse> predecessor) {
  shared.toLog->send([](LogSide& side, std::string namespaceId, uint32_t shard, uint64_t shardEpoch,
      std::shared_ptr<const ObjectResponse> predecessor) {
    side.log.shardEpochLearned(namespaceId, shard, shardEpoch, std::move(predecessor));
  }, namespaceId, shard, shardEpoch, std::move(predecessor));
}

void DurableLogPort::shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    const std::string& reason, uint32_t droppedAlarms) {
  shared.toLog->send([](LogSide& side, std::string namespaceId, uint32_t shard, uint64_t shardEpoch, std::string reason,
      uint32_t droppedAlarms) {
    side.log.shardGone(namespaceId, shard, shardEpoch, reason, droppedAlarms);
  }, namespaceId, shard, shardEpoch, reason, droppedAlarms);
}

namespace {
DurableLog::ObjectReady askedTooLate() {
  return {false, 409, "DO_SHARD_EPOCH_MISMATCH", "the node has registered a newer epoch since"};
}
}  // namespace

template <typename Answer, typename Func, typename... Args>
kj::Promise<Answer> DurableLogPort::askAboutObject(Func func, Args... args) {
  // A promise keeps no copy of a function that has a name.
  const auto refused = []() {
    Answer refusal;
    static_cast<DurableLog::ObjectReady&>(refusal) = {false, 503, "STORAGE_UNAVAILABLE",
        "the durable log of this node stands still"};
    return refusal;
  };
  if (silent >= standsStillAfterMs()) return refused();
  return end.ask<Answer>(shared.toLog, func, std::move(args)...).exclusiveJoin(standsStill.addBranch().then(kj::cp(refused)));
}

kj::Promise<DurableLog::ObjectReady> DurableLogPort::openObject(DurableLog::ObjectIdentity object, uint64_t nodeEpoch,
    bool background, bool waitForRebuild) {
  if (writerChannels) return data::checkRoot(dataControl, object, nodeEpoch, false);
  return askAboutObject<DurableLog::ObjectReady>([](LogSide& side, DurableLog::ObjectIdentity object,
      uint64_t nodeEpoch, bool background, bool waitForRebuild) -> kj::Promise<DurableLog::ObjectReady> {
    if (!side.log.registeredAt(nodeEpoch)) return askedTooLate();
    return side.log.openObject(std::move(object), false, background, waitForRebuild);
  }, std::move(object), nodeEpoch, background, waitForRebuild);
}

kj::Promise<void> DurableLogPort::waitForAlarmRebuild(DurableLog::ObjectIdentity object) {
  if (writerChannels) return data::waitForRoot(*dataControl, object);
  return end.ask<void>(shared.toLog, [](LogSide& side, DurableLog::ObjectIdentity object) {
    return side.log.waitForAlarmRebuild(object);
  }, std::move(object));
}

kj::Promise<DurableLogPort::ObjectReservation> DurableLogPort::reserveObject(DurableLog::ObjectIdentity object,
    uint64_t nodeEpoch, std::string processId, uint64_t generation, std::string definition) {
  if (writerChannels)
    return reserveRegistered(std::move(object), nodeEpoch, std::move(processId), generation, std::move(definition));
  return askAboutObject<ObjectReservation>([](LogSide& side, DurableLog::ObjectIdentity object, uint64_t nodeEpoch,
      std::string processId, uint64_t generation, std::string definition) -> ObjectReservation {
    if (!side.log.registeredAt(nodeEpoch)) return {askedTooLate(), {}};
    auto reserved = side.log.reserveObject(object, processId, generation, definition);
    ObjectReservation answer{std::move(static_cast<DurableLog::ObjectReady&>(reserved)), {}};
    if (!answer.ready) return answer;
    answer.hold = ObjectHold(LoopHandle<LogSide, bool>(side.shared.toLog, [](LogSide& side, uint64_t number, bool left) {
      auto hold = side.objectHolds.extract(number);
      if (!hold.empty() && left) hold.mapped().sent();
    }, ++side.lastObjectHold, false));
    side.objectHolds.emplace(side.lastObjectHold, kj::mv(reserved.hold));
    return answer;
  }, std::move(object), nodeEpoch, std::move(processId), generation, std::move(definition));
}

kj::Promise<DurableLogPort::ObjectReservation> DurableLogPort::reserveRegistered(
    DurableLog::ObjectIdentity object, uint64_t epoch, std::string processId,
    uint64_t generation, std::string definition) {
  auto ask = [&] {
    return askAboutObject<ObjectReservation>([](LogSide& side, DurableLog::ObjectIdentity object, uint64_t epoch,
        std::string processId, uint64_t generation, std::string definition) -> kj::Promise<ObjectReservation> {
      if (!side.log.holdsDataEpoch(epoch)) co_return ObjectReservation{askedTooLate(), {}};
      // A reset can reach LOG before SQLite releases the old binding. Do
      // not dispatch another SELECT into that slot or retire a shared child.
      KJ_IF_SOME(closing, side.writerHost().pendingClose(object, processId, generation)) {
        try {
          co_await kj::mv(closing);
        } catch (const kj::Exception&) {
          co_return ObjectReservation{{false, 503, "DO_UNAVAILABLE", "the previous writer has not closed"}, {}};
        }
        if (!side.log.holdsDataEpoch(epoch)) co_return ObjectReservation{askedTooLate(), {}};
      }
      co_return side.reserveWriter(object, processId, generation, std::move(definition));
    }, object, epoch, processId, generation, definition);
  };
  auto answer = co_await ask();
  if (answer.needsRoot) {
    auto ready = co_await data::prepareRoot(dataControl, object, epoch, processId, generation);
    if (!ready.ready) co_return ObjectReservation{std::move(ready), {}};
    answer = co_await ask();
  }
  if (answer.ready) {
    auto current = co_await data::checkRoot(dataControl, object, epoch, true);
    if (!current.ready) co_return ObjectReservation{std::move(current), {}};
  }
  co_return kj::mv(answer);
}

kj::Own<void> DurableLogPort::holdConnection(DurableLog::ObjectIdentity object, std::string processId, uint64_t generation) {
  auto held = kj::heap<LoopHandle<LogSide>>(shared.toLog,
      [](LogSide& side, uint64_t number) { side.connectionHolds.erase(number); }, ++lastConnectionHold);
  shared.toLog->send([](LogSide& side, uint64_t number, DurableLog::ObjectIdentity object, std::string processId,
      uint64_t generation, bool registered) {
    auto hold = registered ? side.writerHost().holdConnection(object, processId, generation)
                           : side.log.holdConnection(object, processId, generation);
    if (hold.get()) side.connectionHolds.emplace(number, kj::mv(hold));
  }, held->number(), std::move(object), std::move(processId), generation, writerChannels);
  return held;
}

void DurableLogPort::objectFailed(std::string namespaceId, std::string objectId, uint64_t shardEpoch, std::string kind,
    std::string reason) {
  shared.toLog->send([](LogSide& side, std::string namespaceId, std::string objectId, uint64_t shardEpoch,
      std::string kind, std::string reason) {
    // Diagnostics only. A failed HTTP response cannot settle a WAL grant.
    side.log.objectFailed(namespaceId, objectId, shardEpoch, kind, reason);
  }, std::move(namespaceId), std::move(objectId), shardEpoch, std::move(kind), std::move(reason));
}

kj::Promise<std::optional<DurableLog::SocketOpenAuthority>> DurableLogPort::authorizeSocketOpen(
    DurableLog::ObjectIdentity object, uint64_t generation, uint64_t openId) {
  return end.ask<std::optional<DurableLog::SocketOpenAuthority>>(shared.toLog,
      [](LogSide& side, DurableLog::ObjectIdentity object, uint64_t generation, uint64_t openId, bool registered) {
    if (registered) return side.writerHost().authorizeSocketOpen(object, generation, openId);
    return side.log.authorizeSocketOpen(object, generation, openId);
  }, std::move(object), generation, openId, writerChannels);
}

kj::Promise<std::vector<std::string>> DurableLogPort::closeNamespaces(std::vector<std::string> namespaces) {
  return end.ask<std::vector<std::string>>(shared.toLog, [](LogSide& side, std::vector<std::string> namespaces, bool registered) {
    if (registered) return side.writerHost().closeNamespaces(namespaces);
    return side.log.drainThreadedNamespaces(namespaces);
  }, std::move(namespaces), writerChannels);
}

kj::Promise<std::string> DurableLogPort::startSeed(DatabaseSeedInput input, ShardRoute owner) {
  return end.ask<std::string>(shared.toLog, [](LogSide& side, DatabaseSeedInput input, ShardRoute owner) {
    return side.seeds.start(std::move(input), owner);
  }, std::move(input), std::move(owner));
}

kj::Promise<std::string> DurableLogPort::seedProgress(std::string namespaceId) {
  return end.ask<std::string>(shared.toLog, [](LogSide& side, std::string namespaceId) {
    return side.seeds.progress(std::move(namespaceId));
  }, std::move(namespaceId));
}

void DurableLogPort::channelOpened(const std::string& processId, uint64_t generation, kj::OwnFd nodeEnd) {
  KJ_REQUIRE(!writerChannels, "writer receiver requires a registered pid");
  shared.toLog->send([](LogSide& side, std::string processId, uint64_t generation, kj::OwnFd nodeEnd) {
    side.log.openChannel(processId, generation, kj::mv(nodeEnd));
  }, processId, generation, kj::mv(nodeEnd));
}

kj::Promise<void> DurableLogPort::processEnded(const std::string& processId) {
  return end.ask<void>(shared.toLog, [](LogSide& side, std::string processId, bool registered) {
    return side.processEnded(processId, registered);
  }, processId, writerChannels);
}

kj::Promise<void> DurableLogPort::drainChannel(const std::string& processId) {
  return end.ask<void>(shared.toLog, [](LogSide& side, std::string processId, bool registered) {
    return registered ? side.writerHost().rotate(processId) : side.log.drainChannel(processId);
  }, processId, writerChannels);
}

template <typename Func, typename... Args>
kj::Promise<std::string> DurableLogPort::askForState(Func func, Args... args) {
  const auto noAnswer = [this]() {
    return "{\"error\":\"the durable log has not answered\",\"silentMs\":" + std::to_string(uint64_t(silent)) + "}";
  };
  if (silent >= STATE_LIMIT_MS) return noAnswer();
  return end.ask<std::string>(shared.toLog, func, std::move(args)...)
      .exclusiveJoin(timer.afterDelay(STATE_LIMIT_MS * kj::MILLISECONDS).then(kj::cp(noAnswer)));
}

uint64_t DurableLogPort::sqlWalFrameLimitBytes(const RootStorageRef& storage) const {
  if (!writerChannels) return DurableLog::sqlWalFrameLimitBytes(config, storage);
  // The owner journal stores complete frames and its own header and digest.
  // The WAL file header never enters that record.
  const auto limit = DurableLog::recordLimitBytes(config);
  const auto overhead = data::ownerRecordBytes(0);
  KJ_REQUIRE(limit > overhead, "the owner record cannot fit a SQL WAL frame");
  return limit - overhead;
}

kj::Promise<std::string> DurableLogPort::stateJson(std::string alarms) {
  std::optional<data::DataState> state;
  if (dataControl) state = dataControl->dataState();
  return askForState([](LogSide& side, std::string alarms, std::optional<data::DataState> state) {
    eventLoopTrace::Span trace(eventLoopTrace::STATE_JSON);
    std::optional<data::DataAccounting> accounting;
    auto pending = side.writers ? side.writers->unconfirmed(accounting.emplace()) : data::Pending{};
    auto section = side.log.json(alarms, pending.count, pending.bytes);
    if (side.peers) {
      section.back() = ',';
      section += "\"peerSessions\":" + side.peers->json() + "}";
    }
    if (state) {
      section.back() = ',';
      section += "\"data\":" + data::dataStateJson(state->open, state->waiting, accounting) + "}";
    }
    trace.finish(section.size());
    return section;
  }, std::move(alarms), std::move(state));
}

kj::Promise<std::string> DurableLogPort::memoryJson(size_t reportedAlarms, size_t scheduledAlarms) {
  return askForState([](LogSide& side, size_t reportedAlarms, size_t scheduledAlarms) {
    auto section = side.log.memoryJson(reportedAlarms, scheduledAlarms);
    MemoryContainers peers;
    if (side.peers) {
      side.peers->countMemory(peers);
    } else {
      peers.count("callsFromPeers", 0, 0);
      peers.count("recordsToPeers", 0, 0);
    }
    section.back() = ',';
    return section + peers.json().substr(1);
  }, reportedAlarms, scheduledAlarms);
}

void DurableLogPort::taskFailed(kj::Exception&& error) {
  std::cerr << deliveryFailed(nodeId, error) << std::endl;
}

}  // namespace coworkerd
