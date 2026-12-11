#include "durable-log-port.h"

#include "event-loop.h"
#include "event-loop-trace.h"
#include "memory-observation.h"
#include "support.h"

#include <iostream>
#include <pthread.h>

namespace coworkerd {

using LogSide = DurableLogPort::LogSide;

// ---- The log's side ----

// The log's end of a stream to a peer.
class LogSide::Sink final: public DurableLog::PeerSink {
public:
  Sink(LogSide& side, OpenedSink opened): side(side), opened(kj::mv(opened)) {}

  bool usesPersistentAppend() const override { return opened.persistent; }
  bool supportsMultipartAppend() const override { return opened.multipart; }
  kj::Promise<Accepted> append(std::string records, bool partial, uint32_t recordOffset) override {
    const auto size = records.size();
    return side.end.ask<Accepted>(side.shared.toControl,
        [](DurableLogPort& port, uint64_t number, std::string records, bool partial, uint32_t recordOffset, LoopLoad::Charge) {
      auto sink = port.sinks.at(number);
      return (*sink)->append(std::move(records), partial, recordOffset).attach(std::move(sink));
    }, opened.sink.number(), std::move(records), partial, recordOffset, LoopLoad::Charge(size, side.shared.recordsToPeers));
  }
  kj::Promise<void> trim(uint64_t upTo) override {
    return side.end.ask<void>(side.shared.toControl, [](DurableLogPort& port, uint64_t number, uint64_t upTo) {
      auto sink = port.sinks.at(number);
      return (*sink)->trim(upTo).attach(std::move(sink));
    }, opened.sink.number(), upTo);
  }
  kj::Promise<void> drop(std::vector<uint64_t> sequences) override {
    return side.end.ask<void>(side.shared.toControl,
        [](DurableLogPort& port, uint64_t number, std::vector<uint64_t> sequences) {
      auto sink = port.sinks.at(number);
      return (*sink)->drop(std::move(sequences)).attach(std::move(sink));
    }, opened.sink.number(), std::move(sequences));
  }

private:
  LogSide& side;
  OpenedSink opened;
};

LogSide::LogSide(Start start, Shared& shared, kj::AsyncIoContext& io)
    : nodeId(start.settings.nodeId), shared(shared), timer(io.provider->getTimer()),
      log(std::move(start.settings), start.store, io.provider->getNetwork(), timer, *io.lowLevelProvider,
          std::move(start.members), asking(start)),
      seeds(log, timer), commands(*this), end(*this, shared.toLog, timer, *this) {
  auto& toControl = *shared.toControl;
  log.setLease(std::move(start.lease), [&toControl](uint64_t epoch) {
    toControl.send([](DurableLogPort& port, uint64_t epoch) { port.events.leaseEnded(epoch); }, epoch);
  });
  log.setOwnerFenceHook([&toControl](const std::string& namespaceId, uint32_t shard, uint64_t through) {
    toControl.send([](DurableLogPort& port, std::string namespaceId, uint32_t shard, uint64_t through) {
      port.events.shardLost(namespaceId, shard, through);
    }, namespaceId, shard, through);
  });
  log.setNodeEpochHook([&toControl](uint64_t epoch) {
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

kj::Promise<void> LogSide::countTurns() {
  for (;;) {
    shared.turns.fetch_add(1, std::memory_order_relaxed);
    co_await timer.afterDelay(TURN_INTERVAL_MS * kj::MILLISECONDS);
  }
}

DurableLog::Hooks LogSide::asking(const Start& start) {
  DurableLog::Hooks hooks;
  if (start.opensStreams) {
    hooks.openStream = [this](std::string node, uint64_t ownerEpoch, uint64_t firstSeq) {
      return end.ask<OpenedSink>(shared.toControl,
          [](DurableLogPort& port, std::string node, uint64_t ownerEpoch, uint64_t firstSeq) {
        return port.openSink(std::move(node), ownerEpoch, firstSeq);
      }, std::move(node), ownerEpoch, firstSeq).then([this](OpenedSink opened) -> kj::Own<DurableLog::PeerSink> {
        return kj::heap<Sink>(*this, kj::mv(opened));
      });
    };
  }
  if (start.connectsTails) {
    hooks.connectTail = [this](DurableTailTarget target, DurableTailRound round) {
      return end.ask<OpenedTail>(shared.toControl, [](DurableLogPort& port, DurableTailTarget target, DurableTailRound round) {
        return port.openTail(std::move(target), round);
      }, std::move(target), round).then([this](OpenedTail opened) -> std::shared_ptr<DurableTailConnection> {
        if (!opened.connection) return {};
        auto connection = std::make_shared<DurableTailConnection>();
        connection->target = std::move(opened.target);
        connection->generation = opened.generation;
        auto handle = std::make_shared<LoopHandle<DurableLogPort>>(kj::mv(opened.connection));
        connection->page = [this, handle](DurableTailAsk ask) {
          return end.ask<DurableTailAnswer>(shared.toControl, [](DurableLogPort& port, uint64_t number, DurableTailAsk ask) {
            auto connection = port.tails.at(number);
            auto page = connection->page(std::move(ask));
            return page.attach(std::move(connection));
          }, handle->number(), std::move(ask));
        };
        connection->failed = [this, handle]() {
          shared.toControl->send([](DurableLogPort& port, uint64_t number) {
            if (auto& connection = *port.tails.at(number); connection.failed) connection.failed();
          }, handle->number());
        };
        return connection;
      });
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

kj::Promise<void> LogSide::start(uint64_t nodeEpoch) {
  co_await log.setNodeEpoch(nodeEpoch);
  co_await log.start();
  started.fulfiller->fulfill();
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

kj::Promise<void> LogSide::processEnded(const std::string& processId) {
  ++ending;
  return log.processEnded(processId).attach(kj::defer([this]() {
    if (--ending == 0) KJ_IF_SOME(waiting, allEnded) waiting->fulfill();
  }));
}

LoopHandle<LogSide> LogSide::keepReservation(kj::Own<void> reservation) {
  if (reservation.get() == nullptr) return {};
  LoopHandle<LogSide> handle(shared.toLog, [](LogSide& side, uint64_t number) { side.tailReservations.erase(number); },
                             ++lastReservation);
  tailReservations.emplace(lastReservation, kj::mv(reservation));
  return handle;
}

kj::Promise<DurableLogPort::AnsweredTail> LogSide::answerTail(DurableTailAsk ask, std::string destinationEpoch) {
  auto reply = co_await answerDurableTail(log, std::move(ask), std::move(destinationEpoch));
  auto staging = keepReservation(reply.staging ? kj::heap(std::move(reply.staging)) : kj::Own<void>());
  auto outbound = keepReservation(kj::mv(reply.outbound));
  co_return AnsweredTail{std::move(static_cast<DurableTailRecords&>(reply)), kj::mv(staging), kj::mv(outbound)};
}

kj::Promise<DurableLog::AppendResult> LogSide::holdAckForTest(uint64_t stream, DurableLog::AppendResult result,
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
    const MemberTable& members, std::shared_ptr<NodeLease> lease, DurableLog::Hooks hooksParam)
    : nodeId(settings.nodeId), config(settings.config), logEnabled(DurableLog::enabled(settings, store)), timer(timer),
      hooks(std::move(hooksParam)), heartbeatSettled(shared.toLog, [](LogSide& side) { side.log.leaseSettled(); }),
      table(shared.toLog, [](LogSide& side, MemberTable&& members) { side.log.setMembers(std::move(members)); }),
      catalog(shared.toLog, [](LogSide& side, DurableLog::Catalog&& applied) { side.log.setCatalog(std::move(applied)); }),
      end(*this, shared.toControl, timer, *this), watching(watchTurns().eagerlyEvaluate(nullptr)),
      thread([&shared = shared, start = Start{std::move(settings), store, members, std::move(lease),
          bool(hooks.openStream), bool(hooks.connectTail), bool(hooks.closeObjects)}]() mutable {
        runLog(shared, std::move(start));
      }) {}

DurableLogPort::~DurableLogPort() noexcept(false) {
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

kj::Promise<DurableLogPort::OpenedSink> DurableLogPort::openSink(std::string node, uint64_t ownerEpoch, uint64_t firstSeq) {
  auto sink = co_await hooks.openStream(std::move(node), ownerEpoch, firstSeq);
  OpenedSink opened{sink->usesPersistentAppend(), sink->supportsMultipartAppend(), LoopHandle<DurableLogPort>(
      shared.toControl, [](DurableLogPort& port, uint64_t number) { port.sinks.erase(number); }, ++lastOpened)};
  sinks.emplace(lastOpened, std::make_shared<kj::Own<DurableLog::PeerSink>>(kj::mv(sink)));
  co_return kj::mv(opened);
}

kj::Promise<DurableLogPort::OpenedTail> DurableLogPort::openTail(DurableTailTarget target, DurableTailRound round) {
  auto connection = co_await hooks.connectTail(std::move(target), round);
  if (!connection) co_return OpenedTail();
  OpenedTail opened{connection->target, connection->generation, LoopHandle<DurableLogPort>(
      shared.toControl, [](DurableLogPort& port, uint64_t number) { port.tails.erase(number); }, ++lastOpened)};
  tails.emplace(lastOpened, std::move(connection));
  co_return kj::mv(opened);
}

void DurableLogPort::guardRoot(ObjectResponse accepted) {
  shared.toLog->send([](LogSide& side, ObjectResponse accepted) {
    side.log.guardRoot(std::move(accepted), [&side]() {
      side.shared.toControl->send([](DurableLogPort& port) { port.events.rootChanged(); });
    });
  }, std::move(accepted));
}

kj::Promise<void> DurableLogPort::start(uint64_t nodeEpoch) {
  return end.ask<void>(shared.toLog, [](LogSide& side, uint64_t nodeEpoch) { return side.start(nodeEpoch); }, nodeEpoch);
}

kj::Promise<bool> DurableLogPort::stop(double sealUntilMs) {
  const auto limit = std::max(0.0, sealUntilMs - monotonicTimeMs()) + FLUSH_LIMIT_MS;
  return end.ask<void>(shared.toLog, [](LogSide& side, double sealUntilMs) { return side.stop(sealUntilMs); }, sealUntilMs)
      .then([]() { return true; })
      .exclusiveJoin(timer.afterDelay(uint64_t(limit) * kj::MILLISECONDS).then([]() { return false; }));
}

void DurableLogPort::setNodeEpoch(uint64_t epoch) {
  shared.toLog->send([](LogSide& side, uint64_t epoch) {
    side.commands.add(side.log.setNodeEpoch(epoch).catch_([&side](kj::Exception&& error) {
      side.failed.fulfiller->reject(kj::mv(error));
    }));
  }, epoch);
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

kj::Promise<DurableLogPort::IncomingStream> DurableLogPort::openIncoming(IncomingSession session) {
  std::erase_if(peerLoads, [](const auto& entry) { return entry.second.expired(); });
  auto& known = peerLoads[session.nodeId];
  auto node = known.lock();
  if (!node) known = node = std::make_shared<LoopLoad>();
  KJ_REQUIRE(hasRoom(*node), "full: too many calls of other nodes wait for this node's log");
  IncomingStream stream{0, session.persistent, node};
  return end.ask<uint64_t>(shared.toLog, [](LogSide& side, IncomingSession session, LoopLoad::Charge) {
    KJ_REQUIRE(!session.persistent || side.log.persistentPeerControlsEnabled(),
        "protected peer streams need a persistent control lane");
    uint64_t stream = 0;
    const auto refusal = side.log.openIncoming(session.nodeId, session.nodeEpoch, session.instance,
        session.destinationEpoch, session.firstSeq, stream, session.persistent);
    KJ_REQUIRE(refusal.empty(), "this node does not take that Durable Object log stream", refusal.c_str());
    return stream;
  }, std::move(session), LoopLoad::Charge(0, callsFromPeers, node)).then([stream = std::move(stream)](uint64_t number) mutable {
    stream.number = number;
    return std::move(stream);
  });
}

kj::Promise<DurableLog::AppendResult> DurableLogPort::appendIncoming(IncomingStream& stream, std::string records,
    bool partial, uint32_t recordOffset) {
  using Result = DurableLog::AppendResult;
  if (!hasRoom(*stream.node)) {
    stream.gap = true;
    return Result{0, "full: too much of this node waits for the log of its peer"};
  }
  LoopLoad::Charge charge(records.size(), callsFromPeers, stream.node);
  // The records are not kept until the answer.
  return end.ask<Result>(shared.toLog, [](LogSide& side, uint64_t stream, bool persistent, bool gap, std::string records,
      bool partial, uint32_t recordOffset, LoopLoad::Charge) -> kj::Promise<Result> {
    if (gap) side.log.incomingGap(stream);
    if (persistent) return side.log.appendPersistentIncoming(stream, records, partial, recordOffset);
    auto result = side.log.appendIncoming(stream, records, partial);
    const bool holdsRecord = !partial && result.refusal.empty() && result.accepted != 0;
    return side.holdAckForTest(stream, std::move(result), holdsRecord);
  }, stream.number, stream.persistent, std::exchange(stream.gap, false), std::move(records), partial, recordOffset,
     kj::mv(charge));
}

kj::Promise<void> DurableLogPort::trimIncoming(const IncomingStream& stream, uint64_t through) {
  if (!hasRoom(*stream.node)) return kj::READY_NOW;
  return end.ask<void>(shared.toLog, [](LogSide& side, uint64_t stream, bool persistent, uint64_t through, LoopLoad::Charge)
      -> kj::Promise<void> {
    if (persistent) return side.log.trimPersistentIncoming(stream, through);
    side.log.trimIncoming(stream, through);
    return kj::READY_NOW;
  }, stream.number, stream.persistent, through, LoopLoad::Charge(0, callsFromPeers, stream.node));
}

kj::Promise<void> DurableLogPort::dropIncoming(const IncomingStream& stream, std::vector<uint64_t> sequences) {
  LoopLoad::Charge charge(sequences.size() * sizeof(uint64_t), callsFromPeers, stream.node);
  return end.ask<void>(shared.toLog, [](LogSide& side, uint64_t stream, bool persistent, std::vector<uint64_t> sequences,
      LoopLoad::Charge) -> kj::Promise<void> {
    if (persistent) {
      return side.log.dropPersistentIncoming(stream, sequences.size(), [&](size_t index) { return sequences[index]; });
    }
    side.log.dropIncoming(stream, sequences);
    return kj::READY_NOW;
  }, stream.number, stream.persistent, std::move(sequences), kj::mv(charge));
}

kj::Promise<DurableTailReply> DurableLogPort::answerTail(DurableTailAsk ask, std::string destinationEpoch) {
  if (callsFromPeers->calls >= MAX_PEER_CALLS) {
    DurableTailReply full;
    full.refusal = "full: too many calls of other nodes wait for this node's log";
    return full;
  }
  return end.ask<AnsweredTail>(shared.toLog, [](LogSide& side, DurableTailAsk ask, std::string destinationEpoch,
      LoopLoad::Charge) {
    return side.answerTail(std::move(ask), std::move(destinationEpoch));
  }, std::move(ask), std::move(destinationEpoch), LoopLoad::Charge(0, callsFromPeers)).then([](AnsweredTail answer) {
    DurableTailReply reply{std::move(answer.page), {}, {}};
    if (answer.staging) reply.staging = std::make_shared<LoopHandle<LogSide>>(kj::mv(answer.staging));
    if (answer.outbound) reply.outbound = kj::heap(kj::mv(answer.outbound));
    return reply;
  });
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
  return askAboutObject<DurableLog::ObjectReady>([](LogSide& side, DurableLog::ObjectIdentity object,
      uint64_t nodeEpoch, bool background, bool waitForRebuild) -> kj::Promise<DurableLog::ObjectReady> {
    if (!side.log.registeredAt(nodeEpoch)) return askedTooLate();
    return side.log.openObject(std::move(object), false, background, waitForRebuild);
  }, std::move(object), nodeEpoch, background, waitForRebuild);
}

kj::Promise<void> DurableLogPort::waitForAlarmRebuild(DurableLog::ObjectIdentity object) {
  return end.ask<void>(shared.toLog, [](LogSide& side, DurableLog::ObjectIdentity object) {
    return side.log.waitForAlarmRebuild(object);
  }, std::move(object));
}

kj::Promise<DurableLogPort::ObjectReservation> DurableLogPort::reserveObject(DurableLog::ObjectIdentity object,
    uint64_t nodeEpoch, std::string processId, uint64_t generation, std::string definition) {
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

kj::Own<void> DurableLogPort::holdConnection(DurableLog::ObjectIdentity object, std::string processId, uint64_t generation) {
  auto held = kj::heap<LoopHandle<LogSide>>(shared.toLog,
      [](LogSide& side, uint64_t number) { side.connectionHolds.erase(number); }, ++lastConnectionHold);
  shared.toLog->send([](LogSide& side, uint64_t number, DurableLog::ObjectIdentity object, std::string processId,
      uint64_t generation) {
    side.connectionHolds.emplace(number, side.log.holdConnection(object, processId, generation));
  }, held->number(), std::move(object), std::move(processId), generation);
  return held;
}

void DurableLogPort::objectFailed(std::string namespaceId, std::string objectId, uint64_t shardEpoch, std::string kind,
    std::string reason) {
  shared.toLog->send([](LogSide& side, std::string namespaceId, std::string objectId, uint64_t shardEpoch,
      std::string kind, std::string reason) {
    side.log.objectFailed(namespaceId, objectId, shardEpoch, kind, reason);
  }, std::move(namespaceId), std::move(objectId), shardEpoch, std::move(kind), std::move(reason));
}

kj::Promise<std::optional<DurableLog::SocketOpenAuthority>> DurableLogPort::authorizeSocketOpen(
    DurableLog::ObjectIdentity object, uint64_t generation, uint64_t openId) {
  return end.ask<std::optional<DurableLog::SocketOpenAuthority>>(shared.toLog,
      [](LogSide& side, DurableLog::ObjectIdentity object, uint64_t generation, uint64_t openId) {
    return side.log.authorizeSocketOpen(object, generation, openId);
  }, std::move(object), generation, openId);
}

kj::Promise<std::vector<std::string>> DurableLogPort::closeNamespaces(std::vector<std::string> namespaces) {
  return end.ask<std::vector<std::string>>(shared.toLog, [](LogSide& side, std::vector<std::string> namespaces) {
    return side.log.drainThreadedNamespaces(namespaces);
  }, std::move(namespaces));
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
  shared.toLog->send([](LogSide& side, std::string processId, uint64_t generation, kj::OwnFd nodeEnd) {
    side.log.openChannel(processId, generation, kj::mv(nodeEnd));
  }, processId, generation, kj::mv(nodeEnd));
}

kj::Promise<void> DurableLogPort::processEnded(const std::string& processId) {
  return end.ask<void>(shared.toLog, [](LogSide& side, std::string processId) {
    return side.processEnded(processId);
  }, processId);
}

kj::Promise<void> DurableLogPort::drainChannel(const std::string& processId) {
  return end.ask<void>(shared.toLog, [](LogSide& side, std::string processId) {
    return side.log.drainChannel(processId);
  }, processId);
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

kj::Promise<std::string> DurableLogPort::stateJson(std::string alarms) {
  return askForState([](LogSide& side, std::string alarms) {
    eventLoopTrace::Span trace(eventLoopTrace::STATE_JSON);
    auto section = side.log.json(alarms);
    trace.finish(section.size());
    return section;
  }, std::move(alarms));
}

kj::Promise<std::string> DurableLogPort::memoryJson(size_t reportedAlarms, size_t scheduledAlarms) {
  return askForState([](LogSide& side, size_t reportedAlarms, size_t scheduledAlarms) {
    return side.log.memoryJson(reportedAlarms, scheduledAlarms);
  }, reportedAlarms, scheduledAlarms).then([fromPeers = callsFromPeers, toPeers = shared.recordsToPeers](std::string section) {
    MemoryContainers between;
    between.count("callsFromPeers", fromPeers->calls, fromPeers->bytes);
    between.count("recordsToPeers", toPeers->calls, toPeers->bytes);
    section.back() = ',';
    return section + between.json().substr(1);
  });
}

void DurableLogPort::taskFailed(kj::Exception&& error) {
  std::cerr << deliveryFailed(nodeId, error) << std::endl;
}

}  // namespace coworkerd
