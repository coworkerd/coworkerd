#include "durable-log-port.h"

#include "event-loop-trace.h"
#include "support.h"

#include <iostream>

namespace coworkerd {

namespace {
// The log's end of a stream to a peer. The sink belongs to the session, and so to the control loop.
class PeerSinkHandle final: public DurableLog::PeerSink {
public:
  PeerSinkHandle(std::shared_ptr<LoopMailbox> toControl, std::shared_ptr<LoopMailbox> toLog, kj::Own<PeerSink> opened)
      : toLog(kj::mv(toLog)), persistent(opened->usesPersistentAppend()), multipart(opened->supportsMultipartAppend()),
        sink(kj::mv(toControl), std::make_shared<kj::Own<PeerSink>>(kj::mv(opened))) {}

  bool usesPersistentAppend() const override { return persistent; }
  bool supportsMultipartAppend() const override { return multipart; }
  kj::Promise<Accepted> append(std::string records, bool partial, uint32_t recordOffset) override {
    return sink.ask<Accepted>(toLog, [records = std::move(records), partial, recordOffset](kj::Own<PeerSink>& sink) mutable {
      return sink->append(std::move(records), partial, recordOffset);
    });
  }
  kj::Promise<void> trim(uint64_t upTo) override {
    return sink.ask<void>(toLog, [upTo](kj::Own<PeerSink>& sink) { return sink->trim(upTo); });
  }
  kj::Promise<void> drop(std::vector<uint64_t> sequences) override {
    return sink.ask<void>(toLog, [sequences = std::move(sequences)](kj::Own<PeerSink>& sink) mutable {
      return sink->drop(std::move(sequences));
    });
  }

private:
  std::shared_ptr<LoopMailbox> toLog;
  const bool persistent, multipart;
  RemoteObject<kj::Own<PeerSink>> sink;
};

std::shared_ptr<DurableTailConnection> tailHandle(const std::shared_ptr<LoopMailbox>& toControl,
    const std::shared_ptr<LoopMailbox>& toLog, std::shared_ptr<DurableTailConnection> opened) {
  if (!opened) return {};
  auto handle = std::make_shared<DurableTailConnection>();
  handle->target = opened->target;
  handle->generation = opened->generation;
  auto connection = std::make_shared<RemoteObject<DurableTailConnection>>(toControl, std::move(opened));
  handle->page = [connection, toLog](DurableTailAsk ask) {
    return connection->ask<DurableTailAnswer>(toLog, [ask = std::move(ask)](DurableTailConnection& connection) mutable {
      return connection.page(std::move(ask));
    });
  };
  handle->failed = [connection]() {
    connection->send([](DurableTailConnection& connection) { if (connection.failed) connection.failed(); });
  };
  return handle;
}
}  // namespace

DurableLogPort::DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Network& network,
    kj::Timer& timer, kj::LowLevelAsyncIoProvider& lowLevel, const MembershipView& membership,
    std::shared_ptr<NodeLease> lease, DurableLog::Hooks hooks)
    : nodeId(settings.nodeId), config(settings.config), timer(timer),
      toControl(std::make_shared<LoopMailbox>(timer, static_cast<kj::TaskSet::ErrorHandler&>(*this))),
      toLog(std::make_shared<LoopMailbox>(timer, static_cast<kj::TaskSet::ErrorHandler&>(*this))),
      durableLog(std::move(settings), store, network, timer, lowLevel, membership, asked(std::move(hooks))),
      seeds(durableLog, timer), commands(*this),
      heartbeatSettled(toLog, [this]() { durableLog.leaseSettled(); }),
      table(toLog, [this](MemberTable&& members) { durableLog.setMembers(std::move(members)); }),
      catalog(toLog, [this](DurableLog::Catalog&& applied) { durableLog.setCatalog(std::move(applied)); }) {
  durableLog.setLease(std::move(lease), [this](uint64_t epoch) {
    toControl->send([this, epoch]() { events.leaseEnded(epoch); });
  });
  durableLog.setOwnerFenceHook([this](const std::string& namespaceId, uint32_t shard, uint64_t through) {
    toControl->send([this, namespaceId, shard, through]() { events.shardLost(namespaceId, shard, through); });
  });
  durableLog.setNodeEpochHook([this](uint64_t epoch) {
    toControl->send([this, epoch]() { events.epochWritten(epoch); });
  });
  using Object = DurableLog::ObjectIdentity;
  durableLog.setAlarmReportedHook([this](const Object& object, uint64_t at) { newsOf(object).alarmAtUnixMs = at; });
  durableLog.setObjectLocalHook([this](const Object& object, bool local) { newsOf(object).local = local; });
  durableLog.setActorResetHook([this](const Object& object, std::string_view code) { newsOf(object).reset = code; });
  durableLog.setFacetDeletedHook([this](const Object& object, uint32_t facet) {
    newsOf(object).deletedFacets.insert(facet);
  });
}

DurableLog::Hooks DurableLogPort::asked(DurableLog::Hooks hooks) {
  if (hooks.openStream) {
    hooks.openStream = [this, open = std::move(hooks.openStream)](std::string node, uint64_t ownerEpoch, uint64_t firstSeq) {
      using Sink = kj::Own<DurableLog::PeerSink>;
      return askThrough<Sink>(toControl, toLog, [this, open, node = std::move(node), ownerEpoch, firstSeq]() mutable {
        return open(std::move(node), ownerEpoch, firstSeq).then([this](Sink sink) -> Sink {
          return kj::heap<PeerSinkHandle>(toControl, toLog, kj::mv(sink));
        });
      });
    };
  }
  if (hooks.connectTail) {
    hooks.connectTail = [this, connect = std::move(hooks.connectTail)](DurableTailTarget target, DurableTailRound round) {
      using Connection = std::shared_ptr<DurableTailConnection>;
      return askThrough<Connection>(toControl, toLog, [this, connect, target = std::move(target), round]() mutable {
        return connect(std::move(target), round).then([this](Connection connection) {
          return tailHandle(toControl, toLog, std::move(connection));
        });
      });
    };
  }
  if (hooks.closeObjects) {
    hooks.closeObjects = [this, closeObjects = std::move(hooks.closeObjects)](std::string reason) {
      return askThrough<void>(toControl, toLog, [closeObjects, reason = std::move(reason)]() mutable {
        return closeObjects(std::move(reason));
      });
    };
  }
  return hooks;
}

DurableLogPort::~DurableLogPort() noexcept(false) {
  toLog->close();
  toControl->close();
}

DurableLogPort::ObjectNews& DurableLogPort::newsOf(const DurableLog::ObjectIdentity& object) {
  const auto [entry, added] = news.try_emplace(
      std::tuple(object.namespaceId, object.objectId, object.dataEpoch, object.shardEpoch), ObjectNews{object});
  if (added) toControl->send([this, key = entry->first]() { events.objectChanged(news.extract(key).mapped()); });
  return entry->second;
}

void DurableLogPort::guardRoot(ObjectResponse accepted) {
  toLog->send([this, accepted = std::move(accepted)]() mutable {
    durableLog.guardRoot(std::move(accepted), [this]() { toControl->send([this]() { events.rootChanged(); }); });
  });
}

kj::Promise<void> DurableLogPort::start(uint64_t nodeEpoch) {
  return askThrough<void>(toLog, toControl, [this, nodeEpoch]() -> kj::Promise<void> {
    co_await durableLog.setNodeEpoch(nodeEpoch);
    co_await durableLog.start();
  });
}

kj::Promise<void> DurableLogPort::run() { return durableLog.run().exclusiveJoin(kj::mv(failed.promise)); }

kj::Promise<bool> DurableLogPort::stop(double sealUntilMs) {
  const auto limit = std::max(0.0, sealUntilMs - monotonicTimeMs()) + FLUSH_LIMIT_MS;
  return askThrough<void>(toLog, toControl, [this, sealUntilMs]() {
    auto& stop = stopping.emplace(durableLog.stop(sealUntilMs).fork());
    commands.add(stop.addBranch());  // A failure is reported also when nobody waits for the answer any more.
    return stop.addBranch();
  }).then([]() { return true; }).exclusiveJoin(timer.afterDelay(uint64_t(limit) * kj::MILLISECONDS).then([]() { return false; }));
}

void DurableLogPort::setNodeEpoch(uint64_t epoch) {
  toLog->send([this, epoch]() {
    commands.add(durableLog.setNodeEpoch(epoch).catch_([this](kj::Exception&& error) {
      toControl->send([this, error = kj::mv(error)]() mutable { failed.fulfiller->reject(kj::mv(error)); });
    }));
  });
}

void DurableLogPort::shardEpochLearned(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    std::shared_ptr<const ObjectResponse> predecessor) {
  toLog->send([this, namespaceId, shard, shardEpoch, predecessor = std::move(predecessor)]() mutable {
    durableLog.shardEpochLearned(namespaceId, shard, shardEpoch, std::move(predecessor));
  });
}

void DurableLogPort::shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    const std::string& reason, uint32_t droppedAlarms) {
  toLog->send([this, namespaceId, shard, shardEpoch, reason, droppedAlarms]() {
    durableLog.shardGone(namespaceId, shard, shardEpoch, reason, droppedAlarms);
  });
}

kj::Promise<uint64_t> DurableLogPort::openIncoming(IncomingSession session) {
  return askThrough<uint64_t>(toLog, toControl, [this, session = std::move(session)]() -> kj::Promise<uint64_t> {
    KJ_REQUIRE(!session.persistent || durableLog.persistentPeerControlsEnabled(),
        "protected peer streams need a persistent control lane");
    uint64_t stream = 0;
    const auto refusal = durableLog.openIncoming(session.nodeId, session.nodeEpoch, session.instance,
        session.destinationEpoch, session.firstSeq, stream, session.persistent);
    KJ_REQUIRE(refusal.empty(), "this node does not take that Durable Object log stream", refusal.c_str());
    return stream;
  });
}

kj::Promise<DurableLog::AppendResult> DurableLogPort::appendIncoming(uint64_t stream, bool persistent,
    std::string records, bool partial, uint32_t recordOffset) {
  using Result = DurableLog::AppendResult;
  return askThrough<Result>(toLog, toControl,
      [this, stream, persistent, records = std::move(records), partial, recordOffset]() mutable -> kj::Promise<Result> {
    const auto bytes = std::move(records);  // not kept until the answer
    if (persistent) return durableLog.appendPersistentIncoming(stream, bytes, partial, recordOffset);
    auto result = durableLog.appendIncoming(stream, bytes, partial);
    const bool holdsRecord = !partial && result.refusal.empty() && result.accepted != 0;
    return holdAckForTest(stream, std::move(result), holdsRecord);
  });
}

kj::Promise<DurableLog::AppendResult> DurableLogPort::holdAckForTest(uint64_t stream, DurableLog::AppendResult result,
    bool holdsRecord) {
  const auto earlier = heldAcksForTest.find(stream);
  const bool earlierPending = earlier != heldAcksForTest.end() && *earlier->second.pending != 0;
  if (!earlierPending && (!holdsRecord || !durableLog.peerAckGateClosedForTest())) return kj::mv(result);
  // Only the answer is held back: the records are taken already. The answers of a stream keep their order, also when
  // a later append arrives while the gate is closed.
  auto& held = heldAcksForTest[stream];
  kj::Promise<void> previous = kj::READY_NOW;
  if (earlierPending) previous = held.last.addBranch();
  ++*held.pending;
  held.last = previous.then([this, holdsRecord]() -> kj::Promise<void> {
    if (holdsRecord) return durableLog.waitForPeerAckGateForTest();
    return kj::READY_NOW;
  }).attach(kj::defer([pending = held.pending]() { --*pending; })).fork();
  return held.last.addBranch().then([result = kj::mv(result)]() mutable { return kj::mv(result); });
}

kj::Promise<void> DurableLogPort::trimIncoming(uint64_t stream, bool persistent, uint64_t through) {
  return askThrough<void>(toLog, toControl, [this, stream, persistent, through]() -> kj::Promise<void> {
    if (persistent) return durableLog.trimPersistentIncoming(stream, through);
    durableLog.trimIncoming(stream, through);
    return kj::READY_NOW;
  });
}

kj::Promise<void> DurableLogPort::dropIncoming(uint64_t stream, bool persistent, std::vector<uint64_t> sequences) {
  return askThrough<void>(toLog, toControl,
      [this, stream, persistent, sequences = std::move(sequences)]() -> kj::Promise<void> {
    if (persistent) {
      return durableLog.dropPersistentIncoming(stream, sequences.size(), [&](size_t index) { return sequences[index]; });
    }
    durableLog.dropIncoming(stream, sequences);
    return kj::READY_NOW;
  });
}

kj::Promise<DurableTailReply> DurableLogPort::answerTail(DurableTailAsk ask, std::string destinationEpoch) {
  return askThrough<DurableTailReply>(toLog, toControl,
      [this, ask = std::move(ask), destinationEpoch = std::move(destinationEpoch)]() mutable {
    return answerDurableTail(durableLog, std::move(ask), std::move(destinationEpoch));
  });
}

namespace {
DurableLog::ObjectReady askedTooLate() {
  return {false, 409, "DO_SHARD_EPOCH_MISMATCH", "the node has registered a newer epoch since"};
}
}  // namespace

kj::Promise<DurableLog::ObjectReady> DurableLogPort::openObject(DurableLog::ObjectIdentity object, uint64_t nodeEpoch,
    bool background, bool waitForRebuild) {
  return askThrough<DurableLog::ObjectReady>(toLog, toControl,
      [this, object = std::move(object), nodeEpoch, background, waitForRebuild]() mutable
      -> kj::Promise<DurableLog::ObjectReady> {
    if (!durableLog.registeredAt(nodeEpoch)) return askedTooLate();
    return durableLog.openObject(std::move(object), false, background, waitForRebuild);
  });
}

kj::Promise<void> DurableLogPort::waitForAlarmRebuild(DurableLog::ObjectIdentity object) {
  return askThrough<void>(toLog, toControl, [this, object = std::move(object)]() {
    return durableLog.waitForAlarmRebuild(object);
  });
}

DurableLogPort::ObjectHold::ObjectHold(std::shared_ptr<LoopMailbox> toLog, DurableLog::ObjectHold hold) {
  auto held = std::make_shared<Place>(kj::mv(hold));
  left = &held->left;
  place = kj::heap<RemoteObject<Place>>(kj::mv(toLog), kj::mv(held));
}

kj::Promise<DurableLogPort::ObjectReservation> DurableLogPort::reserveObject(DurableLog::ObjectIdentity object,
    uint64_t nodeEpoch, std::string processId, uint64_t generation, std::string definition) {
  return askThrough<ObjectReservation>(toLog, toControl, [this, object = std::move(object), nodeEpoch,
      processId = std::move(processId), generation, definition = std::move(definition)]() -> ObjectReservation {
    if (!durableLog.registeredAt(nodeEpoch)) return {askedTooLate(), {}};
    auto reserved = durableLog.reserveObject(object, processId, generation, definition);
    ObjectReservation answer{std::move(static_cast<DurableLog::ObjectReady&>(reserved)), {}};
    if (answer.ready) answer.hold = ObjectHold(toLog, kj::mv(reserved.hold));
    return answer;
  });
}

kj::Own<void> DurableLogPort::holdConnection(DurableLog::ObjectIdentity object, std::string processId, uint64_t generation) {
  auto held = kj::heap<RemoteObject<kj::Own<void>>>(toLog, std::make_shared<kj::Own<void>>());
  held->send([this, object = std::move(object), processId = std::move(processId), generation](kj::Own<void>& connection) {
    connection = durableLog.holdConnection(object, processId, generation);
  });
  return held;
}

void DurableLogPort::objectFailed(std::string namespaceId, std::string objectId, uint64_t shardEpoch, std::string kind,
    std::string reason) {
  toLog->send([this, namespaceId = std::move(namespaceId), objectId = std::move(objectId), shardEpoch,
      kind = std::move(kind), reason = std::move(reason)]() {
    durableLog.objectFailed(namespaceId, objectId, shardEpoch, kind, reason);
  });
}

kj::Promise<std::optional<DurableLog::SocketOpenAuthority>> DurableLogPort::authorizeSocketOpen(
    DurableLog::ObjectIdentity object, uint64_t generation, uint64_t openId) {
  using Authority = std::optional<DurableLog::SocketOpenAuthority>;
  return askThrough<Authority>(toLog, toControl, [this, object = std::move(object), generation, openId]() {
    return durableLog.authorizeSocketOpen(object, generation, openId);
  });
}

kj::Promise<std::vector<std::string>> DurableLogPort::closeNamespaces(std::vector<std::string> namespaces) {
  return askThrough<std::vector<std::string>>(toLog, toControl, [this, namespaces = std::move(namespaces)]() {
    return durableLog.drainThreadedNamespaces(namespaces);
  });
}

kj::Promise<std::string> DurableLogPort::startSeed(DatabaseSeedInput input, ShardRoute owner) {
  return askThrough<std::string>(toLog, toControl, [this, input = std::move(input), owner = std::move(owner)]() mutable {
    return seeds.start(std::move(input), owner);
  });
}

kj::Promise<std::string> DurableLogPort::seedProgress(std::string namespaceId) {
  return askThrough<std::string>(toLog, toControl, [this, namespaceId = std::move(namespaceId)]() mutable {
    return seeds.progress(std::move(namespaceId));
  });
}

void DurableLogPort::channelOpened(const std::string& processId, uint64_t generation, kj::OwnFd nodeEnd) {
  toLog->send([this, processId, generation, nodeEnd = kj::mv(nodeEnd)]() mutable {
    durableLog.openChannel(processId, generation, kj::mv(nodeEnd));
  });
}

kj::Promise<void> DurableLogPort::processEnded(const std::string& processId) {
  return askThrough<void>(toLog, toControl, [this, processId]() { return durableLog.processEnded(processId); });
}

kj::Promise<void> DurableLogPort::drainChannel(const std::string& processId) {
  return askThrough<void>(toLog, toControl, [this, processId]() { return durableLog.drainChannel(processId); });
}

kj::Promise<std::string> DurableLogPort::stateJson(std::string alarms) {
  return askThrough<std::string>(toLog, toControl, [this, alarms = std::move(alarms)]() {
    eventLoopTrace::Span trace(eventLoopTrace::STATE_JSON);
    auto section = durableLog.json(alarms);
    trace.finish(section.size());
    return section;
  });
}

kj::Promise<std::string> DurableLogPort::memoryJson(size_t reportedAlarms, size_t scheduledAlarms) {
  return askThrough<std::string>(toLog, toControl, [this, reportedAlarms, scheduledAlarms]() {
    return durableLog.memoryJson(reportedAlarms, scheduledAlarms);
  });
}

void DurableLogPort::taskFailed(kj::Exception&& error) {
  std::cerr << "[do-log] {\"event\":\"delivery-failed\",\"nodeId\":\"" << jsonEscape(nodeId) << "\",\"reason\":\""
            << jsonEscape(error.getDescription().cStr()) << "\"}" << std::endl;
}

}  // namespace coworkerd
