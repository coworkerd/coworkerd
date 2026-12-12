#pragma once

#include "database-seed.h"
#include "durable-log.h"
#include "durable-tail-rpc.h"
#include "loop-lines.h"
#include "loop-mailbox.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <map>
#include <optional>
#include <set>
#include <thread>
#include <tuple>

namespace coworkerd {

// What a struct of these holds is a value, or nobody changes it any more.
template <> inline constexpr bool crossesLoops<ObjectResponse> = plainStruct<ObjectResponse>;
template <> inline constexpr bool crossesLoops<MemberTable> = plainStruct<MemberTable>;
template <> inline constexpr bool crossesLoops<ShardRoute> = plainStruct<ShardRoute>;
template <> inline constexpr bool crossesLoops<DatabaseSeedInput> = plainStruct<DatabaseSeedInput>;
template <> inline constexpr bool crossesLoops<DurableTailAsk> = plainStruct<DurableTailAsk>;
template <> inline constexpr bool crossesLoops<DurableTailAnswer> = plainStruct<DurableTailAnswer>;
template <> inline constexpr bool crossesLoops<DurableTailTarget> = plainStruct<DurableTailTarget>;
template <> inline constexpr bool crossesLoops<DurableTailRound> = plainStruct<DurableTailRound>;
template <> inline constexpr bool crossesLoops<DurableTailRecords> = plainStruct<DurableTailRecords>;
template <> inline constexpr bool crossesLoops<DurableLog::Catalog> = plainStruct<DurableLog::Catalog>;
template <> inline constexpr bool crossesLoops<DurableLog::ObjectIdentity> = plainStruct<DurableLog::ObjectIdentity>;
template <> inline constexpr bool crossesLoops<DurableLog::ObjectReady> = plainStruct<DurableLog::ObjectReady>;
template <> inline constexpr bool crossesLoops<DurableLog::AppendResult> = plainStruct<DurableLog::AppendResult>;
template <> inline constexpr bool crossesLoops<DurableLog::PeerSink::Accepted> = plainStruct<DurableLog::PeerSink::Accepted>;
// Of the log it has the pointer alone: only the control loop reads and writes what it points to, and any thread may
// drop it.
template <> inline constexpr bool crossesLoops<DurableLog::SocketOpenAuthority> = plainStruct<DurableLog::SocketOpenAuthority>;

// What is on its way from one loop to the other. Whoever sends it adds a charge, which goes with the entry as one of its
// arguments and ends when that has been delivered or dropped, on either thread.
struct LoopLoad {
  std::atomic<uint64_t> calls = 0, bytes = 0;

  class Charge {
  public:
    Charge(uint64_t bytes, std::shared_ptr<LoopLoad> all, std::shared_ptr<LoopLoad> part = {})
        : bytes(bytes), loads{std::move(all), std::move(part)} {
      for (auto& load : loads) if (load) { ++load->calls; load->bytes += bytes; }
    }
    Charge(Charge&&) = default;
    ~Charge() { for (auto& load : loads) if (load) { --load->calls; load->bytes -= bytes; } }

  private:
    uint64_t bytes;
    std::array<std::shared_ptr<LoopLoad>, 2> loads;
  };
};
template <> inline constexpr bool crossesLoops<LoopLoad::Charge> = true;

// The durable log on an event loop of its own, and the control loop's end of it (docs/durable-log-loop.md). The port
// belongs to the control loop, its LogSide to the thread of the log. They share nothing but `Shared`; everything else
// goes through the two mailboxes, and neither loop ever waits for the other, except at the end for the thread.
class DurableLogPort final: private kj::TaskSet::ErrorHandler {
public:
  // What happened to one object since the node heard of it last.
  struct ObjectNews {
    DurableLog::ObjectIdentity object;
    std::set<uint32_t> deletedFacets;
    std::optional<std::string> reset;          // its process has ended the running object, with this code
    std::optional<uint64_t> alarmAtUnixMs;     // the alarm its database holds now (0: none)
    std::optional<bool> local;                 // whether its files on this machine are ready
  };
  // What the log reports to the node, each in a turn of the control loop.
  struct Events {
    // The log found the lease of `epoch` ended and has refused every record that waited under it.
    std::function<void(uint64_t epoch)> leaseEnded = [](uint64_t) {};
    // The log learned that another node owns the shard. Nothing of its epochs up to `through` is confirmed any more.
    std::function<void(const std::string& namespaceId, uint32_t shard, uint64_t through)> shardLost =
        [](const std::string&, uint32_t, uint64_t) {};
    // The log's records carry this epoch of the node from here on.
    std::function<void(uint64_t epoch)> epochWritten = [](uint64_t) {};
    // At most one of these waits for each object at one ownership of it. It may name a shard that has left since.
    std::function<void(const ObjectNews&)> objectChanged = [](const ObjectNews&) {};
    // The store's format marker is not the one that was accepted (guardRoot()).
    std::function<void()> rootChanged = []() {};
  };

  // Starts the thread. Of the hooks, which are called on the control loop, it takes the ones that reach other nodes and
  // the durable processes; the others belong to a log that a test builds alone.
  DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Timer& timer,
      const MemberTable& members, std::shared_ptr<NodeLease> lease, DurableLog::Hooks hooks);
  // From here on nothing is delivered in either direction. What is still sent is dropped with what it holds. Waits for
  // the thread, which ends without waiting for anything that only this one could do.
  ~DurableLogPort() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(DurableLogPort);

  // Called once, before start().
  void listen(Events newEvents) { events = std::move(newEvents); }

  // The store's format marker as the node accepted it. The log guards its manifests with a guard of its own.
  void guardRoot(ObjectResponse accepted);

  // Whether the node keeps a log at all.
  bool enabled() const { return logEnabled; }

  // Reads this node's own log and judges its files, before anything is served. The epoch is the one the node is
  // registered with.
  kj::Promise<void> start(uint64_t nodeEpoch);
  // Ends only when the log cannot go on, with the reason, and the node must then end too.
  kj::Promise<void> run() { return kj::mv(lost.promise); }
  // Ends the confirming: once the log runs this, it takes and confirms nothing. Then it puts what it holds into
  // segments until `sealUntilMs`, on the clock of monotonicTimeMs(), and flushes its files. False: it has not answered
  // FLUSH_LIMIT_MS after that, so nobody may rely on its having stopped. It goes on with it all the same. The ends of
  // processes that were told before come first: this is the one answer that the end of a node waits for.
  kj::Promise<bool> stop(double sealUntilMs);
  // A flush has no limit of its own. It is given as long as the drain gives the sealing and the release markers.
  static constexpr double FLUSH_LIMIT_MS = 10000;
  // The node has registered a newer epoch. The log learns of it in the order of what it is told: after the shards that
  // went with the epoch before, and before anything is asked under this one.
  void setNodeEpoch(uint64_t epoch);

  // The members changed (Membership::onMembers).
  void setMembers(const MemberTable& members) { table.set(members); }

  // The node has applied another state of the catalog. What is asked after this is judged by it.
  void setCatalog(DurableLog::Catalog applied) { catalog.set(std::move(applied)); }

  // The node learned at which epoch a shard is owned (DurableShards::onEpochLearned).
  void shardEpochLearned(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
      std::shared_ptr<const ObjectResponse> predecessor);

  // The node holds the shard no longer; `shardEpoch` is the epoch that ended (DurableLog::shardGone). Before anybody
  // else can see it, the log has to refuse already: by the lease, by its own fence or because it has stopped.
  void shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch, const std::string& reason,
      uint32_t droppedAlarms);

  // ---- As a peer (DurableLog) ----
  struct IncomingSession {
    std::string nodeId, instance, destinationEpoch;
    uint64_t nodeEpoch = 0, firstSeq = 0;
    bool persistent = false;  // every append is on this node's disk before it is answered
  };
  // Another node's log stream, for the calls below, which the log handles in the order they are made.
  struct IncomingStream {
    uint64_t number = 0;
    bool persistent = false;
    std::shared_ptr<LoopLoad> node;  // what is on its way to the log from this node
    bool gap = false;                // a piece was refused that the log has not heard of
  };
  kj::Promise<IncomingStream> openIncoming(IncomingSession session);
  kj::Promise<DurableLog::AppendResult> appendIncoming(IncomingStream& stream, std::string records, bool partial,
      uint32_t recordOffset);
  kj::Promise<void> trimIncoming(const IncomingStream& stream, uint64_t through);
  kj::Promise<void> dropIncoming(const IncomingStream& stream, std::vector<uint64_t> sequences);
  kj::Promise<DurableTailReply> answerTail(DurableTailAsk ask, std::string destinationEpoch);
  // What may be on its way from other nodes to the log. A peer does not send more bytes than this unanswered, apart from
  // the piece that reaches it. Past a limit an append is refused as full and comes again, a tail too, and a trim is left
  // to the next one. A drop is counted and never refused: a sender that opens a stream sends its drops first, so a node
  // that stays loaded would never take the stream again. It is 8 bytes for each record, and the sender's records that
  // it isolated bound how many there are.
  static constexpr uint64_t MAX_PEER_CALLS = 4096, MAX_PEER_CALLS_PER_NODE = 1024, MAX_PEER_BYTES_PER_NODE = 8u << 20;

  // ---- The objects ----
  // The answers come in the order of the questions, and what they say can change on their way. Whoever uses one compares
  // in that turn what only the node knows; everything else is judged by the log once more when the process opens the
  // files and at each record. A question that was asked before the node registered a newer epoch is refused.

  // Brings the object's files up to date (DurableLog::openObject). It promises nothing: reserveObject() does.
  kj::Promise<DurableLog::ObjectReady> openObject(DurableLog::ObjectIdentity object, uint64_t nodeEpoch,
      bool background = false, bool waitForRebuild = true);
  kj::Promise<void> waitForAlarmRebuild(DurableLog::ObjectIdentity object);
  struct LogSide;
  // One request's place in the registration of its object (DurableLog::ObjectHold). The log learns at the end of the
  // hold whether the request left, and until then takes it for one that may arrive. A hold whose answer nobody waits
  // for any more gives itself back.
  class ObjectHold {
  public:
    ObjectHold() = default;
    // In the turn in which the request is handed to whoever sends it, before that.
    void sent() { if (place) place.last<0>() = true; }
    // Proof that the request did not leave and never will.
    void neverSent() {
      if (place) place.last<0>() = false;
      finish();
    }
    // Ends the hold. One that was not sent() never left.
    void finish() { place.end(); }

  private:
    friend class DurableLogPort;
    explicit ObjectHold(LoopHandle<LogSide, bool> place): place(kj::mv(place)) {}
    LoopHandle<LogSide, bool> place;
  };
  struct ObjectReservation: DurableLog::ObjectReady { ObjectHold hold; };
  // The check and the registration of one request for this generation of a process (DurableLog::reserveObject).
  kj::Promise<ObjectReservation> reserveObject(DurableLog::ObjectIdentity object, uint64_t nodeEpoch,
      std::string processId, uint64_t generation, std::string definition);
  // Keeps the object with the process that serves one of its WebSockets, until it is dropped.
  kj::Own<void> holdConnection(DurableLog::ObjectIdentity object, std::string processId, uint64_t generation);
  // What a WAL frame may take (DurableLog::sqlWalFrameLimitBytes). It follows from the settings alone, so it is no
  // question.
  uint64_t sqlWalFrameLimitBytes(const RootStorageRef& storage) const {
    return DurableLog::sqlWalFrameLimitBytes(config, storage);
  }
  // A request to the object failed (DurableLog::objectFailed).
  void objectFailed(std::string namespaceId, std::string objectId, uint64_t shardEpoch, std::string kind, std::string reason);
  kj::Promise<std::optional<DurableLog::SocketOpenAuthority>> authorizeSocketOpen(DurableLog::ObjectIdentity object,
      uint64_t generation, uint64_t openId);
  // Asks the processes to close the objects of these namespaces, and answers which of them are closed everywhere.
  // While the catalog that was set before the question does not name them as active, nothing more is written there.
  kj::Promise<std::vector<std::string>> closeNamespaces(std::vector<std::string> namespaces);

  // ---- The seed of a database (DatabaseSeed) ----
  // Either answer says how far it is, as JSON.
  kj::Promise<std::string> startSeed(DatabaseSeedInput input, ShardRoute owner);
  kj::Promise<std::string> seedProgress(std::string namespaceId);

  // ---- The durable processes (DurableLog) ----
  // Told in the turn in which the process is started, before anything is asked about it.
  void channelOpened(const std::string& processId, uint64_t generation, kj::OwnFd nodeEnd);
  // The end of the process may be made known when this is answered, and not before.
  kj::Promise<void> processEnded(const std::string& processId);
  kj::Promise<void> drainChannel(const std::string& processId);

  // A heartbeat of the current epoch settled: confirmations that waited for it are judged again.
  void leaseSettled() { heartbeatSettled.raise(); }

  // For how long the log's loop has not turned while this one did, in steps of TURN_INTERVAL_MS, once that is a silence:
  // below SILENCE_FLOOR_MS it is 0. What stopped both, like a node that was paused, is no silence of the log.
  double silentMs() const { return silent >= SILENCE_FLOOR_MS ? silent : 0; }
  static constexpr uint32_t TURN_INTERVAL_MS = 100;
  // The least that counts as a silence. Both loops look every TURN_INTERVAL_MS by timers of their own, which drift
  // against each other, so a log that turns as usual now and then looks silent for one or two intervals. The log stands
  // still after max(confirmTimeoutMs, this), and the membership withholds a heartbeat after max(heartbeatIntervalMs,
  // this), because it reads silentMs().
  static constexpr uint32_t SILENCE_FLOOR_MS = 1000;

  // ---- The node's state (DurableLog::json, DurableLog::memoryJson) ----
  // Where the log has no answer within STATE_LIMIT_MS, the section says so and for how long the log has been silent.
  static constexpr uint32_t STATE_LIMIT_MS = 1000;
  kj::Promise<std::string> stateJson(std::string alarms);
  kj::Promise<std::string> memoryJson(size_t reportedAlarms, size_t scheduledAlarms);

private:
  friend struct DurableLogChannelTest;
  using ObjectKey = std::tuple<std::string, std::string, uint64_t, uint64_t>;  // namespace, object, data and shard epoch
  // What both threads use.
  struct Shared {
    const std::shared_ptr<LoopMailbox<DurableLogPort>> toControl = std::make_shared<LoopMailbox<DurableLogPort>>();
    const std::shared_ptr<LoopMailbox<LogSide>> toLog = std::make_shared<LoopMailbox<LogSide>>();
    // What the node has not heard yet. A later word about an object replaces an earlier one that waits.
    std::mutex newsMutex;
    std::map<ObjectKey, ObjectNews> news;
    LoopLines lines;
    LoopSignal<DurableLogPort> linesAdded{toControl, [](DurableLogPort& port) { port.shared.lines.write(); }};
    const std::shared_ptr<LoopLoad> recordsToPeers = std::make_shared<LoopLoad>();
    std::atomic<uint64_t> turns = 0;  // counted up by the log's loop, at least every TURN_INTERVAL_MS
  };
  // What the thread is started with.
  struct Start {
    DurableLog::Settings settings;
    ObjectStoreConfig store;
    MemberTable members;
    std::shared_ptr<NodeLease> lease;
    bool opensStreams, connectsTails, closesObjects;  // the hooks that the node has
  };
  // The thread of the log, from its first to its last turn.
  static void runLog(Shared& shared, Start start);
  void taskFailed(kj::Exception&& error) override;

  // What the log gets of the control loop's, by the number that it has there.
  struct OpenedSink {
    bool persistent, multipart;
    LoopHandle<DurableLogPort> sink;
  };
  struct OpenedTail {
    DurableTailTarget target;
    uint64_t generation = 0;
    LoopHandle<DurableLogPort> connection;  // none: the node knows no such peer
  };
  // What the control loop gets with a page (DurableTailReply).
  struct AnsweredTail {
    DurableTailRecords page;
    LoopHandle<LogSide> staging, outbound;
  };
  kj::Promise<OpenedSink> openSink(std::string node, uint64_t ownerEpoch, uint64_t firstSeq);
  kj::Promise<OpenedTail> openTail(DurableTailTarget target, DurableTailRound round);
  kj::Promise<void> watchTurns();
  // Whether the node may send the log one more call now.
  bool hasRoom(const LoopLoad& node) const {
    return callsFromPeers->calls < MAX_PEER_CALLS && node.calls < MAX_PEER_CALLS_PER_NODE &&
        node.bytes < MAX_PEER_BYTES_PER_NODE;
  }
  // Asks about an object. While the log stands still nobody waits longer than a write waits for its confirmation, and
  // nothing more is asked: the request is refused and has not run.
  template <typename Answer, typename Func, typename... Args>
  kj::Promise<Answer> askAboutObject(Func func, Args... args);
  template <typename Func, typename... Args>
  kj::Promise<std::string> askForState(Func func, Args... args);

  const std::string nodeId;
  const DurableLogConfig config;
  const bool logEnabled;
  kj::Timer& timer;
  DurableLog::Hooks hooks;
  Events events;
  Shared shared;
  const std::shared_ptr<LoopLoad> callsFromPeers = std::make_shared<LoopLoad>();
  std::map<std::string, std::weak_ptr<LoopLoad>> peerLoads;  // by node, while it has a stream here
  // What the log holds of the control loop's. A call that is under way keeps its own reference.
  uint64_t lastOpened = 0, lastConnectionHold = 0;
  std::map<uint64_t, std::shared_ptr<kj::Own<DurableLog::PeerSink>>> sinks;
  std::map<uint64_t, std::shared_ptr<DurableTailConnection>> tails;
  // Why the log cannot go on.
  kj::PromiseFulfillerPair<void> lost = kj::newPromiseAndFulfiller<void>();
  LoopSignal<LogSide> heartbeatSettled;
  LoopValue<LogSide, MemberTable> table;
  LoopValue<LogSide, DurableLog::Catalog> catalog;
  double silent = 0;
  double standsStillAfterMs() const { return std::max<double>(config.confirmTimeoutMs, SILENCE_FLOOR_MS); }
  kj::PromiseFulfillerPair<void> standing = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> standsStill = standing.promise.fork();  // done once the log has been silent for too long
  LoopEnd<DurableLogPort> end;
  kj::Promise<void> watching;
  std::thread thread;
};

// The log's side: the log, what it needs of its own loop, and what the control loop holds of it.
struct DurableLogPort::LogSide final: private kj::TaskSet::ErrorHandler {
  LogSide(Start start, Shared& shared, kj::AsyncIoContext& io);

  // Ends when the mailbox was closed. Fails when the log cannot go on.
  kj::Promise<void> run();

  kj::Promise<void> countTurns();
  kj::Promise<void> start(uint64_t nodeEpoch);
  kj::Promise<void> stop(double sealUntilMs);
  kj::Promise<void> processEnded(const std::string& processId);
  kj::Promise<AnsweredTail> answerTail(DurableTailAsk ask, std::string destinationEpoch);
  // While the fixture holds answers back (DurableLog::waitForPeerAckGateForTest).
  kj::Promise<DurableLog::AppendResult> holdAckForTest(uint64_t stream, DurableLog::AppendResult result, bool holdsRecord);

  const std::string nodeId;
  Shared& shared;
  kj::Timer& timer;
  // What the control loop holds, by the number that it has there. The log goes before them, and then they end without it.
  uint64_t lastObjectHold = 0, lastReservation = 0;
  std::map<uint64_t, DurableLog::ObjectHold> objectHolds;
  std::map<uint64_t, kj::Own<void>> connectionHolds;   // numbered by the control loop
  std::map<uint64_t, kj::Own<void>> tailReservations;  // for tail pages from the disk (DurableTailReply)
  DurableLog log;
  DatabaseSeed seeds;
  // What the commands started.
  kj::TaskSet commands;
  kj::PromiseFulfillerPair<void> started = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> failed = kj::newPromiseAndFulfiller<void>();
  // The processes whose last words are being read, and the stop that waits for them.
  uint32_t ending = 0;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> allEnded;
  kj::Maybe<kj::ForkedPromise<void>> stopping;
  struct HeldAcks {
    kj::ForkedPromise<void> last = nullptr;
    std::shared_ptr<size_t> pending = std::make_shared<size_t>(0);
  };
  std::map<uint64_t, HeldAcks> heldAcksForTest;  // by stream
  LoopEnd<LogSide> end;

private:
  class Sink;
  LoopHandle<LogSide> keepReservation(kj::Own<void> reservation);
  DurableLog::Hooks asking(const Start& start);
  // Changes what the node will hear of the object next.
  template <typename Change>
  void tell(const DurableLog::ObjectIdentity& object, Change change);
  void taskFailed(kj::Exception&& error) override;
};

template <> inline constexpr bool crossesLoops<DurableLogPort::IncomingSession> = plainStruct<DurableLogPort::IncomingSession>;
// The others have a handle.
template <> inline constexpr bool crossesLoops<DurableLogPort::OpenedSink> = true;
template <> inline constexpr bool crossesLoops<DurableLogPort::OpenedTail> = crossesLoops<DurableTailTarget>;
template <> inline constexpr bool crossesLoops<DurableLogPort::AnsweredTail> = crossesLoops<DurableTailRecords>;
template <> inline constexpr bool crossesLoops<DurableLogPort::ObjectReservation> = crossesLoops<DurableLog::ObjectReady>;

}  // namespace coworkerd
