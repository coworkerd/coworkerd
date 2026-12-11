#pragma once

#include "database-seed.h"
#include "durable-log.h"
#include "durable-tail-rpc.h"
#include "loop-mailbox.h"

#include <map>
#include <optional>
#include <set>
#include <tuple>

namespace coworkerd {

// The control loop's end of the durable log (docs/durable-log-loop.md). The log will run on an event loop of its own.
// Until then both ends run on the control loop, but whatever passes here is already handled in a later turn: neither
// side may rely on an effect or an answer at once.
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

  DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Network& network, kj::Timer& timer,
      kj::LowLevelAsyncIoProvider& lowLevel, const MembershipView& membership, std::shared_ptr<NodeLease> lease,
      DurableLog::Hooks hooks);
  // From here on nothing is delivered in either direction. What is still sent is dropped with what it holds.
  ~DurableLogPort() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(DurableLogPort);

  // Called once, before start().
  void listen(Events newEvents) { events = std::move(newEvents); }

  // The store's format marker as the node accepted it. The log guards its manifests with a guard of its own.
  void guardRoot(ObjectResponse accepted);

  // What is not yet behind this boundary.
  DurableLog& log() { return durableLog; }
  // Whether the node keeps a log at all. It follows from the settings.
  bool enabled() const { return durableLog.enabled(); }

  // Reads this node's own log and judges its files, before anything is served. The epoch is the one the node is
  // registered with.
  kj::Promise<void> start(uint64_t nodeEpoch);
  // The log's own tasks. Ends only when the log cannot go on, and the node must then end too.
  kj::Promise<void> run();
  // Ends the confirming: once the log runs this, it takes and confirms nothing. Then it puts what it holds into
  // segments until `sealUntilMs`, on the clock of monotonicTimeMs(), and flushes its files. False: it has not answered
  // FLUSH_LIMIT_MS after that, so nobody may rely on its having stopped. It goes on with it all the same.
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
  // Another node's log stream: its number, for the calls below, which the log handles in the order they are made.
  kj::Promise<uint64_t> openIncoming(IncomingSession session);
  kj::Promise<DurableLog::AppendResult> appendIncoming(uint64_t stream, bool persistent, std::string records,
      bool partial, uint32_t recordOffset);
  kj::Promise<void> trimIncoming(uint64_t stream, bool persistent, uint64_t through);
  kj::Promise<void> dropIncoming(uint64_t stream, bool persistent, std::vector<uint64_t> sequences);
  kj::Promise<DurableTailReply> answerTail(DurableTailAsk ask, std::string destinationEpoch);

  // ---- The objects ----
  // The answers come in the order of the questions, and what they say can change on their way. Whoever uses one compares
  // in that turn what only the node knows; everything else is judged by the log once more when the process opens the
  // files and at each record. A question that was asked before the node registered a newer epoch is refused.

  // Brings the object's files up to date (DurableLog::openObject). It promises nothing: reserveObject() does.
  kj::Promise<DurableLog::ObjectReady> openObject(DurableLog::ObjectIdentity object, uint64_t nodeEpoch,
      bool background = false, bool waitForRebuild = true);
  kj::Promise<void> waitForAlarmRebuild(DurableLog::ObjectIdentity object);
  // One request's place in the registration of its object (DurableLog::ObjectHold). The log learns at the end of the
  // hold whether the request left, and until then takes it for one that may arrive. A hold whose answer nobody waits
  // for any more gives itself back.
  class ObjectHold {
  public:
    ObjectHold() = default;
    // In the turn in which the request is handed to whoever sends it, before that.
    void sent() { if (place.get() != nullptr) *left = true; }
    // Proof that the request did not leave and never will.
    void neverSent() {
      if (place.get() != nullptr) *left = false;
      finish();
    }
    // Ends the hold. One that was not sent() never left.
    void finish() { place = nullptr; }

  private:
    friend class DurableLogPort;
    struct Place {
      ~Place() { if (left) hold.sent(); }
      DurableLog::ObjectHold hold;
      bool left = false;
    };
    ObjectHold(std::shared_ptr<LoopMailbox> toLog, DurableLog::ObjectHold hold);
    bool* left = nullptr;  // in the place: written here, and read by the log after the place was given back
    kj::Own<RemoteObject<Place>> place;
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

  // ---- The node's state (DurableLog::json, DurableLog::memoryJson) ----
  kj::Promise<std::string> stateJson(std::string alarms);
  kj::Promise<std::string> memoryJson(size_t reportedAlarms, size_t scheduledAlarms);

private:
  friend struct DurableLogChannelTest;
  void taskFailed(kj::Exception&& error) override;
  // The log's questions to the node, each answered from a turn of the control loop.
  DurableLog::Hooks asked(DurableLog::Hooks hooks);
  // On the log's side: an answer to an append while the fixture holds answers back (DurableLog::waitForPeerAckGateForTest).
  kj::Promise<DurableLog::AppendResult> holdAckForTest(uint64_t stream, DurableLog::AppendResult result, bool holdsRecord);
  // On the log's side: what the node will hear of the object next. A later word replaces an earlier one that waits.
  ObjectNews& newsOf(const DurableLog::ObjectIdentity& object);

  const std::string nodeId;
  const DurableLogConfig config;
  kj::Timer& timer;
  std::shared_ptr<LoopMailbox> toControl, toLog;
  Events events;
  // By namespace, object, data epoch and shard epoch.
  std::map<std::tuple<std::string, std::string, uint64_t, uint64_t>, ObjectNews> news;
  DurableLog durableLog;
  DatabaseSeed seeds;
  struct HeldAcks {
    kj::ForkedPromise<void> last = nullptr;
    std::shared_ptr<size_t> pending = std::make_shared<size_t>(0);
  };
  std::map<uint64_t, HeldAcks> heldAcksForTest;  // by stream
  // What the commands started on the log's side.
  kj::TaskSet commands;
  kj::Maybe<kj::ForkedPromise<void>> stopping;
  MailboxSignal heartbeatSettled;
  MailboxValue<MemberTable> table;
  MailboxValue<DurableLog::Catalog> catalog;
  // Why the log cannot go on.
  kj::PromiseFulfillerPair<void> failed = kj::newPromiseAndFulfiller<void>();
};

}  // namespace coworkerd
