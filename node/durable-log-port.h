#pragma once

#include "data/data-hooks.h"
#include "data/object-activation.h"
#include "data/owner-transfer.h"
#include "durable-log.h"
#include "durable-log-peers.h"
#include "loop-lines.h"
#include "loop-mailbox.h"

#include <algorithm>
#include <atomic>
#include <map>
#include <optional>
#include <set>
#include <thread>
#include <tuple>

namespace coworkerd {
namespace catalog { struct NamespaceOwner; }

// What a struct of these holds is a value, or nobody changes it any more.
template <> inline constexpr bool crossesLoops<ObjectResponse> = plainStruct<ObjectResponse>;
template <> inline constexpr bool crossesLoops<MemberTable> = plainStruct<MemberTable>;
template <> inline constexpr bool crossesLoops<data::SessionStart> = plainStruct<data::SessionStart>;
template <> inline constexpr bool crossesLoops<data::SessionEvent> = plainStruct<data::SessionEvent>;
template <> inline constexpr bool crossesLoops<data::PeerTable> = plainStruct<data::PeerTable>;
template <> inline constexpr bool crossesLoops<DurableLog::Catalog> = plainStruct<DurableLog::Catalog>;
template <> inline constexpr bool crossesLoops<DurableLog::ObjectIdentity> = plainStruct<DurableLog::ObjectIdentity>;
template <> inline constexpr bool crossesLoops<DurableLog::ObjectReady> = plainStruct<DurableLog::ObjectReady>;
// Of the log it has the pointer alone: only the control loop reads and writes what it points to, and any thread may
// drop it.
template <> inline constexpr bool crossesLoops<DurableLog::SocketOpenAuthority> = plainStruct<DurableLog::SocketOpenAuthority>;

// What a handshake with a peer carries.
template <> inline constexpr bool crossesLoops<PeerAuth::ConnectChallenge> = plainStruct<PeerAuth::ConnectChallenge>;
template <> inline constexpr bool crossesLoops<SignedPeerConnect> = plainStruct<SignedPeerConnect>;
template <> inline constexpr bool crossesLoops<PeerConnectVerdict> = plainStruct<PeerConnectVerdict>;

// The sessions of a node's log with its peers, on the log's loop (DurableLogPeers). Without `auth` the log has none.
struct DurableLogPeerSessions {
  // The cluster key. The control loop signs and judges the handshakes; the log's loop reads only the signing
  // generation (PeerAuth::signingGenerationAtomic). It outlives the port.
  PeerAuth* auth = nullptr;
  PeerCapabilities capabilities = 0;  // what this node offers a peer
  std::shared_ptr<InvocationSocketBudget> sockets;  // the sessions' descriptors are counted here
};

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
    // An O2 drain could not keep the open. Release only live relays
    // attached to that exact object, term and process generation.
    std::function<void(const DurableLog::ObjectIdentity&, const std::string&, uint64_t)> retireSockets =
        [](const auto&, const auto&, uint64_t) {};
    // A refused facet needs a fresh home, including any parked sockets.
    std::function<void(const DurableLog::ObjectIdentity&)> resetHome = [](const auto&) {};
    // The store's format marker is not the one that was accepted (guardRoot()).
    std::function<void()> rootChanged = []() {};
  };

  using PeerSessions = DurableLogPeerSessions;
  // Starts the log thread with the initial member table and peer credentials.
  DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Timer& timer,
      const MemberTable& members, std::shared_ptr<NodeLease> lease, PeerSessions peers = {});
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
  // registered with. Then the log takes the sessions that peers open to it, which `router` hands it
  // (PEER_PURPOSE_DURABLE_LOG) until the port ends.
  kj::Promise<void> start(uint64_t nodeEpoch, std::shared_ptr<PeerPurposeRouter> router = {});
  // Ends only when the log cannot go on, with the reason, and the node must then end too.
  kj::Promise<void> run() { return kj::mv(lost.promise); }
  // Process ends queued before stop must complete first. Allow the remaining
  // drain time plus FLUSH_LIMIT_MS for the reply. A timeout leaves the stop
  // running and cannot authorize release of a shard.
  kj::Promise<bool> stop(double drainUntilMs);
  static constexpr double FLUSH_LIMIT_MS = 10000;
  // The node has registered a newer epoch. The log learns of it in the order of what it is told: after the shards that
  // went with the epoch before, and before anything is asked under this one.
  void setNodeEpoch(uint64_t epoch);

  // The members changed (Membership::onMembers).
  void setMembers(const MemberTable& members) {
    table.set({members, registrations.update(members)});
    if (dataControl) dataControl->peers.membersChanged();
    refreshDataPeers();
  }

  // The node has applied another state of the catalog. What is asked after this is judged by it.
  void setCatalog(DurableLog::Catalog applied) { catalog.set(std::move(applied)); }

  // The node holds the shard no longer; `shardEpoch` is the epoch that ended (DurableLog::shardGone). Before anybody
  // else can see it, the log has to refuse already: by the lease, by its own fence or because it has stopped.
  void shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch, const std::string& reason,
      uint32_t droppedAlarms);

  // ---- As a peer ----
  // The sessions that peers open to this node's log, and the ones it opens to them, are on the log's loop
  // (DurableLogPeers). The control loop signs and judges their handshakes.

  std::optional<data::PeerIdentity> dataPeer(const std::string& node) const;
  void refreshDataPeers();

  // Resolve a local slot once at socket admission. The socket retains
  // the resulting deletion identity across parking and writer turnover.
  uint32_t socketFacetDatabase(const DurableLog::ObjectIdentity&, uint64_t nodeEpoch,
      const std::string& process, uint64_t generation, uint32_t slot) const;

  // ---- The objects ----
  // The answers come in the order of the questions, and what they say can change on their way. Whoever uses one compares
  // in that turn what only the node knows; everything else is judged by the log once more when the process opens the
  // files and at each record. A question that was asked before the node registered a newer epoch is refused.

  // Check the registered root and its current grant. Only reserveObject() can install a writer.
  // Return the verified namespace to a local caller that had no peer
  // selection. Its request owns the output for the life of the promise.
  kj::Promise<DurableLog::ObjectReady> openObject(DurableLog::ObjectIdentity object, uint64_t nodeEpoch,
      catalog::NamespaceOwner* selected = nullptr);
  kj::Promise<std::shared_ptr<const data::ReplayReply>> stageDatabase(
      std::shared_ptr<const data::ReplayJob>);
  kj::Promise<std::shared_ptr<const data::OwnerFileReply>> ownerFiles(std::shared_ptr<const data::OwnerFileJob>);
  kj::Promise<std::shared_ptr<const data::OwnerIndexReply>> ownerIndex(std::shared_ptr<const data::OwnerIndexJob>);
  kj::Promise<data::DepartureInventory> departureInventory(data::Member);
  kj::Promise<void> reclaimOwners(data::Member, std::string);
  kj::Promise<void> departPartner(data::Member, data::PartnerDeparture);
  kj::Promise<data::TransferReply> transfer(std::shared_ptr<const data::OwnerTransfer>);
  kj::Promise<data::FinishReply> finishPage(std::shared_ptr<const data::FinishTransfer>);
  kj::Promise<data::PartnerPage> finishLocal(data::LocalFinish);
  kj::Promise<void> notifyOwner(data::Member local, data::Member owner, std::optional<uint64_t> restartBy);
  kj::Promise<void> waitForAlarmRebuild(DurableLog::ObjectIdentity object);
  struct LogSide;
  // One request's place in the registration of its object (DurableLog::ObjectHold). The log learns at the end of the
  // hold whether the request left, and until then takes it for one that may arrive. A hold whose answer nobody waits
  // for any more gives itself back.
  class ObjectHold {
  public:
    ObjectHold() = default;
    bool activated() const { return bool(claim); }
    // In the turn in which the request is handed to whoever sends it, before that.
    void sent() { if (place) place.last<0>() = true; }
    // Proof that the request did not leave and never will.
    void neverSent() {
      if (place) place.last<0>() = false;
      finish();
    }
    // Ends the hold. One that was not sent() never left.
    void finish() {
      claim.finish();
      place.end();
    }

  private:
    friend class DurableLogPort;
    explicit ObjectHold(LoopHandle<LogSide, bool> place): place(kj::mv(place)) {}
    // A published writer already dispatched an event. It needs only
    // occupancy until the same terminal proof as an ordinary LOG hold.
    explicit ObjectHold(data::ObjectActivation::Claim claim): claim(std::move(claim)) {}
    LoopHandle<LogSide, bool> place;
    data::ObjectActivation::Claim claim;
  };
  struct ObjectReservation: DurableLog::ObjectReady {
    ObjectHold hold;
    bool needsRoot = false;
  };
  // Same-turn admission on a verified, already attached root. Failure
  // means ask LOG through reserveObject(), never assume authority.
  ObjectHold claimActiveRoot(const DurableLog::ObjectIdentity&, uint64_t nodeEpoch,
      const std::string& processId, uint64_t generation, const std::string& definition,
      const catalog::NamespaceOwner& selected);
  // Reserve one request against the registered writer for this generation.
  kj::Promise<ObjectReservation> reserveObject(DurableLog::ObjectIdentity object, uint64_t nodeEpoch,
      std::string processId, uint64_t generation, std::string definition);
  // A relay can outlive its term. The common path checks the pin in
  // this turn. Only a switch needs to join the barrier and reinstall.
  bool socketFrameCurrent(const DurableLog::ObjectIdentity&, const std::string& process, uint64_t generation,
      uint64_t verifiedTerm) const;
  kj::Promise<uint64_t> resumeSocket(DurableLog::ObjectIdentity, std::string process, uint64_t generation,
      std::string definition);
  // Keeps the object with the process that serves one of its WebSockets, until it is dropped.
  kj::Own<void> holdConnection(DurableLog::ObjectIdentity object, std::string processId, uint64_t generation);
  // SQLite must reject a transaction too large for its journal before commit.
  uint64_t sqlWalFrameLimitBytes(const RootStorageRef& storage) const;
  // A request to the object failed (DurableLog::objectFailed).
  void objectFailed(std::string namespaceId, std::string objectId, uint64_t shardEpoch, std::string kind, std::string reason);
  kj::Promise<std::optional<DurableLog::SocketOpenAuthority>> authorizeSocketOpen(DurableLog::ObjectIdentity object,
      uint64_t generation, uint64_t openId);
  // Asks the processes to close the objects of these namespaces, and answers which of them are closed everywhere.
  // While the catalog that was set before the question does not name them as active, nothing more is written there.
  kj::Promise<std::vector<std::string>> closeNamespaces(std::vector<std::string> namespaces);

  // ---- The durable processes ----
  // The end of the process may be made known when this is answered, and not before.
  kj::Promise<void> processEnded(const std::string& processId);
  kj::Promise<void> drainChannel(const std::string& processId);
  // Set once by the data entry point before launching a process.
  void useWriterChannels();
  bool writerCurrent(const std::string& processId, uint64_t generation) const;
  bool writerLost(const std::string& processId, uint64_t generation) const;
  void writerStarted(std::string channel, uint64_t generation, uint32_t pid, kj::OwnFd nodeEnd);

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
  friend class data::NodeFinishReceiver;
  friend class data::NodeGrant;
  friend struct data::NodeControl;
  friend struct data::OpenedShard;
  kj::Promise<void> settleFencedWriters(data::SessionStart, std::shared_ptr<const data::TermRecord>);
  kj::Promise<void> installWriter(std::shared_ptr<const data::WriterOpening>);
  kj::Promise<void> writerAttached(std::shared_ptr<const data::WriterOpening>);
  kj::Promise<void> quiesceWriters(std::shared_ptr<const data::TermRecord>, std::string partner = {});
  kj::Promise<void> answerWaiting(std::shared_ptr<const data::TermRecord>);
  kj::Promise<uint64_t> drainWriter(std::shared_ptr<const data::WriterOpening>, bool continuing = false);
  kj::Promise<std::shared_ptr<const data::CarriedDatabase>> carriedDatabase(data::Database, data::Term home,
      std::optional<std::string> channel = {});
  void closePreserved(std::shared_ptr<const data::TermRecord>);
  void forgetWriter(std::shared_ptr<const data::WriterOpening>);
  friend void data::bindDataHooks(DurableShards&, DurableLogPort&, AlarmSchedule&, data::DataHooks);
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
    // The sessions that peers open to the log, from the loop that accepted them (PeerPurposeRouter).
    const std::shared_ptr<PeerSocketInbox> peerInbox =
        std::make_shared<PeerSocketInbox>(DurableLogPeers::WAITING_SESSIONS);
    std::atomic<uint64_t> turns = 0;  // counted up by the log's loop, at least every TURN_INTERVAL_MS
  };
  // What the thread is started with.
  struct Start {
    DurableLog::Settings settings;
    ObjectStoreConfig store;
    data::PeerTable table;
    std::shared_ptr<NodeLease> lease;
    PeerSessions peers;
  };
  // The thread of the log, from its first to its last turn.
  static void runLog(Shared& shared, Start start);
  void taskFailed(kj::Exception&& error) override;

  kj::Promise<void> watchTurns();
  // The control loop's part of the handshakes of the log's sessions (DurableLogPeers::Control).
  struct PeerVerdict {
    PeerConnectVerdict verdict;
    // The session's fence: its end gives the fence back. None: no key signed the session.
    LoopHandle<DurableLogPort> fence;
  };
  kj::Promise<SignedPeerConnect> signPeer(std::string target, PeerCapabilities capabilities);
  kj::Promise<PeerCapabilities> verifyPeer(SignedPeerConnect signedConnect,
      std::vector<std::pair<std::string, std::string>> responseHeaders);
  PeerVerdict authorizePeer(std::vector<std::pair<std::string, std::string>> headers);
  // Ends when the key of fence `number` has left the key file for windowMs (PeerAuth::retired). Never, for a fence that
  // was given back.
  kj::Promise<void> waitPeerRetired(uint64_t number);
  // Asks about an object. While the log stands still nobody waits longer than a write waits for its confirmation, and
  // nothing more is asked: the request is refused and has not run.
  template <typename Answer, typename Func, typename... Args>
  kj::Promise<Answer> askAboutObject(Func func, Args... args);
  template <typename Func, typename... Args>
  kj::Promise<std::string> askForState(Func func, Args... args);

  const std::string nodeId;
  const DurableLogConfig config;
  const bool logEnabled;
  const std::shared_ptr<NodeLease> dataLease;
  std::shared_ptr<data::NodeControl> dataControl;
  bool writerChannels = false;
  bool stoppedForAdmission = false;
  uint64_t activationClaims = 0, writerReservations = 0;
  bool started = false;
  kj::Timer& timer;
  Events events;
  Shared shared;
  const PeerSessions peerSessions;
  const kj::HttpHeaderTable peerHeaders;
  kj::Maybe<DirectPeerAuthClient> peerSigning;  // with peerSessions.auth
  // The fences of the sessions that peers opened to the log, by the number that the log's loop has: the retirement of
  // the key that signed it, registered before the session was accepted.
  struct PeerFence {
    std::string keyTag;
    kj::ForkedPromise<void> retired;
  };
  uint64_t lastFence = 0;
  std::map<uint64_t, PeerFence> fences;
  std::shared_ptr<PeerPurposeRouter> router;  // where the log is the owner of PEER_PURPOSE_DURABLE_LOG
  uint64_t lastConnectionHold = 0;
  // Why the log cannot go on.
  kj::PromiseFulfillerPair<void> lost = kj::newPromiseAndFulfiller<void>();
  LoopSignal<LogSide> heartbeatSettled;
  data::PeerRegistrations registrations;
  LoopValue<LogSide, data::PeerTable> table;
  LoopValue<LogSide, DurableLog::Catalog> catalog;
  double silent = 0;
  double standsStillAfterMs() const { return std::max<double>(config.confirmTimeoutMs, SILENCE_FLOOR_MS); }
  kj::PromiseFulfillerPair<void> standing = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> standsStill = standing.promise.fork();  // done once the log has been silent for too long
  LoopEnd<DurableLogPort> end;
  kj::Promise<void> watching;
  kj::TaskSet servingOpens{*this};
  kj::TaskSet renewals{*this};  // of a partner's grants, which they borrow from dataControl
  std::thread thread;
  kj::Promise<void> contactDataPeer(data::Member local, std::string id);
  std::map<std::string, kj::Promise<void>> contacting;
};

// The log's side: the log, what it needs of its own loop, and what the control loop holds of it.
struct DurableLogPort::LogSide final: private kj::TaskSet::ErrorHandler {
  LogSide(Start start, Shared& shared, kj::AsyncIoContext& io);
  // The sessions that peers opened end before the log does: they call it.
  ~LogSide() noexcept(false);

  // Ends when the mailbox was closed. Fails when the log cannot go on.
  kj::Promise<void> run();

  kj::Promise<void> countTurns();
  kj::Promise<void> start(uint64_t nodeEpoch, std::optional<data::SessionStart> data);
  kj::Promise<void> rotate(uint64_t epoch, bool checked);
  // At startup, and again at each later registration of the same daemon.
  kj::Promise<bool> restoreOwners(data::SessionStart start, bool again);
  kj::Promise<bool> endWriters(std::function<bool()> current);
  void bindSessions(data::SessionStart start);
  kj::Promise<void> stop();
  kj::Promise<void> processEnded(const std::string& processId);

  const std::string nodeId;
  Shared& shared;
  kj::Timer& timer;
  // What the control loop holds, by the number that it has there. The log goes before them, and then they end without it.
  uint64_t lastObjectHold = 0;
  std::map<uint64_t, kj::Own<void>> connectionHolds;   // numbered by the control loop
  // The sessions with the peers, with the control loop's part of their handshakes. The log uses them, and they use
  // the log: they are made before it with a reference that they use only later, and they end after it.
  class PeerControl;
  kj::Own<PeerControl> peerControl;
  kj::Own<DurableLogPeers> peers;  // none: the node has no PeerSessions
  DurableLog log;
  data::SessionStart dataStart{};
  std::unique_ptr<data::NodeSessions> dataSessions;
  v1::rpc::PeerServer::Client inbound(std::shared_ptr<const data::PeerRegistrations::View>,
      std::weak_ptr<const uint8_t>, std::function<void()>);
  std::unique_ptr<data::LocalPartner> localPartner;
  std::shared_ptr<data::WriterHost> writers;
  data::WriterHost& writerHost();
  void namespaceDeleted(std::string id);
  kj::Promise<void> releaseDeleted(std::string id);
  std::set<std::string> releasing;
  ObjectReservation reserveWriter(const DurableLog::ObjectIdentity&, const std::string&, uint64_t, std::string);
  data::LocalPartner& partner();
  kj::Promise<void> checkPartner(data::PartnerAuthority);
  kj::Promise<data::PartnerRegistration> partnerRegistration(data::SessionStart, std::string);
  kj::Promise<void> partnerClock();
  uint64_t requestedEpoch = 0;
  bool dataBound = false;
  kj::PromiseFulfillerPair<void> started = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> failed = kj::newPromiseAndFulfiller<void>();
  // The processes whose last words are being read, and the stop that waits for them.
  uint32_t ending = 0;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> allEnded;
  kj::Maybe<kj::ForkedPromise<void>> stopping;
  // May hold the last branch of a reaped process. Cancel while the
  // counter and stop waiter above are still alive.
  kj::TaskSet commands;
  LoopEnd<LogSide> end;

private:
  DurableLog::Hooks asking();
  // Changes what the node will hear of the object next.
  template <typename Change>
  void tell(const DurableLog::ObjectIdentity& object, Change change);
  void taskFailed(kj::Exception&& error) override;
};

// These have a handle.
template <> inline constexpr bool crossesLoops<DurableLogPort::PeerVerdict> = crossesLoops<PeerConnectVerdict>;
template <> inline constexpr bool crossesLoops<DurableLogPort::ObjectReservation> = crossesLoops<DurableLog::ObjectReady>;

}  // namespace coworkerd
