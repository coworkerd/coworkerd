#pragma once

#include "durable-log.h"
#include "data/control-peers.h"
#include "peer-liveness.h"
#include "peer-purpose-router.h"
#include "peer-session-pool.h"
#include "recovery-gate.h"
#include "rpc-clock.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/refcount.h>

#include <array>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace coworkerd {

class MemoryContainers;
namespace data { class NodeSessions; }

// How a node answers a peer's CONNECT to its log, as the control loop judged it (PeerAuth::verify).
struct PeerConnectVerdict {
  uint16_t status = 401;  // 200: accepted; 401: not signed with the cluster key; 409: another protocol revision
  bool authenticated = false;  // signed with a key (none are configured otherwise)
  PeerCapabilities capabilities = 0;
  std::vector<std::pair<std::string, std::string>> responseHeaders;
};

// The durable log's sessions with its peers, on the log's own loop (docs/durable-log-loop.md, section 3.5): the streams
// of this node's records to its peers, the tails it reads of previous owners' logs, and the sessions that peers open
// to this node's log for the same. A confirmation with peers needs no other loop. Only a handshake does: the cluster
// key belongs to the control loop, which signs and judges for the log (Control). Everything here is made, used and
// destroyed on the log's loop.
class DurableLogPeers final: private kj::TaskSet::ErrorHandler {
public:
  // What the control loop does for the log. The signing generation is read without it.
  class Control: public PeerAuthClient {
  public:
    struct Authorized {
      PeerConnectVerdict verdict;
      // Ends when the key that signed the session has left the key file for windowMs (PeerAuth::retired): the session
      // ends then. Never, for a session that no key signed.
      kj::Promise<void> retired = kj::NEVER_DONE;
    };
    virtual kj::Promise<Authorized> authorize(std::vector<std::pair<std::string, std::string>> headers) = 0;
    // Capture the registrations at CONNECT. A session has no authority
    // until CONTROL has verified its signature and admitted its sender.
    virtual kj::Maybe<v1::rpc::PeerServer::Client> dataService(
        std::shared_ptr<const data::PeerRegistrations::View>, std::weak_ptr<const uint8_t>,
        std::function<void()>) { return kj::none; }
  };
  struct Config {
    std::string nodeId, instance;
    uint32_t timeoutMs = 2000;  // for a dial (peerTimeoutMs)
    PeerCapabilities capabilities = 0;
    std::shared_ptr<InvocationSocketBudget> sockets;  // none: not counted (tests)
  };
  DurableLogPeers(Config config, DurableLog& log, Control& control, kj::AsyncIoContext& io);
  ~DurableLogPeers() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(DurableLogPeers);

  // One binding per registered epoch, destroyed before this transport.
  std::unique_ptr<data::NodeSessions> dataSessions(data::SessionStart start,
      std::function<void(data::SessionEvent)> observe);

  void membersChanging(data::PeerRegistrations::View next);

  // ---- As an owner, and as a node that takes a shard over (DurableLog::Hooks) ----
  // A stream to a member's current epoch. It keeps its session, also when a newer one replaces it for later streams.
  kj::Promise<kj::Own<DurableLog::PeerSink>> openStream(std::string nodeId, uint64_t ownerEpoch, uint64_t firstSeq);
  // What a node holds of a previous owner's log. Rounds that ask the same node share one session.
  kj::Promise<std::shared_ptr<DurableTailConnection>> connectTail(DurableTailTarget target, DurableTailRound round);

  // ---- As a peer ----
  // Takes the sessions that the inbox brings (PeerPurposeRouter, PEER_PURPOSE_DURABLE_LOG) until it is closed.
  void serve(PeerSocketInbox& inbox);
  // Ends the drain and every session that a peer opened here. Before the log goes: they call it.
  void endIncoming() { incoming.clear(); }
  // A peer sends no more than this that the log has not answered yet. Past a limit an append is refused as full and
  // comes again, an open and a tail too, and a trim is left to the next one. A drop is counted and never refused: a
  // sender that opens a stream sends its drops first, so a node that stays loaded would never take the stream again.
  // It is 8 bytes for each record, and the sender's records that it isolated bound how many there are.
  static constexpr uint64_t MAX_CALLS = 4096, MAX_CALLS_PER_NODE = 1024, MAX_BYTES_PER_NODE = 8u << 20;
  // The sessions that may wait for this loop in its inbox. A log that stands still holds no more of the node's pending
  // handshakes (PEER_PENDING_HANDSHAKES_MAX) than this; past it a CONNECT is closed, and the peer dials again.
  static constexpr size_t WAITING_SESSIONS = 32;

  // Charge a frame or a pending control check to the existing peer
  // budgets before retaining any request past a turn.
  kj::Own<void> holdDataCall(const std::string& id, uint64_t bytes);

  // ---- State ----
  // By peer: its session (the one this node opened), and how often a tail page failed on it.
  std::string json() const;
  // What peers sent that the log has not answered (callsFromPeers), and the records sent to peers that they have not
  // answered (recordsToPeers).
  void countMemory(MemoryContainers& containers) const;

private:
  friend struct DurableLogChannelTest;
  // Calls not answered yet, on this loop.
  struct Load {
    uint64_t calls = 0, bytes = 0;
  };
  // One call's part of a load, and of its node's, until the call is answered or dropped.
  class Charge {
  public:
    Charge(uint64_t bytes, std::shared_ptr<Load> all, std::shared_ptr<Load> node = {});
    Charge(Charge&&) = default;
    ~Charge();

  private:
    uint64_t bytes;
    std::array<std::shared_ptr<Load>, 2> loads;
  };
  struct PeerState: PeerConnectionReuse<PeerSession> {
    data::PeerEvents dataEvents;
    bool dataDial = false;
    kj::Maybe<kj::ForkedPromise<kj::Rc<PeerSession>>> connecting;
    // The attempt in `connecting` has settled. Its fork is released by the next session() or by a cleanup in a later
    // turn, never from the fork's own continuation: when every caller waiting on it was cancelled, that would destroy
    // the fork while it runs the continuation (a use after free in KJ's ForkHub).
    bool connectingSettled = false;
    uint64_t connectAttempts = 0, successfulConnections = 0, disconnects = 0, signingGeneration = 0, tailFailures = 0;
  };
  struct TailDialResult {
    bool settled = false;
    std::shared_ptr<DurableTailConnection> handle;
  };
  struct TailBatch {
    kj::ForkedPromise<std::shared_ptr<DurableTailConnection>> connection;
    std::shared_ptr<TailDialResult> result;
    uint64_t attemptTick;
    std::optional<uint64_t> lastFinalTick;
    double lastUseMs;
    uint64_t signingGeneration;
  };
  class SinkClient;
  class SinkServer;
  class Bootstrap;
  class ConnectService;

  kj::Promise<kj::Rc<PeerSession>> session(const std::string& nodeId, const std::string& address,
      const std::string& identity);
  kj::Promise<kj::Rc<PeerSession>> dial(std::string nodeId, std::string address, std::string identity,
      uint64_t generation);
  void dropLater(const std::string& nodeId, uint64_t generation);
  kj::Promise<std::shared_ptr<DurableTailConnection>> openTail(DurableTailTarget target, bool refresh,
      std::shared_ptr<TailDialResult> result);
  static kj::Promise<DurableTailAnswer> fetchTail(std::shared_ptr<kj::Rc<PeerSession>> transport, DurableTailAsk ask,
      std::string epoch);
  kj::Promise<void> drain(PeerSocketInbox& inbox);
  kj::Promise<void> serveHandoff(PeerHandoffSocket handoff);
  std::shared_ptr<Load> nodeLoad(const std::string& nodeId);
  bool hasRoom(const Load& node) const {
    return fromPeers->calls < MAX_CALLS && node.calls < MAX_CALLS_PER_NODE && node.bytes < MAX_BYTES_PER_NODE;
  }
  // While the fixture holds answers back (DurableLog::waitForPeerAckGateForTest).
  kj::Promise<DurableLog::AppendResult> holdAckForTest(uint64_t stream, DurableLog::AppendResult result, bool holdsRecord);
  void taskFailed(kj::Exception&& error) override;

  std::shared_ptr<const data::PeerRegistrations::View> registrations =
      std::make_shared<const data::PeerRegistrations::View>();
  const Config config;
  DurableLog& log;
  Control& control;
  kj::Network& network;
  kj::Timer& timer;
  kj::LowLevelAsyncIoProvider& lowLevel;
  const kj::Own<kj::HttpHeaderTable> headerTable;
  RpcMessageCounts rpcMessages;
  PeerLivenessClock clock{timer};
  RecoveryGate connects{timer, 4};
  const std::shared_ptr<Load> fromPeers = std::make_shared<Load>(), toPeers = std::make_shared<Load>();
  std::map<std::string, std::weak_ptr<Load>> nodeLoads;  // by node, while it has a stream here
  std::map<std::string, PeerState> states;               // by node
  std::map<std::string, TailBatch> tails;                // by DurableTailTarget::key()
  struct HeldAcks {
    kj::ForkedPromise<void> last = nullptr;
    std::shared_ptr<size_t> pending = std::make_shared<size_t>(0);
  };
  std::map<uint64_t, HeldAcks> heldAcksForTest;  // by stream
  kj::Own<kj::HttpService> refuse;  // the default service of `httpServer`, which nothing reaches
  kj::HttpServer httpServer;
  kj::TaskSet cleanup{*this};
  kj::TaskSet incoming{*this};  // the drain and the sessions that peers opened
};

}  // namespace coworkerd
