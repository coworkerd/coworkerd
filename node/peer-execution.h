#pragma once

#include "caller-lease.h"
#include "deployment.h"
#include "execution-grant-handoff.h"
#include "invocation-rejection.h"
#include "native-resource-plan.h"
#include "peer-caller-lease.h"

#include <kj/debug.h>
#include <kj/function.h>

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace coworkerd {

class WebSocketPolicyReports;
class WebSocketPeerSplice;
class ManagedSocketWriteSlot;

struct InvocationAttempt {
  v1::rpc::EventDispatcher::Client dispatcher = nullptr;
  std::optional<InvocationRejection> failure;
  bool retryable = false;
  bool connectionFailure = false;
  double attemptStartedAtMs = 0;
  double sessionOpenedAtMs = 0;
  std::string memberIdentity;
  bool staleMemberBeforeSend = false;
};

// The shard route can come from a storage probe ahead of membership publication.
// A stale directory refusal proves no peer open was sent on the forwarding loop.
inline kj::Promise<InvocationAttempt> retryStaleDurablePeerOpen(kj::Promise<InvocationAttempt> loopOpen,
    kj::Function<kj::Promise<InvocationAttempt>()> controlOpen) {
  auto attempt = co_await kj::mv(loopOpen);
  if (attempt.staleMemberBeforeSend) co_return co_await controlOpen();
  co_return attempt;
}

// A distinct observation for each open. A retry must never make a delayed
// acknowledgment from the previous session current again.
class RemoteSocketOffer final {
public:
  explicit RemoteSocketOffer(std::string nonce): nonce(std::move(nonce)) {}
  bool bind(std::weak_ptr<const uint64_t> generation) {
    std::lock_guard lock(mutex);
    if (session || generation.expired()) return false;
    session.emplace(std::move(generation));
    return true;
  }
  bool current(uint64_t signingGeneration) const {
    std::lock_guard lock(mutex);
    auto live = session ? session->lock() : nullptr;
    return live && *live == signingGeneration;
  }
  const std::string nonce;
  std::shared_ptr<WebSocketPeerSplice> splice;
private:
  mutable std::mutex mutex;
  std::optional<std::weak_ptr<const uint64_t>> session;
};

struct RemotePeerObject {
  std::string namespaceId, objectId, className, database;
  std::string callerNamespaceId, callerObjectId;
  std::string platformDefinition, platformClass;
  uint32_t shard;
  uint64_t shardEpoch;
  uint16_t hops;
  std::optional<double> sqlDeadline;
  std::optional<std::string> actorName;
  std::shared_ptr<RemoteSocketOffer> socketOffer;
};

// Owned cross-thread payload for one remote placement attempt executed by an
// accepting loop over its own PeerSessionPool. Kept completely separate from
// ExecutionGrant so local native execution grants remain untouched.
struct RemotePeerAttempt {
  std::string targetServerId;
  std::string targetAddress;
  std::string destinationEpoch;
  std::string memberIdentity;
  uint32_t peerTimeoutMs = 2000;

  std::string workerId;
  std::string versionId;
  std::string contentHash;
  std::string definitionHash;
  std::string treeId;
  std::string parentInvocationId;
  double expiresAtMonotonicMs = 0;
  uint16_t depth = 0;
  uint8_t placementHops = 0;
  bool alreadyPlaced = true;
  std::string originServerId;
  uint64_t callSequence = 0;
  uint64_t orderSequence = 0;
  SharedVersionPins pins;
  bool ingressRoot = true;
  std::string ingressServerId;
  std::string entrypoint;
  bool preferIdle = false;
  bool webSocketUpgrade = false;
  std::optional<RemotePeerObject> object;
};

struct RemotePeerAttemptResult {
  enum class Outcome {
    ACCEPTED,
    REJECTED,
    CONNECT_FAILED,
    LOCAL_OVERLOAD,
    STALE_MEMBER,
    OBJECT_OPEN_LOST,
    UNCERTAIN,
  };

  Outcome outcome = Outcome::CONNECT_FAILED;
  std::optional<InvocationRejection> rejection;
  std::string detail;
  double attemptStartedAtMs = 0;
  double sessionOpenedAtMs = 0;
  std::string memberIdentity;
  uint64_t remoteInvocationBytes = 0;
  size_t remoteInvocationPinCount = 0;
};

// One in-flight remote peer attempt per selected ingress request. Each retry
// gets a fresh ticket and one-shot slot so delayed replies cannot collide with
// a later candidate.
class RemotePeerAttemptMailbox {
public:
  uint64_t put(RemotePeerAttempt attempt) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(state == State::IDLE && next != UINT64_MAX, "overlapping remote peer placement attempts");
    pending.emplace(std::move(attempt));
    state = State::PUBLISHED;
    return ++next;
  }

  std::optional<RemotePeerAttempt> take(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket != next || state != State::PUBLISHED) return {};
    auto value = std::move(*pending);
    pending.reset();
    state = State::TAKEN;
    return value;
  }

  // This is the last action before send() on the session owner. A concurrent
  // cancellation either prevents submission or abandons an uncertain send.
  bool beginSend(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket != next || state != State::TAKEN) return false;
    state = State::SENDING;
    return true;
  }

  bool complete(uint64_t ticket, RemotePeerAttemptResult result) {
    std::lock_guard lock(mutex);
    if (ticket != next || (state != State::TAKEN && state != State::SENDING)) return false;
    settled.emplace(std::move(result));
    state = State::COMPLETED;
    return true;
  }

  std::optional<RemotePeerAttemptResult> takeResult(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket != next || state != State::COMPLETED) return {};
    auto value = std::move(*settled);
    settled.reset();
    state = State::IDLE;
    return value;
  }

  void cancel(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket != next) return;
    pending.reset();
    settled.reset();
    state = State::IDLE;
  }

private:
  enum class State { IDLE, PUBLISHED, TAKEN, SENDING, COMPLETED };
  std::mutex mutex;
  uint64_t next = 0;
  State state = State::IDLE;
  std::optional<RemotePeerAttempt> pending;
  std::optional<RemotePeerAttemptResult> settled;
};

// Owned cross-thread metadata for a peer-received openInvocation that an
// accepting loop asks CONTROL to validate, admit, load-check, and grant.
struct PeerInvocationRequest {
  std::string workerId;
  std::string versionId;
  std::string contentHash;
  std::string definitionHash;
  std::string treeId;
  std::string parentInvocationId;
  double remainingMs = 0;
  double receivedAtMonotonicMs = 0;
  double expiresAtMonotonicMs = 0;
  uint16_t depth = 0;
  uint8_t placementHops = 0;
  bool alreadyPlaced = false;
  std::string originServerId;
  uint64_t callSequence = 0;
  uint64_t orderSequence = 0;
  std::vector<VersionPin> pins;
  std::string destinationEpoch;
  bool ingressRoot = false;
  std::string ingressServerId;
  std::string entrypoint;
  bool preferIdle = false;
  bool webSocketUpgrade = false;
  ExecutionGrantHandoff::Sender grantReturn;
  std::unique_ptr<NativeExecutionByteCredit> memory;
  std::shared_ptr<WebSocketPolicyReports> socketReports;
  CallerLeaseSnapshot callerLeaseState;
  std::shared_ptr<PeerCallerLeaseOffer> callerLease;
  std::shared_ptr<ManagedSocketWriteSlot> socketOutput;
};

class PeerInvocationMailbox {
public:
  uint64_t put(std::shared_ptr<PeerInvocationRequest> request) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(next != UINT64_MAX, "peer invocation ticket exhausted");
    const auto id = ++next;
    pending.emplace(id, std::move(request));
    return id;
  }

  std::shared_ptr<PeerInvocationRequest> take(uint64_t id) {
    std::lock_guard lock(mutex);
    auto found = pending.find(id);
    if (found == pending.end()) return {};
    auto request = found->second.lock();
    pending.erase(found);
    return request;
  }

  void cancel(uint64_t id) {
    std::lock_guard lock(mutex);
    pending.erase(id);
  }

  size_t size() const {
    std::lock_guard lock(mutex);
    return pending.size();
  }

private:
  mutable std::mutex mutex;
  uint64_t next = 0;
  std::map<uint64_t, std::weak_ptr<PeerInvocationRequest>> pending;
};

}  // namespace coworkerd
