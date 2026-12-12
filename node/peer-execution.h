#pragma once

#include "deployment.h"
#include "execution-grant-handoff.h"
#include "invocation-rejection.h"
#include "native-resource-plan.h"

#include <kj/debug.h>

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
};

struct RemotePeerAttemptResult {
  enum class Outcome {
    ACCEPTED,
    REJECTED,
    CONNECT_FAILED,
    LOCAL_OVERLOAD,
    STALE_MEMBER,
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
    KJ_REQUIRE(!pending && next != UINT64_MAX, "overlapping remote peer placement attempts");
    pending.emplace(std::move(attempt));
    settled.reset();
    return ++next;
  }

  std::optional<RemotePeerAttempt> take(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket != next || !pending) return {};
    auto value = std::move(*pending);
    pending.reset();
    return value;
  }

  void complete(uint64_t ticket, RemotePeerAttemptResult result) {
    std::lock_guard lock(mutex);
    if (ticket != next) return;
    settled.emplace(std::move(result));
  }

  std::optional<RemotePeerAttemptResult> takeResult(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket != next || !settled) return {};
    auto value = std::move(*settled);
    settled.reset();
    return value;
  }

  void cancel(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket != next) return;
    pending.reset();
    settled.reset();
  }

private:
  std::mutex mutex;
  uint64_t next = 0;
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
