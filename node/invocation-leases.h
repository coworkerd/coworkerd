#pragma once

#include "deployment.h"
#include "invocation-contract.h"
#include "outbound-policy.h"
#include "request-lease.h"
#include "websocket-policy-reports.h"

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace coworkerd {

class PlatformDefinition;
namespace catalog { class WorkerSource; }

// Local identity for one publication of an invocation ID. The wire ID and
// the generation of the process running the invocation are independent.
enum class InvocationLeaseGeneration : uint64_t {};

struct InvocationLeaseState {
  std::string treeId;
  InvocationBudget budget;
  uint16_t depth;
  double expiresAtMonotonicMs;
  SharedVersionPins pins;
  std::string ingressServerId;
  // A held WebSocket keeps presenting the original descriptor deadline. Its
  // connection lease, rather than the last message's timestamp, governs life.
  double presentedExpiresAtMonotonicMs = 0;
  bool held = false;
  bool budgetHeld = false;
  // Only a platform event can load this immutable, server-owned definition.
  // The selected worker and process are already pinned by executionSource.
  const PlatformDefinition* platformSource = nullptr;
  // HTTP has a caller from the start. On a socket, only a dependent task or
  // a drain needs a shareable cancellation scope. Use shareTaskLease() when
  // handing lifetime to another owner.
  std::shared_ptr<RequestLease> requestLease;
  InvocationLeaseGeneration generation{};
  bool webSocketUpgrade = false;
  bool socketDraining = false;
  std::shared_ptr<const OutboundPolicyInvocation> outboundPolicy;
  std::optional<InvocationExecutionSource> executionSource;
  // The shard of the Durable Object whose event this is: its raw connections end when this node no longer holds it.
  std::optional<std::pair<std::string, uint32_t>> durableShard;
  uint64_t socketMessageSequence = 0;
  // Only the current generation can publish progress. Copies taken for
  // diagnostics must not extend the transport's lifetime.
  std::weak_ptr<WebSocketPolicyReports> socketReports;
  // The execution, including its loader callback, retains the admitted
  // tenant closure independently of subsequent catalog publications.
  std::shared_ptr<const catalog::WorkerSource> workerSource;

  bool matchesExecution(const InvocationExecutionSource& source) const {
    return executionSource && *executionSource == source;
  }

  bool presents(double value) const {
    return presentsLease(value, expiresAtMonotonicMs, presentedExpiresAtMonotonicMs);
  }
  bool live(double now) const {
    return requestLease ? requestLease->remainingMs() > 0 : held || expiresAtMonotonicMs > now;
  }
  double childDeadline(double now, double preparationLimitMs) const {
    if (requestLease) return now + std::min(preparationLimitMs, requestLease->remainingMs());
    return held ? now + preparationLimitMs : expiresAtMonotonicMs;
  }
  bool hasActiveBudget(double now) const { return budgetHeld || held || live(now); }
};

// Shared by CONTROL's Binding admission and its held-arrival contract test.
// A retained accounting record is not permission for a new child invocation.
inline bool validBindingParent(const InvocationLeaseState* parent, const std::string& tree,
    double presentedDeadline, double now) {
  return parent != nullptr && parent->treeId == tree && parent->live(now) && parent->presents(presentedDeadline);
}

// One owner on the existing node loop. Fresh protocol operations use the
// invocation ID. Deferred operations also present the generation they began in.
class InvocationLeases {
  using Records = std::map<std::string, InvocationLeaseState>;

public:
  KJ_DISALLOW_COPY_AND_MOVE(InvocationLeases);
  explicit InvocationLeases(kj::Timer& timer): timer(timer) {}

  // CONTROL is the only owner. No suspension between first use and publication,
  // so all descendants of this socket share exactly one cancellation scope.
  std::shared_ptr<RequestLease> shareTaskLease(InvocationLeaseState& state) {
    if (state.held && !state.requestLease) state.requestLease = std::make_shared<RequestLease>(timer);
    return state.requestLease;
  }

  InvocationLeaseGeneration add(const std::string& id, InvocationLeaseState state) {
    KJ_REQUIRE(nextGeneration != 0, "invocation lease generation exhausted");
    state.generation = InvocationLeaseGeneration(nextGeneration++);
    auto [lease, inserted] = leases.emplace(id, std::move(state));
    KJ_ASSERT(inserted, "duplicate invocation lease");
    KJ_ON_SCOPE_FAILURE(leases.erase(lease));
    if (!lease->second.requestLease) queueExpiry(lease);
    return lease->second.generation;
  }

  InvocationLeaseState* find(const std::string& id) {
    auto lease = leases.find(id);
    return lease == leases.end() ? nullptr : &lease->second;
  }
  const InvocationLeaseState* find(const std::string& id) const {
    auto lease = leases.find(id);
    return lease == leases.end() ? nullptr : &lease->second;
  }
  const Records& records() const { return leases; }
  size_t expiryCount() const { return expiries.size(); }

  void discard(const std::string& id, InvocationLeaseGeneration generation) {
    auto lease = current(id, generation);
    if (lease != leases.end()) erase(lease);
  }

  void holdBudget(const std::string& id, InvocationLeaseGeneration generation) {
    auto lease = current(id, generation);
    KJ_ASSERT(lease != leases.end(), "holding a missing invocation budget");
    lease->second.budgetHeld = true;
  }

  // Returns whether this completion removed an expired lease. A Worker
  // proxying a 101 can finish before its forwarding loop registers the socket.
  // The token and the upgrade decision arrive on independent channels.
  // A queued child arriving in between still spends the live parent's
  // remaining budget, just as it would immediately before the return.
  bool releaseBudget(const std::string& id, InvocationLeaseGeneration generation, double now) {
    auto lease = current(id, generation);
    if (lease == leases.end() || !lease->second.budgetHeld) return false;
    auto& state = lease->second;
    state.budgetHeld = false;
    const bool expired = !state.live(now);
    if (state.held || (!state.requestLease && !expired)) return false;
    if (state.webSocketUpgrade && !state.socketDraining && !expired) return false;
    if (state.socketDraining) state.requestLease->close();
    erase(lease);
    return expired;
  }

  // A decline or an abandoned preparation ends the wait for a 101. If
  // waitUntil still owns the budget, its return does the normal HTTP cleanup.
  void cancelUpgrade(const std::string& id, InvocationLeaseGeneration generation) {
    auto lease = current(id, generation);
    if (lease == leases.end()) return;
    auto& state = lease->second;
    if (!state.webSocketUpgrade || state.held || state.socketDraining) return;
    state.webSocketUpgrade = false;
    if (state.requestLease && !state.budgetHeld) erase(lease);
  }

  void holdSocket(const std::string& id, InvocationLeaseGeneration generation, double deadline) {
    auto lease = current(id, generation);
    if (lease == leases.end()) return;
    auto& state = lease->second;
    if (state.held || state.socketDraining) return;
    // A fixed preparation deadline stops governing lifetime at the 101.
    cancelExpiry(state);
    state.held = true;
    if (state.presentedExpiresAtMonotonicMs == 0)
      state.presentedExpiresAtMonotonicMs = state.expiresAtMonotonicMs;
    // The original HTTP caller and its children drain independently at 101.
    // The held registration itself keeps the socket alive between events.
    state.requestLease.reset();
    state.expiresAtMonotonicMs = deadline;
  }

  enum class SocketMessage { STALE, ACCEPTED, RENEWED };

  // The ordinary relay starts a log event only for the lease that owns the
  // message. Managed object sockets open a fresh object event for delivery.
  template <typename StartLogEvent>
  SocketMessage receiveSocketMessage(const std::string& id, InvocationLeaseGeneration generation, uint64_t sequence,
      double deadline, StartLogEvent&& startLogEvent) {
    return applySocketProgress(id, generation, sequence, deadline, false, startLogEvent);
  }

  // With no intervening charge, a range of messages has the same refill
  // effect as its last message. The sequence still counts every observation.
  template <typename StartLogEvent>
  SocketMessage receiveSocketProgress(const std::string& id, InvocationLeaseGeneration generation, uint64_t through,
      double deadline, StartLogEvent&& startLogEvent) {
    return applySocketProgress(id, generation, through, deadline, true, startLogEvent);
  }

private:
  template <typename StartLogEvent>
  SocketMessage applySocketProgress(const std::string& id, InvocationLeaseGeneration generation, uint64_t sequence,
      double deadline, bool coalesced, StartLogEvent&& startLogEvent) {
    auto lease = current(id, generation);
    if (lease == leases.end()) return SocketMessage::STALE;
    auto& state = lease->second;
    if (!state.held || (state.requestLease && state.requestLease->isClosed())) return SocketMessage::STALE;
    if (sequence <= state.socketMessageSequence || (!coalesced && sequence - state.socketMessageSequence != 1)) {
      return SocketMessage::STALE;
    }
    state.socketMessageSequence = sequence;
    state.budget.refill();
    auto result = SocketMessage::ACCEPTED;
    if (deadline > state.expiresAtMonotonicMs) {
      if (state.presentedExpiresAtMonotonicMs == 0) state.presentedExpiresAtMonotonicMs = state.expiresAtMonotonicMs;
      state.expiresAtMonotonicMs = deadline;
      result = SocketMessage::RENEWED;
    }
    startLogEvent();
    return result;
  }

public:
  template <typename AdvanceLog>
  bool applyPublishedSocketEnd(const std::string& id, InvocationLeaseGeneration generation,
      const WebSocketPolicyReports& reports, double now, AdvanceLog&& advanceLog) {
    auto* end = reports.publishedEnd();
    if (!end) return false;
    // The terminal count includes frames whose notification is still queued.
    // Apply their last refill while held, without renewing a closing lease.
    receiveSocketProgress(id, generation, end->toWorker, 0, [&] { advanceLog(end->toWorker); });
    releaseSocket(id, generation, end->observedAt, now, end->abandoned);
    return true;
  }

  void releaseSocket(const std::string& id, InvocationLeaseGeneration generation, kj::TimePoint observedAt,
      double now, bool abandoned = false) {
    auto lease = current(id, generation);
    if (lease == leases.end() || !lease->second.held) return;
    auto& state = lease->second;
    // No running event and no task ever borrowed this socket's lifetime.
    if (!state.budgetHeld && !state.requestLease) {
      erase(lease);
      return;
    }
    // An event still handling close may start its first subcall during the
    // drain. Fix the deadline from the actual end, even in that case.
    shareTaskLease(state);
    state.socketReports.reset();
    state.held = false;
    state.socketDraining = true;
    // A queued terminal report can consume some or all of the one drain
    // interval before CONTROL sees it.
    if (abandoned) state.requestLease->abandonAt(observedAt);
    else state.requestLease->beginDrainAt(observedAt);
    if (!state.budgetHeld) {
      state.requestLease->close();
      erase(lease);
    } else {
      // Registered work keeps its existing budget until the native event ends,
      // bounded by this one drain. The record must also retire at the limit if
      // a native budget token has not been returned yet.
      state.expiresAtMonotonicMs = now + state.requestLease->remainingMs();
      queueExpiry(lease);
    }
  }

  size_t expire(double now) {
    size_t removed = 0;
    while (!expiries.empty()) {
      auto first = expiries.begin();
      auto [deadline, generation] = first->first;
      if (deadline > now) break;
      auto lease = first->second;
      expiries.erase(first);
      auto& state = lease->second;
      KJ_ASSERT(state.generation == generation && !state.held && state.expiresAtMonotonicMs == deadline);
      if (state.budgetHeld && !state.socketDraining) continue;
      if (state.socketDraining) state.requestLease->close();
      leases.erase(lease);
      ++removed;
    }
    return removed;
  }

private:
  Records::iterator current(const std::string& id, InvocationLeaseGeneration generation) {
    auto lease = leases.find(id);
    return lease != leases.end() && lease->second.generation == generation ? lease : leases.end();
  }
  // The lease map owns the invocation name. Its iterators stay valid until
  // erase(), which also cancels a drain when the last task finishes early.
  using Expiry = std::pair<double, InvocationLeaseGeneration>;
  void queueExpiry(Records::iterator lease) {
    const auto& state = lease->second;
    expiries.emplace(Expiry{state.expiresAtMonotonicMs, state.generation}, lease);
  }
  void cancelExpiry(const InvocationLeaseState& state) {
    if (state.socketDraining || (!state.requestLease && !state.held)) {
      expiries.erase(Expiry{state.expiresAtMonotonicMs, state.generation});
    }
  }
  void erase(Records::iterator lease) {
    cancelExpiry(lease->second);
    leases.erase(lease);
  }

  kj::Timer& timer;
  Records leases;
  std::map<Expiry, Records::iterator> expiries;
  uint64_t nextGeneration = 1;
};

}  // namespace coworkerd
