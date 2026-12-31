#pragma once

#include "native-resource-plan.h"
#include "invocation-contract.h"
#include <kj/timer.h>
#include <array>
#include <atomic>
#include <map>
#include <memory>
#include <optional>
#include <string_view>

namespace coworkerd {

struct WebSocketFrameObservation {
  uint64_t sequence = 0;
  kj::TimePoint observedAt = kj::origin<kj::TimePoint>();
};

// One reservation belongs to one prepared WebSocket. The accepting owner
// publishes before it sends the frame into workerd. Publication only replaces
// the latest cumulative observation, regardless of how long CONTROL takes.
class WebSocketPolicyReports final {
public:
  struct Terminal {
    kj::TimePoint observedAt;
    bool abandoned;
    uint16_t code = 1006;
    uint64_t toWorker = 0, toClient = 0;
    std::array<char, 32> cause{};
    std::array<char, 16> direction{};
    std::array<char, 124> reason{};
  };
  struct Progress {
    WebSocketFrameObservation latest;
    bool closed = false;
  };

  static std::shared_ptr<WebSocketPolicyReports> reserve(std::shared_ptr<NativeExecutionByteBudget> budget) {
    // Reserve the terminal record before accepting the upgrade, including
    // when all connections close together. An idle socket does not need its
    // own copy of a close reason, direction or final frame counters.
    auto credit = std::make_unique<NativeExecutionByteCredit>(
        std::move(budget), NativeExecutionBytes::INGRESS, sizeof(WebSocketPolicyReports) + sizeof(Terminal));
    if (!credit->isAcquired()) return {};
    return std::shared_ptr<WebSocketPolicyReports>(new WebSocketPolicyReports(std::move(credit)));
  }

  // Installed by CONTROL before the open acknowledgement. Ownership of
  // publication then moves to the accepting loop, including message zero
  // (welcome callbacks share whatever remained of the handshake budget).
  void bindAccount(InvocationBudget& budget, std::string tree, double presented, bool workerAllowed) {
    KJ_REQUIRE(!identity && !progress.closed && !progress.latest.sequence);
    identity.emplace(Identity{budget.share(), std::move(tree), presented, workerAllowed});
    accountReady.store(true, std::memory_order_release);
  }

  std::unique_ptr<EnqueuedDebit> enqueue(std::string_view tree, double presented, bool object, bool database) const {
    if (!accountReady.load(std::memory_order_acquire) || progress.closed ||
        identity->tree != tree || identity->presented != presented ||
        (!object && !identity->workerAllowed)) return {};
    return std::make_unique<EnqueuedDebit>(identity->account, database);
  }

  // After handoff, Binding, egress, logs and snapshots read the same
  // publication. No per-frame callback to the control loop is required.
  bool sharedProgress() const { return accountReady.load(std::memory_order_acquire); }

  // Only the control loop consumes the cursor. A delayed observation for
  // the same message must not reset its log budget twice.
  bool advanceLog(uint64_t through) {
    if (through <= logThrough) return false;
    logThrough = through;
    return true;
  }
  void retireProgress() { accountReady.store(false, std::memory_order_release); }

  bool publish(WebSocketFrameObservation frame) {
    if (progress.closed || frame.sequence <= progress.latest.sequence) return false;
    // Transport publishes each frame. Only the RPC notifications coalesce.
    KJ_REQUIRE(frame.sequence == progress.latest.sequence + 1);
    if (accountReady.load(std::memory_order_acquire)) identity->account->onMessage();
    progress.latest = frame;
    publishedAt[frame.sequence & 1].store((frame.observedAt - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS,
        std::memory_order_release);
    published.store(frame.sequence, std::memory_order_release);
    return true;
  }

  // Only the accepting owner writes observations and closes the report.
  // CONTROL never owns a lock that the transport needs to publish.
  bool close(Terminal terminal) {
    if (progress.closed) return false;
    pendingTerminal = std::make_unique<Terminal>(terminal);
    progress.closed = true;
    terminalState.store(TerminalState::READY, std::memory_order_release);
    return true;
  }

  // Worker settlement can follow the retirement of the ordinary transport.
  // Neither a successful 101 nor a close on its own proves settlement.
  enum class WorkerEnd : uint8_t { PENDING, COMPLETED, DISCONNECTED, FAILED, TIMED_OUT };
  void workerEnded(WorkerEnd result) { worker.store(result, std::memory_order_release); }
  WorkerEnd workerEnd() const { return worker.load(std::memory_order_acquire); }

  Progress acceptingSnapshot() const { return progress; }
  uint64_t publishedThrough() const { return published.load(std::memory_order_acquire); }

  // An outbound request reaches CONTROL on a different connection. Read
  // the sequence and timestamp of the same publication, without advancing
  // the accepting loop's RPC cursor.
  WebSocketFrameObservation publishedFrame() const {
    for (;;) {
      const auto sequence = publishedThrough();
      // The next writer fills the other slot. Retry only when a new
      // publication completed, never while the writer is suspended.
      const auto at = publishedAt[sequence & 1].load(std::memory_order_acquire);
      if (sequence == publishedThrough()) {
        return {sequence, kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS};
      }
    }
  }

  // Admission must observe the end even when a progress RPC is outstanding.
  // The terminal record is immutable. Only the registry takes it for logging.
  const Terminal* publishedEnd() const {
    if (terminalState.load(std::memory_order_acquire) == TerminalState::OPEN) return nullptr;
    return pendingTerminal.get();
  }

  std::optional<Terminal> takeTerminal() {
    auto expected = TerminalState::READY;
    if (!terminalState.compare_exchange_strong(expected, TerminalState::TAKEN, std::memory_order_acquire)) return {};
    return *pendingTerminal;
  }

private:
  explicit WebSocketPolicyReports(std::unique_ptr<NativeExecutionByteCredit> credit): credit(std::move(credit)) {}
  std::unique_ptr<NativeExecutionByteCredit> credit;
  struct Identity {
    std::shared_ptr<ExecutionAccount> account;
    std::string tree;
    double presented;
    bool workerAllowed;
  };
  std::optional<Identity> identity;
  std::atomic<bool> accountReady{false};
  uint64_t logThrough = 0;
  Progress progress;
  std::atomic<WorkerEnd> worker{WorkerEnd::PENDING};
  std::atomic<uint64_t> published{0};
  std::atomic<int64_t> publishedAt[2]{};
  enum class TerminalState : uint8_t { OPEN, READY, TAKEN };
  std::atomic<TerminalState> terminalState{TerminalState::OPEN};
  // Published once by the accepting loop. TAKEN consumes the right to log,
  // never the snapshot that a simultaneous admission check can still read.
  std::unique_ptr<const Terminal> pendingTerminal;
};

// Each Binding carries the observation at its enqueue point. The shared
// source identifies the registration without trusting an invocation ID alone.
struct WebSocketBindingObservation {
  std::shared_ptr<const WebSocketPolicyReports> source;
  WebSocketFrameObservation through;
};

// Accessed only by the accepting loop that owns both the socket and its
// Worker's Binding connection.
class AcceptingWebSocketReports {
public:
  void open(const std::string& invocation, std::shared_ptr<WebSocketPolicyReports> reports) {
    KJ_REQUIRE(sockets.try_emplace(invocation, std::move(reports)).second, "duplicate socket invocation");
  }

  // The same registration that supplies Binding observations owns the two
  // streams after a local 101. Only drain needs a waiter, once per loop.
  const std::string& adopt(const std::string& invocation, kj::Own<void> streams) {
    auto it = sockets.find(invocation);
    KJ_REQUIRE(it != sockets.end() && !it->second.owned.get() && streams.get());
    it->second.owned = kj::mv(streams);
    ++owned;
    return it->first;
  }
  void close(const std::string& invocation) {
    auto entry = sockets.extract(invocation);
    if (!entry.empty() && entry.mapped().owned.get()) {
      entry.mapped().owned = nullptr;
      if (--owned == 0 && drained.get()) {
        auto done = kj::mv(drained);
        if (done->isWaiting()) done->fulfill();
      }
    }
  }
  kj::Promise<void> whenDrained() {
    if (owned == 0) return kj::READY_NOW;
    KJ_REQUIRE(!drained.get() || !drained->isWaiting());
    auto pair = kj::newPromiseAndFulfiller<void>();
    drained = kj::mv(pair.fulfiller);
    return kj::mv(pair.promise);
  }
  void stopOwned() {
    for (auto it = sockets.begin(); it != sockets.end();) {
      auto current = it++;
      if (current->second.owned.get()) close(current->first);
    }
  }
  bool empty() const { return sockets.empty(); }

  std::optional<WebSocketBindingObservation> capture(std::string_view invocation) const {
    auto found = sockets.find(invocation);
    if (found == sockets.end()) return {};
    const auto progress = found->second.reports->acceptingSnapshot();
    if (progress.closed) return {};
    return WebSocketBindingObservation{found->second.reports, progress.latest};
  }

private:
  struct Entry {
    explicit Entry(std::shared_ptr<WebSocketPolicyReports> reports): reports(std::move(reports)) {}
    std::shared_ptr<WebSocketPolicyReports> reports;
    kj::Own<void> owned;
  };
  size_t owned = 0;
  kj::Own<kj::PromiseFulfiller<void>> drained;
  std::map<std::string, Entry, std::less<>> sockets;
};

}  // namespace coworkerd
