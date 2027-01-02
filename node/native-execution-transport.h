#pragma once

#include "execution-event.h"
#include "execution-grant.h"
#include "execution-budget-returns.h"
#include "execution-destination.h"
#include "execution-incarnation.h"
#include "native-execution-state.h"
#include "native-rpc-session.h"
#include <list>
#include <map>

namespace coworkerd {

class RequestLease;
struct DurableBudgetRegistry;

// All KJ objects, callbacks, and mutable state belong to the constructing loop.
// Only the synchronized budgets and published destination may be shared.
// Process lifetime/admission stays in its adapter, outside this transport.
class NativeExecutionTransport final: private kj::TaskSet::ErrorHandler,
    public std::enable_shared_from_this<NativeExecutionTransport> {
public:
  NativeExecutionTransport(): tasks(*this) {}
  // Optional accepting-owner registry charge, retained through active uses
  // even after retirement removes the registry's reference to this transport.
  std::unique_ptr<NativeExecutionByteCredit> ownerMemory;
  bool threadedDurable = false;
  kj::TaskSet* deferredDeletes = nullptr;
  // The owning loop clears these unacknowledged durable opens before stopping.
  // CONTROL and receiving owners both supply their own task set.
  kj::TaskSet* pendingAdmissions = nullptr;
  std::shared_ptr<DurableBudgetRegistry> durableBudgets;
  std::shared_ptr<DurableParentControl> durableControl;
  kj::Timer* timer = nullptr;
  std::shared_ptr<InvocationSocketBudget> nativeSockets;
  std::shared_ptr<NativeExecutionByteBudget> sharedMemory;
  std::shared_ptr<const ExecutionDestination> destination;
  // Zero is the existing control transport. Accepting loops use distinct owners
  // in the existing registration key without changing the node incarnation.
  uint64_t nodeOwner = 0;
  std::shared_ptr<NativeSessionIdleBudget> idleSessions;
  std::shared_ptr<const ExecutionIncarnationPublication> executionIncarnation;
  kj::Promise<kj::Own<kj::AsyncIoStream>> connectNative(kj::Own<InvocationSocketCredit> credit) {
    traceSharedTransport("connect");
    auto socket = co_await address->connect();
    if (credit.get() != nullptr) socket = kj::mv(socket).attach(kj::mv(credit));
    co_return kj::mv(socket);
  }
  bool awaitingSharedDrain() const { return !sharedExecutions.empty(); }
  // An accepting-owner cache must retain this runtime's receipt/cancellation
  // tasks while any session has active/exported uses. Evict only idle sessions.
  bool releaseRetiredIdleSessions() {
    KJ_REQUIRE(destination->isRetired());
    for (auto it = sharedExecutions.begin(); it != sharedExecutions.end();) {
      const auto id = it->first;
      auto session = it->second.socket;
      ++it;
      if (session->activeUses() == 0) {
        session->disableIdleCache();
        forgetSharedExecution(id, session);
      }
    }
    return sharedExecutions.empty() && pendingSharedSessions.empty();
  }
  void retireSharedSessions() {
    // The control owner already retired the shared destination. This only
    // releases this loop's references, after its session drain or forced close.
    for (auto& [id, execution]: sharedExecutions) execution.socket->disableIdleCache();
    sharedSessionRoutes.clear();
    sharedExecutions.clear();
  }
  void addSharedWriteBytes(uint64_t& queued, uint64_t& active) {
    for (const auto& [id, execution]: sharedExecutions) {
      queued += execution.socket->queuedWriteBytes();
      active += execution.socket->activeWriteBytes();
    }
  }
  // Consumes only the owned grant. Props, lease, and report observer
  // are constructed on THIS transport owner, never transferred from CONTROL.
  // A mailbox grant consumed by CONTROL supplies an immediate report drain;
  // an accepting owner uses the reserved channel. Direct CONTROL execution
  // calls open() with its accounting owner and reserves neither channel.
  OpenEvent openGranted(ExecutionGrant grant,
      std::shared_ptr<capnp::MallocMessageBuilder> localProps = {},
      std::shared_ptr<RequestLease> localLease = {}, std::function<void()> afterReport = {},
      NativeExecutionState::Delivery delivery = NativeExecutionState::Delivery::EVENT,
      std::shared_ptr<capnp::MallocMessageBuilder> objectAction = {});

  kj::Promise<NativeExecutionPrepared> openThreaded(std::string ownedDescriptor,
      std::shared_ptr<capnp::MallocMessageBuilder> nativeProps, kj::Maybe<capnp::Capability::Client> budgetLifetime,
      std::function<void()> onDispatched, std::function<void(PreExecutionRefusal, kj::StringPtr)> onRefused,
      kj::Own<kj::PromiseFulfiller<void>> ready, kj::Own<kj::PromiseFulfiller<PreExecutionRefusal>> refused,
      bool threadedSql, std::shared_ptr<RequestLease> lease,
      std::shared_ptr<NativeExecutionState> operation,
      std::shared_ptr<ExecutionBudgetReturns::Token> transferredBudget = {}, ExecutionLoad load = {});
  kj::Own<kj::NetworkAddress> address;
  OpenEvent open(std::string descriptor, std::shared_ptr<capnp::MallocMessageBuilder> nativeProps,
      kj::Maybe<capnp::Capability::Client> budgetLifetime, std::function<void()> onDispatched,
      std::function<void(PreExecutionRefusal, kj::StringPtr)> onRefused, bool threadedSql,
      std::shared_ptr<RequestLease> lease, std::shared_ptr<NativeExecutionState> operation,
      std::shared_ptr<void> pendingDurableAdmission,
      std::shared_ptr<ExecutionBudgetReturns::Token> transferredBudget = {}, ExecutionLoad load = {}) {
    auto ready = kj::newPromiseAndFulfiller<void>();
    auto refusal = threadedDurable ? kj::newPromiseAndFulfiller<PreExecutionRefusal>()
        : kj::PromiseFulfillerPair<PreExecutionRefusal>{PreExecutionRefusal::NONE, {}};
    const bool retainReceipt = pendingDurableAdmission || (threadedDurable && transferredBudget != nullptr);
    const bool http = operation->delivery != NativeExecutionState::Delivery::EVENT;
    auto prepared = openThreaded(std::move(descriptor), std::move(nativeProps),
        kj::mv(budgetLifetime), std::move(onDispatched), std::move(onRefused), kj::mv(ready.fulfiller),
        kj::mv(refusal.fulfiller), threadedSql, std::move(lease), std::move(operation), std::move(transferredBudget),
        std::move(load));
    if (http) {
      KJ_REQUIRE(!threadedDurable && !retainReceipt);
      auto service = prepared.then([](NativeExecutionPrepared result) -> capnp::HttpService::Client {
        KJ_IF_SOME(direct, result.http) { return kj::mv(direct); }
        // Rolling upgrades: use the already granted legacy dispatcher once.
        return result.dispatcher.getHttpServiceRequest().send().getHttp();
      });
      OpenEvent event{nullptr, kj::mv(ready.promise), kj::mv(refusal.promise)};
      event.http = capnp::HttpService::Client(kj::mv(service));
      return event;
    }
    v1::rpc::EventDispatcher::Client dispatcher(prepared.then([](NativeExecutionPrepared result) {
      return kj::mv(result.dispatcher);
    }));
    if (retainReceipt) {
      // The application can drop its dispatcher before the child's cancel or
      // refusal arrives. Keep the charged preparation and its decision alive
      // through the receipt, then leave the prepared event to its own owner.
      auto observed = kj::mv(refusal.promise).fork();
      KJ_REQUIRE(pendingAdmissions != nullptr);
      pendingAdmissions->add(observed.addBranch().ignoreResult()
          .attach(kj::cp(dispatcher), std::move(pendingDurableAdmission)).catch_([](kj::Exception&&) {}));
      refusal.promise = observed.addBranch();
    }
    return {kj::mv(dispatcher), kj::mv(ready.promise), kj::mv(refusal.promise)};
  }
private:
  void traceSharedTransport(const char* phase) const {
    if (traceNativeSessions()) {
      fprintf(stderr, "[native-shared-transport-test] %s %s\n", threadedDurable ? "durable" : "ordinary", phase);
    }
  }
  bool isRetiring() const { return destination->isRetired(); }
  using ExecutionSession = NativeRpcSession::Use;
  kj::Promise<ExecutionSession> awaitSharedRegistration(std::string key, kj::String route, std::string incarnation,
      uint64_t generation, uint64_t fencedSession, kj::Maybe<kj::TimePoint> durableDeadline);
  kj::Promise<ExecutionSession> registerSharedSession(std::string key, kj::String route,
      std::string incarnation, uint64_t generation, uint64_t fencedSession, bool reuseRegistered = true);
  void rememberSharedRoute(std::string key, uint64_t session);
  void forgetSharedRoute(std::string_view route, uint64_t session);
  void forgetSharedExecution(uint64_t session, const std::weak_ptr<NativeRpcSession>& expected);
  using SharedRoutes = std::list<std::string>;
  struct SharedExecution {
    NativeExecutionEndpoint endpoint;
    std::shared_ptr<NativeRpcSession> socket;
    SharedRoutes routes;
    size_t routeBytes = 0;
  };
  struct SharedRoute {
    uint64_t session;
    SharedRoutes::iterator recent;
    NativeRpcSession::ObjectRoute object;
  };
  static constexpr size_t SHARED_ROUTE_BYTES_PER_SESSION = 16 * 1024;
  // Include both index and LRU list nodes in the estimate, including allocator
  // overhead. The string backing each index key is owned by the live session.
  static constexpr size_t SHARED_ROUTE_OVERHEAD = 128 + sizeof(NativeRpcSession::ObjectRoute);
  static size_t sharedRouteBytes(const std::string& key) {
    return key.capacity() + 1 + SHARED_ROUTE_OVERHEAD;
  }
  std::map<uint64_t, SharedExecution> sharedExecutions;
  std::map<std::string_view, SharedRoute, std::less<>> sharedSessionRoutes;
  struct PendingRegistration {
    kj::PromiseFulfillerPair<ExecutionSession> signal = kj::newPromiseAndFulfiller<ExecutionSession>();
    kj::ForkedPromise<ExecutionSession> result = signal.promise.fork();
    kj::Own<NativeExecutionByteCredit> bytes;
    kj::Canceler registration;
    size_t waiters = 0;
  };
  // A fence must never join a registration that can still name that session.
  std::map<std::pair<std::string, uint64_t>, std::shared_ptr<PendingRegistration>> pendingSharedSessions;
  void taskFailed(kj::Exception&&) override {}
  static bool traceNativeSessions() {
    static const bool enabled = std::getenv("COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST") != nullptr;
    return enabled;
  }
  kj::TaskSet tasks;
};

}  // namespace coworkerd
