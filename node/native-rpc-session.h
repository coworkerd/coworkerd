#pragma once

#include "coworkerd.capnp.h"
#include "native-resource-plan.h"
#include "native-session-idle.h"
#include "native-js-value.h"
#include "rpc-clock.h"
#include "rpc-error.h"
#include "short-method.h"
#include "short-http.h"

#include <capnp/compat/json.h>
#include <capnp/membrane.h>
#include <kj/function.h>
#include <cstdlib>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace coworkerd {

namespace resident_http { class Channel; }

struct NativeExecutionEndpoint {
  uint64_t nodeOwner;
  std::string nodeIncarnation;
  uint64_t processGeneration;
  uint64_t executionOwner;
  uint64_t executionIncarnation;
  uint64_t sessionIncarnation;

  bool operator==(const NativeExecutionEndpoint&) const = default;

  static NativeExecutionEndpoint read(v1::rpc::NativeExecutionEndpoint::Reader endpoint) {
    return {endpoint.getNodeOwner(), endpoint.getNodeIncarnation().cStr(), endpoint.getProcessGeneration(),
      endpoint.getExecutionOwner(), endpoint.getExecutionIncarnation(), endpoint.getSessionIncarnation()};
  }

  void write(v1::rpc::NativeExecutionEndpoint::Builder endpoint) const {
    endpoint.setNodeOwner(nodeOwner);
    endpoint.setNodeIncarnation(nodeIncarnation.c_str());
    endpoint.setProcessGeneration(processGeneration);
    endpoint.setExecutionOwner(executionOwner);
    endpoint.setExecutionIncarnation(executionIncarnation);
    endpoint.setSessionIncarnation(sessionIncarnation);
  }
};

struct NativeExecutionAttempt {
  NativeExecutionEndpoint endpoint;
  kj::String invocationId;
  uint64_t sequence;

  void write(v1::rpc::NativeExecutionAttempt::Builder attempt) const {
    endpoint.write(attempt.initEndpoint());
    attempt.setInvocationId(invocationId);
    attempt.setSequence(sequence);
  }

  bool matches(v1::rpc::NativeExecutionAttempt::Reader receipt) const {
    return NativeExecutionEndpoint::read(receipt.getEndpoint()) == endpoint &&
        receipt.getSequence() == sequence && receipt.getInvocationId() == invocationId;
  }
};

inline constexpr char ORDINARY_PROCESS_MEMORY_REFUSAL[] = "ordinary admission resource unavailable: memory";
inline constexpr char NATIVE_REGISTRATION_CAPACITY[] = "NATIVE_REGISTRATION_CAPACITY";
inline constexpr char NATIVE_REGISTRATION_UNAVAILABLE[] = "NATIVE_REGISTRATION_UNAVAILABLE";
inline constexpr char NATIVE_REGISTRATION_UNCERTAIN[] = "NATIVE_REGISTRATION_UNCERTAIN";

struct NativeExecutionRegistrationResult {
  NativeExecutionEndpoint endpoint;
  bool reuseRegisteredSession;
};

struct NativeExecutionPrepared {
  v1::rpc::EventDispatcher::Client dispatcher;
  bool budgetAccepted;
  uint64_t residentInstance = 0;
  kj::Maybe<capnp::HttpService::Client> http;
  uint64_t objectTree = 0;
  bool residentHttpReady = false;
};

struct NativeExecutionRefused {
  v1::rpc::NativeExecutionRefusal reason;
  v1::rpc::NativeResourceOwner owner;
  v1::rpc::NativeResource resource;
};

using NativeExecutionOpenResult = kj::OneOf<NativeExecutionPrepared, NativeExecutionRefused>;

// The socket and RPC system belong to the dialing node loop. The process
// pool owns routing and preconnected sockets separately.
class NativeRpcSession final: public std::enable_shared_from_this<NativeRpcSession> {
  using ExecutionOpenRequest = capnp::Request<v1::rpc::NativeExecutionSession::OpenParams,
      v1::rpc::NativeExecutionSession::OpenResults>;
  using ExecutionDeliverRequest = capnp::Request<v1::rpc::NativeExecutionSession::DeliverParams,
      v1::rpc::NativeExecutionSession::DeliverResults>;
  using ExecutionRequest = kj::OneOf<ExecutionOpenRequest, ExecutionDeliverRequest>;

public:
  ~NativeRpcSession() { writes.sample = kj::none; }
  std::shared_ptr<resident_http::Channel> residentHttp;

  // A transport-local use pins both the socket and its explicit activity.
  // Copies represent independent waiters; no ownership heuristic is used.
  class Use {
  public:
    Use() = default;
    Use(const Use& other): Use(other.session) {}
    Use(Use&&) = default;
    Use& operator=(Use other) { session.swap(other.session); return *this; }
    ~Use() { reset(); }
    explicit operator bool() const { return session != nullptr; }
    NativeRpcSession* operator->() const { return session.get(); }
    std::weak_ptr<NativeRpcSession> weak() const { return session; }
    void reset() {
      auto previous = std::move(session);
      if (previous) previous->idleState.release();
    }
  private:
    friend class NativeRpcSession;
    explicit Use(std::shared_ptr<NativeRpcSession> session): session(std::move(session)) {
      if (this->session) this->session->idleState.acquire();
    }
    std::shared_ptr<NativeRpcSession> session;
  };
  Use use() { return Use(shared_from_this()); }
  void enableIdleCache(std::shared_ptr<NativeSessionIdleBudget> budget, std::function<void()> evict) {
    idleState.enable(std::move(budget), std::move(evict));
  }
  void disableIdleCache() { idleState.disable(); }
  uint64_t activeUses() const { return idleState.activeUses(); }

  class PreparedOpen {
  public:
    PreparedOpen(PreparedOpen&&) = default;
    KJ_DISALLOW_COPY(PreparedOpen);

    // Registration is synchronous and must finish before this open enters the wire queue.
    // Destroying an unsent open drops its payload and capabilities without issuing a sequence.
    kj::Promise<NativeExecutionOpenResult> send(
        kj::FunctionParam<void(const NativeExecutionAttempt&)> registerAttempt) {
      KJ_REQUIRE(bool(session), "native execution open already submitted");
      return session->submitOpen(*this, registerAttempt);
    }

  private:
    friend class NativeRpcSession;
    PreparedOpen(Use session, ExecutionRequest request,
        kj::Own<capnp::MembranePolicy> values, std::shared_ptr<native::UpgradeRoute> upgrade)
        : session(std::move(session)), request(kj::mv(request)), values(kj::mv(values)), upgrade(std::move(upgrade)) {}

    Use session;
    ExecutionRequest request;
    kj::Own<capnp::MembranePolicy> values;
    std::shared_ptr<native::UpgradeRoute> upgrade;
  };

  static std::shared_ptr<NativeRpcSession> create(kj::TaskSet& deferredDeletes) {
    return std::shared_ptr<NativeRpcSession>(new NativeRpcSession,
        [&deferredDeletes](NativeRpcSession* session) {
      // The last invocation export can be released by RpcSystem's message loop.
      // Destroy the RPC system only after that callback returns.
      auto next = kj::newPromiseAndFulfiller<void>();
      deferredDeletes.add(kj::mv(next.promise).then(
          [owned = std::unique_ptr<NativeRpcSession>(session)] {}));
      next.fulfiller->fulfill();
    });
  }

  void setStream(kj::Own<kj::AsyncIoStream> next) {
    KJ_REQUIRE(rpc.get() == nullptr && !registering, "cannot replace an active native session stream");
    socket = kj::mv(next);
  }
  kj::AsyncIoStream& stream() {
    KJ_REQUIRE(socket.get() != nullptr, "native RPC session has no connected stream");
    return *socket;
  }
  kj::Maybe<int> getFd() {
    if (socket.get() == nullptr) return kj::none;
    return socket->getFd();
  }

  v1::rpc::WorkerdBootstrap::Client start(capnp::ReaderOptions options) {
    KJ_REQUIRE(!registering, "native execution registration is in progress");
    return startRpc(options).castAs<v1::rpc::WorkerdBootstrap>();
  }

  // A connected stream belongs to the generation address already verified by the pool.
  // The owner acknowledges its identity before either party sends RPC traffic.
  kj::Promise<kj::Maybe<NativeExecutionRegistrationResult>> registerExecution(capnp::ReaderOptions options,
      kj::StringPtr processIdentity, NativeExecutionEndpoint requested, kj::StringPtr route, bool durable,
      uint64_t excludedOrdinaryOwner = 0, uint64_t excludedOrdinaryIncarnation = 0, bool reuseRegistered = true) {
    KJ_REQUIRE(rpc.get() == nullptr && !registering && requested.processGeneration != 0 &&
        !requested.nodeIncarnation.empty() && requested.nodeIncarnation.size() <= 64 &&
        requested.sessionIncarnation == 0 &&
        requested.executionOwner == 0 && requested.executionIncarnation == 0,
        "invalid native execution registration");
    auto self = use();
    registering = true;
    KJ_DEFER({
      registering = false;
      if (execution.get() == nullptr) socket = nullptr;
    });
    capnp::MallocMessageBuilder message;
    auto offer = message.initRoot<v1::rpc::NativeExecutionRegistration>();
    offer.setProcessIdentity(processIdentity);
    offer.setProtocol(v1::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
    requested.write(offer.initEndpoint());
    if (durable) {
      offer.setDurableRouteJson(route);
    } else {
      offer.setOrdinaryRoute(route);
      offer.setExcludedOrdinaryOwner(excludedOrdinaryOwner);
      offer.setExcludedOrdinaryIncarnation(excludedOrdinaryIncarnation);
    }
    offer.setReuseRegisteredSession(reuseRegistered);
    auto preface = kj::str("S", capnp::JsonCodec().encode(offer.asReader()), "\n");
    KJ_REQUIRE(preface.size() <= 4096, "native execution registration exceeds the preface limit");
    co_await stream().write(preface.asBytes());
    kj::byte decision;
    co_await stream().read(kj::arrayPtr(&decision, 1));
    if (decision == 'U' || decision == 'L') {
      kj::byte detail;
      try {
        co_await stream().read(kj::arrayPtr(&detail, 1));
      } catch (kj::Exception& error) {
        throw tagRpcError(kj::mv(error), NATIVE_REGISTRATION_UNCERTAIN);
      }
      if (decision == 'U') {
        using Cause = v1::rpc::NativeRegistrationUnavailableCause;
        const char* reason;
        switch (static_cast<Cause>(detail)) {
          case Cause::COPY_HANDOFF_TIMEOUT: reason = "copy-handoff-timeout"; break;
          case Cause::COPY_LOAD_TIMEOUT: reason = "copy-load-timeout"; break;
          case Cause::STARTUP: reason = "startup"; break;
          case Cause::LOOP_START: reason = "loop-start"; break;
          case Cause::MEMORY_SAMPLE_UNAVAILABLE: reason = "memory-sample-unavailable"; break;
          case Cause::GENERATION_DRAINING: reason = "generation-draining"; break;
          default: reason = "native execution owner unavailable before submission"; break;
        }
        throw tagRpcError(kj::Exception(kj::Exception::Type::DISCONNECTED, __FILE__, __LINE__, kj::str(reason)),
            NATIVE_REGISTRATION_UNAVAILABLE);
      }
      using Resource = v1::rpc::NativeResource;
      const char* reason;
      switch (static_cast<Resource>(detail)) {
        case Resource::MEMORY: reason = durable ? "child registration memory"
            : ORDINARY_PROCESS_MEMORY_REFUSAL; break;
        case Resource::DESCRIPTORS: reason = durable ? "child registration descriptors"
            : "ordinary admission resource unavailable: descriptors"; break;
        case Resource::THREADS: reason = "child registration threads"; break;
        case Resource::ADDRESS_SPACE: reason = "child registration address-space"; break;
        default:
          throw tagRpcError(KJ_EXCEPTION(DISCONNECTED, "invalid native execution registration resource"),
              NATIVE_REGISTRATION_UNCERTAIN);
      }
      throw tagRpcError(kj::Exception(kj::Exception::Type::OVERLOADED, __FILE__, __LINE__, kj::str(reason)),
          NATIVE_REGISTRATION_CAPACITY);
    }
    if (decision != 'A' && decision != 'H') {
      throw tagRpcError(KJ_EXCEPTION(DISCONNECTED, "invalid native execution registration receipt"),
          NATIVE_REGISTRATION_UNCERTAIN);
    }

    capnp::ReaderOptions receiptOptions;
    receiptOptions.traversalLimitInWords = 64;
    receiptOptions.nestingLimit = 4;
    auto envelope = co_await capnp::readMessage(stream(), receiptOptions);
    auto receipt = envelope->getRoot<v1::rpc::NativeExecutionEndpoint>();
    auto confirmed = NativeExecutionEndpoint::read(receipt);
    KJ_REQUIRE(confirmed.executionOwner != 0 && confirmed.executionIncarnation != 0 &&
        confirmed.sessionIncarnation != 0,
        "native execution registration did not identify its owner");
    requested.executionOwner = confirmed.executionOwner;
    requested.executionIncarnation = confirmed.executionIncarnation;
    requested.sessionIncarnation = confirmed.sessionIncarnation;
    KJ_REQUIRE(confirmed == requested, "native execution registration belongs to a different generation or session");
    if (decision == 'A') {
      auto state = kj::heap<ExecutionState>(confirmed, durable);
      // Concurrent waiters on a newly registered session should also benefit
      // from an already installed version. An H reply never mutates a live
      // session. The next Open still checks the current incarnation and route.
      if (!durable && receipt.getRegistrationResident() != 0) {
        auto registered = offer.getOrdinaryRoute();
        state->residentRoute.assign(registered.begin(), registered.size());
        state->residentInstance = receipt.getRegistrationResident();
      }
      startRpc(options, true);
      execution = kj::mv(state);
    }
    co_return NativeExecutionRegistrationResult{std::move(confirmed), decision == 'H'};
  }

  // Ordinary registrations name one copy. A durable home, on the other
  // hand, may have many live objects sharing the same execution session.
  uint64_t residentInstance(std::string_view route) const {
    KJ_REQUIRE(execution.get() != nullptr && !execution->durable);
    return execution->residentRoute == route
        ? execution->residentInstance : 0;
  }
  void noteResident(const std::string& route, uint64_t sequence, uint64_t instance) {
    KJ_REQUIRE(execution.get() != nullptr && !execution->durable && !route.empty() &&
        sequence > 0 && sequence <= execution->lastSequence);
    if (sequence <= execution->residentSequence) return;
    execution->residentSequence = sequence;
    execution->residentRoute = route;
    execution->residentInstance = instance;
  }

  // Lives inline in the transport's bounded route table, which drops all
  // entries before releasing their session. Re-registering an evicted key
  // starts above every attempt issued under the previous registration.
  class ObjectRoute {
  public:
    uint64_t residentInstance() const { return instance; }
    uint64_t objectTree() const { return tree; }
  private:
    friend class NativeRpcSession;
    ObjectRoute(const NativeRpcSession* owner, uint64_t floor): owner(owner), sequence(floor) {}
    const NativeRpcSession* owner;
    uint64_t sequence;
    uint64_t instance = 0;
    uint64_t tree = 0;
  };
  ObjectRoute newObjectRoute() const {
    KJ_REQUIRE(execution.get() != nullptr);
    return ObjectRoute(this, execution->lastSequence);
  }
  bool owns(const ObjectRoute& route) const { return route.owner == this; }
  bool noteResident(ObjectRoute& route, uint64_t sequence, uint64_t instance, uint64_t objectTree = 0) {
    KJ_REQUIRE(execution.get() != nullptr && execution->durable && owns(route) &&
        sequence > 0 && sequence <= execution->lastSequence);
    if (sequence <= route.sequence) return false;
    KJ_REQUIRE(objectTree == 0 || instance != 0, "invalid native object tree");
    route.sequence = sequence;
    route.instance = instance;
    route.tree = objectTree;
    return true;
  }

  PreparedOpen prepareOpen(kj::StringPtr invocationId, kj::StringPtr descriptor,
      kj::Maybe<capnp::AnyPointer::Reader> props = kj::none,
      capnp::Capability::Client budgetLifetime = nullptr, uint64_t budgetTicket = 0,
      kj::Maybe<v1::rpc::NativeLeaseControl::Client> lease = kj::none, bool ordinaryCpuHeadroom = false,
      bool ordinaryReselected = false, uint64_t residentInstance = 0, bool offerSocketUpgrade = false,
      bool ingressHttp = false, kj::Maybe<v1::rpc::NativeObjectAction::Reader> action = kj::none,
      const ObjectRoute* object = nullptr, bool installResidentHttp = false) {
    KJ_REQUIRE(execution.get() != nullptr, "native execution session has not started");
    KJ_REQUIRE(invocationId.size() > 0, "native invocation needs an identity");
    if (object) {
      KJ_REQUIRE(execution->durable && owns(*object), "object route belongs to a different session");
    }
    const auto installed = object ? object->instance : execution->residentInstance;
    KJ_IF_SOME(operation, action) {
      KJ_REQUIRE(object != nullptr && object->tree != 0 && residentInstance != 0 &&
          residentInstance == installed && budgetTicket != 0,
          "native object delivery requires a resident object tree and a budget ticket");
      KJ_REQUIRE(props == kj::none && lease == kj::none && !ordinaryCpuHeadroom && !ordinaryReselected &&
          !offerSocketUpgrade && !ingressHttp && capnp::ClientHook::from(kj::mv(budgetLifetime))->isNull(),
          "native object delivery cannot discard an open capability or offer");
      KJ_REQUIRE((operation.hasGet() || operation.hasMethod()) && operation.totalSize().capCount == 0,
          "native object delivery requires one operation without live capabilities");
      auto request = bootstrap.castAs<v1::rpc::NativeExecutionSession>().deliverRequest();
      request.initAttempt().setInvocationId(invocationId);
      request.setCfBlobJson(descriptor);
      request.setBudgetTicket(budgetTicket);
      request.setResidentInstance(residentInstance);
      request.setObjectTree(object->tree);
      request.setAction(operation);
      request.setInlineGet(operation.isGet());
      request.setInlineMethod(operation.isMethod() && bulk != nullptr);
      return PreparedOpen(use(), kj::mv(request), {}, nullptr);
    }
    auto request = bootstrap.castAs<v1::rpc::NativeExecutionSession>().openRequest();
    request.initAttempt().setInvocationId(invocationId);
    request.setCfBlobJson(descriptor);
    kj::Own<capnp::MembranePolicy> values;
    if (bulk && props != kj::none)
      values = kj::refcounted<native::ValueMembrane>(bulk);
    KJ_IF_SOME(value, props) {
      auto target = request.getCoworkerdProps();
      if (values.get() == nullptr) target.set(value);
      else target.adopt(capnp::copyOutOfMembrane(value,
          capnp::Orphanage::getForMessageContaining(target), values->addRef()));
    }
    request.setBudgetLifetime(kj::mv(budgetLifetime));
    request.setBudgetTicket(budgetTicket);
    KJ_IF_SOME(control, lease) { request.setLease(kj::mv(control)); }
    if (ingressHttp) {
      KJ_REQUIRE(!execution->durable && request.hasLease(), "HTTP delivery requires an ordinary request lease");
      request.setIngressHttp(true);
      if (installResidentHttp) {
        request.setInstallResidentHttp(true);
        request.setDirectObjectBindings(true);
      }
      request.setFixedResponse(bulk != nullptr);
      request.setDirectResponse(bulk != nullptr);
    }
    request.setOrdinaryCpuHeadroom(ordinaryCpuHeadroom);
    request.setOrdinaryReselected(ordinaryReselected);
    if (residentInstance != 0) {
      KJ_REQUIRE(!ordinaryReselected && residentInstance == installed);
      request.setResidentInstance(residentInstance);
    }
    // Per Open, without a second lookup by invocation ID.
    std::shared_ptr<native::UpgradeRoute> upgrade;
    if (offerSocketUpgrade && bulk && !execution->durable && request.hasLease() &&
        request.totalSize().capCount < 64) {
      upgrade = std::make_shared<native::UpgradeRoute>();
      request.setSocketUpgrade(kj::heap<native::UpgradeRoute::Offer>(upgrade));
      request.setDirectMessages(ingressHttp);
    }
    return PreparedOpen(use(), kj::mv(request), kj::mv(values), std::move(upgrade));
  }

  v1::rpc::EventDispatcher::Client retainInvocation(v1::rpc::EventDispatcher::Client dispatcher) {
    return capnp::membrane(kj::mv(dispatcher), kj::refcounted<InvocationLifetime>(use()));
  }

  void enableBulkTransfer(std::shared_ptr<NativeExecutionByteBudget> memory) {
    KJ_REQUIRE(execution.get() != nullptr && bulk == nullptr);
    bulk = std::make_shared<native::BulkTransport>(getFd(),
        [memory = std::move(memory)](size_t bytes, bool outgoing) -> kj::Own<void> {
      const auto kind = outgoing ? NativeExecutionBytes::BULK_SEND : NativeExecutionBytes::BULK_RECEIVE;
      auto charged = kj::heap<NativeExecutionByteCredit>(memory, kind, bytes);
      if (!charged->isAcquired()) kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "node native bulk memory"));
      return charged;
    });
    if (std::getenv("COWORKERD_NATIVE_SHARED_WRITE_TRACE_FOR_TEST") != nullptr) {
      writes.sample = kj::Function<void(size_t, size_t, size_t)>(
          [this, trace = native::WireTrace{}](size_t active, size_t largest, size_t framing) mutable {
        const auto& id = execution->endpoint;
        trace.record("node", id.processGeneration, id.executionOwner, id.sessionIncarnation,
            bulk->writeCredits(), rpc->queuedWriteBytes(), active, largest, framing);
      });
    }
  }

  kj::Promise<void> onDisconnect() {
    KJ_REQUIRE(execution.get() != nullptr, "cannot monitor an unregistered native execution session");
    return rpc->onDisconnect();
  }

  kj::Promise<void> whenFirstOpenSubmitted() {
    KJ_REQUIRE(execution.get() != nullptr && execution->firstSubmission.get() == nullptr);
    if (execution->submittedOpen) return kj::READY_NOW;
    auto signal = kj::newPromiseAndFulfiller<void>();
    execution->firstSubmission = kj::mv(signal.fulfiller);
    return kj::mv(signal.promise);
  }

  bool abandonUnopened() {
    if (execution.get() == nullptr || execution->submittedOpen || execution->draining) return false;
    execution->draining = true;
    execution->firstSubmission = nullptr;
    return true;
  }

  struct OpenWriteCredit {
    kj::Own<NativeExecutionByteCredit> node;
    kj::Own<NativeExecutionByteCredit> session;
  };
  static constexpr uint64_t OPEN_WRITE_LIMIT = 2ull << 20;

  std::shared_ptr<OpenWriteCredit> reserveOpenWrite(
      std::shared_ptr<NativeExecutionByteBudget> node, uint64_t bytes) {
    KJ_REQUIRE(execution.get() != nullptr, "native execution session has not started");
    auto credit = std::make_shared<OpenWriteCredit>(OpenWriteCredit{
      kj::heap<NativeExecutionByteCredit>(std::move(node), NativeExecutionBytes::OPEN, bytes),
      kj::heap<NativeExecutionByteCredit>(execution->openBytes, NativeExecutionBytes::OPEN, bytes)
    });
    if (!credit->node->isAcquired() || !credit->session->isAcquired())
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "node native open memory"));
    return credit;
  }

  kj::Promise<void> whenActiveWriteFinishes() { return writes.whenActiveWriteFinishes(); }
  size_t activeWriteBytes() const { return writes.activeBytes; }
  size_t queuedWriteBytes() { return rpc->queuedWriteBytes(); }

  void retainFailedOpen(kj::Own<NativeExecutionByteCredit> node, kj::Own<NativeExecutionByteCredit> session) {
    // A broken writer may still own an unsent batch until the RPC system is destroyed.
    failedOpens.emplace_back(kj::mv(node), kj::mv(session));
  }

  bool isDraining() const {
    return execution.get() != nullptr && execution->draining;
  }

  kj::Promise<void> observeDrain(kj::Function<void()> onNotice) {
    KJ_REQUIRE(execution.get() != nullptr, "native execution session has not started");
    auto request = bootstrap.castAs<v1::rpc::NativeExecutionSession>().observeDrainRequest();
    request.setObserver(kj::heap<DrainObserver>(weak_from_this(), kj::mv(onNotice)));
    return request.send().ignoreResult();
  }

  kj::Promise<v1::rpc::NativeExecutionCancelDisposition> cancelAttempt(NativeExecutionAttempt attempt) {
    KJ_REQUIRE(execution.get() != nullptr && execution->endpoint == attempt.endpoint &&
        attempt.sequence > 0 && attempt.sequence <= execution->lastSequence, "cannot cancel a different session");
    auto request = bootstrap.castAs<v1::rpc::NativeExecutionSession>().cancelRequest();
    attempt.write(request.initAttempt());
    return request.send().then([self = use(), attempt = kj::mv(attempt)](auto response) {
      KJ_REQUIRE(attempt.matches(response.getAttempt()), "native cancellation reply names a different attempt");
      using Disposition = v1::rpc::NativeExecutionCancelDisposition;
      const auto disposition = response.getDisposition();
      switch (disposition) {
        case Disposition::UNKNOWN:
        case Disposition::BEFORE_EXECUTION:
        case Disposition::EXECUTED:
          return disposition;
        default:
          KJ_FAIL_REQUIRE("native execution cancellation has an unknown disposition");
      }
    });
  }

private:
  NativeRpcSession() = default;

  class DrainObserver final: public v1::rpc::NativeExecutionDrainObserver::Server {
  public:
    DrainObserver(std::weak_ptr<NativeRpcSession> session, kj::Function<void()> onNotice)
        : session(std::move(session)), onNotice(kj::mv(onNotice)) {}

    kj::Promise<void> draining(DrainingContext context) override {
      auto active = session.lock();
      KJ_REQUIRE(active != nullptr && active->execution.get() != nullptr && !active->isDraining() &&
          NativeExecutionEndpoint::read(context.getParams().getEndpoint()) == active->execution->endpoint,
          "native execution drain notice names a different or already draining session");
      active->execution->draining = true;
      onNotice();
      return kj::READY_NOW;
    }

  private:
    std::weak_ptr<NativeRpcSession> session;
    kj::Function<void()> onNotice;
  };

  // Only the bounded serialized value is local. Return the executor's
  // actual pipeline through the native membrane. It may have speculative
  // calls waiting before the caller even observes the value.
  class CompletedMethod final: public short_method::Relay {
  public:
    CompletedMethod(short_method::Results::Reader result, short_method::Target::Client pipeline)
        : result(result), pipeline(kj::mv(pipeline)) {}
    kj::Promise<void> call(CallContext context) override {
      KJ_REQUIRE(!std::exchange(used, true), "completed method already consumed");
      auto reply = context.getResults();
      reply.getResult().set(result.getResult());
      reply.setCallPipeline(kj::mv(pipeline));
      return kj::READY_NOW;
    }
  private:
    short_method::Results::Reader result;
    short_method::Target::Client pipeline;
    bool used = false;
  };

  // A completed value borrows its delivery response. There is no executor
  // capability to retain or re-open. Only the local downstream write remains.
  class CompletedGet final: public capnp::HttpService::Server {
  public:
    explicit CompletedGet(v1::rpc::ShortHttpValue::Reader value): value(value) {
      auto status = value.getStatus();
      auto size = value.totalSize();
      KJ_REQUIRE(size.capCount == 0 && size.wordCount <=
              (short_http::METADATA_LIMIT + short_http::BODY_LIMIT) / sizeof(capnp::word) &&
          status >= 200 && status <= 599 && kj::HttpHeaders::isValidHeaderValue(value.getStatusText()) &&
          value.getBody().size() <= short_http::BODY_LIMIT &&
          ((status != 204 && status != 304) || value.getBody().size() == 0),
          "invalid completed object GET");
      static thread_local const kj::HttpHeaderTable table;
      auto headers = short_http::readHeaders(table, value.getHeaders());
      KJ_REQUIRE(short_http::fits(value.getStatusText(), headers), "completed object metadata too large");
    }

    kj::Promise<void> request(RequestContext context) override {
      KJ_REQUIRE(!std::exchange(used, true), "completed object GET already consumed");
      auto start = context.getParams().getContext().startResponseRequest();
      auto metadata = start.initResponse();
      metadata.setStatusCode(value.getStatus());
      metadata.setStatusText(value.getStatusText());
      auto fields = metadata.initHeaders(value.getHeaders().size());
      size_t i = 0;
      for (auto h: value.getHeaders()) {
        auto field = fields[i++].initUncommon();
        field.setName(h.getName());
        field.setValue(h.getValue());
      }
      auto data = value.getBody();
      metadata.getBodySize().setFixed(data.size());
      if (data.size()) start.setInlineBody(data);
      auto result = co_await start.send();
      if (!data.size() || result.getInlineAccepted()) co_return;
      KJ_REQUIRE(result.hasBody(), "completed response has no receiver");
      auto body = result.getBody();
      auto write = body.writeRequest();
      write.setBytes(data);
      co_await write.send();
      co_await body.endRequest().send();
    }
  private:
    v1::rpc::ShortHttpValue::Reader value;
    bool used = false;
  };

  // The owner already started this GET. Expose its response exactly once
  // through the event interface expected by the binding forwarder.
  class DeliveredHttp final: public v1::rpc::EventDispatcher::Server {
  public:
    explicit DeliveredHttp(capnp::HttpService::Client http): http(kj::mv(http)) {}

    kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
      KJ_REQUIRE(!std::exchange(used, true), "native object HTTP result already consumed");
      context.getResults().setHttp(kj::mv(http));
      return kj::READY_NOW;
    }

  private:
    capnp::HttpService::Client http;
    bool used = false;
  };

  class SharedDispatcher final: public v1::rpc::EventDispatcher::Server {
  public:
    SharedDispatcher(v1::rpc::EventDispatcher::Client target, std::shared_ptr<native::BulkTransport> bulk,
        std::shared_ptr<native::UpgradeRoute> upgrade)
        : target(kj::mv(target)), bulk(std::move(bulk)), upgrade(std::move(upgrade)) {}

    kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
      auto reply = target.getHttpServiceRequest().send();
      capnp::HttpService::Client http = kj::heap<native::HttpBridge>(
          reply.getHttp(), bulk, native::HttpSide::DIALER, std::move(upgrade));
      capnp::PipelineBuilder<GetHttpServiceResults> pipeline;
      pipeline.setHttp(kj::cp(http));
      context.setPipeline(pipeline.build());
      context.getResults().setHttp(kj::mv(http));
      return reply.ignoreResult();
    }

    kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
      return context.tailCall(target.jsRpcSessionRequest());
    }

  private:
    v1::rpc::EventDispatcher::Client target;
    std::shared_ptr<native::BulkTransport> bulk;
    std::shared_ptr<native::UpgradeRoute> upgrade;
  };

  kj::Promise<NativeExecutionOpenResult> submitOpen(PreparedOpen& open,
      kj::FunctionParam<void(const NativeExecutionAttempt&)> registerAttempt) {
    auto& state = *execution;
    KJ_REQUIRE(!state.draining, "cannot open a native execution attempt on a draining session");
    KJ_REQUIRE(!state.submitting, "cannot submit another native open during attempt registration");
    KJ_REQUIRE(state.lastSequence != std::numeric_limits<uint64_t>::max(), "native attempt sequence exhausted");
    auto self = std::move(open.session);
    auto request = kj::mv(open.request);
    auto* delivery = request.is<ExecutionDeliverRequest>() ? &request.get<ExecutionDeliverRequest>() : nullptr;
    const uint64_t tree = delivery ? delivery->getObjectTree() : 0;
    const uint64_t resident = delivery ? delivery->getResidentInstance() : 0;
    const bool method = delivery && delivery->getAction().isMethod();
    const bool inlineGet = delivery && delivery->getInlineGet();
    const bool inlineMethod = delivery && delivery->getInlineMethod();
    const bool ingressHttp = !delivery && request.get<ExecutionOpenRequest>().getIngressHttp();
    auto wireAttempt = delivery ? delivery->getAttempt() : request.get<ExecutionOpenRequest>().getAttempt();
    auto attempt = NativeExecutionAttempt{state.endpoint, kj::str(wireAttempt.getInvocationId()), ++state.lastSequence};
    attempt.endpoint.write(wireAttempt.initEndpoint());
    wireAttempt.setSequence(attempt.sequence);
    state.submitting = true;
    KJ_DEFER(state.submitting = false);
    registerAttempt(attempt);
    auto receive = [self = std::move(self), attempt = kj::mv(attempt), values = kj::mv(open.values),
                       upgrade = std::move(open.upgrade), ingressHttp, tree, resident, method, inlineGet, inlineMethod](auto response) mutable
        -> NativeExecutionOpenResult {
      auto result = response.getResult();
      auto receipt = result.getAttempt();
      KJ_REQUIRE(attempt.matches(receipt),
          "native execution receipt belongs to a different attempt");
      if (result.isPrepared()) {
        auto prepared = result.getPrepared();
        const auto objectTree = prepared.getObjectTree();
        const auto instance = prepared.getResidentInstance();
        if (tree != 0) {
          // Match the submitted receiver, even if a newer receipt has since
          // advanced the session hint. A malformed reply is never a refusal.
          KJ_REQUIRE(objectTree == tree && instance == resident && prepared.getBudgetAccepted() &&
              !prepared.hasDispatcher() && !prepared.getDirectMessages() &&
              prepared.hasHttp() == (!method && !prepared.hasHttpValue()) &&
              (!prepared.hasHttpValue() || (inlineGet && !method)) &&
              prepared.hasMethod() == (method && !prepared.hasMethodValue()) &&
              (!prepared.hasMethodValue() || (inlineMethod && method)) &&
              prepared.hasSession() == method,
              "invalid native object delivery receipt");
          if (prepared.hasHttpValue()) {
            static const bool trace = std::getenv("COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST") != nullptr;
            if (trace) fprintf(stderr, "[native-value-test] %llu %llu\n",
                (unsigned long long)tree, (unsigned long long)attempt.sequence);
            auto http = kj::heap<CompletedGet>(prepared.getHttpValue()).attach(kj::mv(response));
            return NativeExecutionPrepared{kj::heap<DeliveredHttp>(kj::mv(http)), true,
                instance, kj::none, objectTree};
          }
          if (prepared.hasMethodValue()) {
            auto value = prepared.getMethodValue();
            KJ_REQUIRE(short_method::inlineResult(value), "invalid completed method value");
            auto credit = self->bulk->reservePacked(value.totalSize().wordCount * sizeof(capnp::word), 1, false);
            auto target = capnp::reverseMembrane(value.getCallPipeline(),
                kj::refcounted<native::ValueMembrane>(self->bulk, prepared.getInlineJsValues()));
            auto session = prepared.getSession();
            auto answer = kj::heap<CompletedMethod>(value, kj::mv(target))
                .attach(kj::mv(response), kj::mv(credit));
            auto dispatcher = kj::heap<binding_rpc::PreparedRpcDispatcher>(kj::mv(answer), kj::mv(session));
            static const bool trace = std::getenv("COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST") != nullptr;
            if (trace) fprintf(stderr, "[native-method-value-test] %llu %llu\n",
                (unsigned long long)tree, (unsigned long long)attempt.sequence);
            return NativeExecutionPrepared{self->retainInvocation(kj::mv(dispatcher)), true,
                instance, kj::none, objectTree};
          }
          if (method) {
            // Only the original result pusher crosses this hop. Keep the
            // ordinary JS codec for the continuation, pipeline and externals.
            auto target = prepared.getMethod();
            if (self->bulk) target = capnp::reverseMembrane(kj::mv(target),
                kj::refcounted<native::ValueMembrane>(self->bulk, prepared.getInlineJsValues()));
            auto dispatcher = kj::heap<binding_rpc::PreparedRpcDispatcher>(
                kj::heap<short_method::Resume>(kj::mv(target)), prepared.getSession());
            return NativeExecutionPrepared{self->retainInvocation(kj::mv(dispatcher)),
                prepared.getBudgetAccepted(), instance, kj::none, objectTree};
          }
        } else {
          KJ_REQUIRE(!prepared.hasHttpValue() && !prepared.hasMethodValue() && !prepared.hasMethod() && !prepared.hasSession() &&
              (objectTree == 0 || (self->execution->durable && instance != 0)),
              "unexpected native object delivery fields on open");
        }
        if (prepared.hasHttp()) {
          KJ_REQUIRE((ingressHttp || tree != 0) && !prepared.hasDispatcher(),
              "unexpected or ambiguous HTTP execution receipt");
          if (prepared.getDirectMessages()) {
            KJ_REQUIRE(upgrade != nullptr, "unoffered native WebSocket delivery");
            upgrade->directMessages = true;
          }
          auto http = prepared.getHttp();
          // The typed HTTP contract has no JS targets. Keep session lifetime
          // protection without installing the JS codec on body callbacks.
          http = capnp::membrane(kj::mv(http), kj::refcounted<InvocationLifetime>(self->use()));
          if (self->bulk) http = kj::heap<native::HttpBridge>(
              kj::mv(http), self->bulk, native::HttpSide::DIALER, std::move(upgrade));
          if (tree != 0) {
            return NativeExecutionPrepared{kj::heap<DeliveredHttp>(kj::mv(http)), prepared.getBudgetAccepted(),
                instance, kj::none, objectTree};
          }
          return NativeExecutionPrepared{nullptr, prepared.getBudgetAccepted(),
              instance, kj::mv(http), 0, prepared.getResidentHttpReady()};
        }
        // A legacy peer ignores ingressHttp. Consume the same prepared event,
        // never issue another open when the HTTP field is absent.
        KJ_REQUIRE(prepared.hasDispatcher(), "native execution receipt is missing its dispatcher");
        auto dispatcher = prepared.getDispatcher();
        // A legacy execution process may return a dispatcher for a typed offer.
        if (self->bulk && !values.get()) values = kj::refcounted<native::ValueMembrane>(self->bulk, prepared.getInlineJsValues());
        if (values.get() != nullptr) dispatcher = capnp::reverseMembrane(kj::mv(dispatcher), kj::mv(values));
        dispatcher = self->retainInvocation(kj::mv(dispatcher));
        if (self->bulk) dispatcher = kj::heap<SharedDispatcher>(kj::mv(dispatcher), self->bulk, std::move(upgrade));
        return NativeExecutionPrepared{kj::mv(dispatcher), prepared.getBudgetAccepted(), instance, kj::none, objectTree};
      }
      KJ_REQUIRE(result.isRefused(), "native execution receipt has no disposition");
      auto refused = result.getRefused();
      using Reason = v1::rpc::NativeExecutionRefusal;
      const auto owner = refused.getOwner();
      const auto resource = refused.getResource();
      switch (refused.getReason()) {
        case Reason::CAPACITY:
          KJ_REQUIRE(owner > v1::rpc::NativeResourceOwner::UNSPECIFIED && owner <= v1::rpc::NativeResourceOwner::MAILBOX &&
              resource > v1::rpc::NativeResource::UNSPECIFIED && resource <= v1::rpc::NativeResource::RESIDENT_OBJECTS,
              "native capacity refusal did not name a known owner and resource");
          break;
        case Reason::UNAVAILABLE:
        case Reason::LEASE_EXPIRED:
        case Reason::STORAGE_CLOSE_UNCONFIRMED:
        case Reason::FENCED:
        case Reason::RETIRING:
          break;
        case Reason::LOAD_PACKAGE_UNAVAILABLE:
        case Reason::LOAD_EVALUATION_FAILED:
        case Reason::LOAD_LIMIT_EXCEEDED:
        case Reason::WAL_UNAVAILABLE:
        case Reason::INVALID_DURABLE_ROUTE:
          KJ_REQUIRE(self->execution->durable, "received a durable refusal on an ordinary execution session");
          KJ_REQUIRE(owner == v1::rpc::NativeResourceOwner::UNSPECIFIED &&
              resource == v1::rpc::NativeResource::UNSPECIFIED,
              "native durable refusal carried unexpected capacity fields");
          break;
        default:
          KJ_FAIL_REQUIRE("native execution receipt has an unknown refusal");
      }
      return NativeExecutionRefused{refused.getReason(), owner, resource};
    };
    auto sent = delivery ? delivery->send().then(kj::mv(receive))
                         : request.get<ExecutionOpenRequest>().send().then(kj::mv(receive));
    if (!state.submittedOpen) {
      state.submittedOpen = true;
      if (state.firstSubmission.get() != nullptr) {
        state.firstSubmission->fulfill();
        state.firstSubmission = nullptr;
      }
    }
    return sent;
  }

  capnp::Capability::Client startRpc(capnp::ReaderOptions options, bool observeWrites = false) {
    KJ_REQUIRE(rpc.get() == nullptr, "native RPC session is already established");
    rpc = observeWrites ? kj::heap<CoarseTwoPartyClient>(stream(), options, writes)
                        : kj::heap<CoarseTwoPartyClient>(stream(), options);
    bootstrap = rpc->bootstrap();
    return bootstrap;
  }

  class InvocationLifetime final: public capnp::MembranePolicy, public kj::Refcounted {
  public:
    explicit InvocationLifetime(Use session): session(std::move(session)) {}
    kj::Maybe<capnp::Capability::Client> inboundCall(uint64_t, uint16_t, capnp::Capability::Client) override {
      return kj::none;
    }
    kj::Maybe<capnp::Capability::Client> outboundCall(uint64_t, uint16_t, capnp::Capability::Client) override {
      return kj::none;
    }
    kj::Own<capnp::MembranePolicy> addRef() override { return kj::addRef(*this); }
  private:
    Use session;
  };

  struct ExecutionState {
    explicit ExecutionState(NativeExecutionEndpoint endpoint, bool durable): endpoint(endpoint), durable(durable) {}
    NativeExecutionEndpoint endpoint;
    const bool durable;
    uint64_t lastSequence = 0;
    uint64_t residentSequence = 0;
    uint64_t residentInstance = 0;
    std::string residentRoute;
    bool submittedOpen = false;
    kj::Own<kj::PromiseFulfiller<void>> firstSubmission;
    bool submitting = false;
    bool draining = false;
    // This cap covers pending opens. ByteStream controllers retain their own windows.
    std::shared_ptr<NativeExecutionByteBudget> openBytes =
        std::make_shared<NativeExecutionByteBudget>(OPEN_WRITE_LIMIT);
  };

  NativeSessionIdleState idleState;
  kj::Own<kj::AsyncIoStream> socket;
  RpcWriteObservation writes;
  std::vector<std::pair<kj::Own<NativeExecutionByteCredit>, kj::Own<NativeExecutionByteCredit>>> failedOpens;
  kj::Own<CoarseTwoPartyClient> rpc;
  capnp::Capability::Client bootstrap = nullptr;
  kj::Own<ExecutionState> execution;
  std::shared_ptr<native::BulkTransport> bulk;
  bool registering = false;
};

}  // namespace coworkerd
