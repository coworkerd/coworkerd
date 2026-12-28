#include "native-execution-transport.h"
#include "durable-budget-registry.h"
#include "request-lease.h"
#include "rpc-error.h"
#include "support.h"
#include "json.h"
#include "event-loop.h"
#include <capnp/compat/json.h>
#include <algorithm>
#include <chrono>
#include <cmath>
#include <sys/socket.h>
#include <unistd.h>

namespace coworkerd {
namespace {
constexpr char NATIVE_NODE_CAPACITY[] = "NATIVE_NODE_CAPACITY";
constexpr char NATIVE_REGISTRATION_PREFACE_EXPIRED[] = "NATIVE_REGISTRATION_PREFACE_EXPIRED";
double mono() { return std::chrono::duration<double, std::milli>(
    std::chrono::steady_clock::now().time_since_epoch()).count(); }
uint64_t nativeEndpointBytes(int fd) {
  auto socketBuffer = [fd](int option) {
    int bytes = 0;
    socklen_t size = sizeof(bytes);
    KJ_SYSCALL(getsockopt(fd, SOL_SOCKET, option, &bytes, &size));
    KJ_REQUIRE(size == sizeof(bytes) && bytes > 0, "invalid Unix socket buffer size");
    return uint64_t(bytes);
  };
  // One cap for read-ahead, registration metadata, and the initial RPC tables.
  return (128ull << 10) + socketBuffer(SO_SNDBUF) + socketBuffer(SO_RCVBUF);
}
std::string escape(const std::string& value) {
  std::string result;
  for (auto ch : value) {
    if (ch == '"' || ch == '\\') result += '\\';
    if (ch == '\n') result += "\\n";
    else if (ch == '\r') result += "\\r";
    else if (static_cast<unsigned char>(ch) < 0x20) { char code[8]; snprintf(code, sizeof code, "\\u%04x", ch); result += code; }
    else result += ch;
  }
  return result;
}
}  // namespace

namespace {
class ReturnedBudgetLifetime final: public v1::rpc::InvocationBudgetLifetime::Server {
public:
  explicit ReturnedBudgetLifetime(ExecutionBudgetReturns::Token token): token(std::move(token)) {}
private:
  ExecutionBudgetReturns::Token token;
};
}  // namespace

capnp::Capability::Client newExecutionBudgetToken(ExecutionBudgetReturns::Token token) {
  return kj::heap<ReturnedBudgetLifetime>(std::move(token));
}

OpenEvent NativeExecutionTransport::openGranted(ExecutionGrant grant,
    std::shared_ptr<capnp::MallocMessageBuilder> localProps,
    std::shared_ptr<RequestLease> localLease, std::function<void()> afterReport) {
  KJ_REQUIRE(!grant.direct && grant.nativeStart.has_value() && grant.budgetReturn.has_value() &&
      (!grant.threadedSql || threadedDurable),
      "native transport requires reserved start and budget returns");
  KJ_REQUIRE(grant.destinationMatches() && grant.destination == destination &&
      grant.nodeIncarnation != nullptr && grant.nodeIncarnation == executionIncarnation,
      "native execution grant names another destination or incarnation publication");
  KJ_REQUIRE(durableControl == grant.destination->durableControl &&
      threadedDurable == (durableControl != nullptr), "grant has another durable parent channel");
  auto matches = [&](ExecutionReturnId id) {
    return id.invocationSequence == grant.invocationSequence && id.leaseGeneration == grant.leaseGeneration &&
        id.processGeneration == grant.processGeneration;
  };
  const auto id = grant.nativeStart->identity();
  KJ_REQUIRE(matches(id) && matches(grant.budgetReturn->identity()) &&
      grant.clientState && grant.clientState->identity() == id,
      "native execution grant contains another operation's returns or client state");
  auto source = std::move(*grant.nativeStart).activate();
  auto flush = [afterReport = std::move(afterReport)] { if (afterReport) afterReport(); };
  auto submitted = [source, flush] { source->submitted(); flush(); };
  auto admitted = [source, flush] { source->admitted(); flush(); };
  auto refused = [source, flush](PreExecutionRefusal reason, kj::StringPtr message) {
    source->refused(reason, message); flush();
  };
  auto outcomes = [source, flush](const NativeOpenSnapshot& snapshot) { source->outcomes(snapshot); flush(); };
  auto operation = std::make_shared<NativeExecutionState>(std::move(grant.invocationId),
      grant.processGeneration, std::make_shared<NativeInvocationOutcomes>(), grant.ordinaryCpuHeadroom,
      std::make_shared<NativeExecutionLifetime>(std::move(grant.clientState)),
      std::move(admitted), std::move(outcomes),
      [source, flush] { source->neverSubmitted(); flush(); });
  kj::Maybe<capnp::Capability::Client> budget;
  std::shared_ptr<ExecutionBudgetReturns::Token> transferred;
  if (threadedDurable) transferred = std::make_shared<ExecutionBudgetReturns::Token>(std::move(*grant.budgetReturn));
  else budget = newExecutionBudgetToken(std::move(*grant.budgetReturn));
  auto ordinary = threadedDurable ? nullptr : operation->lifetime;
  auto sqlLifetime = grant.threadedSql ? operation->lifetime : nullptr;
  auto result = open(std::move(grant.descriptor), std::move(localProps),
      kj::mv(budget), std::move(submitted), std::move(refused),
      grant.threadedSql, localLease, std::move(operation), {}, std::move(transferred));
  result.ordinary = ordinary;
  if (sqlLifetime) result.sqlClientDisconnected = [sqlLifetime] { sqlLifetime->sqlClientDisconnected(); };
  result.httpEvents.responseStarted = [source, flush] { source->httpResponseStarted(); flush(); };
  result.httpEvents.requestFinished = [source, flush] { source->httpRequestFinished(); flush(); };
  result.httpEvents.durable = threadedDurable;
  result.httpEvents.outcome = [source, flush](uint status, kj::StringPtr code) {
    source->httpOutcome(status, code); flush();
  };
  if (localLease) {
    const bool reportLease = grant.reportRequestLease;
    result.responseCompleted = [source, flush, localLease, reportLease](int64_t at) {
      if (reportLease) {
        source->responseEnded(at);
        localLease->beginDrainAt(kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS);
      }
      flush();
    };
    result.requestReleased = [source, flush, localLease, reportLease](int64_t at) {
      if (reportLease) {
        source->requestReleased(at);
        localLease->abandonAt(kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS);
      }
      flush();
    };
  }
  return result;
}

// An ordinary invocation's RPC export keeps its connection alive through its existing drain.
// Durable objects report drain independently over the generation's parent socket.
class ThreadedBudgetLifetime final: public v1::rpc::InvocationBudgetLifetime::Server {
public:
  ThreadedBudgetLifetime(NativeRpcSession::Use connection, capnp::Capability::Client token)
      : connection(std::move(connection)), token(kj::mv(token)) {}
private:
  NativeRpcSession::Use connection;
  capnp::Capability::Client token;
};

class NativeLeaseControl final: public v1::rpc::NativeLeaseControl::Server {
public:
  NativeLeaseControl(std::shared_ptr<RequestLease> lease, std::shared_ptr<NativeExecutionLifetime> lifetime,
      kj::Own<kj::PromiseFulfiller<void>> released, NativeRpcSession::Use session)
      : session(std::move(session)), lease(std::move(lease)), lifetime(std::move(lifetime)), released(kj::mv(released)) {}
  using Wire = v1::rpc::NativeLeaseControl;
  ~NativeLeaseControl() noexcept(false) {
    // A process exit or lost RPC link may prevent the explicit end message.
    if (adopted && !finished) {
      if (auto endpoint = lifetime->socket.lock()) endpoint->endSocket(Wire::SocketEnd::DISCONNECTED);
    }
    stopWatchingRequest();
  }
  kj::Promise<void> adoptWebSocket(AdoptWebSocketContext context) override {
    KJ_REQUIRE(!offered && context.getParams().hasOwner(), "invalid WebSocket adoption");
    offered = true;
    if (auto endpoint = lifetime->socket.lock()) {
      auto ready = endpoint->adoptSocket(context.getParams().getOwner());
      context.releaseParams();
      endpoint.reset();
      adopted = co_await kj::mv(ready);
    }
    if (adopted) {
      // Only the endpoint can now cancel a connected socket. End the
      // pre-receipt watcher and drop the HTTP lease, not the budget token.
      stopWatchingRequest();
      lease.reset();
    }
    context.getResults().setAccepted(adopted);
  }
  kj::Promise<void> finishWebSocket(FinishWebSocketContext context) override {
    KJ_REQUIRE(adopted && !finished, "unexpected WebSocket terminal result");
    finished = true;
    if (auto endpoint = lifetime->socket.lock()) endpoint->endSocket(context.getParams().getEnd());
    return kj::READY_NOW;
  }
  kj::Promise<void> whenEnded(WhenEndedContext) override {
    if (adopted) return kj::NEVER_DONE;
    return lease->whenClosed().then([lifetime = lifetime]() -> kj::Promise<void> {
      if (lifetime->isWebSocketUpgraded()) return kj::NEVER_DONE;
      return kj::READY_NOW;
    });
  }
private:
  void stopWatchingRequest() {
    if (released.get() && released->isWaiting()) released->fulfill();
    released = nullptr;
  }
  bool offered = false, adopted = false, finished = false;
  NativeRpcSession::Use session;
  std::shared_ptr<RequestLease> lease;
  std::shared_ptr<NativeExecutionLifetime> lifetime;
  kj::Own<kj::PromiseFulfiller<void>> released;
};

// Match the child's registry identity before the child chooses a loop. The
// prefix carries only this fingerprint, never any descriptor fields.
static kj::String ordinaryRoutingKey(capnp::JsonCodec& codec, capnp::JsonValue::Reader descriptor) {
  auto plan = json::field(descriptor, "rootPlan");
  auto selection = json::field(descriptor, "rootSelection");
  auto fingerprint = json::field(plan, "versionFingerprint");
  KJ_REQUIRE(fingerprint.isString(), "missing ordinary Worker revision");
  auto identity = kj::str(
      codec.encodeRaw(json::field(descriptor, "workerId")), "\n",
      codec.encodeRaw(json::field(descriptor, "versionId")), "\n",
      codec.encodeRaw(json::field(descriptor, "definitionHash")), "\n",
      codec.encodeRaw(fingerprint), "\n",
      codec.encodeRaw(json::field(selection, "durableObjectBindings")), "\n",
      codec.encodeRaw(json::field(descriptor, "nativeNamespaces")));
  return kj::str(sha256Hex(std::string_view(identity.begin(), identity.size())).c_str());
}

// Keep the invocation and its independently selected targets. The resident
// already owns the environment and binding definitions. Preserve unknown
// fields by default, and keep the fingerprint and namespace inputs used to
// recompute the ordinary routing key on the receiving side. This deliberately
// cannot pass the full plan checks if it ever reaches the cold loader.
static std::string residentDescriptor(capnp::JsonValue::Reader root) {
  auto retained = [](kj::StringPtr name) {
    return name != "variables" && name != "secrets" && name != "mainModule" &&
        name != "compatibilityDate" && name != "compatibilityFlags";
  };
  uint count = 0;
  for (auto entry: root.getObject()) count += retained(entry.getName());
  capnp::MallocMessageBuilder message(192);
  auto compact = message.initRoot<capnp::JsonValue>();
  auto members = compact.initObject(count);
  uint pos = 0;
  for (auto entry: root.getObject()) {
    if (!retained(entry.getName())) continue;
    auto output = members[pos++];
    output.setName(entry.getName());
    if (entry.getName() == "rootPlan") {
      auto revision = output.initValue().initObject(1)[0];
      revision.setName("versionFingerprint");
      revision.setValue(json::field(entry.getValue(), "versionFingerprint"));
    } else {
      output.setValue(entry.getValue());
    }
  }
  return json::encodeCompact(compact.asReader());
}

void NativeExecutionTransport::forgetSharedRoute(std::string_view route, uint64_t session) {
  auto at = sharedSessionRoutes.find(route);
  if (at == sharedSessionRoutes.end() || at->second.session != session) return;
  auto& execution = sharedExecutions.at(session);
  const auto recent = at->second.recent;
  sharedSessionRoutes.erase(at);
  execution.routeBytes -= sharedRouteBytes(*recent);
  execution.routes.erase(recent);
}

void NativeExecutionTransport::rememberSharedRoute(std::string key, uint64_t session) {
  if (auto old = sharedSessionRoutes.find(key); old != sharedSessionRoutes.end())
    forgetSharedRoute(key, old->second.session);
  auto& execution = sharedExecutions.at(session);
  auto &routes = execution.routes;
  routes.push_front(std::move(key));
  auto rollback = kj::defer([&] { routes.pop_front(); });
  const auto bytes = sharedRouteBytes(routes.front());
  if (bytes > SHARED_ROUTE_BYTES_PER_SESSION) return;
  while (execution.routeBytes + bytes > SHARED_ROUTE_BYTES_PER_SESSION) {
    forgetSharedRoute(routes.back(), session);
  }
  KJ_ASSERT(sharedSessionRoutes.emplace(routes.front(), SharedRoute{session, routes.begin()}).second);
  execution.routeBytes += bytes;
  rollback.cancel();
}

kj::Promise<NativeRpcSession::Use> NativeExecutionTransport::findSharedSession(
    std::string key, kj::String route, uint64_t generation, uint64_t fencedSession,
    kj::Maybe<kj::TimePoint> durableDeadline) {
  auto incarnation = executionIncarnation->read();
  if (incarnation.empty() || isRetiring()) co_return ExecutionSession{};
  key = incarnation + "\n" + key;
  if (auto found = sharedSessionRoutes.find(key); found != sharedSessionRoutes.end() && found->second.session != fencedSession) {
    auto& execution = sharedExecutions.at(found->second.session);
    if (!execution.socket->isDraining()) {
      auto& routes = execution.routes;
      routes.splice(routes.begin(), routes, found->second.recent);
      co_return execution.socket->use();
    }
    if (threadedDurable) co_return ExecutionSession{};
  }
  auto registration = std::pair(key, fencedSession);
  std::shared_ptr<PendingRegistration> pending;
  if (auto opening = pendingSharedSessions.find(registration); opening != pendingSharedSessions.end()) {
    traceSharedTransport("registration-join");
    pending = opening->second;
  } else {
    pending = std::make_shared<PendingRegistration>();
    pending->bytes = kj::heap<NativeExecutionByteCredit>(sharedMemory, NativeExecutionBytes::REGISTRATION,
        1024 + 4 * key.size() + route.size());
    if (!pending->bytes->isAcquired())
      kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(OVERLOADED, "node registration memory"), NATIVE_NODE_CAPACITY));
    KJ_ASSERT(pendingSharedSessions.emplace(registration, pending).second);
    auto clear = [this, registration, pending] {
      auto current = pendingSharedSessions.find(registration);
      if (current != pendingSharedSessions.end() && current->second == pending)
        pendingSharedSessions.erase(current);
      pending->bytes = nullptr;
    };
    auto registrationWork = registerSharedSession(std::move(key), kj::mv(route), incarnation, generation, fencedSession);
    KJ_IF_SOME(deadline, durableDeadline) {
      // A new home can reserve placement using the lease in this preface.
      // If that lease ends, callers with time left can register again with
      // their own preface. Each caller still withdraws at its own deadline.
      registrationWork = kj::mv(registrationWork).exclusiveJoin(timer->atTime(deadline).then([]() -> ExecutionSession {
        throw tagRpcError(KJ_EXCEPTION(DISCONNECTED, "native registration preface expired"),
            NATIVE_REGISTRATION_PREFACE_EXPIRED);
      }));
    }
    tasks.add(pending->registration.wrap(kj::mv(registrationWork))
        .then([clear, pending](ExecutionSession socket) {
      clear();
      pending->signal.fulfiller->fulfill(std::move(socket));
    }, [clear, pending](kj::Exception&& error) {
      clear();
      pending->signal.fulfiller->reject(kj::mv(error));
    }));
  }
  ++pending->waiters;
  auto withdraw = kj::defer([&] {
    if (--pending->waiters != 0) return;
    auto current = pendingSharedSessions.find(registration);
    if (current != pendingSharedSessions.end() && current->second == pending) {
      pendingSharedSessions.erase(current);
      pending->registration.cancel("the last native registration waiter withdrew");
    }
  });
  auto socket = co_await pending->result.addBranch();
  if (isRetiring() || executionIncarnation->read() != incarnation) co_return ExecutionSession{};
  co_return socket;
}

kj::Promise<NativeRpcSession::Use> NativeExecutionTransport::registerSharedSession(
    std::string key, kj::String route, std::string incarnation, uint64_t generation, uint64_t fencedSession, bool reuseRegistered) {
  auto credit = kj::heap<InvocationSocketCredit>(nativeSockets, InvocationSocket::NATIVE);
  if (!credit->isAcquired())
    kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(OVERLOADED, "node descriptors"), NATIVE_NODE_CAPACITY));
  auto socket = NativeRpcSession::create(*deferredDeletes);
  auto registrationUse = socket->use();
  NativeExecutionEndpoint endpoint{};
  try {
    if (threadedDurable) {
      if (const auto* gate = std::getenv("COWORKERD_NATIVE_SHARED_HOLD_REGISTRATION_FOR_TEST");
          gate && access(gate, F_OK) == 0) {
        traceSharedTransport("registration-held");
        const auto deadline = timer->now() + 5 * kj::SECONDS;
        do {
          KJ_REQUIRE(timer->now() < deadline, "native shared registration test gate timed out");
          co_await timer->afterDelay(5 * kj::MILLISECONDS);
        } while (access(gate, F_OK) == 0);
      }
    }
    const auto ordinaryLimit = timer->now() + REQUEST_DRAIN_LIMIT;
    auto connecting = connectNative(kj::mv(credit));
    if (!threadedDurable) connecting = timer->timeoutAt(ordinaryLimit, kj::mv(connecting));
    auto stream = co_await connecting;
    auto memory = kj::heap<NativeExecutionByteCredit>(sharedMemory, NativeExecutionBytes::SESSION,
        nativeEndpointBytes(KJ_REQUIRE_NONNULL(stream->getFd())));
    if (!memory->isAcquired())
      kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(OVERLOADED, "node native session memory"), NATIVE_NODE_CAPACITY));
    socket->setStream(kj::mv(stream).attach(kj::mv(memory)));
    capnp::ReaderOptions options;
    options.traversalLimitInWords = (64ull << 20) / sizeof(capnp::word);
    const NativeExecutionEndpoint requested{nodeOwner, std::move(incarnation), generation, 0, 0, 0};
    traceSharedTransport("register");
    const auto fenced = sharedExecutions.find(fencedSession);
    const auto excluded = !threadedDurable && fenced != sharedExecutions.end()
        ? fenced->second.endpoint.executionOwner : 0;
    const auto excludedIncarnation = excluded == 0 ? 0 : fenced->second.endpoint.executionIncarnation;
    auto registering = socket->registerExecution(
        options, destination->identity.c_str(), requested, route, threadedDurable, excluded, excludedIncarnation, reuseRegistered);
    if (!threadedDurable) registering = timer->timeoutAt(ordinaryLimit, kj::mv(registering));
    auto confirmed = co_await registering;
    if (confirmed == kj::none || isRetiring() || executionIncarnation->read() != requested.nodeIncarnation)
      co_return ExecutionSession{};
    auto& registration = KJ_ASSERT_NONNULL(confirmed);
    endpoint = std::move(registration.endpoint);
    // Durable registration binds the exact route again, even if the owner
    // keeps its session. Ordinary registration must replace the fenced copy.
    if (!threadedDurable && endpoint.sessionIncarnation == fencedSession)
      co_return ExecutionSession{};
    if (registration.reuseRegisteredSession) {
      auto existing = sharedExecutions.find(endpoint.sessionIncarnation);
      if (existing == sharedExecutions.end() || existing->second.endpoint != endpoint ||
          existing->second.socket->isDraining()) {
        // The process can still name a session evicted on this loop before it
        // observes the old stream's end. Re-register once without reuse; no
        // invocation has been submitted by either registration.
        if (!reuseRegistered) co_return ExecutionSession{};
        co_return co_await registerSharedSession(std::move(key), kj::mv(route),
            requested.nodeIncarnation, generation, fencedSession, false);
      }
      rememberSharedRoute(std::move(key), endpoint.sessionIncarnation);
      co_return existing->second.socket->use();
    }
  } catch (const kj::Exception& error) {
    const auto code = rpcFailureCode(error);
    if (code == NATIVE_NODE_CAPACITY || code == NATIVE_REGISTRATION_CAPACITY ||
        code == NATIVE_REGISTRATION_UNAVAILABLE || code == NATIVE_REGISTRATION_UNCERTAIN) throw;
    if (descriptorLimitError(error))
      kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(OVERLOADED, "node descriptors"), NATIVE_NODE_CAPACITY));
    co_return ExecutionSession{};
  }
  const auto id = endpoint.sessionIncarnation;
  socket->enableBulkTransfer(sharedMemory);
  KJ_REQUIRE(sharedExecutions.emplace(id, SharedExecution{std::move(endpoint), socket, {}}).second,
      "duplicate live native execution session");
  std::weak_ptr<NativeRpcSession> expected = socket;
  if (!threadedDurable && idleSessions) {
    socket->enableIdleCache(idleSessions, [owner = weak_from_this(), id, expected] {
      if (auto transport = owner.lock()) transport->forgetSharedExecution(id, expected);
    });
  }
  tasks.add(socket->onDisconnect().then([this, id, expected, identity = sharedExecutions.at(id).endpoint] {
    if (durableControl) durableControl->cancelSessionSql(identity);
    forgetSharedExecution(id, expected);
  }));
  tasks.add(socket->observeDrain([durable = threadedDurable, id, generation] {
    if (traceNativeSessions()) {
      fprintf(stderr, "[native-shared-drain-test] notified %s generation=%llu session=%llu\n",
          durable ? "durable" : "ordinary", (unsigned long long)generation, (unsigned long long)id);
    }
  }).then([this, id, expected] {
    forgetSharedExecution(id, expected);
  }, [this, id, expected](kj::Exception&&) {
    forgetSharedExecution(id, expected);
  }));
  if (!threadedDurable) {
    // Only the source loop knows whether it actually issued an Open.
    // Release an abandoned registration without risking an unread Open.
    auto expires = timer->afterDelay(REQUEST_DRAIN_LIMIT).then([this, id, expected] {
      if (auto active = expected.lock(); active && active->abandonUnopened())
        forgetSharedExecution(id, expected);
    });
    tasks.add(kj::mv(expires).exclusiveJoin(socket->whenFirstOpenSubmitted())
        .exclusiveJoin(socket->onDisconnect()).catch_([](kj::Exception&&) {}));
  }
  rememberSharedRoute(std::move(key), id);
  co_return std::move(registrationUse);
}

void NativeExecutionTransport::forgetSharedExecution(uint64_t id, const std::weak_ptr<NativeRpcSession>& expected) {
  auto at = sharedExecutions.find(id);
  if (at == sharedExecutions.end() || at->second.socket != expected.lock()) return;
  while (!at->second.routes.empty()) forgetSharedRoute(at->second.routes.back(), id);
  at->second.socket->disableIdleCache();
  sharedExecutions.erase(at);
}

static v1::rpc::NativeExecutionRefusal localOpenRefusal(PreExecutionRefusal refusal) {
  using Reason = v1::rpc::NativeExecutionRefusal;
  switch (refusal) {
    case PreExecutionRefusal::NONE: return Reason::UNSPECIFIED;
    case PreExecutionRefusal::CAPACITY: return Reason::CAPACITY;
    case PreExecutionRefusal::STORAGE_CLOSE_UNCONFIRMED: return Reason::STORAGE_CLOSE_UNCONFIRMED;
    case PreExecutionRefusal::UNAVAILABLE: return Reason::UNAVAILABLE;
    case PreExecutionRefusal::RETIRING: return Reason::RETIRING;
    case PreExecutionRefusal::LEASE_EXPIRED: return Reason::LEASE_EXPIRED;
    case PreExecutionRefusal::LOAD_PACKAGE_UNAVAILABLE: return Reason::LOAD_PACKAGE_UNAVAILABLE;
    case PreExecutionRefusal::LOAD_EVALUATION_FAILED: return Reason::LOAD_EVALUATION_FAILED;
    case PreExecutionRefusal::LOAD_LIMIT_EXCEEDED: return Reason::LOAD_LIMIT_EXCEEDED;
    case PreExecutionRefusal::WAL_UNAVAILABLE: return Reason::WAL_UNAVAILABLE;
    case PreExecutionRefusal::INVALID_DURABLE_ROUTE: return Reason::INVALID_DURABLE_ROUTE;
  }
  KJ_UNREACHABLE;
}

kj::Promise<v1::rpc::EventDispatcher::Client> NativeExecutionTransport::openThreaded(std::string ownedDescriptor,
    std::shared_ptr<capnp::MallocMessageBuilder> nativeProps, kj::Maybe<capnp::Capability::Client> budgetLifetime,
    std::function<void()> onDispatched, std::function<void(PreExecutionRefusal, kj::StringPtr)> onRefused,
    kj::Own<kj::PromiseFulfiller<void>> ready, kj::Own<kj::PromiseFulfiller<PreExecutionRefusal>> refused,
    bool threadedSql, std::shared_ptr<RequestLease> lease, std::shared_ptr<NativeExecutionState> operation,
    std::shared_ptr<ExecutionBudgetReturns::Token> transferredBudget) {
  auto cancelled = kj::defer([operation] {
    if (operation->openFinished) operation->openFinished(false);
  });
  auto finish = [&] {
    cancelled.cancel();
    if (operation->openFinished) operation->openFinished(true);
  };
  // The coroutine frame owns the payload. The view never outlives this send.
  const kj::StringPtr descriptor(ownedDescriptor.c_str(), ownedDescriptor.size());
  auto lifetime = shared_from_this();
  KJ_REQUIRE(deferredDeletes != nullptr);
  KJ_REQUIRE(destination != nullptr && destination->generation == operation->generation,
      "native operation has another process generation");
  ExecutionSession connection;
  using Outcome = NativeOpenAttempt::Outcome;
  const auto outcomes = operation->nativeOutcomes;
  auto publishOutcomes = operation->outcomeReporter();
  auto nextAttempt = [&]() -> NativeOpenAttempt* {
    if (!outcomes) return nullptr;
    KJ_ASSERT(outcomes->openCount < outcomes->opens.size());
    auto* attempt = &outcomes->opens[outcomes->openCount++];
    publishOutcomes();
    return attempt;
  };
  auto* attemptRecord = nextAttempt();
  bool everSubmitted = false;
  KJ_DEFER({
    if (attemptRecord && attemptRecord->outcome == Outcome::QUEUED)
      attemptRecord->outcome = Outcome::NOT_SENT;
    if (!everSubmitted) operation->noteNeverSent();
    publishOutcomes();
  });
  try {
    capnp::MallocMessageBuilder builder;
    capnp::JsonCodec codec;
    auto root = builder.initRoot<capnp::JsonValue>();
    codec.decodeRaw(descriptor.asArray(), root);
    const auto expiry = json::field(json::field(root.asReader(), "lease"), "expiresAtMonotonicMs");
    KJ_REQUIRE(expiry.isNumber() && std::isfinite(expiry.getNumber()) && expiry.getNumber() > 0 &&
        expiry.getNumber() < double(INT64_MAX) / 1000000, "invalid native invocation deadline");
    const auto remaining = std::max(expiry.getNumber() - mono(), 0.0);
    const auto waitMs = threadedDurable ? remaining : std::min(remaining,
        double(REQUEST_DRAIN_LIMIT / kj::MILLISECONDS));
    const auto registrationDeadline = timer->now() + int64_t(waitMs * 1000000) * kj::NANOSECONDS;
    const kj::Maybe<kj::TimePoint> ordinaryReceiptDeadline =
        threadedDurable ? kj::Maybe<kj::TimePoint>() : registrationDeadline;
    const kj::Maybe<kj::TimePoint> durableDeadline =
        threadedDurable ? registrationDeadline : kj::Maybe<kj::TimePoint>();
    const bool beganDuringDrain = lease && lease->wasAbandoned();
    auto maySubmit = [&] {
      return !lease || (!lease->isClosed() &&
          (!threadedDurable || beganDuringDrain || !lease->wasAbandoned()));
    };
    kj::String invocation;
    uint64_t envelopeBytes = descriptor.size();
    if (nativeProps) {
      for (auto segment: nativeProps->getSegmentsForOutput()) envelopeBytes += segment.asBytes().size();
    }
    if (threadedDurable) {
      const auto id = json::field(root.asReader(), "invocationId");
      if (id.isString()) invocation = kj::str(id.getString());
    }
    ExecutionSession shared;
    std::string sharedKey;
    kj::String sharedRoute;
    kj::Own<NativeExecutionByteCredit> waitingBytes;
    auto confirmRefusal = [&](PreExecutionRefusal reason, kj::StringPtr message = "") {
      if (attemptRecord && attemptRecord->outcome == Outcome::QUEUED) {
        attemptRecord->outcome = Outcome::NOT_SENT;
        attemptRecord->refusal = localOpenRefusal(reason);
      }
      publishOutcomes();
      onRefused(reason, message);
      if (refused.get() != nullptr) refused->fulfill(kj::mv(reason));
    };
    auto refuseCapacity = [&](kj::StringPtr message) {
      confirmRefusal(PreExecutionRefusal::CAPACITY, message);
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, message));
    };
    auto refuseEndedLease = [&]() {
      const kj::StringPtr reason = "request ended before native execution submission";
      confirmRefusal(PreExecutionRefusal::LEASE_EXPIRED, reason);
      return tagRpcError(KJ_EXCEPTION(DISCONNECTED, reason), "LEASE_EXPIRED");
    };
    auto refuseRegistrationDeadline = [&]() {
      if (threadedDurable) return refuseEndedLease();
      confirmRefusal(PreExecutionRefusal::UNAVAILABLE, "copy-lease-timeout");
      return tagRpcError(KJ_EXCEPTION(DISCONNECTED, "copy-lease-timeout"), "PROCESS_UNAVAILABLE");
    };
    auto recordAdmissionRefusal = [&](kj::StringPtr resource) {
      fprintf(stderr, "[durable-admission] {\"invocationId\":\"%s\",\"resource\":\"%s\"}\n",
          escape(invocation.cStr()).c_str(), resource.cStr());
    };
    auto findShared = [&](uint64_t fencedSession = 0) -> kj::Promise<ExecutionSession> {
      for (;;) {
        if (!maySubmit()) throw refuseEndedLease();
        if (timer->now() >= registrationDeadline) throw refuseRegistrationDeadline();
        auto registration = findSharedSession(
            sharedKey, kj::str(sharedRoute), operation->generation, fencedSession, durableDeadline);
        registration = kj::mv(registration).exclusiveJoin(timer->atTime(registrationDeadline).then([]() -> ExecutionSession {
          throw tagRpcError(KJ_EXCEPTION(DISCONNECTED, "native registration deadline expired"),
              "NATIVE_REGISTRATION_DEADLINE");
        }));
        if (lease) {
          registration = kj::mv(registration).exclusiveJoin(lease->whenPendingCallInterrupted().then(
              [this]() -> kj::Promise<ExecutionSession> {
            traceSharedTransport("registration-wait-canceled");
            return tagRpcError(
                KJ_EXCEPTION(DISCONNECTED, "request ended before native execution submission"), "LEASE_EXPIRED");
          }));
        }
        try {
          co_return co_await registration;
        } catch (const kj::Exception& error) {
          auto code = rpcFailureCode(error);
          if (code == NATIVE_REGISTRATION_PREFACE_EXPIRED) continue;
          if (code == "LEASE_EXPIRED") throw refuseEndedLease();
          if (code == "NATIVE_REGISTRATION_DEADLINE") throw refuseRegistrationDeadline();
          if (code == NATIVE_REGISTRATION_UNAVAILABLE) {
            confirmRefusal(PreExecutionRefusal::UNAVAILABLE, error.getDescription());
            throw tagRpcError(error.clone(), "PROCESS_UNAVAILABLE");
          }
          if (code == NATIVE_REGISTRATION_UNCERTAIN) {
            if (attemptRecord) attemptRecord->outcome = Outcome::UNCERTAIN;
            publishOutcomes();
            throw;
          }
          if (code != NATIVE_NODE_CAPACITY && code != NATIVE_REGISTRATION_CAPACITY) throw;
          if (threadedDurable) recordAdmissionRefusal(error.getDescription());
          refuseCapacity(error.getDescription());
        }
        KJ_UNREACHABLE;
      }
    };
    const auto loadCheck = json::field(root.asReader(), "loadCheck");
    const auto trial = json::field(root.asReader(), "trial");
    const bool preparation = trial.isBoolean() && trial.getBoolean();
    const bool sharedSql = threadedSql;
    const bool alarm = json::field(root.asReader(), "durableAlarm").isObject();
    const bool socketEvent = json::field(root.asReader(), "durableSocket").isObject();
    {
      auto raw = root.asReader();
      kj::String route;
      kj::String key;
      if (threadedDurable) {
        auto durable = json::field(raw, "durableTestRoute");
        route = codec.encodeRaw(durable);
        key = kj::str(codec.encodeRaw(json::field(durable, "namespaceId")), "\n",
            codec.encodeRaw(json::field(durable, "objectId")), "\n",
            codec.encodeRaw(json::field(durable, "dataEpoch")), "\n",
            codec.encodeRaw(json::field(durable, "shardEpoch")), "\n",
            codec.encodeRaw(json::field(durable, "openId")), "\n",
            codec.encodeRaw(json::field(durable, "definition")));
      } else {
        route = ordinaryRoutingKey(codec, raw);
        key = kj::str(route);
      }
      sharedKey.assign(key.begin(), key.size());
      sharedRoute = kj::mv(route);
      waitingBytes = kj::heap<NativeExecutionByteCredit>(sharedMemory, NativeExecutionBytes::WAITER,
          1024 + 2 * envelopeBytes + sharedKey.size() + sharedRoute.size());
      if (!waitingBytes->isAcquired()) {
        if (threadedDurable) recordAdmissionRefusal("node-waiter-memory");
        refuseCapacity("node waiter memory");
      }
      shared = co_await findShared();
      if (!maySubmit()) throw refuseEndedLease();
      if (shared) connection = shared;
      else waitingBytes = nullptr;
    }
    if (shared && !preparation) {
      if (const auto* fixture = std::getenv("COWORKERD_NATIVE_SHARED_HOLD_OPEN_FOR_TEST")) {
        auto gate = kj::str(fixture, threadedDurable ? ".durable" : ".ordinary");
        if (access(gate.cStr(), F_OK) == 0) {
          fprintf(stderr, "[native-shared-rotation-test] queued %s generation=%llu\n",
              operation->invocationId.c_str(), (unsigned long long)operation->generation);
          const auto deadline = timer->now() + 5 * kj::SECONDS;
          do {
            KJ_REQUIRE(timer->now() < deadline, "native shared rotation test gate timed out");
            co_await timer->afterDelay(5 * kj::MILLISECONDS);
          } while (access(gate.cStr(), F_OK) == 0);
        }
      }
    }
    auto refuseOwner = [&](kj::StringPtr reason, PreExecutionRefusal refusal = PreExecutionRefusal::UNAVAILABLE) {
      confirmRefusal(refusal, reason);
      kj::throwRecoverableException(tagRpcError(
          KJ_EXCEPTION(DISCONNECTED, reason), "PROCESS_UNAVAILABLE"));
    };
    if (!threadedDurable && !isRetiring() && shared && shared->isDraining()) {
      // Release the old owner before parking a request behind its join.
      connection.reset();
      shared.reset();
      shared = co_await findShared();
      connection = shared;
    }
    if (shared && shared->isDraining()) {
      if (traceNativeSessions()) {
        fprintf(stderr, "[native-shared-drain-test] blocked %s generation=%llu invocation=%s\n",
            threadedDurable ? "durable" : "ordinary", (unsigned long long)operation->generation,
            operation->invocationId.c_str());
      }
      refuseOwner("shared execution session is draining", PreExecutionRefusal::RETIRING);
    }
    if (isRetiring())
      refuseOwner("shared execution generation is retiring", PreExecutionRefusal::RETIRING);
    if (!shared)
      refuseOwner("native execution owner unavailable before submission");
    uint64_t budgetTicket = 0;
    bool ticketSubmitted = false;
    const bool legacyBudget = !transferredBudget;
    auto finishBudget = [parent = durableControl, registry = durableBudgets, legacyBudget](uint64_t ticket) {
      if (legacyBudget) registry->finish(ticket);
      else parent->finish(ticket);
    };
    auto cancelBudget = kj::defer([&] {
      if (budgetTicket != 0 && !ticketSubmitted) finishBudget(budgetTicket);
    });
    bool reselected = false;
    const char* openKind = sharedSql ? "sql" : alarm ? "alarm" : socketEvent ? "socket"
        : loadCheck.isBoolean() && loadCheck.getBoolean() ? "load-check" : preparation ? "trial" : "application";
    for (;;) {
      if (!maySubmit()) throw refuseEndedLease();
      if (timer->now() >= registrationDeadline) throw refuseRegistrationDeadline();
      KJ_REQUIRE(!threadedSql || !operation->lifetime->sqlClientGone, "SQL client disconnected before native execution submission");
      // Charge the copied invocation envelope, framing, and RPC question before
      // Cap'n Proto builds the request, including for a fenced resubmission.
      // A pre-execution fence may reselect once. Always send a complete
      // definition on that path. An ambiguous submission is never repeated.
      const uint64_t resident = threadedDurable || preparation || reselected
          ? 0 : connection->residentInstance(sharedKey);
      std::string compact;
      if (resident != 0) compact = residentDescriptor(root.asReader());
      const auto wire = resident == 0 ? descriptor : kj::StringPtr(compact.c_str(), compact.size());
      const auto openBytes = envelopeBytes - descriptor.size() + wire.size() + (4ull << 10);
      std::shared_ptr<NativeRpcSession::OpenWriteCredit> openCredit;
      try {
        openCredit = connection->reserveOpenWrite(sharedMemory, openBytes);
      } catch (const kj::Exception& error) {
        if (error.getType() == kj::Exception::Type::OVERLOADED) {
          if (threadedDurable) recordAdmissionRefusal("node-open-memory");
          confirmRefusal(PreExecutionRefusal::CAPACITY, error.getDescription());
        }
        throw;
      }
      capnp::Capability::Client budgetToken = nullptr;
      if (transferredBudget) {
        KJ_REQUIRE(threadedDurable && durableControl != nullptr);
        try { budgetTicket = durableControl->retain(transferredBudget, sharedMemory); }
        catch (const kj::Exception& error) {
          if (error.getType() == kj::Exception::Type::OVERLOADED) {
            recordAdmissionRefusal("node-budget-transfer-memory");
            confirmRefusal(PreExecutionRefusal::CAPACITY, error.getDescription());
          }
          throw;
        }
      }
      KJ_IF_SOME(token, budgetLifetime) {
        if (threadedDurable) {
          KJ_REQUIRE(durableBudgets != nullptr && durableBudgets->control->isConnected(), "durable budget channel disconnected");
          budgetTicket = durableBudgets->control->allocateTicket();
          KJ_ASSERT(durableBudgets->tokens.emplace(budgetTicket, capnp::Capability::Client(token)).second);
        } else {
          budgetToken = kj::heap<ThreadedBudgetLifetime>(connection, capnp::Capability::Client(token));
        }
      }
      auto invocationId = json::field(root.asReader(), "invocationId");
      KJ_REQUIRE(invocationId.isString(), "native execution preview needs an invocation identity");
      kj::Maybe<capnp::AnyPointer::Reader> props;
      if (nativeProps) props = nativeProps->getRoot<capnp::AnyPointer>().asReader();
      kj::Maybe<v1::rpc::NativeLeaseControl::Client> nativeLease;
      kj::Promise<void> ordinaryLeaseReleased = kj::NEVER_DONE;
      if (lease && !threadedDurable) {
        auto release = kj::newPromiseAndFulfiller<void>();
        nativeLease = v1::rpc::NativeLeaseControl::Client(
            kj::heap<NativeLeaseControl>(lease, operation->lifetime, kj::mv(release.fulfiller), connection));
        ordinaryLeaseReleased = kj::mv(release.promise);
      }
      NativeExecutionEndpoint endpoint{};
      uint64_t sequence = 0;
      auto traceOpen = [&](const char* phase) {
        if (!traceNativeSessions()) return;
        fprintf(stderr, "[native-shared-test] {\"phase\":\"%s\",\"kind\":\"%s\",\"role\":\"%s\","
            "\"invocationId\":\"%s\",\"generation\":%llu,\"owner\":%llu,\"session\":%llu,\"sequence\":%llu,"
            "\"budgetTicket\":%llu,\"transferredBudget\":%s,\"resident\":%llu,\"descriptorBytes\":%zu}\n",
            phase, openKind, threadedDurable ? "durable" : "ordinary", escape(invocationId.getString().cStr()).c_str(),
            (unsigned long long)endpoint.processGeneration, (unsigned long long)endpoint.executionOwner,
            (unsigned long long)endpoint.sessionIncarnation, (unsigned long long)sequence,
            (unsigned long long)budgetTicket, transferredBudget ? "true" : "false",
            (unsigned long long)resident, wire.size());
      };
      // After the send boundary, only a validated reply can establish a refusal or preparation.
      // Keep observing it independently of the caller's wait.
      auto settleAttempt = kj::defer([outcomes, attemptRecord, publishOutcomes] {
        if (attemptRecord && attemptRecord->outcome == Outcome::PENDING_RECEIPT)
          attemptRecord->outcome = Outcome::UNCERTAIN;
        publishOutcomes();
      });
      // Retirement may now be published by another loop. Recheck at the send
      // boundary; a retirement racing after this check is still classified by
      // the exact native receipt, never by reinterpreting an uncertain send.
      if (isRetiring())
        refuseOwner("shared execution generation is retiring", PreExecutionRefusal::RETIRING);
      auto submitted = connection->prepareOpen(invocationId.getString(), wire, props,
          kj::mv(budgetToken), budgetTicket, kj::mv(nativeLease), !threadedDurable && operation->ordinaryCpuHeadroom,
          !threadedDurable && reselected, resident)
          .send([&](const NativeExecutionAttempt& attempt) {
        endpoint = attempt.endpoint;
        sequence = attempt.sequence;
        if (threadedSql) {
          KJ_REQUIRE(budgetTicket != 0, "shared SQL must have a durable budget ticket");
          if (!durableControl->reserveSql(budgetTicket, attempt, sharedMemory))
            refuseCapacity("native SQL cancellation memory");
          auto identified = std::make_shared<NativeExecutionAttempt>(
              NativeExecutionAttempt{endpoint, kj::str(attempt.invocationId), sequence});
          operation->lifetime->closeSqlInput = [runtime = weak_from_this(), ticket = budgetTicket, identified,
              session = connection.weak()] {
            auto owner = runtime.lock();
            if (!owner || !owner->durableControl->cancelSql(ticket)) return;
            if (auto pending = session.lock()) {
              auto cancel = NativeExecutionAttempt{
                identified->endpoint, kj::str(identified->invocationId), identified->sequence};
              owner->tasks.add(pending->cancelAttempt(kj::mv(cancel)).ignoreResult().catch_([](kj::Exception&&) {}));
            }
          };
        }
        everSubmitted = true;
        onDispatched();
        // A submitted ticket can be returned by the child or by generation
        // failure. An uncertain session outcome cannot refund it at the node.
        ticketSubmitted = true;
        traceOpen("submitted");
        if (attemptRecord) {
          *attemptRecord = {Outcome::PENDING_RECEIPT, v1::rpc::NativeExecutionRefusal::UNSPECIFIED,
              endpoint.executionOwner, endpoint.executionIncarnation, endpoint.sessionIncarnation, sequence,
              openBytes, endpoint.nodeOwner};
        }
        publishOutcomes();
      });
      auto cancelPendingSql = kj::defer([&] {
        if (threadedSql) operation->lifetime->sqlClientDisconnected();
      });
      if (threadedSql) {
        // Observe an exact reply even if the local caller drops its wait.
        submitted = kj::mv(submitted).then([parent = durableControl, finishBudget, ticket = budgetTicket](
            NativeExecutionOpenResult opened) {
          if (opened.is<NativeExecutionPrepared>()) {
            KJ_REQUIRE(opened.get<NativeExecutionPrepared>().budgetAccepted,
                "durable execution did not accept its SQL budget ticket");
            parent->acknowledgeSql(ticket);
          } else {
            finishBudget(ticket);
          }
          return opened;
        }, [parent = durableControl, ticket = budgetTicket](kj::Exception&& error)
            -> NativeExecutionOpenResult {
          parent->lostSqlReceipt(ticket);
          throw kj::mv(error);
        });
      }
      auto cancelWatch = std::make_shared<kj::Canceler>();
      // A canceled caller used to close its dedicated socket while a durable
      // dispatcher was pending. Carry that cancellation only until the
      // receipt. A prepared durable event keeps its own lifetime.
      if (lease && (!threadedDurable || (!threadedSql && !alarm))) {
        auto ends = threadedDurable ? lease->whenPendingCallInterrupted() : lease->whenClosed();
        auto shouldCancel = kj::mv(ends).then([] { return true; })
            .exclusiveJoin(connection->onDisconnect().then([] { return false; }));
        // The first of acknowledged socket adoption and lease release
        // retires the HTTP watch. Neither proves execution completed.
        if (!threadedDurable) {
          shouldCancel = kj::mv(shouldCancel).exclusiveJoin(
              kj::mv(ordinaryLeaseReleased).then([] { return false; }));
        }
        auto cancel = kj::mv(shouldCancel).then(
            [session = connection.weak(),
            attempt = NativeExecutionAttempt{endpoint, kj::str(invocationId.getString()), sequence},
            weak = std::weak_ptr<NativeExecutionLifetime>(operation->lifetime)](bool ended) mutable -> kj::Promise<void> {
          if (!ended) return kj::READY_NOW;
          auto active = session.lock();
          if (auto state = weak.lock(); state && state->isWebSocketUpgraded()) return kj::READY_NOW;
          if (active) return active->cancelAttempt(kj::mv(attempt)).ignoreResult();
          return kj::READY_NOW;
        });
        tasks.add(cancelWatch->wrap(kj::mv(cancel)).catch_([](kj::Exception&&) {})
            .attach(std::shared_ptr<RequestLease>(lease), std::shared_ptr<kj::Canceler>(cancelWatch)));
      }
      // A caller dropping its wait cannot abandon the Cap'n Proto question. The
      // independent cancel request or session teardown settles the attempt.
      auto reply = kj::newPromiseAndFulfiller<NativeExecutionOpenResult>();
      auto& waiter = *reply.fulfiller;
      auto receiptWatch = threadedDurable ? cancelWatch : nullptr;
      tasks.add(submitted.then([&waiter, attemptRecord, budgetTicket, receiptWatch, publishOutcomes](NativeExecutionOpenResult result) {
        if (receiptWatch) receiptWatch->cancel("the durable open receipt arrived");
        if (attemptRecord) {
          if (result.is<NativeExecutionRefused>()) {
            attemptRecord->outcome = Outcome::REFUSED;
            attemptRecord->refusal = result.get<NativeExecutionRefused>().reason;
          } else {
            attemptRecord->outcome = budgetTicket == 0 || result.get<NativeExecutionPrepared>().budgetAccepted
                ? Outcome::PREPARED : Outcome::UNCERTAIN;
          }
        }
        publishOutcomes();
        if (waiter.isWaiting()) waiter.fulfill(kj::mv(result));
      }, [&waiter, connection, openCredit, attemptRecord, receiptWatch, publishOutcomes](kj::Exception&& error) {
        if (receiptWatch) receiptWatch->cancel("the durable open ended");
        if (attemptRecord) attemptRecord->outcome = Outcome::UNCERTAIN;
        publishOutcomes();
        if (error.getType() == kj::Exception::Type::DISCONNECTED && connection->queuedWriteBytes() != 0)
          connection->retainFailedOpen(kj::mv(openCredit->node), kj::mv(openCredit->session));
        if (waiter.isWaiting()) waiter.reject(kj::mv(error));
      }).then([connection] {
        // A Return can arrive while the enclosing write batch still owns the
        // request builder. Keep the charge until that active write settles.
        return connection->whenActiveWriteFinishes();
      }).attach(kj::mv(reply.fulfiller), std::move(openCredit), kj::mv(settleAttempt)));
      auto receipt = kj::mv(reply.promise);
      KJ_IF_SOME(deadline, ordinaryReceiptDeadline) {
        // Submission has happened. Timing out this caller's wait does not
        // prove refusal or discard the independent receipt observer.
        receipt = timer->timeoutAt(deadline, kj::mv(receipt));
      }
      auto opened = co_await receipt;
      if (opened.is<NativeExecutionRefused>()) {
        cancelPendingSql.cancel();
        cancelWatch->cancel("native execution was refused");
        const auto& denial = opened.get<NativeExecutionRefused>();
        using Reason = v1::rpc::NativeExecutionRefusal;
        traceOpen(denial.reason == Reason::FENCED ? "fenced"
            : denial.reason == Reason::RETIRING ? "retiring" : "refused");
        if (budgetTicket != 0) {
          finishBudget(budgetTicket);
          budgetTicket = 0;
        }
        ticketSubmitted = false;
        if (resident && denial.reason == Reason::FENCED) connection->noteResident(sharedKey, sequence, 0);
        if (denial.reason == Reason::CAPACITY) {
          using Owner = v1::rpc::NativeResourceOwner;
          using Resource = v1::rpc::NativeResource;
          const char* name = denial.resource == Resource::DESCRIPTORS ? "descriptors"
              : denial.resource == Resource::THREADS ? "threads"
              : denial.owner == Owner::COPY && denial.resource == Resource::ADDRESS_SPACE ? "copy-address-space"
              : denial.owner == Owner::COPY && denial.resource == Resource::MEMORY ? "copy-memory"
              : denial.resource == Resource::ADDRESS_SPACE ? "address-space"
              : denial.resource == Resource::ENVELOPE ? "native-open-envelope"
              : denial.resource == Resource::WAL_ENTRIES ? "wal-home"
              : denial.resource == Resource::RESIDENT_OBJECTS ? "resident-target"
              : denial.owner == Owner::MAILBOX ? "mailbox-bytes" : "memory";
          if (threadedDurable) recordAdmissionRefusal(name);
          if (!threadedDurable && denial.owner == Owner::PROCESS &&
              (denial.resource == Resource::MEMORY || denial.resource == Resource::DESCRIPTORS))
            refuseCapacity(denial.resource == Resource::MEMORY ? ORDINARY_PROCESS_MEMORY_REFUSAL
                : "ordinary admission resource unavailable: descriptors");
          refuseCapacity(name);
        }
        if (denial.reason == Reason::LEASE_EXPIRED) {
          confirmRefusal(PreExecutionRefusal::LEASE_EXPIRED, "durable routing lease expired before dispatch");
          kj::throwRecoverableException(tagRpcError(
              KJ_EXCEPTION(OVERLOADED, "durable routing lease expired before dispatch"), "LEASE_EXPIRED"));
        }
        if (denial.reason == Reason::STORAGE_CLOSE_UNCONFIRMED) {
          confirmRefusal(PreExecutionRefusal::STORAGE_CLOSE_UNCONFIRMED);
          kj::throwRecoverableException(tagRpcError(
              KJ_EXCEPTION(DISCONNECTED, "durable storage close is unconfirmed"), "DO_UNAVAILABLE"));
        }
        const auto durableRefusal = [&] {
          switch (denial.reason) {
            case Reason::LOAD_PACKAGE_UNAVAILABLE: return PreExecutionRefusal::LOAD_PACKAGE_UNAVAILABLE;
            case Reason::LOAD_EVALUATION_FAILED: return PreExecutionRefusal::LOAD_EVALUATION_FAILED;
            case Reason::LOAD_LIMIT_EXCEEDED: return PreExecutionRefusal::LOAD_LIMIT_EXCEEDED;
            case Reason::WAL_UNAVAILABLE: return PreExecutionRefusal::WAL_UNAVAILABLE;
            case Reason::INVALID_DURABLE_ROUTE: return PreExecutionRefusal::INVALID_DURABLE_ROUTE;
            default: return PreExecutionRefusal::NONE;
          }
        }();
        if (durableRefusal != PreExecutionRefusal::NONE) {
          // An empty home can start draining when its refused Open settles.
          // Require registration to resolve the route again for WAL retry.
          if (durableRefusal == PreExecutionRefusal::WAL_UNAVAILABLE) {
            forgetSharedRoute(endpoint.nodeIncarnation + "\n" + sharedKey, endpoint.sessionIncarnation);
          }
          confirmRefusal(durableRefusal);
          const auto contract = durableStartRefusalContract(durableRefusal);
          kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(FAILED, contract.reason), contract.code));
        }
        if (denial.reason == Reason::FENCED || denial.reason == Reason::RETIRING) {
          forgetSharedRoute(endpoint.nodeIncarnation + "\n" + sharedKey, endpoint.sessionIncarnation);
        }
        // Only a matching FENCED receipt proves this attempt never entered
        // the owner. Reuse the live lease in the same process and membership
        // generation with a fresh connection and wire attempt.
        if (denial.reason == Reason::FENCED && !reselected &&
            maySubmit() && executionIncarnation->read() == endpoint.nodeIncarnation) {
          if (!threadedDurable) {
            connection.reset();
            shared.reset();
          }
          attemptRecord = nextAttempt();
          auto next = co_await findShared(endpoint.sessionIncarnation);
          if (isRetiring()) refuseOwner("shared execution generation is retiring", PreExecutionRefusal::RETIRING);
          if (next && maySubmit() &&
              executionIncarnation->read() == endpoint.nodeIncarnation) {
            shared = std::move(next);
            connection = shared;
            reselected = true;
            continue;
          }
        }
        if (denial.reason == Reason::RETIRING)
          refuseOwner("shared execution generation is retiring", PreExecutionRefusal::RETIRING);
        refuseOwner(denial.reason == Reason::FENCED ? "shared execution route fenced before dispatch"
            : "shared execution owner refused before dispatch");
      }
      auto& prepared = opened.get<NativeExecutionPrepared>();
      if (!threadedDurable && !preparation) {
        connection->noteResident(sharedKey, sequence, prepared.residentInstance);
      }
      KJ_REQUIRE(budgetTicket == 0 || prepared.budgetAccepted, "durable execution did not accept its budget ticket");
      KJ_REQUIRE(!threadedSql || !operation->lifetime->sqlClientGone, "SQL client disconnected before native application entry");
      cancelPendingSql.cancel();
      traceOpen("prepared");
      operation->noteNativeAdmitted();
      if (refused.get() != nullptr) refused->fulfill(PreExecutionRefusal::NONE);
      finish();
      ready->fulfill();
      co_return kj::mv(prepared.dispatcher);
    }
  } catch (const kj::Exception& error) {
    if (!everSubmitted) operation->noteNeverSent();
    finish();
    if (refused.get() != nullptr && refused->isWaiting()) refused->fulfill(PreExecutionRefusal::NONE);
    if (ready->isWaiting()) ready->reject(error.clone());
    throw;
  }
}

}  // namespace coworkerd
