#include "forwarding-loop.h"
#include "caller-lease.h"
#include "event-loop.h"
#include "rpc-clock.h"
#include "binding-rpc.h"
#include "binding-memory.h"
#include "ingress-execution-control.h"
#include "ingress-execution-http.h"
#include "native-execution-owner.h"
#include "coworkerd.capnp.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/compat/http.h>

#include <arpa/inet.h>
#include <array>
#include <cstring>
#include <fcntl.h>
#include <future>
#include <netdb.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sys/socket.h>
#include <thread>

namespace coworkerd {
namespace {

class ForwardingLogCallback final: public kj::ExceptionCallback {
public:
  void logMessage(kj::LogSeverity severity, const char*, int, int, kj::String&&) override {
    // The control thread owns the redaction cache. The default KJ sink can
    // write this fixed single-line record without touching that cache or
    // exposing any part of an exception received from a Worker.
    next.logMessage(severity, __FILE__, __LINE__, 0, kj::str("forwarding loop diagnostic"));
  }
};

struct BoundListeners {
  std::vector<kj::OwnFd> sockets;
  uint16_t port;
};

BoundListeners listenSockets(const std::string& address, unsigned count) {
  KJ_REQUIRE(count > 0);
  const auto separator = address.rfind(':');
  KJ_REQUIRE(separator != std::string::npos, "forwarding loops require a numeric TCP host and port", address.c_str());
  auto host = address.substr(0, separator);
  if (host.starts_with('[') && host.ends_with(']')) host = host.substr(1, host.size() - 2);
  if (host == "*") host = "::";
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_NUMERICHOST | AI_NUMERICSERV;
  addrinfo* resolved = nullptr;
  const int error = getaddrinfo(host.c_str(), address.c_str() + separator + 1, &hints, &resolved);
  KJ_REQUIRE(error == 0, "forwarding loops require a numeric TCP host and port", address.c_str(), gai_strerror(error));
  KJ_DEFER(freeaddrinfo(resolved));
  sockaddr_storage bound{};
  socklen_t length = resolved->ai_addrlen;
  KJ_REQUIRE(length <= sizeof(bound));
  std::memcpy(&bound, resolved->ai_addr, length);
  auto* socketAddress = reinterpret_cast<sockaddr*>(&bound);
  std::vector<kj::OwnFd> listeners;
  for (unsigned i = 0; i < count; ++i) {
    int fd;
#ifdef __APPLE__
    if (!listeners.empty()) {
      KJ_SYSCALL(fd = fcntl(listeners.front().get(), F_DUPFD_CLOEXEC, 0));
      listeners.emplace_back(fd);
      continue;
    }
#endif
#ifdef __linux__
    KJ_SYSCALL(fd = socket(resolved->ai_family, SOCK_STREAM | SOCK_CLOEXEC, 0));
#else
    KJ_SYSCALL(fd = socket(resolved->ai_family, SOCK_STREAM, 0));
#endif
    kj::OwnFd listener(fd);
#ifdef __APPLE__
    KJ_SYSCALL(fcntl(fd, F_SETFD, FD_CLOEXEC));
#endif
    const int enabled = 1;
    KJ_SYSCALL(setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)));
#ifdef __linux__
    KJ_SYSCALL(setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &enabled, sizeof(enabled)));
#endif
    KJ_SYSCALL(bind(fd, socketAddress, length), address.c_str());
    KJ_SYSCALL(listen(fd, SOMAXCONN));
    // Keep the first listener open and bind the other sockets to its port,
    // including when the caller asked the kernel for an ephemeral port.
    if (listeners.empty()) {
      KJ_SYSCALL(getsockname(fd, socketAddress, &length));
    }
    listeners.push_back(kj::mv(listener));
  }
  const auto port = bound.ss_family == AF_INET ? reinterpret_cast<const sockaddr_in&>(bound).sin_port
                                               : reinterpret_cast<const sockaddr_in6&>(bound).sin6_port;
  return {kj::mv(listeners), ntohs(port)};
}

class FairConnectionReceiver final: public kj::ConnectionReceiver {
public:
  FairConnectionReceiver(kj::Own<kj::ConnectionReceiver> inner,
      std::optional<ServerConfig::TcpKeepalive> keepalive, kj::Timer& timer,
      std::shared_ptr<InvocationSocketBudget> sockets, InvocationSocket kind)
      : inner(kj::mv(inner)), keepalive(keepalive), timer(timer), sockets(std::move(sockets)), kind(kind) {}
  kj::Promise<kj::Own<kj::AsyncIoStream>> accept() override {
    auto connection = track(co_await acceptWithRetry([this] { return inner->accept(); }));
    if (keepalive) {
      applyKeepalive(*connection);
      co_await yieldForIngress(timer);
    }
    co_return kj::mv(connection);
  }
  kj::Promise<kj::AuthenticatedStream> acceptAuthenticated() override {
    auto connection = co_await acceptWithRetry([this] { return inner->acceptAuthenticated(); });
    connection.stream = track(kj::mv(connection.stream));
    if (keepalive) {
      applyKeepalive(*connection.stream);
      co_await yieldForIngress(timer);
    }
    co_return kj::mv(connection);
  }
  uint getPort() override { return inner->getPort(); }
  void getsockopt(int level, int option, void* value, uint* length) override { inner->getsockopt(level, option, value, length); }
  void setsockopt(int level, int option, const void* value, uint length) override { inner->setsockopt(level, option, value, length); }
  void getsockname(struct sockaddr* address, uint* length) override { inner->getsockname(address, length); }
private:
  template <typename Accept>
  auto acceptWithRetry(Accept accept) -> decltype(accept()) {
    for (;;) {
      try {
        co_return co_await accept();
      } catch (const kj::Exception& error) {
        if (!descriptorLimitError(error)) throw;
      }
      // The failed syscall holds no socket. Keep the listener while current
      // streams have a chance to complete and release their descriptors.
      co_await timer.afterDelay(25 * kj::MILLISECONDS);
    }
  }
  kj::Own<kj::AsyncIoStream> track(kj::Own<kj::AsyncIoStream> socket) {
    return kj::mv(socket).attach(kj::heap<InvocationSocketCredit>(sockets, kind));
  }
  void applyKeepalive(kj::AsyncIoStream& connection) const {
    sockaddr_storage address;
    uint size = sizeof(address);
    connection.getsockname(reinterpret_cast<sockaddr*>(&address), &size);
    if (address.ss_family != AF_INET && address.ss_family != AF_INET6) return;
    const int enabled = 1;
    connection.setsockopt(SOL_SOCKET, SO_KEEPALIVE, &enabled, sizeof(enabled));
#if defined(__APPLE__)
    constexpr int idleOption = TCP_KEEPALIVE;
#else
    constexpr int idleOption = TCP_KEEPIDLE;
#endif
    connection.setsockopt(IPPROTO_TCP, idleOption, &keepalive->idleSeconds, sizeof(keepalive->idleSeconds));
    connection.setsockopt(IPPROTO_TCP, TCP_KEEPINTVL, &keepalive->intervalSeconds, sizeof(keepalive->intervalSeconds));
    connection.setsockopt(IPPROTO_TCP, TCP_KEEPCNT, &keepalive->probes, sizeof(keepalive->probes));
  }
  kj::Own<kj::ConnectionReceiver> inner;
  std::optional<ServerConfig::TcpKeepalive> keepalive;
  kj::Timer& timer;
  std::shared_ptr<InvocationSocketBudget> sockets;
  InvocationSocket kind;
};

class SelectedRequestService final: public kj::HttpService {
public:
  SelectedRequestService(SelectedIngressOwner& owner,
      std::shared_ptr<const SelectedIngressRequest> selected)
      : owner(owner), selected(std::move(selected)) {}
  SelectedRequestService(SelectedIngressOwner& owner,
      std::shared_ptr<const SelectedIngressRequest> selected, kj::Own<kj::HttpService> prepared)
      : owner(owner), selected(std::move(selected)), prepared(kj::mv(prepared)) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!used, "selected ingress request already consumed");
    used = true;
    if (selected->http) {
      KJ_REQUIRE(selected->http->method == method && selected->http->url == url.cStr(),
          "selected ingress metadata changed after selection");
    }
    if (prepared.get() != nullptr) {
      return prepared->request(method, url, headers, body, response)
          .attach(kj::mv(prepared), std::move(selected));
    }
    return owner.requestSelected(std::move(selected), method, url, headers, body, response);
  }
private:
  SelectedIngressOwner& owner;
  std::shared_ptr<const SelectedIngressRequest> selected;
  kj::Own<kj::HttpService> prepared;
  bool used = false;
};

class IngressExecutionControl final: public v1::rpc::IngressExecutionControl::Server {
public:
  IngressExecutionControl(kj::Own<IngressExecutionPolicy> policy,
      capnp::HttpOverCapnpFactory& factory, std::unique_ptr<NativeExecutionByteCredit> memory)
      : memory(std::move(memory)), policy(kj::mv(policy)), factory(factory) {}
  kj::Promise<void> watchExit(WatchExitContext) override {
    KJ_REQUIRE(!watchStarted && !completed, "execution exit watch already consumed");
    watchStarted = true;
    return policy->watchExit();
  }
  kj::Promise<void> failure(FailureContext context) override {
    KJ_REQUIRE(!failed && !completed && !upgradeHandedOff, "execution failure already handled or ownership transferred");
    auto input = context.getParams();
    const auto status = input.getResponseStatus();
    KJ_REQUIRE(status == 0 || (status >= 100 && status <= 599), "invalid response status");
    KJ_REQUIRE(!input.getOpening() || status == 0, "open failure cannot follow response headers");
    failed = true;
    auto resolution = co_await policy->failure({input.getOpening(), status,
        failureType(input.getType()), failureDetail(input.getDetail()), failureCode(input.getCode())});
    KJ_REQUIRE(status == 0 || resolution.refusal.get() == nullptr, "cannot replace an already started response");
    if (completed) co_return; // A delayed classification cannot reopen a completed response.
    if (resolution.refusal.get() != nullptr) {
      context.getResults().setHttp(factory.kjToCapnp(kj::mv(resolution.refusal)));
    }
  }
  kj::Promise<void> responseDone(ResponseDoneContext context) override {
    KJ_REQUIRE(!upgradeHandedOff, "receiving owner cannot complete a handed-off execution");
    if (completed) { context.getResults().setAccepted(false); return kj::READY_NOW; }
    auto input = context.getParams();
    KJ_REQUIRE(input.getObservedAtNanos() >= 0, "negative response completion timestamp");
    completed = true;
    completedAt = input.getCompletedAtUnixMs();
    policy->responseDone(input.getObservedAtNanos(), completedAt);
    context.getResults().setAccepted(true);
    return kj::READY_NOW;
  }
  kj::Promise<void> handoffUpgrade(HandoffUpgradeContext context) override {
    KJ_REQUIRE(!failed && !completed && !upgradeHandedOff && context.getParams().hasHttp(),
        "execution cannot hand off HTTP ownership twice");
    auto service = policy->handoffUpgrade(factory.capnpToKj(
        context.getParams().getHttp(), {}, policy->upgradeResponseComplete()));
    upgradeHandedOff = true;
    context.getResults().setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }
  kj::Promise<void> withdrawUpgrade(WithdrawUpgradeContext) override {
    KJ_REQUIRE(upgradeHandedOff, "upgrade withdrawal precedes ownership transfer");
    policy->withdrawUpgrade();
    return kj::READY_NOW;
  }
  kj::Promise<void> rpcEvent(RpcEventContext context) override {
    KJ_REQUIRE(!upgradeHandedOff, "receiving owner cannot report a handed-off execution");
    auto params = context.getParams();
    using Event = v1::rpc::IngressExecutionControl::RpcEvent;
    ExecutionRpcEvent event;
    switch (params.getEvent()) {
      case Event::STARTED: event = ExecutionRpcEvent::STARTED; break;
      case Event::CALL: event = ExecutionRpcEvent::CALL; break;
      case Event::RELEASED: event = ExecutionRpcEvent::RELEASED; break;
      case Event::FAILED: event = ExecutionRpcEvent::FAILED; break;
      default: KJ_FAIL_REQUIRE("unknown RPC observation");
    }
    auto failures = params.getFailures();
    for (auto failure: failures) {
      KJ_REQUIRE(failure.getCode().size() <= 128 && failure.getCount() > 0, "invalid RPC failure count");
    }
    policy->rpcEvent(event, failureCode(params.getCode()), params.getCalls());
    for (auto failure: failures) policy->rpcFailure(failureCode(failure.getCode()), failure.getCount());
    return kj::READY_NOW;
  }
  kj::Promise<void> lateFailure(LateFailureContext context) override {
    KJ_REQUIRE(!upgradeHandedOff, "receiving owner cannot report a handed-off execution");
    if (lateReported) { context.getResults().setAccepted(false); return kj::READY_NOW; }
    auto input = context.getParams();
    KJ_REQUIRE(completed && input.getCompletedAtUnixMs() == completedAt,
        "late failure must name the completed response");
    lateReported = true;
    policy->lateFailure({false, 0, failureType(input.getType()), failureDetail(input.getDetail()), failureCode(input.getCode())}, completedAt);
    context.getResults().setAccepted(true);
    return kj::READY_NOW;
  }
private:
  static kj::Exception::Type failureType(v1::rpc::IngressExecutionControl::FailureType type) {
    switch (type) {
      case v1::rpc::IngressExecutionControl::FailureType::FAILED: return kj::Exception::Type::FAILED;
      case v1::rpc::IngressExecutionControl::FailureType::OVERLOADED: return kj::Exception::Type::OVERLOADED;
      case v1::rpc::IngressExecutionControl::FailureType::DISCONNECTED: return kj::Exception::Type::DISCONNECTED;
      case v1::rpc::IngressExecutionControl::FailureType::UNIMPLEMENTED: return kj::Exception::Type::UNIMPLEMENTED;
    }
    KJ_FAIL_REQUIRE("unknown execution failure type");
  }
  static std::string failureCode(kj::StringPtr code) {
    KJ_REQUIRE(code.size() <= 128, "execution failure code exceeds metadata limit");
    return std::string(code.cStr(), code.size());
  }
  static std::string failureDetail(kj::StringPtr text) {
    // Do not truncate unredacted text: a partial secret could evade CONTROL's
    // redactor. Oversized diagnostics are replaced in full by fixed text.
    if (text.size() > INGRESS_FAILURE_BYTES) return "execution failure detail exceeded metadata limit";
    return std::string(text.cStr(), text.size());
  }
  // Keep the reservation through destruction of CONTROL policy state.
  std::unique_ptr<NativeExecutionByteCredit> memory;
  kj::Own<IngressExecutionPolicy> policy;
  capnp::HttpOverCapnpFactory& factory;
  bool watchStarted = false, failed = false, completed = false, lateReported = false, upgradeHandedOff = false;
  uint64_t completedAt = 0;
};

class ControlIngressAttemptOpener final: public IngressAttemptOpener {
public:
  ControlIngressAttemptOpener(v1::rpc::IngressExecutionTransport::Client transport,
      std::shared_ptr<const SelectedIngressRequest> selected, capnp::HttpOverCapnpFactory& factory,
      std::shared_ptr<NativeExecutionByteBudget> memory)
      : transport(kj::mv(transport)), selected(std::move(selected)), factory(factory), memory(std::move(memory)) {}
  kj::Promise<void> open(PreparedIngressExecution execution) override {
    KJ_REQUIRE(selected->grantReturn->isWaiting(), "ingress placement caller cancelled");
    auto receiver = ExecutionGrantHandoff::reserve(memory);
    auto callerLease = execution.policy->callerLease();
    const auto callerState = execution.policy->callerLeaseSnapshot();
    auto control = newIngressExecutionControl(kj::mv(execution.policy), factory, memory);
    KJ_REQUIRE(receiver.has_value() && control.has_value(), "node ingress attempt memory");
    auto sender = receiver->sender();
    KJ_REQUIRE(sender.publish(std::move(execution.grant)) == ExecutionGrantHandoff::Published::ACCEPTED,
        "node ingress attempt delivery memory");
    const auto ticket = selected->attempts->put(std::move(*receiver));
    KJ_DEFER(selected->attempts->cancel(ticket));
    auto request = transport.openAttemptRequest();
    request.setTicket(ticket); request.setControl(kj::mv(*control));
    request.setCallerLease(kj::mv(callerLease));
    request.setCallerClosing(callerState.closing); request.setCallerAbandoned(callerState.abandoned);
    request.setCallerDeadlineNanos(callerState.deadlineNanos);
    co_await request.send();
  }
private:
  v1::rpc::IngressExecutionTransport::Client transport;
  std::shared_ptr<const SelectedIngressRequest> selected;
  capnp::HttpOverCapnpFactory& factory;
  std::shared_ptr<NativeExecutionByteBudget> memory;
};

// This object and its capabilities never leave the accepting loop. CONTROL
// receives only acceptance/failure and consumes its reserved native facts.
class AcceptingIngressAttempt final: public std::enable_shared_from_this<AcceptingIngressAttempt> {
public:
  AcceptingIngressAttempt(std::shared_ptr<const SelectedIngressRequest> selected,
      NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer,
      kj::TaskSet& background, std::shared_ptr<NativeExecutionByteBudget> memory,
      std::unique_ptr<IngressExecutionHttp::Reservation> reserved, BindingPreparationOwner::Props props = {})
      : selected(std::move(selected)), native(native), factory(factory), timer(timer), background(background),
        memory(std::move(memory)), reserved(std::move(reserved)), props(std::move(props)) {}
  ~AcceptingIngressAttempt() noexcept(false) { releaseRequest(); }
  void releaseRequest() {
    if (std::exchange(withdrawn, true)) return;
    if (opening) openingCancel.cancel(KJ_EXCEPTION(DISCONNECTED, "Binding caller withdrew its open"));
    if (clientState && clientState->withdrawReceivingHttp() == ExecutionClientState::HttpOwner::CONTROL) {
      // CONTROL won the atomic handoff. No receiving-owner release, lease
      // event or SQL cancellation may settle the execution from this point.
      release = {}; opened.httpEvents = {}; opened.responseCompleted = {};
      opened.sqlClientDisconnected = {};
      policy->withdrawUpgrade();
      return;
    }
    if (auto cancel = std::exchange(opened.sqlClientDisconnected, {})) cancel();
    auto callback = std::exchange(release, {});
    if (callback) callback((timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
    if (opened.httpEvents.requestFinished) opened.httpEvents.requestFinished();
    opened.httpEvents = {};
  }
  kj::Promise<void> open(uint64_t ticket, v1::rpc::IngressExecutionControl::Client control,
      v1::rpc::CallerLease::Client callerLease = nullptr, bool followsCaller = false, CallerLeaseSnapshot initial = {}) {
    KJ_REQUIRE(!withdrawn && !opening && !accepted, "ingress attempt cancelled, overlapping or already accepted");
    opening = true;
    KJ_DEFER(opening = false);
    auto delivery = selected->attempts->take(ticket);
    KJ_REQUIRE(delivery.has_value(), "ingress attempt cancelled, stale or already consumed");
    if (!reserved) reserved = IngressExecutionHttp::tryReserve(memory);
    KJ_REQUIRE(reserved != nullptr, "node ingress attempt client memory");
    policy = std::make_shared<IngressExecutionHttp>(kj::mv(control), factory, timer, background, std::move(reserved));
    lease = followsCaller ? watchCallerLease(timer, kj::mv(callerLease), initial) : std::make_shared<RequestLease>(timer);
    if (selected->binding && !followsCaller) {
      std::weak_ptr<RequestLease> weak = lease;
      lease->watchCaller(policy->whenExited().then([weak] { if (auto value = weak.lock()) value->close(); },
          [weak](kj::Exception&&) { if (auto value = weak.lock()) value->close(); }));
    }
    auto run = [&]() -> kj::Promise<void> {
      auto transport = co_await native.get(delivery->grant.destination, delivery->grant.nodeIncarnation);
      KJ_REQUIRE(!withdrawn, "ingress attempt caller cancelled during address resolution");
      clientState = delivery->grant.clientState;
      opened = transport->openGranted(std::move(delivery->grant), props, lease);
      release = std::exchange(opened.requestReleased, {});
      co_await kj::mv(opened.ready);
    };
    try { co_await policy->watchOpening(openingCancel.wrap(run())); }
    catch (const kj::Exception& error) {
      // A rejected candidate is not a released client request. Finish only
      // this attempt; CONTROL may retry with the same root request lease.
      release = {};
      // End this candidate's owner-local lease even for an uncertain open,
      // without publishing a release of the shared ingress root lease.
      if (!selected->binding) lease->abandonAt(timer.now());
      if (opened.sqlClientDisconnected) opened.sqlClientDisconnected();
      if (opened.httpEvents.requestFinished) opened.httpEvents.requestFinished();
      opened = OpenEvent{nullptr, kj::READY_NOW};
      delivery.reset(); policy.reset(); lease.reset();
      throw;
    }
    opened.ready = kj::READY_NOW;
    accepted = true;
  }
  kj::Promise<void> forward(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, kj::HttpService::Response& response) {
    KJ_REQUIRE(accepted && !consumed, "no accepted ingress execution or already consumed"); consumed = true;
    std::shared_ptr<NativeExecutionByteCredit> bindingMetadata;
    std::optional<BindingMemoryRefused> memoryFailure;
    try {
      if (selected->binding) bindingMetadata = reserveBindingHttpMetadata(memory, url, headers);
    } catch (const BindingMemoryRefused& error) { memoryFailure = error; }
    if (memoryFailure) {
      releaseRequest();
      co_return co_await sendBindingMemoryRefusal(*memoryFailure, method, headers, response);
    }
    auto http = opened.dispatcher.getHttpServiceRequest().send();
    if (selected->binding && method == kj::HttpMethod::GET && headers.isWebSocket()) {
      KJ_DEFER(releaseRequest());
      // #438 replaces this compatibility round trip with its socket owner.
      // The native event is already open: pass its HTTP capability exactly once.
      auto compatibility = co_await policy->handoffUpgrade(
          factory.capnpToKj(http.getHttp()).attach(kj::mv(http)));
      KJ_REQUIRE(clientState != nullptr && clientState->controlOwnsHttp(), "upgrade has no CONTROL ownership");
      release = {}; opened.httpEvents = {}; opened.responseCompleted = {};
      opened.sqlClientDisconnected = {};
      co_return co_await compatibility->request(method, url, headers, body, response);
    }
    auto service = policy->wrapNative(factory.capnpToKj(http.getHttp()).attach(kj::mv(http)), opened, lease)
        .attach(std::move(bindingMetadata));
    co_return co_await relayExecutionHttp(background, kj::mv(service), std::move(opened), lease, timer,
        method, selected->binding ? kj::str(url) : kj::str("http://", selected->host.c_str(), url),
        headers.clone(), body, response, policy->hooks());
  }
  kj::Promise<capnp::Capability::Client> rpcTarget(kj::Own<kj::PromiseFulfiller<void>> done) {
    KJ_REQUIRE(accepted && !consumed && !withdrawn, "no accepted Binding RPC execution"); consumed = true;
    co_await policy->startRpc();
    using namespace binding_rpc;
    using Event = v1::rpc::IngressExecutionControl::RpcEvent;
    auto self = shared_from_this();
    v1::rpc::EventDispatcher::Client dispatcher(kj::heap<RpcDescriptorDispatcher>(
        kj::cp(opened.dispatcher), [events = opened.httpEvents] {
      if (events.responseStarted) events.responseStarted();
      if (events.requestFinished) events.requestFinished();
    }));
    auto started = dispatcher.jsRpcSessionRequest().send();
    co_return capnp::membrane(capnp::Capability::Client(started.getTopLevel()),
        kj::refcounted<LeaseMembrane>(policy->whenExited(), [control = policy] { control->rpcEvent(Event::CALL); },
            started.getSession(), kj::READY_NOW, kj::mv(done), [self] {
          self->releaseRequest(); self->policy->rpcEvent(Event::RELEASED);
        }, [control = policy](const std::string& code) { control->rpcEvent(Event::FAILED, code); }));
  }
  BindingPreparationOwner::Props fallbackProps() const { return props; }
  bool hasAccepted() const { return accepted; }
  std::unique_ptr<IngressExecutionHttp::Reservation> takeReservation() { return std::move(reserved); }
private:
  std::shared_ptr<const SelectedIngressRequest> selected;
  NativeExecutionOwner& native;
  capnp::HttpOverCapnpFactory& factory;
  kj::Timer& timer;
  kj::TaskSet& background;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  std::unique_ptr<IngressExecutionHttp::Reservation> reserved;
  std::shared_ptr<IngressExecutionHttp> policy;
  BindingPreparationOwner::Props props;
  std::shared_ptr<RequestLease> lease;
  std::shared_ptr<const ExecutionClientState> clientState;
  OpenEvent opened{nullptr, kj::READY_NOW};
  std::function<void(int64_t)> release;
  kj::Canceler openingCancel;
  bool opening = false, accepted = false, consumed = false, withdrawn = false;
};

class AcceptingIngressTransport final: public v1::rpc::IngressExecutionTransport::Server {
public:
  explicit AcceptingIngressTransport(std::shared_ptr<AcceptingIngressAttempt> attempt): attempt(std::move(attempt)) {}
  kj::Promise<void> openAttempt(OpenAttemptContext context) override {
    KJ_REQUIRE(context.getParams().hasControl(), "ingress attempt requires its CONTROL policy");
    auto params = context.getParams();
    return attempt->open(params.getTicket(), params.getControl(), params.getCallerLease(), params.hasCallerLease(),
        {params.getCallerClosing(), params.getCallerAbandoned(), params.getCallerDeadlineNanos()})
        .attach(kj::mv(context));
  }
  kj::Promise<void> fallbackProps(FallbackPropsContext context) override {
    auto props = attempt->fallbackProps();
    if (props) context.getResults().getProps().set(props->getRoot<capnp::AnyPointer>().asReader());
    return kj::READY_NOW;
  }
private:
  std::shared_ptr<AcceptingIngressAttempt> attempt;
};

class BindingHttpDispatcher final: public v1::rpc::EventDispatcher::Server {
public:
  BindingHttpDispatcher(std::shared_ptr<AcceptingIngressAttempt> attempt, capnp::HttpOverCapnpFactory& factory)
      : attempt(std::move(attempt)), factory(factory) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    KJ_REQUIRE(attempt != nullptr, "Binding HTTP service already consumed");
    class Service final: public kj::HttpService {
    public:
      explicit Service(std::shared_ptr<AcceptingIngressAttempt> attempt): attempt(std::move(attempt)) {}
      kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
          kj::AsyncInputStream& body, Response& response) override {
        return attempt->forward(method, url, headers, body, response);
      }
    private:
      std::shared_ptr<AcceptingIngressAttempt> attempt;
    };
    context.getResults().setHttp(factory.kjToCapnp(kj::heap<Service>(std::move(attempt))));
    return kj::READY_NOW;
  }
private:
  std::shared_ptr<AcceptingIngressAttempt> attempt;
  capnp::HttpOverCapnpFactory& factory;
};

class LoopBindingBootstrap;

class BindingMemoryRefusalDispatcher final: public v1::rpc::EventDispatcher::Server {
public:
  BindingMemoryRefusalDispatcher(capnp::HttpOverCapnpFactory& factory, BindingMemoryRefused failure)
      : factory(factory), failure(failure) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    class Service final: public kj::HttpService {
    public:
      explicit Service(BindingMemoryRefused failure): failure(failure) {}
      kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr, const kj::HttpHeaders& headers,
          kj::AsyncInputStream&, Response& response) override {
        return sendBindingMemoryRefusal(failure, method, headers, response);
      }
    private:
      BindingMemoryRefused failure;
    };
    context.getResults().setHttp(factory.kjToCapnp(kj::heap<Service>(failure)));
    return kj::READY_NOW;
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext) override { return failure.rpcError(); }
private:
  capnp::HttpOverCapnpFactory& factory;
  BindingMemoryRefused failure;
};
class LoopRpcTarget final: public v1::rpc::JsRpcTarget::Server {
public:
  LoopRpcTarget(LoopBindingBootstrap& bootstrap, BindingPreparationOwner::Props props,
      kj::Own<kj::PromiseFulfiller<void>> done, std::shared_ptr<NativeExecutionByteCredit> memory)
      : bootstrap(bootstrap), props(std::move(props)), done(kj::mv(done)), memory(std::move(memory)) {}
  ~LoopRpcTarget() noexcept(false) { if (done.get() != nullptr) done->fulfill(); }
  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    return {bind(interfaceId, methodId, kj::mv(context)), false, true};
  }
private:
  kj::Promise<void> bind(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context);
  LoopBindingBootstrap& bootstrap;
  BindingPreparationOwner::Props props;
  kj::Own<kj::PromiseFulfiller<void>> done;
  std::shared_ptr<NativeExecutionByteCredit> memory;
  bool used = false;
};
class LoopRpcDispatcher final: public v1::rpc::EventDispatcher::Server {
public:
  LoopRpcDispatcher(LoopBindingBootstrap& bootstrap, BindingPreparationOwner::Props props,
      std::shared_ptr<NativeExecutionByteCredit> memory)
      : bootstrap(bootstrap), props(std::move(props)), memory(std::move(memory)) {}
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    KJ_REQUIRE(!used, "Binding RPC session already consumed"); used = true;
    auto done = kj::newPromiseAndFulfiller<void>();
    context.getResults().setTopLevel(kj::heap<LoopRpcTarget>(bootstrap, std::move(props), kj::mv(done.fulfiller), std::move(memory)));
    context.getResults().setSession(done.promise.then([] { return v1::rpc::JsRpcSession::Client(nullptr); },
        [](kj::Exception&&) { return v1::rpc::JsRpcSession::Client(nullptr); }));
    return kj::READY_NOW;
  }
private:
  LoopBindingBootstrap& bootstrap;
  BindingPreparationOwner::Props props;
  std::shared_ptr<NativeExecutionByteCredit> memory;
  bool used = false;
};

// The public Binding connection and native props are owned by this loop.
// CONTROL sees only the owned descriptor and per-attempt control messages.
class LoopBindingBootstrap final: public v1::rpc::ThreadedBootstrap::Server {
public:
  LoopBindingBootstrap(v1::rpc::SelectedIngress::Client gateway,
      std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
      NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background)
      : gateway(kj::mv(gateway)), mailbox(std::move(mailbox)), memory(std::move(memory)),
        native(native), factory(factory), timer(timer), background(background) {}
  kj::Promise<void> startEvent(StartEventContext context) override {
    const auto metadata = context.getParams().getCfBlobJson();
    KJ_REQUIRE(metadata.size() <= 65536, "Binding descriptor exceeds metadata limit");
    try {
      if (metadata.size() == 0) {
        context.getResults().setDispatcher(kj::heap<LoopRpcDispatcher>(*this, BindingPreparationOwner::Props{}, reserveBindingMemory(memory)));
      } else {
        context.getResults().setDispatcher(co_await prepare(std::string(metadata.cStr(), metadata.size()), {}));
      }
    } catch (const BindingMemoryRefused& error) {
      if (metadata.size() == 0) kj::throwFatalException(error.rpcError());
      context.getResults().setDispatcher(kj::heap<BindingMemoryRefusalDispatcher>(factory, error));
    }
  }
  kj::Promise<void> startNativeEvent(StartNativeEventContext context) override {
    auto params = context.getParams();
    auto metadata = params.getCfBlobJson();
    KJ_REQUIRE(metadata.size() <= 65536, "Binding descriptor exceeds metadata limit");
    try {
      auto props = copyBindingProps(params.getCoworkerdProps(), memory);
      if (metadata.size() == 0) {
        context.getResults().setDispatcher(kj::heap<LoopRpcDispatcher>(*this, std::move(props), reserveBindingMemory(memory)));
      } else {
        context.getResults().setDispatcher(co_await prepare(std::string(metadata.cStr(), metadata.size()), std::move(props)));
      }
    } catch (const BindingMemoryRefused& error) {
      if (metadata.size() == 0) kj::throwFatalException(error.rpcError());
      context.getResults().setDispatcher(kj::heap<BindingMemoryRefusalDispatcher>(factory, error));
    }
  }
  void observeRpcFailure(const std::string& code) {
    auto request = gateway.bindingFailureRequest(); request.setCode(code.c_str());
    background.add(request.send().ignoreResult());
  }
  kj::Promise<capnp::Capability::Client> openRpcTarget(kj::StringPtr envelope,
      BindingPreparationOwner::Props props, kj::Own<kj::PromiseFulfiller<void>> done) {
    KJ_REQUIRE(envelope.size() <= 65536, "Binding descriptor exceeds metadata limit");
    std::shared_ptr<AcceptingIngressAttempt> attempt;
    auto dispatcher = co_await prepare(std::string(envelope.cStr(), envelope.size()), std::move(props), &attempt);
    if (attempt) co_return co_await attempt->rpcTarget(kj::mv(done));
    // Remote/object compatibility already owns its original CONTROL membrane.
    // This local lifetime only connects the caller's session to that session.
    auto started = dispatcher.jsRpcSessionRequest().send();
    co_return capnp::membrane(capnp::Capability::Client(started.getTopLevel()),
        kj::refcounted<binding_rpc::LeaseMembrane>(kj::NEVER_DONE, [] {}, started.getSession(), kj::READY_NOW,
            kj::mv(done), [] {}, [](const std::string&) {}));
  }
private:
  kj::Promise<v1::rpc::EventDispatcher::Client> prepare(std::string metadata, BindingPreparationOwner::Props props,
      std::shared_ptr<AcceptingIngressAttempt>* rpcAttempt = nullptr) {
    KJ_REQUIRE(metadata.size() <= 65536, "Binding descriptor exceeds metadata limit");
    auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::BINDING, 4096 + metadata.size());
    auto receiver = ExecutionGrantHandoff::reserve(memory);
    auto reservation = IngressExecutionHttp::tryReserve(memory);
    if (!credit->isAcquired() || !receiver || !reservation) {
      co_return v1::rpc::EventDispatcher::Client(kj::heap<BindingMemoryRefusalDispatcher>(
          factory, BindingMemoryRefused{"node Binding preparation memory"}));
    }
    auto selected = std::make_shared<SelectedIngressRequest>();
    selected->memory = std::move(credit);
    selected->binding = std::move(metadata);
    selected->bindingRpc = rpcAttempt != nullptr;
    selected->grantReturn = receiver->sender();
    auto attempt = std::make_shared<AcceptingIngressAttempt>(selected, native, factory, timer, background,
        memory, std::move(reservation), std::move(props));
    KJ_DEFER(if (attempt) attempt->releaseRequest());
    const auto ticket = mailbox->put(selected);
    KJ_DEFER(mailbox->cancel(ticket));
    auto request = gateway.bindingRequest();
    request.setTicket(ticket); request.setTransport(kj::heap<AcceptingIngressTransport>(attempt));
    auto response = co_await request.send();
    if (attempt->hasAccepted()) {
      if (rpcAttempt != nullptr) { *rpcAttempt = std::move(attempt); co_return v1::rpc::EventDispatcher::Client(nullptr); }
      co_return v1::rpc::EventDispatcher::Client(kj::heap<BindingHttpDispatcher>(std::move(attempt), factory));
    }
    co_return response.getDispatcher();
  }
  v1::rpc::SelectedIngress::Client gateway;
  std::shared_ptr<SelectedIngressMailbox> mailbox;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  NativeExecutionOwner& native;
  capnp::HttpOverCapnpFactory& factory;
  kj::Timer& timer;
  kj::TaskSet& background;
};

kj::Promise<void> LoopRpcTarget::bind(uint64_t interfaceId, uint16_t methodId,
    capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) {
  using namespace binding_rpc;
  KJ_REQUIRE(interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0 && !used,
      "a Binding RPC session carries one envelope call"); used = true;
  auto params = context.getParams().getAs<v1::rpc::JsRpcTarget::CallParams>();
  KJ_REQUIRE(params.which() == v1::rpc::JsRpcTarget::CallParams::METHOD_NAME);
  try {
    auto target = co_await bootstrap.openRpcTarget(params.getMethodName(), std::move(props), kj::mv(done));
    auto request = target.typelessRequest(interfaceId, methodId, params.totalSize(), {});
    auto builder = request.initAs<v1::rpc::JsRpcTarget::CallParams>();
    builder.setMethodName(JS_RPC_BIND_METHOD); copyCallParams(params, builder);
    context.releaseParams();
    co_return co_await context.tailCall(kj::mv(request));
  } catch (const kj::Exception& error) {
    bootstrap.observeRpcFailure(rpcFailureCode(error));
    throw;
  }
}

class LoopBindingService final: public kj::HttpService {
public:
  LoopBindingService(v1::rpc::ThreadedBootstrap::Client bootstrap, const kj::HttpHeaderTable& headers)
      : headers(headers), rpc(kj::mv(bootstrap)) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    return response.sendError(404, "Cap'n Proto CONNECT required", headers);
  }
  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders&, kj::AsyncIoStream& connection,
      ConnectResponse& response, kj::HttpConnectSettings) override {
    KJ_REQUIRE(host == "coworkerd-server", "invalid Cap'n Proto CONNECT host");
    response.accept(200, "OK", kj::HttpHeaders(headers));
    return rpc.accept(connection);
  }
private:
  const kj::HttpHeaderTable& headers;
  CoarseTwoPartyServer rpc;
};

class SelectedGateway final: public v1::rpc::SelectedIngress::Server {
public:
  SelectedGateway(SelectedIngressOwner& owner, capnp::HttpOverCapnpFactory& factory,
      std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
      BindingPreparationOwner* bindingOwner)
      : owner(owner), factory(factory), mailbox(std::move(mailbox)), memory(std::move(memory)), bindingOwner(bindingOwner) {}
  kj::Promise<void> take(TakeContext context) override {
    auto selected = mailbox->take(context.getParams().getTicket());
    KJ_REQUIRE(selected != nullptr, "selected ingress request cancelled or already consumed");
    context.getResults().setHttp(factory.kjToCapnp(
        kj::heap<SelectedRequestService>(owner, std::move(selected))));
    return kj::READY_NOW;
  }
  kj::Promise<void> control(ControlContext context) override {
    context.getResults().setHttp(factory.kjToCapnp(
        kj::Own<kj::HttpService>(&owner, kj::NullDisposer::instance)));
    return kj::READY_NOW;
  }
  kj::Promise<void> bindingFailure(BindingFailureContext context) override {
    KJ_REQUIRE(bindingOwner != nullptr && context.getParams().getCode().size() <= 128);
    bindingOwner->observeRpcFailure(context.getParams().getCode().cStr());
    return kj::READY_NOW;
  }
  kj::Promise<void> binding(BindingContext context) override {
    KJ_REQUIRE(bindingOwner != nullptr && context.getParams().hasTransport(), "Binding preparation requires its owners");
    auto selected = mailbox->take(context.getParams().getTicket());
    KJ_REQUIRE(selected != nullptr && selected->binding.has_value() && selected->grantReturn.has_value() && selected->grantReturn->isWaiting(),
        "Binding preparation cancelled or missing metadata");
    auto transport = context.getParams().getTransport();
    ControlIngressAttemptOpener opener(kj::cp(transport), selected, factory, memory);
    std::optional<BindingMemoryRefused> memoryFailure;
    auto props = [&]() -> kj::Promise<BindingPreparationOwner::Props> {
      auto response = co_await transport.fallbackPropsRequest().send();
      try { co_return copyBindingProps(response.getProps(), memory); }
      catch (const BindingMemoryRefused& error) {
        memoryFailure = error;
        kj::throwFatalException(error.rpcError());
      }
    };
    v1::rpc::EventDispatcher::Client dispatcher = nullptr;
    try { dispatcher = co_await bindingOwner->prepareBinding(selected, opener, props); }
    catch (const kj::Exception&) { if (!memoryFailure) throw; }
    if (memoryFailure) {
      if (selected->bindingRpc) kj::throwFatalException(memoryFailure->rpcError());
      dispatcher = kj::heap<BindingMemoryRefusalDispatcher>(factory, *memoryFailure);
    }
    context.getResults().setDispatcher(kj::mv(dispatcher));
  }
  kj::Promise<void> prepare(PrepareContext context) override {
    using Result = v1::rpc::SelectedIngress::Preparation;
    auto selected = mailbox->take(context.getParams().getTicket());
    KJ_REQUIRE(selected != nullptr && selected->http.has_value() && selected->grantReturn.has_value(),
        "ingress preparation requires owned metadata and a reserved result receiver");
    auto sender = *selected->grantReturn;
    if (!sender.isWaiting()) {
      context.getResults().setResult(Result::CANCELLED);
      co_return;
    }
    std::optional<PreparedIngressResult> prepared;
    if (context.getParams().hasTransport()) {
      ControlIngressAttemptOpener opener(context.getParams().getTransport(), selected, factory, memory);
      prepared = co_await owner.prepareSelectedWithTransport(selected, opener);
    } else {
      prepared = co_await owner.prepareSelected(selected);
    }
    if (!prepared) {
      if (!sender.isWaiting()) {
        context.getResults().setResult(Result::CANCELLED);
        co_return;
      }
      context.getResults().setResult(Result::COMPATIBILITY);
      context.getResults().setHttp(factory.kjToCapnp(
          kj::heap<SelectedRequestService>(owner, std::move(selected))));
      co_return;
    }
    if (!sender.isWaiting()) {
      context.getResults().setResult(Result::CANCELLED);
      co_return;
    }
    if (auto* http = std::get_if<PreparedIngressHttp>(&*prepared)) {
      KJ_REQUIRE(http->service.get() != nullptr, "prepared HTTP result requires a service");
      context.getResults().setResult(Result::PREPARED_HTTP);
      context.getResults().setHttp(factory.kjToCapnp(
          kj::heap<SelectedRequestService>(owner, std::move(selected), kj::mv(http->service))));
      co_return;
    }
    if (std::holds_alternative<PreparedIngressOpened>(*prepared)) {
      context.getResults().setResult(Result::OPENED_NATIVE);
      co_return;
    }
    auto& native = std::get<PreparedIngressExecution>(*prepared);
    KJ_REQUIRE(native.policy.get() != nullptr, "prepared execution requires its CONTROL policy");
    auto control = newIngressExecutionControl(kj::mv(native.policy), factory, memory);
    if (!control) {
      context.getResults().setResult(Result::CAPACITY);
      co_return;
    }
    // No await between capability reservation, grant publication and the reply.
    // A receiver must wait for this reply before taking the grant. Cancellation
    // drops the unconsumed grant; failed publication drops the CONTROL policy.
    switch (sender.publish(std::move(native.grant))) {
      case ExecutionGrantHandoff::Published::ACCEPTED:
        context.getResults().setControl(kj::mv(*control));
        context.getResults().setResult(Result::NATIVE); break;
      case ExecutionGrantHandoff::Published::CANCELLED:
        context.getResults().setResult(Result::CANCELLED); break;
      case ExecutionGrantHandoff::Published::NO_MEMORY:
        context.getResults().setResult(Result::CAPACITY); break;
      case ExecutionGrantHandoff::Published::ALREADY_SETTLED:
        KJ_FAIL_REQUIRE("ingress execution result was already published or consumed");
    }
  }
private:
  SelectedIngressOwner& owner;
  capnp::HttpOverCapnpFactory& factory;
  std::shared_ptr<SelectedIngressMailbox> mailbox;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  BindingPreparationOwner* bindingOwner;
};

class ForwardingService final: public kj::HttpService, public kj::HttpServerCallbacks, public kj::HttpServerErrorHandler {
public:
  ForwardingService(v1::rpc::SelectedIngress::Client gateway, capnp::HttpOverCapnpFactory& factory,
      const IngressRoutingPublication& routing, std::shared_ptr<SelectedIngressMailbox> mailbox,
      std::shared_ptr<InvocationSocketBudget> sockets, std::shared_ptr<NativeExecutionByteBudget> memory,
      const std::atomic<bool>& draining, std::atomic<uint64_t>& refusals, kj::HttpHeaderId loopHeader, unsigned loop,
      bool preparesNative, NativeExecutionOwner& native, kj::Timer& timer, kj::TaskSet& background,
      const kj::HttpHeaderTable& errorHeaders)
      : gateway(kj::mv(gateway)), factory(factory), reader(routing), mailbox(std::move(mailbox)),
        sockets(std::move(sockets)), memory(std::move(memory)),
        owner(factory.capnpToKj(this->gateway.controlRequest().send().getHttp())),
        draining(draining), refusals(refusals), loopHeader(loopHeader), loopId(kj::str(loop)),
        preparesNative(preparesNative), native(native), timer(timer), background(background), errorHeaders(errorHeaders) {}

  bool shouldClose() override { return draining.load(std::memory_order_acquire); }
  kj::Promise<void> handleApplicationError(kj::Exception error,
      kj::Maybe<kj::HttpService::Response&> response) override {
    KJ_IF_SOME(out, response) {
      return out.sendError(500, "Coworkerd execution failed", errorHeaders);
    }
    return kj::mv(error);
  }

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    // Every forwarding-loop response carries its owner ID for affinity tests.
    LoopResponse traced(response, loopHeader, loopId);
    if (std::string_view(url.cStr(), url.size()).starts_with("/__coworkerd/")) {
      co_return co_await owner->request(method, url, headers, body, traced);
    }
    const bool descriptors = sockets->acceptedOverBudget();
    auto policyMemory = preparesNative && !descriptors ? IngressExecutionHttp::tryReserve(memory) : nullptr;
    auto receiver = preparesNative && policyMemory != nullptr && !descriptors ? ExecutionGrantHandoff::reserve(memory)
                                                 : std::optional<ExecutionGrantHandoff::Receiver>{};
    auto selected = descriptors || (preparesNative && (!receiver || policyMemory == nullptr)) ? nullptr
        : selectIngressRequest(reader, memory, method, url, headers,
            receiver ? std::optional{receiver->sender()} : std::nullopt);
    if (!selected) {
      auto refused = headers.cloneShallow();
      refused.clear();
      refused.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
      InvocationRejection rejection{503, "OVERLOADED",
          descriptors ? "node descriptors" : "node ingress memory"};
      rejection.notExecuted = rejection.retryable = true;
      // Only fixed platform text is formatted here: the redaction cache is control-owned.
      const auto message = invocationRefusalBody(rejection, monotonicTimeMs(), rejection.reason);
      refusals.fetch_add(1, std::memory_order_relaxed);
      auto output = traced.send(rejection.status, "Service Unavailable", refused, message.size());
      if (method != kj::HttpMethod::HEAD)
        co_await output->write(kj::arrayPtr(message.data(), message.size()).asBytes());
      co_return;
    }
    const auto ticket = mailbox->put(selected);
    KJ_DEFER(mailbox->cancel(ticket));
    if (preparesNative) {
      auto attempt = std::make_shared<AcceptingIngressAttempt>(selected, native, factory, timer,
          background, memory, std::move(policyMemory));
      KJ_DEFER(if (attempt) attempt->releaseRequest());
      auto request = gateway.prepareRequest(); request.setTicket(ticket);
      request.setTransport(kj::heap<AcceptingIngressTransport>(attempt));
      auto pending = request.send();
      // This guard is destroyed before pending sends its RPC cancellation, so
      // CONTROL can read the original time even when it consumes cancellation
      // immediately on another thread.
      KJ_DEFER(selected->releasedAtNanos->store(
          (timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS, std::memory_order_release));
      auto reply = co_await pending;
      using Result = v1::rpc::SelectedIngress::Preparation;
      if (reply.getResult() == Result::OPENED_NATIVE) {
        KJ_REQUIRE(attempt->hasAccepted() && !reply.hasHttp() && !reply.hasControl() && !receiver->take());
        receiver.reset();
        co_return co_await attempt->forward(method, url, headers, body, traced);
      }
      KJ_REQUIRE(!attempt->hasAccepted(), "prepared result discarded an accepted execution");
      if (reply.getResult() == Result::COMPATIBILITY || reply.getResult() == Result::PREPARED_HTTP) {
        KJ_REQUIRE(reply.hasHttp() && !reply.hasControl() && !receiver->take(), "invalid HTTP preparation");
        receiver.reset(); attempt.reset();
        auto service = factory.capnpToKj(reply.getHttp());
        co_return co_await service->request(method, url, headers, body, traced);
      }
      if (reply.getResult() == Result::CAPACITY) {
        KJ_REQUIRE(!reply.hasControl() && !reply.hasHttp() && !receiver->take());
        receiver.reset();
        auto out = headers.cloneShallow(); out.clear(); out.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
        InvocationRejection refusal{503, "OVERLOADED", "node ingress preparation memory"};
        refusal.notExecuted = refusal.retryable = true;
        const auto message = invocationRefusalBody(refusal, monotonicTimeMs(), refusal.reason);
        refusals.fetch_add(1, std::memory_order_relaxed);
        auto output = traced.send(503, "Service Unavailable", out, message.size());
        if (method != kj::HttpMethod::HEAD)
          co_await output->write(kj::arrayPtr(message.data(), message.size()).asBytes());
        co_return;
      }
      KJ_REQUIRE(reply.getResult() == Result::NATIVE && reply.hasControl() && !reply.hasHttp(),
          "preparation did not provide a native execution and its policy");
      // Take only after the matching capability arrived. Losing the RPC reply
      // cancels the receiver and returns the unsubmitted grant automatically.
      auto delivery = receiver->take(); KJ_REQUIRE(delivery.has_value()); receiver.reset();
      auto policy = std::make_shared<IngressExecutionHttp>(reply.getControl(), factory, timer, background, attempt->takeReservation());
      auto lease = std::make_shared<RequestLease>(timer);
      OpenEvent opened{nullptr, kj::READY_NOW};
      std::function<void(int64_t)> releaseRequest;
      KJ_DEFER(if (releaseRequest) releaseRequest(
          (timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS));
      auto open = [&]() -> kj::Promise<void> {
        KJ_REQUIRE(!headers.isWebSocket(), "ordinary native preparation cannot upgrade");
        auto transport = co_await native.get(delivery->grant.destination, delivery->grant.nodeIncarnation);
        opened = transport->openGranted(std::move(delivery->grant), {}, lease);
        releaseRequest = std::move(opened.requestReleased); opened.requestReleased = {};
        co_await kj::mv(opened.ready);
      };
      kj::Maybe<kj::Exception> failure;
      try { co_await policy->watchOpening(open()); }
      catch (const kj::Exception& error) { failure = error.clone(); }
      KJ_IF_SOME(error, failure) {
        // Only CONTROL decides the platform result; this owner never retries.
        delivery.reset();
        if (opened.httpEvents.requestFinished) opened.httpEvents.requestFinished();
        opened.httpEvents = {};
        auto refusal = co_await policy->openingFailure(error);
        if (refusal.refusal.get() == nullptr) co_return co_await kj::Promise<void>(error.clone());
        co_return co_await relayHttp(background, kj::mv(refusal.refusal), method, kj::str(url),
            headers.clone(), body, traced, policy->hooks());
      }
      auto http = opened.dispatcher.getHttpServiceRequest().send();
      auto service = policy->wrapNative(factory.capnpToKj(http.getHttp()).attach(kj::mv(http)), opened, lease);
      // The enclosing scope releases the request at response completion or
      // cancellation; backend lease/budget exports can outlive that response.
      co_return co_await relayExecutionHttp(background, kj::mv(service), std::move(opened), lease, timer,
          method, kj::str("http://", selected->host.c_str(), url), headers.clone(), body, traced, policy->hooks());
    }
    auto take = gateway.takeRequest();
    take.setTicket(ticket);
    auto service = factory.capnpToKj(take.send().getHttp());
    co_await service->request(method, url, headers, body, traced);
  }

  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& headers, kj::AsyncIoStream& connection,
      ConnectResponse& response, kj::HttpConnectSettings settings) override {
    return owner->connect(host, headers, connection, response, settings);
  }

private:
  class LoopResponse final: public Response {
  public:
    LoopResponse(Response& downstream, kj::HttpHeaderId header, kj::StringPtr loop)
        : downstream(downstream), header(header), loop(loop) {}

    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> size) override {
      auto tagged = headers.cloneShallow();
      tagged.setPtr(header, loop);
      return downstream.send(status, text, tagged, size);
    }

    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      auto tagged = headers.cloneShallow();
      tagged.setPtr(header, loop);
      return downstream.acceptWebSocket(tagged);
    }

  private:
    Response& downstream;
    kj::HttpHeaderId header;
    kj::StringPtr loop;
  };

  v1::rpc::SelectedIngress::Client gateway;
  capnp::HttpOverCapnpFactory& factory;
  IngressRoutingPublication::Reader reader;
  std::shared_ptr<SelectedIngressMailbox> mailbox;
  std::shared_ptr<InvocationSocketBudget> sockets;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  kj::Own<kj::HttpService> owner;
  const std::atomic<bool>& draining;
  std::atomic<uint64_t>& refusals;
  kj::HttpHeaderId loopHeader;
  kj::String loopId;
  const bool preparesNative;
  NativeExecutionOwner& native;
  kj::Timer& timer;
  kj::TaskSet& background;
  const kj::HttpHeaderTable& errorHeaders;
};

std::array<kj::OwnFd, 2> ownerChannel() {
  int descriptors[2];
#ifdef __linux__
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, descriptors));
#else
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, descriptors));
#endif
  std::array<kj::OwnFd, 2> channel{kj::OwnFd(descriptors[0]), kj::OwnFd(descriptors[1])};
#ifdef __APPLE__
  for (auto& end : channel) KJ_SYSCALL(fcntl(end.get(), F_SETFD, FD_CLOEXEC));
#endif
  return channel;
}

}  // namespace

v1::rpc::ThreadedBootstrap::Client newLoopBindingBootstrap(v1::rpc::SelectedIngress::Client gateway,
    std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
    NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background) {
  return kj::heap<LoopBindingBootstrap>(kj::mv(gateway), std::move(mailbox), std::move(memory),
      native, factory, timer, background);
}

v1::rpc::SelectedIngress::Client newSelectedIngressGateway(SelectedIngressOwner& gateway,
    capnp::HttpOverCapnpFactory& factory, std::shared_ptr<SelectedIngressMailbox> mailbox,
    std::shared_ptr<NativeExecutionByteBudget> memory, BindingPreparationOwner* bindingOwner) {
  return kj::heap<SelectedGateway>(gateway, factory, std::move(mailbox), std::move(memory), bindingOwner);
}

std::optional<v1::rpc::IngressExecutionControl::Client> newIngressExecutionControl(
    kj::Own<IngressExecutionPolicy> policy, capnp::HttpOverCapnpFactory& factory,
    std::shared_ptr<NativeExecutionByteBudget> memory) {
  auto credit = std::make_unique<NativeExecutionByteCredit>(
      std::move(memory), NativeExecutionBytes::INGRESS, INGRESS_CONTROL_BYTES);
  if (!credit->isAcquired()) return {};
  return v1::rpc::IngressExecutionControl::Client(
      kj::heap<IngressExecutionControl>(kj::mv(policy), factory, std::move(credit)));
}

kj::Own<kj::ConnectionReceiver> newInvocationListener(kj::Own<kj::ConnectionReceiver> listener,
    std::optional<ServerConfig::TcpKeepalive> keepalive, kj::Timer& timer,
    std::shared_ptr<InvocationSocketBudget> sockets, InvocationSocket kind) {
  return kj::heap<FairConnectionReceiver>(kj::mv(listener), keepalive, timer, std::move(sockets), kind);
}

class ForwardingLoops::Loop {
public:
  Loop(kj::OwnFd socket, kj::OwnFd channel, unsigned id, ServerConfig::TcpKeepalive keepalive,
      const std::atomic<bool>& draining, std::shared_ptr<InvocationSocketBudget> sockets,
      std::shared_ptr<NativeExecutionByteBudget> memory, const IngressRoutingPublication& routing,
      std::shared_ptr<SelectedIngressMailbox> mailbox, bool preparesNative, unsigned loopCount,
      std::string bindingAddress) {
    auto exit = kj::newPromiseAndCrossThreadFulfiller<void>();
    auto drained = kj::newPromiseAndCrossThreadFulfiller<void>();
    exited = kj::mv(exit.promise);
    drainedConnection = kj::mv(drained.promise);
    auto handoff = std::make_unique<Handoff>(Handoff{
        kj::mv(socket), kj::mv(channel), {}, kj::mv(exit.fulfiller), kj::mv(drained.fulfiller)});
    auto ready = handoff->started.get_future();
    thread = std::thread([this, handoff = std::move(handoff), bindingAddress = std::move(bindingAddress), id, keepalive, preparesNative, loopCount, &draining, &routing, sockets = std::move(sockets), memory = std::move(memory), mailbox = std::move(mailbox)] {
      ForwardingLogCallback logCallback;
      bool startedServing = false;
      try {
        const auto name = kj::str("cow-ingress-", id);
#ifdef __APPLE__
        pthread_setname_np(name.cStr());
#else
        pthread_setname_np(pthread_self(), name.cStr());
#endif
        auto io = kj::setupAsyncIo();
        configureNodeEventLoop(io.waitScope);
        auto& timer = io.provider->getTimer();
        auto listener = newInvocationListener(
            io.lowLevelProvider->wrapListenSocketFd(kj::mv(handoff->socket)), keepalive, timer,
            sockets, InvocationSocket::INGRESS);
        auto control = io.lowLevelProvider->wrapSocketFd(kj::mv(handoff->channel));
        capnp::ByteStreamFactory bytes;
        kj::HttpHeaderTable::Builder builder;
        auto loopHeader = builder.add("X-Coworkerd-Forwarding-Loop");
        capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
        auto headers = builder.build();
        class TaskErrors final: public kj::TaskSet::ErrorHandler {
          void taskFailed(kj::Exception&&) override { KJ_LOG(ERROR, "ingress execution task failed"); }
        } errors;
        kj::TaskSet deletes(errors);
        NativeExecutionOwner native(io.provider->getNetwork(), timer, deletes, id + 1, sockets, memory, loopCount);
        capnp::TwoPartyClient client(*control);
        kj::TaskSet background(errors);
        ForwardingService service(client.bootstrap().castAs<v1::rpc::SelectedIngress>(), factory,
            routing, mailbox, sockets, memory, draining, refusals, loopHeader, id,
            preparesNative, native, timer, background, *headers);
        kj::HttpServer server(timer, *headers, service,
            {.errorHandler = service, .callbacks = service, .cancelHttpOnClientDisconnect = true});

        LoopBindingService bindingService(newLoopBindingBootstrap(
            client.bootstrap().castAs<v1::rpc::SelectedIngress>(), mailbox, memory, native, factory, timer, background), *headers);
        kj::HttpServer bindingServer(timer, *headers, bindingService);
        kj::Own<kj::ConnectionReceiver> bindingListener;
        kj::Promise<void> bindingServing = kj::NEVER_DONE;
        if (!bindingAddress.empty()) {
          auto address = io.provider->getNetwork().parseAddress(bindingAddress.c_str()).wait(io.waitScope);
          bindingListener = newInvocationListener(address->listen(), std::nullopt, timer, sockets, InvocationSocket::BINDING);
          bindingServing = bindingServer.listenHttp(*bindingListener);
        }

        auto close = kj::newPromiseAndCrossThreadFulfiller<void>();
        auto drain = kj::newPromiseAndCrossThreadFulfiller<void>();
        auto stop = kj::newPromiseAndCrossThreadFulfiller<void>();
        auto accepting = server.listenHttp(*listener).exclusiveJoin(kj::mv(close.promise))
            .then([&listener] { listener = nullptr; }).fork();
        auto disconnect = client.onDisconnect().then([] {
          KJ_FAIL_REQUIRE("the ingress loop lost its control channel");
        });
        auto drainingConnections = drain.promise.then([&accepting] { return accepting.addBranch(); })
            .then([&server] { return server.drain(); })
            .then([&]() -> kj::Promise<void> { handoff->drained->fulfill(); return kj::NEVER_DONE; });
        handoff->started.set_value({kj::mv(close.fulfiller), kj::mv(drain.fulfiller), kj::mv(stop.fulfiller)});
        startedServing = true;
        accepting.addBranch().then([]() -> kj::Promise<void> { return kj::NEVER_DONE; })
            .exclusiveJoin(kj::mv(disconnect)).exclusiveJoin(kj::mv(drainingConnections))
            .exclusiveJoin(kj::mv(bindingServing)).exclusiveJoin(kj::mv(stop.promise)).wait(io.waitScope);
        handoff->exit->fulfill();
      } catch (...) {
        if (startedServing) handoff->exit->reject(kj::getCaughtExceptionAsKj());
        else handoff->started.set_exception(std::current_exception());
      }
    });
    try {
      commands = ready.get();
    } catch (...) {
      thread.join();
      throw;
    }
  }

  ~Loop() {
    commands.stop->fulfill();
    thread.join();
  }

  std::atomic<uint64_t> refusals{0};
  kj::Promise<void> exited = kj::NEVER_DONE;
  kj::Promise<void> drainedConnection = kj::NEVER_DONE;
  void stopAccepting() { commands.close->fulfill(); }
  void drain() { commands.drain->fulfill(); }

private:
  struct Commands {
    kj::Own<kj::CrossThreadPromiseFulfiller<void>> close, drain, stop;
  };
  struct Handoff {
    kj::OwnFd socket, channel;
    std::promise<Commands> started;
    kj::Own<kj::CrossThreadPromiseFulfiller<void>> exit, drained;
  };
  Commands commands;
  std::thread thread;
};

ForwardingLoops::ForwardingLoops(kj::LowLevelAsyncIoProvider& provider, SelectedIngressOwner& gateway,
    capnp::HttpOverCapnpFactory& factory, const IngressRoutingPublication& routing,
    const std::string& address, unsigned count, ServerConfig::TcpKeepalive keepalive,
    std::shared_ptr<InvocationSocketBudget> sockets, std::shared_ptr<NativeExecutionByteBudget> memory,
    BindingPreparationOwner* bindingOwner, std::vector<std::string> bindingAddresses)
    : gateway(gateway), mailbox(std::make_shared<SelectedIngressMailbox>()),
      owner(newSelectedIngressGateway(gateway, factory, mailbox, memory, bindingOwner)) {
  KJ_REQUIRE(bindingAddresses.empty() || (bindingOwner != nullptr && bindingAddresses.size() == count),
      "each forwarding owner requires one Binding address and a CONTROL preparation owner");
  auto listeners = listenSockets(address, count);
  boundPort = listeners.port;
  for (unsigned i = 0; i < count; ++i) {
    auto channel = ownerChannel();
    owner.accept(provider.wrapSocketFd(kj::mv(channel[0])));
    loops.push_back(std::make_unique<Loop>(
        kj::mv(listeners.sockets[i]), kj::mv(channel[1]), i, keepalive, draining, sockets, memory, routing, mailbox, gateway.usesNativeIngressPreparation(), count,
        bindingAddresses.empty() ? std::string() : std::move(bindingAddresses[i])));
  }
}

ForwardingLoops::~ForwardingLoops() noexcept(false) = default;

void ForwardingLoops::collectRefusals() {
  uint64_t count = 0;
  for (auto& loop : loops) count += loop->refusals.exchange(0, std::memory_order_relaxed);
  if (count != 0) gateway.observeForwardingRefusals(count);
}

kj::Promise<void> ForwardingLoops::observeRefusals(kj::Timer& timer) {
  for (;;) {
    co_await timer.afterDelay(100 * kj::MILLISECONDS);
    collectRefusals();
  }
}

kj::Promise<void> ForwardingLoops::run(kj::Timer& timer) {
  auto exits = kj::heapArrayBuilder<kj::Promise<void>>(loops.size());
  for (auto& loop : loops) exits.add(kj::mv(loop->exited));
  return kj::joinPromisesFailFast(exits.finish()).exclusiveJoin(observeRefusals(timer));
}

void ForwardingLoops::beginDrain() { draining.store(true, std::memory_order_release); }

void ForwardingLoops::stopAccepting() {
  for (auto& loop : loops) loop->stopAccepting();
}

kj::Promise<void> ForwardingLoops::drain() {
  auto done = kj::heapArrayBuilder<kj::Promise<void>>(loops.size());
  for (auto& loop : loops) {
    loop->drain();
    done.add(kj::mv(loop->drainedConnection));
  }
  return kj::joinPromisesFailFast(done.finish()).then([this] { collectRefusals(); });
}

}  // namespace coworkerd
