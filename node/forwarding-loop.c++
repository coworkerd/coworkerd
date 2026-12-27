#include "asset-layer.h"
#include "catalog/resident-assets.h"
#include "forwarding-loop.h"
#include "log-cleaning.h"
#include <iostream>
#include <mutex>
#include "caller-lease.h"
#include "short-caller.h"
#include "short-http.h"
#include "event-loop.h"
#include "binding-rpc.h"
#include "binding-memory.h"
#include "ingress-execution-control.h"
#include "ingress-execution-http.h"
#include "native-execution-owner.h"
#include "ordinary-websocket-transport.h"
#include "peer-liveness.h"
#include "peer-session-pool.h"
#include "rpc-clock.h"
#include "rpc-error.h"
#include "support.h"
#include "coworkerd.capnp.h"

#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <kj/compat/http.h>

#include <arpa/inet.h>
#include <array>
#include <cmath>
#include <cstring>
#include <fcntl.h>
#include <future>
#include <limits>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <thread>

namespace coworkerd {
namespace {

// Each loop writes only to its own bounded queue. CONTROL owns the redaction
// cache. Never truncate raw text: a partial value could escape redaction.
class ForwardingDiagnostics {
public:
  void push(kj::LogSeverity severity, const char* file, int line, int depth, kj::StringPtr text) {
    std::lock_guard lock(mutex);
    if (pending.size() < 16 && text.size() <= 8192) {
      auto message = kj::str(kj::repeat('_', depth), file, ":", line, ": ", severity, ": ", text);
      if (message.size() <= 8192) {
        pending.push_back({monotonicTimeMs(), std::string(message.begin(), message.size())});
        return;
      }
    }
    ++omitted;
  }

  void flush() {
    std::vector<Entry> batch;
    uint64_t dropped;
    {
      std::lock_guard lock(mutex);
      batch.swap(pending);
      dropped = std::exchange(omitted, 0);
    }
    for (auto& entry : batch) {
      if (monotonicTimeMs() - entry.at >= LOG_LINE_STALE_MS) ++dropped;
      else std::cerr << cleanLogDiagnostic(std::move(entry.text)) << '\n';
    }
    if (dropped) std::cerr << "forwarding loop diagnostics omitted: " << dropped << '\n';
  }

private:
  struct Entry { double at; std::string text; };
  std::mutex mutex;
  std::vector<Entry> pending;
  uint64_t omitted = 0;
};

class ForwardingLogCallback final: public kj::ExceptionCallback {
public:
  explicit ForwardingLogCallback(ForwardingDiagnostics& diagnostics): diagnostics(diagnostics) {}
  void logMessage(kj::LogSeverity severity, const char* file, int line, int depth, kj::String&& text) override {
    diagnostics.push(severity, file, line, depth, text);
  }
private:
  ForwardingDiagnostics& diagnostics;
};

struct ListenerAddress {
  explicit ListenerAddress(const kj::NetworkAddress::UnixListenAddress& resolved)
      : length(resolved.bytes.size()), wildcard(resolved.wildcard) {
    KJ_REQUIRE(length >= sizeof(sa_family_t) && length <= sizeof(address), "invalid resolved listener address");
    std::memcpy(&address, resolved.bytes.begin(), length);
  }

  bool isTcp() const { return address.ss_family == AF_INET || address.ss_family == AF_INET6; }
  uint16_t port() const {
    if (address.ss_family == AF_INET) return ntohs(reinterpret_cast<const sockaddr_in&>(address).sin_port);
    if (address.ss_family == AF_INET6) return ntohs(reinterpret_cast<const sockaddr_in6&>(address).sin6_port);
    return 0;
  }
  void setPort(uint16_t value) {
    if (address.ss_family == AF_INET) reinterpret_cast<sockaddr_in&>(address).sin_port = htons(value);
    if (address.ss_family == AF_INET6) reinterpret_cast<sockaddr_in6&>(address).sin6_port = htons(value);
  }

  sockaddr_storage address{};
  socklen_t length;
  bool wildcard;
};

bool tryHoldPort(std::map<uint16_t, kj::OwnFd>& reservations, uint16_t port) {
#ifdef __linux__
  if (!reservations.contains(port)) {
    KJ_IF_SOME(socket, tryReserveListenerPort(port)) {
      reservations.emplace(port, kj::mv(socket));
    } else {
      return false;
    }
  }
#endif
  return true;
}

void holdPort(std::map<uint16_t, kj::OwnFd>& reservations, uint16_t port) {
  KJ_REQUIRE(tryHoldPort(reservations, port), "TCP listen port reserved by another coworkerd node", port);
}

kj::OwnFd bindListenerSocket(const ListenerAddress& address, bool reusePort) {
#ifdef __linux__
  auto socket = KJ_SYSCALL_FD(::socket(address.address.ss_family, SOCK_STREAM | SOCK_CLOEXEC, 0));
#else
  auto socket = KJ_SYSCALL_FD(::socket(address.address.ss_family, SOCK_STREAM, 0));
  KJ_SYSCALL(fcntl(socket, F_SETFD, FD_CLOEXEC));
#endif
  const int enabled = 1;
  KJ_SYSCALL(setsockopt(socket, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)));
#ifdef __linux__
  if (reusePort) {
    KJ_SYSCALL(setsockopt(socket, SOL_SOCKET, SO_REUSEPORT, &enabled, sizeof(enabled)));
  }
#endif
  if (address.wildcard && address.address.ss_family == AF_INET6) {
    const int disabled = 0;
    KJ_SYSCALL(setsockopt(socket, IPPROTO_IPV6, IPV6_V6ONLY, &disabled, sizeof(disabled)));
  }
  KJ_SYSCALL(bind(socket, reinterpret_cast<const sockaddr*>(&address.address), address.length), address.port());
  return socket;
}

std::pair<kj::OwnFd, uint16_t> bindEphemeralListener(const ListenerAddress& first,
    std::map<uint16_t, kj::OwnFd>& reservations) {
  // Keep each rejected socket bound so the kernel picks a different port on
  // the next attempt. The successful socket stays bound and becomes the first
  // listener once the port reservation is held.
  std::vector<kj::OwnFd> rejected;
  for (unsigned attempt = 0; attempt < 8; ++attempt) {
    auto socket = bindListenerSocket(first, true);
    auto bound = first;
    KJ_SYSCALL(getsockname(socket, reinterpret_cast<sockaddr*>(&bound.address), &bound.length));
    const auto port = bound.port();
    KJ_REQUIRE(port != 0, "the kernel did not assign a TCP listen port");
    if (tryHoldPort(reservations, port)) return {kj::mv(socket), port};
    rejected.push_back(kj::mv(socket));
  }
  KJ_FAIL_REQUIRE("could not reserve a kernel-assigned TCP listen port");
}

struct BoundListeners {
  std::vector<std::vector<kj::OwnFd>> sockets;
  uint16_t port = 0;
};

BoundListeners listenSockets(kj::ArrayPtr<const kj::NetworkAddress::UnixListenAddress> resolved,
    unsigned count, std::map<uint16_t, kj::OwnFd>& reservations) {
  KJ_REQUIRE(count > 0 && resolved.size() > 0);
  const ListenerAddress first(resolved[0]);
  BoundListeners listeners;
  listeners.sockets.resize(count);
  kj::OwnFd initial;
  if (first.isTcp()) {
    listeners.port = first.port();
    if (listeners.port == 0) {
      auto [socket, port] = bindEphemeralListener(first, reservations);
      initial = kj::mv(socket);
      listeners.port = port;
    } else {
      holdPort(reservations, listeners.port);
    }
  }
  for (const auto& endpoint : resolved) {
    ListenerAddress address(endpoint);
    address.setPort(listeners.port);
    if (initial.get() < 0) initial = bindListenerSocket(address, address.isTcp());
    KJ_SYSCALL(::listen(initial, SOMAXCONN));
    listeners.sockets.front().push_back(kj::mv(initial));
    for (unsigned i = 1; i < count; ++i) {
#ifdef __linux__
      if (address.isTcp()) {
        auto socket = bindListenerSocket(address, true);
        KJ_SYSCALL(::listen(socket, SOMAXCONN));
        listeners.sockets[i].push_back(kj::mv(socket));
        continue;
      }
#endif
      // A Unix socket cannot be bound more than once. macOS also shares its
      // TCP listener among owners instead of opening a reuse-port group.
      auto duplicate = KJ_SYSCALL_FD(fcntl(listeners.sockets.front().back(), F_DUPFD_CLOEXEC, 0));
      listeners.sockets[i].push_back(kj::mv(duplicate));
    }
  }
  return listeners;
}

kj::Own<kj::ConnectionReceiver> wrapListeners(kj::LowLevelAsyncIoProvider& provider,
    std::vector<kj::OwnFd> sockets) {
  if (sockets.size() == 1) return provider.wrapListenSocketFd(kj::mv(sockets.front()));
  auto receivers = kj::heapArrayBuilder<kj::Own<kj::ConnectionReceiver>>(sockets.size());
  for (auto& socket : sockets) receivers.add(provider.wrapListenSocketFd(kj::mv(socket)));
  return kj::newAggregateConnectionReceiver(receivers.finish());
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
        // One outstanding accept per loop may race the shared check.
        static_assert(OTHER_ACCEPTED_STREAM_DESCRIPTORS + OTHER_PEER_SESSION_DESCRIPTORS +
            INGRESS_REFUSAL_DESCRIPTORS + MAX_NODE_FORWARDING_LOOPS < OTHER_INGRESS_DESCRIPTORS);
        while (kind == InvocationSocket::INGRESS && sockets->pauseIngressAccept())
          co_await timer.afterDelay(25 * kj::MILLISECONDS);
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
      : owner(owner), selected(std::move(selected)) {
    // Neither a direct take nor an empty preparation may bypass admission.
    KJ_REQUIRE(!owner.selectsIngressOnControl(), "missing catalog admission result");
  }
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
    KJ_REQUIRE(!failed && !completed && !upgradeHandedOff && !socketOpened,
        "execution failure already handled or ownership transferred");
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
    KJ_REQUIRE(!upgradeHandedOff && !socketOpened, "ordinary completion cannot settle an upgraded execution");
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
    KJ_REQUIRE(!failed && !completed && !upgradeHandedOff && !socketOpened && !socketDeclined &&
        context.getParams().hasHttp(),
        "execution cannot hand off HTTP ownership twice");
    if (context.getParams().hasOutput()) policy->bindSocketOutput(context.getParams().getOutput());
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
  kj::Promise<void> openWebSocket(OpenWebSocketContext context) override {
    auto input = context.getParams();
    const auto protocol = input.getProtocol();
    const auto nonce = input.getHandoffNonce();
    KJ_REQUIRE(!failed && !completed && !upgradeHandedOff && !socketOpened && !socketDeclined &&
        input.hasOwner() && protocol.size() <= 1024,
        "invalid accepting WebSocket commit");
    const std::string_view handoffNonce(nonce.begin(), nonce.size());
    KJ_REQUIRE(handoffNonce.empty() || validWebSocketHandoffNonce(handoffNonce), "invalid WebSocket handoff nonce");
    const auto opened = policy->openWebSocket(protocol, input.getOwner(), handoffNonce);
    socketOpened = true;
    auto result = context.getResults();
    result.setInvocationId(opened.invocation.c_str());
    result.setHandoffAllowed(opened.handoffAllowed);
    result.setWaitForPeerPump(opened.waitForPeerPump);
    result.setExecution(opened.execution);
    return kj::READY_NOW;
  }
  kj::Promise<void> declineWebSocket(DeclineWebSocketContext) override {
    KJ_REQUIRE(!completed && !upgradeHandedOff && !socketOpened && !socketDeclined,
        "WebSocket upgrade already decided");
    policy->declineWebSocket();
    socketDeclined = true;
    return kj::READY_NOW;
  }
  kj::Promise<void> webSocketProgress(WebSocketProgressContext context) override {
    KJ_REQUIRE(socketOpened, "WebSocket progress precedes the commit");
    const auto input = context.getParams();
    const auto observedAt = input.getObservedAtNanos();
    KJ_REQUIRE(observedAt >= 0, "negative WebSocket observation timestamp");
    policy->webSocketProgress({{input.getThrough(), kj::origin<kj::TimePoint>() + observedAt * kj::NANOSECONDS},
        input.getClosed()});
    return kj::READY_NOW;
  }
  kj::Promise<void> webSocketLimit(WebSocketLimitContext context) override {
    KJ_REQUIRE(socketOpened, "WebSocket limit query precedes the commit");
    const auto code = policy->webSocketLimit();
    context.getResults().setCode(code.c_str());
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
    const auto status = input.getResponseStatus();
    KJ_REQUIRE(status == 0 || (status >= 100 && status <= 599), "invalid late response status");
    policy->lateFailure({false, status, failureType(input.getType()), failureDetail(input.getDetail()), failureCode(input.getCode())}, completedAt);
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
  bool watchStarted = false, failed = false, completed = false, lateReported = false, upgradeHandedOff = false,
       socketOpened = false, socketDeclined = false;
  uint64_t completedAt = 0;
};

class RpcPeerAuthClient final: public PeerAuthClient {
public:
  RpcPeerAuthClient(v1::rpc::PeerControl::Client control, const PeerAuth& auth)
      : control(kj::mv(control)), auth(auth) {}

  uint64_t currentSigningGeneration() const override {
    return auth.signingGenerationAtomic();
  }

  kj::Promise<SignedPeerConnect> signConnect(
      const std::string& targetServerId, PeerCapabilities capabilities) override {
    auto req = control.signConnectRequest();
    req.setTargetServerId(targetServerId.c_str());
    req.setCapabilities(capabilities);
    auto res = co_await req.send();
    SignedPeerConnect out;
    out.signingGeneration = res.getSigningGeneration();
    auto challenge = res.getChallenge();
    out.challenge = {challenge.getKeyTag().cStr(), challenge.getTarget().cStr(), challenge.getNonce().cStr()};
    for (auto header : res.getHeaders()) {
      out.headers.emplace_back(header.getName().cStr(), header.getValue().cStr());
    }
    co_return out;
  }

  kj::Promise<PeerCapabilities> verifyConnectResponse(
      const SignedPeerConnect& signedConnect,
      const std::vector<std::pair<std::string, std::string>>& responseHeaders) override {
    auto req = control.verifyConnectResponseRequest();
    auto challenge = req.initChallenge();
    challenge.setKeyTag(signedConnect.challenge.keyTag.c_str());
    challenge.setTarget(signedConnect.challenge.target.c_str());
    challenge.setNonce(signedConnect.challenge.nonce.c_str());
    auto list = req.initHeaders(responseHeaders.size());
    for (size_t i = 0; i < responseHeaders.size(); ++i) {
      list[i].setName(responseHeaders[i].first.c_str());
      list[i].setValue(responseHeaders[i].second.c_str());
    }
    auto res = co_await req.send();
    co_return res.getCapabilities();
  }

private:
  v1::rpc::PeerControl::Client control;
  const PeerAuth& auth;
};

InvocationRejection readPeerRejection(v1::rpc::InvocationRejection::Reader reader) {
  InvocationRejection out;
  out.status = reader.getStatus() ? reader.getStatus() : uint16_t(503);
  out.code = reader.getCode().cStr();
  out.reason = reader.getReason().cStr();
  out.inFlight = reader.getInFlight();
  out.limit = reader.getLimit();
  out.avoidMs = reader.getAvoidMs();
  out.category = reader.getCategory().cStr();
  out.notExecuted = reader.getNotExecuted();
  out.retryable = reader.getRetryable();
  return out;
}

void writePeerRejection(v1::rpc::InvocationRejection::Builder builder, const InvocationRejection& rejection) {
  builder.setCode(rejection.code.c_str());
  builder.setReason(rejection.reason.c_str());
  builder.setInFlight(rejection.inFlight);
  builder.setLimit(rejection.limit);
  builder.setAvoidMs(rejection.avoidMs);
  builder.setStatus(rejection.status);
  if (!rejection.category.empty()) builder.setCategory(rejection.category.c_str());
  builder.setNotExecuted(rejection.notExecuted);
  builder.setRetryable(rejection.retryable);
}

v1::rpc::IngressExecutionControl::FailureType peerFailureType(kj::Exception::Type type) {
  using Type = v1::rpc::IngressExecutionControl::FailureType;
  switch (type) {
    case kj::Exception::Type::FAILED: return Type::FAILED;
    case kj::Exception::Type::OVERLOADED: return Type::OVERLOADED;
    case kj::Exception::Type::DISCONNECTED: return Type::DISCONNECTED;
    case kj::Exception::Type::UNIMPLEMENTED: return Type::UNIMPLEMENTED;
  }
  return Type::FAILED;
}

kj::StringPtr boundedPeerDetail(const kj::Exception& error) {
  auto text = error.getDescription();
  return text.size() > INGRESS_FAILURE_BYTES
      ? kj::StringPtr("execution failure detail exceeded metadata limit") : text;
}

class RejectConnectService final: public kj::HttpService {
public:
  RejectConnectService(const kj::HttpHeaderTable& headerTable, uint status, const char* text)
      : headerTable(headerTable), status(status), text(text) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    return response.sendError(status, text, headerTable);
  }
  kj::Promise<void> connect(kj::StringPtr, const kj::HttpHeaders&, kj::AsyncIoStream&,
      ConnectResponse& response, kj::HttpConnectSettings) override {
    response.reject(status, text, kj::HttpHeaders(headerTable), uint64_t(0));
    return kj::READY_NOW;
  }
private:
  const kj::HttpHeaderTable& headerTable;
  const uint status;
  const char* text;
};

constexpr uint64_t PEER_JS_RPC_TARGET_TYPE_ID = 0xa1a96525142a9d98ull;
constexpr kj::StringPtr PEER_JS_RPC_BIND_METHOD = "coworkerd-bind"_kj;

class LoopPeerJsRpcTarget final: public v1::rpc::JsRpcTarget::Server {
public:
  LoopPeerJsRpcTarget(capnp::Capability::Client inner,
      v1::rpc::PeerExecutionControl::Client control,
      bool hasLease,
      kj::TaskSet& background,
      std::function<void()> requestFinished)
      : inner(kj::mv(inner)),
        admission(std::make_unique<AdmissionRelease>(
            kj::mv(control), hasLease, background, std::move(requestFinished))) {}

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    KJ_REQUIRE(interfaceId == PEER_JS_RPC_TARGET_TYPE_ID && methodId == 0,
        "a Coworkerd JS RPC session carries one method call");
    auto params = context.getParams().getAs<v1::rpc::JsRpcTarget::CallParams>();
    auto request = inner.typelessRequest(interfaceId, methodId, params.totalSize(), {});
    auto builder = request.initAs<v1::rpc::JsRpcTarget::CallParams>();
    builder.setMethodName(PEER_JS_RPC_BIND_METHOD);
    auto handler = params.getResultsStreamHandler();
    if (handler.which() == v1::rpc::JsRpcTarget::CallParams::ResultsStreamHandler::EXTERNAL_PUSHER) {
      builder.getResultsStreamHandler().setExternalPusher(handler.getExternalPusher());
    }
    if (params.hasCallerSpanContext()) builder.getCallerSpanContext().set(params.getCallerSpanContext());
    // The runtime answers with a capability, not by running a method: the property is read.
    builder.getOperation().setGetProperty();
    context.releaseParams();
    // Transfer the one-shot admission reservation to the first top-level call
    // so admission returns when that call settles (success or failure), not
    // when downstream tenant stubs are eventually dropped.
    auto pending = std::move(admission);
    return {context.tailCall(kj::mv(request)).attach(std::move(pending)), false, true};
  }

private:
  struct AdmissionRelease {
    v1::rpc::PeerExecutionControl::Client control;
    bool hasLease;
    kj::TaskSet& background;
    std::function<void()> requestFinished;

    AdmissionRelease(v1::rpc::PeerExecutionControl::Client control, bool hasLease,
        kj::TaskSet& background, std::function<void()> requestFinished)
        : control(kj::mv(control)), hasLease(hasLease), background(background),
          requestFinished(std::move(requestFinished)) {}
    ~AdmissionRelease() noexcept(false) {
      if (requestFinished) requestFinished();
      if (hasLease) {
        auto done = control.finishHttpRequest().send().ignoreResult().catch_([](kj::Exception&&) {});
        background.add(kj::mv(done).attach(kj::mv(control)));
      }
    }
  };

  capnp::Capability::Client inner;
  std::unique_ptr<AdmissionRelease> admission;
};

class LoopPeerHttpService final: public kj::HttpService {
public:
  LoopPeerHttpService(kj::Own<kj::HttpService> inner,
      v1::rpc::PeerExecutionControl::Client control,
      kj::ForkedPromise<void> exit,
      capnp::HttpOverCapnpFactory& factory,
      std::shared_ptr<RequestLease> lease,
      kj::TaskSet& background)
      : inner(kj::mv(inner)), control(kj::mv(control)), exit(kj::mv(exit)), factory(factory),
        lease(std::move(lease)), background(background) {}

  ~LoopPeerHttpService() noexcept(false) {
    finishControl();
  }

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!used, "peer execution HTTP service already consumed");
    used = true;
    KJ_DEFER(finishControl());
    TrackedResponse tracked(response);
    kj::Maybe<kj::Exception> failure;
    try {
      co_await inner->request(method, url, headers, body, tracked).exclusiveJoin(exit.addBranch());
      co_return;
    } catch (const kj::Exception& error) {
      failure = error.clone();
    }
    auto& error = KJ_ASSERT_NONNULL(failure);
    auto report = control.runtimeFailureRequest();
    report.setResponseStatus(tracked.status);
    report.setType(peerFailureType(error.getType()));
    report.setCode(rpcFailureCode(error).c_str());
    report.setDetail(boundedPeerDetail(error));
    if (tracked.status != 0) {
      background.add(report.send().ignoreResult());
      co_return co_await kj::Promise<void>(error.clone());
    }
    auto resolution = co_await report.send();
    if (resolution.hasHttp()) {
      auto refusal = factory.capnpToKj(resolution.getHttp());
      co_return co_await refusal->request(method, url, headers, body, tracked);
    }
    co_return co_await kj::Promise<void>(error.clone());
  }

private:
  class TrackedResponse final: public Response {
  public:
    explicit TrackedResponse(Response& downstream): downstream(downstream) {}
    kj::Own<kj::AsyncOutputStream> send(uint code, kj::StringPtr text,
        const kj::HttpHeaders& headers, kj::Maybe<uint64_t> size) override {
      KJ_REQUIRE(status == 0 && code >= 100 && code <= 599, "invalid peer execution response");
      status = code;
      return downstream.send(code, text, headers, size);
    }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
      KJ_FAIL_REQUIRE("ordinary peer execution HTTP cannot upgrade");
    }
    uint16_t status = 0;
  private:
    Response& downstream;
  };

  void finishControl() {
    // The caller decides drain vs abandonment via CallerLease; the receiver
    // only releases its HTTP admission slot here and mirrors CallerLease.
    if (lease && !finishedControl) {
      finishedControl = true;
      auto done = control.finishHttpRequest().send().ignoreResult().catch_([](kj::Exception&&) {});
      background.add(kj::mv(done).attach(kj::mv(control)));
    }
  }

  kj::Own<kj::HttpService> inner;
  v1::rpc::PeerExecutionControl::Client control;
  kj::ForkedPromise<void> exit;
  capnp::HttpOverCapnpFactory& factory;
  std::shared_ptr<RequestLease> lease;
  kj::TaskSet& background;
  bool used = false;
  bool finishedControl = false;
};

using CreateManagedOwner = std::function<v1::rpc::ManagedSocketOutput::Client(
    std::weak_ptr<ManagedSocketWriteOwner::Endpoint>)>;

HttpRelayHooks acceptingIngressHooks(IngressExecutionHttp& policy, const OpenEvent& opened,
    const std::shared_ptr<WebSocketPolicyReports>& reports, const kj::HttpHeaders& requestHeaders,
    kj::HttpService::Response& response, kj::Timer& timer, kj::TaskSet& background,
    const std::shared_ptr<NativeExecutionByteBudget>& memory, AcceptingWebSocketReports* socketReports,
    CreateManagedOwner createOwner = {});

class LoopPeerWebSocketService final: public kj::HttpService {
public:
  LoopPeerWebSocketService(kj::Own<kj::HttpService> native, OpenEvent opened,
      std::shared_ptr<IngressExecutionHttp> policy, std::shared_ptr<WebSocketPolicyReports> reports,
      std::shared_ptr<RequestLease> lease, std::shared_ptr<NativeExecutionByteBudget> memory,
      kj::Timer& timer, kj::TaskSet& background, CreateManagedOwner createOwner, AcceptingWebSocketReports& acceptingReports)
      : native(kj::mv(native)), opened(std::move(opened)), policy(std::move(policy)), reports(std::move(reports)),
        lease(std::move(lease)), memory(std::move(memory)), timer(timer), background(background),
        createOwner(std::move(createOwner)), acceptingReports(acceptingReports) {}

  ~LoopPeerWebSocketService() noexcept(false) {
    if (opened.httpEvents.requestFinished) opened.httpEvents.requestFinished();
  }

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!std::exchange(used, true), "peer WebSocket service already consumed");
    if (method != kj::HttpMethod::GET || !headers.isWebSocket()) {
      InvocationRejection refusal{400, "WEBSOCKET_UPGRADE_MISMATCH",
          "the forwarded HTTP request did not match its WebSocket upgrade intent"};
      refusal.notExecuted = refusal.retryable = true;
      auto responseHeaders = headers.cloneShallow();
      responseHeaders.clear();
      responseHeaders.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
      const auto payload = invocationRefusalBody(refusal, monotonicTimeMs(), refusal.reason);
      auto out = response.send(400, "Bad Request", responseHeaders, payload.size());
      if (method != kj::HttpMethod::HEAD) {
        co_await out->write(kj::arrayPtr(payload.data(), payload.size()).asBytes());
      }
      co_return;
    }
    // The ingress owns the CallerLease; this loop observes it and reports
    // its transport outcome without starting a second drain.
    opened.responseCompleted = {};
    opened.requestReleased = {};
    auto hooks = acceptingIngressHooks(*policy, opened, reports, headers, response, timer, background, memory, &acceptingReports,
        std::move(createOwner));
    auto service = policy->wrapNative(kj::mv(native), opened, lease);
    co_await relayExecutionHttp(background, kj::mv(service), std::move(opened), nullptr, timer,
        method, kj::str(url), headers.clone(), body, response, std::move(hooks));
  }
private:
  kj::Own<kj::HttpService> native;
  OpenEvent opened;
  std::shared_ptr<IngressExecutionHttp> policy;
  std::shared_ptr<WebSocketPolicyReports> reports;
  std::shared_ptr<RequestLease> lease;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  kj::Timer& timer;
  kj::TaskSet& background;
  CreateManagedOwner createOwner;
  AcceptingWebSocketReports& acceptingReports;
  bool used = false;
};

class LoopPeerExecutionDispatcher final: public v1::rpc::EventDispatcher::Server {
public:
  LoopPeerExecutionDispatcher(OpenEvent opened, v1::rpc::PeerExecutionControl::Client control,
      kj::ForkedPromise<void> exit, std::shared_ptr<RequestLease> lease,
      capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background,
      std::shared_ptr<IngressExecutionHttp> socketPolicy, std::shared_ptr<WebSocketPolicyReports> socketReports,
      std::shared_ptr<NativeExecutionByteBudget> memory, CreateManagedOwner createOwner, AcceptingWebSocketReports& acceptingReports)
      : opened(std::move(opened)), control(kj::mv(control)), exit(kj::mv(exit)),
        lease(std::move(lease)), factory(factory), timer(timer), background(background),
        socketPolicy(std::move(socketPolicy)), socketReports(std::move(socketReports)), memory(std::move(memory)),
        createOwner(std::move(createOwner)), acceptingReports(acceptingReports) {}

  ~LoopPeerExecutionDispatcher() noexcept(false) {
    if (opened.httpEvents.requestFinished) {
      opened.httpEvents.requestFinished();
      opened.httpEvents = {};
    }
    if (!dispatched && lease) {
      auto done = control.finishHttpRequest().send().ignoreResult().catch_([](kj::Exception&&) {});
      background.add(kj::mv(done).attach(kj::mv(control)));
    }
  }

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    KJ_REQUIRE(!dispatched, "peer execution dispatcher already consumed");
    dispatched = true;
    auto call = opened.dispatcher.getHttpServiceRequest().send();
    auto raw = factory.capnpToKj(call.getHttp()).attach(kj::mv(call));
    if (socketPolicy) {
      opened.dispatcher = nullptr;
      context.initResults().setHttp(factory.kjToCapnp(kj::heap<LoopPeerWebSocketService>(
          kj::mv(raw), std::move(opened), std::move(socketPolicy), std::move(socketReports), lease, memory, timer, background,
          std::move(createOwner), acceptingReports)));
      return kj::READY_NOW;
    }
    kj::Own<kj::HttpService> wrapped = kj::mv(raw);
    if (opened.httpEvents.requestFinished) {
      wrapped = kj::heap<ExecutionHttpService>(kj::mv(wrapped), std::move(opened.httpEvents), timer, lease);
      opened.httpEvents = {};
    }
    auto service = kj::heap<LoopPeerHttpService>(
        kj::mv(wrapped), control, exit.addBranch().fork(), factory, lease, background);
    opened.dispatcher = nullptr;
    context.initResults().setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }

  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    KJ_REQUIRE(!dispatched && !socketPolicy, "peer execution dispatcher cannot open this RPC session");
    dispatched = true;
    auto started = opened.dispatcher.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(kj::heap<LoopPeerJsRpcTarget>(
        started.getTopLevel(), control, lease != nullptr, background,
        std::exchange(opened.httpEvents.requestFinished, {})));
    // Pass the runtime's session capability through unchanged: the kernel
    // watches it resolve to null to detect session completion.
    results.setSession(started.getSession());
    return kj::READY_NOW;
  }

private:
  OpenEvent opened;
  v1::rpc::PeerExecutionControl::Client control;
  kj::ForkedPromise<void> exit;
  std::shared_ptr<RequestLease> lease;
  capnp::HttpOverCapnpFactory& factory;
  kj::Timer& timer;
  kj::TaskSet& background;
  std::shared_ptr<IngressExecutionHttp> socketPolicy;
  std::shared_ptr<WebSocketPolicyReports> socketReports;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  CreateManagedOwner createOwner;
  AcceptingWebSocketReports& acceptingReports;
  bool dispatched = false;
};

class LoopPeerObjectDispatcher;

class LoopPeerBootstrap final: public v1::rpc::PeerServer::Server {
public:
  LoopPeerBootstrap(v1::rpc::PeerControl::Client peerControl,
      capnp::HttpOverCapnpFactory& factory,
      NativeExecutionOwner& native,
      std::shared_ptr<PeerInvocationMailbox> mailbox,
      std::shared_ptr<SelectedIngressMailbox> peerObjectMailbox,
      PeerCallerLeaseSource* peerCallerLeases,
      std::shared_ptr<BindingFrameRoute> frameRoute,
      std::shared_ptr<NativeExecutionByteBudget> memory,
      kj::Timer& timer,
      kj::TaskSet& background,
      std::shared_ptr<PeerReceiveLiveness> liveness,
      bool authenticated,
      PeerCapabilities peerCapabilities,
      RpcMessageCounts& rpcMessages,
      std::atomic<uint64_t>& sentCounter,
      std::atomic<uint64_t>& receivedCounter,
      std::atomic<uint64_t>& peerIngressRefusals,
      std::atomic<uint64_t>& peerBindingRefusals)
      : peerControl(kj::mv(peerControl)), factory(factory), native(native),
        mailbox(std::move(mailbox)), peerObjectMailbox(std::move(peerObjectMailbox)),
        peerCallerLeases(peerCallerLeases), frameRoute(std::move(frameRoute)), memory(std::move(memory)), timer(timer),
        background(background), liveness(std::move(liveness)),
        authenticated(authenticated), peerCapabilities(peerCapabilities),
        rpcMessages(rpcMessages), sentCounter(sentCounter), receivedCounter(receivedCounter),
        peerIngressRefusals(peerIngressRefusals), peerBindingRefusals(peerBindingRefusals) {}

  kj::Promise<void> keepAlive(KeepAliveContext) override {
    liveness->receivedPing();
    syncCounters();
    return kj::READY_NOW;
  }

  kj::Promise<void> openObjectInvocation(OpenObjectInvocationContext context) override;
  kj::Promise<void> shortObject(ShortObjectContext context) override;
  kj::Promise<void> updateShortCaller(UpdateShortCallerContext context) override {
    auto params = context.getParams();
    KJ_REQUIRE(authenticated && (peerCapabilities & PEER_SHORT_OBJECT));
    shortCallers.update(timer, params.getAttempt(), readCallerLeaseState(timer, params.getState()), params.getClosed());
    return kj::READY_NOW;
  }

  kj::Promise<void> openInvocation(OpenInvocationContext context) override {
    syncCounters();
    auto remote = context.getParams().getInvocation();
    const auto callerState = readCallerLeaseState(timer, remote.getCallerLeaseState());
    // Only the legacy peer path carries native capability props.
    if (!remote.getCoworkerdProps().isNull()) {
      auto req = legacy().openInvocationRequest();
      req.setInvocation(remote);
      writeCallerLeaseState(timer, callerState, req.getInvocation().initCallerLeaseState());
      auto res = co_await req.send();
      context.getResults().setResult(res.getResult());
      co_return;
    }

    const auto remainingMs = remote.getRemainingMs();
    const auto receivedAtMonotonicMs = monotonicTimeMs();
    KJ_REQUIRE(std::isfinite(remainingMs) && remainingMs >= 0, "remote lease remainingMs is invalid");
    KJ_REQUIRE(std::isfinite(receivedAtMonotonicMs + remainingMs), "remote lease deadline overflow");
    const auto expiresAtMonotonicMs = receivedAtMonotonicMs + remainingMs;
    KJ_REQUIRE(remote.getVersionPins().size() > 0 &&
        remote.getVersionPins().size() <= MAX_DEPLOYMENT_CLOSURE, "invalid remote version pin count");

    uint64_t metadataBytes = 4096;
    auto addBytes = [&](size_t n) { metadataBytes += n + 64; };
    addBytes(remote.getWorkerId().size());
    addBytes(remote.getVersionId().size());
    addBytes(remote.getContentHash().size());
    addBytes(remote.getDefinitionHash().size());
    addBytes(remote.getTreeId().size());
    addBytes(remote.getParentInvocationId().size());
    addBytes(remote.getOriginServerId().size());
    addBytes(remote.getDestinationEpoch().size());
    addBytes(remote.getIngressServerId().size());
    addBytes(remote.getEntrypoint().size());
    for (auto pin : remote.getVersionPins()) {
      addBytes(pin.getWorkerId().size() + pin.getVersionId().size() +
               pin.getContentHash().size() + pin.getDefinitionHash().size());
    }

    auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::INGRESS, metadataBytes);
    auto receiver = credit->isAcquired() ? ExecutionGrantHandoff::reserve(memory)
                                         : std::optional<ExecutionGrantHandoff::Receiver>{};
    std::shared_ptr<WebSocketPolicyReports> socketReports;
    std::unique_ptr<IngressExecutionHttp::Reservation> socketMemory;
    if (remote.getWebSocketUpgrade()) {
      socketReports = WebSocketPolicyReports::reserve(memory);
      socketMemory = IngressExecutionHttp::tryReserve(memory);
    }
    if (!credit->isAcquired() || !receiver || (remote.getWebSocketUpgrade() && (!socketReports || !socketMemory))) {
      if (remote.getIngressRoot()) peerIngressRefusals.fetch_add(1, std::memory_order_relaxed);
      else peerBindingRefusals.fetch_add(1, std::memory_order_relaxed);
      InvocationRejection refusal{503, "OVERLOADED", "node peer invocation memory"};
      refusal.notExecuted = refusal.retryable = true;
      writePeerRejection(context.initResults().initResult().initRejected(), refusal);
      co_return;
    }

    auto request = std::make_shared<PeerInvocationRequest>(PeerInvocationRequest{
        remote.getWorkerId().cStr(),
        remote.getVersionId().cStr(),
        remote.getContentHash().cStr(),
        remote.getDefinitionHash().cStr(),
        remote.getTreeId().cStr(),
        remote.getParentInvocationId().cStr(),
        remainingMs,
        receivedAtMonotonicMs,
        expiresAtMonotonicMs,
        remote.getDepth(),
        remote.getPlacementHops(),
        remote.getAlreadyPlaced(),
        remote.getOriginServerId().cStr(),
        remote.getCallSequence(),
        remote.getOrderSequence(),
        {},
        remote.getDestinationEpoch().cStr(),
        remote.getIngressRoot(),
        remote.getIngressServerId().cStr(),
        remote.getEntrypoint().cStr(),
        remote.getPreferIdle(),
        remote.getWebSocketUpgrade(),
        receiver->sender(),
        std::move(credit),
        socketReports,
    });
    if (request->webSocketUpgrade && request->ingressRoot) {
      request->socketOutput = std::make_shared<ManagedSocketWriteSlot>();
    }
    request->pins.reserve(remote.getVersionPins().size());
    for (auto pin : remote.getVersionPins()) {
      request->pins.push_back(VersionPin{
          pin.getWorkerId().cStr(),
          pin.getVersionId().cStr(),
          pin.getContentHash().cStr(),
          pin.getDefinitionHash().cStr(),
      });
    }

    std::shared_ptr<RequestLease> loopLease;
    if (remote.hasCallerLease()) {
      loopLease = watchCallerLease(timer, remote.getCallerLease(), callerState);
      request->callerLeaseState = callerState;
      if (peerCallerLeases != nullptr) {
        request->callerLease = peerCallerLeases->mirror(loopLease);
      }
    }

    const auto ticket = mailbox->put(request);
    KJ_DEFER(mailbox->cancel(ticket));
    auto prepReq = peerControl.preparePeerInvocationRequest();
    prepReq.setTicket(ticket);
    if (loopLease && peerCallerLeases == nullptr) {
      prepReq.setCallerLease(kj::heap<CallerLeaseServer>(loopLease));
    }
    auto reply = co_await prepReq.send();

    using Outcome = v1::rpc::PeerControl::PeerPreparationOutcome;
    switch (reply.getOutcome()) {
      case Outcome::REJECTED:
        context.initResults().initResult().setRejected(reply.getRejection());
        co_return;
      case Outcome::CAPACITY: {
        InvocationRejection refusal{503, "OVERLOADED", "node peer preparation memory"};
        refusal.notExecuted = refusal.retryable = true;
        writePeerRejection(context.initResults().initResult().initRejected(), refusal);
        co_return;
      }
      case Outcome::LEGACY: {
        const auto relayState = loopLease ? snapshotCallerLease(timer, *loopLease) : callerState;
        loopLease.reset();
        receiver.reset();
        auto legacyReq = legacy().openInvocationRequest();
        legacyReq.setInvocation(remote);
        const auto elapsedMs = std::max(0.0, monotonicTimeMs() - receivedAtMonotonicMs);
        legacyReq.getInvocation().setRemainingMs(std::max(0.0, remainingMs - elapsedMs));
        writeCallerLeaseState(timer, relayState, legacyReq.getInvocation().initCallerLeaseState());
        auto legacyRes = co_await legacyReq.send();
        context.initResults().setResult(legacyRes.getResult());
        co_return;
      }
      case Outcome::NATIVE_GRANT:
        break;
    }

    KJ_REQUIRE(reply.hasControl(), "native peer grant requires execution control");
    std::shared_ptr<IngressExecutionHttp> socketPolicy;
    if (socketReports) {
      KJ_REQUIRE(reply.hasSocketControl(), "peer WebSocket grant has no socket control");
      socketPolicy = std::make_shared<IngressExecutionHttp>(reply.getSocketControl(), factory, timer, background,
          std::move(socketMemory));
    }
    auto delivery = receiver->take();
    KJ_REQUIRE(delivery.has_value(), "native peer grant missing from handoff");
    receiver.reset();
    auto control = reply.getControl();
    auto cancelBeforeOpen = [&]() -> kj::Promise<void> {
      delivery.reset();
      auto cancelRes = co_await control.cancelBeforeOpenRequest().send();
      context.initResults().initResult().setRejected(cancelRes.getRejection());
    };
    if (loopLease && loopLease->remainingMs() == 0) {
      co_await cancelBeforeOpen();
      co_return;
    }
    auto exit = control.watchExitRequest().send().then([](auto&&) -> kj::Promise<void> {
      return KJ_EXCEPTION(DISCONNECTED, "peer execution exit watch ended");
    }).fork();

    OpenEvent opened{nullptr, kj::READY_NOW};
    kj::Maybe<kj::Exception> failure;
    bool calledOpenGranted = false;
    try {
      auto open = [&]() -> kj::Promise<void> {
        auto transport = co_await native.get(delivery->grant.destination, delivery->grant.nodeIncarnation);
        if (loopLease && loopLease->remainingMs() == 0) {
          co_return;
        }
        calledOpenGranted = true;
        opened = transport->openGranted(std::move(delivery->grant), {}, loopLease);
        co_await kj::mv(opened.ready);
      };
      auto stop = exit.addBranch();
      if (loopLease) {
        stop = kj::mv(stop).exclusiveJoin(loopLease->whenClosed().then([]() -> kj::Promise<void> {
          return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during peer open");
        }));
      }
      co_await open().exclusiveJoin(kj::mv(stop));
    } catch (const kj::Exception& error) {
      failure = error.clone();
    }
    if (!calledOpenGranted && loopLease && loopLease->remainingMs() == 0) {
      co_await cancelBeforeOpen();
      co_return;
    }
    KJ_IF_SOME(error, failure) {
      delivery.reset();
      if (opened.httpEvents.requestFinished) opened.httpEvents.requestFinished();
      opened = OpenEvent{nullptr, kj::READY_NOW};
      auto failReq = control.openFailureRequest();
      failReq.setType(peerFailureType(error.getType()));
      failReq.setCode(rpcFailureCode(error).c_str());
      failReq.setDetail(boundedPeerDetail(error));
      auto failRes = co_await failReq.send();
      context.initResults().initResult().setRejected(failRes.getRejection());
      co_return;
    }
    opened.ready = kj::READY_NOW;
    syncCounters();
    // Keep the ingress-to-execution leg on this loop after the Worker retires.
    // Only the write slot is shared with CONTROL, never the peer socket.
    CreateManagedOwner createOwner;
    if (request->socketOutput) {
      createOwner = [slot = request->socketOutput, route = frameRoute, memory = memory,
          &native = native, &factory = factory, &timer = timer, &background = background](auto endpoint) {
        return newBindingSocketOwner(slot, std::move(endpoint),
            {kj::cp(route->gateway), route->mailbox, route->headers}, memory, native, factory, timer, background);
      };
    }
    KJ_REQUIRE(frameRoute != nullptr && frameRoute->acceptingReports != nullptr, "missing peer loop WebSocket reports");
    context.initResults().initResult().setAccepted(kj::heap<LoopPeerExecutionDispatcher>(
        std::move(opened), kj::mv(control), kj::mv(exit), std::move(loopLease),
        factory, timer, background, std::move(socketPolicy), std::move(socketReports), memory, std::move(createOwner),
        *frameRoute->acceptingReports));
  }

private:
  using ObjectAdmission = std::variant<InvocationRejection, kj::Own<LoopPeerObjectDispatcher>>;
  kj::Promise<ObjectAdmission> admitObject(v1::rpc::ObjectInvocation::Reader remote,
      CallerLeaseSnapshot callerState, std::shared_ptr<RequestLease> caller,
      OpenObjectInvocationContext* original, bool shortHttp);

  v1::rpc::PeerServer::Client& legacy() {
    KJ_IF_SOME(client, legacyClient) { return client; }
    auto req = peerControl.legacyPeerRequest();
    req.setAuthenticated(authenticated);
    req.setCapabilities(peerCapabilities);
    return legacyClient.emplace(req.send().getPeer());
  }

  void syncCounters() {
    sentCounter.store(rpcMessages.sent, std::memory_order_relaxed);
    receivedCounter.store(rpcMessages.received, std::memory_order_relaxed);
  }

  v1::rpc::PeerControl::Client peerControl;
  capnp::HttpOverCapnpFactory& factory;
  NativeExecutionOwner& native;
  std::shared_ptr<PeerInvocationMailbox> mailbox;
  std::shared_ptr<SelectedIngressMailbox> peerObjectMailbox;
  PeerCallerLeaseSource* peerCallerLeases;
  std::shared_ptr<BindingFrameRoute> frameRoute;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  kj::Timer& timer;
  kj::TaskSet& background;
  std::shared_ptr<PeerReceiveLiveness> liveness;
  const bool authenticated;
  const PeerCapabilities peerCapabilities;
  RpcMessageCounts& rpcMessages;
  std::atomic<uint64_t>& sentCounter;
  std::atomic<uint64_t>& receivedCounter;
  std::atomic<uint64_t>& peerIngressRefusals;
  std::atomic<uint64_t>& peerBindingRefusals;
  kj::Maybe<v1::rpc::PeerServer::Client> legacyClient;
  short_call::IncomingCallers shortCallers;
};

class LoopPeerConnectService final: public kj::HttpService {
public:
  LoopPeerConnectService(v1::rpc::PeerControl::Client peerControl,
      const kj::HttpHeaderTable& headerTable,
      capnp::HttpOverCapnpFactory& factory,
      NativeExecutionOwner& native,
      std::shared_ptr<PeerInvocationMailbox> mailbox,
      std::shared_ptr<SelectedIngressMailbox> peerObjectMailbox,
      PeerCallerLeaseSource* peerCallerLeases,
      std::shared_ptr<BindingFrameRoute> frameRoute,
      std::shared_ptr<NativeExecutionByteBudget> memory,
      kj::Timer& timer,
      kj::TaskSet& background,
      PeerLivenessClock& peerClock,
      RpcMessageCounts& rpcMessages,
      std::atomic<uint64_t>& sentCounter,
      std::atomic<uint64_t>& receivedCounter,
      std::atomic<uint64_t>& peerIngressRefusals,
      std::atomic<uint64_t>& peerBindingRefusals,
      std::unique_ptr<PeerInboundSessionBudget::Slot> slot)
      : peerControl(kj::mv(peerControl)), headerTable(headerTable), factory(factory),
        native(native), mailbox(std::move(mailbox)), peerObjectMailbox(std::move(peerObjectMailbox)),
        peerCallerLeases(peerCallerLeases), frameRoute(std::move(frameRoute)), memory(std::move(memory)),
        timer(timer), background(background), peerClock(peerClock),
        rpcMessages(rpcMessages), sentCounter(sentCounter), receivedCounter(receivedCounter),
        peerIngressRefusals(peerIngressRefusals), peerBindingRefusals(peerBindingRefusals),
        slot(std::move(slot)) {}

  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    return response.sendError(404, "Cap'n Proto CONNECT required", headerTable);
  }

  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection, ConnectResponse& response, kj::HttpConnectSettings) override {
    KJ_REQUIRE(host == "coworkerd-peer", "invalid peer Cap'n Proto CONNECT host");
    std::vector<std::pair<std::string, std::string>> headerPairs;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      headerPairs.emplace_back(std::string(name.cStr(), name.size()),
          std::string(value.cStr(), value.size()));
    });
    auto authReq = peerControl.authorizeConnectRequest();
    authReq.setHost(host);
    auto list = authReq.initHeaders(headerPairs.size());
    for (size_t i = 0; i < headerPairs.size(); ++i) {
      list[i].setName(headerPairs[i].first.c_str());
      list[i].setValue(headerPairs[i].second.c_str());
    }
    auto reply = co_await authReq.send();
    const auto status = reply.getStatus();
    if (status != 200) {
      response.reject(status, status == 401 ? "Unauthorized" : "Incompatible peer protocol",
          kj::HttpHeaders(headerTable), uint64_t(0));
      co_return;
    }
    slot->promote();
    kj::HttpHeaders accepted(headerTable);
    for (auto header : reply.getResponseHeaders()) {
      accepted.addPtrPtr(header.getName().cStr(), header.getValue().cStr());
    }
    response.accept(200, "OK", accepted);

    auto liveness = std::make_shared<PeerReceiveLiveness>(peerClock);
    CoarseTwoPartyServer rpcServer(v1::rpc::PeerServer::Client(kj::heap<LoopPeerBootstrap>(
        peerControl, factory, native, mailbox, peerObjectMailbox, peerCallerLeases, frameRoute, memory, timer, background, liveness,
        reply.getAuthenticated(), reply.getCapabilities(), rpcMessages, sentCounter, receivedCounter,
        peerIngressRefusals, peerBindingRefusals)));
    auto session = rpcServer.accept(connection, &rpcMessages).exclusiveJoin(liveness->whenExpired());
    if (reply.hasFence()) {
      auto fence = reply.getFence();
      auto retired = fence.waitRetiredRequest().send().ignoreResult().attach(kj::mv(fence));
      co_await kj::mv(session).exclusiveJoin(kj::mv(retired));
    } else {
      co_await kj::mv(session);
    }
  }

private:
  v1::rpc::PeerControl::Client peerControl;
  const kj::HttpHeaderTable& headerTable;
  capnp::HttpOverCapnpFactory& factory;
  NativeExecutionOwner& native;
  std::shared_ptr<PeerInvocationMailbox> mailbox;
  std::shared_ptr<SelectedIngressMailbox> peerObjectMailbox;
  PeerCallerLeaseSource* peerCallerLeases;
  std::shared_ptr<BindingFrameRoute> frameRoute;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  kj::Timer& timer;
  kj::TaskSet& background;
  PeerLivenessClock& peerClock;
  RpcMessageCounts& rpcMessages;
  std::atomic<uint64_t>& sentCounter;
  std::atomic<uint64_t>& receivedCounter;
  std::atomic<uint64_t>& peerIngressRefusals;
  std::atomic<uint64_t>& peerBindingRefusals;
  std::unique_ptr<PeerInboundSessionBudget::Slot> slot;
};

class ControlIngressAttemptOpener final: public IngressAttemptOpener {
public:
  ControlIngressAttemptOpener(v1::rpc::IngressExecutionTransport::Client transport,
      std::shared_ptr<const SelectedIngressRequest> selected, capnp::HttpOverCapnpFactory& factory,
      std::shared_ptr<NativeExecutionByteBudget> memory, bool peerEnabled, bool ownsCallerLease = false)
      : transport(kj::mv(transport)), selected(std::move(selected)), factory(factory),
        memory(std::move(memory)), peerEnabled(peerEnabled), ownsCallerLease(ownsCallerLease) {}
  kj::Promise<void> open(PreparedIngressExecution execution) override {
    KJ_REQUIRE(selected->grantReturn->isWaiting(), "ingress placement caller cancelled");
    auto receiver = ExecutionGrantHandoff::reserve(memory);
    kj::Maybe<v1::rpc::CallerLease::Client> callerLease;
    CallerLeaseSnapshot callerState;
    if (!ownsCallerLease) {
      callerLease = execution.policy->callerLease();
      callerState = execution.policy->callerLeaseSnapshot();
    }
    auto control = newIngressExecutionControl(kj::mv(execution.policy), factory, memory);
    KJ_REQUIRE(receiver.has_value() && control.has_value(), "node ingress attempt memory");
    auto sender = receiver->sender();
    KJ_REQUIRE(sender.publish(std::move(execution.grant)) == ExecutionGrantHandoff::Published::ACCEPTED,
        "node ingress attempt delivery memory");
    const auto ticket = selected->attempts->put(std::move(*receiver));
    KJ_DEFER(selected->attempts->cancel(ticket));
    auto request = transport.openAttemptRequest();
    request.setTicket(ticket); request.setControl(kj::mv(*control));
    KJ_IF_SOME(caller, callerLease) { request.setCallerLease(kj::mv(caller)); }
    request.setCallerClosing(callerState.closing); request.setCallerAbandoned(callerState.abandoned);
    request.setCallerDeadlineNanos(callerState.deadlineNanos);
    co_await request.send();
  }
  bool supportsPeerAttempts() const override { return peerEnabled; }
  kj::Promise<RemotePeerAttemptResult> openPeer(
      RemotePeerAttempt attempt, kj::Own<IngressExecutionPolicy> policy) override {
    KJ_REQUIRE(peerEnabled, "peer attempts not enabled on this ingress transport");
    KJ_REQUIRE(selected->grantReturn->isWaiting(), "ingress placement caller cancelled");
    auto caller = policy->callerLease();
    const auto callerState = policy->callerLeaseSnapshot();
    auto receipt = policy->takePeerReceipt();
    KJ_REQUIRE(receipt.has_value() == bool(attempt.object && attempt.object->socketOffer),
        "peer handoff requires a paired offer and receipt");
    auto control = newIngressExecutionControl(kj::mv(policy), factory, memory);
    if (!control.has_value()) {
      co_return RemotePeerAttemptResult{
          RemotePeerAttemptResult::Outcome::LOCAL_OVERLOAD, std::nullopt,
          "node ingress attempt memory", monotonicTimeMs(), 0, attempt.memberIdentity};
    }
    const auto memberIdentity = attempt.memberIdentity;
    const auto startedAt = monotonicTimeMs();
    const auto ticket = selected->peerAttempts->put(std::move(attempt));
    KJ_DEFER(selected->peerAttempts->cancel(ticket));
    auto request = transport.openPeerAttemptRequest();
    if (receipt) request.setReceipt(kj::mv(*receipt));
    request.setTicket(ticket);
    request.setControl(kj::mv(*control));
    request.setCallerLease(kj::mv(caller));
    request.setCallerClosing(callerState.closing); request.setCallerAbandoned(callerState.abandoned);
    request.setCallerDeadlineNanos(callerState.deadlineNanos);
    auto failure = co_await request.send().ignoreResult().then(
        [] { return std::string(); }, [](kj::Exception&& error) { return std::string(error.getDescription().cStr()); });
    auto result = selected->peerAttempts->takeResult(ticket);
    if (!result) {
      co_return RemotePeerAttemptResult{
          RemotePeerAttemptResult::Outcome::UNCERTAIN, std::nullopt,
          failure.empty() ? "remote peer attempt ended without a result" : std::move(failure),
          startedAt, 0, memberIdentity};
    }
    co_return std::move(*result);
  }
private:
  v1::rpc::IngressExecutionTransport::Client transport;
  std::shared_ptr<const SelectedIngressRequest> selected;
  capnp::HttpOverCapnpFactory& factory;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  const bool peerEnabled;
  const bool ownsCallerLease;
};

class BindingSocketOwner final: public ManagedSocketWriteOwner {
public:
  BindingSocketOwner(std::shared_ptr<ManagedSocketWriteSlot> slot, std::weak_ptr<Endpoint> endpoint,
      BindingFrameRoute route, std::shared_ptr<NativeExecutionByteBudget> memory, NativeExecutionOwner& native,
      capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background)
      : ManagedSocketWriteOwner(std::move(slot), std::move(endpoint)), route(kj::mv(route)),
        memory(std::move(memory)), native(native), factory(factory), timer(timer), background(background) {}

  ~BindingSocketOwner() noexcept(false) {
    if (auto live = endpoint.lock(); live && live->released.get() && live->released->isWaiting()) {
      live->allowRetirement();
      live->released->fulfill();
    }
  }
  kj::Promise<void> pump(PumpContext context) override {
    auto live = endpoint.lock();
    KJ_REQUIRE(live != nullptr && live->socket.get() != nullptr && slot->active() &&
        !std::exchange(live->started, true), "managed Binding input is unavailable");
    if (auto splice = slot->getPeerSplice()) {
      KJ_REQUIRE(live->pendingClient != nullptr && live->writer.has_value());
      live->allowRetirement();
      auto pumping = live->input.wrap(runPeer(*live, *splice, kj::mv(context)));
      return pumping.attach(std::move(splice), std::move(live));
    }
    if (auto peer = slot->getPeerInput()) {
      KJ_REQUIRE(live->pendingClient != nullptr);
      auto input = live->input.wrap(peer->from(*live->socket, *live->pendingClient));
      return input.attach(std::move(peer), std::move(live));
    }
    auto pumping = live->input.wrap(run(*live, native.socketFrameBudget(), kj::mv(context)));
    return pumping.attach(std::move(live));
  }
private:
  // The two socket owners exchange frames directly. Only the terminal
  // result is returned over the registration's pump call.
  kj::Promise<void> runPeer(Endpoint& live, WebSocketPeerSplice& splice, PumpContext context) {
    co_await splice.run(WebSocketPeerSplice::End::CLIENT, timer,
        OrdinaryWebSocketTransport::CLOSE_GRACE_MS * kj::MILLISECONDS,
        *live.socket, *live.pendingClient, *live.writer);
    auto result = context.getResults();
    auto& reason = live.writer->sentReason();
    KJ_REQUIRE(live.writer->hasClosed() && reason.size() <= WEBSOCKET_CLOSE_REASON_BYTES);
    result.setEnd(v1::rpc::ManagedSocketOutput::End::CLOSED);
    result.setCode(live.writer->sentCode());
    result.setReason(kj::arrayPtr(reason.data(), reason.size()).asBytes());
  }
  kj::Promise<void> run(Endpoint& live, DurableSocketFrameBudget& budget, PumpContext context) {
    using End = v1::rpc::ManagedSocketOutput::End;
    auto params = context.getParams();
    std::string id(params.getId().begin(), params.getId().size());
    ParkedWebSocket::Owner owner{params.getNodeEpoch(), params.getShardEpoch()};
    ManagedSocketInput input(params.getPolicy());
    ManagedWebSocketReader reader;
    if (live.pendingClient) reader.adopt(std::move(live.pendingClient));
    bool broken = false;
    co_await input.pump(reader, *live.writer, live.socket, budget, broken, [&] {
      return live.writer->hasClosed() ? ManagedSocketInput::ReadMode::CLOSE_ONLY : ManagedSocketInput::ReadMode::OPEN;
    }, [&](ManagedSocketInput::Frame frame, bool disconnected) -> kj::Promise<bool> {
      auto& upload = *frame.delivery->upload;
      auto metadata = upload.metadata();
      auto results = context.getResults();
      const bool terminal = disconnected || metadata.kind == ManagedWebSocketFrame::Kind::CLOSE;
      if (disconnected) results.setEnd(End::DISCONNECTED);
      else if (terminal) {
        results.setEnd(End::CLOSED);
        results.setCode(metadata.closeCode);
        KJ_REQUIRE(metadata.bytes <= WEBSOCKET_CLOSE_REASON_BYTES);
        results.setReason(upload.body());
      }
      auto result = co_await openManagedWebSocketFrame(kj::cp(route.gateway), route.mailbox, memory, native,
          factory, route.headers, timer, background, id, owner, kj::mv(frame));
      if (!result.delivered) results.setEnd(End::REFUSED);
      co_return result.delivered && !terminal;
    }, &live.terminalDecoded);
  }
  BindingFrameRoute route;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  NativeExecutionOwner& native;
  capnp::HttpOverCapnpFactory& factory;
  kj::Timer& timer;
  kj::TaskSet& background;
};

class BindingSocketResponse final: public capnp::HttpOverCapnpFactory::WebSocketReceiver {
public:
  BindingSocketResponse(Response& downstream, std::shared_ptr<ManagedSocketWriteSlot> slot,
      std::shared_ptr<NativeExecutionByteBudget> memory)
      : downstream(downstream), slot(std::move(slot)), memory(std::move(memory)) {}
  ~BindingSocketResponse() noexcept(false) {
    if (control.get() && endpoint) endpoint->detach();
  }
  bool retainsWebSocket(const kj::HttpHeaders&) override { return slot->active(); }
  void takeWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> socket) override {
    // Retain the HTTP leg for request lifetime only. Starting its default
    // pump here would install a second reader and take frames to CONTROL.
    control = kj::mv(socket);
    endpoint->socket = downstream.acceptWebSocket(headers);
    KJ_REQUIRE(endpoint->socket->setReceiveAllocator(webSocketReceiveAllocator(memory)),
        "managed Binding socket lacks a budgeted decoder");
  }
  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> size) override {
    return downstream.send(status, text, headers, size);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    KJ_REQUIRE(!slot->active(), "managed socket requires its decoder owner");
    return downstream.acceptWebSocket(headers);
  }
  std::shared_ptr<ManagedSocketWriteOwner::Endpoint> endpoint = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
private:
  Response& downstream;
  std::shared_ptr<ManagedSocketWriteSlot> slot;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  kj::Own<kj::WebSocket> control;
};

class AcceptingIngressWebSocket;
template <typename Owner>
class SocketCommands final: public v1::rpc::IngressExecutionControl::AcceptingWebSocket::Server {
public:
  explicit SocketCommands(std::weak_ptr<Owner> owner): owner(std::move(owner)) {}
  kj::Promise<void> goAway(GoAwayContext context) override {
    if (auto socket = owner.lock()) socket->goAway(context.getParams().getCause().cStr());
    return kj::READY_NOW;
  }
  kj::Promise<void> handoffWatermark(HandoffWatermarkContext context) override {
    if (auto socket = owner.lock(); socket && socket->transport) {
      if (auto position = socket->transport->handoffWatermark()) {
        auto result = context.getResults();
        result.setReady(true);
        result.setToWorker(position->toWorker);
        result.setToClient(position->toClient);
      }
    }
    return kj::READY_NOW;
  }
  kj::Promise<void> awaitChange(AwaitChangeContext context) override {
    auto socket = owner.lock();
    if (!socket) co_return;
    // The open reply may still be on its way to this loop. Waiting on
    // the exchange must not keep that exchange alive on cancellation.
    if constexpr (std::is_same_v<Owner, AcceptingIngressWebSocket>) {
      if (!socket->transport && !socket->settledOrdinary) {
        auto started = socket->startup.wait();
        socket.reset();
        co_await kj::mv(started);
        socket = owner.lock();
      }
    }
    if (!socket || !socket->transport) co_return;
    auto params = context.getParams();
    std::optional<WebSocketHandoffWatermark> previous;
    if (params.getHasPosition()) previous.emplace(params.getToWorker(), params.getToClient());
    auto changed = socket->transport->awaitHandoffChange(previous);
    socket.reset();
    co_await kj::mv(changed);
    socket = owner.lock();
    context.getResults().setActive(socket && socket->transport && socket->transport->canRetryHandoff());
  }
  kj::Promise<void> prepareHandoff(PrepareHandoffContext context) override {
    auto socket = owner.lock();
    if (!socket || !socket->transport) co_return;
    const auto offer = context.getParams().getOffer();
    auto pending = socket->transport->prepareHandoff(offer);
    if (!pending) co_return;
    bool prepared = false;
    KJ_DEFER(if (!prepared && socket->transport) socket->transport->cancelHandoff(offer));
    if (auto position = co_await kj::mv(*pending)) {
      auto result = context.getResults();
      result.setReady(true);
      result.setToWorker(position->toWorker);
      result.setToClient(position->toClient);
      prepared = true;
    }
  }
  kj::Promise<void> cancelHandoff(CancelHandoffContext context) override {
    if (auto socket = owner.lock(); socket && socket->transport) {
      socket->transport->cancelHandoff(context.getParams().getOffer());
    }
    return kj::READY_NOW;
  }
  kj::Promise<void> commitHandoff(CommitHandoffContext context) override {
    auto socket = owner.lock();
    if (socket) {
      auto params = context.getParams();
      socket->commit(params.getOffer(), {params.getToWorker(), params.getToClient()}, context.getResults());
    }
    return kj::READY_NOW;
  }
private:
  std::weak_ptr<Owner> owner;
};

// The home socket and its outstanding receive never leave the Binding loop.
// The capability returned to CONTROL owns the session after the old HTTP
// exchange retires. Dropping it before pump() also wakes the opposite end.
class PeerHomeOutput final: public v1::rpc::ManagedSocketOutput::Server {
public:
  PeerHomeOutput(kj::Timer& timer, kj::Rc<PeerSession> session,
      std::shared_ptr<WebSocketPeerSplice> splice, kj::Own<kj::WebSocket> socket,
      std::unique_ptr<WebSocketReadSlot> pending)
      : timer(timer), session(kj::mv(session)), splice(std::move(splice)),
        socket(kj::mv(socket)), pending(std::move(pending)) {}
  ~PeerHomeOutput() noexcept(false) { if (!finished) splice->stop(); }

  kj::Promise<void> pump(PumpContext context) override {
    KJ_REQUIRE(!std::exchange(started, true), "duplicate home socket pump");
    co_await splice->run(WebSocketPeerSplice::End::HOME, timer,
        OrdinaryWebSocketTransport::CLOSE_GRACE_MS * kj::MILLISECONDS, *socket, *pending, writer);
    finished = true;
    context.getResults().setEnd(v1::rpc::ManagedSocketOutput::End::CLOSED);
  }
private:
  kj::Timer& timer;
  kj::Rc<PeerSession> session;
  std::shared_ptr<WebSocketPeerSplice> splice;
  kj::Own<kj::WebSocket> socket;
  std::unique_ptr<WebSocketReadSlot> pending;
  WebSocketWriter writer;
  bool started = false, finished = false;
};

class PeerBindingBridge final: public capnp::HttpOverCapnpFactory::WebSocketReceiver,
    public std::enable_shared_from_this<PeerBindingBridge> {
public:
  PeerBindingBridge(Response& downstream, kj::Timer& timer, kj::Rc<PeerSession> session,
      std::shared_ptr<RemoteSocketOffer> offer, std::shared_ptr<NativeExecutionByteBudget> memory,
      v1::rpc::IngressExecutionControl::Client control)
      : downstream(downstream), timer(timer), session(kj::mv(session)), offer(std::move(offer)),
        memory(std::move(memory)), control(kj::mv(control)) {}

  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> size) override { return downstream.send(status, text, headers, size); }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    return downstream.acceptWebSocket(headers);
  }
  bool retainsWebSocket(const kj::HttpHeaders& headers) override {
    bool matched = false;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (strcasecmp(name.cStr(), MANAGED_WEBSOCKET_HEADER) != 0) return;
      std::string_view marker(value.begin(), value.size());
      matched = marker.starts_with(WEBSOCKET_HANDOFF_PREFIX) &&
          marker.substr(WEBSOCKET_HANDOFF_PREFIX.size()) == offer->nonce;
    });
    return matched && !transport && offer->current(session->getSigningGeneration());
  }
  void takeWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> socket) override {
    KJ_REQUIRE(!transport);
    client = downstream.acceptWebSocket(headers);
    home = kj::mv(socket);
    transport = std::make_unique<OrdinaryWebSocketTransport>(timer, *client, *home, false, true,
        OrdinaryWebSocketTransport::Hooks{.propagateAbruptClose = true, .receiveBudget = memory,
          .budgetWorkerReceive = true, .preserveHandoffReads = true});
    running = transport->run().eagerlyEvaluate(nullptr);
    auto open = control.openWebSocketRequest();
    open.setHandoffNonce(offer->nonce.c_str());
    open.setOwner(kj::heap<SocketCommands<PeerBindingBridge>>(weak_from_this()));
    registration = open.send().ignoreResult().eagerlyEvaluate(nullptr);
  }

  kj::Promise<void> serve(kj::HttpService& inner, kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::AsyncInputStream& body) {
    KJ_DEFER(running = kj::none; transport.reset());
    co_await inner.request(method, url, headers, body, *this);
    KJ_IF_SOME(run, running) { co_await kj::mv(run); }
    if (retiring) {
      // First let the ordinary Worker leg receive the private close proof.
      // Never install a second reader on this retired Binding.
      try {
        co_await timer.timeoutAfter(2 * kj::SECONDS, retiring->wait(*client));
        co_await timer.timeoutAfter(2 * kj::SECONDS, client->close(1000, ""));
      } catch (const kj::Exception&) {}
    }
  }
private:
  friend class SocketCommands<PeerBindingBridge>;
  void goAway(const std::string& why) { if (transport) transport->goAway(why); }
  void commit(uint64_t token, WebSocketHandoffWatermark position,
      v1::rpc::IngressExecutionControl::AcceptingWebSocket::CommitHandoffResults::Builder results) {
    if (!transport || retiring || !offer->current(session->getSigningGeneration())) return;
    auto reads = transport->commitHandoff(token, position, OrdinaryWebSocketTransport::Retire::CLIENT);
    if (!reads) return;
    retiring = std::move(reads->fromClient);
    results.setOwner(kj::heap<PeerHomeOutput>(timer, session.addRef(), offer->splice,
        kj::mv(home), std::move(reads->fromWorker)));
    results.setCommitted(true);
  }
  Response& downstream;
  kj::Timer& timer;
  kj::Rc<PeerSession> session;
  std::shared_ptr<RemoteSocketOffer> offer;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  v1::rpc::IngressExecutionControl::Client control;
  kj::Own<kj::WebSocket> client, home;
  std::unique_ptr<WebSocketReadSlot> retiring;
  std::unique_ptr<OrdinaryWebSocketTransport> transport;
  kj::Maybe<kj::Promise<void>> running, registration;
};

// The operation and admission share this loop. Only an eligible remote
// route waits for the binding's actual method and headers before sending.
class AcceptingIngressAttempt;
struct PendingBindingHttp {
  std::shared_ptr<AcceptingIngressAttempt> accepted;
  kj::PromiseFulfillerPair<void> ready = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> available = ready.promise.fork();
  std::shared_ptr<NativeExecutionByteCredit> metadata;
  std::unique_ptr<capnp::MallocMessageBuilder> get;
  std::unique_ptr<NativeExecutionByteCredit> credit;
};

class AcceptingIngressAttempt final: public std::enable_shared_from_this<AcceptingIngressAttempt> {
public:
  AcceptingIngressAttempt(std::shared_ptr<const SelectedIngressRequest> selected,
      NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer,
      kj::TaskSet& background, std::shared_ptr<NativeExecutionByteBudget> memory,
      std::unique_ptr<IngressExecutionHttp::Reservation> reserved, BindingPreparationOwner::Props props = {},
      PeerSessionPool* peerSessions = nullptr, std::atomic<uint64_t>* peerSent = nullptr,
      std::atomic<uint64_t>* peerReceived = nullptr, ObjectCallerLeaseFactory newObjectCallerLease = nullptr,
      AcceptingWebSocketReports* socketReports = nullptr)
      : selected(std::move(selected)), native(native), factory(factory), timer(timer), background(background),
        memory(std::move(memory)), reserved(std::move(reserved)), peerSessions(peerSessions),
        peerSent(peerSent), peerReceived(peerReceived), newObjectCallerLease(newObjectCallerLease),
        socketReports(socketReports), props(std::move(props)) {}
  ~AcceptingIngressAttempt() noexcept(false) { releaseRequest(); }
  void followPeerCaller(std::shared_ptr<RequestLease> caller) {
    KJ_REQUIRE(!opening && !accepted && peerCaller == nullptr);
    peerCaller = std::move(caller);
  }
  void releaseRequest() {
    if (std::exchange(withdrawn, true)) return;
    dialCanceler.cancel("ingress peer attempt cancelled");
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
      kj::Maybe<v1::rpc::CallerLease::Client> callerLease = kj::none, CallerLeaseSnapshot initial = {}) {
    KJ_REQUIRE(!withdrawn && !opening && !accepted, "ingress attempt cancelled, overlapping or already accepted");
    opening = true;
    KJ_DEFER(opening = false);
    auto delivery = selected->attempts->take(ticket);
    KJ_REQUIRE(delivery.has_value(), "ingress attempt cancelled, stale or already consumed");
    if (!reserved) reserved = IngressExecutionHttp::tryReserve(memory);
    KJ_REQUIRE(reserved != nullptr, "node ingress attempt client memory");
    policy = std::make_shared<IngressExecutionHttp>(kj::mv(control), factory, timer, background, std::move(reserved));
    const bool followsCaller = callerLease != kj::none;
    // An inbound peer invocation has already initialized this owner's
    // mirror at receive time. Its CONTROL copy supplies policy only.
    lease = peerCaller;
    if (!lease) {
      KJ_IF_SOME(caller, callerLease) {
        lease = watchCallerLease(timer, kj::mv(caller), initial);
      } else {
        lease = std::make_shared<RequestLease>(timer);
      }
    }
    if (selected->isInternalCall() && !followsCaller && !peerCaller) {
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
      if (!selected->isInternalCall()) lease->abandonAt(timer.now());
      if (opened.sqlClientDisconnected) opened.sqlClientDisconnected();
      if (opened.httpEvents.requestFinished) opened.httpEvents.requestFinished();
      opened = OpenEvent{nullptr, kj::READY_NOW};
      delivery.reset(); policy.reset(); lease.reset();
      throw;
    }
    opened.ready = kj::READY_NOW;
    accepted = true;
  }
  kj::Promise<void> openPeer(uint64_t ticket, v1::rpc::IngressExecutionControl::Client control,
      v1::rpc::CallerLease::Client caller, bool followsCaller, CallerLeaseSnapshot initial,
      std::optional<v1::rpc::PeerSocketHandoff::Client> receipt) {
    KJ_REQUIRE(!withdrawn && !opening && !accepted, "ingress peer attempt cancelled, overlapping or already accepted");
    KJ_REQUIRE(peerSessions != nullptr, "peer sessions not configured on this forwarding loop");
    opening = true;
    KJ_DEFER(opening = false);
    auto attempt = selected->peerAttempts->take(ticket);
    KJ_REQUIRE(attempt.has_value(), "ingress peer attempt cancelled, stale or already consumed");

    const auto attemptStartedAtMs = monotonicTimeMs();
    if (attempt->expiresAtMonotonicMs <= attemptStartedAtMs) {
      InvocationRejection expired{410, "LEASE_EXPIRED", "lease expired before forwarding"};
      expired.notExecuted = expired.retryable = true;
      selected->peerAttempts->complete(ticket, RemotePeerAttemptResult{
          RemotePeerAttemptResult::Outcome::REJECTED, std::move(expired), {},
          attemptStartedAtMs, 0, attempt->memberIdentity});
      co_return;
    }

    if (!reserved) reserved = IngressExecutionHttp::tryReserve(memory);
    if (reserved == nullptr) {
      selected->peerAttempts->complete(ticket, RemotePeerAttemptResult{
          RemotePeerAttemptResult::Outcome::LOCAL_OVERLOAD, std::nullopt,
          "node ingress attempt client memory", attemptStartedAtMs, 0, attempt->memberIdentity});
      co_return;
    }

    policy = std::make_shared<IngressExecutionHttp>(kj::mv(control), factory, timer, background, std::move(reserved));
    lease = std::make_shared<RequestLease>(timer);

    auto callerLease = followsCaller ? watchCallerLease(timer, kj::mv(caller), initial)
                                     : selected->binding ? nullptr : lease;
    kj::Maybe<kj::Rc<PeerSession>> session;
    bool sentOpen = false;
    bool combined = false;
    RemotePeerAttemptResult outcome;
    outcome.attemptStartedAtMs = attemptStartedAtMs;
    outcome.memberIdentity = attempt->memberIdentity;

    auto memberIsCurrent = [&] {
      const auto* view = peerSessions->currentDirectory();
      if (view == nullptr) return true;
      const auto* current = view->member(attempt->targetServerId);
      return current != nullptr && current->memberIdentity() == attempt->memberIdentity;
    };
    auto markStaleMember = [&] {
      outcome.outcome = RemotePeerAttemptResult::Outcome::STALE_MEMBER;
      outcome.detail = "target is not in membership or its identity changed before dispatch: node=" +
          attempt->targetServerId;
    };
    auto run = [&]() -> kj::Promise<void> {
      if (!memberIsCurrent()) {
        markStaleMember();
        co_return;
      }
      auto connected = co_await dialCanceler.wrap(peerSessions->getSession(
          attempt->targetServerId, attempt->targetAddress, attempt->memberIdentity, attempt->peerTimeoutMs));
      KJ_REQUIRE(!withdrawn, "ingress peer attempt caller cancelled during connect");
      outcome.sessionOpenedAtMs = connected->openedAtMs();
      if (!memberIsCurrent()) {
        markStaleMember();
        co_return;
      }
      session = connected.addRef();
      auto writeCommon = [&](auto remote, bool inlineOperation = false) {
        remote.setWorkerId(attempt->workerId.c_str());
        remote.setTreeId(attempt->treeId.c_str());
        remote.setParentInvocationId(attempt->parentInvocationId.c_str());
        remote.setDepth(attempt->depth);
        remote.setOriginServerId(attempt->originServerId.c_str());
        remote.setIngressServerId(attempt->ingressServerId.c_str());
        remote.setCallSequence(attempt->callSequence);
        remote.setOrderSequence(attempt->orderSequence);
        remote.setDestinationEpoch(attempt->destinationEpoch.c_str());
        if (callerLease && !inlineOperation) {
          if (attempt->object && newObjectCallerLease != nullptr)
            remote.setCallerLease(newObjectCallerLease(timer, callerLease));
          else
            remote.setCallerLease(kj::heap<CallerLeaseServer>(callerLease));
          remote.initCallerLeaseState();
        }
      };
      if (!selected->binding) {
        // A root owns the exported lease. A Binding only mirrors its caller;
        // losing a child or finishing its response must never end the parent.
        release = [exported = lease](int64_t at) {
          exported->abandonAt(kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS);
        };
      }
      auto beginSend = [&](auto remote) {
        const auto remaining = std::max(0.0, attempt->expiresAtMonotonicMs - monotonicTimeMs());
        if (remaining == 0 || (callerLease && callerLease->remainingMs() == 0)) {
          InvocationRejection expired{410, "LEASE_EXPIRED", "lease expired before forwarding"};
          expired.notExecuted = expired.retryable = true;
          outcome.outcome = RemotePeerAttemptResult::Outcome::REJECTED;
          outcome.rejection = std::move(expired);
          return false;
        }
        remote.setRemainingMs(remaining);
        if (callerLease) writeCallerLeaseState(timer,
            snapshotCallerLease(timer, *callerLease), remote.getCallerLeaseState());
        sentOpen = selected->peerAttempts->beginSend(ticket);
        KJ_REQUIRE(sentOpen, "peer attempt was withdrawn before submission");
        return true;
      };
      auto send = [&]() -> kj::Promise<v1::rpc::EventDispatcher::Client> {
        auto read = [&](auto result) {
          if (result.isAccepted()) return result.getAccepted();
          outcome.outcome = RemotePeerAttemptResult::Outcome::REJECTED;
          outcome.rejection = readPeerRejection(result.getRejected());
          return v1::rpc::EventDispatcher::Client(nullptr);
        };
        if (const auto& object = attempt->object) {
          auto describe = [&](v1::rpc::ObjectInvocation::Builder remote, bool inlineOperation) {
            writeCommon(remote, inlineOperation);
            remote.setNamespaceId(object->namespaceId.c_str());
            remote.setObjectId(object->objectId.c_str());
            if (const auto& name = object->actorName) remote.setActorName(kj::StringPtr(name->c_str(), name->size()));
            remote.setClassName(object->className.c_str());
            remote.setDatabase(object->database.c_str());
            remote.setShard(object->shard);
            remote.setShardEpoch(object->shardEpoch);
            remote.setHops(object->hops);
            remote.setCallerNamespaceId(object->callerNamespaceId.c_str());
            remote.setCallerObjectId(object->callerObjectId.c_str());
            remote.setPlatformDefinition(object->platformDefinition.c_str());
            remote.setPlatformClass(object->platformClass.c_str());
            if (object->sqlDeadline)
              remote.setSqlRemainingMs(std::max(0.0, *object->sqlDeadline - monotonicTimeMs()));
          };
          const bool method = selected->bindingRpc;
          if ((method || pendingHttp) && frameRoute && callerLease && !object->socketOffer &&
              object->database.empty() && object->platformDefinition.empty() && attempt->peerTimeoutMs >= 50 &&
              (connected->negotiatedPeerCapabilities() & PEER_SHORT_OBJECT)) {
            if (!method && !pendingHttp->get) {
              const auto waitMs = std::max(0.0, attempt->expiresAtMonotonicMs - monotonicTimeMs());
              co_await pendingHttp->available.addBranch().exclusiveJoin(timer.afterDelay(
                  static_cast<int64_t>(std::min(waitMs, 30000.0) * 1000000) * kj::NANOSECONDS));
              if (!memberIsCurrent()) {
                markStaleMember();
                co_return v1::rpc::EventDispatcher::Client(nullptr);
              }
            }
            if (method || pendingHttp->get) {
              const auto id = connected->nextShortAttempt();
              auto request = connected->client().shortObjectRequest();
              request.setAttempt(id);
              if (method) request.setMethod(true);
              else request.setHttp(pendingHttp->get->getRoot<v1::rpc::ShortHttpRequest>());
              auto remote = request.initInvocation();
              describe(remote, true);
              if (!beginSend(remote)) co_return v1::rpc::EventDispatcher::Client(nullptr);
              // A lost reply can now follow user code and durable writes. The
              // lost-open retry ends here. The receipt timeout bounds only
              // admission. A slow answer continues via the single-use stream.
              combined = true;
              auto sent = request.send();
              auto changes = kj::heap<short_call::OutgoingCaller>(timer, kj::cp(connected->client()), id, callerLease);
              using Reply = capnp::Response<v1::rpc::PeerServer::ShortObjectResults>;
              auto broken = changes->whenBroken().then([]() -> Reply { KJ_FAIL_REQUIRE("lost short call lease"); });
              auto response = co_await timer.timeoutAfter(attempt->peerTimeoutMs * kj::MILLISECONDS,
                  kj::mv(sent).exclusiveJoin(kj::mv(broken)));
              auto result = response.getResult();
              if (result.isRejected()) {
                auto refusal = readPeerRejection(result.getRejected());
                KJ_REQUIRE(refusal.notExecuted, "missing proof of non-execution");
                outcome.outcome = RemotePeerAttemptResult::Outcome::REJECTED;
                outcome.rejection = std::move(refusal);
                co_return v1::rpc::EventDispatcher::Client(nullptr);
              }
              KJ_REQUIRE((method ? result.isMethodTarget() && result.hasMethodTarget()
                                : result.isHttp() && result.hasHttp()), "missing short response");
              if (result.hasTail()) {
                auto hold = changes->retain(result.getTail());
                background.add(kj::mv(hold).attach(kj::mv(changes), connected.addRef())
                    .catch_([](kj::Exception&&) {}));
              }
              if (method) {
                boundMethod.emplace(result.getMethodTarget());
              } else {
                shortResponse = short_http::replay(result.getHttp(), factory, frameRoute->headers)
                    .attach(kj::mv(response), std::move(pendingHttp->credit), std::move(pendingHttp->metadata));
              }
              co_return v1::rpc::EventDispatcher::Client(nullptr);
            }
          }
          auto request = connected->client().openObjectInvocationRequest();
          auto remote = request.initInvocation();
          describe(remote, false);
          if (object->socketOffer && (connected->negotiatedPeerCapabilities() & PEER_SOCKET_HANDOFF)) {
            const auto& offer = object->socketOffer;
            KJ_REQUIRE(receipt.has_value() && validWebSocketHandoffNonce(offer->nonce) &&
                offer->bind(connected->handoffSigningGeneration()), "stale peer WebSocket offer");
            remote.setSocketHandoffNonce(offer->nonce.c_str());
            remote.setSocketHandoff(kj::mv(*receipt));
          }
          if (!beginSend(remote)) co_return v1::rpc::EventDispatcher::Client(nullptr);
          auto response = co_await timer.timeoutAfter(attempt->peerTimeoutMs * kj::MILLISECONDS, request.send());
          co_return read(response.getResult());
        }
        auto request = connected->client().openInvocationRequest();
        auto remote = request.initInvocation();
        writeCommon(remote);
        remote.setVersionId(attempt->versionId.c_str());
        remote.setContentHash(attempt->contentHash.c_str());
        remote.setDefinitionHash(attempt->definitionHash.c_str());
        remote.setPlacementHops(attempt->placementHops);
        remote.setAlreadyPlaced(attempt->alreadyPlaced);
        remote.setIngressRoot(attempt->ingressRoot);
        remote.setPreferIdle(attempt->preferIdle);
        remote.setWebSocketUpgrade(attempt->webSocketUpgrade);
        remote.setEntrypoint(attempt->entrypoint.c_str());
        KJ_REQUIRE(attempt->pins != nullptr, "remote peer attempt missing version pins");
        auto pins = remote.initVersionPins(attempt->pins->size());
        size_t pinIndex = 0;
        for (const auto& [worker, pin] : *attempt->pins) {
          pins[pinIndex].setWorkerId(pin.workerId.c_str());
          pins[pinIndex].setVersionId(pin.versionId.c_str());
          pins[pinIndex].setContentHash(pin.contentHash.c_str());
          pins[pinIndex++].setDefinitionHash(pin.definitionHash.c_str());
        }
        outcome.remoteInvocationBytes = remote.asReader().totalSize().wordCount * sizeof(capnp::word);
        outcome.remoteInvocationPinCount = attempt->pins->size();
        if (!beginSend(remote)) co_return v1::rpc::EventDispatcher::Client(nullptr);
        auto response = co_await timer.timeoutAfter(attempt->peerTimeoutMs * kj::MILLISECONDS, request.send());
        co_return read(response.getResult());
      };
      auto accepted = co_await send();
      if (outcome.outcome == RemotePeerAttemptResult::Outcome::REJECTED ||
          outcome.outcome == RemotePeerAttemptResult::Outcome::STALE_MEMBER) co_return;
      if (attempt->object && attempt->object->socketOffer &&
          attempt->object->socketOffer->current(connected->getSigningGeneration())) {
        remoteSocket = attempt->object->socketOffer;
      }
      remoteDispatcher = kj::mv(accepted);
      remoteSession = connected.addRef();
      outcome.outcome = RemotePeerAttemptResult::Outcome::ACCEPTED;
    };

    try {
      co_await policy->watchOpening(openingCancel.wrap(run()));
    } catch (const kj::Exception& error) {
      outcome.detail = error.getDescription().cStr();
      const auto code = rpcFailureCode(error);
      if (combined) {
        outcome.outcome = RemotePeerAttemptResult::Outcome::UNCERTAIN;
      } else if (sentOpen && (!attempt->object || (code != "LEASE_EXPIRED" && code != "INGRESS_DRAIN_CUT"))) {
        KJ_IF_SOME(conn, session) { peerSessions->markDisconnected(attempt->targetServerId, conn); }
        // An object peer only acknowledges its shard route at open. The native
        // event starts when the caller first uses the returned dispatcher.
        outcome.outcome = attempt->object ? RemotePeerAttemptResult::Outcome::OBJECT_OPEN_LOST
                                          : RemotePeerAttemptResult::Outcome::UNCERTAIN;
      } else if (code == "LEASE_EXPIRED") {
        InvocationRejection expired{410, "LEASE_EXPIRED", "lease expired before forwarding"};
        expired.notExecuted = expired.retryable = true;
        outcome.outcome = RemotePeerAttemptResult::Outcome::REJECTED;
        outcome.rejection = std::move(expired);
      } else if (code == "INGRESS_DRAIN_CUT") {
        InvocationRejection draining{503, "SERVER_DRAINING", "the node drained before forwarding"};
        draining.notExecuted = true;
        outcome.outcome = RemotePeerAttemptResult::Outcome::REJECTED;
        outcome.rejection = std::move(draining);
      } else if (!memberIsCurrent()) {
        // getSession() can itself refuse a membership change during the dial.
        markStaleMember();
      } else {
        outcome.outcome = RemotePeerAttemptResult::Outcome::CONNECT_FAILED;
      }
    }

    syncPeerCounters();
    const bool openedPeer = outcome.outcome == RemotePeerAttemptResult::Outcome::ACCEPTED;
    const bool completionWon = selected->peerAttempts->complete(ticket, std::move(outcome));
    if (openedPeer && completionWon) {
      accepted = true;
      acceptedPeer = true;
      co_return;
    }
    release = {};
    lease->abandonAt(timer.now());
    remoteDispatcher = nullptr;
    boundMethod = kj::none;
    shortResponse = nullptr;
    remoteSession = kj::none;
    policy.reset();
    lease.reset();
  }
  kj::Promise<void> forward(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, kj::HttpService::Response& response, CreateManagedOwner createOwner = {}) {
    KJ_REQUIRE(accepted && !consumed, "no accepted ingress execution or already consumed"); consumed = true;
    std::shared_ptr<NativeExecutionByteCredit> bindingMetadata;
    std::optional<BindingMemoryRefused> memoryFailure;
    try {
      if (selected->binding && shortResponse.get() == nullptr) bindingMetadata = reserveBindingHttpMetadata(memory, url, headers);
    } catch (const BindingMemoryRefused& error) { memoryFailure = error; }
    if (memoryFailure) {
      co_return co_await sendBindingMemoryRefusal(*memoryFailure, method, headers, response,
          opened.httpEvents.outcome, [this] { releaseRequest(); });
    }
    if (acceptedPeer) {
      auto session = KJ_ASSERT_NONNULL(remoteSession).addRef();
      std::shared_ptr<PeerBindingBridge> bridge;
      if (remoteSocket && selected->binding && method == kj::HttpMethod::GET && headers.isWebSocket()) {
        bridge = std::make_shared<PeerBindingBridge>(response, timer, session.addRef(),
            remoteSocket, memory, policy->socketControl());
      }
      kj::Own<kj::HttpService> inner;
      if (shortResponse.get() != nullptr) {
        inner = kj::mv(shortResponse).attach(kj::mv(session), lease);
      } else {
        auto http = remoteDispatcher.getHttpServiceRequest().send();
        inner = factory.capnpToKj(http.getHttp()).attach(
            kj::mv(http), kj::mv(session), kj::mv(remoteDispatcher), lease);
      }
      remoteDispatcher = nullptr;
      remoteSession = kj::none;
      if (selected->binding && method == kj::HttpMethod::GET && headers.isWebSocket()) {
        KJ_DEFER(releaseRequest());
        if (bridge) co_return co_await bridge->serve(*inner, method, url, headers, body);
        co_return co_await inner->request(method, url, headers, body, response);
      }
      auto service = policy->wrap(kj::mv(inner).attach(std::move(bindingMetadata)));
      OpenEvent peerOpened{nullptr, kj::READY_NOW};
      peerOpened.requestReleased = std::exchange(release, {});
      peerOpened.responseCompleted = [lease = lease](int64_t at) {
        lease->beginDrainAt(kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS);
      };
      auto hooks = acceptingIngressHooks(*policy, peerOpened, selected->socketReports, headers,
          response, timer, background, memory, socketReports);
      syncPeerCounters();
      co_return co_await relayExecutionHttp(background, kj::mv(service), std::move(peerOpened), lease, timer,
          method, selected->binding ? kj::str(url) : kj::str("http://", selected->host.c_str(), url),
          headers.clone(), body, response, std::move(hooks));
    }
    auto http = opened.dispatcher.getHttpServiceRequest().send();
    const bool bindingUpgrade = selected->binding && method == kj::HttpMethod::GET && headers.isWebSocket();
    if (bindingUpgrade && opened.httpEvents.durable) {
      KJ_DEFER(releaseRequest());
      // CONTROL resolves the upgrade marker. A managed 101 leaves the
      // downstream socket here and sends only delivery metadata to CONTROL.
      auto slot = selected->attempts->socketOutput();
      BindingSocketResponse downstream(response, slot, memory);
      kj::Maybe<kj::Promise<void>> released;
      if (peerObject) {
        auto lifetime = kj::newPromiseAndFulfiller<void>();
        downstream.endpoint->released = kj::mv(lifetime.fulfiller);
        released = kj::mv(lifetime.promise);
      }
      v1::rpc::ManagedSocketOutput::Client owner = nullptr;
      if (frameRoute) {
        owner = newBindingSocketOwner(slot, downstream.endpoint, kj::mv(*frameRoute),
            memory, native, factory, timer, background);
      }
      auto compatibility = co_await policy->handoffUpgrade(
          factory.capnpToKj(http.getHttp()).attach(kj::mv(http)), kj::mv(owner));
      KJ_REQUIRE(clientState != nullptr && clientState->controlOwnsHttp(), "upgrade has no CONTROL ownership");
      release = {}; opened.httpEvents = {}; opened.responseCompleted = {};
      opened.sqlClientDisconnected = {};
      co_await compatibility->request(method, url, headers, body, downstream);
      // A confirmed remote handoff releases the HTTP invocation before the
      // managed socket. Leave the decoder on this loop until the registered
      // output owner goes away. Cancellation before release still detaches it.
      KJ_IF_SOME(done, released) {
        if (slot->active() && downstream.endpoint->socket.get()) {
          background.add(kj::mv(done).attach(kj::defer([live = std::move(downstream.endpoint)] { live->detach(); })));
        }
      }
      co_return;
    }
    auto hooks = policy->hooks();
    if (bindingUpgrade) {
      hooks.webSocket = [this, &response, outcome = opened.httpEvents.outcome,
                            finish = opened.httpEvents.requestFinished](
                            kj::HttpHeaders headers, kj::Own<kj::WebSocket> worker) -> kj::Promise<void> {
        auto caller = response.acceptWebSocket(headers);
        OrdinaryWebSocketTransport relay(timer, *caller, *worker, false, false,
            {.propagateAbruptClose = true, .receiveBudget = memory, .budgetWorkerReceive = true});
        if (outcome) outcome(101, "");
        if (finish) finish();
        co_await relay.run();
      };
    } else {
      hooks = acceptingIngressHooks(*policy, opened, selected->socketReports, headers, response, timer, background,
          memory, socketReports, std::move(createOwner));
    }
    // Delivery of the body can precede the backend's final HTTP callback.
    // Notify CONTROL only after publishing that callback. Otherwise it may
    // keep the caller alive until the next idle sweep.
    if (notifyPeerFinish && !bindingUpgrade && opened.httpEvents.requestFinished) {
      opened.httpEvents.requestFinished = [finished = std::move(opened.httpEvents.requestFinished),
                                           notify = std::move(notifyPeerFinish)] {
        finished();
        notify();
      };
    }
    auto service = policy->wrapNative(factory.capnpToKj(http.getHttp()).attach(kj::mv(http)), opened, lease)
        .attach(std::move(bindingMetadata));
    co_return co_await relayExecutionHttp(background, kj::mv(service), std::move(opened), lease, timer,
        method, selected->isInternalCall() ? kj::str(url) : kj::str("http://", selected->host.c_str(), url),
        headers.clone(), body, response, std::move(hooks));
  }
  bool hasBoundMethod() const { return boundMethod != kj::none; }

  kj::Promise<capnp::Capability::Client> rpcTarget(kj::Own<kj::PromiseFulfiller<void>> done,
      bool fromPeer = false, bool bindHere = false) {
    KJ_REQUIRE(accepted && !consumed && !withdrawn, "no accepted Binding RPC execution");
    consumed = true;
    if (acceptedPeer || fromPeer) background.add(policy->startRpc().attach(kj::cp(policy)));
    else co_await policy->startRpc();
    using namespace binding_rpc;
    using Event = v1::rpc::IngressExecutionControl::RpcEvent;
    auto self = shared_from_this();
    auto wrap = [&](capnp::Capability::Client target, v1::rpc::JsRpcSession::Client session,
                    kj::Promise<void> opening = kj::READY_NOW) {
      return capnp::membrane(kj::mv(target), kj::refcounted<LeaseMembrane>(
          policy->whenExited(), [control = policy] { control->rpcEvent(Event::CALL); },
          kj::mv(session), kj::mv(opening), kj::mv(done), [self] {
        self->releaseRequest();
        self->policy->rpcEvent(Event::RELEASED);
      }, [control = policy](const std::string& code) { control->rpcEvent(Event::FAILED, code); }));
    };
    // A coalesced descriptor still counts as the initial session call on
    // both nodes. The membrane counts all real calls and retained stubs.
    KJ_IF_SOME(target, boundMethod) {
      policy->rpcEvent(Event::CALL);
      co_return wrap(kj::mv(target), nullptr);
    }
    auto notify = [events = opened.httpEvents] {
      if (events.responseStarted) events.responseStarted();
      if (events.requestFinished) events.requestFinished();
    };
    if (bindHere) {
      KJ_REQUIRE(fromPeer && !acceptedPeer);
      auto started = opened.dispatcher.jsRpcSessionRequest().send();
      auto target = kj::heap<BoundMethodTarget>(started.getTopLevel());
      auto session = started.getSession();
      // Keep the native reservation until the session opens or is canceled.
      // Its promised target can already accept the first real method.
      policy->rpcEvent(Event::CALL);
      co_return wrap(kj::mv(target), kj::mv(session),
          kj::mv(started).ignoreResult().attach(kj::defer(std::move(notify))));
    }
    auto dispatcher = acceptedPeer ? kj::mv(remoteDispatcher)
        : v1::rpc::EventDispatcher::Client(kj::heap<RpcDescriptorDispatcher>(
            kj::cp(opened.dispatcher), std::move(notify)));
    auto started = dispatcher.jsRpcSessionRequest().send();
    co_return wrap(started.getTopLevel(), started.getSession());
  }
  std::optional<BindingFrameRoute> frameRoute;
  bool peerObject = false;
  std::shared_ptr<PendingBindingHttp> pendingHttp;
  std::function<void()> notifyPeerFinish;
  BindingPreparationOwner::Props fallbackProps() const { return props; }
  bool hasAccepted() const { return accepted; }
  std::unique_ptr<IngressExecutionHttp::Reservation> takeReservation() { return std::move(reserved); }
private:
  void syncPeerCounters() {
    if (peerSessions == nullptr) return;
    if (peerSent != nullptr) peerSent->store(peerSessions->messageCounts().sent, std::memory_order_relaxed);
    if (peerReceived != nullptr) peerReceived->store(peerSessions->messageCounts().received, std::memory_order_relaxed);
  }
  std::shared_ptr<const SelectedIngressRequest> selected;
  NativeExecutionOwner& native;
  capnp::HttpOverCapnpFactory& factory;
  kj::Timer& timer;
  kj::TaskSet& background;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  std::unique_ptr<IngressExecutionHttp::Reservation> reserved;
  PeerSessionPool* peerSessions = nullptr;
  std::atomic<uint64_t>* peerSent = nullptr;
  std::atomic<uint64_t>* peerReceived = nullptr;
  ObjectCallerLeaseFactory newObjectCallerLease;
  std::shared_ptr<IngressExecutionHttp> policy;
  AcceptingWebSocketReports* socketReports;
  BindingPreparationOwner::Props props;
  std::shared_ptr<RequestLease> peerCaller;
  std::shared_ptr<RequestLease> lease;
  std::shared_ptr<const ExecutionClientState> clientState;
  OpenEvent opened{nullptr, kj::READY_NOW};
  v1::rpc::EventDispatcher::Client remoteDispatcher = nullptr;
  kj::Own<kj::HttpService> shortResponse;
  kj::Maybe<v1::rpc::JsRpcTarget::Client> boundMethod;
  std::shared_ptr<RemoteSocketOffer> remoteSocket;
  kj::Maybe<kj::Rc<PeerSession>> remoteSession;
  kj::Canceler dialCanceler;
  std::function<void(int64_t)> release;
  kj::Canceler openingCancel;
  bool opening = false, accepted = false, acceptedPeer = false, consumed = false, withdrawn = false;
};

// The peer sees its shard decision before the request is submitted. The
// receiving loop releases the second barrier when the accepted capability is
// used. Both promises are confined to that loop.
struct PeerObjectDispatchGate {
  kj::PromiseFulfillerPair<void> admitted = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> dispatch = kj::newPromiseAndFulfiller<void>();
};

class AcceptingIngressTransport final: public v1::rpc::IngressExecutionTransport::Server {
public:
  explicit AcceptingIngressTransport(std::shared_ptr<AcceptingIngressAttempt> attempt,
      std::shared_ptr<PeerObjectDispatchGate> objectGate = {})
      : attempt(std::move(attempt)), objectGate(std::move(objectGate)) {}
  kj::Promise<void> awaitObjectDispatch(AwaitObjectDispatchContext) override {
    KJ_REQUIRE(objectGate != nullptr && objectGate->admitted.fulfiller->isWaiting(), "duplicate peer object route");
    objectGate->admitted.fulfiller->fulfill();
    return kj::mv(objectGate->dispatch.promise);
  }
  kj::Promise<void> openAttempt(OpenAttemptContext context) override {
    KJ_REQUIRE(context.getParams().hasControl(), "ingress attempt requires its CONTROL policy");
    auto params = context.getParams();
    kj::Maybe<v1::rpc::CallerLease::Client> callerLease;
    if (params.hasCallerLease()) callerLease = params.getCallerLease();
    return attempt->open(params.getTicket(), params.getControl(), kj::mv(callerLease),
        {params.getCallerClosing(), params.getCallerAbandoned(), params.getCallerDeadlineNanos()})
        .attach(kj::mv(context));
  }
  kj::Promise<void> fallbackProps(FallbackPropsContext context) override {
    auto props = attempt->fallbackProps();
    if (props) context.getResults().getProps().set(props->getRoot<capnp::AnyPointer>().asReader());
    return kj::READY_NOW;
  }
  kj::Promise<void> openPeerAttempt(OpenPeerAttemptContext context) override {
    KJ_REQUIRE(context.getParams().hasControl(), "ingress peer attempt requires its CONTROL policy");
    auto params = context.getParams();
    std::optional<v1::rpc::PeerSocketHandoff::Client> receipt;
    if (params.hasReceipt()) receipt.emplace(params.getReceipt());
    return attempt->openPeer(params.getTicket(), params.getControl(), params.getCallerLease(), params.hasCallerLease(),
        {params.getCallerClosing(), params.getCallerAbandoned(), params.getCallerDeadlineNanos()}, kj::mv(receipt))
        .attach(kj::mv(context));
  }
private:
  std::shared_ptr<AcceptingIngressAttempt> attempt;
  std::shared_ptr<PeerObjectDispatchGate> objectGate;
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
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    KJ_REQUIRE(attempt != nullptr, "Binding execution already consumed");
    auto current = std::exchange(attempt, {});
    auto done = kj::newPromiseAndFulfiller<void>();
    auto target = co_await current->rpcTarget(kj::mv(done.fulfiller), true);
    auto results = context.initResults();
    results.setTopLevel(target.castAs<v1::rpc::JsRpcTarget>());
    results.setSession(done.promise.then([] { return v1::rpc::JsRpcSession::Client(nullptr); },
        [](kj::Exception&&) { return v1::rpc::JsRpcSession::Client(nullptr); }));
  }
private:
  std::shared_ptr<AcceptingIngressAttempt> attempt;
  capnp::HttpOverCapnpFactory& factory;
};

class AssetBindingDispatcher final: public v1::rpc::EventDispatcher::Server {
public:
  AssetBindingDispatcher(AssetLayer& assets, BindingAssetSelection selection,
      std::shared_ptr<AcceptingIngressAttempt> attempt, ExecutionGrantHandoff::Receiver receiver,
      v1::rpc::EventDispatcher::Client worker, capnp::HttpOverCapnpFactory& factory)
      : factory(factory), service(kj::heap<Service>(assets, std::move(selection), std::move(attempt),
            std::move(receiver), kj::mv(worker), factory)) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    KJ_REQUIRE(service.get() != nullptr, "a Binding call carries one request");
    context.getResults().setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }

private:
  class Service final: public kj::HttpService {
  public:
    Service(AssetLayer& assets, BindingAssetSelection selection,
        std::shared_ptr<AcceptingIngressAttempt> attempt, ExecutionGrantHandoff::Receiver receiver,
        v1::rpc::EventDispatcher::Client worker, capnp::HttpOverCapnpFactory& factory)
        : assets(assets), selection(std::move(selection)), attempt(std::move(attempt)), receiver(std::move(receiver)),
          worker(kj::mv(worker)), factory(factory) {}

    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      KJ_REQUIRE(attempt != nullptr, "a Binding call carries one request");
      auto current = std::exchange(attempt, {});
      auto grantReturn = std::move(receiver);
      auto fallback = kj::mv(worker);
      KJ_DEFER(current->releaseRequest());
      const auto source = selection.assetsOnly ? AssetLayer::Source::ASSETS_BINDING : AssetLayer::Source::BINDING;
      auto selected = assets.withReader(selection.reader.get());
      if (co_await selected.serve(*selection.version, source, method, requestPath(url), headers, response,
          selection.deadline)) co_return;
      KJ_ASSERT(!selection.assetsOnly, "the ASSETS Binding never reaches a Worker");
      auto dispatched = co_await fallback.getHttpServiceRequest().send();
      if (current->hasAccepted()) {
        KJ_REQUIRE(!dispatched.hasHttp() && !grantReturn.take(), "asset fallback opened more than one execution");
        co_return co_await current->forward(method, url, headers, body, response);
      }
      KJ_REQUIRE(dispatched.hasHttp(), "asset fallback did not prepare a Worker");
      auto http = factory.capnpToKj(dispatched.getHttp());
      co_return co_await http->request(method, url, headers, body, response);
    }

  private:
    AssetLayer& assets;
    BindingAssetSelection selection;
    std::shared_ptr<AcceptingIngressAttempt> attempt;
    ExecutionGrantHandoff::Receiver receiver;
    v1::rpc::EventDispatcher::Client worker;
    capnp::HttpOverCapnpFactory& factory;
  };
  capnp::HttpOverCapnpFactory& factory;
  kj::Own<kj::HttpService> service;
};

struct PeerObjectPreparation {
  v1::rpc::EventDispatcher::Client fallback = nullptr;
  std::optional<InvocationRejection> refusal;
};

class LoopPeerObjectDispatcher final: public v1::rpc::EventDispatcher::Server {
public:
  LoopPeerObjectDispatcher(std::shared_ptr<PeerObjectDispatchGate> gate,
      kj::Promise<std::shared_ptr<PeerObjectPreparation>> preparation,
      std::shared_ptr<AcceptingIngressAttempt> attempt, capnp::HttpOverCapnpFactory& factory,
      kj::Timer& timer, double deadline, std::shared_ptr<RequestLease> caller)
      : gate(std::move(gate)), preparation(kj::mv(preparation)), attempt(std::move(attempt)), factory(factory),
        deadline(deadline), caller(std::move(caller)) {
    const auto latest = kj::origin<kj::TimePoint>() + std::numeric_limits<int64_t>::max() * kj::NANOSECONDS;
    const auto maxDelayMs = (latest - timer.now()) / kj::MILLISECONDS;
    const auto remaining = std::clamp(deadline - monotonicTimeMs(), 0.0, double(maxDelayMs));
    auto wait = timer.afterDelay(static_cast<int64_t>(std::ceil(remaining)) * kj::MILLISECONDS);
    if (this->caller) wait = wait.exclusiveJoin(this->caller->whenClosed());
    expiry = wait.then([this] { expire(); }).eagerlyEvaluate(nullptr);
  }

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    auto opened = start().getHttpServiceRequest().send();
    context.getResults().setHttp(opened.getHttp());
    return kj::READY_NOW;
  }

  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    auto opened = start().jsRpcSessionRequest().send();
    auto results = context.initResults();
    results.setTopLevel(opened.getTopLevel());
    results.setSession(opened.getSession());
    return kj::READY_NOW;
  }

private:
  static kj::Exception expiryError() {
    return tagRpcError(KJ_EXCEPTION(FAILED,
        "jsg.Error: LEASE_EXPIRED: the peer object dispatcher expired before use"), "LEASE_EXPIRED");
  }

  void expire() {
    expired = true;
    gate->dispatch.fulfiller->reject(expiryError());
    gate.reset();
    preparation = kj::NEVER_DONE;
    attempt.reset();
    caller.reset();
  }

  bool openGate() {
    if (gate && (deadline <= monotonicTimeMs() || (caller && caller->remainingMs() == 0))) {
      expiry = kj::READY_NOW;
      expire();
    }
    if (expired) return false;
    KJ_REQUIRE(gate != nullptr && gate->dispatch.fulfiller->isWaiting(), "peer object dispatcher already used");
    expiry = kj::READY_NOW;
    caller.reset();
    auto once = std::exchange(gate, {});
    once->dispatch.fulfiller->fulfill();
    return true;
  }

public:
  // For a combined request the receiver is already on this loop. Keep
  // preparation inside request() so the receipt timer covers slow starts.
  kj::Own<kj::HttpService> startShortHttp() {
    if (!openGate()) kj::throwFatalException(expiryError());
    class Service final: public kj::HttpService {
    public:
      Service(kj::Promise<std::shared_ptr<PeerObjectPreparation>> preparation,
          std::shared_ptr<AcceptingIngressAttempt> attempt, capnp::HttpOverCapnpFactory& factory)
          : preparation(kj::mv(preparation)), attempt(std::move(attempt)), factory(factory) {}

      kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
          kj::AsyncInputStream& body, Response& response) override {
        KJ_REQUIRE(attempt != nullptr, "peer object service already used");
        auto current = std::exchange(attempt, {});
        auto prepared = co_await kj::mv(preparation);
        KJ_REQUIRE(!prepared->refusal, "peer object preparation refused after accepting its route");
        if (current->hasAccepted()) {
          co_return co_await current->forward(method, url, headers, body, response);
        }
        auto http = prepared->fallback.getHttpServiceRequest().send();
        auto service = factory.capnpToKj(http.getHttp());
        co_await service->request(method, url, headers, body, response);
      }

    private:
      kj::Promise<std::shared_ptr<PeerObjectPreparation>> preparation;
      std::shared_ptr<AcceptingIngressAttempt> attempt;
      capnp::HttpOverCapnpFactory& factory;
    };
    return kj::heap<Service>(kj::mv(preparation), std::move(attempt), factory);
  }

  // The receipt acknowledges the route. The target is a promise so a
  // cold process or a slow method cannot consume the receipt timeout.
  v1::rpc::JsRpcTarget::Client startShortMethod() {
    if (!openGate()) return v1::rpc::JsRpcTarget::Client(expiryError());
    return v1::rpc::JsRpcTarget::Client(kj::mv(preparation).then(
        [attempt = std::exchange(attempt, {})](std::shared_ptr<PeerObjectPreparation> prepared)
            -> kj::Promise<v1::rpc::JsRpcTarget::Client> {
      KJ_REQUIRE(!prepared->refusal, "peer object preparation refused after accepting its route");
      auto end = kj::newPromiseAndFulfiller<void>();
      if (attempt->hasAccepted()) {
        auto target = co_await attempt->rpcTarget(kj::mv(end.fulfiller), true, true);
        co_return target.castAs<v1::rpc::JsRpcTarget>();
      }
      // A compatibility dispatcher still expects the original descriptor.
      // Retain its session for as long as any returned capability is live.
      auto started = prepared->fallback.jsRpcSessionRequest().send();
      auto request = started.getTopLevel().callRequest();
      request.setMethodName(binding_rpc::JS_RPC_BIND_METHOD);
      request.getOperation().setGetProperty();
      auto bound = request.send();
      co_return capnp::membrane(bound.getCallPipeline(),
          kj::refcounted<binding_rpc::LeaseMembrane>(kj::NEVER_DONE, [] {}, started.getSession(),
              kj::READY_NOW, kj::mv(end.fulfiller), [] {}, [](const std::string&) {}));
    }));
  }

  v1::rpc::EventDispatcher::Client start() {
    if (!openGate()) return v1::rpc::EventDispatcher::Client(expiryError());
    return v1::rpc::EventDispatcher::Client(kj::mv(preparation).then(
        [attempt = std::exchange(attempt, {}), &factory = factory](auto result) -> v1::rpc::EventDispatcher::Client {
      KJ_REQUIRE(!result->refusal, "peer object preparation refused after accepting its route");
      if (attempt->hasAccepted()) return kj::heap<BindingHttpDispatcher>(attempt, factory);
      return kj::mv(result->fallback);
    }));
  }

private:
  std::shared_ptr<PeerObjectDispatchGate> gate;
  kj::Promise<std::shared_ptr<PeerObjectPreparation>> preparation;
  std::shared_ptr<AcceptingIngressAttempt> attempt;
  capnp::HttpOverCapnpFactory& factory;
  const double deadline;
  std::shared_ptr<RequestLease> caller;
  bool expired = false;
  // Cancel the idle wait before destroying the gate or anything it releases.
  kj::Promise<void> expiry = kj::READY_NOW;
};

kj::Promise<void> LoopPeerBootstrap::openObjectInvocation(OpenObjectInvocationContext context) {
  syncCounters();
  auto remote = context.getParams().getInvocation();
  const auto callerState = readCallerLeaseState(timer, remote.getCallerLeaseState());
  if (!peerObjectMailbox || (remote.hasSocketHandoff() && !frameRoute) || remote.getAlarmAtUnixMs() != 0) {
    auto request = legacy().openObjectInvocationRequest();
    request.setInvocation(remote);
    writeCallerLeaseState(timer, callerState, request.getInvocation().initCallerLeaseState());
    auto response = co_await request.send();
    context.getResults().setResult(response.getResult());
    co_return;
  }

  auto admission = co_await admitObject(remote, callerState, {}, &context, false);
  auto result = context.initResults().initResult();
  if (auto* refusal = std::get_if<InvocationRejection>(&admission)) {
    writePeerRejection(result.initRejected(), *refusal);
  } else {
    result.setAccepted(kj::mv(std::get<kj::Own<LoopPeerObjectDispatcher>>(admission)));
  }
}

// Both entries must pass the same CONTROL admission and owner dispatch gate.
// A combined call already owns its caller locally. Re-exporting it to this
// session and watching that capability would create a second lease.
kj::Promise<LoopPeerBootstrap::ObjectAdmission> LoopPeerBootstrap::admitObject(
    v1::rpc::ObjectInvocation::Reader remote, CallerLeaseSnapshot callerState,
    std::shared_ptr<RequestLease> caller, OpenObjectInvocationContext* original, bool shortHttp) {
  const auto receivedAt = monotonicTimeMs();
  const auto remainingMs = remote.getRemainingMs();
  const auto deadline = receivedAt + remainingMs;
  KJ_REQUIRE(std::isfinite(remainingMs) && remainingMs >= 0 && std::isfinite(deadline),
      "remote lease remainingMs is invalid");
  const auto words = remote.totalSize().wordCount;
  KJ_REQUIRE(words <= 8192, "peer object metadata exceeds limit");
  auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::INGRESS,
      4096 + words * sizeof(capnp::word));
  auto receiver = ExecutionGrantHandoff::reserve(memory);
  auto reservation = IngressExecutionHttp::tryReserve(memory);
  if (!credit->isAcquired() || !receiver || !reservation) {
    peerBindingRefusals.fetch_add(1, std::memory_order_relaxed);
    InvocationRejection refusal{503, "OVERLOADED", "node peer object preparation memory"};
    refusal.notExecuted = refusal.retryable = true;
    co_return ObjectAdmission(std::move(refusal));
  }

  auto selected = std::make_shared<SelectedIngressRequest>();
  selected->memory = std::move(credit);
  selected->binding.emplace();
  selected->grantReturn = receiver->sender();
  if (remote.hasCallerLease()) caller = watchCallerLease(timer, remote.getCallerLease(), callerState);
  if (caller && peerCallerLeases) {
    selected->callerLease = peerCallerLeases->mirror(caller, shortHttp);
  }
  auto attempt = std::make_shared<AcceptingIngressAttempt>(selected, native, factory, timer, background,
      memory, std::move(reservation));
  if (caller) attempt->followPeerCaller(caller);
  if (peerCallerLeases && shortHttp)
    attempt->notifyPeerFinish = peerCallerLeases->notifyHttpFinished();
  if (frameRoute) {
    attempt->frameRoute.emplace(BindingFrameRoute{kj::cp(frameRoute->gateway), frameRoute->mailbox, frameRoute->headers});
    attempt->peerObject = true;
  }
  auto gate = std::make_shared<PeerObjectDispatchGate>();
  const auto ticket = peerObjectMailbox->put(selected);
  KJ_DEFER(peerObjectMailbox->cancel(ticket));
  auto request = peerControl.preparePeerObjectRequest();
  // Use the connection's negotiated identity, never invocation metadata.
  request.setAuthenticated(authenticated);
  request.setCapabilities(peerCapabilities);
  request.setTicket(ticket);
  request.setReceivedAtMonotonicMs(receivedAt);
  request.setCallerClosing(callerState.closing);
  request.setCallerAbandoned(callerState.abandoned);
  request.setCallerDeadlineNanos(callerState.deadlineNanos);
  request.setInvocation(remote);
  if (caller) {
    if (peerCallerLeases != nullptr) {
      if (remote.hasCallerLease()) request.getInvocation().disownCallerLease();
    } else {
      request.getInvocation().setCallerLease(kj::heap<CallerLeaseServer>(caller));
    }
  }
  request.setTransport(kj::heap<AcceptingIngressTransport>(attempt, gate));
  if (original) original->releaseParams();
  auto preparation = request.send().then([](auto response) {
    auto result = response.getResult();
    auto prepared = std::make_shared<PeerObjectPreparation>();
    if (result.isRejected()) {
      prepared->refusal = readPeerRejection(result.getRejected());
    } else if (result.hasAccepted()) {
      prepared->fallback = result.getAccepted();
    }
    return prepared;
  }).attach(kj::mv(receiver)).fork();
  auto route = co_await kj::mv(gate->admitted.promise).then([] {
    return std::shared_ptr<PeerObjectPreparation>{};
  }).exclusiveJoin(preparation.addBranch());
  if (route) {
    KJ_REQUIRE(route->refusal.has_value(), "peer object admission settled before route acknowledgement");
    co_return ObjectAdmission(std::move(*route->refusal));
  }
  co_return ObjectAdmission(kj::heap<LoopPeerObjectDispatcher>(
      std::move(gate), preparation.addBranch(), std::move(attempt), factory, timer, deadline, std::move(caller)));
}

kj::Promise<void> LoopPeerBootstrap::shortObject(ShortObjectContext context) {
  syncCounters();
  auto params = context.getParams();
  auto remote = params.getInvocation();
  KJ_REQUIRE(authenticated && (peerCapabilities & PEER_SHORT_OBJECT) &&
      peerObjectMailbox && frameRoute && (params.hasHttp() != params.getMethod()) && !remote.hasCallerLease() &&
      !remote.hasSocketHandoff() && remote.getSocketHandoffNonce().size() == 0 &&
      remote.getAlarmAtUnixMs() == 0 && remote.getDatabase().size() == 0 &&
      remote.getPlatformDefinition().size() == 0, "invalid short object invocation");
  const auto size = params.totalSize();
  KJ_REQUIRE(size.capCount == 0 && size.wordCount <= 8192 + 2048 + 8, "invalid short object message");
  const bool method = params.getMethod();
  kj::Maybe<kj::HttpHeaders> headers;
  if (!method) {
    headers = short_http::decodeRequest(params.getHttp(), frameRoute->headers);
    KJ_REQUIRE(headers != kj::none, "invalid short object request");
  }
  const auto receipt = timer.now() + 5 * kj::MILLISECONDS;
  const auto callerState = readCallerLeaseState(timer, remote.getCallerLeaseState());
  auto entry = shortCallers.begin(timer, params.getAttempt(), callerState);
  auto result = context.initResults().initResult();
  kj::Own<NativeExecutionByteCredit> credit;
  if (!method) {
    credit = kj::heap<NativeExecutionByteCredit>(memory, NativeExecutionBytes::INGRESS,
        2 * short_http::METADATA_LIMIT + short_http::BODY_LIMIT);
    if (!credit->isAcquired()) {
      InvocationRejection rejected{503, "OVERLOADED", "short object buffer memory"};
      rejected.notExecuted = rejected.retryable = true;
      writePeerRejection(result.initRejected(), rejected);
      co_return;
    }
  }
  {
    auto admission = co_await admitObject(remote, callerState, entry->lease, nullptr, !method);
    if (auto* refusal = std::get_if<InvocationRejection>(&admission)) {
      // This owner alone can prove the dispatch gate was never opened.
      refusal->notExecuted = true;
      writePeerRejection(result.initRejected(), *refusal);
      co_return;
    }
    auto& dispatcher = *std::get<kj::Own<LoopPeerObjectDispatcher>>(admission);
    if (method) {
      result.setMethodTarget(dispatcher.startShortMethod());
      KJ_IF_SOME(tail, entry->answered()) { result.setTail(kj::mv(tail)); }
      co_return;
    }
    auto service = dispatcher.startShortHttp().attach(kj::mv(credit));
    // A prompt value doubles as the admission receipt. Return the same
    // running service if the handler or its body needs longer.
    co_await short_http::serve(params.getHttp().getUrl(), KJ_ASSERT_NONNULL(headers), result.initHttp(), kj::mv(service),
        frameRoute->headers, factory, timer.atTime(receipt));
  }
  auto follow = result.getHttp().isValue()
      ? co_await entry->finishValue(timer.atTime(receipt))
      : entry->answered();
  KJ_IF_SOME(tail, follow) { result.setTail(kj::mv(tail)); }
}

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

// Start admission in the original order, before the kernel sends its request.
// Joining here lets an eligible peer send the operation with admission.
// Nothing in this service grants permission to dispatch.
class PreparedBindingHttp final: public v1::rpc::EventDispatcher::Server {
public:
  using Dispatcher = v1::rpc::EventDispatcher::Client;
  PreparedBindingHttp(capnp::HttpOverCapnpFactory& factory, std::shared_ptr<NativeExecutionByteBudget> memory,
      std::shared_ptr<PendingBindingHttp> pending, kj::Promise<Dispatcher> preparing)
      : factory(factory), service(kj::heap<Service>(
            factory, std::move(memory), std::move(pending), kj::mv(preparing))) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    KJ_REQUIRE(service.get() != nullptr, "Binding HTTP service already consumed");
    context.getResults().setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }

private:
  class Service final: public kj::HttpService {
  public:
    Service(capnp::HttpOverCapnpFactory& factory, std::shared_ptr<NativeExecutionByteBudget> memory,
        std::shared_ptr<PendingBindingHttp> pending, kj::Promise<Dispatcher> preparing)
        : factory(factory), memory(std::move(memory)), pending(std::move(pending)),
          preparing(kj::mv(preparing).eagerlyEvaluate(nullptr)) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      KJ_REQUIRE(!std::exchange(used, true), "Binding HTTP service already consumed");
      if (short_http::eligible(method, url, headers, body)) {
        auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::BINDING,
            2 * short_http::METADATA_LIMIT + short_http::BODY_LIMIT);
        if (credit->isAcquired()) {
          // Reserve before the combined send. A failure after dispatch cannot
          // be reported as a retryable pre-execution refusal.
          try {
            pending->metadata = reserveBindingHttpMetadata(memory, url, headers);
          } catch (const BindingMemoryRefused&) {
            // Normal admission still has its own pre-dispatch refusal path.
          }
        }
        if (pending->metadata) {
          pending->credit = std::move(credit);
          pending->get = std::make_unique<capnp::MallocMessageBuilder>(64);
          short_http::encode(pending->get->initRoot<v1::rpc::ShortHttpRequest>(), url, headers);
        }
      }
      pending->ready.fulfiller->fulfill();
      auto dispatcher = co_await kj::mv(preparing);
      pending->get.reset();
      pending->metadata.reset();
      pending->credit.reset();
      if (auto attempt = std::move(pending->accepted)) {
        co_return co_await attempt->forward(method, url, headers, body, response);
      }
      auto http = dispatcher.getHttpServiceRequest().send();
      auto inner = factory.capnpToKj(http.getHttp());
      co_await inner->request(method, url, headers, body, response);
    }
  private:
    capnp::HttpOverCapnpFactory& factory;
    std::shared_ptr<NativeExecutionByteBudget> memory;
    std::shared_ptr<PendingBindingHttp> pending;
    kj::Promise<Dispatcher> preparing;
    bool used = false;
  };
  capnp::HttpOverCapnpFactory& factory;
  kj::Own<kj::HttpService> service;
};

// The public Binding connection and native props are owned by this loop.
// CONTROL sees only the owned descriptor and per-attempt control messages.
class LoopBindingBootstrap final: public v1::rpc::ThreadedBootstrap::Server {
public:
  LoopBindingBootstrap(v1::rpc::SelectedIngress::Client gateway,
      std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
      NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background,
      PeerSessionPool* peerSessions, std::atomic<uint64_t>* peerSent, std::atomic<uint64_t>* peerReceived,
      ObjectCallerLeaseFactory newObjectCallerLease = nullptr,
      AcceptingWebSocketReports* socketReports = nullptr, const kj::HttpHeaderTable* headers = nullptr,
      AssetLayer* assets = nullptr)
      : headers(headers), gateway(kj::mv(gateway)), mailbox(std::move(mailbox)), memory(std::move(memory)),
        native(native), factory(factory), timer(timer), background(background), peerSessions(peerSessions),
        peerSent(peerSent), peerReceived(peerReceived), newObjectCallerLease(newObjectCallerLease),
        socketReports(socketReports), assets(assets) {}
  kj::Promise<void> startEvent(StartEventContext context) override {
    const auto metadata = context.getParams().getCfBlobJson();
    KJ_REQUIRE(metadata.size() <= 65536, "Binding descriptor exceeds metadata limit");
    try {
      if (metadata.size() == 0) {
        context.getResults().setDispatcher(kj::heap<LoopRpcDispatcher>(*this, BindingPreparationOwner::Props{}, reserveBindingMemory(memory)));
      } else {
        context.getResults().setDispatcher(co_await prepareHttp(std::string(metadata.cStr(), metadata.size()), {}));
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
        context.getResults().setDispatcher(co_await prepareHttp(std::string(metadata.cStr(), metadata.size()), std::move(props)));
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
  kj::Promise<capnp::Capability::Client> openRpcTarget(kj::StringPtr envelope, bool& bound,
      BindingPreparationOwner::Props props, kj::Own<kj::PromiseFulfiller<void>> done) {
    KJ_REQUIRE(envelope.size() <= 65536, "Binding descriptor exceeds metadata limit");
    std::shared_ptr<AcceptingIngressAttempt> attempt;
    auto dispatcher = co_await prepare(std::string(envelope.cStr(), envelope.size()), std::move(props), &attempt);
    if (attempt) {
      bound = attempt->hasBoundMethod();
      co_return co_await attempt->rpcTarget(kj::mv(done));
    }
    // Remote/object compatibility already owns its original CONTROL membrane.
    // This local lifetime only connects the caller's session to that session.
    auto started = dispatcher.jsRpcSessionRequest().send();
    co_return capnp::membrane(capnp::Capability::Client(started.getTopLevel()),
        kj::refcounted<binding_rpc::LeaseMembrane>(kj::NEVER_DONE, [] {}, started.getSession(), kj::READY_NOW,
            kj::mv(done), [] {}, [](const std::string&) {}));
  }
private:
  kj::Promise<v1::rpc::EventDispatcher::Client> prepareHttp(std::string metadata, BindingPreparationOwner::Props props) {
    // A hint only. CONTROL still decodes and validates the descriptor.
    if (!headers || !peerSessions || !peerSessions->allowsShortObjects() || !metadata.contains("\"durableObject\"")) {
      return prepare(std::move(metadata), std::move(props));
    }
    auto pending = std::make_shared<PendingBindingHttp>();
    auto job = prepare(std::move(metadata), std::move(props), nullptr, pending).attach(thisCap());
    return v1::rpc::EventDispatcher::Client(kj::heap<PreparedBindingHttp>(
        factory, memory, std::move(pending), kj::mv(job)));
  }
  kj::Promise<v1::rpc::EventDispatcher::Client> prepare(std::string metadata, BindingPreparationOwner::Props props,
      std::shared_ptr<AcceptingIngressAttempt>* rpcAttempt = nullptr, std::shared_ptr<PendingBindingHttp> pending = {}) {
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
    if (socketReports && !socketReports->empty()) {
      // Freeze the observation before enqueuing Binding. Reading the current
      // report on CONTROL could charge this call against a later frame.
      try {
        capnp::MallocMessageBuilder message;
        auto descriptor = message.initRoot<v1::rpc::BindingDescriptor>();
        capnp::JsonCodec json;
        json.decode(kj::StringPtr(selected->binding->c_str()), descriptor);
        selected->bindingSocketObservation = socketReports->capture(descriptor.getParentInvocationId().cStr());
      } catch (const kj::Exception&) {
        // CONTROL still validates and reports descriptor errors.
      }
    }
    selected->bindingHasProps = props != nullptr;
    if (assets != nullptr && !selected->bindingRpc) selected->bindingAsset = std::make_shared<BindingAssetHandoff>();
    selected->grantReturn = receiver->sender();
    auto attempt = std::make_shared<AcceptingIngressAttempt>(selected, native, factory, timer, background,
        memory, std::move(reservation), std::move(props), peerSessions, peerSent, peerReceived,
        newObjectCallerLease, socketReports);
    attempt->pendingHttp = pending;
    if (headers) attempt->frameRoute.emplace(BindingFrameRoute{kj::cp(gateway), mailbox, *headers});
    KJ_DEFER(if (attempt) attempt->releaseRequest());
    const auto ticket = mailbox->put(selected);
    KJ_DEFER(mailbox->cancel(ticket));
    auto request = gateway.bindingRequest();
    request.setTicket(ticket); request.setTransport(kj::heap<AcceptingIngressTransport>(attempt));
    auto response = co_await request.send();
    if (attempt->hasAccepted()) {
      if (pending) {
        attempt->pendingHttp.reset();
        pending->accepted = std::move(attempt);
        co_return v1::rpc::EventDispatcher::Client(nullptr);
      }
      if (rpcAttempt != nullptr) { *rpcAttempt = std::move(attempt); co_return v1::rpc::EventDispatcher::Client(nullptr); }
      co_return v1::rpc::EventDispatcher::Client(kj::heap<BindingHttpDispatcher>(std::move(attempt), factory));
    }
    if (selected->bindingAsset) {
      if (auto routed = selected->bindingAsset->take()) {
        KJ_REQUIRE(routed->assetsOnly || response.hasDispatcher(), "asset Binding requires its Worker fallback");
        co_return v1::rpc::EventDispatcher::Client(kj::heap<AssetBindingDispatcher>(
            *assets, std::move(*routed), std::move(attempt), std::move(*receiver), response.getDispatcher(), factory));
      }
    }
    co_return response.getDispatcher();
  }
  const kj::HttpHeaderTable* headers;
  v1::rpc::SelectedIngress::Client gateway;
  std::shared_ptr<SelectedIngressMailbox> mailbox;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  NativeExecutionOwner& native;
  capnp::HttpOverCapnpFactory& factory;
  kj::Timer& timer;
  kj::TaskSet& background;
  PeerSessionPool* peerSessions;
  std::atomic<uint64_t>* peerSent;
  std::atomic<uint64_t>* peerReceived;
  ObjectCallerLeaseFactory newObjectCallerLease;
  AcceptingWebSocketReports* socketReports;
  AssetLayer* assets;
};

kj::Promise<void> LoopRpcTarget::bind(uint64_t interfaceId, uint16_t methodId,
    capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) {
  using namespace binding_rpc;
  KJ_REQUIRE(interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0 && !used,
      "a Binding RPC session carries one envelope call"); used = true;
  auto params = context.getParams().getAs<v1::rpc::JsRpcTarget::CallParams>();
  KJ_REQUIRE(params.which() == v1::rpc::JsRpcTarget::CallParams::METHOD_NAME);
  try {
    bool bound = false;
    auto target = co_await bootstrap.openRpcTarget(params.getMethodName(), bound, std::move(props), kj::mv(done));
    if (bound) {
      // NodeBindingDispatcher consumes only the descriptor's pipeline.
      context.initResults().initAs<rpc::JsRpcTarget::CallResults>()
          .setCallPipeline(target.castAs<rpc::JsRpcTarget>());
      co_return;
    }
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
      BindingPreparationOwner* bindingOwner,
      std::function<v1::rpc::PeerControl::Client()> createPeerControl = {})
      : owner(owner), factory(factory), mailbox(std::move(mailbox)), memory(std::move(memory)),
        bindingOwner(bindingOwner), createPeerControl(std::move(createPeerControl)) {}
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
  kj::Promise<void> socketEvent(SocketEventContext context) override {
    KJ_REQUIRE(bindingOwner != nullptr && context.getParams().hasTransport(), "socket event requires both owners");
    auto selected = mailbox->take(context.getParams().getTicket());
    KJ_REQUIRE(selected != nullptr && selected->socketFrame.has_value() && !selected->binding && !selected->http &&
        selected->grantReturn.has_value() && selected->grantReturn->isWaiting(), "missing or cancelled socket event");
    ControlIngressAttemptOpener opener(context.getParams().getTransport(), selected, factory, memory, false);
    auto decision = co_await bindingOwner->prepareSocket(*selected->socketFrame, opener);
    auto result = context.getResults();
    result.setOpened(decision.opened);
    result.setTerminalCode(decision.terminalCode.c_str());
    if (decision.opened) {
      KJ_REQUIRE(decision.delivery.get() != nullptr, "socket grant has no completion");
      result.setDelivery(kj::mv(decision.delivery));
    }
  }
  kj::Promise<void> binding(BindingContext context) override {
    KJ_REQUIRE(bindingOwner != nullptr && context.getParams().hasTransport(), "Binding preparation requires its owners");
    auto selected = mailbox->take(context.getParams().getTicket());
    KJ_REQUIRE(selected != nullptr && selected->binding.has_value() && selected->grantReturn.has_value() && selected->grantReturn->isWaiting(),
        "Binding preparation cancelled or missing metadata");
    auto transport = context.getParams().getTransport();
    auto opener = std::make_shared<ControlIngressAttemptOpener>(kj::cp(transport), selected, factory, memory,
        createPeerControl != nullptr && !selected->bindingHasProps);
    auto memoryFailure = std::make_shared<std::optional<BindingMemoryRefused>>();
    auto propsTransport = std::make_shared<v1::rpc::IngressExecutionTransport::Client>(kj::mv(transport));
    auto props = [propsTransport = std::move(propsTransport), memory = memory, memoryFailure]()
        -> kj::Promise<BindingPreparationOwner::Props> {
      auto response = co_await propsTransport->fallbackPropsRequest().send();
      try { co_return copyBindingProps(response.getProps(), memory); }
      catch (const BindingMemoryRefused& error) {
        *memoryFailure = error;
        kj::throwFatalException(error.rpcError());
      }
    };
    v1::rpc::EventDispatcher::Client dispatcher = nullptr;
    try { dispatcher = co_await bindingOwner->prepareBinding(selected, std::move(opener), std::move(props)); }
    catch (const kj::Exception&) { if (!*memoryFailure) throw; }
    if (*memoryFailure) {
      if (selected->bindingRpc) kj::throwFatalException(memoryFailure->value().rpcError());
      dispatcher = kj::heap<BindingMemoryRefusalDispatcher>(factory, memoryFailure->value());
    }
    context.getResults().setDispatcher(kj::mv(dispatcher));
  }
  kj::Promise<void> peerControl(PeerControlContext context) override {
    KJ_REQUIRE(createPeerControl != nullptr, "peer control is not enabled on this ingress gateway");
    context.getResults().setPeer(createPeerControl());
    return kj::READY_NOW;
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
      ControlIngressAttemptOpener opener(context.getParams().getTransport(), selected, factory, memory,
          createPeerControl != nullptr);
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
  std::function<v1::rpc::PeerControl::Client()> createPeerControl;
};

class AcceptingIngressWebSocket final: public std::enable_shared_from_this<AcceptingIngressWebSocket> {
  using Control = v1::rpc::IngressExecutionControl;
  using Reports = WebSocketPolicyReports;
  friend class SocketCommands<AcceptingIngressWebSocket>;
  void commit(uint64_t token, WebSocketHandoffWatermark position,
      Control::AcceptingWebSocket::CommitHandoffResults::Builder results) {
    if (!transport || !adopted || retiring) return;
    auto reads = transport->commitHandoff(token, position, OrdinaryWebSocketTransport::Retire::WORKER);
    if (!reads) return;
    adopted->pendingClient = std::move(reads->fromClient);
    retiring = std::move(reads->fromWorker);
    results.setOwner(createOwner(adopted));
    results.setCommitted(true);
  }
public:
  AcceptingIngressWebSocket(Control::Client control, std::shared_ptr<Reports> reports, kj::Timer& timer,
      kj::TaskSet& background, std::shared_ptr<NativeExecutionByteBudget> memory,
      AcceptingWebSocketReports* socketReports, CreateManagedOwner createOwner)
      : control(kj::mv(control)), reports(std::move(reports)), timer(timer), background(background),
        memory(std::move(memory)), socketReports(socketReports), createOwner(std::move(createOwner)) {}

  void decline() {
    // The reservation belongs to CONTROL. Do not wait for the HTTP body or
    // end the request lease when only the upgrade decision is final.
    background.add(control.declineWebSocketRequest().send().ignoreResult());
  }

  kj::Promise<void> run(kj::HttpService::Response& response, kj::HttpHeaders headers, kj::Own<kj::WebSocket> worker,
      const std::function<void(int64_t)>& completed) {
    auto publicHeaders = headers.cloneShallow();
    publicHeaders.clear();
    auto open = control.openWebSocketRequest();
    open.setOwner(kj::heap<SocketCommands<AcceptingIngressWebSocket>>(weak_from_this()));
    std::optional<std::string_view> handoffNonce;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (strcasecmp(name.cStr(), MANAGED_WEBSOCKET_HEADER) == 0) {
        auto marker = std::string_view(value.begin(), value.size());
        if (!handoffNonce && marker.starts_with(WEBSOCKET_HANDOFF_PREFIX)) {
          handoffNonce = marker.substr(WEBSOCKET_HANDOFF_PREFIX.size());
        } else {
          handoffNonce = std::string_view{};
        }
        return;
      }
      if (strcasecmp(name.cStr(), "sec-websocket-protocol") == 0) open.setProtocol(value);
      publicHeaders.addPtrPtr(name, value);
    });
    if (handoffNonce && validWebSocketHandoffNonce(*handoffNonce)) {
      open.setHandoffNonce(kj::str(kj::arrayPtr(handoffNonce->data(), handoffNonce->size())));
    }
    const auto opened = co_await open.send();
    auto invocation = std::string(opened.getInvocationId().cStr());
    KJ_REQUIRE(!invocation.empty(), "accepting WebSocket commit has no invocation");
    kj::Own<kj::WebSocket> client;
    kj::Maybe<kj::Promise<void>> released;
    KJ_DEFER(if (adopted) { adopted->detach(); adopted.reset(); });
    KJ_DEFER(if (!settledOrdinary) settle(); retiring.reset());
    bool observing = opened.getExecution() && socketReports != nullptr;
    if (observing) socketReports->open(invocation, reports);
    KJ_DEFER(if (observing) socketReports->close(invocation));
    client = response.acceptWebSocket(publicHeaders);
    if (completed) completed((timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
    const bool execution = opened.getExecution();
    kj::Maybe<kj::Promise<void>> peerPump;
    auto& gateway = *client;
    if (opened.getHandoffAllowed() && createOwner) {
      KJ_REQUIRE(handoffNonce.has_value() && validWebSocketHandoffNonce(*handoffNonce));
      adopted = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
      adopted->socket = kj::mv(client);
      if (opened.getWaitForPeerPump()) {
        auto started = kj::newPromiseAndFulfiller<void>();
        adopted->peerPump = kj::mv(started.fulfiller);
        peerPump = kj::mv(started.promise);
      }
      auto lifetime = kj::newPromiseAndFulfiller<void>();
      adopted->released = kj::mv(lifetime.fulfiller);
      released = kj::mv(lifetime.promise);
    }
    transport = std::make_unique<OrdinaryWebSocketTransport>(timer, gateway, *worker, execution, !execution,
        OrdinaryWebSocketTransport::Hooks{.message = [this](WebSocketFrameObservation event) { publish(event); },
          .lookupLimit = [this]() -> kj::Promise<std::string> {
            const auto reply = co_await control.webSocketLimitRequest().send();
            co_return reply.getCode().cStr();
          },
          .propagateAbruptClose = true, .receiveBudget = memory, .budgetWorkerReceive = true,
          .preserveHandoffReads = adopted != nullptr});
    startup.notify();
    if (workerSettled) transport->innerSettled(workerFailed);
    if (closeCause) transport->goAway(*closeCause);
    co_await transport->run();
    if (!retiring) {
      const auto& state = transport->state();
      if (state.innerClosed && state.outerClosed && !state.closeGraceExpired && !workerSettled) {
        // Publish the actual close before waiting. Completing socketWork
        // cancels the backend HTTP request. On ingress that also cancels
        // the peer relay while it is settling the native close handler.
        // Bound the wait on both legs, even if the peer never returns.
        settle();
        auto done = kj::newPromiseAndFulfiller<void>();
        settlement = kj::mv(done.fulfiller);
        co_await kj::mv(done.promise).exclusiveJoin(
            timer.afterDelay(OrdinaryWebSocketTransport::CLOSE_GRACE_MS * kj::MILLISECONDS));
        if (!workerSettled) {
          reports->workerEnded(Reports::WorkerEnd::TIMED_OUT);
          notify();
        }
      }
      co_return;
    }
    // The client commits before the peer Binding. Sending the private close
    // proof here too early can close that Binding while it is still paused.
    // Pump startup proves both commits, owner loss also releases this wait.
    KJ_IF_SOME(started, peerPump) {
      co_await kj::mv(started).exclusiveJoin(timer.afterDelay(WEBSOCKET_HANDOFF_OFFER_LIFETIME));
    }
    // The old bridge can now release its invocation. Finish its pending
    // read instead of starting another receive on the same Worker leg.
    auto proof = kj::str(WEBSOCKET_HANDOFF_PREFIX.data(), kj::arrayPtr(handoffNonce->data(), handoffNonce->size()));
    try {
      co_await timer.timeoutAfter(2 * kj::SECONDS, kj::joinPromisesFailFast(kj::arr(
          worker->close(1000, proof), retiring->wait(*worker))));
    } catch (const kj::Exception&) {}
    if (observing) {
      socketReports->close(invocation);
      observing = false;
    }
    // Exercise the same lifetime edges as the original CONTROL exchange.
    // A retired bridge must have no authority over the adopted socket.
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      auto gate = std::filesystem::path(test) / "hold-retired-socket-relay";
      std::error_code error;
      if (std::filesystem::exists(gate, error)) {
        std::cout << "[websocket-test] retired ordinary relay held" << std::endl;
        co_await timer.timeoutAfter(10 * kj::SECONDS, waitForSocketTestGate(timer, gate))
            .catch_([](kj::Exception&&) {});
      }
    }
    settle();
    retiring.reset();
    worker = nullptr;
    auto lifetime = kj::mv(KJ_ASSERT_NONNULL(released));
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      auto gate = std::filesystem::path(test) / "cancel-committed-local-exchange";
      std::error_code error;
      if (std::filesystem::exists(gate, error)) {
        std::cout << "[websocket-test] committed exchange awaiting cancellation" << std::endl;
        auto cancel = timer.timeoutAfter(45 * kj::SECONDS, waitForSocketTestGate(timer, gate)).then([] {
          kj::throwRecoverableException(KJ_EXCEPTION(DISCONNECTED, "test canceled the committed exchange"));
        });
        co_return co_await lifetime.exclusiveJoin(kj::mv(cancel));
      }
    }
    co_await kj::mv(lifetime);
  }

  void settled(const kj::Exception* error) {
    const bool failed = error != nullptr;
    if (transport || adopted || settledOrdinary) {
      using End = Reports::WorkerEnd;
      reports->workerEnded(!error ? End::COMPLETED :
          error->getType() == kj::Exception::Type::DISCONNECTED ? End::DISCONNECTED : End::FAILED);
      notify();
    }
    workerSettled = true;
    workerFailed = failed;
    if (transport) transport->innerSettled(failed);
    if (settlement.get() && settlement->isWaiting()) settlement->fulfill();
  }

private:
  void goAway(std::string cause) {
    if (closeCause) return;
    closeCause = std::move(cause);
    if (transport) transport->goAway(*closeCause);
  }
  void publish(WebSocketFrameObservation frame) {
    if (!reportFailed && reports->publish(frame)) notify();
  }
  void notify() {
    if (sending || reportFailed) return;
    sending = true;
    background.add(flush().attach(shared_from_this()));
  }
  kj::Promise<void> flush() {
    KJ_DEFER(sending = false);
    try {
      auto snapshot = reports->acceptingSnapshot();
      for (;;) {
        const auto workerEnd = reports->workerEnd();
        auto request = control.webSocketProgressRequest();
        request.setThrough(snapshot.latest.sequence);
        request.setObservedAtNanos((snapshot.latest.observedAt - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
        request.setClosed(snapshot.closed);
        co_await request.send();
        const auto latest = reports->acceptingSnapshot();
        if (latest.latest.sequence == snapshot.latest.sequence && latest.closed == snapshot.closed &&
            reports->workerEnd() == workerEnd) co_return;
        snapshot = latest;
      }
    } catch (const kj::Exception&) {
      reportFailed = true;
      goAway("owner-expired");
    }
  }
  template <size_t N>
  static void copyField(std::array<char, N>& into, const std::string& value) {
    std::copy_n(value.begin(), std::min(value.size(), N - 1), into.begin());
  }
  void settle() {
    settledOrdinary = true;
    startup.notify();
    Reports::Terminal terminal{timer.now(), true};
    if (transport) {
      const auto& state = transport->state();
      terminal.abandoned = !state.outerClosed && (state.outerBroken || state.cause == "ingress-lost");
      terminal.code = transport->closeCode();
      terminal.toWorker = state.toWorker;
      terminal.toClient = state.toClient;
      copyField(terminal.cause, state.cause);
      copyField(terminal.direction, state.direction);
      copyField(terminal.reason, transport->closeReason());
      transport.reset();
    }
    if (retiring) {
      terminal.abandoned = false;
      terminal.code = 1000;
      copyField(terminal.cause, "handoff");
    }
    if (reports->close(terminal)) notify();
  }

  Control::Client control;
  std::shared_ptr<Reports> reports;
  kj::Timer& timer;
  kj::TaskSet& background;
  std::unique_ptr<OrdinaryWebSocketTransport> transport;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  AcceptingWebSocketReports* socketReports;
  CreateManagedOwner createOwner;
  std::shared_ptr<ManagedSocketWriteOwner::Endpoint> adopted;
  std::unique_ptr<WebSocketReadSlot> retiring;
  WebSocketHandoffProgress startup;
  kj::Own<kj::PromiseFulfiller<void>> settlement;
  bool settledOrdinary = false;
  std::optional<std::string> closeCause;
  bool sending = false, reportFailed = false, workerSettled = false, workerFailed = false;
};

HttpRelayHooks acceptingIngressHooks(IngressExecutionHttp& policy, const OpenEvent& opened,
    const std::shared_ptr<WebSocketPolicyReports>& reports, const kj::HttpHeaders& requestHeaders,
    kj::HttpService::Response& response, kj::Timer& timer, kj::TaskSet& background,
    const std::shared_ptr<NativeExecutionByteBudget>& memory, AcceptingWebSocketReports* socketReports,
    CreateManagedOwner createOwner) {
  auto hooks = policy.hooks();
  if (requestHeaders.isWebSocket()) {
    KJ_REQUIRE(reports != nullptr, "native preparation has no WebSocket observation window");
    auto socket = std::make_shared<AcceptingIngressWebSocket>(policy.socketControl(), reports, timer, background,
        memory, socketReports, std::move(createOwner));
    hooks.headers = [socket](unsigned int) { socket->decline(); };
    hooks.webSocket = [socket, &response, completed = opened.responseCompleted](kj::HttpHeaders headers,
        kj::Own<kj::WebSocket> worker) {
      return socket->run(response, kj::mv(headers), kj::mv(worker), completed);
    };
    hooks.webSocketSettled = [socket](const kj::Exception* error) { socket->settled(error); };
  }
  return hooks;
}

class ForwardingService final: public kj::HttpService, public kj::HttpServerCallbacks, public kj::HttpServerErrorHandler {
public:
  ForwardingService(v1::rpc::SelectedIngress::Client gateway, capnp::HttpOverCapnpFactory& factory,
      const IngressRoutingPublication* routing, std::shared_ptr<SelectedIngressMailbox> mailbox,
      std::shared_ptr<InvocationSocketBudget> sockets, std::shared_ptr<NativeExecutionByteBudget> memory,
      const std::atomic<bool>& draining, std::atomic<uint64_t>& refusals, std::optional<kj::HttpHeaderId> loopHeader, unsigned loop,
      bool preparesNative, NativeExecutionOwner& native, kj::Timer& timer, kj::TaskSet& background,
      const kj::HttpHeaderTable& errorHeaders, PeerSessionPool* peerSessions,
      std::atomic<uint64_t>* peerSent, std::atomic<uint64_t>* peerReceived,
      AcceptingWebSocketReports& socketReports, AssetLayer* assets, kj::ForkedPromise<void> assetCutoff,
      const catalog::ResidentAssets* residentAssets)
      : gateway(kj::mv(gateway)), factory(factory), mailbox(std::move(mailbox)),
        sockets(std::move(sockets)), memory(std::move(memory)),
        owner(factory.capnpToKj(this->gateway.controlRequest().send().getHttp())),
        draining(draining), refusals(refusals), loopHeader(loopHeader), loopId(kj::str(loop)),
        preparesNative(preparesNative), native(native), timer(timer), background(background),
        errorHeaders(errorHeaders), peerSessions(peerSessions), peerSent(peerSent), peerReceived(peerReceived),
        socketReports(socketReports), assets(assets), assetCutoff(kj::mv(assetCutoff)), residentAssets(residentAssets) {
    if (routing) reader.emplace(*routing);
  }

  bool shouldClose() override { return draining.load(std::memory_order_acquire); }
  kj::Promise<void> handleApplicationError(kj::Exception error,
      kj::Maybe<kj::HttpService::Response&> response) override {
    KJ_IF_SOME(out, response) {
      KJ_LOG(ERROR, "Coworkerd execution failed", error.getDescription());
      return out.sendError(500, "Coworkerd execution failed", errorHeaders);
    }
    return kj::mv(error);
  }

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    // Only the affinity fixtures annotate HTTP and upgrade responses.
    LoopResponse traced(response, loopHeader, loopId);
    if (std::string_view(url.cStr(), url.size()).starts_with("/__coworkerd/")) {
      auto credit = mailbox->reserveControlHeaders(url, headers);
      if (!credit.isAcquired())
        co_return co_await traced.sendError(503, "Service Unavailable", errorHeaders);
      co_return co_await owner->request(method, url, headers, body, traced);
    }
    IngressWait wait(sockets);
    const bool descriptors = wait.overBudget();
    auto policyMemory = preparesNative && !descriptors ? IngressExecutionHttp::tryReserve(memory) : nullptr;
    auto receiver = preparesNative && policyMemory != nullptr && !descriptors ? ExecutionGrantHandoff::reserve(memory)
                                                 : std::optional<ExecutionGrantHandoff::Receiver>{};
    auto selected = descriptors || (preparesNative && (!receiver || policyMemory == nullptr)) ? nullptr
        : captureIngressRequest(reader ? &*reader : nullptr, memory, method, url, headers,
            receiver ? std::optional{receiver->sender()} : std::nullopt, std::move(wait));
    auto refuse = [&](bool descriptors) -> kj::Promise<void> {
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
    };
    if (!selected) {
      wait.finish();
      co_return co_await refuse(descriptors);
    }
    auto& controlWait = selected->http->wait;
    std::optional<catalog::ResidentAssets::Selection> resident;
    std::string path;
    if (residentAssets && !draining.load(std::memory_order_acquire)) {
      std::string authority = "localhost";
      KJ_IF_SOME(value, headers.get(kj::HttpHeaderId::HOST)) { authority = value.cStr(); }
      path = requestPath(url);
      resident = residentAssets->select(catalog::runtimeHostname(std::move(authority)), path,
          (timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS);
      // A Worker route needs full CONTROL preparation. Leave its counters
      // and its selection untouched until then.
      if (resident && !resident->reader->answers(*resident->version, path,
          AssetLayer::requestHeader(headers, "sec-fetch-mode") == "navigate")) resident.reset();
    }
    if (assets != nullptr && (selected->mayServeAssets || resident) && controlWait.startAsset()) {
      const auto deadline = assets->deadline();
      auto layer = assets->withReader(resident ? resident->reader.get() : nullptr);
      auto result = co_await layer.serve(resident ? *resident->version : *selected->selection.version,
          AssetLayer::Source::INGRESS, method, resident ? path : selected->path, headers, traced, deadline)
          .then([](bool served) { return std::optional(served); })
          .exclusiveJoin(assetCutoff.addBranch().then([] { return std::optional<bool>(); }));
      if (!result) {
        sockets->countIngressAssetCut();
        constexpr auto reason = "request cut at the Server's drain deadline";
        if (traced.hasStarted()) throw KJ_EXCEPTION(DISCONNECTED, reason);
        auto refused = headers.cloneShallow();
        refused.clear();
        refused.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
        const auto message = invocationRefusalBody({503, "RESULT_UNCERTAIN", reason}, 0, reason);
        auto output = traced.send(503, "Service Unavailable", refused, message.size());
        if (method != kj::HttpMethod::HEAD)
          co_await output->write(kj::arrayPtr(message.data(), message.size()).asBytes());
        co_return;
      }
      if (*result) co_return;
      KJ_REQUIRE(!resident, "resident asset route changed after selection");
      controlWait.handoffAsset();
      if (controlWait.overBudget()) co_return co_await refuse(true);
      selected->assetRouteDeadline = deadline;
    }
    const auto ticket = mailbox->put(selected);
    KJ_DEFER(mailbox->cancel(ticket));
    if (preparesNative) {
      auto attempt = std::make_shared<AcceptingIngressAttempt>(selected, native, factory, timer,
          background, memory, std::move(policyMemory), BindingPreparationOwner::Props{}, peerSessions, peerSent,
          peerReceived, nullptr, &socketReports);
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
        co_return co_await attempt->forward(method, url, headers, body, traced, socketOwnerFor(*selected));
      }
      KJ_REQUIRE(!attempt->hasAccepted(), "prepared result discarded an accepted execution");
      if (reply.getResult() == Result::COMPATIBILITY || reply.getResult() == Result::PREPARED_HTTP) {
        KJ_REQUIRE(reply.hasHttp() && !reply.hasControl() && !receiver->take(), "invalid HTTP preparation");
        receiver.reset(); attempt.reset();
        CompatibilityResponse compatibility(traced, memory);
        auto service = factory.capnpToKj(reply.getHttp());
        co_return co_await service->request(method, url, headers, body, compatibility);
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
      auto hooks = acceptingIngressHooks(*policy, opened, selected->socketReports, headers, traced, timer, background,
          memory, &socketReports, socketOwnerFor(*selected));
      // The enclosing scope releases the request at response completion or
      // cancellation; backend lease/budget exports can outlive that response.
      co_return co_await relayExecutionHttp(background, kj::mv(service), std::move(opened), lease, timer,
          method, kj::str("http://", selected->host.c_str(), url), headers.clone(), body, traced, std::move(hooks));
    }
    auto take = gateway.takeRequest();
    take.setTicket(ticket);
    CompatibilityResponse compatibility(traced, memory);
    auto service = factory.capnpToKj(take.send().getHttp());
    co_await service->request(method, url, headers, body, compatibility);
  }

  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& headers, kj::AsyncIoStream& connection,
      ConnectResponse& response, kj::HttpConnectSettings settings) override {
    auto credit = mailbox->reserveControlHeaders(host, headers);
    if (!credit.isAcquired()) {
      response.reject(503, "Service Unavailable", kj::HttpHeaders(errorHeaders), uint64_t(0));
      co_return;
    }
    co_await owner->connect(host, headers, connection, response, settings);
  }

private:
  // Both prepared local placement and direct execution can retire the Worker
  // bridge. The public socket stays on this accepting loop in either case.
  CreateManagedOwner socketOwnerFor(const SelectedIngressRequest& selected) {
    if (!selected.socketReports) return {};
    return [this, attempts = selected.attempts](auto endpoint) {
      return newBindingSocketOwner(attempts->socketOutput(), std::move(endpoint),
          {kj::cp(gateway), mailbox, errorHeaders}, memory, native, factory, timer, background);
    };
  }

  class LoopResponse final: public Response {
  public:
    LoopResponse(Response& downstream, std::optional<kj::HttpHeaderId> header, kj::StringPtr loop)
        : downstream(downstream), header(header), loop(loop) {}

    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> size) override {
      started = true;
      if (!header) return downstream.send(status, text, headers, size);
      auto tagged = headers.cloneShallow();
      tagged.setPtr(*header, loop);
      return downstream.send(status, text, tagged, size);
    }

    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      started = true;
      if (!header) return downstream.acceptWebSocket(headers);
      auto tagged = headers.cloneShallow();
      tagged.setPtr(*header, loop);
      return downstream.acceptWebSocket(tagged);
    }

    bool hasStarted() const { return started; }

  private:
    Response& downstream;
    std::optional<kj::HttpHeaderId> header;
    kj::StringPtr loop;
    bool started = false;
  };

  // Compatibility RPC pumps the network socket from this loop to CONTROL.
  // Budget the decoder even when forwarding diagnostics are disabled.
  class CompatibilityResponse final: public Response {
  public:
    CompatibilityResponse(Response& downstream, const std::shared_ptr<NativeExecutionByteBudget>& memory)
        : downstream(downstream), memory(memory) {}

    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> size) override {
      return downstream.send(status, text, headers, size);
    }

    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      auto socket = downstream.acceptWebSocket(headers);
      if (memory) {
        KJ_REQUIRE(socket->setReceiveAllocator(webSocketReceiveAllocator(memory)),
            "compatibility socket lacks a budgeted decoder");
      }
      return socket;
    }

  private:
    Response& downstream;
    const std::shared_ptr<NativeExecutionByteBudget>& memory;
  };

  v1::rpc::SelectedIngress::Client gateway;
  capnp::HttpOverCapnpFactory& factory;
  std::optional<IngressRoutingPublication::Reader> reader;
  std::shared_ptr<SelectedIngressMailbox> mailbox;
  std::shared_ptr<InvocationSocketBudget> sockets;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  kj::Own<kj::HttpService> owner;
  const std::atomic<bool>& draining;
  std::atomic<uint64_t>& refusals;
  std::optional<kj::HttpHeaderId> loopHeader;
  kj::String loopId;
  const bool preparesNative;
  NativeExecutionOwner& native;
  kj::Timer& timer;
  kj::TaskSet& background;
  const kj::HttpHeaderTable& errorHeaders;
  PeerSessionPool* peerSessions = nullptr;
  std::atomic<uint64_t>* peerSent = nullptr;
  std::atomic<uint64_t>* peerReceived = nullptr;
  AcceptingWebSocketReports& socketReports;
  AssetLayer* assets;
  kj::ForkedPromise<void> assetCutoff;
  const catalog::ResidentAssets* residentAssets;
};

struct LoopPeerRuntime {
  v1::rpc::PeerControl::Client peerControl;
  std::shared_ptr<const kj::HttpHeaderTable> headerTable;
  capnp::HttpOverCapnpFactory& factory;
  NativeExecutionOwner& native;
  PeerSessionPool& peerSessions;
  std::shared_ptr<InvocationSocketBudget> sockets;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  std::shared_ptr<PeerInboundSessionBudget> inboundBudget;
  std::shared_ptr<PeerPurposeRouter> purposeRouter;
  std::shared_ptr<PeerInvocationMailbox> peerInvocationMailbox;
  std::shared_ptr<SelectedIngressMailbox> peerObjectMailbox;
  PeerCallerLeaseSource* peerCallerLeases = nullptr;
  std::shared_ptr<BindingFrameRoute> frameRoute;
  kj::Timer& timer;
  kj::TaskSet& background;
  kj::HttpServer& peerHttpServer;
  std::atomic<uint64_t>& peerSent;
  std::atomic<uint64_t>& peerReceived;
  std::atomic<uint64_t>& peerIngressRefusals;
  std::atomic<uint64_t>& peerBindingRefusals;
};

kj::Promise<void> servePeerConnection(LoopPeerRuntime& runtime, kj::Own<kj::AsyncIoStream> stream) {
  auto socketCredit = std::make_unique<InvocationSocketCredit>(runtime.sockets, InvocationSocket::PEER_INBOUND);
  // Reserve a pending handshake slot at TCP accept so slow or stalled pre-auth
  // connections are bounded before any HTTP headers are parsed. Plain HTTP
  // requests release this slot immediately once their method is parsed.
  auto pendingSlot = runtime.inboundBudget->tryAcquirePending();
  if (!pendingSlot) co_return;
  kj::Maybe<kj::HttpServer::SuspendedRequest> handoffSuspended;
  kj::OwnFd handoffFd;
  std::shared_ptr<PeerSocketInbox> handoffInbox;
  std::unique_ptr<PeerInboundSessionBudget::Slot> handoffSlot;

  auto serviceFactory = [&](kj::HttpServer::SuspendableRequest& req)
      -> kj::Maybe<kj::Own<kj::HttpService>> {
    if (!req.method.is<kj::HttpConnectMethod>()) {
      pendingSlot.reset();
      return runtime.factory.capnpToKj(runtime.peerControl.managementHttpRequest().send().getHttp());
    }
    if (req.url != "coworkerd-peer") {
      pendingSlot.reset();
      return kj::heap<RejectConnectService>(*runtime.headerTable, 400, "Bad Request");
    }
    auto slot = std::move(pendingSlot);
    if (!slot) {
      slot = runtime.inboundBudget->tryAcquirePending();
      if (!slot) {
        return kj::heap<RejectConnectService>(*runtime.headerTable, 503, "Service Unavailable");
      }
    }
    const auto purpose = peerHeader(req.headers, PEER_PURPOSE_HEADER);
    if (auto ownerInbox = runtime.purposeRouter ? runtime.purposeRouter->ownerFor(purpose) : nullptr) {
      KJ_IF_SOME(rawFd, stream->getFd()) {
        int dupFd = -1;
        KJ_SYSCALL(dupFd = fcntl(rawFd, F_DUPFD_CLOEXEC, 0));
        handoffFd = kj::OwnFd(dupFd);
        handoffInbox = std::move(ownerInbox);
        handoffSlot = std::move(slot);
        handoffSuspended = req.suspend();
        return kj::none;
      }
    } else if (peerPurposeNeedsOwner(purpose)) {
      // The slot goes back now, the socket's place when the connection ends.
      return kj::heap<RejectConnectService>(*runtime.headerTable, 503, "Service Unavailable");
    }
    return kj::heap<LoopPeerConnectService>(
        runtime.peerControl, *runtime.headerTable, runtime.factory, runtime.native,
        runtime.peerInvocationMailbox, runtime.peerObjectMailbox, runtime.peerCallerLeases, runtime.frameRoute, runtime.memory, runtime.timer, runtime.background,
        runtime.peerSessions.livenessClock(), runtime.peerSessions.messageCounts(),
        runtime.peerSent, runtime.peerReceived,
        runtime.peerIngressRefusals, runtime.peerBindingRefusals, std::move(slot));
  };

  co_await runtime.peerHttpServer.listenHttpCleanDrain(*stream, kj::mv(serviceFactory));
  KJ_IF_SOME(suspended, handoffSuspended) {
    // Destroy `stream` BEFORE pushing `handoffFd` so this loop deregisters and
    // closes its descriptor before the destination loop adds `handoffFd` to its
    // own epoll/kqueue event port.
    stream = nullptr;
    if (handoffInbox && handoffFd.get() >= 0) {
      handoffInbox->push(PeerHandoffSocket{
          kj::mv(handoffFd),
          std::move(socketCredit),
          std::move(handoffSlot),
          runtime.headerTable,
          kj::mv(suspended),
      });
    }
  }
}

kj::Promise<void> acceptPeerConnections(
    kj::ConnectionReceiver& listener, kj::Timer& timer, LoopPeerRuntime& runtime, kj::TaskSet& tasks) {
  for (;;) {
    kj::Own<kj::AsyncIoStream> stream;
    for (;;) {
      try {
        stream = co_await listener.accept();
        break;
      } catch (const kj::Exception& error) {
        if (!descriptorLimitError(error)) throw;
      }
      co_await timer.afterDelay(25 * kj::MILLISECONDS);
    }
    tasks.add(servePeerConnection(runtime, kj::mv(stream)).catch_([](kj::Exception&&) {}));
  }
}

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

v1::rpc::ManagedSocketOutput::Client newBindingSocketOwner(std::shared_ptr<ManagedSocketWriteSlot> slot,
    std::weak_ptr<ManagedSocketWriteOwner::Endpoint> endpoint, BindingFrameRoute route,
    std::shared_ptr<NativeExecutionByteBudget> memory, NativeExecutionOwner& native,
    capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background) {
  return kj::heap<BindingSocketOwner>(std::move(slot), std::move(endpoint), kj::mv(route),
      std::move(memory), native, factory, timer, background);
}

kj::Promise<DurableSocketResult> openManagedWebSocketFrame(v1::rpc::SelectedIngress::Client gateway,
    std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
    NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
    kj::Timer& timer, kj::TaskSet& background, std::string id, ParkedWebSocket::Owner owner,
    ManagedSocketInput::Frame input) {
  // Reserve before publishing. Only fixed metadata and the socket id cross
  // the mailbox. The frame and its byte credit remain here during admission.
  using Action = ManagedSocketInput::Action;
  KJ_REQUIRE((input.action == Action::FORWARD || input.action == Action::WAKE) &&
      input.position != 0 && input.delivery.has_value(), "socket input has no pending delivery");
  if (id.empty() || id.size() > 65536) co_return DurableSocketResult{};
  auto upload = kj::mv(input.delivery->upload);
  ManagedWebSocketDelivery frame{std::move(id), owner, input.position, upload->metadata(),
      input.action == Action::WAKE, input.delivery->refusal};
  auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::BINDING,
      4096 + frame.id.size());
  auto receiver = ExecutionGrantHandoff::reserve(memory);
  auto reservation = IngressExecutionHttp::tryReserve(memory);
  if (!credit->isAcquired() || !receiver || !reservation) co_return DurableSocketResult{};
  auto selected = std::make_shared<SelectedIngressRequest>();
  selected->memory = std::move(credit);
  selected->socketFrame = std::move(frame);
  selected->grantReturn = receiver->sender();
  auto attempt = std::make_shared<AcceptingIngressAttempt>(selected, native, factory, timer, background,
      memory, std::move(reservation));
  KJ_DEFER(attempt->releaseRequest());
  const auto ticket = mailbox->put(selected);
  KJ_DEFER(mailbox->cancel(ticket));
  auto request = gateway.socketEventRequest();
  request.setTicket(ticket);
  request.setTransport(kj::heap<AcceptingIngressTransport>(attempt));
  auto reply = co_await request.send();
  KJ_REQUIRE(reply.getOpened() == attempt->hasAccepted(), "inconsistent managed socket grant");
  if (!reply.getOpened()) {
    auto code = reply.getTerminalCode();
    co_return managedSocketRefusal(std::string_view(code.begin(), code.size()));
  }
  v1::rpc::EventDispatcher::Client dispatcher(kj::heap<BindingHttpDispatcher>(attempt, factory));
  auto http = dispatcher.getHttpServiceRequest().send();
  auto outcome = co_await deliverManagedWebSocketFrame(http.getHttp(), factory, headers, kj::mv(upload));
  auto finish = reply.getDelivery().finishRequest();
  finish.setDelivered(outcome.delivered);
  finish.setTerminalCode(outcome.terminalCode.c_str());
  co_await finish.send();
  co_return outcome;
}

v1::rpc::ThreadedBootstrap::Client newLoopBindingBootstrap(v1::rpc::SelectedIngress::Client gateway,
    std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
    NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background,
    AcceptingWebSocketReports* socketReports, AssetLayer* assets) {
  return kj::heap<LoopBindingBootstrap>(kj::mv(gateway), std::move(mailbox), std::move(memory),
      native, factory, timer, background, nullptr, nullptr, nullptr, nullptr, socketReports, nullptr, assets);
}

std::unique_ptr<IngressAttemptOpener> newControlIngressAttemptOpener(
    v1::rpc::IngressExecutionTransport::Client transport,
    std::shared_ptr<const SelectedIngressRequest> selected, capnp::HttpOverCapnpFactory& factory,
    std::shared_ptr<NativeExecutionByteBudget> memory, bool ownsCallerLease) {
  return std::make_unique<ControlIngressAttemptOpener>(kj::mv(transport), std::move(selected), factory,
      std::move(memory), false, ownsCallerLease);
}

v1::rpc::SelectedIngress::Client newSelectedIngressGateway(SelectedIngressOwner& gateway,
    capnp::HttpOverCapnpFactory& factory, std::shared_ptr<SelectedIngressMailbox> mailbox,
    std::shared_ptr<NativeExecutionByteBudget> memory, BindingPreparationOwner* bindingOwner,
    std::function<v1::rpc::PeerControl::Client()> createPeerControl) {
  return kj::heap<SelectedGateway>(gateway, factory, std::move(mailbox), std::move(memory),
      bindingOwner, std::move(createPeerControl));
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

#ifdef __linux__
kj::Maybe<kj::OwnFd> tryReserveListenerPort(uint16_t port) {
  KJ_REQUIRE(port != 0, "a TCP listener reservation needs an assigned port");
  auto socket = KJ_SYSCALL_FD(::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  const auto name = kj::str("coworkerd-listen-", port);
  std::memcpy(address.sun_path + 1, name.begin(), name.size());
  const auto length = offsetof(sockaddr_un, sun_path) + 1 + name.size();
  if (::bind(socket, reinterpret_cast<const sockaddr*>(&address), length) != 0) {
    const int error = errno;
    if (error == EADDRINUSE) return kj::none;
    KJ_FAIL_SYSCALL("bind TCP listen port reservation", error, port);
  }
  return socket;
}
#endif

NodeListenPlan::NodeListenPlan(kj::AsyncIoContext& io, const std::string& ingressAddress,
    const std::string& peerAddress) {
  auto& network = io.provider->getNetwork();
  auto ingress = network.parseAddress(ingressAddress.c_str()).wait(io.waitScope);
  ingressAddresses = ingress->getUnixListenAddresses();
  KJ_REQUIRE(ingressAddresses.size() > 0, "no ingress listener addresses", ingressAddress.c_str());
  if (!peerAddress.empty()) {
    auto peer = network.parseAddress(peerAddress.c_str()).wait(io.waitScope);
    peerAddresses = peer->getUnixListenAddresses();
    KJ_REQUIRE(peerAddresses.size() > 0, "no peer listener addresses", peerAddress.c_str());
  }
}

void NodeListenPlan::reserveConfiguredPorts() {
#ifdef __linux__
  for (const auto* addresses : {&ingressAddresses, &peerAddresses}) {
    for (const auto& endpoint : *addresses) {
      if (const auto port = ListenerAddress(endpoint).port()) holdPort(reservations, port);
    }
  }
#endif
}

uint64_t NodeListenPlan::extraDescriptors(unsigned forwardingLoops) const {
  uint64_t extra = 0;
  for (const auto* addresses : {&ingressAddresses, &peerAddresses}) {
    if (addresses->size() == 0) continue;
    extra += (addresses->size() - 1) * uint64_t(forwardingLoops);
#ifdef __linux__
    if (ListenerAddress((*addresses)[0]).isTcp()) ++extra;
#endif
  }
  return extra;
}

class ForwardingLoops::Loop {
public:
  struct PeerInit {
    std::vector<kj::OwnFd> peerSockets;
    const MemberDirectoryPublication* memberDirectory = nullptr;
    const PeerAuth* peerAuth = nullptr;
    std::shared_ptr<PeerInboundSessionBudget> inboundBudget;
    std::shared_ptr<PeerPurposeRouter> purposeRouter;
    std::shared_ptr<PeerInvocationMailbox> peerInvocationMailbox;
    std::shared_ptr<SelectedIngressMailbox> peerObjectMailbox;
    std::shared_ptr<PeerCallerLeaseControl::Mailbox> peerCallerLeases;
    ObjectCallerLeaseFactory newObjectCallerLease = nullptr;
    PeerCapabilities advertisedCapabilities = 0;
  };

  Loop(std::vector<kj::OwnFd> listeners, kj::OwnFd channel, unsigned id, ServerConfig::TcpKeepalive keepalive,
      const std::atomic<bool>& draining, std::shared_ptr<InvocationSocketBudget> sockets,
      std::shared_ptr<NativeExecutionByteBudget> memory, const IngressRoutingPublication* routing,
      std::shared_ptr<SelectedIngressMailbox> mailbox, bool preparesNative, unsigned loopCount, bool traceOwnerForTest,
      std::string bindingAddress, std::optional<PeerInit> peerInit, std::optional<ForwardingAssetConfig> assetConfig,
      std::shared_ptr<DurableSocketFrameBudget> socketFrames) {
    auto exit = kj::newPromiseAndCrossThreadFulfiller<void>();
    auto drained = kj::newPromiseAndCrossThreadFulfiller<void>();
    exited = kj::mv(exit.promise);
    drainedConnection = kj::mv(drained.promise);
    auto handoff = std::make_unique<Handoff>(Handoff{
        std::move(listeners), kj::mv(channel), std::move(peerInit), {}, kj::mv(exit.fulfiller), kj::mv(drained.fulfiller)});
    auto ready = handoff->started.get_future();
    thread = std::thread([this, handoff = std::move(handoff), bindingAddress = std::move(bindingAddress),
        id, keepalive, preparesNative, loopCount, traceOwnerForTest, assetConfig, &draining, routing, sockets = std::move(sockets),
        memory = std::move(memory), mailbox = std::move(mailbox), socketFrames = std::move(socketFrames)] {
      ForwardingLogCallback logCallback(diagnostics);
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
            wrapListeners(*io.lowLevelProvider, std::move(handoff->listeners)), keepalive, timer,
            sockets, InvocationSocket::INGRESS);
        auto control = io.lowLevelProvider->wrapSocketFd(kj::mv(handoff->channel));
        capnp::ByteStreamFactory bytes;
        kj::HttpHeaderTable::Builder builder;
        std::optional<kj::HttpHeaderId> loopHeader;
        if (traceOwnerForTest) loopHeader = builder.add("X-Coworkerd-Forwarding-Loop");
        capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
        auto ownedHeaders = std::make_shared<kj::Own<const kj::HttpHeaderTable>>(builder.build());
        std::shared_ptr<const kj::HttpHeaderTable> headers(ownedHeaders, ownedHeaders->get());
        class TaskErrors final: public kj::TaskSet::ErrorHandler {
          void taskFailed(kj::Exception&&) override { KJ_LOG(ERROR, "ingress execution task failed"); }
        } errors;
        kj::TaskSet deletes(errors);
        NativeExecutionOwner native(io.provider->getNetwork(), timer, deletes, id + 1, sockets, memory, loopCount,
            socketFrames);
        capnp::TwoPartyClient client(*control);
        auto selectedGateway = client.bootstrap().castAs<v1::rpc::SelectedIngress>();

        std::unique_ptr<RpcPeerAuthClient> peerAuthClient;
        std::unique_ptr<PeerSessionPool> peerSessions;
        std::unique_ptr<RejectConnectService> peerFallbackService;
        std::unique_ptr<kj::HttpServer> peerHttpServer;
        AcceptingWebSocketReports socketReports;
        kj::TaskSet background(errors);
        std::unique_ptr<PeerCallerLeaseSource> peerCallerLeaseSource;
        std::unique_ptr<LoopPeerRuntime> peerRuntime;
        kj::Own<kj::ConnectionReceiver> peerListener;
        kj::TaskSet peerTasks(errors);
        if (handoff->peerInit.has_value()) {
          auto& init = *handoff->peerInit;
          KJ_REQUIRE(init.memberDirectory != nullptr &&
              init.peerAuth != nullptr && init.inboundBudget != nullptr &&
              init.peerInvocationMailbox != nullptr, "incomplete forwarding peer configuration");
          if (init.peerCallerLeases != nullptr) {
            peerCallerLeaseSource = std::make_unique<PeerCallerLeaseSource>(
                static_cast<uint16_t>(id), std::move(init.peerCallerLeases), timer);
          }
          auto peerControl = selectedGateway.peerControlRequest().send().getPeer();
          peerAuthClient = std::make_unique<RpcPeerAuthClient>(peerControl, *init.peerAuth);
          peerSessions = std::make_unique<PeerSessionPool>(
              io.provider->getNetwork(), timer, *headers, *init.memberDirectory,
              *peerAuthClient, sockets, PEER_PURPOSE_CALLS, init.advertisedCapabilities,
              4, peerSessionMetrics);
          peerFallbackService = std::make_unique<RejectConnectService>(
              *headers, 404, "Cap'n Proto CONNECT required");
          // One table per loop for both HttpServer parsing and HttpOverCapnpFactory
          // so header IDs never mismatch when management HTTP crosses to CONTROL.
          peerHttpServer = std::make_unique<kj::HttpServer>(timer, *headers, *peerFallbackService);
          peerRuntime = std::make_unique<LoopPeerRuntime>(LoopPeerRuntime{
              kj::mv(peerControl), headers, factory, native, *peerSessions,
              sockets, memory, std::move(init.inboundBudget), std::move(init.purposeRouter),
              std::move(init.peerInvocationMailbox), std::move(init.peerObjectMailbox),
              peerCallerLeaseSource.get(),
              std::make_shared<BindingFrameRoute>(BindingFrameRoute{kj::cp(selectedGateway), mailbox, *headers, &socketReports}),
              timer, background, *peerHttpServer,
              peerSent, peerReceived, peerIngressRefusals, peerBindingRefusals});
          peerListener = wrapListeners(*io.lowLevelProvider, std::move(init.peerSockets));
        }

        std::optional<AssetLayer> assets;
        if (assetConfig) assets.emplace(assetConfig->reader, assetConfig->stats, timer, assetConfig->ttlMs, *headers);
        auto* assetLayer = assets ? &*assets : nullptr;
        auto assetCutoff = kj::newPromiseAndCrossThreadFulfiller<void>();
        ForwardingService service(kj::mv(selectedGateway), factory,
            routing, mailbox, sockets, memory, draining, refusals, loopHeader, id,
            preparesNative, native, timer, background, *headers,
            peerSessions.get(), &peerSent, &peerReceived, socketReports, assetLayer, assetCutoff.promise.fork(),
            assetConfig ? assetConfig->resident : nullptr);
        kj::HttpServer server(timer, *headers, service,
            {.errorHandler = service, .callbacks = service, .cancelHttpOnClientDisconnect = true});

        LoopBindingService bindingService(kj::heap<LoopBindingBootstrap>(
            client.bootstrap().castAs<v1::rpc::SelectedIngress>(), mailbox, memory, native, factory, timer, background,
            peerSessions.get(), &peerSent, &peerReceived,
            handoff->peerInit ? handoff->peerInit->newObjectCallerLease : nullptr, &socketReports, headers.get(), assetLayer), *headers);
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
        auto peerAccepting = peerListener.get() != nullptr
            ? acceptPeerConnections(*peerListener, timer, *peerRuntime, peerTasks)
            : kj::Promise<void>(kj::NEVER_DONE);
        auto disconnect = client.onDisconnect().then([] {
          KJ_FAIL_REQUIRE("the ingress loop lost its control channel");
        });
        auto drainingConnections = drain.promise.then([&accepting] { return accepting.addBranch(); })
            .then([&server] { return server.drain(); })
            .then([&]() -> kj::Promise<void> { handoff->drained->fulfill(); return kj::NEVER_DONE; });
        handoff->started.set_value({kj::mv(close.fulfiller), kj::mv(drain.fulfiller), kj::mv(stop.fulfiller),
            kj::mv(assetCutoff.fulfiller)});
        startedServing = true;
        accepting.addBranch().then([]() -> kj::Promise<void> { return kj::NEVER_DONE; })
            .exclusiveJoin(kj::mv(peerAccepting))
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
    diagnostics.flush();
  }

  ForwardingDiagnostics diagnostics;
  std::atomic<uint64_t> refusals{0};
  std::atomic<uint64_t> peerIngressRefusals{0};
  std::atomic<uint64_t> peerBindingRefusals{0};
  std::atomic<uint64_t> peerSent{0};
  std::atomic<uint64_t> peerReceived{0};
  std::shared_ptr<PeerSessionPool::MetricsPublication> peerSessionMetrics =
      std::make_shared<PeerSessionPool::MetricsPublication>();
  kj::Promise<void> exited = kj::NEVER_DONE;
  kj::Promise<void> drainedConnection = kj::NEVER_DONE;
  void stopAccepting() { commands.close->fulfill(); }
  void drain() { commands.drain->fulfill(); }
  void cutIngressAssets() { commands.assetCutoff->fulfill(); }

private:
  struct Commands {
    kj::Own<kj::CrossThreadPromiseFulfiller<void>> close, drain, stop, assetCutoff;
  };
  struct Handoff {
    std::vector<kj::OwnFd> listeners;
    kj::OwnFd channel;
    std::optional<PeerInit> peerInit;
    std::promise<Commands> started;
    kj::Own<kj::CrossThreadPromiseFulfiller<void>> exit, drained;
  };
  Commands commands;
  std::thread thread;
};

ForwardingLoops::ForwardingLoops(kj::LowLevelAsyncIoProvider& provider, SelectedIngressOwner& gateway,
    capnp::HttpOverCapnpFactory& factory, const IngressRoutingPublication& routing,
    std::unique_ptr<NodeListenPlan> plan, unsigned count, ServerConfig::TcpKeepalive keepalive,
    std::shared_ptr<InvocationSocketBudget> sockets, std::shared_ptr<NativeExecutionByteBudget> memory,
    BindingPreparationOwner* bindingOwner, std::vector<std::string> bindingAddresses,
    std::optional<ForwardingPeerConfig> peerConfig, bool traceOwnerForTest,
    std::optional<ForwardingAssetConfig> assetConfig,
    std::shared_ptr<DurableSocketFrameBudget> socketFrames)
    : gateway(gateway), mailbox(std::make_shared<SelectedIngressMailbox>()),
      owner(newSelectedIngressGateway(gateway, factory, mailbox, memory, bindingOwner,
          peerConfig ? std::move(peerConfig->createPeerControl) : std::function<v1::rpc::PeerControl::Client()>{})),
      listenPlan(std::move(plan)) {
  const bool preparesNative = gateway.usesNativeIngressPreparation();
  const auto* published = gateway.selectsIngressOnControl() ? nullptr : &routing;
  KJ_REQUIRE(published || preparesNative, "catalog ingress requires control preparation");
  KJ_REQUIRE(bindingAddresses.empty() || (bindingOwner != nullptr && bindingAddresses.size() == count),
      "each forwarding owner requires one Binding address and a CONTROL preparation owner");
  auto listeners = listenSockets(listenPlan->ingressAddresses, count, listenPlan->reservations);
  boundPort = listeners.port;
  std::optional<BoundListeners> peerListeners;
  if (peerConfig.has_value()) {
    peerListeners = listenSockets(listenPlan->peerAddresses, count, listenPlan->reservations);
    boundPeerPort = peerListeners->port;
  }
  for (unsigned i = 0; i < count; ++i) {
    auto channel = ownerChannel();
    owner.accept(provider.wrapSocketFd(kj::mv(channel[0])));
    std::optional<Loop::PeerInit> init;
    if (peerConfig.has_value()) {
      init = Loop::PeerInit{
          kj::mv(peerListeners->sockets[i]),
          peerConfig->memberDirectory,
          peerConfig->peerAuth,
          peerConfig->inboundBudget,
          peerConfig->purposeRouter,
          peerConfig->peerInvocationMailbox,
          peerConfig->peerObjectMailbox,
          peerConfig->peerCallerLeases,
          peerConfig->newObjectCallerLease,
          peerConfig->advertisedCapabilities,
      };
    }
    loops.push_back(std::make_unique<Loop>(
        kj::mv(listeners.sockets[i]), kj::mv(channel[1]), i, keepalive, draining, sockets, memory,
        published, mailbox, preparesNative, count, traceOwnerForTest,
        bindingAddresses.empty() ? std::string() : std::move(bindingAddresses[i]), std::move(init), assetConfig, socketFrames));
  }
}

ForwardingLoops::~ForwardingLoops() noexcept(false) = default;

uint64_t ForwardingLoops::peerMessagesSent() const {
  uint64_t total = 0;
  for (const auto& loop : loops) total += loop->peerSent.load(std::memory_order_relaxed);
  return total;
}

uint64_t ForwardingLoops::peerMessagesReceived() const {
  uint64_t total = 0;
  for (const auto& loop : loops) total += loop->peerReceived.load(std::memory_order_relaxed);
  return total;
}

std::map<std::string, PeerSessionPool::AggregatedPeerMetrics> ForwardingLoops::peerConnectionMetrics() const {
  std::vector<std::shared_ptr<PeerSessionPool::MetricsPublication>> publications;
  publications.reserve(loops.size());
  for (const auto& loop : loops) publications.push_back(loop->peerSessionMetrics);
  return PeerSessionPool::aggregateMetrics(publications);
}

std::string ForwardingLoops::peerConnectionsJson() const {
  return PeerSessionPool::aggregatedMetricsJson(peerConnectionMetrics());
}

void ForwardingLoops::collectReports() {
  uint64_t count = 0;
  uint64_t peerIngress = 0;
  uint64_t peerBinding = 0;
  for (auto& loop : loops) {
    loop->diagnostics.flush();
    count += loop->refusals.exchange(0, std::memory_order_relaxed);
    peerIngress += loop->peerIngressRefusals.exchange(0, std::memory_order_relaxed);
    peerBinding += loop->peerBindingRefusals.exchange(0, std::memory_order_relaxed);
  }
  if (count != 0) gateway.observeForwardingRefusals(count);
  if (peerIngress != 0 || peerBinding != 0) {
    gateway.observePeerForwardingRefusals(peerIngress, peerBinding);
  }
}

kj::Promise<void> ForwardingLoops::observeReports(kj::Timer& timer) {
  for (;;) {
    co_await timer.afterDelay(100 * kj::MILLISECONDS);
    collectReports();
  }
}

kj::Promise<void> ForwardingLoops::run(kj::Timer& timer) {
  auto exits = kj::heapArrayBuilder<kj::Promise<void>>(loops.size());
  for (auto& loop : loops) exits.add(kj::mv(loop->exited));
  return kj::joinPromisesFailFast(exits.finish()).exclusiveJoin(observeReports(timer));
}

void ForwardingLoops::beginDrain() { draining.store(true, std::memory_order_release); }

void ForwardingLoops::stopAccepting() {
  for (auto& loop : loops) loop->stopAccepting();
}

void ForwardingLoops::cutIngressAssets() {
  for (auto& loop : loops) loop->cutIngressAssets();
}

kj::Promise<void> ForwardingLoops::drain() {
  auto done = kj::heapArrayBuilder<kj::Promise<void>>(loops.size());
  for (auto& loop : loops) {
    loop->drain();
    done.add(kj::mv(loop->drainedConnection));
  }
  return kj::joinPromisesFailFast(done.finish()).then([this] { collectReports(); });
}

}  // namespace coworkerd
