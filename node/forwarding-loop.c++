#include "resident-http-channel.h"
#include "resident-http-call.h"
#include <openssl/rand.h>
#include "resident-http-limits.h"
#include <chrono>
#include "asset-layer.h"
#include "catalog/resident-assets.h"
#include "forwarding-loop.h"
#include "loop-mailbox.h"
#include "log-cleaning.h"
#include <iostream>
#include <mutex>
#include "caller-lease.h"
#include "short-caller.h"
#include "short-http.h"
#include "short-method.h"
#include "event-loop.h"
#include "binding-rpc.h"
#include "binding-memory.h"
#include "ingress-execution-control.h"
#include "ingress-execution-http.h"
#include "native-execution-owner.h"
#include "native-execution-state.h"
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

// Only a movable, fully charged dispatch can leave CONTROL. The private
// alternative of ExecutionGrant may refer to a process on that loop.
class PublicGrant {
public:
  PublicGrant(ExecutionGrant grant, const std::shared_ptr<NativeExecutionByteBudget>& budget) {
    KJ_REQUIRE(!grant.direct, "CONTROL-local execution cannot cross owners");
    auto memory = ExecutionGrantHandoff::chargeDelivery(budget, grant);
    if (memory->isAcquired()) delivery = std::make_unique<ExecutionGrantHandoff::Delivery>(
        ExecutionGrantHandoff::Delivery{std::move(grant), std::move(memory)});
  }
  bool acquired() const { return delivery != nullptr; }
  ExecutionGrantHandoff::Delivery take() {
    KJ_REQUIRE(delivery != nullptr, "public grant already taken");
    auto value = std::move(delivery);
    return std::move(*value);
  }
private:
  std::unique_ptr<ExecutionGrantHandoff::Delivery> delivery;
};

template <> inline constexpr bool crossesLoops<PublicGrant> = true;
template <> inline constexpr bool crossesLoops<std::shared_ptr<const SelectedIngressRequest>> = true;
// Move only a capability-free snapshot of an authenticated invocation.
// Transfer the builder itself. Neither a Reader nor its original RPC arena
// can outlive the receiving loop's request.
class ShortPeerMetadata {
public:
  ShortPeerMetadata(v1::rpc::ObjectInvocation::Reader remote, uint64_t ticket, double receivedAt,
      CallerLeaseSnapshot state, bool authenticated, PeerCapabilities capabilities)
      : data(kj::heap<capnp::MallocMessageBuilder>(64)) {
    KJ_REQUIRE(remote.totalSize().capCount == 0 && !remote.hasCallerLease() && !remote.hasSocketHandoff());
    auto meta = data->initRoot<ShortObjectAdmission::Params>();
    meta.setInvocation(remote);
    meta.setTicket(ticket);
    meta.setReceivedAtMonotonicMs(receivedAt);
    meta.setCallerClosing(state.closing);
    meta.setCallerAbandoned(state.abandoned);
    meta.setCallerDeadlineNanos(state.deadlineNanos);
    meta.setAuthenticated(authenticated);
    meta.setCapabilities(capabilities);
  }
  ShortObjectAdmission::Params::Reader read() {
    return data->getRoot<ShortObjectAdmission::Params>().asReader();
  }
private:
  kj::Own<capnp::MallocMessageBuilder> data;
};
template <> inline constexpr bool crossesLoops<ShortPeerMetadata> = true;
template <> inline constexpr bool crossesLoops<InvocationRejection> = plainStruct<InvocationRejection>;

// A return address, never a strong reference. CONTROL can copy or drop the
// address but cannot acquire a socket. Resolving it belongs to the accepting
// loop, including during a pending 101. Each offer has its own control block.
class PublicSocketAddress {
public:
  explicit PublicSocketAddress(std::weak_ptr<PublicExecution::Socket> socket): socket(std::move(socket)) {}
  void deliverOnIngress(std::string cause) const {
    if (auto owner = socket.lock()) owner->goAway(std::move(cause));
  }
private:
  std::weak_ptr<PublicExecution::Socket> socket;
};
template <> inline constexpr bool crossesLoops<PublicSocketAddress> = true;
template <> inline constexpr bool crossesLoops<OpenedAcceptingWebSocket> = plainStruct<OpenedAcceptingWebSocket>;
template <> inline constexpr bool crossesLoops<IngressExecutionFailure> = plainStruct<IngressExecutionFailure>;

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
      : owner(owner), selected(std::move(selected)), prepared(kj::mv(prepared)) {
    KJ_REQUIRE(this->prepared.get() != nullptr, "prepared HTTP result requires a service");
  }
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

// Mutable state lives on CONTROL. A public attempt has no RPC server or
// capability table entry unless it actually needs the compatibility adapter.
class IngressRecord final: public kj::Refcounted {
public:
  IngressRecord(kj::Own<IngressExecutionPolicy> policy, std::unique_ptr<NativeExecutionByteCredit> memory)
      : memory(std::move(memory)), policy(kj::mv(policy)) {}
  kj::Promise<void> watch() {
    KJ_REQUIRE(!watchStarted && !completed, "execution exit watch already consumed");
    watchStarted = true;
    return policy->watchExit();
  }
  bool complete(int64_t observedAt, uint64_t wall) {
    KJ_REQUIRE(!upgradeHandedOff && !socketOpened, "ordinary completion cannot settle an upgraded execution");
    if (completed) return false;
    KJ_REQUIRE(observedAt >= 0, "negative response completion timestamp");
    completed = true;
    completedAt = wall;
    policy->responseDone(observedAt, wall);
    return true;
  }
  std::optional<OpenedAcceptingWebSocket> tryOpen(std::string protocol,
      std::function<void(std::string)> close) {
    KJ_REQUIRE(!failed && !completed && !upgradeHandedOff && !socketOpened && !socketDeclined &&
        protocol.size() <= 1024, "invalid accepting WebSocket commit");
    auto result = policy->tryOpenOrdinary(protocol.c_str(), std::move(close));
    socketOpened = result.has_value();
    return result;
  }
  void decline() {
    KJ_REQUIRE(!completed && !upgradeHandedOff && !socketOpened && !socketDeclined,
        "WebSocket upgrade already decided");
    policy->declineWebSocket();
    socketDeclined = true;
  }
  void progress(uint64_t through, int64_t observedAt, bool closed) {
    KJ_REQUIRE(socketOpened && observedAt >= 0, "invalid WebSocket progress");
    policy->webSocketProgress({{through, kj::origin<kj::TimePoint>() + observedAt * kj::NANOSECONDS}, closed});
  }
  std::string limit() {
    KJ_REQUIRE(socketOpened, "WebSocket limit query precedes the commit");
    return policy->webSocketLimit();
  }
  bool late(IngressExecutionFailure value, uint64_t wall) {
    KJ_REQUIRE(!upgradeHandedOff, "receiving owner cannot report a handed-off execution");
    if (lateReported) return false;
    KJ_REQUIRE(completed && wall == completedAt, "late failure must name the completed response");
    const auto status = value.responseStatus;
    KJ_REQUIRE(status == 0 || (status >= 100 && status <= 599), "invalid late response status");
    KJ_REQUIRE(value.code.size() <= 128 && value.detail.size() <= INGRESS_FAILURE_BYTES);
    lateReported = true;
    policy->lateFailure(std::move(value), completedAt);
    return true;
  }
  // Keep the reservation through destruction of CONTROL policy state.
  std::unique_ptr<NativeExecutionByteCredit> memory;
  kj::Own<IngressExecutionPolicy> policy;
  bool watchStarted = false, failed = false, completed = false, lateReported = false, upgradeHandedOff = false,
       socketOpened = false, socketDeclined = false;
  uint64_t completedAt = 0;
};

class IngressExecutionControl final: public v1::rpc::IngressExecutionControl::Server {
public:
  IngressExecutionControl(kj::Own<IngressRecord> record, capnp::HttpOverCapnpFactory& factory)
      : record(kj::mv(record)), factory(factory) {}
  kj::Promise<void> watchExit(WatchExitContext) override { return record->watch(); }
  kj::Promise<void> failure(FailureContext context) override {
    KJ_REQUIRE(!record->failed && !record->completed && !record->upgradeHandedOff && !record->socketOpened,
        "execution failure already handled or ownership transferred");
    auto input = context.getParams();
    const auto status = input.getResponseStatus();
    KJ_REQUIRE(status == 0 || (status >= 100 && status <= 599), "invalid response status");
    KJ_REQUIRE(!input.getOpening() || status == 0, "open failure cannot follow response headers");
    record->failed = true;
    auto resolution = co_await record->policy->failure({input.getOpening(), status,
        failureType(input.getType()), failureDetail(input.getDetail()), failureCode(input.getCode())});
    KJ_REQUIRE(status == 0 || resolution.refusal.get() == nullptr, "cannot replace an already started response");
    if (record->completed) co_return; // A delayed classification cannot reopen a completed response.
    if (resolution.refusal.get() != nullptr) {
      context.getResults().setHttp(factory.kjToCapnp(kj::mv(resolution.refusal)));
    }
  }
  kj::Promise<void> responseDone(ResponseDoneContext context) override {
    auto input = context.getParams();
    context.getResults().setAccepted(record->complete(input.getObservedAtNanos(), input.getCompletedAtUnixMs()));
    return kj::READY_NOW;
  }
  kj::Promise<void> handoffUpgrade(HandoffUpgradeContext context) override {
    KJ_REQUIRE(!record->failed && !record->completed && !record->upgradeHandedOff && !record->socketOpened && !record->socketDeclined &&
        context.getParams().hasHttp(),
        "execution cannot hand off HTTP ownership twice");
    if (context.getParams().hasOutput()) record->policy->bindSocketOutput(context.getParams().getOutput());
    auto service = record->policy->handoffUpgrade(factory.capnpToKj(
        context.getParams().getHttp(), {}, record->policy->upgradeResponseComplete()));
    record->upgradeHandedOff = true;
    context.getResults().setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }
  kj::Promise<void> withdrawUpgrade(WithdrawUpgradeContext) override {
    KJ_REQUIRE(record->upgradeHandedOff, "upgrade withdrawal precedes ownership transfer");
    record->policy->withdrawUpgrade();
    return kj::READY_NOW;
  }
  kj::Promise<void> openWebSocket(OpenWebSocketContext context) override {
    auto input = context.getParams();
    const auto protocol = input.getProtocol();
    const auto nonce = input.getHandoffNonce();
    KJ_REQUIRE(!record->failed && !record->completed && !record->upgradeHandedOff && !record->socketOpened && !record->socketDeclined &&
        input.hasOwner() && protocol.size() <= 1024,
        "invalid accepting WebSocket commit");
    const std::string_view handoffNonce(nonce.begin(), nonce.size());
    KJ_REQUIRE(handoffNonce.empty() || validWebSocketHandoffNonce(handoffNonce), "invalid WebSocket handoff nonce");
    const auto opened = record->policy->openWebSocket(protocol, input.getOwner(), handoffNonce);
    record->socketOpened = true;
    auto result = context.getResults();
    result.setInvocationId(opened.invocation.c_str());
    result.setHandoffAllowed(opened.handoffAllowed);
    result.setWaitForPeerPump(opened.waitForPeerPump);
    result.setExecution(opened.execution);
    return kj::READY_NOW;
  }
  kj::Promise<void> declineWebSocket(DeclineWebSocketContext) override {
    record->decline();
    return kj::READY_NOW;
  }
  kj::Promise<void> webSocketProgress(WebSocketProgressContext context) override {
    const auto input = context.getParams();
    const auto observedAt = input.getObservedAtNanos();
    record->progress(input.getThrough(), observedAt, input.getClosed());
    return kj::READY_NOW;
  }
  kj::Promise<void> webSocketLimit(WebSocketLimitContext context) override {
    const auto code = record->limit();
    context.getResults().setCode(code.c_str());
    return kj::READY_NOW;
  }
  kj::Promise<void> rpcEvent(RpcEventContext context) override {
    KJ_REQUIRE(!record->upgradeHandedOff, "receiving owner cannot report a handed-off execution");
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
    record->policy->rpcEvent(event, failureCode(params.getCode()), params.getCalls());
    for (auto failure: failures) record->policy->rpcFailure(failureCode(failure.getCode()), failure.getCount());
    return kj::READY_NOW;
  }
  kj::Promise<void> lateFailure(LateFailureContext context) override {
    auto input = context.getParams();
    context.getResults().setAccepted(record->late({false, input.getResponseStatus(), failureType(input.getType()),
        failureDetail(input.getDetail()), failureCode(input.getCode())}, input.getCompletedAtUnixMs()));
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
  kj::Own<IngressRecord> record;
  capnp::HttpOverCapnpFactory& factory;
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
    CreateManagedOwner createOwner = {}, kj::TaskSet* connections = nullptr);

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
class AcceptingIngressAttempt;
class PublicIngress;
kj::Own<void> registerObjectReceiver(PublicIngress&, SelectedIngressRequest&,
    const std::shared_ptr<AcceptingIngressAttempt>&);

class LoopPeerBootstrap final: public v1::rpc::PeerServer::Server {
public:
  LoopPeerBootstrap(v1::rpc::PeerControl::Client peerControl,
      capnp::HttpOverCapnpFactory& factory,
      NativeExecutionOwner& native,
      std::shared_ptr<PeerInvocationMailbox> mailbox,
      std::shared_ptr<SelectedIngressMailbox> peerObjectMailbox,
      PublicIngress& ingress, PeerCallerLeaseSource* peerCallerLeases,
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
        ingress(ingress), peerCallerLeases(peerCallerLeases), frameRoute(std::move(frameRoute)), memory(std::move(memory)), timer(timer),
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

    uint64_t metadataBytes = sizeof(SelectedIngressRequest);
    auto addBytes = [&](size_t n) { metadataBytes += n + sizeof(std::string); };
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
      OpenObjectInvocationContext* original, SelectedIngressRequest::Delivery delivery,
      std::shared_ptr<capnp::MallocMessageBuilder> objectAction = {});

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
  PublicIngress& ingress;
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
      PublicIngress& ingress, PeerCallerLeaseSource* peerCallerLeases,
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
        ingress(ingress), peerCallerLeases(peerCallerLeases), frameRoute(std::move(frameRoute)), memory(std::move(memory)),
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
        peerControl, factory, native, mailbox, peerObjectMailbox, ingress, peerCallerLeases, frameRoute, memory, timer, background, liveness,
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
  PublicIngress& ingress;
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
    kj::Maybe<v1::rpc::CallerLease::Client> callerLease;
    CallerLeaseSnapshot callerState;
    if (ownsCallerLease && selected->objectReceiver) {
      auto sink = selected->objectGrants.lock();
      KJ_REQUIRE(sink != nullptr, "object receiver loop ended");
      auto offered = sink->offer(selected, kj::mv(execution));
      sink.reset();
      co_return co_await offered;
    }
    if (!ownsCallerLease) {
      callerLease = execution.policy->callerLease();
      callerState = execution.policy->callerLeaseSnapshot();
    }
    auto control = newIngressExecutionControl(kj::mv(execution.policy), factory, memory);
    KJ_REQUIRE(control.has_value(), "node ingress attempt memory");
    const auto ticket = selected->attempts->put(std::move(execution.grant), memory);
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
    if (selected->objectReceiver && attempt.object && !attempt.object->socketOffer) {
      if (auto caller = policy->objectCaller()) {
        auto sink = selected->objectGrants.lock();
        KJ_REQUIRE(sink != nullptr, "object sending loop ended");
        auto sent = sink->forward(selected, std::move(attempt),
            kj::mv(policy), std::move(caller));
        sink.reset();
        co_return co_await sent;
      }
    }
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
    auto& peerAttempts = selected->peerAttempts();
    const auto ticket = peerAttempts.put(std::move(attempt));
    KJ_DEFER(peerAttempts.cancel(ticket));
    auto request = transport.openPeerAttemptRequest();
    if (receipt) request.setReceipt(kj::mv(*receipt));
    request.setTicket(ticket);
    request.setControl(kj::mv(*control));
    request.setCallerLease(kj::mv(caller));
    request.setCallerClosing(callerState.closing); request.setCallerAbandoned(callerState.abandoned);
    request.setCallerDeadlineNanos(callerState.deadlineNanos);
    auto failure = co_await request.send().ignoreResult().then(
        [] { return std::string(); }, [](kj::Exception&& error) { return std::string(error.getDescription().cStr()); });
    auto result = peerAttempts.takeResult(ticket);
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
      kj::Maybe<v1::rpc::CallerLease::Client> callerLease = kj::none, CallerLeaseSnapshot initial = {},
      std::shared_ptr<PublicExecution> local = {},
      std::optional<ExecutionGrantHandoff::Delivery> delivery = {},
      std::function<bool()> commit = {}) {
    KJ_REQUIRE(!withdrawn && !opening && !accepted, "ingress attempt cancelled, overlapping or already accepted");
    opening = true;
    KJ_DEFER(opening = false);
    if (!delivery) delivery = selected->attempts->take(ticket);
    KJ_REQUIRE(delivery.has_value(), "ingress attempt cancelled, stale or already consumed");
    if (!reserved) reserved = IngressExecutionHttp::tryReserve(memory);
    KJ_REQUIRE(reserved != nullptr, "node ingress attempt client memory");
    policy = std::make_shared<IngressExecutionHttp>(kj::mv(control), factory, timer, background,
        std::move(reserved), std::move(local));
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
      using Delivery = NativeExecutionState::Delivery;
      const auto kind = selected->isInternalCall() || peerCaller ? Delivery::EVENT
          : selected->socketReports ? Delivery::PUBLIC_UPGRADE : Delivery::PUBLIC_HTTP;
      opened = transport->openGranted(std::move(delivery->grant), props, lease, {}, kind, objectAction);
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
    // Commit in this turn. A separate continuation would let a concurrent
    // stop drop the callback after acceptance but before the HTTP decision.
    if (commit && !commit()) {
      opening = false;
      releaseRequest();
      throw KJ_EXCEPTION(DISCONNECTED, "native receipt arrived after withdrawal");
    }
    accepted = true;
  }
  kj::Promise<void> openPeer(uint64_t ticket, v1::rpc::IngressExecutionControl::Client control,
      v1::rpc::CallerLease::Client caller, bool followsCaller, CallerLeaseSnapshot initial,
      std::optional<v1::rpc::PeerSocketHandoff::Client> receipt, std::shared_ptr<PublicExecution> local = {},
      std::shared_ptr<RequestLease> mirroredCaller = {}) {
    KJ_REQUIRE(!withdrawn && !opening && !accepted, "ingress peer attempt cancelled, overlapping or already accepted");
    KJ_REQUIRE(peerSessions != nullptr, "peer sessions not configured on this forwarding loop");
    opening = true;
    KJ_DEFER(opening = false);
    auto& peerAttempts = selected->peerAttempts();
    auto attempt = peerAttempts.take(ticket);
    KJ_REQUIRE(attempt.has_value(), "ingress peer attempt cancelled, stale or already consumed");

    const auto attemptStartedAtMs = monotonicTimeMs();
    if (attempt->expiresAtMonotonicMs <= attemptStartedAtMs) {
      InvocationRejection expired{410, "LEASE_EXPIRED", "lease expired before forwarding"};
      expired.notExecuted = expired.retryable = true;
      peerAttempts.complete(ticket, RemotePeerAttemptResult{
          RemotePeerAttemptResult::Outcome::REJECTED, std::move(expired), {},
          attemptStartedAtMs, 0, attempt->memberIdentity});
      co_return;
    }

    if (!reserved) reserved = IngressExecutionHttp::tryReserve(memory);
    if (reserved == nullptr) {
      peerAttempts.complete(ticket, RemotePeerAttemptResult{
          RemotePeerAttemptResult::Outcome::LOCAL_OVERLOAD, std::nullopt,
          "node ingress attempt client memory", attemptStartedAtMs, 0, attempt->memberIdentity});
      co_return;
    }

    policy = std::make_shared<IngressExecutionHttp>(kj::mv(control), factory, timer, background,
        std::move(reserved), std::move(local));
    lease = std::make_shared<RequestLease>(timer);

    auto callerLease = mirroredCaller ? std::move(mirroredCaller) :
        followsCaller ? watchCallerLease(timer, kj::mv(caller), initial)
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
        sentOpen = peerAttempts.beginSend(ticket);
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
              // Allow the receiver to carry a completed value through queueing.
              // Reserve most of the caller's peer timeout for transit and fallback.
              request.setReplyBudgetMs(std::min<uint32_t>(50, attempt->peerTimeoutMs / 4));
              // The first method is pipelined by workerd. If it has already
              // reached this loop, send its plain arguments with the open.
              // Never hold admission waiting for a hypothetical JS call.
              const bool joined = method && pendingMethod && pendingMethod->call &&
                  (connected->negotiatedPeerCapabilities() & PEER_JOINED_METHOD);
              if (method) {
                request.setMethod(true);
                if (joined) short_method::copy(
                    pendingMethod->call->getRoot<short_method::Params>().asReader(), request.initOperation(), false);
              } else {
                request.setHttp(pendingHttp->get->getRoot<v1::rpc::ShortHttpRequest>());
              }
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
              if (joined) {
                KJ_REQUIRE((result.isMethodValue() && result.hasMethodValue()) ||
                    (result.isMethodWait() && result.hasMethodWait()), "missing method outcome");
              } else {
                KJ_REQUIRE((method ? result.isMethodTarget() && result.hasMethodTarget()
                                  : result.isHttp() && result.hasHttp()), "missing short response");
              }
              if (result.hasTail()) {
                auto hold = changes->retain(result.getTail());
                background.add(kj::mv(hold).attach(kj::mv(changes), connected.addRef())
                    .catch_([](kj::Exception&&) {}));
              }
              if (joined && result.isMethodValue()) {
                boundMethod.emplace(kj::heap<short_method::Answer>(
                    result.getMethodValue(), std::move(pendingMethod->credit)));
              } else if (joined) {
                boundMethod.emplace(kj::heap<short_method::Resume>(result.getMethodWait()));
              } else if (method) {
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
    const bool completionWon = peerAttempts.complete(ticket, std::move(outcome));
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
      kj::AsyncInputStream& body, kj::HttpService::Response& response, CreateManagedOwner createOwner = {},
      kj::TaskSet* connections = nullptr) {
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
    auto http = takeExecutionHttp(factory, opened);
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
          kj::mv(http), kj::mv(owner));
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
    HttpRelayHooks hooks;
    if (bindingUpgrade) {
      hooks = policy->hooks();
      hooks.webSocket = [this, &response, outcome = opened.httpEvents.outcome,
                            finish = opened.httpEvents.requestFinished](
                            kj::HttpHeaders headers, kj::Own<kj::WebSocket> worker, HttpRelayUpgrade&) -> kj::Promise<void> {
        auto caller = response.acceptWebSocket(headers);
        OrdinaryWebSocketTransport relay(timer, *caller, *worker, false, false,
            {.propagateAbruptClose = true, .receiveBudget = memory, .budgetWorkerReceive = true});
        if (outcome) outcome(101, "");
        if (finish) finish();
        co_await relay.run();
      };
    } else {
      hooks = acceptingIngressHooks(*policy, opened, selected->socketReports, headers, response, timer, background,
          memory, socketReports, std::move(createOwner), connections);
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
    auto service = policy->wrapNative(kj::mv(http), opened, lease).attach(std::move(bindingMetadata));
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
  // Owned by the forwarding loop. CONTROL still has to observe the peer's
  // dispatch gate and grant this attempt before the action can reach a worker.
  std::shared_ptr<capnp::MallocMessageBuilder> objectAction;
  std::shared_ptr<short_method::Pending> pendingMethod;
  std::function<void()> notifyPeerFinish;
  BindingPreparationOwner::Props fallbackProps() const { return props; }
  bool hasAccepted() const { return accepted; }
  IngressAttemptMailbox& placement() const { return *selected->attempts; }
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

// For a dispatcher without its operation, the peer sees its shard decision
// before dispatch. The receiving loop releases the second barrier when the
// accepted capability is used. Both promises are confined to that loop.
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

bool hasShortAdmission(PublicIngress&);
kj::Promise<std::shared_ptr<PeerObjectPreparation>> prepareShortObject(
    PublicIngress&, ShortPeerMetadata, ExecutionGrantHandoff::Receiver);

class LoopPeerObjectDispatcher final: public v1::rpc::EventDispatcher::Server {
public:
  LoopPeerObjectDispatcher(std::shared_ptr<PeerObjectDispatchGate> gate,
      kj::Promise<std::shared_ptr<PeerObjectPreparation>> preparation,
      std::shared_ptr<AcceptingIngressAttempt> attempt, capnp::HttpOverCapnpFactory& factory,
      kj::Timer& timer, double deadline, std::shared_ptr<RequestLease> caller)
      : gate(std::move(gate)), preparation(kj::mv(preparation)), attempt(std::move(attempt)), factory(factory),
        deadline(deadline), caller(std::move(caller)) {
    // CONTROL already committed a complete operation. A delayed receipt
    // cannot turn that decision back into an idle dispatcher expiration.
    if (!this->gate) {
      admittedOperation = true;
      this->caller.reset();
      return;
    }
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
    if (std::exchange(admittedOperation, false)) return true;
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
  bool admittedOperation = false;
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

  auto admission = co_await admitObject(remote, callerState, {}, &context, SelectedIngressRequest::Delivery::DISPATCHER);
  auto result = context.initResults().initResult();
  if (auto* refusal = std::get_if<InvocationRejection>(&admission)) {
    writePeerRejection(result.initRejected(), *refusal);
  } else {
    result.setAccepted(kj::mv(std::get<kj::Own<LoopPeerObjectDispatcher>>(admission)));
  }
}

// Both entries must pass the same CONTROL admission. A complete operation
// can commit there without asking this loop for a second dispatch decision.
// A combined call already owns its caller locally. Re-exporting it to this
// session and watching that capability would create a second lease.
kj::Promise<LoopPeerBootstrap::ObjectAdmission> LoopPeerBootstrap::admitObject(
    v1::rpc::ObjectInvocation::Reader remote, CallerLeaseSnapshot callerState,
    std::shared_ptr<RequestLease> caller, OpenObjectInvocationContext* original, SelectedIngressRequest::Delivery delivery,
    std::shared_ptr<capnp::MallocMessageBuilder> objectAction) {
  const auto receivedAt = monotonicTimeMs();
  const auto remainingMs = remote.getRemainingMs();
  const auto deadline = receivedAt + remainingMs;
  KJ_REQUIRE(std::isfinite(remainingMs) && remainingMs >= 0 && std::isfinite(deadline),
      "remote lease remainingMs is invalid");
  const auto words = remote.totalSize().wordCount;
  KJ_REQUIRE(words <= 8192, "peer object metadata exceeds limit");
  auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::INGRESS,
      sizeof(SelectedIngressRequest) + words * sizeof(capnp::word));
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
  selected->peerDelivery = delivery;
  const bool shortHttp = delivery == SelectedIngressRequest::Delivery::GET;
  if (remote.hasCallerLease()) caller = watchCallerLease(timer, remote.getCallerLease(), callerState);
  if (caller && peerCallerLeases) {
    selected->callerLease = peerCallerLeases->mirror(caller, shortHttp);
  }
  auto attempt = std::make_shared<AcceptingIngressAttempt>(selected, native, factory, timer, background,
      memory, std::move(reservation));
  attempt->objectAction = std::move(objectAction);
  if (caller) attempt->followPeerCaller(caller);
  if (peerCallerLeases && shortHttp)
    attempt->notifyPeerFinish = peerCallerLeases->notifyHttpFinished();
  if (frameRoute) {
    attempt->frameRoute.emplace(BindingFrameRoute{kj::cp(frameRoute->gateway), frameRoute->mailbox, frameRoute->headers});
    attempt->peerObject = true;
  }
  std::shared_ptr<PeerObjectDispatchGate> gate;
  kj::Promise<void> admitted = kj::NEVER_DONE;
  if (attempt->objectAction && selected->callerLease &&
      (shortHttp || delivery == SelectedIngressRequest::Delivery::METHOD)) {
    admitted = selected->callerLease->expectShortObjectAdmission();
  } else {
    gate = std::make_shared<PeerObjectDispatchGate>();
    admitted = kj::mv(gate->admitted.promise);
  }
  auto registration = gate ? kj::Own<void>() : registerObjectReceiver(ingress, *selected, attempt);
  const auto ticket = peerObjectMailbox->put(selected);
  KJ_DEFER(peerObjectMailbox->cancel(ticket));
  auto prepare = [&]() -> kj::Promise<std::shared_ptr<PeerObjectPreparation>> {
    if (!gate && hasShortAdmission(ingress)) {
      KJ_REQUIRE(original == nullptr && caller && selected->callerLease);
      return prepareShortObject(ingress, ShortPeerMetadata(remote, ticket, receivedAt,
          callerState, authenticated, peerCapabilities), kj::mv(*receiver));
    }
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
    return request.send().then([](auto response) {
      auto result = response.getResult();
      auto prepared = std::make_shared<PeerObjectPreparation>();
      if (result.isRejected()) {
        prepared->refusal = readPeerRejection(result.getRejected());
      } else if (result.hasAccepted()) {
        prepared->fallback = result.getAccepted();
      }
      return prepared;
    }).attach(kj::mv(receiver));
  };
  auto preparation = prepare().attach(kj::mv(registration)).fork();
  auto route = co_await kj::mv(admitted).then([] {
    return std::shared_ptr<PeerObjectPreparation>{};
  }).exclusiveJoin(preparation.addBranch());
  if (route) {
    // CONTROL sends the short receipt before opening, but its final result
    // can win the race across queues. Never convert a post-admission result
    // into proof that the caller can retry.
    const bool committed = !gate && selected->callerLease->shortObjectAdmitted();
    if (route->refusal) {
      KJ_REQUIRE(!committed, "peer object refused after dispatch");
      co_return ObjectAdmission(std::move(*route->refusal));
    }
    KJ_REQUIRE(committed, "peer object admission settled before route acknowledgement");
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
  const bool joined = params.hasOperation();
  KJ_REQUIRE(!joined || (method && (peerCapabilities & PEER_JOINED_METHOD) &&
      short_method::withoutPusher(params.getOperation())), "invalid joined method");
  kj::Maybe<kj::HttpHeaders> headers;
  if (!method) {
    headers = short_http::decodeRequest(params.getHttp(), frameRoute->headers);
    KJ_REQUIRE(headers != kj::none, "invalid short object request");
  }
  // A stream can switch immediately. The timer only bounds a pending
  // response, it does not classify an already queued operation as a stream.
  const auto receipt = timer.now() + std::min<uint16_t>(50, params.getReplyBudgetMs()) * kj::MILLISECONDS;
  const auto callerState = readCallerLeaseState(timer, remote.getCallerLeaseState());
  auto entry = shortCallers.begin(timer, params.getAttempt(), callerState);
  auto result = context.initResults().initResult();
  kj::Own<NativeExecutionByteCredit> credit;
  if (!method || joined) {
    credit = kj::heap<NativeExecutionByteCredit>(memory, NativeExecutionBytes::INGRESS,
        joined ? short_method::CREDIT : 2 * short_http::METADATA_LIMIT + short_http::BODY_LIMIT);
    if (!credit->isAcquired()) {
      InvocationRejection rejected{503, "OVERLOADED", "short object buffer memory"};
      rejected.notExecuted = rejected.retryable = true;
      writePeerRejection(result.initRejected(), rejected);
      co_return;
    }
  }
  {
    using Delivery = SelectedIngressRequest::Delivery;
    auto delivery = !method ? Delivery::GET : joined ? Delivery::METHOD : Delivery::BIND;
    std::shared_ptr<capnp::MallocMessageBuilder> first;
    if (!method || joined) {
      first = std::make_shared<capnp::MallocMessageBuilder>();
      auto action = first->initRoot<v1::rpc::NativeObjectAction>();
      if (method) action.setMethod(params.getOperation());
      else action.setGet(params.getHttp());
    }
    auto admission = co_await admitObject(remote, callerState, entry->lease, nullptr, delivery, std::move(first));
    if (auto* refusal = std::get_if<InvocationRejection>(&admission)) {
      // Only a refusal before the owner committed the operation can reach here.
      refusal->notExecuted = true;
      writePeerRejection(result.initRejected(), *refusal);
      co_return;
    }
    auto& dispatcher = *std::get<kj::Own<LoopPeerObjectDispatcher>>(admission);
    if (method) {
      auto target = dispatcher.startShortMethod();
      if (joined) {
        co_await short_method::serve(kj::mv(target), params.getOperation(), result,
            kj::mv(credit), timer.atTime(receipt));
      } else {
        result.setMethodTarget(kj::mv(target));
      }
      KJ_IF_SOME(tail, entry->answered()) { result.setTail(kj::mv(tail)); }
      co_return;
    }
    auto service = dispatcher.startShortHttp().attach(kj::mv(credit));
    // A prompt value doubles as the admission receipt. Return the same
    // running service if the handler or its body needs longer.
    co_await short_http::serve(params.getHttp().getUrl(), KJ_ASSERT_NONNULL(headers), result.initHttp(), kj::mv(service),
        frameRoute->headers, factory, timer.atTime(receipt));
  }
  // The reply budget covers queueing and the foreground operation only.
  // A slow waitUntil must not hold up a completed HTTP response.
  auto follow = result.getHttp().isValue()
      ? co_await entry->finishValue(timer.atTime(kj::min(receipt, timer.now() + 5 * kj::MILLISECONDS)))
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

  kj::Own<kj::HttpService> take() {
    KJ_REQUIRE(service.get() != nullptr, "Binding HTTP service already consumed");
    return kj::mv(service);
  }

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    context.getResults().setHttp(factory.kjToCapnp(take()));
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
  LoopBindingBootstrap(PublicIngress* ingress, v1::rpc::SelectedIngress::Client gateway,
      std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
      NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background,
      PeerSessionPool* peerSessions, std::atomic<uint64_t>* peerSent, std::atomic<uint64_t>* peerReceived,
      ObjectCallerLeaseFactory newObjectCallerLease = nullptr,
      AcceptingWebSocketReports* socketReports = nullptr, const kj::HttpHeaderTable* headers = nullptr,
      AssetLayer* assets = nullptr)
      : ingress(ingress), headers(headers), gateway(kj::mv(gateway)), mailbox(std::move(mailbox)), memory(std::move(memory)),
        native(native), factory(factory), timer(timer), background(background), peerSessions(peerSessions),
        peerSent(peerSent), peerReceived(peerReceived), newObjectCallerLease(newObjectCallerLease),
        socketReports(socketReports), assets(assets) {}
  kj::Promise<void> startEvent(StartEventContext context) override {
    const auto metadata = context.getParams().getCfBlobJson();
    KJ_REQUIRE(metadata.size() <= 65536, "Binding descriptor exceeds metadata limit");
    try {
      if (metadata.size() == 0) {
        context.getResults().setDispatcher(kj::heap<LoopRpcDispatcher>(*this, BindingPreparationOwner::Props{}, reserveBindingMemory(memory, sizeof(LoopRpcDispatcher))));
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
        context.getResults().setDispatcher(kj::heap<LoopRpcDispatcher>(*this, std::move(props), reserveBindingMemory(memory, sizeof(LoopRpcDispatcher))));
      } else {
        context.getResults().setDispatcher(co_await prepareHttp(std::string(metadata.cStr(), metadata.size()), std::move(props)));
      }
    } catch (const BindingMemoryRefused& error) {
      if (metadata.size() == 0) kj::throwFatalException(error.rpcError());
      context.getResults().setDispatcher(kj::heap<BindingMemoryRefusalDispatcher>(factory, error));
    }
  }
  kj::Promise<void> objectSession(ObjectSessionContext context) override {
    const auto envelope = context.getParams().getCfBlobJson();
    KJ_REQUIRE(envelope.size() > 0 && envelope.size() <= 65536, "invalid object Binding descriptor size");
    try {
      // Start normal Binding admission in arrival order. Publish the promised
      // target immediately so Join can collect the pipelined application call
      // while CONTROL selects the owner. Only the descriptor travels here.
      auto credit = reserveBindingMemory(memory, sizeof(short_method::Join) + envelope.size());
      auto pending = joinMethod(envelope);
      auto done = kj::newPromiseAndFulfiller<void>();
      auto preparing = prepareMethod(kj::str(envelope), {}, kj::mv(done.fulfiller), pending)
          .attach(std::move(credit));
      context.releaseParams();
      auto results = context.getResults();
      if (pending) {
        results.setTopLevel(kj::heap<short_method::Join>(std::move(pending), kj::mv(preparing)));
      } else {
        // A peer without the joined operation still uses the same admission.
        results.setTopLevel(short_method::Target::Client(kj::mv(preparing)));
      }
      // The lease membrane keeps the downstream session alive for returned
      // stubs and streams, even after the first method has completed.
      results.setSession(done.promise.then([] { return v1::rpc::JsRpcSession::Client(nullptr); },
          [](kj::Exception&&) { return v1::rpc::JsRpcSession::Client(nullptr); }));
      return kj::READY_NOW;
    } catch (const BindingMemoryRefused& error) {
      return error.rpcError();
    }
  }
  // Receive the operation with the binding. The same admission and dispatch
  // gate still govern both local and remote objects. A stream keeps that
  // operation alive, including its input and memory.
  kj::Promise<void> objectGet(ObjectGetContext context) override {
    auto params = context.getParams();
    auto descriptor = params.getCfBlobJson();
    auto get = params.getRequest();
    KJ_REQUIRE(headers && descriptor.size() <= 65536 && descriptor.contains("\"durableObject\"") &&
        short_http::validRequest(get, *headers), "invalid object GET");
    auto reply = context.initResults().initReply();
    auto memoryHold = kj::heap<NativeExecutionByteCredit>(memory, NativeExecutionBytes::BINDING,
        2 * short_http::METADATA_LIMIT + short_http::BODY_LIMIT);
    if (!memoryHold->isAcquired()) {
      auto busy = reply.initValue();
      busy.setStatus(503);
      busy.setStatusText("Service Unavailable");
      co_return;
    }
    auto pending = std::make_shared<PendingBindingHttp>();
    auto job = prepare(std::string(descriptor.cStr(), descriptor.size()), {}, nullptr, pending).attach(thisCap());
    PreparedBindingHttp dispatch(factory, memory, std::move(pending), kj::mv(job));
    co_await short_http::serve(get, reply, dispatch.take().attach(kj::mv(memoryHold)),
        *headers, factory, timer.afterDelay(50 * kj::MILLISECONDS));
  }

  void observeRpcFailure(const std::string& code) {
    auto request = gateway.bindingFailureRequest(); request.setCode(code.c_str());
    background.add(request.send().ignoreResult());
  }
  std::shared_ptr<short_method::Pending> joinMethod(kj::StringPtr envelope) {
    if (!headers || (!peerSessions || !peerSessions->allowsShortObjects() ||
        !envelope.contains("\"durableObject\""))) return {};
    auto pending = std::make_shared<short_method::Pending>();
    pending->credit = std::make_unique<NativeExecutionByteCredit>(
        memory, NativeExecutionBytes::BINDING, short_method::CREDIT);
    return pending->credit->isAcquired() ? pending : nullptr;
  }
  kj::Promise<short_method::Target::Client> prepareMethod(kj::String envelope, BindingPreparationOwner::Props props,
      kj::Own<kj::PromiseFulfiller<void>> done, std::shared_ptr<short_method::Pending> pending) {
    auto keepAlive = thisCap();
    try {
      bool bound = false;
      auto target = co_await openRpcTarget(envelope, bound, std::move(props), kj::mv(done), std::move(pending));
      auto client = target.castAs<short_method::Target>();
      if (bound) co_return kj::mv(client);
      auto bind = client.callRequest();
      bind.setMethodName(binding_rpc::JS_RPC_BIND_METHOD);
      bind.getOperation().setGetProperty();
      // A refusal may be a broken dispatcher. Observe the descriptor call
      // itself so CONTROL records the failure even if nobody uses its target.
      auto reply = co_await bind.send();
      co_return reply.getCallPipeline();
    } catch (const kj::Exception& error) {
      observeRpcFailure(rpcFailureCode(error));
      throw;
    }
  }
  kj::Promise<capnp::Capability::Client> openRpcTarget(kj::StringPtr envelope, bool& bound,
      BindingPreparationOwner::Props props, kj::Own<kj::PromiseFulfiller<void>> done,
      std::shared_ptr<short_method::Pending> pending = {}) {
    KJ_REQUIRE(envelope.size() <= 65536, "Binding descriptor exceeds metadata limit");
    std::shared_ptr<AcceptingIngressAttempt> attempt;
    auto dispatcher = co_await prepare(std::string(envelope.cStr(), envelope.size()), std::move(props), &attempt, {}, std::move(pending));
    if (attempt) {
      attempt->pendingMethod.reset();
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
      std::shared_ptr<AcceptingIngressAttempt>* rpcAttempt = nullptr, std::shared_ptr<PendingBindingHttp> pending = {},
      std::shared_ptr<short_method::Pending> method = {}) {
    KJ_REQUIRE(metadata.size() <= 65536, "Binding descriptor exceeds metadata limit");
    auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::BINDING, sizeof(SelectedIngressRequest) + metadata.size());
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
        json.setRejectUnknownFields(true);
        json.decode(kj::StringPtr(selected->binding->c_str()), descriptor);
        selected->bindingSocketObservation = socketReports->capture(descriptor.getParentInvocationId().cStr());
        if (selected->bindingSocketObservation && !descriptor.getAssets()) {
          const bool object = descriptor.hasDurableObject();
          if (!object || descriptor.getDurableObject().getCallerObjectId().size() == 0) {
            const bool database = object && descriptor.getDurableObject().getDatabase().size() != 0;
            selected->bindingDebit = selected->bindingSocketObservation->source->enqueue(
                descriptor.getTreeId().cStr(), descriptor.getExpiresAtMonotonicMs(), object, database);
          }
        }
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
    attempt->pendingMethod = std::move(method);
    auto registration = ingress && (pending || attempt->pendingMethod) && !selected->bindingHasProps
        ? registerObjectReceiver(*ingress, *selected, attempt) : kj::Own<void>();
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
  PublicIngress* ingress;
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
    if (!params.getOperation().hasCallWithArgs() && !params.getResultsStreamHandler().hasExternalPusher() &&
        !params.hasCallerSpanContext()) {
      if (auto pending = bootstrap.joinMethod(params.getMethodName())) {
        auto preparing = bootstrap.prepareMethod(kj::str(params.getMethodName()), std::move(props), kj::mv(done), pending);
        context.initResults().initAs<rpc::JsRpcTarget::CallResults>().setCallPipeline(
            kj::heap<short_method::Join>(std::move(pending), kj::mv(preparing)));
        co_return;
      }
    }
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

// One pair per forwarding loop. A local offer delegates the right to start
// HTTP upon native acceptance. The return to CONTROL settles placement and
// records that decision; only a rejection can ask CONTROL to choose again.
class PublicControl;
class PublicIngress;
using PublicHandle = LoopHandle<PublicControl>;
using Preparation = v1::rpc::SelectedIngress::Preparation;
using PublicResult = std::tuple<Preparation, PublicHandle, std::optional<PublicGrant>>;

using ShortDecision = std::pair<std::optional<InvocationRejection>, PublicHandle>;

struct PublicQueues {
  bool shortAdmission = false;
  std::weak_ptr<PeerObjectGrants> objectGrants;
  std::shared_ptr<LoopMailbox<PublicControl>> control = std::make_shared<LoopMailbox<PublicControl>>();
  std::shared_ptr<LoopMailbox<PublicIngress>> ingress = std::make_shared<LoopMailbox<PublicIngress>>();
};

class PublicControl final: public PeerObjectGrants, private kj::TaskSet::ErrorHandler {
public:
  PublicControl(SelectedIngressOwner& owner, kj::Timer& timer,
      std::shared_ptr<NativeExecutionByteBudget> memory, bool peers, kj::Own<ShortObjectAdmission> admission)
      : owner(owner), timer(timer), memory(std::move(memory)), peers(peers), admission(kj::mv(admission)),
        end(*this, queues.control, timer, *this) {
    queues.shortAdmission = this->admission.get() != nullptr;
  }
  PublicQueues queues;
  kj::Promise<void> offer(std::shared_ptr<const SelectedIngressRequest> selected,
      PreparedIngressExecution execution) override;
  kj::Promise<RemotePeerAttemptResult> forward(
      std::shared_ptr<const SelectedIngressRequest> selected, RemotePeerAttempt attempt,
      kj::Own<IngressExecutionPolicy> policy, std::shared_ptr<RequestLease> caller) override;

  // The existing capability channel is used only for a prepared service,
  // failure classification or a socket that actually needs transfer.
  void claim(uint64_t id, v1::rpc::SelectedIngress::ClaimResults::Builder result,
      capnp::HttpOverCapnpFactory& factory) {
    auto found = entries.find(id);
    KJ_REQUIRE(found != entries.end(), "public result withdrawn");
    auto& entry = found->second;
    KJ_REQUIRE(!std::exchange(entry.claimed, true), "public result already imported");
    KJ_IF_SOME(dispatcher, entry.fallback) {
      result.setDispatcher(kj::mv(dispatcher));
      return;
    }
    if (entry.http.get()) result.setHttp(factory.kjToCapnp(kj::mv(entry.http)));
    else {
      KJ_REQUIRE(entry.execution.get() != nullptr, "HTTP policy already retired");
      result.setControl(kj::heap<IngressExecutionControl>(kj::addRef(*entry.execution), factory));
    }
  }

  // Only an already opened legacy fallback has to cross the private RPC
  // channel. Its handle can be claimed once. Cancellation drops that same
  // dispatcher, never an instruction to prepare another one.
  kj::Promise<ShortDecision> admit(ShortPeerMetadata meta) {
    KJ_REQUIRE(admission.get() != nullptr);
    capnp::MallocMessageBuilder answer(32);
    auto result = answer.initRoot<v1::rpc::InvocationOpenResult>();
    co_await admission->admitShort(meta.read(), result);
    ShortDecision decision;
    if (result.isRejected()) {
      decision.first = readPeerRejection(result.getRejected().asReader());
    } else if (result.hasAccepted()) {
      auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::INGRESS,
          sizeof(Entry) + sizeof(NativeExecutionByteCredit));
      KJ_REQUIRE(credit->isAcquired(), "peer dispatcher handoff capacity");
      Entry entry;
      entry.credit = std::move(credit);
      entry.fallback = result.getAccepted();
      decision.second = keep(kj::mv(entry));
    }
    co_return kj::mv(decision);
  }

  kj::Promise<std::optional<PublicResult>> prepare(uint64_t request, std::shared_ptr<const SelectedIngressRequest> selected);
  void watch(uint64_t id);
  void stopWatching(uint64_t id) {
    auto& entry = entries.at(id);
    entry.watching = kj::none;
    if (entry.claimed || !entry.execution->socketOpened) return;
    // The watch can borrow the HTTP policy until the setup call settles.
    // Afterwards the same handle addresses only the socket registration.
    if (auto socket = entry.execution->policy->takeOrdinary()) {
      entry.credit = std::move(entry.execution->memory);
      entry.socket = std::move(socket);
      entry.execution = nullptr;
    }
  }
  void progress(uint64_t id, uint64_t through, int64_t at, bool closed) {
    auto& entry = entries.at(id);
    if (entry.socket) {
      KJ_REQUIRE(at >= 0);
      entry.socket->consume({{through, kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS}, closed});
    } else get(id).progress(through, at, closed);
  }
  std::string limit(uint64_t id) {
    auto& entry = entries.at(id);
    return entry.socket ? entry.socket->limitAfterFailure() : get(id).limit();
  }
  IngressRecord& get(uint64_t id) {
    auto& entry = entries.at(id);
    KJ_REQUIRE(entry.execution.get() != nullptr);
    return *entry.execution;
  }

private:
  class Opener;
  void taskFailed(kj::Exception&&) override { KJ_LOG(ERROR, "public ingress report failed"); }
  struct Entry {
    kj::Own<IngressRecord> execution;
    kj::Own<kj::HttpService> http;
    std::unique_ptr<NativeExecutionByteCredit> credit;
    std::unique_ptr<PublicSocketRegistration> socket;
    bool claimed = false;
    kj::Maybe<kj::Promise<void>> watching;
    kj::Maybe<v1::rpc::EventDispatcher::Client> fallback;
  };
  PublicHandle keep(Entry entry) {
    KJ_REQUIRE(last != UINT64_MAX, "public handoff id exhausted");
    PublicHandle handle(queues.control, [](PublicControl& control, uint64_t id) {
      control.entries.erase(id);
    }, ++last);
    entries.emplace(last, kj::mv(entry));
    return handle;
  }
  PublicHandle retain(kj::Own<IngressExecutionPolicy> policy);

  kj::Promise<void> watchCaller(uint64_t id, std::shared_ptr<RequestLease> caller);
  SelectedIngressOwner& owner;
  kj::Timer& timer;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  bool peers;
  kj::Own<ShortObjectAdmission> admission;
  uint64_t last = 0;
  std::unordered_map<uint64_t, Entry> entries;
  LoopEnd<PublicControl> end;
};

class PublicIngress final {
public:
  PublicIngress(PublicQueues queues, kj::Timer& timer, kj::TaskSet::ErrorHandler& errors,
      v1::rpc::SelectedIngress::Client gateway)
      : queues(std::move(queues)), timer(timer), gateway(kj::mv(gateway)), end(*this, this->queues.ingress, timer, errors) {}

  bool hasShortAdmission() const { return queues.shortAdmission; }

  kj::Promise<std::shared_ptr<PeerObjectPreparation>> prepareShort(
      ShortPeerMetadata meta, ExecutionGrantHandoff::Receiver receiver) {
    // Retain the one-shot receiver here. Withdrawal must win before a
    // queued Stop can wake CONTROL, even if it already took the ticket.
    auto decision = co_await end.askWithCancel<ShortDecision>(queues.control,
        [&receiver]() noexcept { receiver.cancel(); },
        [](PublicControl& control, ShortPeerMetadata meta) { return control.admit(kj::mv(meta)); },
        kj::mv(meta));
    auto prepared = std::make_shared<PeerObjectPreparation>();
    prepared->refusal = std::move(decision.first);
    if (decision.second) {
      auto request = gateway.claimRequest();
      request.setId(decision.second.number());
      auto result = co_await request.send();
      KJ_REQUIRE(result.hasDispatcher() && !result.hasControl() && !result.hasHttp(),
          "missing admitted fallback dispatcher");
      prepared->fallback = result.getDispatcher();
    }
    co_return prepared;
  }

  kj::Own<void> registerObject(SelectedIngressRequest& selected,
      const std::shared_ptr<AcceptingIngressAttempt>& attempt) {
    KJ_REQUIRE(last != UINT64_MAX && !selected.objectReceiver);
    const auto id = ++last;
    selected.objectReceiver = id;
    selected.objectGrants = queues.objectGrants;
    KJ_REQUIRE(registry->objects.emplace(id, attempt).second);
    return kj::heap(kj::defer([weak = std::weak_ptr(registry), id] {
      if (auto table = weak.lock()) table->objects.erase(id);
    }));
  }
  kj::Promise<void> offer(uint64_t id, PublicHandle handle, uint64_t ticket) {
    auto it = registry->objects.find(id);
    KJ_REQUIRE(it != registry->objects.end(), "object receiver withdrawn");
    auto attempt = it->second.lock();
    KJ_REQUIRE(attempt != nullptr, "object operation withdrawn");
    // Every retry still requires a fresh grant from the admission owner.
    return attempt->open(ticket, nullptr, kj::none, {}, execution(kj::mv(handle), true))
        .attach(kj::mv(attempt));
  }

  void callerChanged(uint64_t id, bool closed, bool abandoned, int64_t deadlineNanos) {
    auto found = registry->callers.find(id);
    if (found == registry->callers.end()) return;
    if (auto scope = found->second.lock()) {
      if (closed) {
        if (abandoned) scope->abandonAt(timer.now(), 0 * kj::MILLISECONDS);
        scope->close();
      } else {
        const auto start = kj::origin<kj::TimePoint>() + deadlineNanos * kj::NANOSECONDS - REQUEST_DRAIN_LIMIT;
        if (abandoned) scope->abandonAt(start);
        else scope->beginDrainAt(start);
      }
    }
  }
  kj::Promise<void> forward(uint64_t receiver, uint64_t ticket, PublicHandle policy,
      PublicHandle subscription, bool closing, bool closed, bool abandoned, int64_t deadlineNanos) {
    auto it = registry->objects.find(receiver);
    KJ_REQUIRE(it != registry->objects.end(), "binding receiver withdrawn");
    auto attempt = it->second.lock();
    KJ_REQUIRE(attempt != nullptr, "binding operation withdrawn");
    auto scope = std::make_shared<RequestLease>(timer);
    const auto id = subscription.number();
    KJ_REQUIRE(registry->callers.emplace(id, scope).second);
    scope->watchCaller(kj::Promise<void>(kj::NEVER_DONE).attach(
        kj::defer([weak = std::weak_ptr(registry), id] {
          if (auto table = weak.lock()) table->callers.erase(id);
        }), kj::mv(subscription)));
    if (closing || closed) callerChanged(id, closed, abandoned, deadlineNanos);
    return attempt->openPeer(ticket, nullptr, nullptr, false, {}, {}, execution(kj::mv(policy), true),
        std::move(scope)).attach(kj::mv(attempt));
  }

  template <typename Release>
  kj::Promise<PublicResult> prepare(std::shared_ptr<const SelectedIngressRequest> selected,
      const std::shared_ptr<AcceptingIngressAttempt>& attempt, Release release) {
    KJ_REQUIRE(selected->http.has_value() && !selected->isInternalCall() && !selected->grantReturn);
    KJ_REQUIRE(last != UINT64_MAX, "public request id exhausted");
    const auto id = ++last;
    auto [iter, inserted] = attempts.try_emplace(id, Pending{attempt, {}});
    KJ_REQUIRE(inserted);
    KJ_DEFER(attempts.erase(id));
    co_return co_await end.askDelegated<PublicResult>(queues.control, release, iter->second.reply,
        [](PublicControl& control, uint64_t id, std::shared_ptr<const SelectedIngressRequest> request) {
      return control.prepare(id, std::move(request));
    }, id, std::move(selected));
  }
  kj::Promise<void> open(uint64_t id, PublicHandle handle, PublicGrant grant) {
    auto attempt = find(id);
    auto commit = [this, id] {
      auto it = attempts.find(id);
      if (it == attempts.end() || !it->second.attempt->placement().commitLocal()) return false;
      // The accepting loop has the HTTP endpoint. Return only the receipt
      // to CONTROL. Cancellation or a drain cutoff can no longer retry it.
      return it->second.reply.fulfill(PublicResult(Preparation::OPENED_NATIVE, PublicHandle{}, std::nullopt));
    };
    return attempt->open(0, nullptr, kj::none, {}, execution(kj::mv(handle), true), grant.take(), commit)
        .attach(kj::mv(attempt));
  }
  kj::Promise<void> openPeer(uint64_t id, PublicHandle handle, uint64_t ticket) {
    auto attempt = find(id);
    return attempt->openPeer(ticket, nullptr, nullptr, false, {}, {}, execution(kj::mv(handle), true)).attach(kj::mv(attempt));
  }
  std::shared_ptr<PublicExecution> execution(PublicHandle handle, bool watching = false);
  void exited(uint64_t id, kj::Exception error) {
    auto it = registry->watches.find(id);
    if (it != registry->watches.end() && it->second->isWaiting()) it->second->reject(kj::mv(error));
  }
  kj::Promise<capnp::HttpService::Client> takeService(PublicHandle handle) {
    auto take = gateway.claimRequest();
    take.setId(handle.number());
    auto reply = co_await take.send();
    KJ_REQUIRE(reply.hasHttp() && !reply.hasControl(), "public preparation has no service");
    co_return reply.getHttp();
  }

private:
  class Execution;
  struct Pending {
    std::shared_ptr<AcceptingIngressAttempt> attempt;
    LoopEnd<PublicIngress>::LocalReply<PublicResult> reply;
  };
  std::shared_ptr<AcceptingIngressAttempt> find(uint64_t id) {
    auto iter = attempts.find(id);
    KJ_REQUIRE(iter != attempts.end() && iter->second.attempt->placement().pendingPlacement(),
        "ingress preparation withdrawn");
    return iter->second.attempt;
  }
  PublicQueues queues;
  kj::Timer& timer;
  v1::rpc::SelectedIngress::Client gateway;
  uint64_t last = 0;
  // The RPC connection can release an exported attempt after this loop
  // owner has stopped. Teardown only gets a weak view of this table.
  struct Registrations {
    std::unordered_map<uint64_t, std::weak_ptr<RequestLease>> callers;
    std::unordered_map<uint64_t, std::weak_ptr<AcceptingIngressAttempt>> objects;
    std::unordered_map<uint64_t, kj::Own<kj::PromiseFulfiller<void>>> watches;
  };
  std::shared_ptr<Registrations> registry = std::make_shared<Registrations>();
  std::unordered_map<uint64_t, Pending> attempts;
  LoopEnd<PublicIngress> end;
};

// Queue the offer first. Only an exceptional exit needs a message back.
// The watch borrows the policy in the entry and is destroyed before it.
void PublicControl::watch(uint64_t id) {
  auto& record = entries.at(id);
  KJ_REQUIRE(record.watching == kj::none && record.execution.get() != nullptr);
  auto report = [back = queues.ingress, id](kj::Exception&& error) {
    back->send([](PublicIngress& ingress, uint64_t id, kj::Exception error) {
      ingress.exited(id, kj::mv(error));
    }, id, kj::mv(error));
  };
  record.watching = kj::evalNow([&] { return record.execution->watch(); })
      .then([]() -> kj::Promise<void> {
    return KJ_EXCEPTION(DISCONNECTED, "execution exit watch ended without a failure");
  }).eagerlyEvaluate(kj::mv(report));
}

class PublicIngress::Execution final: public PublicExecution,
    public std::enable_shared_from_this<PublicIngress::Execution> {
public:
  Execution(PublicIngress& ingress, PublicHandle handle, bool watching)
      : ingress(ingress), handle(kj::mv(handle)), watching(watching) {}
  kj::Promise<void> watchExit() override {
    // A non-placement delivery returns as the preparation result itself.
    // Register its observer only after that result reached the receiver.
    if (!watching) {
      ingress.queues.control->send([](PublicControl& control, uint64_t id) {
        control.watch(id);
      }, handle.number());
    }
    auto exit = kj::newPromiseAndFulfiller<void>();
    KJ_REQUIRE(ingress.registry->watches.emplace(handle.number(), kj::mv(exit.fulfiller)).second);
    return exit.promise.attach(kj::defer([self = shared_from_this(), weak = std::weak_ptr(ingress.registry),
                                            controlQueue = ingress.queues.control] {
      auto table = weak.lock();
      if (!table) return;
      table->watches.erase(self->handle.number());
      // Only a detached socket can keep the handle after HTTP has ended.
      // For HTTP the handle itself retires the watch with the policy.
      if (self->socket || self->imported) {
        controlQueue->send([](PublicControl& control, uint64_t id) {
          control.stopWatching(id);
        }, self->handle.number());
      }
    }));
  }
  kj::Promise<void> observeRpc(ExecutionRpcEvent event, uint64_t calls, RpcFailures failures) override {
    // STARTED and the final cumulative count use the same FIFO as the
    // grant and handle return. Never race an independent capability import.
    return ingress.end.ask<void>(ingress.queues.control, [](PublicControl& control, uint64_t id,
        ExecutionRpcEvent event, uint64_t calls, RpcFailures failures) {
      auto& record = control.get(id);
      KJ_REQUIRE(!record.upgradeHandedOff, "RPC report after upgrade");
      record.policy->rpcEvent(event, {}, calls);
      for (const auto& [code, count]: failures) record.policy->rpcFailure(code, count);
    }, handle.number(), event, calls, std::move(failures));
  }
  void complete(int64_t at, uint64_t wall) override {
    // FIFO with late failure and the handle's final return. No reply.
    ingress.queues.control->send([](PublicControl& control, uint64_t id, int64_t at, uint64_t wall) {
      control.get(id).complete(at, wall);
    }, handle.number(), at, wall);
  }
  void late(IngressExecutionFailure failure, uint64_t wall) override {
    ingress.queues.control->send([](PublicControl& control, uint64_t id, IngressExecutionFailure failure, uint64_t wall) {
      control.get(id).late(std::move(failure), wall);
    }, handle.number(), std::move(failure), wall);
  }
  kj::Promise<std::optional<OpenedAcceptingWebSocket>> tryOpen(
      std::string protocol, std::weak_ptr<Socket> target) override {
    KJ_REQUIRE(!socket);
    socket = true;
    auto opened = co_await ingress.end.ask<std::optional<OpenedAcceptingWebSocket>>(ingress.queues.control,
        [](PublicControl& control, uint64_t id, std::string protocol, PublicSocketAddress address) {
      return control.get(id).tryOpen(std::move(protocol), [back = control.queues.ingress, address](std::string cause) {
        back->send([](PublicIngress&, PublicSocketAddress address, std::string reason) {
          address.deliverOnIngress(std::move(reason));
        }, address, std::move(cause));
      });
    }, handle.number(), std::move(protocol), PublicSocketAddress(std::move(target)));
    if (!opened) socket = false;
    co_return opened;
  }
  // Terminal observations are immutable and bounded (one transport end and
  // one worker result). They need no acknowledgement. Both arrive before
  // the handle's destruction on the same FIFO, even for an early worker end.
  void terminal(WebSocketPolicyReports::Progress value) override {
    ingress.queues.control->send([](PublicControl& control, uint64_t id, uint64_t through,
        int64_t at, bool closed) { control.progress(id, through, at, closed); },
        handle.number(), value.latest.sequence,
        (value.latest.observedAt - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS, value.closed);
  }
  void decline() override {
    ingress.queues.control->send([](PublicControl& control, uint64_t id) {
      control.get(id).decline();
    }, handle.number());
  }
  kj::Promise<void> progress(WebSocketPolicyReports::Progress value) override {
    return ingress.end.ask<void>(ingress.queues.control, [](PublicControl& control, uint64_t id,
        uint64_t through, int64_t at, bool closed) {
      control.progress(id, through, at, closed);
    }, handle.number(), value.latest.sequence,
        (value.latest.observedAt - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS, value.closed);
  }
  kj::Promise<std::string> limit() override {
    return ingress.end.ask<std::string>(ingress.queues.control, [](PublicControl& control, uint64_t id) {
      return control.limit(id);
    }, handle.number());
  }
  v1::rpc::IngressExecutionControl::Client capability() override {
    if (!imported) {
      auto take = ingress.gateway.claimRequest();
      take.setId(handle.number());
      imported.emplace(take.send().getControl());
    }
    return kj::cp(*imported);
  }
private:
  PublicIngress& ingress;
  PublicHandle handle;
  bool watching;
  bool socket = false;
  std::optional<v1::rpc::IngressExecutionControl::Client> imported;
};

std::shared_ptr<PublicExecution> PublicIngress::execution(PublicHandle handle, bool watching) {
  return std::make_shared<Execution>(*this, kj::mv(handle), watching);
}

bool hasShortAdmission(PublicIngress& ingress) { return ingress.hasShortAdmission(); }

kj::Promise<std::shared_ptr<PeerObjectPreparation>> prepareShortObject(
    PublicIngress& ingress, ShortPeerMetadata meta, ExecutionGrantHandoff::Receiver receiver) {
  return ingress.prepareShort(kj::mv(meta), kj::mv(receiver));
}

kj::Own<void> registerObjectReceiver(PublicIngress& ingress, SelectedIngressRequest& selected,
    const std::shared_ptr<AcceptingIngressAttempt>& attempt) {
  return ingress.registerObject(selected, attempt);
}

kj::Promise<void> PublicControl::offer(std::shared_ptr<const SelectedIngressRequest> selected,
      PreparedIngressExecution execution) {
  auto handle = retain(kj::mv(execution.policy));
  KJ_REQUIRE(bool(handle), "node object policy memory");
  const auto id = handle.number();
  auto& grants = *selected->attempts;
  const auto ticket = grants.put(std::move(execution.grant), memory);
  KJ_DEFER(grants.cancel(ticket));
  // A posted Stop can lose to the queued offer. Withdraw the ticket first.
  auto opening = end.askWithCancel<void>(queues.ingress,
      [mailbox = selected->attempts, ticket]() noexcept { mailbox->cancel(ticket); },
      [](PublicIngress& ingress, uint64_t receiver, PublicHandle handle, uint64_t ticket) {
    return ingress.offer(receiver, kj::mv(handle), ticket);
  }, selected->objectReceiver, kj::mv(handle), ticket);
  watch(id);
  co_await opening;
}

// A returned stream or remote background task can outlive the attempt.
// Its subscription holds only the original caller's close signal. It does
// not hold the policy, HTTP request, JS target or a grant on either loop.
kj::Promise<void> PublicControl::watchCaller(uint64_t id, std::shared_ptr<RequestLease> caller) {
  auto publish = [&] {
    auto state = snapshotCallerLease(timer, *caller);
    queues.ingress->send([](PublicIngress& ingress, uint64_t id, bool closed, bool abandoned, int64_t at) {
      ingress.callerChanged(id, closed, abandoned, at);
    }, id, caller->isClosed(), state.abandoned, state.deadlineNanos);
  };
  if (!caller->isClosing()) {
    co_await caller->whenClosing();
    publish();
  }
  if (!caller->isClosed()) {
    co_await caller->whenClosed();
    publish();
  }
}

kj::Promise<RemotePeerAttemptResult> PublicControl::forward(
    std::shared_ptr<const SelectedIngressRequest> selected, RemotePeerAttempt attempt,
    kj::Own<IngressExecutionPolicy> policy, std::shared_ptr<RequestLease> caller) {
  // No RPC clients in the request or the reply. All placement and refusal
  // decisions, including a fenced retry, stay with the granting owner.
  auto handle = retain(kj::mv(policy));
  auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::BINDING,
      sizeof(Entry) + sizeof(RequestLease) + sizeof(NativeExecutionByteCredit));
  if (!handle || !credit->isAcquired()) {
    co_return RemotePeerAttemptResult{RemotePeerAttemptResult::Outcome::LOCAL_OVERLOAD, std::nullopt,
        "node binding control memory", monotonicTimeMs(), 0, attempt.memberIdentity};
  }
  auto subscription = keep({{}, {}, std::move(credit)});
  const auto id = handle.number();
  const auto callerId = subscription.number();
  auto initial = snapshotCallerLease(timer, *caller);
  const auto member = attempt.memberIdentity;
  const auto start = monotonicTimeMs();
  auto& attempts = selected->peerAttempts();
  const auto ticket = attempts.put(std::move(attempt));
  KJ_DEFER(attempts.cancel(ticket));
  auto opening = end.askWithCancel<void>(queues.ingress,
      [selected, ticket]() noexcept { selected->peerAttempts().cancel(ticket); },
      [](PublicIngress& ingress, uint64_t receiver, uint64_t ticket,
      PublicHandle policy, PublicHandle scope, bool closing, bool closed, bool abandoned, int64_t at) {
    return ingress.forward(receiver, ticket, kj::mv(policy), kj::mv(scope), closing, closed, abandoned, at);
  }, selected->objectReceiver, ticket, kj::mv(handle), kj::mv(subscription), initial.closing, caller->isClosed(),
      initial.abandoned, initial.deadlineNanos);
  entries.at(callerId).watching = watchCaller(callerId, std::move(caller)).eagerlyEvaluate(nullptr);
  watch(id);
  auto error = co_await opening.then([] { return std::string(); },
      [](kj::Exception&& e) { return std::string(e.getDescription().cStr()); });
  auto result = attempts.takeResult(ticket);
  if (!result) co_return RemotePeerAttemptResult{RemotePeerAttemptResult::Outcome::UNCERTAIN, std::nullopt,
      error.empty() ? "remote peer attempt ended without a result" : std::move(error), start, 0, member};
  co_return std::move(*result);
}

// Public roots have no parent caller, props or peer receipt. Those objects
// belong to Binding and durable calls and never cross a mailbox.
class PublicControl::Opener final: public IngressAttemptOpener {
public:
  Opener(PublicControl& control, uint64_t request, const SelectedIngressRequest& selected)
      : control(control), request(request), selected(selected) {}
  kj::Promise<void> open(PreparedIngressExecution execution) override {
    KJ_REQUIRE(selected.attempts->pendingPlacement() &&
        selected.releasedAtNanos->load(std::memory_order_acquire) < 0, "ingress placement caller cancelled");
    auto handle = control.retain(kj::mv(execution.policy));
    KJ_REQUIRE(bool(handle), "node ingress attempt memory");
    PublicGrant grant(std::move(execution.grant), control.memory);
    KJ_REQUIRE(grant.acquired(), "node ingress attempt delivery memory");
    const auto id = handle.number();
    auto opening = control.end.askWithCancel<void>(control.queues.ingress,
        [decision = selected.attempts]() noexcept { decision->endPlacement(); },
        [](PublicIngress& ingress, uint64_t id, PublicHandle handle, PublicGrant grant) {
      return ingress.open(id, kj::mv(handle), std::move(grant));
    }, request, kj::mv(handle), std::move(grant));
    control.watch(id);
    return opening;
  }
  bool supportsPeerAttempts() const override { return control.peers; }
  kj::Promise<RemotePeerAttemptResult> openPeer(
      RemotePeerAttempt attempt, kj::Own<IngressExecutionPolicy> policy) override {
    KJ_REQUIRE(control.peers && (!attempt.object || !attempt.object->socketOffer) &&
        selected.attempts->pendingPlacement() && selected.releasedAtNanos->load(std::memory_order_acquire) < 0);
    auto handle = control.retain(kj::mv(policy));
    if (!handle) {
      co_return RemotePeerAttemptResult{RemotePeerAttemptResult::Outcome::LOCAL_OVERLOAD, std::nullopt,
          "node ingress attempt memory", monotonicTimeMs(), 0, attempt.memberIdentity};
    }
    const auto member = attempt.memberIdentity;
    const auto start = monotonicTimeMs();
    auto& attempts = selected.peerAttempts();
    const auto ticket = attempts.put(std::move(attempt));
    KJ_DEFER(attempts.cancel(ticket));
    const auto id = handle.number();
    auto opening = control.end.ask<void>(control.queues.ingress,
        [](PublicIngress& ingress, uint64_t id, PublicHandle handle, uint64_t ticket) {
      return ingress.openPeer(id, kj::mv(handle), ticket);
    }, request, kj::mv(handle), ticket);
    control.watch(id);
    auto error = co_await opening.then([] { return std::string(); },
        [](kj::Exception&& e) { return std::string(e.getDescription().cStr()); });
    auto result = attempts.takeResult(ticket);
    if (!result) co_return RemotePeerAttemptResult{RemotePeerAttemptResult::Outcome::UNCERTAIN, std::nullopt,
        error.empty() ? "remote peer attempt ended without a result" : std::move(error), start, 0, member};
    co_return std::move(*result);
  }
private:
  PublicControl& control;
  uint64_t request;
  const SelectedIngressRequest& selected;
};

PublicHandle PublicControl::retain(kj::Own<IngressExecutionPolicy> policy) {
  KJ_REQUIRE(policy.get() != nullptr, "prepared execution requires its CONTROL policy");
  auto credit = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::INGRESS,
      sizeof(IngressRecord) + sizeof(Entry) + sizeof(NativeExecutionByteCredit));
  if (!credit->isAcquired()) return {};
  return keep({kj::refcounted<IngressRecord>(kj::mv(policy), std::move(credit)), {}});
}

kj::Promise<std::optional<PublicResult>> PublicControl::prepare(
    uint64_t request, std::shared_ptr<const SelectedIngressRequest> selected) {
  const auto cancelled = [&] { return selected->releasedAtNanos->load(std::memory_order_acquire) >= 0; };
  if (cancelled()) co_return PublicResult(Preparation::CANCELLED, PublicHandle{}, std::nullopt);
  Opener opener(*this, request, *selected);
  auto result = co_await owner.prepareSelectedWithTransport(selected, opener);
  // A local receipt settled the originating question on the accepting
  // thread. This coroutine still finishes placement accounting on CONTROL.
  if (!selected->attempts->endPlacement()) co_return std::nullopt;
  if (cancelled()) co_return PublicResult(Preparation::CANCELLED, PublicHandle{}, std::nullopt);
  if (!result || std::holds_alternative<PreparedIngressHttp>(*result)) {
    auto service = result ? kj::heap<SelectedRequestService>(owner, std::move(selected),
        kj::mv(std::get<PreparedIngressHttp>(*result).service))
        : kj::heap<SelectedRequestService>(owner, std::move(selected));
    co_return PublicResult(result ? Preparation::PREPARED_HTTP : Preparation::COMPATIBILITY,
        keep({{}, kj::mv(service)}), std::nullopt);
  }
  if (std::holds_alternative<PreparedIngressOpened>(*result)) {
    co_return PublicResult(Preparation::OPENED_NATIVE, PublicHandle{}, std::nullopt);
  }
  auto& native = std::get<PreparedIngressExecution>(*result);
  auto handle = retain(kj::mv(native.policy));
  if (handle) {
    PublicGrant grant(std::move(native.grant), memory);
    if (grant.acquired()) co_return PublicResult(Preparation::NATIVE, kj::mv(handle), std::move(grant));
  }
  co_return PublicResult(Preparation::CAPACITY, PublicHandle{}, std::nullopt);
}


class SelectedGateway final: public v1::rpc::SelectedIngress::Server {
public:
  SelectedGateway(SelectedIngressOwner& owner, capnp::HttpOverCapnpFactory& factory,
      std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
      BindingPreparationOwner* bindingOwner,
      std::function<v1::rpc::PeerControl::Client()> createPeerControl = {}, PublicControl* direct = nullptr)
      : owner(owner), factory(factory), mailbox(std::move(mailbox)), memory(std::move(memory)),
        bindingOwner(bindingOwner), createPeerControl(std::move(createPeerControl)), direct(direct) {}
  kj::Promise<void> claim(ClaimContext context) override {
    KJ_REQUIRE(direct != nullptr, "no forwarding loop on this gateway");
    direct->claim(context.getParams().getId(), context.getResults(), factory);
    return kj::READY_NOW;
  }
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
    // We won the handoff. No transport-side cancellation can settle this
    // reservation now. Release any uncommitted credit on every exit.
    KJ_DEFER(if (selected && selected->bindingDebit) selected->bindingDebit->cancel());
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
    KJ_REQUIRE(direct == nullptr, "public listeners use the local handoff");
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
  PublicControl* direct;
};

class AcceptingIngressWebSocket final: public std::enable_shared_from_this<AcceptingIngressWebSocket>,
    public NativeSocketEndpoint, public PublicExecution::Socket, private OrdinaryWebSocketTransport::Completion {
  using Control = v1::rpc::IngressExecutionControl;
  using Local = std::shared_ptr<PublicExecution>;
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
  AcceptingIngressWebSocket(IngressExecutionHttp& policy, std::shared_ptr<Reports> reports, kj::Timer& timer,
      kj::TaskSet& background, std::shared_ptr<NativeExecutionByteBudget> memory,
      AcceptingWebSocketReports* socketReports, CreateManagedOwner createOwner)
      : reports(std::move(reports)), timer(timer), background(background),
        memory(std::move(memory)), socketReports(socketReports), createOwner(std::move(createOwner)) {
    // Keep only the selected path. A Cap'n Proto Client(nullptr) owns a
    // broken capability and its exception, even if no RPC is ever sent.
    if (auto local = policy.publicExecution()) route = std::move(local);
    else route = policy.socketControl();
  }

  // A Worker can finish its fetch handler before CONTROL and the public 101
  // have completed. Never acknowledge the transfer until both have committed.
  kj::Promise<bool> adoptSocket(Lease::SocketOwner::Client owner) override {
    if (decision == Decision::DECLINED) return false;
    endpointOwner = kj::mv(owner);
    if (decision == Decision::COMMITTED) return true;
    auto ready = kj::newPromiseAndFulfiller<bool>();
    adoption = kj::mv(ready.fulfiller);
    return kj::mv(ready.promise);
  }
  void endSocket(Lease::SocketEnd end) override {
    if (workerEnd != Reports::WorkerEnd::PENDING) return;
    if (end == Lease::SocketEnd::COMPLETED) return settled(nullptr);
    auto error = end == Lease::SocketEnd::DISCONNECTED
        ? KJ_EXCEPTION(DISCONNECTED, "WebSocket endpoint disconnected")
        : KJ_EXCEPTION(FAILED, "WebSocket endpoint failed");
    settled(&error);
  }
  void httpSettled(const kj::Exception* error) {
    if (workerEnd != Reports::WorkerEnd::PENDING) return;
    if (!error && endpointOwner != kj::none && decision == Decision::COMMITTED) return;
    settled(error);
  }
  void decline() {
    // The reservation belongs to CONTROL. Do not wait for the HTTP body or
    // end the request lease when only the upgrade decision is final.
    KJ_IF_SOME(local, route.tryGet<Local>()) { return local->decline(); }
    background.add(route.get<Control::Client>().declineWebSocketRequest().send().ignoreResult());
  }

  kj::Promise<void> run(kj::HttpService::Response& response, kj::HttpHeaders headers, kj::Own<kj::WebSocket> worker,
      const std::function<void(int64_t)>& completed, HttpRelayUpgrade& upgrade, kj::TaskSet* connections) {
    KJ_DEFER(if (decision == Decision::PENDING) decide(false));
    auto publicHeaders = headers.cloneShallow();
    publicHeaders.clear();
    std::string protocol;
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
      if (strcasecmp(name.cStr(), "sec-websocket-protocol") == 0) protocol.assign(value.begin(), value.size());
      publicHeaders.addPtrPtr(name, value);
    });
    std::optional<OpenedAcceptingWebSocket> opened;
    if (route.is<Local>() && !handoffNonce) {
      opened = co_await route.get<Local>()->tryOpen(protocol, weak_from_this());
    }
    if (!opened) {
      // Import only for a transferable socket or a non-local registration.
      KJ_IF_SOME(local, route.tryGet<Local>()) { route = local->capability(); }
      auto open = route.get<Control::Client>().openWebSocketRequest();
      open.setOwner(kj::heap<SocketCommands<AcceptingIngressWebSocket>>(weak_from_this()));
      open.setProtocol(protocol.c_str());
      if (handoffNonce && validWebSocketHandoffNonce(*handoffNonce)) {
        open.setHandoffNonce(kj::str(kj::arrayPtr(handoffNonce->data(), handoffNonce->size())));
      }
      auto result = co_await open.send();
      opened = OpenedAcceptingWebSocket{result.getInvocationId().cStr(), result.getHandoffAllowed(),
          result.getExecution(), result.getWaitForPeerPump()};
    }
    auto invocation = std::move(opened->invocation);
    KJ_REQUIRE(!invocation.empty(), "accepting WebSocket commit has no invocation");
    kj::Own<kj::WebSocket> client;
    kj::Maybe<kj::Promise<void>> released;
    KJ_DEFER(if (adopted) { adopted->detach(); adopted.reset(); });
    KJ_DEFER(if (!upgrade.owner && !settledOrdinary) settle(); retiring.reset());
    bool observing = opened->execution && socketReports != nullptr;
    if (observing) socketReports->open(invocation, reports);
    KJ_DEFER(if (observing && !upgrade.owner) socketReports->close(invocation));
    // Only a public, locally executing ordinary socket can leave this HTTP
    // request. A managed handoff may still need the original delivery path.
    if (connections && observing && !handoffNonce && !opened->handoffAllowed) {
      KJ_IF_SOME(transfer, response.tryDetachWebSocket(publicHeaders)) {
        // CONTROL can start draining even before the client reads its 101.
        // A stalled HTTP write must not hold the accepting loop indefinitely.
        auto closing = kj::newPromiseAndFulfiller<void>();
        closingHandshake = kj::mv(closing.fulfiller);
        KJ_DEFER(closingHandshake = nullptr);
        if (closeCause) closingHandshake->fulfill();
        auto cutoff = closing.promise.then([this]() -> kj::Promise<kj::Own<kj::WebSocket>> {
          co_await timer.atTime(KJ_ASSERT_NONNULL(closeDeadline));
          KJ_FAIL_REQUIRE("WebSocket upgrade timed out during shutdown");
        });
        client = co_await kj::mv(transfer).exclusiveJoin(kj::mv(cutoff));
        if (completed) completed((timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
        createOwner = {};
        if (closeDeadline == kj::none && kj::dynamicDowncastIfAvailable<IngressWorkerSocket>(*worker) != kj::none) {
          prepareDirect(upgrade, *connections, kj::mv(client), kj::mv(worker), invocation);
        } else {
          upgrade.lifetime = ownConnection(kj::mv(client), kj::mv(worker), invocation);
        }
        upgrade.owner = connections;
        decide(true);
        co_return;
      }
    }
    decide(false);
    client = response.acceptWebSocket(publicHeaders);
    if (completed) completed((timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
    const bool execution = opened->execution;
    kj::Maybe<kj::Promise<void>> peerPump;
    auto& gateway = *client;
    if (opened->handoffAllowed && createOwner) {
      KJ_REQUIRE(handoffNonce.has_value() && validWebSocketHandoffNonce(*handoffNonce));
      adopted = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
      adopted->socket = kj::mv(client);
      if (opened->waitForPeerPump) {
        auto started = kj::newPromiseAndFulfiller<void>();
        adopted->peerPump = kj::mv(started.fulfiller);
        peerPump = kj::mv(started.promise);
      }
      auto lifetime = kj::newPromiseAndFulfiller<void>();
      adopted->released = kj::mv(lifetime.fulfiller);
      released = kj::mv(lifetime.promise);
    }
    startTransport(gateway, *worker, execution);
    co_await runTransport();
    if (!retiring) co_return;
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
    using End = Reports::WorkerEnd;
    workerEnd = !error ? End::COMPLETED :
        error->getType() == kj::Exception::Type::DISCONNECTED ? End::DISCONNECTED : End::FAILED;
    if (transport || adopted || settledOrdinary) publishWorkerEnd();
    if (transport) transport->innerSettled(error != nullptr);
    if (settlement.get() && settlement->isWaiting()) settlement->fulfill();
  }

private:
  enum class Decision { PENDING, COMMITTED, DECLINED };
  Decision decision = Decision::PENDING;
  kj::Own<kj::PromiseFulfiller<bool>> adoption;
  kj::Maybe<Lease::SocketOwner::Client> endpointOwner;
  void decide(bool accepted) {
    decision = accepted ? Decision::COMMITTED : Decision::DECLINED;
    if (!accepted) endpointOwner = kj::none;
    if (adoption.get() && adoption->isWaiting()) adoption->fulfill(kj::mv(accepted));
    adoption = nullptr;
  }
  // A local stream lives in the accepting loop's existing registration.
  // Only setup (when still pending) and termination enter the task set.
  struct Direct {
    std::shared_ptr<AcceptingIngressWebSocket> socket;
    kj::Own<kj::WebSocket> client, worker;
    kj::Canceler setup;
    Direct(std::shared_ptr<AcceptingIngressWebSocket> socket, kj::Own<kj::WebSocket> client,
        kj::Own<kj::WebSocket> worker)
        : socket(std::move(socket)), client(kj::mv(client)), worker(kj::mv(worker)) {}
    ~Direct() noexcept(false) {
      socket->ownedKey = nullptr;
      socket->direct = nullptr;
      setup.cancel("local WebSocket ended");
      if (socket->transport) socket->transport->stopOwned();
      if (!socket->settledOrdinary) socket->settle();
    }
  };
  Direct* direct = nullptr;  // Borrowed only while the accepting registration owns the streams.
  const std::string* ownedKey = nullptr;
  kj::TaskSet* ownerTasks = nullptr;
  void prepareDirect(HttpRelayUpgrade& upgrade, kj::TaskSet& tasks,
      kj::Own<kj::WebSocket> client, kj::Own<kj::WebSocket> worker, const std::string& invocation) {
    auto streams = kj::heap<Direct>(shared_from_this(), kj::mv(client), kj::mv(worker));
    auto rollback = kj::defer([registry = socketReports, invocation] { registry->close(invocation); });
    upgrade.adopt = [this, rollback = kj::mv(rollback), streams = kj::mv(streams), invocation,
                        &tasks](kj::Maybe<kj::Promise<void>> setup) mutable {
      auto& endpoint = KJ_ASSERT_NONNULL(kj::dynamicDowncastIfAvailable<IngressWorkerSocket>(*streams->worker));
      startTransport(*streams->client, endpoint, true);
      KJ_IF_SOME(call, setup) {
        tasks.add(streams->setup.wrap(kj::mv(call)).catch_([weak = weak_from_this()](kj::Exception&& error) {
          if (auto owner = weak.lock(); owner && owner->ownedKey) owner->httpSettled(&error);
        }));
      }
      ownerTasks = &tasks;
      transport->startOwned(endpoint, *this);
      direct = streams.get();
      ownedKey = &socketReports->adopt(invocation, kj::mv(streams));
      rollback.cancel();
    };
  }
  void transportEnded() override {
    // A close callback may still be on the stack of the final sender.
    // Defer both joining the two results and removing our registration.
    auto close = kj::defer([self = shared_from_this()] {
      if (self->ownedKey) self->socketReports->close(*self->ownedKey);
    });
    ownerTasks->add(kj::evalLater([this]() -> kj::Promise<void> {
      if (!direct) return kj::READY_NOW;  // Shutdown already stopped the transport.
      return transport->drainOwned();
    }).then([this]() -> kj::Promise<void> {
      if (!direct) return kj::READY_NOW;
      transport->stopOwned();
      return finishTransport();
    }).attach(kj::mv(close)));
  }

  // Attach the stream owners to the transport's own end signal. No second
  // lifetime task, HTTP input or borrowed caller state survives this return.
  kj::Promise<void> ownConnection(kj::Own<kj::WebSocket> client, kj::Own<kj::WebSocket> worker,
      std::string invocation) {
    auto& gateway = *client;
    auto& upstream = *worker;
    auto release = kj::defer([self = shared_from_this(), invocation = std::move(invocation),
        client = kj::mv(client), worker = kj::mv(worker)] {
      self->socketReports->close(invocation);
      // Cancel the transport, including any pending close writer, before
      // releasing either stream. This also runs on loop teardown.
      if (!self->settledOrdinary) self->settle();
    });
    startTransport(gateway, upstream, true);
    auto lifetime = runTransport(true);
    KJ_IF_SOME(deadline, closeDeadline) {
      lifetime = kj::mv(lifetime).exclusiveJoin(timer.atTime(deadline));
    }
    return lifetime.attach(kj::mv(release));
  }
  void startTransport(kj::WebSocket& gateway, kj::WebSocket& worker, bool execution) {
    transport = std::make_unique<OrdinaryWebSocketTransport>(timer, gateway, worker, execution, !execution,
        OrdinaryWebSocketTransport::Hooks{.message = [this](WebSocketFrameObservation event) { publish(event); },
          .lookupLimit = [this]() -> kj::Promise<std::string> {
            KJ_IF_SOME(local, route.tryGet<Local>()) { co_return co_await local->limit(); }
            const auto reply = co_await route.get<Control::Client>().webSocketLimitRequest().send();
            co_return reply.getCode().cStr();
          },
          .propagateAbruptClose = true, .receiveBudget = std::move(memory), .budgetWorkerReceive = true,
          .preserveHandoffReads = adopted != nullptr});
    startup.notify();
    if (workerEnd != Reports::WorkerEnd::PENDING) {
      publishWorkerEnd();
      transport->innerSettled(workerEnd != Reports::WorkerEnd::COMPLETED);
    }
    if (closeCause) transport->goAway(*closeCause);
  }
  kj::Promise<void> runTransport(bool detached = false) {
    auto running = detached ? transport->runOwned() : transport->run();
    return running.then([this] { return finishTransport(); });
  }
  // Only closing sockets need a settlement wait or a grace period.
  kj::Promise<void> finishTransport() {
    if (retiring) co_return;
    const auto& state = transport->state();
    if (state.innerClosed && state.outerClosed && !state.closeGraceExpired && workerEnd == Reports::WorkerEnd::PENDING) {
      const bool publicDone = state.publicCloseWritten && !state.outerBroken &&
          !state.innerBroken && state.cause.empty();
      // Publish the actual close before waiting. Completing socketWork
      // cancels the backend HTTP request. On ingress that also cancels
      // the peer relay while it is settling the native close handler.
      // Bound the wait on both legs, even if the peer never returns.
      settle();
      // The public handshake finished. settle() destroyed the transport
      // borrowing the client, so the fd can be released as well.
      // The registration still owns the Worker stream and its pending result.
      if (publicDone && direct) direct->client = nullptr;
      auto done = kj::newPromiseAndFulfiller<void>();
      settlement = kj::mv(done.fulfiller);
      co_await kj::mv(done.promise).exclusiveJoin(
          timer.afterDelay(OrdinaryWebSocketTransport::CLOSE_GRACE_MS * kj::MILLISECONDS));
      if (workerEnd == Reports::WorkerEnd::PENDING) {
        workerEnd = Reports::WorkerEnd::TIMED_OUT;
        publishWorkerEnd();
      }
    }
  }
  void goAway(std::string cause) override {
    if (closeCause) return;
    closeCause = std::move(cause);
    if (transport) {
      transport->goAway(*closeCause);
    } else {
      closeDeadline = timer.now() + OrdinaryWebSocketTransport::CLOSE_GRACE_MS * kj::MILLISECONDS;
      if (closingHandshake.get() && closingHandshake->isWaiting()) closingHandshake->fulfill();
    }
  }
  void publish(WebSocketFrameObservation frame) {
    if (reportFailed || !reports->publish(frame)) return;
    // Only a locally adopted endpoint with a shared account can publish
    // without another control call. Close and worker termination always notify.
    if (ownedKey && endpointOwner != kj::none && reports->sharedProgress()) return;
    notify();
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
        KJ_IF_SOME(local, route.tryGet<Local>()) {
          co_await local->progress(snapshot);
        } else {
          auto request = route.get<Control::Client>().webSocketProgressRequest();
          request.setThrough(snapshot.latest.sequence);
          request.setObservedAtNanos((snapshot.latest.observedAt - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
          request.setClosed(snapshot.closed);
          co_await request.send();
        }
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
  void publishWorkerEnd() {
    // The worker may finish while openWebSocket or the 101 write is pending.
    if (workerEnd == Reports::WorkerEnd::PENDING || reports->workerEnd() == workerEnd) return;
    reports->workerEnded(workerEnd);
    notifyTerminal();
  }
  void notifyTerminal() {
    // Other paths can still have a coalesced progress call in flight or a
    // remote policy. Keep their single-flight protocol and failure handling.
    // The registry erases ownedKey before the final notification during
    // teardown. The execution handle still owns the ordinary registration.
    if (!sending && !reportFailed && decision == Decision::COMMITTED && endpointOwner != kj::none) {
      KJ_IF_SOME(local, route.tryGet<Local>()) {
        return local->terminal(reports->acceptingSnapshot());
      }
    }
    notify();
  }
  void settle() {
    settledOrdinary = true;
    publishWorkerEnd();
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
    if (reports->close(terminal)) notifyTerminal();
  }

  kj::OneOf<Local, Control::Client> route;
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
  kj::Maybe<kj::TimePoint> closeDeadline;
  kj::Own<kj::PromiseFulfiller<void>> closingHandshake;
  bool sending = false, reportFailed = false;
  Reports::WorkerEnd workerEnd = Reports::WorkerEnd::PENDING;
};

HttpRelayHooks acceptingIngressHooks(IngressExecutionHttp& policy, const OpenEvent& opened,
    const std::shared_ptr<WebSocketPolicyReports>& reports, const kj::HttpHeaders& requestHeaders,
    kj::HttpService::Response& response, kj::Timer& timer, kj::TaskSet& background,
    const std::shared_ptr<NativeExecutionByteBudget>& memory, AcceptingWebSocketReports* socketReports,
    CreateManagedOwner createOwner, kj::TaskSet* connections) {
  auto hooks = policy.hooks();
  if (requestHeaders.isWebSocket()) {
    KJ_REQUIRE(reports != nullptr, "native preparation has no WebSocket observation window");
    auto socket = std::make_shared<AcceptingIngressWebSocket>(policy, reports, timer, background,
        memory, socketReports, std::move(createOwner));
    if (connections) {
      if (auto attempt = opened.ordinary.lock()) {
        attempt->socket = socket;
        hooks.nativeSocket = true;
        hooks.bind = IngressWorkerSocket::bind;
      }
    }
    hooks.transferCall = connections != nullptr;
    hooks.headers = [socket](unsigned int) { socket->decline(); };
    hooks.webSocket = [socket, &response, connections, completed = opened.responseCompleted](kj::HttpHeaders headers,
        kj::Own<kj::WebSocket> worker, HttpRelayUpgrade& upgrade) {
      return socket->run(response, kj::mv(headers), kj::mv(worker), completed, upgrade, connections);
    };
    hooks.webSocketSettled = [socket](const kj::Exception* error) { socket->httpSettled(error); };
  }
  return hooks;
}

struct WireResult {
  resident_http::Outcome outcome = resident_http::Outcome::UNCERTAIN;
  std::string feature;
  bool sent = false;
  bool pending = false;
  bool released = false;
};

kj::Promise<void> receiveWire(kj::AsyncIoStream& stream, kj::HttpService::Response& out,
                              const kj::HttpHeaderTable& table, WireResult& result, resident_http::Report& epoch) {
  constexpr size_t prefix = 5;
  constexpr size_t maxPayload = resident_http::FRAME_PAYLOAD;
  constexpr size_t maxHead = resident_http::MAX_RESPONSE_HEAD;
  std::vector<kj::byte> partial;
  kj::byte buffer[prefix + maxPayload];
  size_t pos = 0, limit = 0;
  kj::Own<kj::AsyncOutputStream> body;
  auto abortIncomplete = kj::defer([&body] {
    if (body.get()) body->abortWrite(KJ_EXCEPTION(DISCONNECTED, "incomplete worker response"));
  });
  uint64_t remaining = UINT64_MAX;
  result = {};

  for (;;) {
    // Read ahead within one bounded buffer. A short H + body + Z fits in one read.
    if (limit - pos < prefix) {
      size_t kept = limit - pos;
      if (kept != 0) std::memmove(buffer, buffer + pos, kept);
      pos = 0;
      auto n = co_await stream.tryRead(buffer + kept, prefix - kept, sizeof(buffer) - kept);
      limit = kept + n;
      KJ_REQUIRE(limit >= prefix, "missing response frame");
    }
    auto tag = buffer[pos++];
    uint32_t size;
    std::memcpy(&size, buffer + pos, sizeof(size));
    pos += sizeof(size);
    KJ_REQUIRE(size <= maxPayload, "oversized response frame");
    using resident_http::Outcome;
    const auto outcome = static_cast<Outcome>(tag);
    KJ_REQUIRE(partial.empty() || tag == 'h' || tag == 'H', "incomplete response head");
    if (outcome == Outcome::UNSUPPORTED) {
      KJ_REQUIRE(!result.sent && size <= resident_http::MAX_FEATURE && limit - pos <= size,
                 "invalid unsupported-operation result");
      result.feature.resize(size);
      const size_t have = limit - pos;
      if (have) std::memcpy(result.feature.data(), buffer + pos, have);
      if (have < size) {
        co_await stream.read(kj::arrayPtr(result.feature.data() + have, size - have).asBytes());
      }
      KJ_REQUIRE(std::all_of(result.feature.begin(), result.feature.end(),
          [](unsigned char ch) { return ch >= ' ' && ch <= '~'; }), "invalid feature name");
      result.outcome = outcome;
      co_return;
    }
    if (resident_http::refused(outcome) || outcome == Outcome::UNCERTAIN ||
        outcome == Outcome::CPU || outcome == Outcome::MEMORY || outcome == Outcome::PRESSURE) {
      KJ_REQUIRE(!result.sent && size == 0 && pos == limit, "worker failed after HTTP headers");
      result.outcome = outcome;
      co_return;
    }
    if (outcome == Outcome::COMPLETE || outcome == Outcome::DRAINING) {
      KJ_REQUIRE(result.sent && size == 0, "unexpected response end");
      KJ_REQUIRE(remaining == 0 || remaining == UINT64_MAX, "truncated response body");
      result.pending = outcome == Outcome::DRAINING;
      // Never wait for F here. The caller owns the stream until the worker is released.
      if (pos != limit) {
        KJ_REQUIRE(result.pending && limit - pos == 1 && buffer[pos] == 'F',
                   "unexpected bytes after response end");
        result.released = true;
      }
      abortIncomplete.cancel();
      co_return;
    }
    KJ_REQUIRE(((tag == 'h' || tag == 'H') && !result.sent) || (tag == 'B' && result.sent),
               "unexpected response frame");
    if (limit - pos < size) {
      size_t kept = limit - pos;
      if (kept != 0) std::memmove(buffer, buffer + pos, kept);
      pos = 0;
      auto n = co_await stream.tryRead(buffer + kept, size - kept, sizeof(buffer) - kept);
      limit = kept + n;
      KJ_REQUIRE(limit >= size, "truncated response frame");
    }
    auto p = buffer + pos;
    pos += size;
    auto end = buffer + pos;
    if (tag == 'h' || !partial.empty()) {
      // Grow only for bytes we actually received. A continuation is always a
      // full frame. The final H completes the head before send() can run.
      KJ_REQUIRE(size > 0 && size <= maxHead - partial.size(), "invalid response head size");
      partial.insert(partial.end(), p, end);
      if (tag == 'h') {
        KJ_REQUIRE(size == maxPayload && partial.size() < maxHead, "invalid header continuation");
        continue;
      }
      p = partial.data();
      end = p + partial.size();
    }
    if (tag == 'H') {
      KJ_REQUIRE(end - p >= 14 + sizeof(uint64_t), "truncated response head");
      auto headEnd = end;
      uint64_t observed;
      std::memcpy(&observed, p, sizeof(observed));
      p += sizeof(observed);
      KJ_REQUIRE(observed > 0 && observed <= epoch.sent.load());

      uint16_t status;
      std::memcpy(&status, p, sizeof(status));
      p += sizeof(status);
      std::memcpy(&remaining, p, sizeof(remaining));
      p += sizeof(remaining);
      KJ_REQUIRE(status >= 100 && status <= 599, "invalid response status");
      auto readText = [&]() -> kj::StringPtr {
        uint16_t shortLength;
        KJ_REQUIRE(static_cast<size_t>(headEnd - p) >= sizeof(shortLength), "missing field length");
        std::memcpy(&shortLength, p, sizeof(shortLength));
        p += sizeof(shortLength);
        uint32_t length = shortLength;
        if (shortLength == UINT16_MAX) {
          KJ_REQUIRE(static_cast<size_t>(headEnd - p) >= sizeof(length), "missing extended length");
          std::memcpy(&length, p, sizeof(length));
          p += sizeof(length);
          KJ_REQUIRE(length >= UINT16_MAX, "invalid extended length");
        }
        KJ_REQUIRE(static_cast<size_t>(headEnd - p) >= length, "invalid response field length");
        // Reuse one byte of the length prefix to make room for the NUL required
        // by StringPtr. send() consumes all header views before we reuse buffer.
        auto text = reinterpret_cast<char*>(p - 1);
        std::memmove(text, p, length);
        text[length] = '\0';
        p += length;
        KJ_REQUIRE(std::memchr(text, '\0', length) == nullptr && std::memchr(text, '\r', length) == nullptr &&
                       std::memchr(text, '\n', length) == nullptr,
                   "invalid response field");
        return kj::StringPtr(text, length);
      };
      auto statusText = readText();
      kj::HttpHeaders headers(table);
      for (;;) {
        auto name = readText();
        if (name.size() == 0) break;
        headers.addPtrPtr(name, readText());
      }
      kj::Maybe<uint64_t> expected;
      if (remaining != UINT64_MAX) {
        KJ_REQUIRE(static_cast<uint64_t>(end - p) <= remaining, "response exceeds content length");
        expected = remaining;
      }
      KJ_REQUIRE(partial.empty() || p == end, "unexpected body in a fragmented head");
      result.sent = true;
      body = out.send(status, statusText, headers, expected);
      if (!partial.empty()) {
        std::vector<kj::byte>().swap(partial);
        continue;
      }
    }
    size_t count = end - p;
    if (remaining != UINT64_MAX) {
      KJ_REQUIRE(count <= remaining, "response exceeds content length");
      remaining -= count;
    }
    if (count != 0) co_await body->write(kj::arrayPtr(static_cast<const kj::byte*>(p), count));
  }
}

// Activity belongs to the native registration until the worker settles its
// background work, even if the foreground HTTP client disconnects.
struct ResidentRun {
  std::shared_ptr<resident_http::Channel> channel;
  NativeRpcSession::Use registration;
  std::shared_ptr<NativeExecutionTransport> transport;
  std::unique_ptr<resident_http::DirectCall> call;

  ResidentRun(std::shared_ptr<resident_http::Channel> channel, NativeRpcSession::Use registration,
              std::shared_ptr<NativeExecutionTransport> transport)
      : channel(std::move(channel)), registration(std::move(registration)), transport(std::move(transport)) {}
  ResidentRun(ResidentRun&&) = default;
  ~ResidentRun() {
    if (channel) {
      call.reset();
      --channel->admission->running;
    }
  }
  static kj::Promise<void> cancel(resident_http::Stream peer, ResidentRun lifetime) {
    lifetime.call->beginDrain(monotonicTimeMs(), true);
    peer->shutdownWrite();
    kj::NullStream sink;
    co_await lifetime.transport->timer->timeoutAfter(REQUEST_DRAIN_LIMIT, peer->pumpTo(sink));
  }
  static kj::Promise<void> drain(resident_http::Stream peer, ResidentRun lifetime) {
    lifetime.call->beginDrain(monotonicTimeMs());
    char end;
    co_await lifetime.transport->timer->timeoutAfter(REQUEST_DRAIN_LIMIT, peer->read(kj::arrayPtr(&end, 1).asBytes()));
    KJ_REQUIRE(end == 'F');
    lifetime.channel->park(kj::mv(peer));
  }
};

struct CycleIds {
  char text[64];
  void generate() {
    unsigned char random[32];
    KJ_REQUIRE(RAND_bytes(random, sizeof(random)) == 1);
    constexpr char digits[] = "0123456789abcdef";
    for (unsigned i = 0; i < 32; ++i) {
      text[2 * i] = digits[random[i] >> 4];
      text[2 * i + 1] = digits[random[i] & 15];
    }
  }
};

inline std::string encodeRun(uint64_t resident, uint64_t handle, uint64_t deadline, uint32_t allowance,
                             const CycleIds& ids, const std::string& host, kj::StringPtr url,
                             const kj::HttpHeaders& headers) {
  constexpr uint16_t compact = 85;
  constexpr size_t front = 4 + 8 + 2 + compact;
  constexpr size_t max = 16384;
  constexpr std::string_view scheme = "http://";
  if (host.size() > max || url.size() > max) return {};
  size_t targetSize = scheme.size() + host.size() + url.size();
  if (front + 2 + targetSize > max) return {};
  std::string frame;
  frame.reserve(front + targetSize + 128);
  frame.resize(front);
  auto* p = frame.data();
  memcpy(p + 4, &resident, 8);
  memcpy(p + 12, &compact, 2);
  p[14] = '@';
  memcpy(p + 15, &handle, 8);
  memcpy(p + 23, &deadline, 8);
  memcpy(p + 31, &allowance, 4);
  memcpy(p + 35, ids.text, 64);
  auto length = [&](uint16_t n) { frame.append(reinterpret_cast<const char*>(&n), 2); };
  length(static_cast<uint16_t>(targetSize));
  frame.append(scheme.data(), scheme.size());
  frame.append(host);
  frame.append(url.cStr(), url.size());
  bool tooLarge = false;
  auto add = [&](kj::StringPtr text) {
    if (tooLarge || text.size() > max || frame.size() + 2 + text.size() > max) {
      tooLarge = true;
      return;
    }
    length(static_cast<uint16_t>(text.size()));
    frame.append(text.cStr(), text.size());
  };
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    add(name);
    add(value);
  });
  if (tooLarge) return {};
  uint32_t size = frame.size() - 4;
  memcpy(frame.data(), &size, 4);
  return frame;
}

class ForwardingService final: public kj::HttpService, public kj::HttpServerCallbacks, public kj::HttpServerErrorHandler {
public:
  ForwardingService(PublicIngress& direct, v1::rpc::SelectedIngress::Client gateway, capnp::HttpOverCapnpFactory& factory,
      const IngressRoutingPublication* routing, std::shared_ptr<SelectedIngressMailbox> mailbox,
      std::shared_ptr<InvocationSocketBudget> sockets, std::shared_ptr<NativeExecutionByteBudget> memory,
      const std::atomic<bool>& draining, std::atomic<uint64_t>& refusals, std::optional<kj::HttpHeaderId> loopHeader, unsigned loop,
      bool preparesNative, NativeExecutionOwner& native, kj::Timer& timer, kj::TaskSet& background,
      const kj::HttpHeaderTable& errorHeaders, PeerSessionPool* peerSessions,
      std::atomic<uint64_t>* peerSent, std::atomic<uint64_t>* peerReceived,
      AcceptingWebSocketReports& socketReports, kj::TaskSet& connections, AssetLayer* assets, kj::ForkedPromise<void> assetCutoff,
      const catalog::ResidentAssets* residentAssets)
      : direct(direct), gateway(kj::mv(gateway)), factory(factory), mailbox(std::move(mailbox)),
        sockets(std::move(sockets)), memory(std::move(memory)),
        owner(factory.capnpToKj(this->gateway.controlRequest().send().getHttp())),
        draining(draining), refusals(refusals), loopHeader(loopHeader), loopId(kj::str(loop)),
        preparesNative(preparesNative), native(native), timer(timer), background(background),
        errorHeaders(errorHeaders), peerSessions(peerSessions), peerSent(peerSent), peerReceived(peerReceived),
        socketReports(socketReports), connections(connections), assets(assets), assetCutoff(kj::mv(assetCutoff)), residentAssets(residentAssets) {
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
    // A miss is free to take ordinary admission only until the first send.
    // Once submitted, neither a disconnect nor a refusal triggers a replay.
    const auto target = std::string_view(url.cStr(), url.size());
    // CONTROL closes the shared ingress budget before notifying this loop.
    // Only the acquired credit covers the interval up to direct admission.
    // A draining arrival must still receive the normal gateway refusal.
    if (wait.waiting() && policyMemory && !reader && residentAssets && !resident_http::installed.empty() &&
        method == kj::HttpMethod::GET && target.starts_with('/') && !headers.isWebSocket() &&
        body.tryGetLength().orDefault(1) == 0) {
      KJ_IF_SOME(raw, headers.get(kj::HttpHeaderId::HOST)) {
        bool expired = false;
        auto match =
            residentAssets->matchGet(std::string_view(raw.cStr(), raw.size()), target.substr(0, target.find('?')),
                                     (timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS, expired);
        if (match) {
          auto& index = resident_http::installed;
          auto found = index.find(match->route);
          if (found != index.end()) {
            auto session = found->second.session.lock();
            auto transport = found->second.transport.lock();
            auto channel = session ? session->residentHttp : nullptr;
            if (!channel || channel->bus->dead || !transport || transport->destination->isRetired() ||
                session->isDraining() || session->residentInstance(match->route) != channel->report->resident) {
              index.erase(found);
            } else if (channel->report->available.load() && channel->admission->ready.load() &&
                       !draining.load(std::memory_order_acquire) &&
                       match->subrequests == channel->report->allowance) {
              auto host = ingressHost(raw.cStr());
              CycleIds ids;
              ids.generate();
              const auto now = uint64_t(monotonicTimeMs());
              const auto deadline = now + match->ttl;
              auto frame = encodeRun(channel->report->resident, channel->session, deadline, match->subrequests,
                                     ids, host, url, headers);
              if (!host.empty() && !frame.empty()) {
                auto& gate = *channel->admission;
                if (!gate.enter()) {
                  refusals.fetch_add(1, std::memory_order_relaxed);
                  auto outHeaders = headers.cloneShallow();
                  outHeaders.clear();
                  outHeaders.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
                  InvocationRejection rejection{503, "OVERLOADED", "local HTTP capacity", gate.running.load(),
                                                gate.limit};
                  rejection.notExecuted = rejection.retryable = true;
                  const auto msg = invocationRefusalBody(rejection, now, rejection.reason);
                  auto out = traced.send(rejection.status, "Service Unavailable", outHeaders, msg.size());
                  co_return co_await out->write(kj::arrayPtr(msg.data(), msg.size()).asBytes());
                }
                ResidentRun active(channel, session->use(), std::move(transport));
                active.call = std::make_unique<resident_http::DirectCall>(ids.text, match->admitted,
                                                                          channel->report, deadline);
                WireResult result;
                try {
                  auto peer = channel->take();
                  KJ_DEFER({
                    if (peer.get() != nullptr && !static_cast<resident_http::Lane&>(*peer).fresh) {
                      background.add(
                          ResidentRun::cancel(kj::mv(peer), std::move(active)).catch_([](kj::Exception&&) {}));
                    }
                  });
                  ++gate.attempted;
                  ++channel->report->sent;
                  co_await peer->write(kj::arrayPtr(frame.data(), frame.size()).asBytes());
                  // The executor checks the preparation deadline before entry.
                  // A connected response has no preparation time limit.
                  co_await receiveWire(*peer, traced, errorHeaders, result, *channel->report);
                  if (result.sent) {
                    ++gate.responses;
                    if (result.pending && !result.released) {
                      background.add(ResidentRun::drain(kj::mv(peer), std::move(active))
                          .catch_([](kj::Exception&&) {}));
                    } else {
                      channel->park(kj::mv(peer));
                    }
                    co_return;
                  }
                  if (resident_http::refused(result.outcome)) channel->park(kj::mv(peer));
                } catch (const kj::Exception&) {
                  if (result.sent) {
                    ++gate.failures;
                    throw;
                  }
                }
                using resident_http::Outcome;
                if (result.outcome == Outcome::RETIRED) {
                  resident_http::withdrawRetired(match->route, session, channel);
                }
                if (resident_http::refused(result.outcome)) {
                  refusals.fetch_add(1, std::memory_order_relaxed);
                } else {
                  ++gate.failures;
                  auto evidence = resident_http::takeLimit("http-invocation-" + std::string(ids.text, 32));
                  if (result.outcome == Outcome::UNCERTAIN) result.outcome = evidence;
                }
                auto rejection = resident_http::rejection(result.outcome, result.feature);
                auto outHeaders = headers.cloneShallow();
                outHeaders.clear();
                outHeaders.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
                const auto msg = invocationRefusalBody(rejection, deadline, rejection.reason);
                auto statusText = rejection.status == 410 ? "Gone" :
                    rejection.status == 501 ? "Not Implemented" : "Service Unavailable";
                auto out = traced.send(rejection.status, statusText, outHeaders, msg.size());
                co_return co_await out->write(kj::arrayPtr(msg.data(), msg.size()).asBytes());
              }
            }
          }
        }
      }
    }
    auto selected = descriptors || (preparesNative && !policyMemory) ? nullptr
        : captureIngressRequest(reader ? &*reader : nullptr, memory, method, url, headers, {}, std::move(wait));
    if (selected && preparesNative && method == kj::HttpMethod::GET && selected->http->webSocket) {
      selected->socketReports = WebSocketPolicyReports::reserve(memory);
    }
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
    if (preparesNative) {
      auto attempt = std::make_shared<AcceptingIngressAttempt>(selected, native, factory, timer,
          background, memory, std::move(policyMemory), BindingPreparationOwner::Props{}, peerSessions, peerSent,
          peerReceived, nullptr, &socketReports);
      KJ_DEFER(if (attempt) attempt->releaseRequest());
      // Only this loop publishes the timestamp. A dropped preparation must
      // publish before Stop, a completed one at actual request release.
      auto release = [at = selected->releasedAtNanos, &timer = timer]() noexcept {
        if (at->load(std::memory_order_relaxed) < 0)
          at->store((timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS, std::memory_order_release);
      };
      KJ_DEFER(release());
      auto [result, handle, grant] = co_await direct.prepare(selected, attempt, release);
      if (result == Preparation::OPENED_NATIVE) {
        KJ_REQUIRE(attempt->hasAccepted() && !handle && !grant);
        co_return co_await attempt->forward(method, url, headers, body, traced, socketOwnerFor(*selected), &connections);
      }
      KJ_REQUIRE(!attempt->hasAccepted(), "prepared result discarded an accepted execution");
      if (result == Preparation::COMPATIBILITY || result == Preparation::PREPARED_HTTP) {
        KJ_REQUIRE(bool(handle) && !grant, "invalid HTTP preparation");
        attempt.reset();
        CompatibilityResponse compatibility(traced, memory);
        auto service = factory.capnpToKj(co_await direct.takeService(kj::mv(handle)));
        co_return co_await service->request(method, url, headers, body, compatibility);
      }
      if (result == Preparation::CAPACITY) {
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
      KJ_REQUIRE(result == Preparation::NATIVE && bool(handle) && grant.has_value(),
          "preparation did not provide a native execution and its policy");
      std::optional<ExecutionGrantHandoff::Delivery> delivery(grant->take());
      auto policy = std::make_shared<IngressExecutionHttp>(nullptr, factory, timer, background,
          attempt->takeReservation(), direct.execution(kj::mv(handle)));
      auto lease = std::make_shared<RequestLease>(timer);
      OpenEvent opened{nullptr, kj::READY_NOW};
      std::function<void(int64_t)> releaseRequest;
      KJ_DEFER(if (releaseRequest) releaseRequest(
          (timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS));
      auto open = [&]() -> kj::Promise<void> {
        auto transport = co_await native.get(delivery->grant.destination, delivery->grant.nodeIncarnation);
        using Delivery = NativeExecutionState::Delivery;
        opened = transport->openGranted(std::move(delivery->grant), {}, lease, {},
            method == kj::HttpMethod::GET && headers.isWebSocket() ?
                Delivery::PUBLIC_UPGRADE : Delivery::PUBLIC_HTTP);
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
      auto service = policy->wrapNative(takeExecutionHttp(factory, opened), opened, lease);
      auto hooks = acceptingIngressHooks(*policy, opened, selected->socketReports, headers, traced, timer, background,
          memory, &socketReports, socketOwnerFor(*selected), &connections);
      // The enclosing scope releases the request at response completion or
      // cancellation; backend lease/budget exports can outlive that response.
      co_return co_await relayExecutionHttp(background, kj::mv(service), std::move(opened), lease, timer,
          method, kj::str("http://", selected->host.c_str(), url), headers.clone(), body, traced, std::move(hooks));
    }
    const auto ticket = mailbox->put(selected);
    KJ_DEFER(mailbox->cancel(ticket));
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

    kj::Maybe<kj::Promise<kj::Own<kj::WebSocket>>> tryDetachWebSocket(
        const kj::HttpHeaders& headers) override {
      // Bad upgrade headers may have committed a 400 before the synchronous throw.
      started = true;
      auto result = [&]() {
        if (!header) return downstream.tryDetachWebSocket(headers);
        auto tagged = headers.cloneShallow();
        tagged.setPtr(*header, loop);
        return downstream.tryDetachWebSocket(tagged);
      }();
      if (result == kj::none) started = false;
      return result;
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

  PublicIngress& direct;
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
  kj::TaskSet& connections;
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
  PublicIngress& ingress;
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
        runtime.peerInvocationMailbox, runtime.peerObjectMailbox, runtime.ingress, runtime.peerCallerLeases, runtime.frameRoute, runtime.memory, runtime.timer, runtime.background,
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
      sizeof(SelectedIngressRequest) + frame.id.size());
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
  return kj::heap<LoopBindingBootstrap>(nullptr, kj::mv(gateway), std::move(mailbox), std::move(memory),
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

const uint64_t INGRESS_CONTROL_BYTES = sizeof(IngressRecord) + sizeof(IngressExecutionControl) +
    sizeof(NativeExecutionByteCredit);

std::optional<v1::rpc::IngressExecutionControl::Client> newIngressExecutionControl(
    kj::Own<IngressExecutionPolicy> policy, capnp::HttpOverCapnpFactory& factory,
    std::shared_ptr<NativeExecutionByteBudget> memory) {
  auto credit = std::make_unique<NativeExecutionByteCredit>(
      std::move(memory), NativeExecutionBytes::INGRESS, INGRESS_CONTROL_BYTES);
  if (!credit->isAcquired()) return {};
  return v1::rpc::IngressExecutionControl::Client(
      kj::heap<IngressExecutionControl>(kj::refcounted<IngressRecord>(kj::mv(policy), std::move(credit)), factory));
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

  Loop(SelectedIngressOwner& gateway, capnp::HttpOverCapnpFactory& factory,
      kj::LowLevelAsyncIoProvider& provider, BindingPreparationOwner* bindingOwner,
      std::function<v1::rpc::PeerControl::Client()> createPeerControl,
      kj::Own<ShortObjectAdmission> admission,
      std::vector<kj::OwnFd> listeners, unsigned id, ServerConfig::TcpKeepalive keepalive,
      const std::atomic<bool>& draining, std::shared_ptr<InvocationSocketBudget> sockets,
      std::shared_ptr<NativeExecutionByteBudget> memory, const IngressRoutingPublication* routing,
      std::shared_ptr<SelectedIngressMailbox> mailbox, bool preparesNative, unsigned loopCount, bool traceOwnerForTest,
      std::string bindingAddress, std::optional<PeerInit> peerInit, std::optional<ForwardingAssetConfig> assetConfig,
      std::shared_ptr<DurableSocketFrameBudget> socketFrames)
      : direct(std::make_shared<PublicControl>(gateway, provider.getTimer(), memory, createPeerControl != nullptr, kj::mv(admission))),
        owner(v1::rpc::SelectedIngress::Client(kj::heap<SelectedGateway>(
            gateway, factory, mailbox, memory, bindingOwner, std::move(createPeerControl), direct.get()))) {
    direct->queues.objectGrants = direct;
    auto channel = ownerChannel();
    owner.accept(provider.wrapSocketFd(kj::mv(channel[0])));
    auto exit = kj::newPromiseAndCrossThreadFulfiller<void>();
    auto drained = kj::newPromiseAndCrossThreadFulfiller<void>();
    exited = kj::mv(exit.promise);
    drainedConnection = kj::mv(drained.promise);
    auto handoff = std::make_unique<Handoff>(Handoff{
        std::move(listeners), kj::mv(channel[1]), std::move(peerInit), {}, kj::mv(exit.fulfiller), kj::mv(drained.fulfiller)});
    auto ready = handoff->started.get_future();
    thread = std::thread([this, queues = direct->queues, handoff = std::move(handoff), bindingAddress = std::move(bindingAddress),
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
        PublicIngress ingress(std::move(queues), timer, errors, kj::cp(selectedGateway));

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
              ingress, peerCallerLeaseSource.get(),
              std::make_shared<BindingFrameRoute>(BindingFrameRoute{kj::cp(selectedGateway), mailbox, *headers, &socketReports}),
              timer, background, *peerHttpServer,
              peerSent, peerReceived, peerIngressRefusals, peerBindingRefusals});
          peerListener = wrapListeners(*io.lowLevelProvider, std::move(init.peerSockets));
        }

        std::optional<AssetLayer> assets;
        if (assetConfig) assets.emplace(assetConfig->reader, assetConfig->stats, timer, assetConfig->ttlMs, *headers);
        auto* assetLayer = assets ? &*assets : nullptr;
        auto assetCutoff = kj::newPromiseAndCrossThreadFulfiller<void>();
        // Cancel active setup/terminal tasks before releasing idle streams,
        // while the reporting task set and its loop are still available.
        KJ_DEFER(socketReports.stopOwned());
        kj::TaskSet connections(errors);
        ForwardingService service(ingress, kj::mv(selectedGateway), factory,
            routing, mailbox, sockets, memory, draining, refusals, loopHeader, id,
            preparesNative, native, timer, background, *headers,
            peerSessions.get(), &peerSent, &peerReceived, socketReports, connections, assetLayer, assetCutoff.promise.fork(),
            assetConfig ? assetConfig->resident : nullptr);
        kj::HttpServer server(timer, *headers, service,
            {.errorHandler = service, .callbacks = service, .cancelHttpOnClientDisconnect = true});

        LoopBindingService bindingService(kj::heap<LoopBindingBootstrap>(
            &ingress, client.bootstrap().castAs<v1::rpc::SelectedIngress>(), mailbox, memory, native, factory, timer, background,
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
            // Wait until the last HTTP handler has either returned or handed
            // its stream to connections before observing the empty set.
            .then([&connections] { return connections.onEmpty(); })
            .then([&socketReports] { return socketReports.whenDrained(); })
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
  std::shared_ptr<PublicControl> direct;
  capnp::TwoPartyServer owner;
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
    loops.push_back(std::make_unique<Loop>(gateway, factory, provider, bindingOwner,
        peerConfig ? peerConfig->createPeerControl : std::function<v1::rpc::PeerControl::Client()>{},
        peerConfig && peerConfig->createShortAdmission ? peerConfig->createShortAdmission()
                                                       : kj::Own<ShortObjectAdmission>(),
        kj::mv(listeners.sockets[i]), i, keepalive, draining, sockets, memory,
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
