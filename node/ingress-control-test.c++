#include "invocation-leases.h"
#include "ingress-execution-control.h"
#include "binding-upgrade.h"
#include "binding-rpc.h"
#include "binding-memory.h"
#include "native-execution-owner.h"
#include "forwarding-loop.h"
#include "ingress-execution-http.h"
#include <capnp/rpc-twoparty.h>
#include <kj/async-io.h>
#include <thread>

namespace {
using namespace coworkerd;
constexpr auto ACCEPTING_HANDOFF_NONCE = "0123456789abcdef0123456789abcdef";
using Rpc = v1::rpc::IngressExecutionControl;
struct State {
  const std::thread::id owner = std::this_thread::get_id();
  unsigned watched = 0, watchEnded = 0, failures = 0, completed = 0, late = 0, destroyed = 0;
  int64_t at = 0;
  uint64_t wall = 0;
  bool holdFailure = false;
  unsigned upgrades = 0, upgradeFinishes = 0;
  unsigned socketCommits = 0, socketDeclines = 0;
  bool peerHandoff = false;
  std::shared_ptr<const ExecutionClientState> clientState;
  std::shared_ptr<BindingUpgradeControl> upgrade;
  std::shared_ptr<NativeExecutionByteBudget> chargedMemory;
  std::optional<IngressExecutionFailure> failure;
  std::string limitCode;
  std::optional<std::pair<uint, std::string>> outcome;
  void report(uint status, kj::StringPtr code) {
    if (!outcome) outcome = std::pair<uint, std::string>{status, code.cStr()};
  }
  kj::Own<kj::PromiseFulfiller<void>> watchGate, failureGate;
  void check() const { KJ_REQUIRE(owner == std::this_thread::get_id()); }
};
class Refusal final: public kj::HttpService {
public:
  explicit Refusal(const kj::HttpHeaderTable& headers): headers(headers) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    auto body = response.send(503, "Service Unavailable", kj::HttpHeaders(headers), uint64_t(7));
    co_await body->write(kj::StringPtr("refused").asBytes());
  }
private:
  const kj::HttpHeaderTable& headers;
};
class Policy final: public IngressExecutionPolicy {
public:
  Policy(State& state, const kj::HttpHeaderTable& headers): state(state), headers(headers) {}
  ~Policy() noexcept(false) {
    state.check();
    if (state.chargedMemory) {
      KJ_REQUIRE(state.chargedMemory->snapshot()[static_cast<size_t>(NativeExecutionBytes::INGRESS)] ==
          INGRESS_CONTROL_BYTES, "policy state must remain charged through destruction");
    }
    ++state.destroyed;
  }
  kj::Own<kj::HttpService> handoffUpgrade(kj::Own<kj::HttpService> native) override {
    state.check();
    auto owner = std::make_shared<BindingUpgradeControl>(state.clientState, [&state = state] { ++state.upgradeFinishes; });
    auto service = kj::heap<BindingUpgradeHttpService>(kj::mv(native), owner);
    owner->activate();
    state.upgrade = std::move(owner); ++state.upgrades;
    return service;
  }
  kj::Maybe<kj::Function<void()>> upgradeResponseComplete() override {
    return kj::Function<void()>([&state = state] { state.check(); ++state.completed; });
  }
  void withdrawUpgrade() override { state.check(); KJ_REQUIRE(state.upgrade != nullptr); state.upgrade->withdraw(); }
  OpenedAcceptingWebSocket openWebSocket(kj::StringPtr, Rpc::AcceptingWebSocket::Client,
      std::string_view handoffNonce) override {
    state.check();
    ++state.socketCommits;
    const bool matched = handoffNonce == ACCEPTING_HANDOFF_NONCE;
    return {"socket-invocation", matched, true, matched && state.peerHandoff};
  }
  void declineWebSocket() override { state.check(); ++state.socketDeclines; }
  std::string webSocketLimit() override {
    state.check();
    KJ_REQUIRE(state.socketCommits == 1);
    return state.limitCode;
  }
  kj::Promise<void> watchExit() override {
    state.check(); ++state.watched;
    auto signal = kj::newPromiseAndFulfiller<void>(); state.watchGate = kj::mv(signal.fulfiller);
    co_await signal.promise.attach(kj::defer([this] { state.check(); ++state.watchEnded; }));
  }
  kj::Promise<IngressFailureResolution> failure(IngressExecutionFailure value) override {
    state.check(); ++state.failures; state.failure = std::move(value);
    if (state.holdFailure) {
      auto signal = kj::newPromiseAndFulfiller<void>(); state.failureGate = kj::mv(signal.fulfiller);
      co_await signal.promise;
    }
    if (state.failure->responseStatus != 0) {
      state.report(state.failure->responseStatus, state.limitCode.c_str());
      co_return IngressFailureResolution{};
    }
    co_return IngressFailureResolution{kj::heap<Refusal>(headers)};
  }
  void responseDone(int64_t observedAtNanos, uint64_t completedAtUnixMs) override {
    state.check(); ++state.completed; state.at = observedAtNanos; state.wall = completedAtUnixMs;
  }
  void lateFailure(IngressExecutionFailure value, uint64_t completedAtUnixMs) override {
    state.check(); ++state.late; state.failure = std::move(value);
    KJ_REQUIRE(completedAtUnixMs == state.wall);
    if (state.failure->responseStatus != 0)
      state.report(state.failure->responseStatus, state.limitCode.c_str());
  }
private:
  State& state;
  const kj::HttpHeaderTable& headers;
};

void run(unsigned mode) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(INGRESS_CONTROL_BYTES);
  State state; state.chargedMemory = memory;
  {
    auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
    capnp::ByteStreamFactory bytes;
    kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
    auto headers = builder.build();
    auto control = newIngressExecutionControl(kj::heap<Policy>(state, *headers), factory, memory);
    KJ_REQUIRE(control.has_value() && memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::INGRESS)] ==
        INGRESS_CONTROL_BYTES);
    capnp::TwoPartyServer server(kj::mv(*control)); control.reset();
    auto pipe = io.provider->newTwoWayPipe(); server.accept(kj::mv(pipe.ends[0]));
    capnp::TwoPartyClient client(*pipe.ends[1]); auto rpc = client.bootstrap().castAs<Rpc>();
    auto pumpUntil = [&](auto condition) {
      const auto end = timer.now() + 3 * kj::SECONDS;
      while (!condition() && timer.now() < end) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(condition(), "control policy RPC condition timed out");
    };
    auto failure = [&](bool opening, uint16_t status, kj::StringPtr detail) {
      auto request = rpc.failureRequest(); request.setOpening(opening); request.setResponseStatus(status);
      request.setType(Rpc::FailureType::DISCONNECTED); request.setDetail(detail); request.setCode("PROCESS_MEMORY_PRESSURE"); return request.send();
    };
    auto done = [&] {
      auto request = rpc.responseDoneRequest(); request.setObservedAtNanos(1234567); request.setCompletedAtUnixMs(8123);
      return request.send();
    };
    auto late = [&](uint64_t at) {
      auto request = rpc.lateFailureRequest(); request.setCompletedAtUnixMs(at);
      request.setType(Rpc::FailureType::FAILED); request.setDetail("late result"); request.setCode("DO_CODE_UPDATED"); return request.send();
    };
    if (mode == 0 || mode == 1) {
      auto watched = rpc.watchExitRequest().send(); pumpUntil([&] { return state.watched == 1; });
      KJ_REQUIRE(kj::runCatchingExceptions([&] { rpc.watchExitRequest().send().wait(io.waitScope); }) != kj::none);
      state.watchGate->reject(KJ_EXCEPTION(DISCONNECTED, "fixture generation exited"));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { watched.wait(io.waitScope); }) != kj::none);
      auto result = failure(mode == 0, mode == 0 ? 0 : 200, "native transport ended").wait(io.waitScope);
      KJ_REQUIRE(state.watchEnded == 1 && state.failures == 1 && state.failure->opening == (mode == 0) &&
          state.failure->responseStatus == (mode == 0 ? 0 : 200) &&
          state.failure->type == kj::Exception::Type::DISCONNECTED && state.failure->detail == "native transport ended" &&
          state.failure->code == "PROCESS_MEMORY_PRESSURE");
      KJ_REQUIRE(result.hasHttp() == (mode == 0), "started responses cannot receive a replacement body");
      if (mode == 0) {
        class Response final: public kj::HttpService::Response {
        public:
          kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders&,
              kj::Maybe<uint64_t> length) override {
            KJ_REQUIRE(status == 503 && length.orDefault(0) == 7); ++sent; return kj::heap<kj::NullStream>();
          }
          kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("unexpected upgrade"); }
          unsigned sent = 0;
        } response;
        auto http = factory.capnpToKj(result.getHttp()); kj::NullStream body;
        http->request(kj::HttpMethod::GET, "/", kj::HttpHeaders(*headers), body, response).wait(io.waitScope);
        KJ_REQUIRE(response.sent == 1);
      }
      KJ_REQUIRE(kj::runCatchingExceptions([&] { failure(false, 0, "duplicate").wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.failures == 1);
    } else if (mode == 2) {
      {
        auto watched = rpc.watchExitRequest().send(); pumpUntil([&] { return state.watched == 1; });
      }
      pumpUntil([&] { return state.watchEnded == 1; });
      KJ_REQUIRE(kj::runCatchingExceptions([&] { late(8123).wait(io.waitScope); }) != kj::none);
      rpc.declineWebSocketRequest().send().wait(io.waitScope);
      KJ_REQUIRE(state.socketDeclines == 1 && state.completed == 0);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { rpc.declineWebSocketRequest().send().wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.socketDeclines == 1 && state.late == 0 && done().wait(io.waitScope).getAccepted());
      KJ_REQUIRE(!done().wait(io.waitScope).getAccepted() && state.completed == 1 && state.at == 1234567);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { late(8124).wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(late(8123).wait(io.waitScope).getAccepted() && !late(8123).wait(io.waitScope).getAccepted());
      KJ_REQUIRE(state.late == 1 && state.failure->detail == "late result" && state.failure->code == "DO_CODE_UPDATED");
      KJ_REQUIRE(kj::runCatchingExceptions([&] { failure(false, 0, "after response").wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.failures == 0);
    } else if (mode == 3) {
      state.holdFailure = true;
      auto pending = failure(false, 0, "delayed classification");
      pumpUntil([&] { return state.failureGate.get() != nullptr; });
      KJ_REQUIRE(done().wait(io.waitScope).getAccepted()); state.failureGate->fulfill();
      KJ_REQUIRE(!pending.wait(io.waitScope).hasHttp() && state.failures == 1 && state.completed == 1,
          "a late policy result cannot reopen a completed response");
    } else if (mode == 4) {
      const std::string detail(INGRESS_FAILURE_BYTES + 1, 'x');
      failure(false, 0, detail.c_str()).wait(io.waitScope);
      KJ_REQUIRE(state.failure->detail == "execution failure detail exceeded metadata limit",
          "oversized unredacted text must be replaced, never partially copied");
    } else {
      auto request = rpc.failureRequest(); request.setType(static_cast<Rpc::FailureType>(65535));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { request.send().wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.failures == 0);
    }
  }
  KJ_REQUIRE(state.destroyed == 1 && memory->snapshot() == NativeExecutionByteBudget::Totals{});
}
void runUpgrade(unsigned mode) {
  auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  auto memory = std::make_shared<NativeExecutionByteBudget>(1 << 20);
  State state;
  auto identity = ExecutionClientState::reserve(memory, {1, 1, 1, 1});
  state.clientState = identity;
  auto control = newIngressExecutionControl(kj::heap<Policy>(state, *headers), factory, memory);
  capnp::TwoPartyServer server(kj::mv(*control));
  auto pipe = io.provider->newTwoWayPipe(); server.accept(kj::mv(pipe.ends[0]));
  capnp::TwoPartyClient client(*pipe.ends[1]); auto rpc = client.bootstrap().castAs<Rpc>();
  auto transfer = [&] {
    auto request = rpc.handoffUpgradeRequest();
    request.setHttp(factory.kjToCapnp(kj::heap<Refusal>(*headers)));
    return request.send();
  };
  if (mode == 0) {
    identity->withdrawReceivingHttp();
    KJ_REQUIRE(kj::runCatchingExceptions([&] { transfer().wait(io.waitScope); }) != kj::none,
        "a cancelled receiver cannot transfer HTTP ownership");
    KJ_REQUIRE(state.upgrades == 0 && state.upgradeFinishes == 0,
        "a cancelled receiver keeps settlement; CONTROL cannot adopt it");
    return;
  }
  auto pending = transfer();
  const auto limit = timer.now() + 3 * kj::SECONDS;
  while (state.upgrades == 0 && timer.now() < limit) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(state.upgrades == 1 && identity->controlOwnsHttp());
  if (mode == 1) {
    // CONTROL adopted it, but the receiver has not consumed the response.
    KJ_REQUIRE(identity->withdrawReceivingHttp() == ExecutionClientState::HttpOwner::CONTROL);
    rpc.withdrawUpgradeRequest().send().wait(io.waitScope);
  }
  auto reply = pending.wait(io.waitScope);
  auto http = factory.capnpToKj(reply.getHttp());
  class Response final: public kj::HttpService::Response {
  public:
    kj::Own<kj::AsyncOutputStream> send(uint code, kj::StringPtr, const kj::HttpHeaders&, kj::Maybe<uint64_t> size) override {
      KJ_REQUIRE(code == 503 && size.orDefault(0) == 7); ++responses;
      return kj::heap<kj::NullStream>();
    }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("fixture returns non-101"); }
    unsigned responses = 0;
  } response;
  kj::HttpHeaders requestHeaders(*headers); requestHeaders.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
  kj::NullStream body;
  auto error = kj::runCatchingExceptions([&] {
    http->request(kj::HttpMethod::GET, "/", requestHeaders, body, response).wait(io.waitScope);
  });
  KJ_REQUIRE((error != kj::none) == (mode == 1) && response.responses == (mode == 1 ? 0 : 1));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { transfer().wait(io.waitScope); }) != kj::none,
      "a prepared HTTP capability cannot be handed over twice");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { rpc.responseDoneRequest().send().wait(io.waitScope); }) != kj::none,
      "receiving-owner completion must stop at the ownership handoff");
  rpc.withdrawUpgradeRequest().send().wait(io.waitScope);
  rpc.withdrawUpgradeRequest().send().wait(io.waitScope);
  KJ_REQUIRE(state.upgradeFinishes == 1 && state.completed == (mode == 1 ? 0 : 1) && state.upgrades == 1,
      "upgrade cancellation must finish once on CONTROL");
}
struct HttpState {
  unsigned calls = 0, ended = 0, responses = 0, status = 0, closed = 0;
  unsigned nativeStarted = 0, nativeFinished = 0;
  std::string bytes;
  kj::Own<kj::PromiseFulfiller<void>> gate;
};
class TestBackend final: public kj::HttpService {
public:
  TestBackend(HttpState& state, unsigned mode, const std::string& code): state(state), mode(mode), code(code) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders& headers,
      kj::AsyncInputStream&, Response& response) override {
    ++state.calls; KJ_DEFER(++state.ended);
    if (mode == 1) throw tagRpcError(KJ_EXCEPTION(FAILED, "fixture failed before headers"), code.c_str());
    if (mode == 7) {
      const std::string text(INGRESS_FAILURE_BYTES + 1, 'x');
      throw tagRpcError(KJ_EXCEPTION(FAILED, text.c_str()), code.c_str());
    }
    if (mode != 4 && mode != 5) {
      auto output = response.send(200, "OK", headers, uint64_t(mode == 2 ? 4 : 3));
      co_await output->write(kj::StringPtr("abc").asBytes());
      if (mode == 2) KJ_FAIL_REQUIRE("fixture failed after partial body");
    }
    auto signal = kj::newPromiseAndFulfiller<void>(); state.gate = kj::mv(signal.fulfiller);
    co_await signal.promise;
  }
private:
  HttpState& state;
  unsigned mode;
  const std::string& code;
};
class TestResponse final: public kj::HttpService::Response {
public:
  explicit TestResponse(HttpState& state): state(state) {}
  class Output final: public kj::AsyncOutputStream {
  public:
    explicit Output(HttpState& state): state(state) {}
    ~Output() noexcept(false) { ++state.closed; }
    kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
      state.bytes.append(reinterpret_cast<const char*>(bytes.begin()), bytes.size()); return kj::READY_NOW;
    }
    kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
      for (auto bytes: pieces) state.bytes.append(reinterpret_cast<const char*>(bytes.begin()), bytes.size());
      return kj::READY_NOW;
    }
    kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
  private:
    HttpState& state;
  };
  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders&,
      kj::Maybe<uint64_t>) override {
    KJ_REQUIRE(state.responses++ == 0, "client received a second response");
    state.status = status; return kj::heap<Output>(state);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("unexpected upgrade"); }
private:
  HttpState& state;
};
class TaskErrors final: public kj::TaskSet::ErrorHandler {
public:
  void taskFailed(kj::Exception&& error) override { ++count; detail = error.getDescription().cStr(); }
  unsigned count = 0;
  std::string detail;
};

void nativeUpgradeResponse(bool accept, const char* handoffNonce = ACCEPTING_HANDOFF_NONCE, bool peer = false) {
  class Commands final: public Rpc::AcceptingWebSocket::Server {
  public:
    kj::Promise<void> goAway(GoAwayContext) override { return kj::READY_NOW; }
  };
  class Backend final: public kj::HttpService {
  public:
    Backend(bool accept, const kj::HttpHeaderTable& headers): accept(accept), headers(headers) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      if (!accept) {
        auto out = response.send(403, "Forbidden", kj::HttpHeaders(headers), uint64_t(4));
        co_await out->write("deny"_kj.asBytes());
        co_return;
      }
      auto socket = response.acceptWebSocket(kj::HttpHeaders(headers));
      auto message = co_await socket->receive();
      co_await socket->send(message.get<kj::String>().asPtr());
      auto closing = co_await socket->receive();
      auto& close = closing.get<kj::WebSocket::Close>();
      co_await socket->close(close.code, close.reason);
    }
  private:
    bool accept;
    const kj::HttpHeaderTable& headers;
  };
  class ClientResponse final: public capnp::HttpOverCapnpFactory::WebSocketReceiver {
  public:
    explicit ClientResponse(HttpState& state): http(state) {}
    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> size) override { return http.send(status, text, headers, size); }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
      KJ_FAIL_REQUIRE("the prepared receiver must retain the native socket");
    }
    bool retainsWebSocket(const kj::HttpHeaders&) override { return true; }
    void takeWebSocket(const kj::HttpHeaders&, kj::Own<kj::WebSocket> value) override {
      KJ_REQUIRE(socket.get() == nullptr);
      socket = kj::mv(value);
    }
    kj::Own<kj::WebSocket> socket;
  private:
    TestResponse http;
  };
  auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  auto memory = std::make_shared<NativeExecutionByteBudget>(INGRESS_CONTROL_BYTES + IngressExecutionHttp::CLIENT_BYTES);
  State state;
  state.peerHandoff = peer;
  auto control = newIngressExecutionControl(kj::heap<Policy>(state, *headers), factory, memory);
  KJ_REQUIRE(control.has_value());
  capnp::TwoPartyServer server(kj::mv(*control));
  auto pipe = io.provider->newTwoWayPipe(); server.accept(kj::mv(pipe.ends[0]));
  capnp::TwoPartyClient client(*pipe.ends[1]);
  TaskErrors errors; kj::TaskSet background(errors);
  auto rpc = client.bootstrap().castAs<Rpc>();
  auto owner = std::make_shared<IngressExecutionHttp>(kj::cp(rpc), factory, timer, background, memory);
  HttpState http; ClientResponse response(http); kj::NullStream body;
  OpenEvent opened{nullptr, kj::READY_NOW};
  opened.httpEvents.responseStarted = [&] { ++http.nativeStarted; };
  opened.httpEvents.requestFinished = [&] { ++http.nativeFinished; };
  opened.httpEvents.outcome = [&](uint status, kj::StringPtr code) { state.report(status, code); };
  auto lease = std::make_shared<RequestLease>(timer);
  auto backend = factory.capnpToKj(factory.kjToCapnp(kj::heap<Backend>(accept, *headers)));
  auto service = owner->wrapNative(kj::mv(backend), opened, lease);
  kj::HttpHeaders requestHeaders(*headers);
  requestHeaders.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
  KJ_REQUIRE(requestHeaders.isWebSocket());
  const auto bounded = [&](auto promise) { return timer.timeoutAfter(3 * kj::SECONDS, kj::mv(promise)); };
  auto running = bounded(service->request(kj::HttpMethod::GET, "http://fixture/", requestHeaders, body, response))
      .eagerlyEvaluate(nullptr);
  if (accept) {
    const auto deadline = timer.now() + 2 * kj::SECONDS;
    while (response.socket.get() == nullptr && timer.now() < deadline) {
      timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(response.socket.get() != nullptr && http.nativeStarted == 1 && http.nativeFinished == 0);
    KJ_REQUIRE(kj::runCatchingExceptions([&] { bounded(rpc.webSocketLimitRequest().send()).wait(io.waitScope); }) != kj::none);
    auto invalid = rpc.openWebSocketRequest();
    invalid.setOwner(kj::heap<Commands>());
    invalid.setHandoffNonce("0123456789abcdef0123456789abcdeg");
    const auto malformed = kj::runCatchingExceptions([&] { bounded(invalid.send()).wait(io.waitScope); });
    KJ_REQUIRE(malformed != kj::none && state.socketCommits == 0);
    auto open = rpc.openWebSocketRequest();
    open.setOwner(kj::heap<Commands>());
    open.setHandoffNonce(handoffNonce);
    const auto opened = bounded(open.send()).wait(io.waitScope);
    KJ_REQUIRE(opened.getInvocationId() == "socket-invocation" &&
        opened.getHandoffAllowed() == (std::string_view(handoffNonce) == ACCEPTING_HANDOFF_NONCE));
    KJ_REQUIRE(opened.getWaitForPeerPump() == (peer && opened.getHandoffAllowed()));
    KJ_REQUIRE(kj::runCatchingExceptions([&] { rpc.declineWebSocketRequest().send().wait(io.waitScope); }) != kj::none);
    KJ_REQUIRE(state.socketDeclines == 0);
    state.limitCode = "CPU_LIMIT_EXCEEDED";
    auto limit = bounded(rpc.webSocketLimitRequest().send()).wait(io.waitScope);
    KJ_REQUIRE(limit.getCode() == "CPU_LIMIT_EXCEEDED" && state.socketCommits == 1);
    lease->close();
    bounded(response.socket->send("echo"_kj)).wait(io.waitScope);
    KJ_REQUIRE(bounded(response.socket->receive()).wait(io.waitScope).get<kj::String>() == "echo");
    bounded(response.socket->close(1000, "done")).wait(io.waitScope);
    auto ending = bounded(response.socket->receive()).wait(io.waitScope);
    KJ_REQUIRE(ending.get<kj::WebSocket::Close>().code == 1000 && http.responses == 0);
  }
  running.wait(io.waitScope);
  if (!accept) KJ_REQUIRE(response.socket.get() == nullptr && http.status == 403 && http.bytes == "deny");
  KJ_REQUIRE(http.nativeStarted == 1 && http.nativeFinished == 1 && state.failures == 0 &&
      state.outcome.has_value() && state.outcome->first == (accept ? 101 : 403));
}

void ingressAttemptAccounting() {
  const SelectedIngressRequest selected{};
  auto& attempts = *selected.attempts;
  auto grant = [](uint64_t sequence) {
    return ExecutionGrant("invocation", sequence, 1, "process", 1, "hash", std::string(2048, 'x'), false);
  };
  constexpr auto ingress = static_cast<size_t>(NativeExecutionBytes::INGRESS);
  // An attempt needs only the delivery charge, including its descriptor.
  auto meter = std::make_shared<NativeExecutionByteBudget>(65536);
  auto credit = ExecutionGrantHandoff::chargeDelivery(meter, grant(1));
  const auto bytes = meter->snapshot()[ingress];
  KJ_REQUIRE(bytes >= sizeof(ExecutionGrantHandoff::Delivery) + 2048);
  credit.reset();
  auto shortBudget = std::make_shared<NativeExecutionByteBudget>(bytes - 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { attempts.put(grant(1), shortBudget); }) != kj::none);
  KJ_REQUIRE(shortBudget->snapshot()[ingress] == 0);

  auto budget = std::make_shared<NativeExecutionByteBudget>(bytes);
  const auto first = attempts.put(grant(1), budget);
  KJ_REQUIRE(budget->snapshot()[ingress] == bytes);
  attempts.cancel(first);
  KJ_REQUIRE(budget->snapshot()[ingress] == 0 && !attempts.take(first));
  const auto second = attempts.put(grant(2), budget);
  attempts.cancel(first);
  auto taken = attempts.take(second);
  KJ_REQUIRE(taken.has_value() && taken->grant.invocationSequence == 2 && !attempts.take(second));
  attempts.cancel(second);
  KJ_REQUIRE(budget->snapshot()[ingress] == bytes);
  taken.reset();
  KJ_REQUIRE(budget->snapshot()[ingress] == 0);

  // Both ends must see the same lazily created peer mailbox across retries.
  KJ_REQUIRE(!selected.peer);
  const auto peer = selected.peerAttempts().put(RemotePeerAttempt{});
  selected.peerAttempts().cancel(peer);
  const auto retry = selected.peerAttempts().put(RemotePeerAttempt{});
  KJ_REQUIRE(retry != peer && !selected.peerAttempts().take(peer));
  KJ_REQUIRE(selected.peerAttempts().take(retry).has_value());
  selected.peerAttempts().cancel(retry);
}

void enqueueAccounting() {
  // Simulate an RPC capability retaining both requests past cancellation.
  // Only the side which removed the mailbox entry gets to settle the ticket.
  {
    InvocationBudget budget(1, 1);
    auto account = budget.share();
    SelectedIngressMailbox mailbox;
    auto pending = std::make_shared<SelectedIngressRequest>();
    pending->bindingDebit = std::make_unique<EnqueuedDebit>(account, false);
    const auto id = mailbox.put(pending);
    mailbox.cancel(id);
    KJ_REQUIRE(!mailbox.take(id) && account->balance().subrequests == 1);
    KJ_REQUIRE(!pending->bindingDebit->take(account.get(), false));
    auto retry = std::make_shared<SelectedIngressRequest>();
    retry->bindingDebit = std::make_unique<EnqueuedDebit>(account, false);
    const auto next = mailbox.put(retry);
    auto taken = mailbox.take(next);
    mailbox.cancel(next);
    KJ_REQUIRE(taken != nullptr && account->balance().subrequests == 0);
    KJ_REQUIRE(taken->bindingDebit->take(account.get(), false)->result == BudgetDebit::charged);
    KJ_REQUIRE(mailbox.size() == 0);
  }
  // A pre-admission refusal restores only its own successful reservation,
  // once, and only in the same message. A committed call is never refunded.
  {
    InvocationBudget budget(1, 1);
    auto account = budget.share();
    {
      EnqueuedDebit first(account, true);
      EnqueuedDebit denied(account, true);
      denied.cancel();
      KJ_REQUIRE(account->balance().subrequests == 0 && account->balance().d1 == 0);
      first.cancel();
      first.cancel();
      KJ_REQUIRE(!first.take(account.get(), true));
      KJ_REQUIRE(account->balance().subrequests == 1 && account->balance().d1 == 1);
      EnqueuedDebit retry(account, true);
      KJ_REQUIRE(retry.take(account.get(), true)->result == BudgetDebit::charged);
      retry.cancel();
    }
    KJ_REQUIRE(account->balance().subrequests == 0 && account->balance().d1 == 0);
    account->onMessage();
    { EnqueuedDebit abandoned(account, true); }
    KJ_REQUIRE(account->balance().subrequests == 1 && account->balance().d1 == 1);
    {
      EnqueuedDebit late(account, true);
      account->onMessage();
      KJ_REQUIRE(budget.debit(true) == BudgetDebit::charged);
    }
    KJ_REQUIRE(account->balance().subrequests == 0 && account->balance().d1 == 0);
  }
  auto memory = std::make_shared<NativeExecutionByteBudget>(1024 * 1024);
  for (unsigned order = 0; order < 3; ++order) {
    std::array<unsigned, 3> completion{0, 1, 2};
    do {
      auto reports = WebSocketPolicyReports::reserve(memory);
      InvocationBudget budget(1, 1), other(1, 1);
      reports->bindAccount(budget, "tree", 42, true);
      KJ_REQUIRE(!reports->enqueue("other-tree", 42, false, false));
      KJ_REQUIRE(!reports->enqueue("tree", 41, false, false));
      KJ_REQUIRE(budget.balance().subrequests == 1);
      std::array<std::unique_ptr<EnqueuedDebit>, 3> tickets;
      auto submit = [&](unsigned index) {
        tickets[index] = reports->enqueue("tree", 42, true, false);
        KJ_REQUIRE(tickets[index] != nullptr);
      };
      KJ_REQUIRE(reports->publish({1}));
      submit(0);  // A
      if (order == 0) submit(1);  // B before M2
      KJ_REQUIRE(reports->publish({2}));
      if (order == 1) submit(1);  // B after M2, before C
      submit(2);  // C
      if (order == 2) submit(1);  // late continuation B
      KJ_REQUIRE(!reports->publish({2}));
      KJ_REQUIRE(reports->close({kj::origin<kj::TimePoint>(), false}) && !reports->enqueue("tree", 42, true, false));
      for (auto index: completion) {
        budget.refill();  // delayed progress on CONTROL cannot grant another unit
        auto& ticket = *tickets[index];
        KJ_REQUIRE(!ticket.take(other.share().get(), false).has_value());
        KJ_REQUIRE(!ticket.take(budget.account.get(), true).has_value());
        auto result = ticket.take(budget.account.get(), false);
        const bool allowed = index == 0 || (index == 1 ? order == 1 : order != 1);
        KJ_REQUIRE(result.has_value() && result->remaining == 0 &&
            result->result == (allowed ? BudgetDebit::charged : BudgetDebit::subrequestsExhausted));
        KJ_REQUIRE(!ticket.take(budget.account.get(), false).has_value());
        KJ_REQUIRE(budget.balance().subrequests == 0 && other.balance().subrequests == 1);
      }
    } while (std::next_permutation(completion.begin(), completion.end()));
  }
  // One egress and a D1 competing with a Binding consume the same account.
  InvocationBudget budget(3, 1);
  auto reports = WebSocketPolicyReports::reserve(memory);
  reports->bindAccount(budget, "tree", 42, true);
  KJ_REQUIRE(budget.debit(false) == BudgetDebit::charged);
  auto d1 = reports->enqueue("tree", 42, true, true);
  auto duplicate = reports->enqueue("tree", 42, true, true);
  KJ_REQUIRE(d1->take(budget.account.get(), true)->remaining == 1);
  KJ_REQUIRE(duplicate->take(budget.account.get(), true)->result == BudgetDebit::d1Exhausted);
  KJ_REQUIRE(budget.balance().subrequests == 1 && budget.balance().d1 == 0);
  KJ_REQUIRE(reports->publish({1}) && budget.balance().subrequests == 3 && budget.balance().d1 == 1);
}

void webSocketBindingRefill(unsigned order) {
  constexpr auto invocation = "socket-call";
  constexpr auto envelope = R"({"parentInvocationId":"socket-call","treeId":"socket-tree","expiresAtMonotonicMs":100})";
  class Gateway final: public v1::rpc::SelectedIngress::Server {
  public:
    Gateway(SelectedIngressMailbox& mailbox, kj::ForkedPromise<void>& gate, InvocationLeases& leases,
        InvocationLeaseGeneration generation, WebSocketPolicyReports& reports)
        : mailbox(mailbox), gate(gate), leases(leases), generation(generation), reports(reports) {}

    kj::Promise<void> binding(BindingContext context) override {
      auto selected = mailbox.take(context.getParams().getTicket());
      ++queued;
      co_await gate.addBranch();
      KJ_REQUIRE(selected != nullptr && selected->bindingSocketObservation.has_value());
      const auto& observation = *selected->bindingSocketObservation;
      KJ_REQUIRE(observation.source.get() == &reports);
      seen.push_back(observation.through.sequence);
      auto* lease = leases.find("socket-call");
      const auto accepted = leases.receiveSocketProgress("socket-call", generation, observation.through.sequence,
          100 + observation.through.sequence, [&] { ++logEvents; });
      using Progress = InvocationLeases::SocketMessage;
      KJ_REQUIRE(selected->bindingDebit != nullptr && !selected->binding->empty());
      const auto decision = selected->bindingDebit->take(lease->budget.account.get(), false);
      KJ_REQUIRE(decision.has_value() && decision->remaining == 0);
      KJ_REQUIRE(accepted == Progress::RENEWED || accepted == Progress::STALE);
      KJ_REQUIRE(lease->budget.balance().subrequests == 0);
      results.push_back(decision->result);
    }

    uint64_t queued = 0;
    uint64_t logEvents = 0;
    std::vector<uint64_t> seen;
    std::vector<BudgetDebit> results;

  private:
    SelectedIngressMailbox& mailbox;
    kj::ForkedPromise<void>& gate;
    InvocationLeases& leases;
    InvocationLeaseGeneration generation;
    WebSocketPolicyReports& reports;
  };

  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  InvocationLeases leases;
  auto generation = leases.add(invocation, InvocationLeaseState{"socket-tree", {1, 1}, 0, 100, nullptr, "ingress"});
  leases.holdSocket(invocation, generation, 100, std::make_shared<RequestLease>(timer));
  auto* lease = leases.find(invocation);
  KJ_REQUIRE(lease->budget.debit(false) == BudgetDebit::charged && lease->budget.remaining == 0);

  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  TaskErrors errors;
  kj::TaskSet background(errors);
  auto memory = std::make_shared<NativeExecutionByteBudget>(1024 * 1024);
  auto sockets = std::make_shared<InvocationSocketBudget>(128);
  NativeExecutionOwner native(io.provider->getNetwork(), timer, background, 1, sockets, memory);
  auto mailbox = std::make_shared<SelectedIngressMailbox>();
  auto reports = WebSocketPolicyReports::reserve(memory);
  KJ_REQUIRE(reports != nullptr);
  AcceptingWebSocketReports socketReports;
  reports->bindAccount(lease->budget, "socket-tree", 100, true);
  socketReports.open(invocation, reports);
  {
    auto release = kj::newPromiseAndFulfiller<void>();
    auto gate = release.promise.fork();
    auto gateway = kj::heap<Gateway>(*mailbox, gate, leases, generation, *reports);
    auto& observed = *gateway;
    capnp::TwoPartyServer server(kj::mv(gateway));
    auto pipe = io.provider->newTwoWayPipe();
    server.accept(kj::mv(pipe.ends[0]));
    capnp::TwoPartyClient client(*pipe.ends[1]);
    auto bootstrap = newLoopBindingBootstrap(client.bootstrap().castAs<v1::rpc::SelectedIngress>(), mailbox,
        memory, native, factory, timer, background, &socketReports);

    auto enqueue = [&] {
      auto request = bootstrap.startEventRequest();
      request.setCfBlobJson(envelope);
      return request.send();
    };
    auto waitForQueued = [&](uint64_t count) {
      auto deadline = timer.now() + 2 * kj::SECONDS;
      while (observed.queued < count && timer.now() < deadline) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(observed.queued == count && observed.seen.empty() && lease->budget.balance().subrequests == 0);
    };
    KJ_REQUIRE(reports->publish({1, timer.now()}));
    auto first = enqueue();
    waitForQueued(1);
    auto advance = [&] {
      for (uint64_t sequence = 2; sequence <= 128; ++sequence) KJ_REQUIRE(reports->publish({sequence, timer.now()}));
    };
    if (order != 0) advance();
    auto second = enqueue();
    waitForQueued(2);
    if (order == 0) advance();
    auto duplicate = enqueue();
    waitForQueued(3);

    release.fulfiller->fulfill();
    first.wait(io.waitScope);
    second.wait(io.waitScope);
    duplicate.wait(io.waitScope);
    const std::vector<uint64_t> expected{1, order == 0 ? 1u : 128u, 128};
    KJ_REQUIRE(observed.seen == expected && observed.logEvents == 2 && lease->socketMessageSequence == 128 &&
        lease->budget.balance().subrequests == 0 && errors.count == 0);
    if (order == 2) std::swap(observed.results[1], observed.results[2]);  // C arrived before B.
    KJ_REQUIRE(observed.results[0] == BudgetDebit::charged);
    KJ_REQUIRE(observed.results[1] == (order == 1 ? BudgetDebit::charged : BudgetDebit::subrequestsExhausted));
    KJ_REQUIRE(observed.results[2] == (order == 1 ? BudgetDebit::subrequestsExhausted : BudgetDebit::charged));
  }
  // Destroy both ends of the RPC channel before checking the transport
  // capability's last reference and its associated Binding reservation.
  socketReports.close(invocation);
  reports.reset();
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
}

void bindingMemoryRefusals() {
  class Gateway final: public v1::rpc::SelectedIngress::Server {
  public:
    unsigned opens = 0, failures = 0;
    kj::Promise<void> binding(BindingContext) override {
      ++opens; KJ_FAIL_REQUIRE("an exhausted receiving loop must not submit an event");
    }
    kj::Promise<void> bindingFailure(BindingFailureContext context) override {
      KJ_REQUIRE(context.getParams().getCode() == "OVERLOADED"); ++failures; return kj::READY_NOW;
    }
  };
  auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  TaskErrors errors; kj::TaskSet background(errors);
  // The empty RPC dispatcher fits. Adding a selected request with its envelope does not.
  auto memory = std::make_shared<NativeExecutionByteBudget>(sizeof(SelectedIngressRequest));
  auto sockets = std::make_shared<InvocationSocketBudget>(128);
  NativeExecutionOwner native(io.provider->getNetwork(), timer, background, 1, sockets, memory);
  auto gateway = kj::heap<Gateway>(); auto& observed = *gateway;
  auto bootstrap = newLoopBindingBootstrap(kj::mv(gateway), std::make_shared<SelectedIngressMailbox>(),
      memory, native, factory, timer, background);
  auto assertRefusal = [&](const HttpState& state) {
    KJ_REQUIRE(state.responses == 1 && state.status == 503 &&
        state.bytes.find("\"code\":\"OVERLOADED\"") != std::string::npos &&
        state.bytes.find("\"dispatched\":false,\"retryable\":true") != std::string::npos,
        "Binding memory denial must be a retryable HTTP 503 before dispatch");
  };
  for (bool withProps: {false, true}) {
    v1::rpc::EventDispatcher::Client dispatcher = nullptr;
    if (withProps) {
      auto request = bootstrap.startNativeEventRequest(); request.setCfBlobJson("owned-envelope");
      dispatcher = request.send().wait(io.waitScope).getDispatcher();
    } else {
      auto request = bootstrap.startEventRequest(); request.setCfBlobJson("owned-envelope");
      dispatcher = request.send().wait(io.waitScope).getDispatcher();
    }
    auto request = dispatcher.getHttpServiceRequest().send();
    auto service = factory.capnpToKj(request.getHttp());
    HttpState state; TestResponse response(state); kj::NullStream input;
    service->request(kj::HttpMethod::GET, "https://binding.test/", kj::HttpHeaders(*headers), input, response)
        .wait(io.waitScope);
    assertRefusal(state);
    KJ_REQUIRE(observed.opens == 0 && memory->snapshot() == NativeExecutionByteBudget::Totals{});
  }
  {
    auto prepared = bootstrap.startEventRequest().send().wait(io.waitScope);
    auto started = prepared.getDispatcher().jsRpcSessionRequest().send().wait(io.waitScope);
    auto call = started.getTopLevel().callRequest(); call.setMethodName("owned-envelope");
    call.getOperation().setGetProperty();
    auto error = kj::runCatchingExceptions([&] { call.send().wait(io.waitScope); });
    KJ_REQUIRE(error != kj::none && rpcFailureCode(KJ_ASSERT_NONNULL(error)) == "OVERLOADED",
        "Binding RPC preparation memory denial must preserve its platform code");
  }
  {
    kj::HttpHeaders inputHeaders(*headers); inputHeaders.add("X-Metadata", "owned-value");
    std::optional<BindingMemoryRefused> failure;
    auto headerOnly = std::make_shared<NativeExecutionByteBudget>(sizeof(kj::HttpHeaders));
    try { reserveBindingHttpMetadata(headerOnly, "https://binding.test/", inputHeaders); }
    catch (const BindingMemoryRefused& error) { failure = error; }
    KJ_REQUIRE(failure.has_value() && headerOnly->snapshot() == NativeExecutionByteBudget::Totals{});
    HttpState state; TestResponse response(state);
    unsigned reported = 0, released = 0;
    sendBindingMemoryRefusal(*failure, kj::HttpMethod::GET, inputHeaders, response,
        [&](uint status, kj::StringPtr code) {
          KJ_REQUIRE(status == 503 && code == "OVERLOADED" && released == 0 && state.responses == 0);
          ++reported;
        }, [&] {
          KJ_REQUIRE(reported == 1 && state.responses == 0,
              "the prepared execution records the refusal before request release");
          ++released;
        }).wait(io.waitScope);
    KJ_REQUIRE(reported == 1 && released == 1);
    assertRefusal(state);
  }
  timer.timeoutAfter(3 * kj::SECONDS, background.onEmpty()).wait(io.waitScope);
  KJ_REQUIRE(observed.opens == 0 && observed.failures == 1 && errors.count == 0);
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{}, "denied Binding returns every reservation");
}
void fallbackPropsMemoryRefusals() {
  class RemoteCandidate final: public BindingPreparationOwner, public SelectedIngressOwner {
  public:
    unsigned prepared = 0, dispatched = 0, classified = 0;
    bool consumeFailure = false;
    kj::Promise<v1::rpc::EventDispatcher::Client> prepareBinding(
        std::shared_ptr<const SelectedIngressRequest>, std::shared_ptr<IngressAttemptOpener>, FallbackProps props) override {
      ++prepared;
      // A candidate on another node needs CONTROL's owned props before it can
      // forward. Exercise both propagation and the dispatcher's classification.
      try { auto owned = co_await props(); ++dispatched; }
      catch (const kj::Exception& error) {
        KJ_REQUIRE(rpcFailureCode(error) == "OVERLOADED",
            "fallback props memory denial must cross the coroutine boundary with its code");
        ++classified;
        if (!consumeFailure) throw;
      }
      co_return v1::rpc::EventDispatcher::Client(nullptr);
    }
    void observeRpcFailure(const std::string&) override {}
    void observeForwardingRefusals(uint64_t) override { KJ_FAIL_REQUIRE("unused forwarding refusal"); }
    kj::Promise<void> requestSelected(std::shared_ptr<const SelectedIngressRequest>, kj::HttpMethod,
        kj::StringPtr, const kj::HttpHeaders&, kj::AsyncInputStream&, Response&) override {
      KJ_FAIL_REQUIRE("unused selected ingress");
    }
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response&) override { KJ_FAIL_REQUIRE("unused ingress"); }
  } owner;
  class Transport final: public v1::rpc::IngressExecutionTransport::Server {
  public:
    kj::Promise<void> openAttempt(OpenAttemptContext) override { KJ_FAIL_REQUIRE("must not open a refused event"); }
    kj::Promise<void> fallbackProps(FallbackPropsContext context) override {
      context.getResults().getProps().initAs<capnp::Data>(16384);
      return kj::READY_NOW;
    }
  };
  auto io = kj::setupAsyncIo();
  capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  auto memory = std::make_shared<NativeExecutionByteBudget>(4096 + ExecutionGrantHandoff::RECORD_BYTES);
  auto mailbox = std::make_shared<SelectedIngressMailbox>();
  capnp::TwoPartyServer server(newSelectedIngressGateway(owner, factory, mailbox, memory, &owner));
  auto pipe = io.provider->newTwoWayPipe(); server.accept(kj::mv(pipe.ends[0]));
  capnp::TwoPartyClient client(*pipe.ends[1]);
  auto gateway = client.bootstrap().castAs<v1::rpc::SelectedIngress>();
  for (bool rpc: {false, true}) for (bool classified: {false, true}) {
    owner.consumeFailure = classified;
    auto selected = std::make_shared<SelectedIngressRequest>();
    selected->binding = "remote-candidate"; selected->bindingRpc = rpc;
    selected->memory = std::make_unique<NativeExecutionByteCredit>(memory, NativeExecutionBytes::BINDING, 4096);
    auto receiver = ExecutionGrantHandoff::reserve(memory);
    KJ_REQUIRE(selected->memory->isAcquired() && receiver.has_value());
    selected->grantReturn = receiver->sender();
    auto request = gateway.bindingRequest(); request.setTicket(mailbox->put(selected));
    request.setTransport(kj::heap<Transport>());
    if (rpc) {
      auto error = kj::runCatchingExceptions([&] { request.send().wait(io.waitScope); });
      KJ_REQUIRE(error != kj::none && rpcFailureCode(KJ_ASSERT_NONNULL(error)) == "OVERLOADED");
    } else {
      auto result = request.send().wait(io.waitScope);
      auto http = result.getDispatcher().getHttpServiceRequest().send();
      auto service = factory.capnpToKj(http.getHttp());
      HttpState state; TestResponse response(state); kj::NullStream input;
      service->request(kj::HttpMethod::GET, "https://remote/", kj::HttpHeaders(*headers), input, response)
          .wait(io.waitScope);
      KJ_REQUIRE(state.status == 503 && state.bytes.find("\"code\":\"OVERLOADED\"") != std::string::npos &&
          state.bytes.find("\"dispatched\":false") != std::string::npos,
          "a remote candidate's props refusal must remain HTTP OVERLOADED");
    }
    KJ_REQUIRE(owner.dispatched == 0 && !receiver->take() && mailbox->size() == 0);
  }
  KJ_REQUIRE(owner.prepared == 4 && owner.classified == 4 && memory->snapshot() == NativeExecutionByteBudget::Totals{});
}
void rpcCallReports(bool releaseWhileHeld) {
  struct Observations {
    unsigned starts = 0, updates = 0, releases = 0, outstanding = 0, peak = 0;
    uint64_t calls = 0;
    std::map<std::string, uint64_t> failures;
    kj::Own<kj::PromiseFulfiller<void>> ack;
  } state;
  class HeldControl final: public Rpc::Server {
  public:
    explicit HeldControl(Observations& state): state(state) {}
    kj::Promise<void> watchExit(WatchExitContext) override { return kj::NEVER_DONE; }
    kj::Promise<void> rpcEvent(RpcEventContext context) override {
      const auto params = context.getParams();
      if (params.getEvent() == Rpc::RpcEvent::STARTED) { ++state.starts; co_return; }
      KJ_REQUIRE(params.getEvent() == Rpc::RpcEvent::CALL || params.getEvent() == Rpc::RpcEvent::RELEASED);
      ++state.outstanding; state.peak = std::max(state.peak, state.outstanding);
      KJ_DEFER(--state.outstanding);
      ++state.updates;
      KJ_REQUIRE(params.getCalls() >= state.calls);
      state.calls = params.getCalls();
      for (auto failure: params.getFailures()) state.failures[failure.getCode().cStr()] += failure.getCount();
      if (params.getEvent() == Rpc::RpcEvent::RELEASED) { ++state.releases; co_return; }
      auto gate = kj::newPromiseAndFulfiller<void>(); state.ack = kj::mv(gate.fulfiller);
      co_await gate.promise;
    }
  private:
    Observations& state;
  };
  auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  capnp::TwoPartyServer server(kj::heap<HeldControl>(state));
  auto pipe = io.provider->newTwoWayPipe(); server.accept(kj::mv(pipe.ends[0]));
  capnp::TwoPartyClient client(*pipe.ends[1]);
  TaskErrors errors; kj::TaskSet background(errors);
  auto memory = std::make_shared<NativeExecutionByteBudget>(IngressExecutionHttp::CLIENT_BYTES + 4096);
  auto owner = std::make_shared<IngressExecutionHttp>(client.bootstrap().castAs<Rpc>(), factory, timer, background, memory);
  auto pumpUntil = [&](auto condition) {
    const auto end = timer.now() + 3 * kj::SECONDS;
    while (!condition() && timer.now() < end) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(condition(), "RPC count report timed out");
  };
  owner->startRpc().wait(io.waitScope);
  owner->rpcEvent(Rpc::RpcEvent::CALL);
  pumpUntil([&] { return state.updates == 1; });
  KJ_REQUIRE(state.calls == 1 && state.starts == 1);
  auto oneReportTask = [&] {
    // TaskSet exposes one trace line per queued promise. Count the sender's
    // retained work too: a receiver snapshot can miss messages still queued
    // behind a blocked socket, even after pumping the event loop.
    const auto pending = background.trace();
    KJ_REQUIRE(pending.size() > 0 && std::string(pending.cStr()).find('\n') == std::string::npos,
        "unacknowledged RPC counts must retain only one background task");
  };
  oneReportTask();
  for (unsigned i = 0; i < 10000; ++i) owner->rpcEvent(Rpc::RpcEvent::CALL);
  oneReportTask();
  timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(state.updates == 1 && state.outstanding == 1,
      "unacknowledged RPC counts must occupy only one CONTROL request");
  for (unsigned i = 0; i < 10000; ++i)
    owner->rpcEvent(Rpc::RpcEvent::FAILED, i % 2 ? "LEASE_EXPIRED" : "DO_CODE_UPDATED");
  oneReportTask();
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::BINDING)] > 0,
      "queued failure codes must be charged before their RPC allocation");
  // Exercise the actual observed method-call path while CONTROL's ACK is held.
  // Neither exhausted accounting memory nor an oversized code may replace the
  // target's error, and both observations must survive the bounded flush.
  class FailedTarget final: public v1::rpc::JsRpcTarget::Server {
  public:
    explicit FailedTarget(std::string code): code(std::move(code)) {}
    kj::Promise<void> call(CallContext) override {
      return tagRpcError(KJ_EXCEPTION(FAILED, "jsg.Error: original target failure"), code.c_str());
    }
  private:
    std::string code;
  };
  for (bool fullBudget: {true, false}) {
    uint64_t used = 0;
    for (auto bytes: memory->snapshot()) used += bytes;
    NativeExecutionByteCredit fill(memory, NativeExecutionBytes::BINDING,
        fullBudget ? memory->limit - used : 0);
    KJ_REQUIRE(fill.isAcquired());
    const auto code = fullBudget ? std::string("ORIGINAL_TARGET_FAILURE") : std::string(129, 'X');
    auto done = kj::newPromiseAndFulfiller<void>();
    v1::rpc::JsRpcTarget::Client native(kj::heap<FailedTarget>(code));
    auto target = capnp::membrane(capnp::Capability::Client(kj::mv(native)),
        kj::refcounted<binding_rpc::LeaseMembrane>(kj::NEVER_DONE, [] {}, nullptr, kj::READY_NOW,
            kj::mv(done.fulfiller), [] {}, [owner](const std::string& code) {
          owner->rpcEvent(Rpc::RpcEvent::FAILED, code);
        })).castAs<v1::rpc::JsRpcTarget>();
    auto error = kj::runCatchingExceptions([&] {
      auto request = target.callRequest(); request.setMethodName("fail");
      request.getOperation().setGetProperty(); request.send().wait(io.waitScope);
    });
    KJ_REQUIRE(error != kj::none && rpcFailureCode(KJ_ASSERT_NONNULL(error)) == code,
        "failure observation must preserve the method call's original code");
    oneReportTask();
  }
  if (releaseWhileHeld) owner->rpcEvent(Rpc::RpcEvent::RELEASED);
  timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(state.updates == 1 && state.outstanding == 1 && state.releases == 0,
      "unacknowledged RPC counts must occupy only one CONTROL request");
  auto ack = kj::mv(state.ack); ack->fulfill();
  pumpUntil([&] { return state.updates == 2; });
  KJ_REQUIRE(state.calls == 10001 && state.peak == 1);
  if (!releaseWhileHeld) {
    owner->rpcEvent(Rpc::RpcEvent::RELEASED);
    auto finalAck = kj::mv(state.ack); finalAck->fulfill();
  }
  pumpUntil([&] { return state.releases == 1; });
  timer.timeoutAfter(3 * kj::SECONDS, background.onEmpty()).wait(io.waitScope);
  KJ_REQUIRE(state.calls == 10001 && state.updates == (releaseWhileHeld ? 2 : 3) && state.peak == 1 && errors.count == 0);
  KJ_REQUIRE(state.failures.size() == 3 && state.failures["LEASE_EXPIRED"] == 5000 &&
      state.failures["DO_CODE_UPDATED"] == 5000 && state.failures["EXECUTION_FAILED"] == 2,
      "failure counts, including uncharged fallback, must survive coalescing and final release");
  owner.reset();
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
}

void runHttp(unsigned mode, const std::string& code = "OUTBOUND_UNAVAILABLE") {
  auto memory = std::make_shared<NativeExecutionByteBudget>(
      INGRESS_CONTROL_BYTES + IngressExecutionHttp::CLIENT_BYTES);
  State state; state.chargedMemory = memory;
  if (code == "MEMORY_LIMIT_EXCEEDED" || code == "CPU_LIMIT_EXCEEDED" || code == "PROCESS_MEMORY_PRESSURE")
    state.limitCode = code;
  {
    auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
    capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
    auto headers = builder.build();
    auto control = newIngressExecutionControl(kj::heap<Policy>(state, *headers), factory, memory);
    capnp::TwoPartyServer server(kj::mv(*control)); control.reset();
    auto pipe = io.provider->newTwoWayPipe(); server.accept(kj::mv(pipe.ends[0]));
    capnp::TwoPartyClient client(*pipe.ends[1]);
    TaskErrors errors; kj::TaskSet background(errors);
    auto exhausted = std::make_shared<NativeExecutionByteBudget>(IngressExecutionHttp::CLIENT_BYTES - 1);
    KJ_REQUIRE(kj::runCatchingExceptions([&] {
      auto denied = std::make_shared<IngressExecutionHttp>(
          client.bootstrap().castAs<Rpc>(), factory, timer, background, exhausted);
    }) != kj::none);
    KJ_REQUIRE(exhausted->snapshot() == NativeExecutionByteBudget::Totals{} && state.watched == 0,
        "owner memory denial must precede CONTROL watch or execution");
    auto owner = std::make_shared<IngressExecutionHttp>(client.bootstrap().castAs<Rpc>(), factory, timer, background, memory);
    auto pumpUntil = [&](auto condition) {
      const auto end = timer.now() + 3 * kj::SECONDS;
      while (!condition() && timer.now() < end) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(condition(), "HTTP control condition timed out");
    };
    pumpUntil([&] { return state.watched == 1; });
    if (mode == 6) {
      auto ready = owner->watchOpening(kj::NEVER_DONE);
      state.watchGate->reject(KJ_EXCEPTION(DISCONNECTED, "fixture exited before admission"));
      auto error = kj::runCatchingExceptions([&] { ready.wait(io.waitScope); });
      KJ_REQUIRE(error != kj::none);
      auto resolution = owner->openingFailure(KJ_ASSERT_NONNULL(error)).wait(io.waitScope);
      KJ_REQUIRE(resolution.refusal.get() != nullptr && state.failures == 1 && state.failure->opening);
    } else {
      HttpState http; TestResponse response(http); kj::NullStream input;
      OpenEvent opened{nullptr, kj::READY_NOW};
      opened.httpEvents.responseStarted = [&] { ++http.nativeStarted; };
      opened.httpEvents.requestFinished = [&] { ++http.nativeFinished; };
      opened.httpEvents.outcome = [&](uint status, kj::StringPtr code) { state.report(status, code); };
      auto service = owner->wrapNative(kj::heap<TestBackend>(http, mode, code), opened, {});
      KJ_REQUIRE(!opened.httpEvents.requestFinished, "native accounting must have a single owner");
      auto relay = relayHttp(background, kj::mv(service), kj::HttpMethod::GET,
          kj::str("http://fixture/"), kj::HttpHeaders(*headers), input, response, owner->hooks()).eagerlyEvaluate(nullptr);
      if (mode == 4 || mode == 5) {
        pumpUntil([&] { return http.gate.get() != nullptr; });
        if (mode == 4) state.watchGate->reject(KJ_EXCEPTION(DISCONNECTED, "fixture exited during request"));
      }
      if (mode == 5) {
        relay = nullptr;
        KJ_REQUIRE(http.ended == 1 && http.responses == 0 && state.failures == 0 && state.completed == 0);
      } else if (mode == 2) {
        KJ_REQUIRE(kj::runCatchingExceptions([&] { relay.wait(io.waitScope); }) != kj::none);
        KJ_REQUIRE(http.responses == 1 && http.status == 200 && http.bytes == "abc" && http.closed == 1);
        KJ_REQUIRE(state.failures == 1 && state.failure->responseStatus == 200 && state.completed == 0);
        KJ_REQUIRE(state.outcome.has_value() && state.outcome->first == 200 && state.outcome->second == state.limitCode,
            "the first outcome must retain the started status and CONTROL's process limit code");
      } else {
        timer.timeoutAfter(3 * kj::SECONDS, kj::mv(relay)).wait(io.waitScope);
        if (mode == 0 || mode == 3) {
          pumpUntil([&] { return http.gate.get() != nullptr && state.completed == 1; });
          KJ_REQUIRE(http.bytes == "abc" && http.closed == 1 && !background.isEmpty() && http.ended == 0,
              "response completion must release the writer before backend completion");
          if (mode == 3) http.gate->reject(tagRpcError(KJ_EXCEPTION(FAILED, "fixture late failure"), code.c_str()));
          else http.gate->fulfill();
        } else {
          KJ_REQUIRE(http.responses == 1 && http.status == 503 && http.bytes == "refused");
          KJ_REQUIRE(state.failures == 1 && !state.failure->opening && state.failure->code == (mode == 4 ? "EXECUTION_FAILED" : code));
          if (mode == 7) { KJ_REQUIRE(state.failure->detail == "execution failure detail exceeded metadata limit"); }
        }
        timer.timeoutAfter(3 * kj::SECONDS, background.onEmpty()).wait(io.waitScope);
        KJ_REQUIRE(state.completed == 1 && state.at >= 0 && state.wall != 0);
        KJ_REQUIRE(state.late == (mode == 3 ? 1 : 0));
        if (mode == 3) {
          KJ_REQUIRE(state.failure->code == code && state.failure->responseStatus == 200);
          KJ_REQUIRE(state.outcome.has_value() && state.outcome->first == 200 && state.outcome->second == state.limitCode,
              "late failure carries the completed response status to CONTROL for classification");
        }
        if (mode == 0 || mode == 3) { KJ_REQUIRE(state.failures == 0); }
        KJ_REQUIRE(http.calls == 1 && http.ended == 1);
      }
      KJ_REQUIRE(http.nativeFinished == 1);
      KJ_REQUIRE(http.nativeStarted == (mode == 0 || mode == 2 || mode == 3 ? 1 : 0),
          "a CONTROL refusal is not a native execution response");
    }
    owner.reset();
    pumpUntil([&] { return state.watchEnded == 1; });
    KJ_REQUIRE(errors.count == 0, errors.detail.c_str());
  }
  KJ_REQUIRE(state.destroyed == 1 && memory->snapshot() == NativeExecutionByteBudget::Totals{});
}
}  // namespace

int main(int argc, char** argv) {
  if (argc > 1 && kj::StringPtr(argv[1]) == "limit-outcome") {
    for (const auto* code: {"MEMORY_LIMIT_EXCEEDED", "CPU_LIMIT_EXCEEDED", "PROCESS_MEMORY_PRESSURE"}) {
      runHttp(2, code); runHttp(3, code);
    }
    return 0;
  }
  if (argc > 1 && kj::StringPtr(argv[1]) == "websocket-binding-refill") {
    enqueueAccounting();
    for (unsigned order = 0; order < 3; ++order) webSocketBindingRefill(order);
    return 0;
  }
  if (argc > 1 && kj::StringPtr(argv[1]) == "binding-memory") {
    bindingMemoryRefusals(); fallbackPropsMemoryRefusals(); return 0;
  }
  if (argc > 1 && kj::StringPtr(argv[1]) == "rpc-counts") {
    rpcCallReports(false); rpcCallReports(true); return 0;
  }
  if (argc > 1 && kj::StringPtr(argv[1]) == "upgrade") {
    runUpgrade(0); runUpgrade(1); runUpgrade(2); return 0;
  }
  if (argc > 1 && kj::StringPtr(argv[1]) == "native-upgrade-response") {
    nativeUpgradeResponse(true);
    nativeUpgradeResponse(true, ACCEPTING_HANDOFF_NONCE, true);
    nativeUpgradeResponse(true, "ffffffffffffffffffffffffffffffff", true);
    nativeUpgradeResponse(false);
    return 0;
  }
  if (argc > 1) {
    for (unsigned mode = 0; mode < 8; ++mode) runHttp(mode);
    for (const auto* code: {"NOT_SUPPORTED", "DO_CODE_UPDATED", "PROCESS_MEMORY_PRESSURE", "INGRESS_DRAIN_CUT"}) {
      runHttp(1, code); runHttp(3, code);
    }
    for (const auto* code: {"MEMORY_LIMIT_EXCEEDED", "CPU_LIMIT_EXCEEDED", "PROCESS_MEMORY_PRESSURE"}) {
      runHttp(2, code); runHttp(3, code);
    }
    return 0;
  }
  ingressAttemptAccounting();
  for (unsigned mode = 0; mode < 6; ++mode) run(mode);
  State state;
  auto memory = std::make_shared<NativeExecutionByteBudget>(INGRESS_CONTROL_BYTES - 1);
  capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  KJ_REQUIRE(!newIngressExecutionControl(kj::heap<Policy>(state, *headers), factory, memory));
  KJ_REQUIRE(state.destroyed == 1 && memory->snapshot() == NativeExecutionByteBudget::Totals{});
}
