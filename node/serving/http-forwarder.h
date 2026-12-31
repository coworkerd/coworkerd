#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"
#include "serving/websocket-relay.h"
#include "serving/admission-http.h"
#include "serving/peer-forwarder.h"

#include "http-relay.h"
#include "execution-http.h"
#include "coworkerd.capnp.h"
#include "process-pool.h"
#include "request-lease.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/array.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/function.h>
#include <kj/memory.h>
#include <kj/string.h>
#include <kj/time.h>

#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace {

// Forwards an ingress request to the Worker that serves it, and its response to the client. The ingress
// handling ends when the response is complete -- its last byte written to the client when its
// length is known (no byte for HEAD, 204, 304 or an empty body) -- not when the backend's RPC returns:
// the client may already reuse the connection for its next request. A backend result that arrives
// after that is only recorded (one line, `lateBackendFailures`) and leaves the connection alone. A
// response of unknown length ends with the backend's return: over Cap'n Proto its end cannot be told
// from a backend that died (a dropped body stream is ended implicitly). A backend that fails before
// the response is complete fails this request (the client sees it cut off). The backend's
// call is never cancelled by an early end, so the call accounting -- in-flight calls, the contexts a
// drain waits for -- still follows the backend.
// An upgrade request at the ingress (GatewayService) owns one node place while the handshake is pending or the relay
// is open. The tenant is recorded for diagnostics.
// The registry place transfers independently of the handshake and its
// routing metadata. Keep the original reservation tenant through cleanup.
struct IngressSocketPlace {
  WebSocketRegistry& registry;
  const std::string* reserved;
  IngressSocketPlace(WebSocketRegistry& registry, const std::string& tenant)
      : registry(registry), reserved(registry.reserve(tenant)) {}
  IngressSocketPlace(IngressSocketPlace&& other) noexcept
      : registry(other.registry), reserved(std::exchange(other.reserved, nullptr)) {}
  const std::string& tenant() const {
    KJ_REQUIRE(reserved != nullptr, "no ingress WebSocket place");
    return *reserved;
  }
  void release() {
    if (auto* tenant = std::exchange(reserved, nullptr)) registry.release(*tenant);
  }
  ~IngressSocketPlace() { release(); }
};
struct IngressWebSocket: IngressSocketPlace {
  using IngressSocketPlace::IngressSocketPlace;
  std::string workerId, versionId, treeId, executingNodeId;
  bool forwarded = false;
  double receivedAtMonotonicMs = monotonicTimeMs();
};

class HttpForwarder final: private kj::TaskSet::ErrorHandler {
public:
  HttpForwarder(ServerCore& server, PeerForwarder& peerForwarder, capnp::HttpOverCapnpFactory& factory)
      : server(server), peerForwarder(peerForwarder), factory(factory), tasks(*this) {}

  // `webSocket`: the request is an upgrade the ingress let through; a 101 from the Worker makes it a connection, relayed
  // here until it ends.
  kj::Promise<void> forward(
      OpenEvent opened,
      kj::HttpMethod method,
      kj::String url,
      kj::HttpHeaders headers,
      kj::AsyncInputStream& requestBody,
      kj::HttpService::Response& response, std::shared_ptr<coworkerd::RequestLease> requestLease,
      SharedPathTiming timing, std::string target, std::unique_ptr<IngressWebSocket> webSocket) {
    const auto requestLength = requestBody.tryGetLength();
    const bool bodylessRead = (method == kj::HttpMethod::GET || method == kj::HttpMethod::HEAD) &&
        requestLength.orDefault(1) == 0;
    kj::Own<kj::HttpService> workerService;
    const bool forwardedUpgrade = webSocket && webSocket->forwarded;
    if (forwardedUpgrade) {
      workerService = peerForwarder.openForwardedUpgrade(opened.dispatcher);
      if (workerService.get() != nullptr) pathMark(timing, "peer-websocket-direct");
    } else if (webSocket || bodylessRead) {
      auto upgradeAt = webSocket ? std::optional(webSocket->receivedAtMonotonicMs) : std::nullopt;
      workerService = server.openLocalRootHttp(opened.dispatcher, upgradeAt);
    }
    const bool direct = workerService.get() != nullptr;
    const bool localUpgrade = webSocket && !forwardedUpgrade && direct;
    capnp::RemotePromise<rpc::EventDispatcher::GetHttpServiceResults> getHttp = nullptr;
    if (!direct) {
      getHttp = opened.dispatcher.getHttpServiceRequest().send();
      workerService = factory.capnpToKj(getHttp.getHttp());
    }
    if (webSocket) opened.dispatcher = nullptr;
    if (!webSocket) {
      server.recordHttpForward(direct);
      co_await coworkerd::relayExecutionHttp(tasks,
          kj::mv(workerService).attach(kj::mv(getHttp)), std::move(opened), requestLease,
          server.clock(), method, kj::mv(url), kj::mv(headers), requestBody, response, coworkerd::HttpRelayHooks{
        .headers = [timing](uint) { pathMark(timing, "response-headers"); },
        .complete = [] { return wallTimeMsForTest(); },
        .lateFailure = [this, target = std::move(target)](const kj::Exception& error, uint64_t completedAt) {
          server.lateBackendFailure(target, error, completedAt);
        },
      });
      pathMark(timing, "response-end");
      if (timing) timing->emit();
      co_return;
    }
    auto exchange = kj::heap<Exchange>(server, response, method, timing, std::move(target),
        std::move(requestLease), std::move(webSocket), localUpgrade);
    auto& ref = *exchange;
    auto body = kj::newOneWayPipe(requestLength);
    auto ownHeaders = kj::heap(kj::mv(headers));
    auto backend = workerService->request(method, url, *ownHeaders, *body.in, ref);
    ref.track(kj::mv(backend).attach(kj::mv(body.in), kj::mv(workerService), kj::mv(getHttp), kj::mv(url),
        kj::mv(ownHeaders), kj::mv(opened.ready)));
    auto upload = requestBody.pumpTo(*body.out)
        .then([out = kj::mv(body.out)](uint64_t) mutable {
      // Destroying the request body writes HTTP EOF. Do this as soon as upload completes instead
      // of retaining it until the response pump also finishes, which would deadlock duplex echo.
      out = nullptr;
    });
    co_await kj::joinPromisesFailFast(kj::arr(kj::mv(upload), ref.whenDone()));
    pathMark(timing, "response-end");
    if (timing) timing->emit();
    // A connection's relay ended: its socket to the client goes before the request here returns, as KJ requires.
    ref.endWebSocket();
    // The response is complete; the backend's return may still be on its way.
    if (!ref.backendSettled()) tasks.add(ref.releaseBackend().attach(kj::mv(exchange)));
  }

private:
  // The response the backend sends, relayed to the client as it arrives.
  class Exchange final: public LocalWebSocketResponse {
  public:
    Exchange(ServerCore& server, kj::HttpService::Response& client, kj::HttpMethod method, SharedPathTiming timing,
        std::string target, std::shared_ptr<coworkerd::RequestLease> requestLease,
        std::unique_ptr<IngressWebSocket> webSocket, bool localUpgrade)
        : server(server), client(client), method(method), timing(std::move(timing)), target(std::move(target)),
          requestLease(std::move(requestLease)), localUpgrade(localUpgrade), webSocket(std::move(webSocket)) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      done = kj::mv(paf.promise);
      doneFulfiller = kj::mv(paf.fulfiller);
    }
    ~Exchange() noexcept(false) {
      KJ_IF_SOME(cancel, cancelLocalHandoff) { cancel(); }
    }
    void track(kj::Promise<void> request) {
      backend = request.then([this]() { settled(kj::none); }, [this](kj::Exception&& error) { settled(kj::mv(error)); })
          .eagerlyEvaluate(nullptr);
    }
    // Resolves once the response is complete or the backend returned; rejects when the backend failed first.
    kj::Promise<void> whenDone() { return kj::mv(done); }
    bool backendSettled() const { return isSettled; }
    kj::Promise<void> releaseBackend() { return kj::mv(backend); }

    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr statusText, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
      KJ_REQUIRE(!started, "the backend sent a second response");
      pathMark(timing, "response-headers");
      started = true;
      // A regular HTTP response declines the upgrade. Its body can outlive the handshake.
      webSocket.reset();
      expected = expectedBodySize;
      clientBody = client.send(status, statusText, headers, expectedBodySize);
      bool empty = method == kj::HttpMethod::HEAD;
      KJ_IF_SOME(size, expected) { empty = empty || size == 0; }
      if (empty) {
        complete();
        return kj::heap<kj::NullStream>();
      }
      return kj::heap<Relay>(*this);
    }
    // The Worker answered the upgrade with 101: KJ answers the client's handshake (Sec-WebSocket-Accept) with the Worker's
    // headers, and the connection's relay on this node runs between the client and a pipe whose other end goes back
    // toward the node that executes it (this one or another).
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      KJ_REQUIRE(webSocket != nullptr && !started, "a WebSocket was not requested");
      pathMark(timing, "response-headers");
      started = true;
      auto socket = client.acceptWebSocket(headers);
      server.webSockets().accountReceive(*socket);
      requestLease->beginDrain();
      // The local execution relay owns the client socket through the close.
      if (localUpgrade) return socket;
      WebSocketRelay::Identity identity;
      identity.nodeId = server.placementConfig().serverId;
      identity.workerId = webSocket->workerId; identity.versionId = webSocket->versionId; identity.treeId = webSocket->treeId;
      identity.forwarded = webSocket->forwarded;
      identity.peerNodeId = webSocket->forwarded ? webSocket->executingNodeId : std::string();
      identity.protocol = headerValue(headers, "sec-websocket-protocol");
      identity.handshakeMs = monotonicTimeMs() - webSocket->receivedAtMonotonicMs;
      auto pipe = kj::newWebSocketPipe();
      relay = kj::heap<WebSocketRelay>(server.webSockets(), server.clock(), WebSocketRegistry::Role::INGRESS, std::move(identity),
          kj::mv(socket), kj::mv(pipe.ends[1]), WebSocketRelay::Hooks{
            .propagateAbruptClose = true, .clientReceiveBudgeted = true});
      relayTask = relay->run().then([this]() { complete(); }, [this](kj::Exception&&) { complete(); }).eagerlyEvaluate(nullptr);
      return kj::mv(pipe.ends[0]);
    }
    // Give back the ingress place with the relay. The backend may still be finishing.
    void endWebSocket() {
      relayTask = kj::none;
      relay = nullptr;
      webSocket.reset();
    }
    void endLocalWebSocket() override {
      KJ_ASSERT(localUpgrade);
      webSocket.reset();
      complete();
    }
    void keepLocalManagedSocket(kj::Promise<void> closed, kj::Function<void()> cancel) override {
      KJ_ASSERT(localUpgrade && webSocket && cancelLocalHandoff == kj::none);
      cancelLocalHandoff = kj::mv(cancel);
      relayTask = kj::mv(closed).then([this]() {
        endLocalWebSocket();
      }).eagerlyEvaluate(nullptr);
      if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
        auto gate = fs::path(test) / "cancel-committed-local-exchange";
        std::error_code error;
        if (fs::exists(gate, error)) {
          std::cout << "[websocket-test] committed exchange awaiting cancellation" << std::endl;
          cancelLocalHandoffForTest = server.clock().timeoutAfter(45 * kj::SECONDS,
              waitForSocketTestGate(server.clock(), std::move(gate))).then([this]() {
            if (doneFulfiller->isWaiting()) {
              doneFulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "test canceled the committed exchange"));
            }
          }).eagerlyEvaluate(nullptr);
        }
      }
    }

  private:
    class Relay final: public kj::AsyncOutputStream {
    public:
      explicit Relay(Exchange& exchange): exchange(exchange) {}
      kj::Promise<void> write(kj::ArrayPtr<const kj::byte> buffer) override { return exchange.write(buffer.size(), buffer); }
      kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
        uint64_t size = 0;
        for (auto& piece : pieces) size += piece.size();
        return exchange.write(size, pieces);
      }
      kj::Promise<void> whenWriteDisconnected() override {
        return exchange.clientBody.get() != nullptr ? exchange.clientBody->whenWriteDisconnected() : kj::Promise<void>(kj::NEVER_DONE);
      }
    private:
      Exchange& exchange;
    };

    template <typename Data>
    kj::Promise<void> write(uint64_t size, Data data) {
      if (size == 0) return kj::READY_NOW;
      KJ_REQUIRE(clientBody.get() != nullptr && !completed, "response body written after its end");
      written += size;
      return clientBody->write(data).then([this]() {
        KJ_IF_SOME(length, expected) { if (written >= length) complete(); }
      });
    }
    void complete() {
      if (completed) return;
      completed = true;
      completedAtUnixMs = wallTimeMsForTest();
      clientBody = nullptr;  // the response is whole; the client may reuse its connection
      requestLease->beginDrain();
      if (doneFulfiller->isWaiting()) doneFulfiller->fulfill();
    }
    void settled(kj::Maybe<kj::Exception> failure) {
      isSettled = true;
      // A connection ends with its relay, which sees the backend's failure on its own side.
      if (relay.get() != nullptr || cancelLocalHandoff != kj::none) return;
      KJ_IF_SOME(error, failure) {
        if (completed) {
          server.lateBackendFailure(target, error, completedAtUnixMs);
          return;
        }
        if (clientBody.get() != nullptr) {
          clientBody->abortWrite(error.clone());
          clientBody = nullptr;
        }
        if (doneFulfiller->isWaiting()) doneFulfiller->reject(kj::mv(error));
        return;
      }
      if (!completed && !started) {
        if (doneFulfiller->isWaiting()) doneFulfiller->reject(KJ_EXCEPTION(FAILED, "the backend returned without a response"));
        return;
      }
      // The backend finished an unknown-length body. Closing the writer sends EOF.
      // A body shorter than its declared length makes the client connection close.
      complete();
    }

    ServerCore& server;
    kj::HttpService::Response& client;
    kj::HttpMethod method;
    SharedPathTiming timing;
    std::string target;
    std::shared_ptr<coworkerd::RequestLease> requestLease;
    kj::Promise<void> done = nullptr;
    kj::Own<kj::PromiseFulfiller<void>> doneFulfiller;
    kj::Own<kj::AsyncOutputStream> clientBody;
    kj::Maybe<uint64_t> expected;
    uint64_t written = 0, completedAtUnixMs = 0;
    bool started = false, completed = false, isSettled = false;
    const bool localUpgrade;
    std::unique_ptr<IngressWebSocket> webSocket;
    kj::Maybe<kj::Function<void()>> cancelLocalHandoff;
    kj::Maybe<kj::Promise<void>> cancelLocalHandoffForTest;
    kj::Own<WebSocketRelay> relay;
    kj::Maybe<kj::Promise<void>> relayTask;  // destroyed before the relay
    // Last: destroyed first, with the backend's relay into this exchange.
    kj::Promise<void> backend = nullptr;
  };

  void taskFailed(kj::Exception&& error) override {
    std::cerr << "[server] forwarder task failed: " << cleanReason(error.getDescription().cStr()) << std::endl;
  }

  ServerCore& server;
  PeerForwarder& peerForwarder;
  capnp::HttpOverCapnpFactory& factory;
  kj::TaskSet tasks;
};

}  // namespace
