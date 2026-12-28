#pragma once

#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <capnp/compat/http-over-capnp.h>
#include <functional>

namespace coworkerd {

// An ordinary HTTP exchange owned entirely by the calling event loop. The
// hooks are owner-local observers, not control-plane objects sent across loops.
// A committed socket can outlive the HTTP response. Its task owns the streams,
// never the borrowed Response, and the accepting loop drains these separately.
struct HttpRelayUpgrade {
  kj::TaskSet* owner = nullptr;
  kj::Promise<void> lifetime = nullptr;
  // A direct registration can retain the streams without a lifetime task.
  // Its capture rolls back if the HTTP handler is canceled before delivery.
  kj::Maybe<kj::Function<void(kj::Maybe<kj::Promise<void>>)>> adopt;
};

struct HttpRelayHooks {
  // optional: only the accepting policy tracks status, completion and late failures.
  std::function<void(unsigned int)> headers;
  std::function<uint64_t()> complete;
  std::function<void(const kj::Exception&, uint64_t)> lateFailure;
  // optional: only an upgrade owner handles the socket and its settlement.
  std::function<kj::Promise<void>(kj::HttpHeaders, kj::Own<kj::WebSocket>, HttpRelayUpgrade&)> webSocket;
  std::function<void(const kj::Exception*)> webSocketSettled;
  bool transferCall = false;
  // The direct native wire endpoint owns disconnect and cannot shorten the RPC path.
  bool nativeSocket = false;
  capnp::HttpOverCapnpFactory::WebSocketReceiver::WebSocketCall::Bind bind = nullptr;
};

class HttpRelayExchange final: public capnp::HttpOverCapnpFactory::WebSocketReceiver {
public:
  HttpRelayExchange(kj::HttpService::Response& client, kj::HttpMethod method, HttpRelayHooks hooks,
      kj::Own<void> upgradeDispatcher = {})
      : client(client), method(method), hooks(std::move(hooks)), upgradeDispatcher(kj::mv(upgradeDispatcher)) {
    auto signal = kj::newPromiseAndFulfiller<void>();
    done = kj::mv(signal.promise);
    doneFulfiller = kj::mv(signal.fulfiller);
    if (this->hooks.transferCall) {
      auto handoff = kj::newPromiseAndFulfiller<void>();
      call = WebSocketCall{kj::mv(handoff.promise), kj::none, this->hooks.nativeSocket, this->hooks.bind};
      committed = kj::mv(handoff.fulfiller);
    }
  }

  WebSocketCall* webSocketCall() override {
    KJ_IF_SOME(value, call) { return &value; }
    return nullptr;
  }

  void track(kj::Promise<void> request) {
    backend = request.then([this] { settled(kj::none); },
        [this](kj::Exception&& error) { settled(kj::mv(error)); }).eagerlyEvaluate(nullptr);
  }
  kj::Promise<void> whenDone() { return kj::mv(done); }
  bool backendSettled() const { return isSettled; }
  bool upgraded() const { return socketTaken; }
  HttpRelayUpgrade takeUpgrade() {
    KJ_REQUIRE(socketTaken);
    // The setup callback borrows the public Response. No user of it may
    // survive the end of the HTTP handler, including the backend observer.
    socketWork = nullptr;
    hooks.webSocket = {};
    hooks.headers = {};
    hooks.complete = {};
    hooks.lateFailure = {};
    doneFulfiller = nullptr;
    if (upgrade.owner && committed.get() != nullptr && committed->isWaiting()) committed->fulfill();
    return kj::mv(upgrade);
  }
  static kj::Promise<void> waitForWorker(kj::Own<HttpRelayExchange> exchange) {
    co_await kj::mv(exchange->backend);
    if (exchange->isSettled) co_return;
    // The HTTP adapter handed off just the outstanding RPC. Retire all HTTP
    // inputs and decorators now. Dispatcher retention ends with the real call.
    auto terminal = kj::mv(KJ_ASSERT_NONNULL(KJ_ASSERT_NONNULL(exchange->call).terminal));
    auto finish = std::move(exchange->hooks.webSocketSettled);
    auto dispatcher = kj::mv(exchange->upgradeDispatcher);
    exchange = nullptr;
    kj::Maybe<kj::Exception> failure;
    try { co_await kj::mv(terminal); }
    catch (const kj::Exception& error) { failure = error.clone(); }
    dispatcher = nullptr;
    if (finish) {
      KJ_IF_SOME(error, failure) { finish(&error); }
      else { finish(nullptr); }
    }
  }
  bool supportsWebSocket() const { return bool(hooks.webSocket); }
  kj::Promise<void> releaseBackend() {
    // A declined upgrade must not pin the dispatcher during waitUntil.
    upgradeDispatcher = nullptr;
    return kj::mv(backend);
  }

  kj::Own<kj::AsyncOutputStream> send(unsigned int status, kj::StringPtr text, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
    KJ_REQUIRE(!started, "the backend sent a second response");
    if (hooks.headers) hooks.headers(status);
    started = true;
    expected = expectedBodySize;
    clientBody = KJ_REQUIRE_NONNULL(client).send(status, text, headers, expectedBodySize);
    bool empty = method == kj::HttpMethod::HEAD;
    KJ_IF_SOME(size, expected) { empty = empty || size == 0; }
    if (empty) {
      complete();
      return kj::heap<kj::NullStream>();
    }
    return kj::heap<Relay>(*this);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
    KJ_FAIL_REQUIRE("the relay requires a native WebSocket socket");
  }
  bool retainsWebSocket(const kj::HttpHeaders&) override { return !started && supportsWebSocket(); }
  void takeWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> socket) override {
    KJ_REQUIRE(!started && hooks.webSocket, "no accepting WebSocket owner");
    started = socketTaken = true;
    client = kj::none;
    socketWork = hooks.webSocket(headers.clone(), kj::mv(socket), upgrade).then([this] {
      if (doneFulfiller->isWaiting()) doneFulfiller->fulfill();
    }, [this](kj::Exception&& error) {
      if (doneFulfiller->isWaiting()) doneFulfiller->reject(kj::mv(error));
    }).eagerlyEvaluate(nullptr);
  }

private:
  class Relay final: public kj::AsyncOutputStream {
  public:
    explicit Relay(HttpRelayExchange& exchange): exchange(exchange) {}
    kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
      return exchange.write(bytes.size(), bytes);
    }
    kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
      uint64_t count = 0;
      for (auto piece: pieces) count += piece.size();
      return exchange.write(count, pieces);
    }
    kj::Promise<void> whenWriteDisconnected() override {
      return exchange.clientBody.get() != nullptr ? exchange.clientBody->whenWriteDisconnected()
          : kj::Promise<void>(kj::NEVER_DONE);
    }
  private:
    HttpRelayExchange& exchange;
  };

  template <typename Data>
  kj::Promise<void> write(uint64_t count, Data data) {
    if (count == 0) return kj::READY_NOW;
    KJ_REQUIRE(clientBody.get() != nullptr && !completed, "response body written after its end");
    written += count;
    return clientBody->write(data).then([this] {
      KJ_IF_SOME(length, expected) { if (written >= length) complete(); }
    });
  }
  void complete() {
    if (completed) return;
    completed = true;
    // Release the client writer before allowing the connection's next request.
    clientBody = nullptr;
    if (hooks.complete) completedAt = hooks.complete();
    if (doneFulfiller->isWaiting()) doneFulfiller->fulfill();
  }
  void settled(kj::Maybe<kj::Exception> failure) {
    // Adapter completion may only mean the HTTP inputs have been released.
    if (socketTaken && failure == kj::none) {
      KJ_IF_SOME(value, call) { if (value.terminal != kj::none) return; }
    }
    isSettled = true;
    if (socketTaken) {
      upgradeDispatcher = nullptr;  // A handed-off socket can outlive the backend.
      if (hooks.webSocketSettled) {
        KJ_IF_SOME(error, failure) { hooks.webSocketSettled(&error); }
        else { hooks.webSocketSettled(nullptr); }
      }
      return;
    }
    KJ_IF_SOME(error, failure) {
      if (completed) {
        if (hooks.lateFailure) hooks.lateFailure(error, completedAt);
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
      if (doneFulfiller->isWaiting())
        doneFulfiller->reject(KJ_EXCEPTION(FAILED, "the backend returned without a response"));
      return;
    }
    // Unknown-length bodies end only at backend completion. A short declared
    // body closes its writer too, leaving HTTP to reject the incomplete body.
    complete();
  }

  kj::Maybe<kj::HttpService::Response&> client;
  kj::HttpMethod method;
  HttpRelayHooks hooks;
  kj::Own<void> upgradeDispatcher;
  kj::Promise<void> done = nullptr;
  kj::Own<kj::PromiseFulfiller<void>> doneFulfiller;
  kj::Own<kj::AsyncOutputStream> clientBody;
  kj::Maybe<uint64_t> expected;
  uint64_t written = 0, completedAt = 0;
  bool started = false, completed = false, isSettled = false, socketTaken = false;
  kj::Maybe<WebSocketCall> call;
  kj::Own<kj::PromiseFulfiller<void>> committed;
  HttpRelayUpgrade upgrade;
  kj::Promise<void> socketWork = nullptr;
  // Destroy the backend first: its callbacks and body writer refer to us.
  kj::Promise<void> backend = nullptr;
};

inline kj::Promise<void> relayHttp(kj::TaskSet& background, kj::Own<kj::HttpService> service,
    kj::HttpMethod method, kj::String url, kj::HttpHeaders headers, kj::AsyncInputStream& input,
    kj::HttpService::Response& response, HttpRelayHooks hooks, kj::Own<void> upgradeDispatcher = {}) {
  auto exchange = kj::heap<HttpRelayExchange>(response, method, std::move(hooks), kj::mv(upgradeDispatcher));
  auto& ref = *exchange;
  const auto length = input.tryGetLength();
  if ((method == kj::HttpMethod::GET || method == kj::HttpMethod::HEAD) &&
      length.orDefault(1) == 0 && !ref.supportsWebSocket() && !headers.isWebSocket()) {
    // KJ's zero-length pipe already drops the reader on construction. Give
    // the backend the same EOF without a pipe, pump or upload/disconnect
    // race. It can still read after the client and its request have gone.
    struct EmptyRequest {
      explicit EmptyRequest(kj::HttpHeaders&& headers): headers(kj::mv(headers)) {}
      kj::HttpHeaders headers;
      kj::NullStream body;
    };
    auto request = kj::heap<EmptyRequest>(kj::mv(headers));
    auto backend = service->request(method, url, request->headers, request->body, ref);
    ref.track(kj::mv(backend).attach(kj::mv(service), kj::mv(url), kj::mv(request)));
    co_await ref.whenDone();
  } else {
    auto body = kj::newOneWayPipe(length);
    auto ownHeaders = kj::heap(kj::mv(headers));
    auto backend = service->request(method, url, *ownHeaders, *body.in, ref);
    ref.track(kj::mv(backend).attach(kj::mv(body.in), kj::mv(service), kj::mv(url), kj::mv(ownHeaders)));
    class UploadInput final: public kj::AsyncInputStream {
    public:
      explicit UploadInput(kj::AsyncInputStream& inner): inner(inner) {}
      kj::Promise<size_t> tryRead(void* buffer, size_t min, size_t max) override {
        try {
          co_return co_await inner.tryRead(buffer, min, max);
        } catch (const kj::Exception&) {
          failed = true;
          throw;
        }
      }
      kj::Maybe<uint64_t> tryGetLength() override { return inner.tryGetLength(); }
      bool readFailed() const { return failed; }
    private:
      kj::AsyncInputStream& inner;
      bool failed = false;
    } uploadInput(input);
    auto upload = uploadInput.pumpTo(*body.out).ignoreResult().catch_([&uploadInput](kj::Exception&& error)
        -> kj::Promise<void> {
      if (error.getType() != kj::Exception::Type::DISCONNECTED || uploadInput.readFailed()) return kj::mv(error);
      return kj::READY_NOW;
    });
    // An early backend response may leave the upload unread. Stop pumping when
    // the backend drops the reader and let its response determine the result.
    // Each client read settles its byte count in tryRead() before the pump can be canceled.
    // Closing the writer also publishes upload EOF while a duplex reply is open.
    auto disconnected = body.out->whenWriteDisconnected();
    upload = kj::mv(disconnected).exclusiveJoin(kj::mv(upload)).then([out = kj::mv(body.out)]() mutable {
      out = nullptr;
    });
    co_await kj::joinPromisesFailFast(kj::arr(kj::mv(upload), ref.whenDone()));
  }
  // Known-length/HEAD responses can finish before backend waitUntil work. Keep
  // the backend and all its inputs alive without retaining the client writer.
  if (ref.upgraded()) {
    auto upgrade = ref.takeUpgrade();
    KJ_IF_SOME(adopt, upgrade.adopt) {
      kj::Maybe<kj::Promise<void>> setup;
      if (!ref.backendSettled()) setup = HttpRelayExchange::waitForWorker(kj::mv(exchange));
      adopt(kj::mv(setup));
    } else if (upgrade.owner) {
      if (!ref.backendSettled()) {
        // A supporting worker completes this call after ownership transfer.
        // Legacy workers report the terminal result on the original call.
        // If the socket ends first, cancel the unfinished call as before.
        auto watch = HttpRelayExchange::waitForWorker(kj::mv(exchange))
            .then([]() -> kj::Promise<void> { return kj::NEVER_DONE; });
        upgrade.lifetime = kj::mv(upgrade.lifetime).exclusiveJoin(kj::mv(watch));
      }
      upgrade.owner->add(kj::mv(upgrade.lifetime));
    }
  } else if (!ref.backendSettled()) {
    background.add(ref.releaseBackend().attach(kj::mv(exchange)));
  }
}

}  // namespace coworkerd
