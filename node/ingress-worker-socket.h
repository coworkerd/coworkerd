#pragma once

#include "native-web-socket.h"
#include "websocket-handoff-progress.h"
#include "websocket-transport.h"
#include <capnp/compat/http-over-capnp.h>
#include <strings.h>

namespace coworkerd {

// Used only between the accepting loop and its local native RPC bridge. The
// public writer is the sole consumer. The wire protocol already serializes
// messages, so no intermediate WebSocket pipe or receive task is needed.
class IngressWorkerSocket final: public kj::WebSocket {
public:
  using Call = capnp::HttpOverCapnpFactory::WebSocketReceiver::WebSocketCall;
  enum class End { CLOSE, LOST, CAPACITY, WRITE_FAILED };
  struct Sink {
    virtual kj::Promise<void> deliver(Message message) = 0;
    virtual void ended(End end, uint16_t code, std::string reason) = 0;
  };

  static kj::Maybe<Call::Endpoint> bind(const kj::HttpHeaders& headers,
      capnp::WebSocket::Client up) {
    bool managed = false;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr) {
      if (strcasecmp(name.cStr(), MANAGED_WEBSOCKET_HEADER) == 0) managed = true;
    });
    if (managed) return kj::none;  // These owners transfer the actual pending reads.
    auto direct = native::SocketSender::claim(up);
    if (direct.get()) {
      auto socket = kj::heap<IngressWorkerSocket>(kj::mv(direct));
      // The wire decoder and the accepting loop share one inbox. Only
      // generic upgrades below require a local HTTP WebSocket server.
      auto receiver = socket->direct->bind(kj::addRef(*socket->state));
      return Call::Endpoint{kj::mv(socket), kj::mv(receiver)};
    }
    auto socket = kj::heap<IngressWorkerSocket>(kj::mv(up));
    capnp::WebSocket::Client receiver = kj::heap<Receiver>(kj::addRef(*socket->state));
    return Call::Endpoint{kj::mv(socket), kj::mv(receiver)};
  }
  explicit IngressWorkerSocket(capnp::WebSocket::Client up): up(kj::mv(up)) {}
  explicit IngressWorkerSocket(kj::Own<native::WireWriter> direct): direct(kj::mv(direct)) {}
  ~IngressWorkerSocket() noexcept(false) { detach(); }

  bool setReceiveAllocator(ReceiveAllocator allocator) override {
    KJ_REQUIRE(state->allocator == kj::none && !state->detached);
    state->allocator = kj::mv(allocator);
    return true;
  }
  void subscribe(Sink& sink) {
    KJ_REQUIRE(!state->sink && !state->detached && state->allocator != kj::none);
    state->sink = &sink;
    if (state->ended) sink.ended(End::LOST, 0, {});
    else if (state->ready.get()) {
      auto notify = kj::mv(state->ready);
      if (notify->isWaiting()) notify->fulfill();
    }
  }
  void detach() {
    if (state->detached) return;
    state->detached = true;
    state->sink = nullptr;
    if (state->ready.get() && state->ready->isWaiting()) state->ready->reject(KJ_EXCEPTION(DISCONNECTED, "upgrade canceled"));
    state->ready = nullptr;
    state->writing.cancel("ingress writer detached");
    state->watchers.cancel("ingress detached");
    state->allocator = kj::none;
  }

  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> bytes) override {
    if (direct.get()) {
      sent += bytes.size();
      return direct->send(bytes, false).attach(kj::addRef(*direct));
    }
    auto req = KJ_REQUIRE_NONNULL(up).sendDataRequest(capnp::MessageSize{8 + bytes.size() / sizeof(capnp::word), 0});
    req.setData(bytes);
    sent += bytes.size();
    return req.send();
  }
  kj::Promise<void> send(kj::ArrayPtr<const char> text) override {
    if (direct.get()) {
      sent += text.size();
      return direct->send(text.asBytes(), true).attach(kj::addRef(*direct));
    }
    auto req = KJ_REQUIRE_NONNULL(up).sendTextRequest(capnp::MessageSize{8 + text.size() / sizeof(capnp::word), 0});
    req.initText(text.size()).asArray().copyFrom(text);
    sent += text.size();
    return req.send();
  }
  kj::Promise<void> close(uint16_t code, kj::StringPtr reason) override {
    if (direct.get()) {
      sent += reason.size() + 2;
      return direct->makeClose(code, reason).sendIgnoringResult();
    }
    auto req = KJ_REQUIRE_NONNULL(up).closeRequest();
    req.setCode(code);
    req.setReason(reason);
    sent += reason.size() + 2;
    return req.sendIgnoringResult();
  }
  void disconnect() override { direct = nullptr; up = kj::none; }
  void abort() override { detach(); disconnect(); }
  kj::Promise<void> whenAborted() override {
    if (state->detached || state->ended) return kj::READY_NOW;
    return state->watchers.wrap(kj::Promise<void>(kj::NEVER_DONE)).catch_([](kj::Exception&&) {});
  }
  kj::Promise<Message> receive(size_t) override {
    KJ_FAIL_REQUIRE("an ingress endpoint delivers messages directly to its writer");
  }
  uint64_t sentByteCount() override { return sent; }
  uint64_t receivedByteCount() override { return state->received; }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext) override { return kj::none; }

private:
  struct State final: public native::LocalDelivery {
    Sink* sink = nullptr;
    kj::Maybe<ReceiveAllocator> allocator;
    kj::Own<kj::PromiseFulfiller<void>> ready;
    kj::Canceler writing, watchers;
    uint64_t received = 0;
    bool ended = false, detached = false, busy = false;

    void finish(End end, uint16_t code = 0, std::string reason = {}) {
      if (ended || detached) return;
      ended = true;
      watchers.cancel("ingress ended");
      if (sink) sink->ended(end, code, std::move(reason));
    }

    void lost() override { finish(End::LOST); }
    kj::Promise<void> put(kj::ArrayPtr<const kj::byte> data, bool text,
        kj::Maybe<uint16_t> closeCode = kj::none) override {
      KJ_REQUIRE(!ended && !detached && !busy, "inactive or busy ingress writer");
      busy = true;
      bool done = false;
      KJ_DEFER(busy = false; if (!done) finish(End::WRITE_FAILED));
      if (!sink) {
        // Only an early frame (e.g. a greeting before the 101 flush) waits.
        auto signal = kj::newPromiseAndFulfiller<void>();
        ready = kj::mv(signal.fulfiller);
        co_await signal.promise;
      }
      KJ_REQUIRE(sink != nullptr && !detached, "ingress writer is gone");
      KJ_IF_SOME(code, closeCode) {
        // Accept the close before waiting for the worker's terminal result.
        received += data.size() + 2;
        finish(End::CLOSE, code, std::string(data.asChars().begin(), data.size()));
        done = true;
        co_return;
      }
      KJ_REQUIRE(data.size() <= WebSocketReadSlot::MAX_MESSAGE_BYTES);
      auto allocation = KJ_ASSERT_NONNULL(allocator)(data.size() + size_t(text));
      if (allocation == kj::none) {
        finish(End::CAPACITY);
        kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "WebSocket frame capacity"));
        co_return;
      }
      auto buffer = kj::mv(KJ_ASSERT_NONNULL(allocation));
      KJ_REQUIRE(buffer.size() == data.size() + size_t(text));
      buffer.first(data.size()).copyFrom(data);
      if (text) buffer.back() = 0;
      received += data.size();
      // The writer owns both the data and its credit through the actual
      // socket write. Withhold the RPC acknowledgement to bound senders.
      auto message = text ? Message(kj::String(buffer.releaseAsChars())) : Message(kj::mv(buffer));
      co_await writing.wrap(sink->deliver(kj::mv(message)));
      done = true;
    }
  };
  class Receiver final: public capnp::WebSocket::Server {
  public:
    explicit Receiver(kj::Own<State> state): state(kj::mv(state)) {}
    ~Receiver() noexcept(false) { state->lost(); }

    kj::Promise<void> sendData(SendDataContext context) override {
      auto data = context.getParams().getData();
      return state->put(data, false).attach(kj::mv(context));
    }
    kj::Promise<void> sendText(SendTextContext context) override {
      auto text = context.getParams().getText().asBytes();
      return state->put(text, true).attach(kj::mv(context));
    }
    kj::Promise<void> close(CloseContext context) override {
      auto params = context.getParams();
      auto reason = params.getReason().asBytes();
      return state->put(reason, false, params.getCode()).attach(kj::mv(context));
    }
  private:
    kj::Own<State> state;
  };
  kj::Own<native::WireWriter> direct;
  kj::Maybe<capnp::WebSocket::Client> up;
  kj::Own<State> state = kj::refcounted<State>();
  uint64_t sent = 0;
};

}  // namespace coworkerd
