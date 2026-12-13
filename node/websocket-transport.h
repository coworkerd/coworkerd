#pragma once

#include "native-resource-plan.h"
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/timer.h>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

namespace coworkerd {

inline constexpr const char* WEBSOCKET_FRAME_CAPACITY_REASON = "WebSocket frame capacity";

inline kj::WebSocket::ReceiveAllocator webSocketReceiveAllocator(std::shared_ptr<NativeExecutionByteBudget> budget) {
  return [budget = std::move(budget)](size_t size) -> kj::Maybe<kj::Array<kj::byte>> {
    // The frame owns the credit for its allocation, a transport copy, and
    // bookkeeping through assembly, handoff, or the downstream operation.
    constexpr uint64_t overhead = sizeof(NativeExecutionByteCredit) + 128;
    KJ_REQUIRE(size <= (UINT64_MAX - overhead) / 2, "WebSocket allocation size overflow");
    auto credit = kj::heap<NativeExecutionByteCredit>(budget, NativeExecutionBytes::INGRESS, size * 2 + overhead);
    if (!credit->isAcquired()) return kj::none;
    return kj::heapArray<kj::byte>(size).attach(kj::mv(credit));
  };
}

inline bool webSocketFrameCapacityExceeded(const kj::Exception& error) {
  return error.getType() == kj::Exception::Type::OVERLOADED &&
      error.getDescription() == WEBSOCKET_FRAME_CAPACITY_REASON;
}

// Event-loop-local transport state. These helpers neither reference the
// CONTROL registry/admission objects nor cross event loops with a socket.
// HTTP server upgrades borrow the request's stream. Drop that stream before
// the request unwinds, while the registry still delivers the terminal event.
class DetachableWebSocket final: public kj::WebSocket {
public:
  explicit DetachableWebSocket(kj::Own<kj::WebSocket> socket): socket(kj::mv(socket)) {}
  void detach() {
    transport.cancel(disconnected());
    socket = nullptr;
  }
  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> bytes) override {
    if (socket.get() == nullptr) return disconnected();
    return transport.wrap(socket->send(bytes));
  }
  kj::Promise<void> send(kj::ArrayPtr<const char> text) override {
    if (socket.get() == nullptr) return disconnected();
    return transport.wrap(socket->send(text));
  }
  kj::Promise<void> close(uint16_t code, kj::StringPtr reason) override {
    if (socket.get() == nullptr) return disconnected();
    return transport.wrap(socket->close(code, reason));
  }
  kj::Promise<Message> receive(size_t maxBytes) override {
    if (socket.get() == nullptr) return disconnected();
    return transport.wrap(socket->receive(maxBytes));
  }
  void disconnect() override { if (socket.get() != nullptr) socket->disconnect(); }
  void abort() override { if (socket.get() != nullptr) socket->abort(); }
  kj::Promise<void> whenAborted() override {
    if (socket.get() == nullptr) return kj::READY_NOW;
    return transport.wrap(socket->whenAborted());
  }
  uint64_t sentByteCount() override { return socket.get() == nullptr ? 0 : socket->sentByteCount(); }
  uint64_t receivedByteCount() override { return socket.get() == nullptr ? 0 : socket->receivedByteCount(); }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext context) override {
    return socket.get() == nullptr ? kj::Maybe<kj::String>(kj::none) : socket->getPreferredExtensions(context);
  }

private:
  static kj::Exception disconnected() { return KJ_EXCEPTION(DISCONNECTED, "the upgraded WebSocket request ended"); }
  kj::Own<kj::WebSocket> socket;
  kj::Canceler transport;
};
// Keep the socket's next receive alive when its original consumer pauses.
// The new consumer takes the same complete frame, including a pending close.
class WebSocketReadSlot {
public:
  static constexpr size_t MAX_MESSAGE_BYTES = 32u << 20;
  kj::Promise<void> wait(kj::WebSocket& socket) {
    if (reading == kj::none) {
      reading = socket.receive(MAX_MESSAGE_BYTES).then(
          [this](kj::WebSocket::Message value) { message = kj::mv(value); },
          [this](kj::Exception&& error) { failure = kj::mv(error); }).fork();
    }
    return KJ_ASSERT_NONNULL(reading).addBranch();
  }
  bool messagePending() const { return message != kj::none; }
  bool terminalPending() const {
    if (failure != kj::none) return true;
    KJ_IF_SOME(value, message) { return value.is<kj::WebSocket::Close>(); }
    return false;
  }
  kj::WebSocket::Message take() {
    reading = kj::none;
    KJ_IF_SOME(error, failure) {
      auto rejected = kj::mv(error);
      failure = kj::none;
      kj::throwRecoverableException(kj::mv(rejected));
    }
    auto value = kj::mv(KJ_ASSERT_NONNULL(message));
    message = kj::none;
    return value;
  }
private:
  kj::Maybe<kj::WebSocket::Message> message;
  kj::Maybe<kj::Exception> failure;
  kj::Maybe<kj::ForkedPromise<void>> reading;
};

// The socket owner switches its managed pump from the Binding to the public
// decoder once. The old HTTP request may still end after the switch. Only
// detaching the committed client may then cancel the retained receive.
class ManagedWebSocketReader {
public:
  bool committed() const { return adopted; }
  bool aborted() const { return stopped; }

  void adopt(std::unique_ptr<WebSocketReadSlot> pending) {
    KJ_REQUIRE(!adopted && !stopped, "managed WebSocket cannot change its input twice");
    adopted = true;
    reading.cancel(KJ_EXCEPTION(DISCONNECTED, "the local WebSocket was handed off"));
    retained = std::move(pending);
  }

  void abortOriginal() {
    if (!adopted) stop();
  }
  void stop() {
    if (stopped) return;
    stopped = true;
    reading.cancel(KJ_EXCEPTION(DISCONNECTED, "the ingress request was canceled"));
    retained.reset();
  }

  kj::Promise<kj::WebSocket::Message> receive(kj::WebSocket& socket) {
    if (stopped) return KJ_EXCEPTION(DISCONNECTED, "the ingress request was canceled");
    if (!retained) return reading.wrap(socket.receive(WebSocketReadSlot::MAX_MESSAGE_BYTES));
    auto ready = retained->wait(socket);
    return reading.wrap(ready.then([slot = std::move(retained)] { return slot->take(); }));
  }

private:
  bool adopted = false, stopped = false;
  std::unique_ptr<WebSocketReadSlot> retained;
  kj::Canceler reading;
};

// Serialize writes on each side, including writes initiated by goAway().
// The relay owns the transport through completion of each queued write.
class WebSocketWriter {
public:
  class Output {
  public:
    virtual ~Output() noexcept(false) = default;
    virtual kj::Promise<void> write(kj::WebSocket::Message message) = 0;
  };
  void setOutput(kj::Own<Output> owner) { output = kj::mv(owner); }
  void clearOutput() { output = nullptr; }
  WebSocketWriter(): last(kj::Promise<void>(kj::READY_NOW).fork()), closed(false), closeCode(0) {}
  // The queue owns a pending write even if the RPC waiting for it is canceled.
  // Keep its handoff guard on the write itself through backpressure.
  template <typename... Guards>
  kj::Promise<void> send(kj::WebSocket& socket, kj::WebSocket::Message message, Guards&&... guards) {
    if (closed) return kj::READY_NOW;
    return enqueue([this, &socket, message = kj::mv(message)]() mutable -> kj::Promise<void> {
      if (output.get()) return output->write(kj::mv(message));
      KJ_SWITCH_ONEOF(message) {
        KJ_CASE_ONEOF(text, kj::String) { return socket.send(text).attach(kj::mv(text)); }
        KJ_CASE_ONEOF(bytes, kj::Array<kj::byte>) { return socket.send(bytes).attach(kj::mv(bytes)); }
        KJ_CASE_ONEOF(close, kj::WebSocket::Close) { KJ_FAIL_ASSERT("a close frame goes through close()"); }
      }
      KJ_UNREACHABLE;
    }, kj::fwd<Guards>(guards)...);
  }
  kj::Promise<void> close(kj::WebSocket& socket, uint16_t code, std::string reason) {
    if (closed) return kj::READY_NOW;
    closed = true;
    closeCode = code;
    closeReason = reason;
    return enqueue([this, &socket, code, reason = kj::str(kj::arrayPtr(reason.data(), reason.size()))]() mutable {
      if (output.get()) return output->write(kj::WebSocket::Close{code, kj::mv(reason)});
      return socket.close(code, reason).attach(kj::mv(reason));
    });
  }
  bool hasClosed() const { return closed; }
  uint16_t sentCode() const { return closeCode; }
  const std::string& sentReason() const { return closeReason; }
private:
  template <typename Step, typename... Guards>
  kj::Promise<void> enqueue(Step&& step, Guards&&... guards) {
    auto next = last.addBranch().then(kj::fwd<Step>(step));
    if constexpr (sizeof...(Guards) != 0) next = next.attach(kj::fwd<Guards>(guards)...);
    last = next.fork();
    return last.addBranch();
  }
  kj::Own<Output> output;
  kj::ForkedPromise<void> last;
  bool closed;
  uint16_t closeCode;
  std::string closeReason;
};


// The public leg and the home leg may live on different forwarding loops.
// Use one direction per pump. Only the owned, already charged frame crosses
// loops. The sender cannot start another receive until the socket write ends.
class WebSocketFrameTransfer final {
  using Signal = kj::Own<kj::CrossThreadPromiseFulfiller<void>>;
public:
  using OnClose = std::function<void(const kj::WebSocket::Close&)>;
  kj::Promise<void> from(kj::WebSocket& source, WebSocketReadSlot& pending, OnClose onClose = {}) {
    return watch(sourceStop, [this, &source, &pending, onClose = std::move(onClose)] {
      return readFrames(source, pending, onClose);
    });
  }
  kj::Promise<void> to(kj::WebSocket& destination, WebSocketWriter& writer) {
    return consume([&destination, &writer](kj::WebSocket::Message message) {
      KJ_IF_SOME(close, message.tryGet<kj::WebSocket::Close>()) {
        return writer.close(destination, close.code, std::string(close.reason.begin(), close.reason.size()));
      }
      return writer.send(destination, kj::mv(message));
    });
  }
  uint64_t delivered() {
    std::lock_guard lock(mutex);
    return count;
  }
  using Write = std::function<kj::Promise<void>(kj::WebSocket::Message)>;
  kj::Promise<void> consume(Write write) {
    return watch(destinationStop, [this, write = std::move(write)] { return writeFrames(write); });
  }
  void stop() {
    Signal a, b;
    {
      std::lock_guard lock(mutex);
      if (stopped) return;
      stopped = true;
      frame.reset();
      a = kj::mv(sourceStop);
      b = kj::mv(destinationStop);
    }
    if (a.get()) a->reject(disconnected());
    if (b.get()) b->reject(disconnected());
  }
private:
  static kj::Exception disconnected() {
    return KJ_EXCEPTION(DISCONNECTED, "WebSocket handoff leg stopped");
  }
  template <typename Start>
  kj::Promise<void> watch(Signal& onStop, Start start) {
    auto end = kj::newPromiseAndCrossThreadFulfiller<void>();
    {
      std::lock_guard lock(mutex);
      if (stopped) kj::throwRecoverableException(disconnected());
      KJ_REQUIRE(!onStop.get(), "duplicate WebSocket handoff leg");
      onStop = kj::mv(end.fulfiller);
    }
    bool finished = false;
    KJ_DEFER(if (!finished) stop());
    co_await start().exclusiveJoin(kj::mv(end.promise));
    finished = true;
  }
  kj::Promise<void> readFrames(kj::WebSocket& source, WebSocketReadSlot& pending,
      const OnClose& onClose) {
    for (;;) {
      co_await pending.wait(source);
      auto message = pending.take();
      const bool closing = message.is<kj::WebSocket::Close>();
      if (closing && onClose) onClose(message.get<kj::WebSocket::Close>());
      auto done = kj::newPromiseAndCrossThreadFulfiller<void>();
      Signal wake;
      {
        std::lock_guard lock(mutex);
        KJ_REQUIRE(!stopped && !written.get() && !frame, "inactive or busy WebSocket handoff");
        written = kj::mv(done.fulfiller);
        frame.emplace(kj::mv(message));
        wake = kj::mv(reader);
      }
      if (wake.get()) wake->fulfill();
      co_await kj::mv(done.promise);
      if (closing) co_return;
    }
  }
  kj::Promise<void> writeFrames(const Write& write) {
    for (;;) {
      auto message = co_await receive();
      const bool closing = message.is<kj::WebSocket::Close>();
      co_await write(kj::mv(message));
      Signal done;
      {
        std::lock_guard lock(mutex);
        if (stopped) co_return;
        // Close-log statistics only, never a handoff position. A concurrent
        // stop can omit a write and a closed writer can discard a frame.
        if (!closing) ++count;
        done = kj::mv(written);
      }
      done->fulfill();
      if (closing) co_return;
    }
  }
  kj::Promise<kj::WebSocket::Message> receive() {
    for (;;) {
      kj::Promise<void> ready = nullptr;
      {
        std::lock_guard lock(mutex);
        KJ_REQUIRE(!stopped, "WebSocket handoff leg stopped");
        if (frame) {
          auto next = kj::mv(*frame);
          frame.reset();
          co_return kj::mv(next);
        }
        auto wait = kj::newPromiseAndCrossThreadFulfiller<void>();
        reader = kj::mv(wait.fulfiller);
        ready = kj::mv(wait.promise);
      }
      co_await kj::mv(ready);
    }
  }
  std::mutex mutex;
  std::optional<kj::WebSocket::Message> frame;
  uint64_t count = 0;
  Signal reader, written, sourceStop, destinationStop;
  bool stopped = false;
};

// A committed remote handoff has two socket owners. Each supplies its own
// pending read and serial writer. Neither socket nor timer leaves its loop.
class WebSocketPeerSplice final {
public:
  enum class End { CLIENT, HOME };
  struct Close {
    End source;
    uint16_t code;
    std::string reason;
  };
  std::optional<Close> firstClose() {
    std::lock_guard lock(closeMutex);
    return first;
  }
  uint64_t toHomeCount() { return toHome.delivered(); }
  uint64_t toClientCount() { return toClient.delivered(); }
  kj::Promise<void> run(End end, kj::Timer& timer, kj::Duration grace, kj::WebSocket& socket,
      WebSocketReadSlot& pending, WebSocketWriter& writer) {
    auto& outbound = end == End::CLIENT ? toHome : toClient;
    auto& inbound = end == End::CLIENT ? toClient : toHome;
    bool completed = false;
    KJ_DEFER(if (!completed) stop());
    // Start the grace when a close is decoded, even if its write is stuck
    // behind a slow reader. The opposite close can still flow independently.
    auto close = kj::newPromiseAndFulfiller<void>();
    auto deadline = close.promise.then([&timer, grace] { return timer.afterDelay(grace); })
        .then([] { KJ_FAIL_REQUIRE("WebSocket peer close grace expired"); });
    auto pumps = kj::joinPromisesFailFast(kj::arr(
        outbound.from(socket, pending, [this, end, &close](const kj::WebSocket::Close& frame) {
          {
            std::lock_guard lock(closeMutex);
            if (!first) first = Close{end, frame.code, std::string(frame.reason.begin(), frame.reason.size())};
          }
          close.fulfiller->fulfill();
        }), inbound.to(socket, writer)));
    co_await pumps.exclusiveJoin(kj::mv(deadline));
    completed = true;
  }
  void stop() {
    toHome.stop();
    toClient.stop();
  }
private:
  std::mutex closeMutex;
  std::optional<Close> first;
  WebSocketFrameTransfer toHome, toClient;
};

}  // namespace coworkerd
