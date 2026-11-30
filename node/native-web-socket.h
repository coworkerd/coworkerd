#pragma once

#include "coworkerd.capnp.h"

#include <capnp/compat/byte-stream.h>
#include <capnp/compat/http-over-capnp.h>
#include <kj/debug.h>

#include <array>
#include <cstring>
#include <memory>
#include <strings.h>
#include <sys/socket.h>

namespace coworkerd::native {

using WireSocket = v1::rpc::NativeWebSocket;
using MessageReceipt = v1::rpc::NativeMessageReceipt;

// Only the native hop uses this bridge. The ordinary HTTP and peer WebSocket
// adapters still exchange complete logical messages with each other locally.
class BulkTransport final: private kj::TaskSet::ErrorHandler {
public:
  static constexpr size_t FRAGMENT_BYTES = 8 << 10;
  static constexpr size_t MESSAGE_BYTES = 32 << 20;
  using Reserve = kj::Function<kj::Own<void>(size_t bytes, bool outgoing)>;

  BulkTransport(kj::Maybe<int> fd, Reserve reserve)
      : sendWindow(socketWindow(fd)), reserve(kj::mv(reserve)), draining(*this) {}

  kj::Own<void> reserveMessage(size_t bytes, bool outgoing) {
    KJ_REQUIRE(bytes <= MESSAGE_BYTES, "native message is too large");
    // Account for the complete local RPC value as well as queued chunks.
    // A receiving bridge can briefly own both its array and the local RPC body.
    constexpr size_t overhead = 16 << 10;
    const auto charge = outgoing ? bytes + sendWindow + sendWindow / 128 + 2 * (FRAGMENT_BYTES + 512) + overhead
                                 : 2 * bytes + overhead;
    const auto limit = outgoing ? 80u << 20 : 128u << 20;
    auto& used = (*reserved)[outgoing];
    if (charge > limit - used) kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "native message budget"));
    auto processCredit = reserve(charge, outgoing);
    used += charge;
    return kj::mv(processCredit).attach(kj::defer([total = reserved, outgoing, charge] {
      (*total)[outgoing] -= charge;
    }));
  }

  void holdCanceledSend(kj::Promise<void> settled, kj::Own<void> credit) {
    draining.add(kj::mv(settled).attach(kj::mv(credit)));
  }

  capnp::ByteStreamFactory bytes;

private:
  static size_t socketWindow(kj::Maybe<int> fd) {
    constexpr size_t fallback = 65536;
    KJ_IF_SOME(socket, fd) {
      int size = 0;
      socklen_t length = sizeof(size);
      if (getsockopt(socket, SOL_SOCKET, SO_SNDBUF, &size, &length) == 0 &&
          length == sizeof(size) && size > 0) return kj::max(fallback, size_t(size));
    }
    return fallback;
  }

  void taskFailed(kj::Exception&&) override {}
  const size_t sendWindow;
  Reserve reserve;
  std::shared_ptr<std::array<size_t, 2>> reserved = std::make_shared<std::array<size_t, 2>>();
  kj::TaskSet draining;
};

class PayloadInput final: public kj::AsyncInputStream {
public:
  explicit PayloadInput(kj::ArrayPtr<const kj::byte> remaining): remaining(remaining) {}

  kj::Promise<size_t> tryRead(void* buffer, size_t, size_t maxBytes) override {
    const auto length = kj::min(remaining.size(), maxBytes);
    if (length != 0) std::memcpy(buffer, remaining.begin(), length);
    remaining = remaining.slice(length);
    return length;
  }

private:
  kj::ArrayPtr<const kj::byte> remaining;
};

struct MessageAssembly {
  enum class State { READING, DELIVERING, DELIVERED, ABORTED };

  MessageAssembly(capnp::WebSocket::Client target, bool text, size_t size, kj::Own<void> credit)
      : target(kj::mv(target)), text(text), memory(kj::mv(credit)), bytes(kj::heapArray<kj::byte>(size)) {}

  void abort() {
    if (state == State::ABORTED || state == State::DELIVERED) return;
    state = State::ABORTED;
    delivery.cancel("native message canceled");
    bytes = nullptr;
    memory = nullptr;
  }

  capnp::WebSocket::Client target;
  const bool text;
  kj::Own<void> memory;
  kj::Array<kj::byte> bytes;
  size_t received = 0;
  State state = State::READING;
  kj::Canceler delivery;
};

class MessageBody final: public capnp::ByteStream::Server {
public:
  explicit MessageBody(std::shared_ptr<MessageAssembly> assembly): assembly(std::move(assembly)) {}
  ~MessageBody() noexcept(false) { assembly->abort(); }

  kj::Promise<void> write(WriteContext context) override {
    const auto fragment = context.getParams().getBytes();
    auto& frame = *assembly;
    if (frame.state != MessageAssembly::State::READING ||
        fragment.size() == 0 || fragment.size() > BulkTransport::FRAGMENT_BYTES ||
        fragment.size() > frame.bytes.size() - frame.received) {
      frame.abort();
      return KJ_EXCEPTION(FAILED, "invalid native message fragment");
    }
    frame.bytes.slice(frame.received, frame.received + fragment.size()).copyFrom(fragment);
    frame.received += fragment.size();
    return kj::READY_NOW;
  }

  kj::Promise<void> end(EndContext) override {
    auto& frame = *assembly;
    if (frame.state != MessageAssembly::State::READING || frame.received != frame.bytes.size()) {
      frame.abort();
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, "incomplete native message"));
    }
    frame.state = MessageAssembly::State::DELIVERING;
    auto memory = kj::mv(frame.memory);
    kj::Promise<void> sent = nullptr;
    if (frame.text) {
      auto request = frame.target.sendTextRequest();
      request.initText(frame.bytes.size()).asArray().asBytes().copyFrom(frame.bytes);
      sent = request.send();
    } else {
      auto request = frame.target.sendDataRequest();
      request.setData(frame.bytes);
      sent = request.send();
    }
    frame.bytes = nullptr;
    KJ_DEFER(if (frame.state == MessageAssembly::State::DELIVERING) frame.abort());
    co_await frame.delivery.wrap(kj::mv(sent));
    frame.state = MessageAssembly::State::DELIVERED;
  }

private:
  std::shared_ptr<MessageAssembly> assembly;
};

class MessageAbort final: public MessageReceipt::Server {
public:
  explicit MessageAbort(std::shared_ptr<MessageAssembly> assembly): assembly(std::move(assembly)) {}
  kj::Promise<void> abort(AbortContext) override {
    assembly->abort();
    return kj::READY_NOW;
  }

private:
  std::shared_ptr<MessageAssembly> assembly;
};

class SocketReceiver final: public WireSocket::Server {
public:
  SocketReceiver(capnp::WebSocket::Client target, std::shared_ptr<BulkTransport> transport)
      : target(kj::mv(target)), transport(std::move(transport)) {}
  ~SocketReceiver() noexcept(false) {
    if (last) last->abort();
  }

  kj::Promise<void> startMessage(StartMessageContext context) override {
    const auto params = context.getParams();
    KJ_REQUIRE(!closed && sequence != kj::maxValue && params.getSequence() == sequence + 1,
        "unexpected native WebSocket message sequence");
    KJ_REQUIRE(!last || last->state == MessageAssembly::State::DELIVERED,
        "previous native WebSocket message did not finish");
    const auto size = params.getBytes();
    auto credit = transport->reserveMessage(size, false);
    last = std::make_shared<MessageAssembly>(kj::cp(target), params.getText(), size, kj::mv(credit));
    ++sequence;
    auto results = context.getResults();
    results.setBody(kj::heap<MessageBody>(last));
    results.setReceipt(kj::heap<MessageAbort>(last));
    return kj::READY_NOW;
  }

  kj::Promise<void> close(CloseContext context) override {
    KJ_REQUIRE(!closed && (!last || last->state == MessageAssembly::State::DELIVERED ||
        last->state == MessageAssembly::State::ABORTED), "native WebSocket close overtook a message");
    closed = true;
    auto params = context.getParams();
    auto req = target.closeRequest();
    req.setCode(params.getCode());
    req.setReason(params.getReason());
    return context.tailCall(kj::mv(req));
  }

private:
  capnp::WebSocket::Client target;
  std::shared_ptr<BulkTransport> transport;
  std::shared_ptr<MessageAssembly> last;
  uint64_t sequence = 0;
  bool closed = false;
};

class SocketSender final: public capnp::WebSocket::Server {
public:
  SocketSender(WireSocket::Client target, std::shared_ptr<BulkTransport> transport)
      : target(kj::mv(target)), transport(std::move(transport)) {}

  kj::Promise<void> sendText(SendTextContext context) override {
    auto bytes = context.getParams().getText().asBytes();
    return send(bytes, true).attach(kj::mv(context));
  }

  kj::Promise<void> sendData(SendDataContext context) override {
    auto bytes = context.getParams().getData();
    return send(bytes, false).attach(kj::mv(context));
  }

  kj::Promise<void> close(CloseContext context) override {
    KJ_REQUIRE(!closed && !sending, "native WebSocket close overtook a message");
    closed = true;
    auto params = context.getParams();
    auto req = target.closeRequest();
    req.setCode(params.getCode());
    req.setReason(params.getReason());
    return context.tailCall(kj::mv(req));
  }

private:
  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> value, bool text) {
    KJ_REQUIRE(!closed && !sending && sequence != kj::maxValue, "invalid native WebSocket send");
    sending = true;
    KJ_DEFER(sending = false);
    auto credit = transport->reserveMessage(value.size(), true);
    auto request = target.startMessageRequest();
    request.setSequence(++sequence);
    request.setText(text);
    request.setBytes(value.size());
    auto started = request.send();
    auto receipt = started.getReceipt();
    bool delivered = false;
    KJ_DEFER(if (!delivered) {
      closed = true;
      transport->holdCanceledSend(receipt.abortRequest().send().ignoreResult(), kj::mv(credit));
    });
    auto output = transport->bytes.capnpToKjExplicitEnd(started.getBody());
    PayloadInput input(value);
    const auto copied = co_await input.pumpTo(*output, value.size());
    KJ_REQUIRE(copied == value.size(), "native message pump truncated the payload");
    co_await output->end();
    delivered = true;
  }

  WireSocket::Client target;
  std::shared_ptr<BulkTransport> transport;
  uint64_t sequence = 0;
  bool sending = false;
  bool closed = false;
};

enum class HttpSide { DIALER, EXECUTOR };

class SocketContext final: public capnp::HttpService::ClientRequestContext::Server {
public:
  SocketContext(capnp::HttpService::ClientRequestContext::Client target,
      std::shared_ptr<BulkTransport> transport, HttpSide side)
      : target(kj::mv(target)), transport(std::move(transport)), side(side) {}

  kj::Promise<void> startResponse(StartResponseContext context) override {
    auto req = target.startResponseRequest();
    req.setResponse(context.getParams().getResponse());
    return context.tailCall(kj::mv(req));
  }

  kj::Promise<void> startWebSocket(StartWebSocketContext context) override {
    auto params = context.getParams();
    auto req = target.startWebSocketRequest();
    req.setHeaders(params.getHeaders());
    req.setUpSocket(cross(params.getUpSocket(), side == HttpSide::DIALER));
    auto upgrade = req.send();
    auto down = cross(upgrade.getDownSocket(), side == HttpSide::EXECUTOR);
    capnp::PipelineBuilder<capnp::HttpService::ClientRequestContext::StartWebSocketResults> pipeline;
    pipeline.setDownSocket(kj::cp(down));
    context.setPipeline(pipeline.build());
    context.getResults().setDownSocket(kj::mv(down));
    return upgrade.ignoreResult();
  }

private:
  capnp::WebSocket::Client cross(capnp::WebSocket::Client socket, bool outgoing) {
    if (outgoing) return kj::heap<SocketSender>(socket.castAs<WireSocket>(), transport);
    return kj::heap<SocketReceiver>(kj::mv(socket), transport);
  }

  capnp::HttpService::ClientRequestContext::Client target;
  std::shared_ptr<BulkTransport> transport;
  const HttpSide side;
};

class HttpBridge final: public capnp::HttpService::Server {
public:
  HttpBridge(capnp::HttpService::Client target, std::shared_ptr<BulkTransport> transport, HttpSide side)
      : target(kj::mv(target)), transport(std::move(transport)), side(side) {}

  kj::Promise<void> request(RequestContext context) override {
    auto params = context.getParams();
    auto req = target.requestRequest();
    req.setRequest(params.getRequest());
    auto reply = params.getContext();
    for (auto header: params.getRequest().getHeaders()) {
      // Upgrade is not in the HTTP-over-Cap'n-Proto common header table.
      if (header.isUncommon() && strcasecmp(header.getUncommon().getName().cStr(), "upgrade") == 0) {
        reply = kj::heap<SocketContext>(kj::mv(reply), transport, side);
        break;
      }
    }
    req.setContext(kj::mv(reply));
    return context.tailCall(kj::mv(req));
  }

  kj::Promise<void> connect(ConnectContext context) override {
    auto params = context.getParams();
    auto req = target.connectRequest();
    req.setHost(params.getHost());
    req.setHeaders(params.getHeaders());
    req.setDown(params.getDown());
    req.setContext(params.getContext());
    req.setSettings(params.getSettings());
    return context.tailCall(kj::mv(req));
  }

private:
  capnp::HttpService::Client target;
  std::shared_ptr<BulkTransport> transport;
  const HttpSide side;
};

} // namespace coworkerd::native

