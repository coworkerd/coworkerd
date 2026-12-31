#pragma once

#include "native-wire-trace.h"

#include "coworkerd.capnp.h"

#include <capnp/compat/byte-stream.h>
#include <capnp/compat/http-over-capnp.h>
#include <kj/debug.h>

#include <array>
#include <cstring>
#include <memory>
#include <sys/socket.h>

namespace coworkerd::native {

using WireSocket = v1::rpc::NativeWebSocket;
using MessageReceipt = v1::rpc::NativeMessageReceipt;
using WireBodyStream = v1::rpc::NativeBodyStream;
using WireReply = v1::rpc::NativeHttpReply;

// Only the native hop uses this bridge. The ordinary HTTP and peer WebSocket
// adapters still exchange complete logical messages with each other locally.
class BulkTransport final: private kj::TaskSet::ErrorHandler {
public:
  static constexpr size_t FRAGMENT_BYTES = 8 << 10;
  static constexpr size_t BODY_WRITE_BYTES = 64 << 10;
  static constexpr size_t MESSAGE_BYTES = 32 << 20;
  static constexpr size_t PACKED_BYTES = 64 << 20;
  using Reserve = kj::Function<kj::Own<void>(size_t bytes, bool outgoing)>;

  BulkTransport(kj::Maybe<int> fd, Reserve reserve)
      : sendWindow(socketWindow(fd)), reserve(kj::mv(reserve)), draining(*this) {}

  // An immediately writable message has one lifetime for its source and
  // wire bytes. Reserve the same total once, including through cancellation.
  kj::Maybe<kj::Own<void>> tryReserveSmallMessage(size_t bytes) {
    KJ_REQUIRE(bytes <= FRAGMENT_BYTES);
    return tryReserveWrite(bytes, bytes + 4096, 2 * bytes + MESSAGE_OVERHEAD + 4096);
  }

  kj::Promise<kj::Own<void>> reserveOutgoingMessage(size_t bytes) {
    KJ_REQUIRE(bytes <= MESSAGE_BYTES, "native message is too large");
    // Keep the source charged if it waits for space to write.
    auto source = reserveDirection(bytes + MESSAGE_OVERHEAD, true);
    auto window = co_await reserveValueWindow(bytes);
    co_return kj::mv(source).attach(kj::mv(window));
  }

  kj::Own<void> reserveIncomingMessage(size_t bytes) {
    KJ_REQUIRE(bytes <= MESSAGE_BYTES, "native message is too large");
    // A receiving bridge can briefly own both its array and the local RPC body.
    return reserveDirection(2 * bytes + MESSAGE_OVERHEAD, false);
  }

  kj::Promise<kj::Own<void>> reserveBodyChunk(size_t bytes) {
    KJ_REQUIRE(bytes > 0 && bytes <= BODY_WRITE_BYTES, "invalid native body chunk size");
    return reserveWrite(bytes, bytes + 4096, 2 * bytes + 4096);
  }

  kj::Promise<kj::Own<void>> reserveValueWindow(size_t bytes) {
    // The value pump writes at most one fragment for a small value. Larger
    // pumps can fill the RPC flow window with two extra calls.
    const auto window = bytes <= FRAGMENT_BYTES ? bytes + 4096
        : sendWindow + sendWindow / 128 + 2 * (FRAGMENT_BYTES + 512);
    return reserveWrite(bytes, window, window);
  }
  WriteCredits writeCredits() const { return {sendWindow, wireReserved->bytes, wireReserved->senders}; }
  kj::Own<void> reservePacked(size_t bytes, size_t caps, bool outgoing) {
    KJ_REQUIRE(bytes <= PACKED_BYTES && caps <= PACKED_BYTES / sizeof(capnp::word),
        "native JS RPC value exceeds the transport limit");
    const auto charge = 2 * bytes + 128 * caps + (16 << 10);
    return reserveDirection(charge, outgoing);
  }
  kj::Own<void> reserveBodyWrite(size_t bytes) {
    KJ_REQUIRE(bytes > 0 && bytes <= BODY_WRITE_BYTES, "native body write is too large");
    return reserveDirection(2 * bytes + 4096, false);
  }

  void holdCanceledSend(kj::Promise<void> settled, kj::Own<void> credit = {}) {
    draining.add(kj::mv(settled).attach(kj::mv(credit)));
  }

  capnp::ByteStreamFactory bytes;

private:
  static constexpr size_t MESSAGE_OVERHEAD = 16 << 10;
  static constexpr size_t WIRE_LIMIT = 8 << 20;
  static constexpr size_t BULK_WIRE_LIMIT = WIRE_LIMIT - (256 << 10);

  struct SendWindow {
    struct Availability {
      kj::PromiseFulfillerPair<void> signal = kj::newPromiseAndFulfiller<void>();
      kj::ForkedPromise<void> ready = kj::mv(signal.promise).fork();
    };
    size_t bytes = 0;
    size_t senders = 0;
    kj::Maybe<Availability> available;

    void release(size_t window) {
      bytes -= window;
      --senders;
      KJ_IF_SOME(wait, available) {
        wait.signal.fulfiller->fulfill();
        available = kj::none;
      }
    }
  };

  kj::Promise<kj::Own<void>> reserveWrite(size_t bytes, size_t window, size_t charge) {
    for (;;) {
      KJ_IF_SOME(credit, tryReserveWrite(bytes, window, charge)) { co_return kj::mv(credit); }
      if (wireReserved->available == kj::none) wireReserved->available.emplace();
      co_await KJ_ASSERT_NONNULL(wireReserved->available).ready.addBranch();
    }
  }

  kj::Maybe<kj::Own<void>> tryReserveWrite(size_t bytes, size_t window, size_t charge) {
    const auto limit = bytes <= FRAGMENT_BYTES ? WIRE_LIMIT : BULK_WIRE_LIMIT;
    if (window > limit)
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "native session streaming window"));
    if (wireReserved->bytes > limit - window) return kj::none;
    auto credit = reserveDirection(charge, true);
    wireReserved->bytes += window;
    ++wireReserved->senders;
    return kj::mv(credit).attach(kj::defer([reserved = wireReserved, window] {
      reserved->release(window);
    }));
  }

  kj::Own<void> reserveDirection(size_t charge, bool outgoing) {
    constexpr auto limit = 160u << 20;
    auto& used = (*reserved)[outgoing];
    if (charge > limit - used) kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "native message budget"));
    auto processCredit = reserve(charge, outgoing);
    used += charge;
    return kj::mv(processCredit).attach(kj::defer([total = reserved, outgoing, charge] {
      (*total)[outgoing] -= charge;
    }));
  }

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
  std::shared_ptr<SendWindow> wireReserved = std::make_shared<SendWindow>();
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

// Same-loop writers can take a message as soon as the native receiver has
// checked all fragments. They borrow the payload until their write settles.
struct LocalDelivery: public kj::Refcounted {
  virtual void lost() = 0;
  virtual kj::Promise<void> put(kj::ArrayPtr<const kj::byte> data, bool text,
      kj::Maybe<uint16_t> closeCode = kj::none) = 0;
};
using Delivery = kj::OneOf<capnp::WebSocket::Client, kj::Own<LocalDelivery>>;

struct MessageAssembly {
  enum class State { READING, DELIVERING, DELIVERED, ABORTED };

  MessageAssembly(Delivery target, bool text, size_t size, kj::Own<void> credit)
      : target(kj::mv(target)), text(text), memory(kj::mv(credit)), bytes(kj::heapArray<kj::byte>(size)) {}

  // Only a live receiver can have an in-flight message. Its destructor
  // detaches this link before canceling a delivery. Old RPC receipts may
  // outlive either party, but cannot affect the next message.
  std::shared_ptr<MessageAssembly>* pending = nullptr;

  void delivered() {
    KJ_REQUIRE(state == State::DELIVERING && pending && pending->get() == this,
        "native message canceled during delivery");
    state = State::DELIVERED;
    std::exchange(pending, nullptr)->reset();
  }

  void abort() {
    if (state == State::ABORTED || state == State::DELIVERED) return;
    pending = nullptr;
    state = State::ABORTED;
    delivery.cancel("native message canceled");
    bytes = nullptr;
    memory = nullptr;
  }

  Delivery target;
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
    return deliver(assembly);
  }

  static kj::Promise<void> deliver(std::shared_ptr<MessageAssembly> held) {
    auto& frame = *held;
    if (frame.state != MessageAssembly::State::READING || frame.received != frame.bytes.size()) {
      frame.abort();
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, "incomplete native message"));
    }
    frame.state = MessageAssembly::State::DELIVERING;
    auto memory = kj::mv(frame.memory);
    kj::Promise<void> sent = nullptr;
    KJ_IF_SOME(local, frame.target.tryGet<kj::Own<LocalDelivery>>()) {
      sent = local->put(frame.bytes, frame.text).attach(kj::mv(frame.bytes));
    } else if (frame.text) {
      auto request = frame.target.get<capnp::WebSocket::Client>().sendTextRequest();
      request.initText(frame.bytes.size()).asArray().asBytes().copyFrom(frame.bytes);
      sent = request.send();
    } else {
      auto request = frame.target.get<capnp::WebSocket::Client>().sendDataRequest();
      request.setData(frame.bytes);
      sent = request.send();
    }
    frame.bytes = nullptr;
    KJ_DEFER(if (frame.state == MessageAssembly::State::DELIVERING) frame.abort());
    co_await frame.delivery.wrap(kj::mv(sent));
    frame.delivered();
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
  SocketReceiver(kj::Own<LocalDelivery> target, std::shared_ptr<BulkTransport> transport)
      : target(kj::mv(target)), transport(std::move(transport)) {}
  ~SocketReceiver() noexcept(false) {
    if (last) last->abort();
    // A completed receipt can still hold the destination. Losing the wire
    // endpoint, not destruction of the last receipt, ends delivery.
    KJ_IF_SOME(local, target.tryGet<kj::Own<LocalDelivery>>()) { local->lost(); }
  }

  kj::Promise<void> deliver(DeliverContext context) override {
    auto params = context.getParams();
    auto data = params.getData();
    KJ_REQUIRE(!closed && sequence != kj::maxValue && params.getSequence() == sequence + 1,
        "unexpected native WebSocket message sequence");
    KJ_REQUIRE(!last && !delivering, "previous native WebSocket message did not finish");
    KJ_REQUIRE(data.size() <= BulkTransport::FRAGMENT_BYTES, "oversized direct WebSocket message");
    auto credit = transport->reserveIncomingMessage(data.size());
    ++sequence;
    kj::Canceler stop;
    delivering = &stop;
    KJ_DEFER(delivering = nullptr);
    kj::Promise<void> sent = nullptr;
    KJ_IF_SOME(local, target.tryGet<kj::Own<LocalDelivery>>()) {
      // The call owns data through the write. The writer borrows it only
      // until completion or cancellation.
      sent = local->put(data, params.getText());
    } else if (params.getText()) {
      auto request = target.get<capnp::WebSocket::Client>().sendTextRequest();
      request.initText(data.size()).asArray().asBytes().copyFrom(data);
      sent = request.send();
    } else {
      auto request = target.get<capnp::WebSocket::Client>().sendDataRequest();
      request.setData(data);
      sent = request.send();
    }
    co_await stop.wrap(kj::mv(sent));
  }

  kj::Promise<void> cancelDelivery(CancelDeliveryContext context) override {
    auto number = context.getParams().getSequence();
    KJ_REQUIRE(number != 0 && number <= sequence, "invalid native cancellation sequence");
    if (number == sequence && delivering) delivering->cancel("native message canceled");
    return kj::READY_NOW;
  }

  kj::Promise<void> startMessage(StartMessageContext context) override {
    const auto params = context.getParams();
    KJ_REQUIRE(!closed && sequence != kj::maxValue && params.getSequence() == sequence + 1,
        "unexpected native WebSocket message sequence");
    KJ_REQUIRE(!last && !delivering, "previous native WebSocket message did not finish");
    const auto size = params.getBytes();
    KJ_REQUIRE(!params.hasComplete() ||
        (size <= BulkTransport::FRAGMENT_BYTES && size == params.getComplete().size()),
        "invalid complete native WebSocket message");
    auto credit = transport->reserveIncomingMessage(size);
    Delivery destination;
    KJ_IF_SOME(local, target.tryGet<kj::Own<LocalDelivery>>()) {
      destination = kj::addRef(*local);
    } else {
      destination = kj::cp(target.get<capnp::WebSocket::Client>());
    }
    last = std::make_shared<MessageAssembly>(kj::mv(destination), params.getText(), size, kj::mv(credit));
    last->pending = &last;
    ++sequence;
    auto results = context.getResults();
    MessageReceipt::Client receipt = kj::heap<MessageAbort>(last);
    results.setReceipt(kj::cp(receipt));
    if (params.hasComplete()) {
      last->bytes.asPtr().copyFrom(params.getComplete());
      last->received = size;
      context.releaseParams();
      // A stalled local consumer must still be interruptible. Resolve the
      // very same abort handle early, while withholding the delivery reply.
      capnp::PipelineBuilder<WireSocket::StartMessageResults> pipeline;
      pipeline.setReceipt(kj::mv(receipt));
      context.setPipeline(pipeline.build());
      results.setDelivered(true);
      return MessageBody::deliver(last);
    }
    results.setBody(kj::heap<MessageBody>(last));
    return kj::READY_NOW;
  }

  kj::Promise<void> close(CloseContext context) override {
    KJ_REQUIRE(!closed && !delivering && (!last || last->state == MessageAssembly::State::ABORTED),
        "native WebSocket close overtook a message");
    closed = true;
    auto params = context.getParams();
    KJ_IF_SOME(local, target.tryGet<kj::Own<LocalDelivery>>()) {
      return local->put(params.getReason().asBytes(), false, params.getCode())
          .attach(kj::mv(context), kj::addRef(*local));
    }
    auto req = target.get<capnp::WebSocket::Client>().closeRequest();
    req.setCode(params.getCode());
    req.setReason(params.getReason());
    return context.tailCall(kj::mv(req));
  }

private:
  Delivery target;
  std::shared_ptr<BulkTransport> transport;
  std::shared_ptr<MessageAssembly> last;
  kj::Canceler* delivering = nullptr;  // borrowed only during an active direct write
  uint64_t sequence = 0;
  bool closed = false;
};

// The frame writer outlives an upgrade. It has no HTTP capability, offer
// or reverse receiver. A pending write keeps it alive across disconnect.
class WireWriter: public kj::Refcounted {
public:
  WireWriter(WireSocket::Client target, std::shared_ptr<BulkTransport> transport, bool directMessages)
      : target(kj::mv(target)), transport(std::move(transport)), directMessages(directMessages) {}

  WireSocket::Client bind(kj::Own<LocalDelivery> sink) {
    return kj::heap<SocketReceiver>(kj::mv(sink), transport);
  }

  auto makeClose(uint16_t code, kj::StringPtr reason) {
    KJ_REQUIRE(!closed && !sending, "native WebSocket close overtook a message");
    closed = true;
    auto req = target.closeRequest();
    req.setCode(code);
    req.setReason(reason);
    return req;
  }

  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> value, bool text) {
    KJ_REQUIRE(!closed && !sending && sequence != kj::maxValue, "invalid native WebSocket send");
    sending = true;
    KJ_DEFER(sending = false);
    const bool direct = directMessages && value.size() <= BulkTransport::FRAGMENT_BYTES;
    auto ready = direct ? transport->tryReserveSmallMessage(value.size()) : kj::none;
    auto credit = ready == kj::none ? co_await transport->reserveOutgoingMessage(value.size())
                                    : kj::mv(KJ_ASSERT_NONNULL(ready));
    if (direct) {
      // Upgrade resolution and disconnect can replace target during the write.
      // Cancellation belongs to the same ordered capability as delivery.
      auto endpoint = kj::cp(target);
      // RPC adds the envelope. The parameters contain one byte list and no capabilities.
      const size_t words = (value.size() + sizeof(capnp::word) - 1) / sizeof(capnp::word);
      auto request = endpoint.deliverRequest(
          capnp::MessageSize{capnp::sizeInWords<WireSocket::DeliverParams>() + words, 0});
      request.setSequence(++sequence);
      request.setText(text);
      request.setData(value);
      auto sent = request.sendIgnoringResult();
      bool delivered = false;
      KJ_DEFER(if (!delivered) {
        // Never retry a lost result. Cancel by sequence on the already-owned
        // endpoint, retaining sender credit until cancellation is observed.
        closed = true;
        auto stop = endpoint.cancelDeliveryRequest();
        stop.setSequence(sequence);
        transport->holdCanceledSend(stop.send().ignoreResult(), kj::mv(credit));
      });
      co_await sent;
      delivered = true;
      co_return;
    }
    auto request = target.startMessageRequest();
    request.setSequence(++sequence);
    request.setText(text);
    request.setBytes(value.size());
    const bool complete = value.size() <= BulkTransport::FRAGMENT_BYTES;
    if (complete) request.setComplete(value);
    auto started = request.send();
    auto receipt = started.getReceipt();
    bool delivered = false;
    KJ_DEFER(if (!delivered) {
      closed = true;
      transport->holdCanceledSend(receipt.abortRequest().send().ignoreResult(), kj::mv(credit));
    });
    capnp::ByteStream::Client body = nullptr;
    if (complete) {
      auto reply = co_await started;
      KJ_REQUIRE(reply.hasReceipt() && (reply.getDelivered() != reply.hasBody()),
          "invalid native WebSocket delivery receipt");
      if (reply.getDelivered()) {
        delivered = true;
        co_return;
      }
      // Legacy receiver. It has reserved this sequence and is awaiting data.
      body = reply.getBody();
    } else {
      body = started.getBody();
    }
    auto output = transport->bytes.capnpToKjExplicitEnd(kj::mv(body));
    PayloadInput input(value);
    const auto copied = co_await input.pumpTo(*output, value.size());
    KJ_REQUIRE(copied == value.size(), "native message pump truncated the payload");
    co_await output->end();
    delivered = true;
  }

private:
  friend class SocketSender;
  WireSocket::Client target;
  std::shared_ptr<BulkTransport> transport;
  uint64_t sequence = 0;
  bool sending = false;
  bool closed = false;
  const bool directMessages;
};

class SocketSender final: public capnp::WebSocket::Server, public WireWriter {
public:
  SocketSender(WireSocket::Client target, std::shared_ptr<BulkTransport> transport, bool directMessages = false)
      : WireWriter(kj::mv(target), std::move(transport), directMessages) {}

  // The HTTP adapter passes the up-socket to the accepting writer. Only
  // the exact local client offered for this upgrade can claim the pair.
  // Unresolved clients, proxies and generic upgrades use the normal bridge.
  capnp::WebSocket::Client offer() {
    KJ_REQUIRE(!offering && !claimed);
    offering = true;
    return offers().add(kj::addRef(*this));
  }
  static kj::Own<WireWriter> claim(capnp::WebSocket::Client& client) {
    KJ_IF_SOME(server, offers().tryGetLocalServerSync(client)) {
      auto& sender = kj::downcast<SocketSender>(server);
      KJ_REQUIRE(sender.offering && !sender.claimed && !sender.closed && !sender.sending && !sender.sequence);
      sender.claimed = true;
      return kj::refcounted<WireWriter>(kj::mv(sender.target), kj::mv(sender.transport), sender.directMessages);
    }
    return {};
  }
  capnp::WebSocket::Client finish(capnp::WebSocket::Client down) {
    KJ_REQUIRE(offering);
    offering = false;
    if (claimed) return down;
    return kj::heap<SocketReceiver>(kj::mv(down), transport);
  }

  kj::Promise<void> sendText(SendTextContext context) override {
    KJ_REQUIRE(!claimed);
    auto bytes = context.getParams().getText().asBytes();
    return send(bytes, true).attach(kj::mv(context));
  }

  kj::Promise<void> sendData(SendDataContext context) override {
    KJ_REQUIRE(!claimed);
    auto bytes = context.getParams().getData();
    return send(bytes, false).attach(kj::mv(context));
  }

  kj::Promise<void> close(CloseContext context) override {
    KJ_REQUIRE(!claimed);
    auto params = context.getParams();
    return context.tailCall(makeClose(params.getCode(), params.getReason()));
  }

private:
  static capnp::CapabilityServerSet<capnp::WebSocket>& offers() {
    // The set is only an identity token. It owns no clients or servers.
    static thread_local capnp::CapabilityServerSet<capnp::WebSocket> local;
    return local;
  }
  bool offering = false, claimed = false;
};

enum class HttpSide { DIALER, EXECUTOR };

struct BodyDestination {
  explicit BodyDestination(capnp::ByteStream::Client target): target(kj::mv(target)) {}

  void abort() {
    if (ended) return;
    ended = true;
    stopped.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "native body closed"));
    writes.cancel("native body canceled");
    target = nullptr;
  }

  kj::Maybe<kj::Promise<capnp::Capability::Client>> shortenPath() {
    // Keep the accounting on this hop while propagating a broken downstream.
    auto broken = target.whenResolved().then([]() -> kj::Promise<capnp::Capability::Client> {
      return kj::NEVER_DONE;
    });
    return kj::mv(broken).exclusiveJoin(onStop.addBranch().then([]() -> kj::Promise<capnp::Capability::Client> {
      return kj::NEVER_DONE;
    }));
  }

  capnp::ByteStream::Client target;
  kj::PromiseFulfillerPair<void> stopped = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> onStop = stopped.promise.fork();
  kj::Canceler writes;
  bool ended = false;
};

class BodyAbort final: public MessageReceipt::Server {
public:
  explicit BodyAbort(std::shared_ptr<BodyDestination> body, bool observeDisconnect = false)
      : body(std::move(body)), observeDisconnect(observeDisconnect) {}

  kj::Maybe<kj::Promise<capnp::Capability::Client>> shortenPath() override {
    if (observeDisconnect) return body->shortenPath();
    return kj::none;
  }

  kj::Promise<void> abort(AbortContext) override {
    body->abort();
    return kj::READY_NOW;
  }

private:
  std::shared_ptr<BodyDestination> body;
  const bool observeDisconnect;
};

class BodyReceiver final: public WireBodyStream::Server {
public:
  BodyReceiver(capnp::ByteStream::Client target, std::shared_ptr<BulkTransport> transport)
      : destination(std::make_shared<BodyDestination>(kj::mv(target))), transport(std::move(transport)) {}

  ~BodyReceiver() noexcept(false) { destination->abort(); }

  kj::Promise<void> getReceipt(GetReceiptContext context) override {
    context.getResults().setReceipt(kj::heap<BodyAbort>(destination));
    return kj::READY_NOW;
  }

  kj::Promise<void> writeChunk(WriteChunkContext context) override {
    auto& body = *destination;
    KJ_REQUIRE(!body.ended, "native body already closed");
    auto fragment = context.getParams().getBytes();
    auto credit = transport->reserveBodyWrite(fragment.size());
    auto send = body.target.writeRequest();
    send.setBytes(fragment);
    return body.writes.wrap(send.send()).attach(kj::mv(credit));
  }

  kj::Promise<void> end(EndContext) override {
    auto& body = *destination;
    KJ_REQUIRE(!body.ended, "native body already closed");
    co_await body.writes.wrap(body.target.endRequest().send().ignoreResult());
    body.ended = true;
    body.target = nullptr;
  }

  kj::Maybe<kj::Promise<capnp::Capability::Client>> shortenPath() override {
    return destination->shortenPath();
  }

private:
  std::shared_ptr<BodyDestination> destination;
  std::shared_ptr<BulkTransport> transport;
};

class BodyOutput final: public capnp::ExplicitEndOutputStream {
public:
  BodyOutput(WireBodyStream::Client target, std::shared_ptr<BulkTransport> transport)
      : target(kj::mv(target)), transport(std::move(transport)),
        output(this->transport->bytes.capnpToKjExplicitEnd(kj::cp(this->target))) {}

  ~BodyOutput() noexcept(false) {
    if (ended) return;
    KJ_IF_SOME(signal, receipt) {
      transport->holdCanceledSend(signal.abortRequest().send().ignoreResult());
    }
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
    KJ_REQUIRE(!ended, "native body already closed");
    while (bytes.size() != 0) {
      const auto length = kj::min(bytes.size(), BulkTransport::BODY_WRITE_BYTES);
      co_await sendChunk(bytes.first(length));
      bytes = bytes.slice(length);
    }
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    for (auto piece: pieces) co_await write(piece);
  }

  kj::Promise<void> end() override {
    KJ_REQUIRE(!ended, "native body already closed");
    co_await output->end();
    ended = true;
  }

  kj::Promise<void> whenWriteDisconnected() override { return output->whenWriteDisconnected(); }

private:
  kj::Promise<void> sendChunk(kj::ArrayPtr<const kj::byte> bytes) {
    auto credit = co_await transport->reserveBodyChunk(bytes.size());
    if (receipt == kj::none) receipt = target.getReceiptRequest().send().getReceipt();
    auto request = target.writeChunkRequest();
    request.setBytes(bytes);
    auto settled = request.send().ignoreResult().attach(kj::mv(credit)).fork();
    bool acknowledged = false;
    // A canceled local write still owns its serialized bytes until the
    // remote write finishes or acknowledges the separate body abort.
    KJ_DEFER(if (!acknowledged) transport->holdCanceledSend(settled.addBranch()));
    co_await settled.addBranch();
    acknowledged = true;
  }

  WireBodyStream::Client target;
  std::shared_ptr<BulkTransport> transport;
  kj::Own<capnp::ExplicitEndOutputStream> output;
  kj::Maybe<MessageReceipt::Client> receipt;
  bool ended = false;
};

inline capnp::ByteStream::Client crossBody(capnp::ByteStream::Client stream,
    std::shared_ptr<BulkTransport> transport, bool outgoing) {
  // The local Cap'n Proto bridge can borrow this stream with getSubstream().
  // The KJ output stops shortening here so every remote write is charged.
  if (outgoing) return transport->bytes.kjToCapnp(
      kj::heap<BodyOutput>(stream.castAs<WireBodyStream>(), transport));
  return kj::heap<BodyReceiver>(kj::mv(stream), std::move(transport));
}

struct HttpReplyStart {
  bool directMessages = false;
  bool started = false;
  kj::Maybe<kj::ForkedPromise<void>> bodyless;
};

class SocketContext final: public WireReply::Server {
public:
  SocketContext(capnp::HttpService::ClientRequestContext::Client target,
      std::shared_ptr<BulkTransport> transport, HttpSide side, bool headRequest,
      std::shared_ptr<HttpReplyStart> reply)
      : target(kj::mv(target)), transport(std::move(transport)), side(side), headRequest(headRequest),
        reply(std::move(reply)) {}

  ~SocketContext() noexcept(false) {
    if (fixed) fixed->abort();
  }

  kj::Promise<void> deliverFixed(DeliverFixedContext context) override {
    const auto params = context.getParams();
    const auto data = params.getBytes();
    const auto metadata = params.getResponse();
    KJ_REQUIRE(data.size() == checkFixed(metadata), "incomplete direct native response");
    auto credit = transport->reserveBodyWrite(data.size());
    reply->started = true;
    // The existing response object is the only authority for this operation.
    // There is no exported stream or outstanding abort receipt to maintain.
    kj::Canceler stop;
    direct = &stop;
    KJ_DEFER(direct = nullptr);
    auto start = target.startResponseRequest();
    start.setResponse(metadata);
    // The executor already delivered a complete, bounded reply. Avoid
    // reconstructing a local stream and pumping it back into a single write.
    start.setInlineBody(data);
    auto result = co_await stop.wrap(start.send());
    if (result.getInlineAccepted()) co_return;

    // A receiver that ignored inlineBody has already accepted the headers.
    // Continue only on that stream. Never retry a failed or canceled call.
    auto body = result.getBody();
    auto request = body.writeRequest();
    request.setBytes(data);
    context.releaseParams();
    co_await stop.wrap(request.send().then([body = kj::mv(body)]() mutable {
      return body.endRequest().send().ignoreResult();
    }));
  }

  kj::Promise<void> cancelFixed(CancelFixedContext) override {
    if (direct) direct->cancel("native response canceled");
    return kj::READY_NOW;
  }

  kj::Promise<void> startFixed(StartFixedContext context) override {
    auto metadata = context.getParams().getResponse();
    remaining = checkFixed(metadata);
    reply->started = true;
    auto request = target.startResponseRequest();
    request.setResponse(metadata);
    auto started = request.send();
    fixed = std::make_shared<BodyDestination>(started.getBody());
    // A delayed downstream must still be cancellable before the first write.
    MessageReceipt::Client receipt = kj::heap<BodyAbort>(fixed, true);
    capnp::PipelineBuilder<WireReply::StartFixedResults> pipeline;
    pipeline.setReceipt(kj::cp(receipt));
    context.setPipeline(pipeline.build());
    context.getResults().setReceipt(kj::mv(receipt));
    return started.ignoreResult();
  }

  kj::Promise<void> writeFixed(WriteFixedContext context) override {
    auto bytes = context.getParams().getBytes();
    KJ_REQUIRE(fixed != nullptr && !fixed->ended && !writing && bytes.size() <= remaining,
        "invalid fixed native write");
    auto credit = transport->reserveBodyWrite(bytes.size());
    writing = true;
    // A failed or interrupted write may already have reached the client.
    // Do not reuse the remaining length or synthesize a successful end.
    bool delivered = false;
    KJ_DEFER({
      writing = false;
      if (!delivered) fixed->abort();
    });
    auto request = fixed->target.writeRequest();
    request.setBytes(bytes);
    co_await fixed->writes.wrap(request.send());
    KJ_REQUIRE(!fixed->ended, "fixed native body closed during write");
    remaining -= bytes.size();
    if (remaining == 0) {
      co_await fixed->writes.wrap(fixed->target.endRequest().send().ignoreResult());
      fixed->ended = true;
      fixed->target = nullptr;
    }
    delivered = true;
  }

  kj::Promise<void> startResponse(StartResponseContext context) override {
    KJ_REQUIRE(!reply->started, "duplicate native response");
    auto metadata = context.getParams().getResponse();
    auto req = target.startResponseRequest();
    req.setResponse(metadata);
    const auto size = metadata.getBodySize();
    const auto status = metadata.getStatusCode();
    reply->started = true;
    if (headRequest || status == 204 || status == 205 || status == 304 ||
        (size.isFixed() && size.getFixed() == 0)) {
      // With no body writes to order the reply, the HTTP request can return before
      // this extra RPC hop delivers the status to the caller.
      reply->bodyless = req.send().ignoreResult().fork();
      return KJ_ASSERT_NONNULL(reply->bodyless).addBranch();
    }
    auto started = req.send();
    auto body = crossBody(started.getBody(), transport, side == HttpSide::EXECUTOR);
    capnp::PipelineBuilder<capnp::HttpService::ClientRequestContext::StartResponseResults> pipeline;
    pipeline.setBody(kj::cp(body));
    context.setPipeline(pipeline.build());
    context.getResults().setBody(kj::mv(body));
    return started.ignoreResult();
  }

  kj::Promise<void> startWebSocket(StartWebSocketContext context) override {
    KJ_REQUIRE(!reply->started, "duplicate native response");
    reply->started = true;
    auto params = context.getParams();
    auto req = target.startWebSocketRequest();
    req.setHeaders(params.getHeaders());
    if (side == HttpSide::DIALER) {
      auto sender = kj::refcounted<SocketSender>(params.getUpSocket().castAs<WireSocket>(), transport, reply->directMessages);
      req.setUpSocket(sender->offer());
      auto upgrade = req.send();
      // The owner-local receiver returns immediately after taking the socket.
      // Export its actual endpoint, so no queued HTTP pipeline needs to live
      // as long as a connection. The caller can still pipeline on this RPC.
      context.releaseParams();
      return upgrade.then([context = kj::mv(context), sender = kj::mv(sender)](auto result) mutable {
        context.getResults().setDownSocket(sender->finish(result.getDownSocket()));
      });
    }
    req.setUpSocket(kj::heap<SocketReceiver>(params.getUpSocket(), transport));
    auto upgrade = req.send();
    capnp::WebSocket::Client down = kj::refcounted<SocketSender>(upgrade.getDownSocket().castAs<WireSocket>(), transport);
    capnp::PipelineBuilder<capnp::HttpService::ClientRequestContext::StartWebSocketResults> pipeline;
    pipeline.setDownSocket(kj::cp(down));
    context.setPipeline(pipeline.build());
    context.getResults().setDownSocket(kj::mv(down));
    return upgrade.ignoreResult();
  }

private:
  uint64_t checkFixed(capnp::HttpResponse::Reader metadata) const {
    auto size = metadata.getBodySize();
    auto status = metadata.getStatusCode();
    KJ_REQUIRE(side == HttpSide::DIALER && !headRequest && !reply->started && status >= 200 &&
        status != 204 && status != 205 && status != 304 && size.isFixed() &&
        size.getFixed() > 0 && size.getFixed() <= BulkTransport::BODY_WRITE_BYTES,
        "invalid fixed native response");
    return size.getFixed();
  }

  kj::Canceler* direct = nullptr;
  capnp::HttpService::ClientRequestContext::Client target;
  std::shared_ptr<BulkTransport> transport;
  const HttpSide side;
  const bool headRequest;
  std::shared_ptr<HttpReplyStart> reply;
  std::shared_ptr<BodyDestination> fixed;
  size_t remaining = 0;
  bool writing = false;
};

// Only lend the reply destination to one upgrade. Data endpoints do not
// pass through the dispatcher's JS value and invocation membranes. The
// private lease and SocketOwner govern cancellation in both directions.
struct UpgradeRoute {
  bool directMessages = false;
  using Context = capnp::HttpService::ClientRequestContext;
  kj::Maybe<Context::Client> target;
  class Offer final: public Context::Server {
  public:
    explicit Offer(std::weak_ptr<UpgradeRoute> route): route(std::move(route)) {}
    kj::Promise<void> startWebSocket(StartWebSocketContext context) override {
      auto active = std::exchange(route, {}).lock();
      KJ_REQUIRE(active != nullptr, "expired or repeated socket offer");
      auto& destination = KJ_REQUIRE_NONNULL(active->target, "socket offer outside HTTP upgrade");
      auto request = destination.startWebSocketRequest();
      active->target = kj::none;
      auto params = context.getParams();
      request.setHeaders(params.getHeaders());
      request.setUpSocket(params.getUpSocket());
      context.releaseParams();
      return context.tailCall(kj::mv(request));
    }
  private:
    std::weak_ptr<UpgradeRoute> route;
  };
};

class HttpBridge final: public capnp::HttpService::Server {
public:
  HttpBridge(capnp::HttpService::Client target, std::shared_ptr<BulkTransport> transport, HttpSide side,
      std::shared_ptr<UpgradeRoute> route = {})
      : target(kj::mv(target)), transport(std::move(transport)), side(side), route(std::move(route)) {}

  kj::Promise<void> request(RequestContext context) override {
    auto params = context.getParams();
    auto metadata = params.getRequest();
    auto req = target.requestRequest();
    req.setRequest(metadata);
    auto reply = std::make_shared<HttpReplyStart>();
    UpgradeRoute::Context::Client callback = kj::heap<SocketContext>(params.getContext(), transport, side,
        metadata.getMethod() == capnp::HttpMethod::HEAD, reply);
    auto size = metadata.getBodySize();
    const bool hasBody = !size.isFixed() || size.getFixed() != 0;
    auto opening = std::move(route);
    if (opening && !hasBody && metadata.getMethod() == capnp::HttpMethod::GET) {
      reply->directMessages = opening->directMessages;
      opening->target = kj::cp(callback);
    }
    req.setContext(kj::mv(callback));
    KJ_DEFER(if (opening) opening->target = kj::none);
    // The outgoing request owns the metadata and the independent callback
    // capability. A long-lived socket only needs the original call's result.
    context.releaseParams();
    auto opened = req.send();
    if (hasBody) {
      auto body = crossBody(opened.getRequestBody(), transport, side == HttpSide::DIALER);
      capnp::PipelineBuilder<capnp::HttpService::RequestResults> pipeline;
      pipeline.setRequestBody(kj::cp(body));
      context.setPipeline(pipeline.build());
      context.getResults().setRequestBody(kj::mv(body));
    }
    co_await opened.ignoreResult();
    // Cap'n Proto schedules a local callback on the next event-loop turn.
    if (!reply->started) co_await kj::yield();
    KJ_IF_SOME(bodyless, reply->bodyless) {
      co_await bodyless.addBranch();
    }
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
  std::shared_ptr<UpgradeRoute> route;
};

} // namespace coworkerd::native
