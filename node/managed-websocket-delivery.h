#pragma once

#include "json.h"
#include "coworkerd.capnp.h"
#include <cstring>
#include <functional>
#include <mutex>
#include "managed-websocket-upload.h"
#include "websocket-transport.h"
#include "object-response.h"
#include <capnp/compat/http-over-capnp.h>
#include <capnp/message.h>
#include <string_view>

namespace coworkerd {

// A Worker command borrows its RPC arena. Charge the socket-owned copy before
// allocating it, and keep the credit on the bytes through the ordered write.
// A bounded close must still get through when the data budget is exhausted.
inline kj::Maybe<kj::WebSocket::Message> copyManagedSocketOutput(
    v1::rpc::ThreadedSocketFrame::Reader frame, std::shared_ptr<NativeExecutionByteBudget> budget) {
  if (frame.isClose()) {
    auto close = frame.getClose();
    KJ_REQUIRE(close.getReason().size() <= WEBSOCKET_CLOSE_REASON_BYTES);
    return kj::WebSocket::Message(kj::WebSocket::Close{close.getCode(), kj::str(close.getReason())});
  }
  const bool text = frame.isText();
  const kj::ArrayPtr<const kj::byte> data = text ? frame.getText().asBytes() : frame.getBinary().asBytes();
  KJ_REQUIRE(data.size() <= WebSocketReadSlot::MAX_MESSAGE_BYTES);
  auto allocation = webSocketReceiveAllocator(std::move(budget))(data.size() + (text ? 1 : 0));
  KJ_IF_SOME(bytes, allocation) {
    if (data.size()) std::memcpy(bytes.begin(), data.begin(), data.size());
    if (text) {
      bytes[data.size()] = 0;
      return kj::WebSocket::Message(kj::String(bytes.releaseAsChars()));
    }
    return kj::WebSocket::Message(kj::mv(bytes));
  }
  return kj::none;
}

// Only the owned payload moves across loops. The source is either the copy
// above, a bounded automatic reply, or a close. No borrowed arena or socket
// crosses with it. The serial writer waits for each command before the next.
class ManagedSocketWriteSlot {
public:
  // CONTROL publishes the decision before returning 101. An ordinary
  // upgrade on the same HTTP path must keep its existing adapter pump.
  void activate(std::shared_ptr<WebSocketPeerSplice> splice = {}) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(!managed && !(splice && peerInput), "managed socket already activated or paired");
    peerSplice = std::move(splice);
    managed = true;
  }
  std::shared_ptr<WebSocketPeerSplice> getPeerSplice() {
    std::lock_guard lock(mutex);
    return peerSplice;
  }
  // Only a committed peer splice carries public input to another socket
  // owner. The local object path continues to use its delivery policy.
  std::shared_ptr<WebSocketFrameTransfer> preparePeerInput() {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(!managed && !peerInput);
    return peerInput = std::make_shared<WebSocketFrameTransfer>();
  }
  std::shared_ptr<WebSocketFrameTransfer> getPeerInput() {
    std::lock_guard lock(mutex);
    return peerInput;
  }
  bool active() {
    std::lock_guard lock(mutex);
    return managed;
  }
  uint64_t put(kj::WebSocket::Message message) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(!frame && last != UINT64_MAX, "overlapping managed socket writes");
    frame.emplace(kj::mv(message));
    return ++last;
  }
  kj::WebSocket::Message take(uint64_t ticket) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(frame.has_value() && ticket == last, "stale managed socket write");
    auto value = kj::mv(*frame);
    frame.reset();
    return value;
  }
  void discard(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket == last) frame.reset();
  }
private:
  std::mutex mutex;
  std::shared_ptr<WebSocketFrameTransfer> peerInput;
  std::shared_ptr<WebSocketPeerSplice> peerSplice;
  bool managed = false;
  uint64_t last = 0;
  std::optional<kj::WebSocket::Message> frame;
};

class ManagedSocketOutput final: public WebSocketWriter::Output {
public:
  ManagedSocketOutput(std::shared_ptr<ManagedSocketWriteSlot> slot, v1::rpc::ManagedSocketOutput::Client owner)
      : slot(std::move(slot)), owner(kj::mv(owner)) {}
  v1::rpc::ManagedSocketOutput::Client activate(std::shared_ptr<WebSocketPeerSplice> splice = {}) {
    slot->activate(std::move(splice));
    return kj::cp(owner);
  }
  kj::Promise<void> write(kj::WebSocket::Message message) override {
    const auto ticket = slot->put(kj::mv(message));
    KJ_DEFER(slot->discard(ticket));
    auto request = owner.writeRequest();
    request.setTicket(ticket);
    co_await request.send();
  }
private:
  std::shared_ptr<ManagedSocketWriteSlot> slot;
  v1::rpc::ManagedSocketOutput::Client owner;
};

// A retained frame cannot be delivered to a fenced object or replayed on
// the retired Worker. Report the failed adoption to the client before the
// endpoint releases its pending read, even if CONTROL drops the old bridge.
inline kj::Promise<void> closeUnadoptedSocket(kj::Timer& timer, kj::Own<ManagedSocketOutput> output, bool draining) {
  auto reason = draining ? "the node is draining" : "the node no longer owns this object";
  try {
    co_await timer.timeoutAfter(2 * kj::SECONDS, output->write(kj::WebSocket::Close{1001, kj::str(reason)}));
  } catch (const kj::Exception&) {
    // A dead client or an expired close grace releases the owner as well.
  }
}

// The response owns this endpoint. A late command cannot retain the HTTP
// request or select a replacement socket by invocation ID.
class ManagedSocketWriteOwner: public v1::rpc::ManagedSocketOutput::Server {
public:
  struct Endpoint {
    kj::Own<kj::WebSocket> socket;
    std::optional<WebSocketWriter> writer{std::in_place};
    kj::Canceler operations, input;
    bool terminalDecoded = false;
    std::unique_ptr<WebSocketReadSlot> pendingClient;
    kj::Own<kj::PromiseFulfiller<void>> released;
    bool started = false;
    kj::Own<kj::PromiseFulfiller<void>> peerPump;
    void allowRetirement() {
      if (peerPump.get() && peerPump->isWaiting()) peerPump->fulfill();
    }

    void detach() {
      // A decoded close has no further socket I/O. Its registry decision and
      // upload must survive the end of the HTTP exchange that owned this leg.
      if (!terminalDecoded) input.cancel(KJ_EXCEPTION(DISCONNECTED, "managed WebSocket detached"));
      operations.cancel(KJ_EXCEPTION(DISCONNECTED, "managed WebSocket detached"));
      pendingClient.reset();
      writer.reset();
      socket = nullptr;
    }
  };
  ManagedSocketWriteOwner(std::shared_ptr<ManagedSocketWriteSlot> slot, std::weak_ptr<Endpoint> endpoint)
      : slot(std::move(slot)), endpoint(std::move(endpoint)) {}
  kj::Promise<void> write(WriteContext context) override {
    auto message = slot->take(context.getParams().getTicket());
    auto live = endpoint.lock();
    if (!live || !live->socket.get()) return KJ_EXCEPTION(DISCONNECTED, "managed WebSocket is no longer attached");
    // Automatic answers share this queue with Worker and node commands.
    KJ_IF_SOME(close, message.tryGet<kj::WebSocket::Close>()) {
      return live->operations.wrap(live->writer->close(*live->socket, close.code,
          std::string(close.reason.begin(), close.reason.size())));
    }
    return live->operations.wrap(live->writer->send(*live->socket, kj::mv(message)));
  }
protected:
  std::shared_ptr<ManagedSocketWriteSlot> slot;
  std::weak_ptr<Endpoint> endpoint;
};

// The registry stays on CONTROL. Resolve a weak reference to the original
// relay on each call, never a fresh registry lookup with a reused id.
class ManagedSocketInputPolicy final: public v1::rpc::ManagedSocketInput::Server {
public:
  using Lookup = std::function<ParkedWebSocket*()>;
  ManagedSocketInputPolicy(ParkedWebSocket::Owner owner, Lookup lookup, std::function<uint64_t()> now,
      std::function<void(bool)> progress)
      : owner(owner), lookup(std::move(lookup)), now(std::move(now)), progress(std::move(progress)) {}

  using Action = v1::rpc::ManagedSocketInput::Action;
  static Action actionOf(ParkedWebSocket::Frame::Action action) {
    using Local = ParkedWebSocket::Frame::Action;
    switch (action) {
      case Local::REFUSE: return Action::REFUSE;
      case Local::BACKPRESSURE: return Action::BUSY;
      case Local::WAKE: return Action::WAKE;
      case Local::FORWARD: return Action::FORWARD;
      case Local::ANSWER: return Action::ANSWER;
    }
    KJ_UNREACHABLE;
  }

  ParkedWebSocket::Frame selectLocal(std::optional<std::string_view> text) {
    auto* socket = lookup();
    if (!socket) return {ParkedWebSocket::Frame::Action::REFUSE, 0, {}};
    return socket->receive(owner, text);
  }

  kj::Promise<void> select(SelectContext context) override {
    auto* socket = lookup();
    if (!socket || !socket->alive(owner)) return kj::READY_NOW;
    auto params = context.getParams();
    auto result = context.getResults();
    // A configuration change can overtake a decoded message. Rematch that
    // same message before consuming a position or waking the object.
    if (params.getText() && params.getRevision() != socket->responseRevision()) {
      result.setAction(Action::REFRESH);
      result.setRevision(socket->responseRevision());
      if (const auto& rule = socket->automatic()) {
        result.setConfigured(true);
        result.setValue(kj::arrayPtr(rule->first.data(), rule->first.size()).asBytes());
      }
      return kj::READY_NOW;
    }
    auto frame = socket->receiveMatched(owner, params.getText() && params.getMatched());
    result.setPosition(frame.position);
    const auto action = actionOf(frame.action);
    result.setAction(action);
    if (action == Action::ANSWER) {
      result.setValue(kj::arrayPtr(frame.answer.data(), frame.answer.size()).asBytes());
    }
    return kj::READY_NOW;
  }

  bool settle(uint64_t position, bool canceled) {
    auto* socket = lookup();
    if (!socket || !socket->answered(owner, position, canceled ? std::nullopt : std::optional(now()))) return false;
    progress(!canceled);
    return true;
  }

  kj::Promise<void> answered(AnsweredContext context) override {
    const auto params = context.getParams();
    context.getResults().setAccepted(settle(params.getPosition(), params.getCanceled()));
    return kj::READY_NOW;
  }

private:
  ParkedWebSocket::Owner owner;
  Lookup lookup;
  std::function<uint64_t()> now;
  std::function<void(bool)> progress;
};

class ManagedSocketInput {
public:
  using Action = v1::rpc::ManagedSocketInput::Action;
  struct Decision {
    Action action;
    uint64_t position;
    std::string answer;
  };
  explicit ManagedSocketInput(v1::rpc::ManagedSocketInput::Client policy): policy(kj::mv(policy)) {}
  // A colocated decoder claims its position synchronously before a handoff
  // can replace the original leg. It needs no RPC or cached rule.
  explicit ManagedSocketInput(kj::Own<ManagedSocketInputPolicy> local): policy(nullptr), local(kj::mv(local)) {}

  // The ordered pump retains the decoded message until select() resolves.
  kj::Promise<Decision> select(const kj::WebSocket::Message& message) {
    std::optional<std::string_view> text;
    KJ_IF_SOME(data, message.tryGet<kj::String>()) text.emplace(data.begin(), data.size());
    if (local.get() != nullptr) {
      auto frame = local->selectLocal(text);
      co_return Decision{ManagedSocketInputPolicy::actionOf(frame.action), frame.position, std::string(frame.answer)};
    }
    for (;;) {
      auto request = policy.selectRequest();
      request.setText(text.has_value());
      request.setRevision(revision);
      request.setMatched(text && match && *text == *match);
      auto reply = co_await request.send();
      auto value = reply.getValue();
      KJ_REQUIRE(value.size() <= 2048, "oversized automatic response setting");
      auto copy = [&] {
        return value.size() == 0 ? std::string() : std::string(value.asChars().begin(), value.size());
      };
      if (reply.getAction() != Action::REFRESH) {
        co_return Decision{reply.getAction(), reply.getPosition(),
            reply.getAction() == Action::ANSWER ? copy() : std::string()};
      }
      KJ_REQUIRE(text.has_value() && reply.getRevision() > revision, "invalid automatic response revision");
      revision = reply.getRevision();
      if (reply.getConfigured()) match = copy();
      else match.reset();
    }
  }
  struct Frame {
    Action action;
    uint64_t position;
    std::optional<PreparedSocketUpload> delivery;
  };

  enum class ReadMode { OPEN, CLOSE_ONLY, STOP };
  using Deliver = std::function<kj::Promise<bool>(Frame, bool disconnected)>;

  // Only the decoder owner reads or writes the live socket. A handoff can
  // replace the Binding leg during receive(), so reload the endpoint on the
  // next iteration. The delivery callback settles before another read starts.
  kj::Promise<void> pump(ManagedWebSocketReader& reader, WebSocketWriter& writer,
      kj::Own<kj::WebSocket>& client, DurableSocketFrameBudget& budget, bool& broken,
      std::function<ReadMode()> mode, Deliver deliver, bool* terminalDecoded = nullptr) {
    while (mode() != ReadMode::STOP) {
      const bool original = !reader.committed();
      kj::WebSocket::Message message;
      bool disconnected = false, transportError = false;
      std::optional<DurableSocketRefusal> refusal;
      try {
        message = co_await reader.receive(*client);
        if (reader.aborted()) {
          kj::throwRecoverableException(KJ_EXCEPTION(DISCONNECTED, "the ingress request was canceled"));
        }
      } catch (const kj::Exception& error) {
        // Canceling the replaced leg is not a disconnect of the new client.
        if (original && reader.committed()) continue;
        if (webSocketFrameCapacityExceeded(error)) {
          refusal = durableSocketRefusal(0, false);
          message = kj::WebSocket::Close{refusal->code, kj::str(refusal->reason)};
        } else {
          transportError = error.getType() != kj::Exception::Type::DISCONNECTED;
          message = kj::WebSocket::Close{1006, kj::str("client disconnected")};
          disconnected = broken = true;
        }
      }
      // A successful read can also race the commit before the pump resumes.
      if (original && reader.committed()) continue;
      const bool terminal = message.is<kj::WebSocket::Close>();
      if (mode() != ReadMode::OPEN && !terminal) continue;
      if (terminal && terminalDecoded) *terminalDecoded = true;
      auto frame = co_await process(kj::mv(message), writer, *client, budget, disconnected,
          transportError, refusal, &reader);
      if (frame.action == Action::REFUSE) co_return;
      // After a canceled automatic reply the home still needs its disconnect.
      if (frame.action == Action::ANSWER) continue;
      if (!(co_await deliver(kj::mv(frame), disconnected)) || terminal) co_return;
    }
  }

  // Called serially by the owner. The next read must wait for either this
  // answer or the returned upload to settle at the home.
  kj::Promise<Frame> process(kj::WebSocket::Message message, WebSocketWriter& writer,
      kj::WebSocket& client, DurableSocketFrameBudget& budget, bool disconnected = false,
      bool transportError = false, std::optional<DurableSocketRefusal> refusal = std::nullopt,
      const ManagedWebSocketReader* reader = nullptr) {
    auto decision = co_await select(message);
    auto position = decision.position;
    switch (decision.action) {
      case Action::ANSWER: {
        KJ_REQUIRE(message.is<kj::String>(), "automatic responses require a text frame");
        message = kj::String();
        bool canceled = writer.hasClosed() || (reader && reader->aborted());
        kj::Maybe<kj::Exception> failure;
        if (!canceled) {
          auto& answer = decision.answer;
          try {
            co_await writer.send(client, kj::str(kj::arrayPtr(answer.data(), answer.size())));
          } catch (const kj::Exception& error) {
            canceled = true;
            if (!reader || !reader->aborted()) failure = error.clone();
          }
        }
        const bool accepted = co_await answered(position, canceled);
        KJ_IF_SOME(error, failure) { kj::throwRecoverableException(kj::mv(error)); }
        co_return Frame{accepted ? Action::ANSWER : Action::REFUSE, position, {}};
      }
      case Action::FORWARD:
      case Action::WAKE:
        co_return Frame{decision.action, position,
            prepareSocketUpload(budget, kj::mv(message), disconnected, transportError, refusal)};
      case Action::REFUSE:
        co_return Frame{Action::REFUSE, position, {}};
      case Action::BUSY:
      case Action::REFRESH:
        KJ_FAIL_REQUIRE("unexpected managed socket frame decision");
    }
    KJ_UNREACHABLE;
  }

  kj::Promise<bool> answered(uint64_t position, bool canceled = false) {
    if (local.get() != nullptr) co_return local->settle(position, canceled);
    auto request = policy.answeredRequest();
    request.setPosition(position);
    request.setCanceled(canceled);
    auto reply = co_await request.send();
    co_return reply.getAccepted();
  }
private:
  v1::rpc::ManagedSocketInput::Client policy;
  kj::Own<ManagedSocketInputPolicy> local;
  uint64_t revision = 0;
  std::optional<std::string> match;
};

struct DurableSocketResult {
  bool delivered = false;
  std::string terminalCode;
};

inline bool socketLimitCode(std::string_view code) {
  return code == "CPU_LIMIT_EXCEEDED" || code == "MEMORY_LIMIT_EXCEEDED" || code == "PROCESS_MEMORY_PRESSURE";
}

// Admission and a refusal from an already opened home use the same close
// policy. Never forward an arbitrary response string as a close reason.
inline DurableSocketResult managedSocketRefusal(std::string_view code) {
  if (socketLimitCode(code) || code == "DO_CODE_UPDATED") return {false, std::string(code)};
  return {};
}

// The owner of the native HTTP capability also owns the upload. Only the
// outcome is needed by the socket registry, never the body or its credit.
inline kj::Promise<DurableSocketResult> deliverManagedWebSocketFrame(
    capnp::HttpService::Client home, capnp::HttpOverCapnpFactory& factory,
    const kj::HttpHeaderTable& headers, kj::Own<ManagedWebSocketUpload> upload) {
  constexpr const char* DURABLE_SOCKET_PATH = "http://coworkerd-node/__coworkerd/durable-socket";
  const auto body = upload->body();
  auto service = factory.capnpToKj(kj::mv(home), kj::mv(upload));
  auto result = co_await postToObject(*service, headers, DURABLE_SOCKET_PATH, body, "application/octet-stream");
  if (result.status == 204) co_return DurableSocketResult{true, {}};
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(result.body.data(), result.body.size()), value);
    auto code = coworkerd::json::field(value.asReader(), "code");
    if (code.isString()) {
      auto text = code.getString();
      co_return managedSocketRefusal(std::string_view(text.begin(), text.size()));
    }
  } catch (const kj::Exception&) {}
  co_return DurableSocketResult{};
}

}  // namespace coworkerd
