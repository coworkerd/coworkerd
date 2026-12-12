#pragma once

#include "json.h"
#include "coworkerd.capnp.h"
#include <functional>
#include "managed-websocket-upload.h"
#include "websocket-transport.h"
#include "object-response.h"
#include <capnp/compat/http-over-capnp.h>
#include <capnp/message.h>
#include <string_view>

namespace coworkerd {

// The registry stays on CONTROL. Resolve a weak reference to the original
// relay on each call, never a fresh registry lookup with a reused id.
class ManagedSocketInputPolicy final: public v1::rpc::ManagedSocketInput::Server {
public:
  using Lookup = std::function<ParkedWebSocket*()>;
  ManagedSocketInputPolicy(ParkedWebSocket::Owner owner, Lookup lookup, std::function<uint64_t()> now,
      std::function<void()> progress)
      : owner(owner), lookup(std::move(lookup)), now(std::move(now)), progress(std::move(progress)) {}

  kj::Promise<void> select(SelectContext context) override {
    using Action = v1::rpc::ManagedSocketInput::Action;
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
    using Local = ParkedWebSocket::Frame::Action;
    switch (frame.action) {
      case Local::REFUSE: result.setAction(Action::REFUSE); break;
      case Local::BACKPRESSURE: result.setAction(Action::BUSY); break;
      case Local::WAKE: result.setAction(Action::WAKE); break;
      case Local::FORWARD: result.setAction(Action::FORWARD); break;
      case Local::ANSWER:
        result.setAction(Action::ANSWER);
        result.setValue(kj::arrayPtr(frame.answer.data(), frame.answer.size()).asBytes());
        break;
    }
    return kj::READY_NOW;
  }

  kj::Promise<void> answered(AnsweredContext context) override {
    auto* socket = lookup();
    if (socket && socket->answered(owner, context.getParams().getPosition(), now())) {
      context.getResults().setAccepted(true);
      progress();
    }
    return kj::READY_NOW;
  }

private:
  ParkedWebSocket::Owner owner;
  Lookup lookup;
  std::function<uint64_t()> now;
  std::function<void()> progress;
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

  // The ordered pump retains the decoded message until select() resolves.
  kj::Promise<Decision> select(const kj::WebSocket::Message& message) {
    std::optional<std::string_view> text;
    KJ_IF_SOME(data, message.tryGet<kj::String>()) text.emplace(data.begin(), data.size());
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

  // Called serially by the owner. The next read must wait for either this
  // answer or the returned upload to settle at the home.
  kj::Promise<Frame> process(kj::WebSocket::Message message, WebSocketWriter& writer,
      kj::WebSocket& client, DurableSocketFrameBudget& budget, bool disconnected = false,
      bool transportError = false, std::optional<DurableSocketRefusal> refusal = std::nullopt) {
    auto decision = co_await select(message);
    auto position = decision.position;
    switch (decision.action) {
      case Action::ANSWER: {
        message = kj::String();
        if (writer.hasClosed()) co_return Frame{Action::REFUSE, position, {}};
        auto& answer = decision.answer;
        co_await writer.send(client, kj::str(kj::arrayPtr(answer.data(), answer.size())));
        const bool accepted = co_await answered(position);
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

  kj::Promise<bool> answered(uint64_t position) {
    auto request = policy.answeredRequest();
    request.setPosition(position);
    auto reply = co_await request.send();
    co_return reply.getAccepted();
  }
private:
  v1::rpc::ManagedSocketInput::Client policy;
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
