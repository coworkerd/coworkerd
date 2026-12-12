#pragma once

#include "json.h"
#include "managed-websocket-upload.h"
#include "object-response.h"
#include <capnp/compat/http-over-capnp.h>
#include <capnp/message.h>
#include <string_view>

namespace coworkerd {

// Only the registry can resolve the socket to an object, facet and last
// automatic response time. This request owns no connection or payload.
struct ManagedWebSocketDelivery {
  std::string id;
  ParkedWebSocket::Owner owner;
  uint64_t position;
  ManagedWebSocketFrame metadata;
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
