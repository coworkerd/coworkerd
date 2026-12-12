#pragma once

#include "json.h"
#include "managed-websocket-upload.h"
#include "object-response.h"
#include <capnp/compat/http-over-capnp.h>
#include <capnp/message.h>
#include <string_view>

namespace coworkerd {

struct DurableSocketResult {
  bool delivered = false;
  std::string terminalCode;
};

inline bool socketLimitCode(std::string_view code) {
  return code == "CPU_LIMIT_EXCEEDED" || code == "MEMORY_LIMIT_EXCEEDED" || code == "PROCESS_MEMORY_PRESSURE";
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
    if (code.isString() &&
        (socketLimitCode(code.getString().cStr()) || code.getString() == "DO_CODE_UPDATED"))
      co_return DurableSocketResult{false, code.getString().cStr()};
  } catch (const kj::Exception&) {}
  co_return DurableSocketResult{};
}

}  // namespace coworkerd
