#pragma once

#include "parked-websocket.h"
#include <kj/compat/http.h>
#include <kj/debug.h>

namespace coworkerd {

// Only these values are needed for admission and the execution descriptor.
// The body and its reservation stay on the loop that decoded the message.
struct ManagedWebSocketFrame {
  enum class Kind { TEXT, BINARY, CLOSE, ERROR };
  Kind kind;
  size_t bytes;
  uint16_t closeCode = 0;
  bool wasClean = false;

  const char* kindName() const {
    switch (kind) {
      case Kind::TEXT: return "text";
      case Kind::BINARY: return "binary";
      case Kind::CLOSE: return "close";
      case Kind::ERROR: return "error";
    }
    KJ_UNREACHABLE;
  }
};

// Only the registry can resolve the socket to an object, facet and last
// automatic response time. This request owns no connection or payload.
struct ManagedWebSocketDelivery {
  std::string id;
  ParkedWebSocket::Owner owner;
  uint64_t position;
  ManagedWebSocketFrame metadata;
  bool wake = false;
  std::optional<DurableSocketRefusal> refusal = std::nullopt;  // Only static reason and cause strings.
};

// Borrow the body only while this owner is attached to its upload. An error
// event carries no close reason, even when the transport synthesized a close.
class ManagedWebSocketUpload {
public:
  ManagedWebSocketUpload(std::optional<DurableSocketFrameBudget::Reservation> credit,
      kj::WebSocket::Message message, bool wasClean, bool transportError)
      : credit(std::move(credit)), message(kj::mv(message)), wasClean(wasClean), transportError(transportError) {}

  ManagedWebSocketFrame metadata() const {
    using Kind = ManagedWebSocketFrame::Kind;
    KJ_SWITCH_ONEOF(message) {
      KJ_CASE_ONEOF(text, kj::String) { return {Kind::TEXT, text.size()}; }
      KJ_CASE_ONEOF(binary, kj::Array<kj::byte>) { return {Kind::BINARY, binary.size()}; }
      KJ_CASE_ONEOF(close, kj::WebSocket::Close) {
        if (transportError) return {Kind::ERROR, 0};
        return {Kind::CLOSE, close.reason.size(), close.code, wasClean};
      }
    }
    KJ_UNREACHABLE;
  }

  kj::ArrayPtr<const kj::byte> body() const & {
    KJ_SWITCH_ONEOF(message) {
      KJ_CASE_ONEOF(text, kj::String) { return text.asBytes(); }
      KJ_CASE_ONEOF(binary, kj::Array<kj::byte>) { return binary.asPtr(); }
      KJ_CASE_ONEOF(close, kj::WebSocket::Close) {
        if (transportError) return {};
        return close.reason.asBytes();
      }
    }
    KJ_UNREACHABLE;
  }

private:
  std::optional<DurableSocketFrameBudget::Reservation> credit;
  kj::WebSocket::Message message;
  bool wasClean, transportError;
};

// Reserve on the decoder owner before asking for an execution. Even when
// overloaded, deliver a bounded synthetic close so the home can retire.
struct PreparedSocketUpload {
  kj::Own<ManagedWebSocketUpload> upload;
  std::optional<DurableSocketRefusal> refusal;
};

inline PreparedSocketUpload prepareSocketUpload(DurableSocketFrameBudget& budget,
    kj::WebSocket::Message message, bool disconnected, bool transportError,
    std::optional<DurableSocketRefusal> refusal = std::nullopt) {
  size_t bytes = 0, reasonBytes = 0;
  KJ_IF_SOME(text, message.tryGet<kj::String>()) { bytes = text.size(); }
  KJ_IF_SOME(binary, message.tryGet<kj::Array<kj::byte>>()) { bytes = binary.size(); }
  KJ_IF_SOME(close, message.tryGet<kj::WebSocket::Close>()) { reasonBytes = close.reason.size(); }
  auto credit = budget.tryReserve(bytes);
  if (!refusal) refusal = durableSocketRefusal(reasonBytes, credit.has_value());
  if (refusal) message = kj::WebSocket::Close{refusal->code, kj::str(refusal->reason)};
  return {kj::heap<ManagedWebSocketUpload>(std::move(credit), kj::mv(message),
      !disconnected && !refusal, transportError), refusal};
}

}  // namespace coworkerd
