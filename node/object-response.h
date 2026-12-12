#pragma once

#include <kj/compat/http.h>
#include <kj/debug.h>
#include <algorithm>
#include <string>

namespace coworkerd {

// An answer the node collects for itself: a request it makes of an object (an alarm, a socket event, a SQL statement) has no client
// to relay to, so the status and the body are kept here.
class CollectedResponse final: public kj::HttpService::Response {
public:
  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr statusText, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
    this->status = status;
    return kj::heap<Collector>(body, overflowed);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    KJ_FAIL_REQUIRE("this request cannot become a connection");
  }
  uint status = 0;
  std::string body;
  bool overflowed = false;
  static constexpr const char* OVERFLOW_REASON = "the object's response exceeds the node's 8388608-byte limit";

private:
  class Collector final: public kj::AsyncOutputStream {
  public:
    Collector(std::string& into, bool& overflowed): into(into), overflowed(overflowed) {}
    kj::Promise<void> write(kj::ArrayPtr<const kj::byte> buffer) override {
      append(buffer);
      return kj::READY_NOW;
    }
    kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
      for (auto& piece : pieces) append(piece);
      return kj::READY_NOW;
    }
    kj::Promise<void> whenWriteDisconnected() override { return kj::Promise<void>(kj::NEVER_DONE); }

  private:
    static constexpr size_t BODY_LIMIT = 8u << 20;
    void append(kj::ArrayPtr<const kj::byte> buffer) {
      if (overflowed) return;
      const auto remaining = BODY_LIMIT - into.size();
      into.append(reinterpret_cast<const char*>(buffer.begin()), std::min(buffer.size(), remaining));
      if (buffer.size() > remaining) overflowed = true;
    }
    std::string& into;
    bool& overflowed;
  };
};

// The calling loop owns the service and keeps the borrowed bytes alive until
// the request transport takes them or cancels its pending read.
inline kj::Promise<CollectedResponse> postToObject(kj::HttpService& service,
    const kj::HttpHeaderTable& headerTable, kj::StringPtr path, kj::ArrayPtr<const kj::byte> body,
    kj::StringPtr contentType) {
  kj::HttpHeaders headers(headerTable);
  headers.setPtr(kj::HttpHeaderId::HOST, "coworkerd-node");
  headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, contentType);
  auto pipe = kj::newOneWayPipe(body.size());
  // With a write pending, KJ pumps the borrowed range directly into the RPC
  // ByteStream. It does not first copy the range into a pump buffer.
  auto upload = pipe.out->write(body)
                    .then([out = kj::mv(pipe.out)]() mutable { out = nullptr; }).eagerlyEvaluate(nullptr);
  CollectedResponse collected;
  // A refused dispatch answers without reading the body. Once the response is complete, cancel any remaining upload.
  co_await service.request(kj::HttpMethod::POST, path, headers, *pipe.in, collected);
  if (collected.overflowed) {
    // The object may already have executed. Return a complete error, never a partial reply or a reroute refusal.
    collected.status = 502;
    collected.body = std::string("{\"code\":\"RESPONSE_TOO_LARGE\",\"reason\":\"") +
        CollectedResponse::OVERFLOW_REASON + "\"}";
  }
  co_return kj::mv(collected);
}

}  // namespace coworkerd
