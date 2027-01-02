#pragma once

#include "coworkerd.capnp.h"
#include <capnp/compat/http-over-capnp.h>
#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <cstring>

namespace coworkerd::short_http {

inline constexpr size_t BODY_LIMIT = 16 * 1024;
inline constexpr size_t METADATA_LIMIT = 16 * 1024;

// Allow for the enclosing struct, list tag, text terminators and word padding.
// Each PeerHeader has two pointers and up to eight extra bytes per string.
inline bool fits(kj::StringPtr text, const kj::HttpHeaders& headers) {
  if (text.size() > METADATA_LIMIT - 64) return false;
  size_t left = METADATA_LIMIT - 64 - text.size();
  bool ok = true;
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    if (left < 32 || name.size() > left - 32 || value.size() > left - 32 - name.size()) ok = false;
    else left -= 32 + name.size() + value.size();
  });
  return ok;
}

inline bool eligible(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
    kj::AsyncInputStream& body) {
  if (url.size() == 0 || url.size() > METADATA_LIMIT) return false;
  for (unsigned char c: url) if (c <= ' ' || c == 127) return false;
  return method == kj::HttpMethod::GET && body.tryGetLength().orDefault(1) == 0 &&
      headers.get(kj::HttpHeaderId::UPGRADE) == kj::none &&
      headers.get(kj::HttpHeaderId::TRANSFER_ENCODING) == kj::none &&
      headers.get(kj::HttpHeaderId::CONTENT_LENGTH).orDefault("0") == "0" && fits(url, headers);
}

inline void writeHeaders(capnp::List<v1::rpc::PeerHeader>::Builder list, const kj::HttpHeaders& headers) {
  unsigned int i = 0;
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    auto header = list[i++];
    header.setName(name);
    header.setValue(value);
  });
}

inline kj::HttpHeaders readHeaders(const kj::HttpHeaderTable& table,
    capnp::List<v1::rpc::PeerHeader>::Reader list) {
  kj::HttpHeaders headers(table);
  for (auto item : list) {
    KJ_REQUIRE(item.getName().size() != 0, "empty header name");
    headers.addPtrPtr(item.getName(), item.getValue());
  }
  return headers;
}

inline kj::Maybe<kj::HttpHeaders> decodeRequest(v1::rpc::ShortHttpRequest::Reader request,
    const kj::HttpHeaderTable& table) {
  auto size = request.totalSize();
  if (size.capCount != 0 || size.wordCount > METADATA_LIMIT / sizeof(capnp::word)) return kj::none;
  kj::NullStream empty;
  auto headers = readHeaders(table, request.getHeaders());
  if (!eligible(kj::HttpMethod::GET, request.getUrl(), headers, empty)) return kj::none;
  return kj::mv(headers);
}

inline bool validRequest(v1::rpc::ShortHttpRequest::Reader request, const kj::HttpHeaderTable& table) {
  return decodeRequest(request, table) != kj::none;
}

inline void encode(v1::rpc::ShortHttpRequest::Builder request, kj::StringPtr url,
    const kj::HttpHeaders& headers) {
  request.setUrl(url);
  writeHeaders(request.initHeaders(headers.size()), headers);
}

namespace detail {

// Hold the original service and its inputs for the whole call. For a stream
// they can outlive the RPC that delivered the request.
class Exchange final: public kj::HttpService::Response {
public:
  Exchange(kj::Own<kj::HttpService> service, kj::StringPtr url, const kj::HttpHeaders& headers,
      v1::rpc::ShortHttpReply::Builder reply)
      : service(kj::mv(service)), url(kj::str(url)), headers(headers.clone()), reply(reply) {}

  kj::Promise<void> start() { return service->request(kj::HttpMethod::GET, url, headers, empty, *this); }

  kj::Own<kj::AsyncOutputStream> send(unsigned int status, kj::StringPtr text, const kj::HttpHeaders& fields,
      kj::Maybe<uint64_t> length) override {
    KJ_REQUIRE(!started, "second object response");
    started = true;
    KJ_REQUIRE(status >= 200 && status <= 599 && kj::HttpHeaders::isValidHeaderValue(text),
        "invalid object response");
    if (status == 204 || status == 304) length = uint64_t(0);
    if (consumer) return consumer->send(status, text, fields, length);
    if (!deferred && length.orDefault(BODY_LIMIT + 1) <= BODY_LIMIT && fits(text, fields)) {
      auto value = reply.initValue();
      value.setStatus(status);
      value.setStatusText(text);
      writeHeaders(value.initHeaders(fields.size()), fields);
      remaining = KJ_ASSERT_NONNULL(length);
      cursor = value.initBody(remaining).begin();
      return kj::heap<Writer>(*this);
    }
    return startStream(status, text, fields, length);
  }

  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
    KJ_FAIL_REQUIRE("unexpected upgrade for a plain GET");
  }

  void checkComplete() {
    KJ_IF_SOME(error, aborted) { kj::throwFatalException(kj::mv(error)); }
    KJ_REQUIRE(started && remaining == 0, "incomplete short object response");
  }

  // The cutoff can precede headers or land in the middle of a fixed body.
  // Detach any prefix from the reply before replacing the union arm. Further
  // writes block on the very same receiver as a large or unknown body.
  void defer(const kj::HttpHeaderTable& table) {
    deferred = true;
    if (!started || stream != kj::none) return;
    auto value = reply.asReader().getValue();
    auto body = value.getBody();
    auto prefix = body.first(body.size() - remaining);
    resumed = startStream(value.getStatus(), value.getStatusText(),
        readHeaders(table, value.getHeaders()), body.size(), kj::heapArray<kj::byte>(prefix));
    cursor = nullptr;
  }

  kj::Promise<void> claim(kj::HttpService::Response& response) {
    consumer = &response;
    KJ_IF_SOME(s, stream) {
      auto out = response.send(s.status, s.text, s.headers, s.length);
      if (s.prefix.size()) co_await out->write(s.prefix);
      s.writer->fulfill(kj::mv(out));
    }
  }

  bool hasStream() const { return stream != kj::none; }
  kj::PromiseFulfillerPair<void> streaming = kj::newPromiseAndFulfiller<void>();

private:
  struct Stream {
    unsigned int status;
    kj::String text;
    kj::HttpHeaders headers;
    kj::Maybe<uint64_t> length;
    kj::Own<kj::PromiseFulfiller<kj::Own<kj::AsyncOutputStream>>> writer;
    kj::Array<kj::byte> prefix;
  };

  kj::Own<kj::AsyncOutputStream> startStream(unsigned int status, kj::StringPtr text,
      const kj::HttpHeaders& fields, kj::Maybe<uint64_t> length, kj::Array<kj::byte> prefix = nullptr) {
    auto writer = kj::newPromiseAndFulfiller<kj::Own<kj::AsyncOutputStream>>();
    stream = Stream{status, kj::str(text), fields.clone(), length, kj::mv(writer.fulfiller), kj::mv(prefix)};
    streaming.fulfiller->fulfill();
    return kj::newPromisedStream(kj::mv(writer.promise));
  }

  class Writer final: public kj::AsyncOutputStream {
  public:
    explicit Writer(Exchange& exchange): exchange(exchange) {}
    kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
      consume(data);
      if (exchange.resumed.get()) return exchange.resumed->write(data);
      return kj::READY_NOW;
    }
    kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
      for (auto piece : pieces) consume(piece);
      if (exchange.resumed.get()) return exchange.resumed->write(pieces);
      return kj::READY_NOW;
    }
    kj::Promise<void> whenWriteDisconnected() override {
      if (exchange.resumed.get()) return exchange.resumed->whenWriteDisconnected();
      return kj::NEVER_DONE;
    }
    void abortWrite(kj::Exception&& failure) override {
      if (exchange.resumed.get()) exchange.resumed->abortWrite(kj::mv(failure));
      else exchange.aborted = kj::mv(failure);
    }
  private:
    void consume(kj::ArrayPtr<const kj::byte> data) {
      KJ_REQUIRE(data.size() <= exchange.remaining, "longer than declared object response");
      exchange.remaining -= data.size();
      if (exchange.cursor && data.size()) {
        std::memcpy(exchange.cursor, data.begin(), data.size());
        exchange.cursor += data.size();
      }
    }
    Exchange& exchange;
  };

  kj::Own<kj::HttpService> service;
  kj::String url;
  kj::HttpHeaders headers;
  kj::NullStream empty;
  v1::rpc::ShortHttpReply::Builder reply;
  kj::byte* cursor = nullptr;
  size_t remaining = 0;
  kj::Maybe<kj::Exception> aborted;
  bool started = false;
  bool deferred = false;
  kj::HttpService::Response* consumer = nullptr;
  kj::Maybe<Stream> stream;
  kj::Own<kj::AsyncOutputStream> resumed;
};

// A single-use claim on an existing response, never a second dispatch.
// Destroying the capability before use cancels the blocked original request.
class Continuation final: public kj::HttpService {
public:
  Continuation(kj::Own<Exchange> exchange, kj::Promise<void> backend)
      : exchange(kj::mv(exchange)), backend(kj::mv(backend)) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    KJ_REQUIRE(exchange.get() != nullptr, "object response already consumed");
    auto state = kj::mv(exchange);
    auto work = kj::mv(backend);
    co_await state->claim(response);
    co_await work;
    state->checkComplete();
  }
private:
  kj::Own<Exchange> exchange;
  kj::Promise<void> backend;  // Cancel before destroying the service and its inputs.
};

class Value final: public kj::HttpService {
public:
  Value(v1::rpc::ShortHttpValue::Reader value, const kj::HttpHeaderTable& table)
      : value(value), table(table) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    KJ_REQUIRE(!used, "object response already consumed");
    used = true;
    auto headers = readHeaders(table, value.getHeaders());
    auto text = value.getStatusText();
    auto status = value.getStatus();
    auto body = value.getBody();
    KJ_REQUIRE(status >= 200 && status <= 599 && kj::HttpHeaders::isValidHeaderValue(text) &&
        fits(text, headers) && body.size() <= BODY_LIMIT &&
        ((status != 204 && status != 304) || body.size() == 0), "invalid short object response");
    auto out = response.send(status, text, headers, body.size());
    if (body.size() != 0) co_await out->write(body);
  }
private:
  v1::rpc::ShortHttpValue::Reader value;
  const kj::HttpHeaderTable& table;
  bool used = false;
};

}  // namespace detail

// The owner validates the headers before opening the dispatch gate. Exchange
// takes its own copy so a stream may outlive the original request message.
inline kj::Promise<void> serve(kj::StringPtr url, const kj::HttpHeaders& headers,
    v1::rpc::ShortHttpReply::Builder reply, kj::Own<kj::HttpService> service,
    const kj::HttpHeaderTable& table, capnp::HttpOverCapnpFactory& factory, kj::Promise<void> cutoff) {
  auto exchange = kj::heap<detail::Exchange>(kj::mv(service), url, headers, reply);
  auto backend = exchange->start().fork();
  auto fallback = kj::mv(cutoff).exclusiveJoin(kj::mv(exchange->streaming.promise));
  auto done = co_await backend.addBranch().then([] { return true; })
      .exclusiveJoin(fallback.then([] { return false; }));
  if (!done || exchange->hasStream()) {
    exchange->defer(table);
    reply.setStream(factory.kjToCapnp(kj::heap<detail::Continuation>(kj::mv(exchange), backend.addBranch())));
  } else {
    exchange->checkComplete();
  }
}

inline kj::Promise<void> serve(v1::rpc::ShortHttpRequest::Reader request,
    v1::rpc::ShortHttpReply::Builder reply, kj::Own<kj::HttpService> service,
    const kj::HttpHeaderTable& table, capnp::HttpOverCapnpFactory& factory, kj::Promise<void> cutoff) {
  auto headers = KJ_REQUIRE_NONNULL(decodeRequest(request, table), "invalid short object request");
  co_await serve(request.getUrl(), headers, reply, kj::mv(service), table, factory, kj::mv(cutoff));
}

// The value borrows its RPC reply through the downstream write.
inline kj::Own<kj::HttpService> replay(v1::rpc::ShortHttpReply::Reader reply,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& table) {
  if (reply.isStream()) {
    KJ_REQUIRE(reply.hasStream(), "missing object response stream");
    return factory.capnpToKj(reply.getStream());
  }
  KJ_REQUIRE(reply.isValue() && reply.hasValue() &&
      reply.getValue().totalSize().wordCount <= (METADATA_LIMIT + BODY_LIMIT) / sizeof(capnp::word),
      "invalid short object response");
  return kj::heap<detail::Value>(reply.getValue(), table);
}

}  // namespace coworkerd::short_http
