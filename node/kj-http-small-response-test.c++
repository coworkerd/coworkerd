#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/debug.h>

#include <string>
#include <vector>

namespace {

enum class Mode {
  FULL, BOUNDARY, LARGE, EMPTY, HEAD, NO_CONTENT, RESET, NOT_MODIFIED,
  SPLIT, VECTOR, CHUNKED, LATE, BACKPRESSURE, CANCEL, FAIL
};

struct Trace {
  Mode mode;
  std::string body;
  unsigned requests = 0;
  unsigned completed = 0;
  bool failed = false;
  bool canceled = false;
  std::vector<std::vector<size_t>> writes;
  std::string wire;
  kj::PromiseFulfillerPair<void> started = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> resume = kj::newPromiseAndFulfiller<void>();
};

using Bytes = kj::ArrayPtr<const kj::byte>;

class Stream final: public kj::AsyncIoStream {
public:
  Stream(kj::AsyncIoStream& input, Trace& trace): input(input), trace(trace) {}

  kj::Promise<size_t> tryRead(void* data, size_t min, size_t max) override {
    return input.tryRead(data, min, max);
  }
  kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
  void shutdownWrite() override {}

  kj::Promise<void> write(Bytes bytes) override {
    trace.writes.push_back({bytes.size()});
    append(bytes);
    if (trace.writes.size() == 1 && trace.mode == Mode::LATE) trace.started.fulfiller->fulfill();
    return kj::READY_NOW;
  }

  kj::Promise<void> write(kj::ArrayPtr<const Bytes> pieces) override {
    auto& sizes = trace.writes.emplace_back();
    for (auto piece: pieces) sizes.push_back(piece.size());
    if (trace.writes.size() == 1) {
      if (trace.mode == Mode::FAIL) {
        append(pieces[0].first(5));
        kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "injected partial write"));
      }
      if (trace.mode == Mode::CANCEL || trace.mode == Mode::BACKPRESSURE) {
        trace.started.fulfiller->fulfill();
        bool finished = false;
        KJ_DEFER(trace.canceled = !finished);
        co_await trace.resume.promise;
        finished = true;
      }
    }
    // Read the borrowed buffers only after the blocked write resumes.
    for (auto piece: pieces) append(piece);
  }

private:
  kj::AsyncIoStream& input;
  Trace& trace;

  void append(Bytes bytes) {
    trace.wire.append(reinterpret_cast<const char*>(bytes.begin()), bytes.size());
  }
};

class Service final: public kj::HttpService {
public:
  Service(kj::HttpHeaderTable& table, Trace& trace): table(table), trace(trace) {}

  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr url, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    ++trace.requests;
    kj::HttpHeaders headers(table);
    if (url == "/next") {
      auto out = response.send(200, "OK", headers, uint64_t(4));
      co_await out->write("next"_kj.asBytes());
      ++trace.completed;
      co_return;
    }
    const auto mode = trace.mode;
    unsigned status = mode == Mode::NO_CONTENT ? 204 : mode == Mode::RESET ? 205 :
        mode == Mode::NOT_MODIFIED ? 304 : 200;
    kj::Maybe<uint64_t> length = trace.body.size();
    if (mode == Mode::CHUNKED) length = kj::none;
    auto out = response.send(status, "First", headers, length);
    if (mode == Mode::LATE) co_await trace.started.promise;
    auto bytes = kj::arrayPtr(trace.body.data(), trace.body.size()).asBytes();
    if (mode == Mode::SPLIT) {
      co_await out->write(bytes.first(1));
      co_await out->write(bytes.slice(1));
    } else if (mode == Mode::VECTOR) {
      Bytes pieces[] = {bytes.first(1), bytes.slice(1)};
      co_await out->write(kj::arrayPtr(pieces, 2));
    } else if (status == 200 && bytes.size() != 0) {
      try {
        co_await out->write(bytes);
      } catch (const kj::Exception& e) {
        if (mode != Mode::FAIL || e.getType() != kj::Exception::Type::DISCONNECTED) throw;
        trace.failed = true;
        co_return;
      }
    }
    ++trace.completed;
  }

private:
  kj::HttpHeaderTable& table;
  Trace& trace;
};

void check(kj::AsyncIoContext& io, Mode mode) {
  auto& wait = io.waitScope;
  size_t size = mode == Mode::BOUNDARY ? 1024 : mode == Mode::LARGE ? 1025 :
      mode == Mode::EMPTY ? 0 : 2;
  Trace trace{mode, std::string(size, 'x')};
  auto pipe = io.provider->newTwoWayPipe();
  Stream stream(*pipe.ends[0], trace);
  kj::HttpHeaderTable table;
  Service service(table, trace);
  kj::HttpServer server(io.provider->getTimer(), table, service);
  auto request = kj::str(mode == Mode::HEAD ? "HEAD" : "GET",
      " / HTTP/1.1\r\nHost: localhost\r\n\r\n"
      "GET /next HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  pipe.ends[1]->write(request.asBytes()).wait(wait);
  pipe.ends[1]->shutdownWrite();
  auto running = server.listenHttpCleanDrain(stream).eagerlyEvaluate(nullptr);
  if (mode == Mode::CANCEL || mode == Mode::BACKPRESSURE) {
    trace.started.promise.wait(wait);
    KJ_REQUIRE(trace.requests == 1 && trace.completed == 0 && trace.wire.empty());
    if (mode == Mode::CANCEL) {
      running = nullptr;
      wait.poll();
      KJ_REQUIRE(trace.canceled && trace.requests == 1 && trace.completed == 0 && trace.wire.empty());
      return;
    }
    trace.resume.fulfiller->fulfill();
  }
  KJ_REQUIRE(!running.wait(wait));
  if (mode == Mode::FAIL) {
    KJ_REQUIRE(trace.failed && trace.wire == "HTTP/" && trace.writes.size() == 1);
    KJ_REQUIRE(trace.requests == 1 && trace.completed == 0);
    return;
  }
  KJ_REQUIRE(trace.requests == 2 && trace.completed == 2 && !trace.canceled);
  const auto end = trace.wire.find("\r\n\r\n");
  const auto next = trace.wire.find("HTTP/1.1 200 OK");
  KJ_REQUIRE(end != std::string::npos && next != std::string::npos && next >= end + 4);
  const auto first = trace.wire.substr(end + 4, next - end - 4);
  if (mode == Mode::CHUNKED) {
    KJ_REQUIRE(first == "2\r\nxx\r\n0\r\n\r\n");
  } else if (mode == Mode::HEAD || mode == Mode::NO_CONTENT ||
             mode == Mode::RESET || mode == Mode::NOT_MODIFIED) {
    KJ_REQUIRE(first.empty());
  } else {
    KJ_REQUIRE(first == trace.body);
  }
  KJ_REQUIRE(trace.wire.ends_with("\r\n\r\nnext"));
  KJ_REQUIRE(trace.writes.back().size() == 2 && trace.writes.back()[1] == 4);
  const auto& initial = trace.writes.front();
  KJ_REQUIRE(initial[0] == end + 4);
  if (mode == Mode::FULL || mode == Mode::BOUNDARY || mode == Mode::BACKPRESSURE) {
    KJ_REQUIRE(initial.size() == 2 && initial[1] == size && trace.writes.size() == 2);
  } else {
    KJ_REQUIRE(initial.size() == 1);
  }
}

}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  for (auto mode: {Mode::FULL, Mode::BOUNDARY, Mode::LARGE, Mode::EMPTY, Mode::HEAD,
      Mode::NO_CONTENT, Mode::RESET, Mode::NOT_MODIFIED, Mode::SPLIT, Mode::VECTOR,
      Mode::CHUNKED, Mode::LATE, Mode::BACKPRESSURE, Mode::CANCEL, Mode::FAIL}) {
    check(io, mode);
  }
}
