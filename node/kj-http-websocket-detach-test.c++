#include <kj/async-io.h>
#if defined(__linux__)
#include <kj/async-unix.h>
#endif
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <string>

namespace {
enum class Mode { DETACH, KEEP_ALIVE, REJECT, NO_KEY, BAD_VERSION, ORIGINAL, BORROWED,
                  COMPRESSION, ERROR_HANDLER, BODY, PARTIAL, STALL, DROP_SOCKET, DROP_REQUEST };

enum class ReadMode { WRAPPER, DIRECT, HEADER_EOF, BODY_EOF, DECLINE };

struct State {
  explicit State(Mode mode): mode(mode) {}
  Mode mode;
  unsigned requests = 0;
  unsigned returned = 0;
  unsigned servicesReleased = 0;
  unsigned streamsReleased = 0;
  size_t initial = 0;
  size_t refill = 0;
  ReadMode readMode = ReadMode::WRAPPER;
  unsigned waits = 0;
  uint64_t parkAt = 0;
  bool spurious = true;
  kj::Maybe<kj::PromiseFulfiller<void>&> onWait;
  bool writeFailed = false;
  std::string written;
  kj::Own<kj::WebSocket> socket;
  kj::Maybe<kj::Promise<kj::Own<kj::WebSocket>>> abandoned;
  kj::PromiseFulfillerPair<void> stalled = kj::newPromiseAndFulfiller<void>();
};

// Force a particular HTTP over-read on a real TCP stream. A short or stalled
// write must not publish the socket, even if the client received part of 101.
class Stream final: public kj::AsyncIoStream {
public:
  Stream(State& state, kj::Own<kj::AsyncIoStream> inner): state(state), inner(kj::mv(inner)) {}
  ~Stream() noexcept(false) { ++state.streamsReleased; }

  kj::Promise<size_t> tryRead(void* p, size_t low, size_t high) override {
    if (state.initial != 0) {
      KJ_REQUIRE(high >= state.initial);
      low = high = state.initial;
      state.initial = 0;
    } else {
      state.refill = high;
    }
    return inner->tryRead(p, low, high);
  }

  kj::Maybe<ReadOrWait> tryReadOrWait(kj::ArrayPtr<kj::byte> buffer) override {
    if (state.readMode == ReadMode::WRAPPER) return kj::none;
    KJ_REQUIRE(buffer.size() > 0 && buffer.size() <= 256);
    if (state.spurious) {
      state.spurious = false;
      return ReadOrWait(kj::Promise<void>(kj::READY_NOW));
    }
    auto step = KJ_REQUIRE_NONNULL(inner->tryReadOrWait(buffer));
    if (step.is<kj::Promise<void>>()) {
      ++state.waits;
      KJ_IF_SOME(f, state.onWait) {
        if (state.socket->receivedByteCount() >= state.parkAt) {
          f.fulfill();
          state.onWait = kj::none;
        }
      }
    }
    return kj::mv(step);
  }

  kj::Maybe<ReadOrWait> tryReadOrPark(kj::ArrayPtr<kj::byte> buffer, kj::ReadReadyEvent& event) override {
    if (state.readMode == ReadMode::DIRECT) return inner->tryReadOrPark(buffer, event);
    return tryReadOrWait(buffer);
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
    if (state.mode == Mode::PARTIAL || state.mode == Mode::STALL || state.mode == Mode::DROP_REQUEST) {
      KJ_REQUIRE(bytes.size() > 17);
      co_await inner->write(bytes.first(17));
      state.written.append(reinterpret_cast<const char*>(bytes.begin()), 17);
      if (state.mode != Mode::PARTIAL) {
        state.stalled.fulfiller->fulfill();
        co_await kj::Promise<void>(kj::NEVER_DONE);
      }
      kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "injected partial write"));
    }
    co_await inner->write(bytes);
    state.written.append(reinterpret_cast<const char*>(bytes.begin()), bytes.size());
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    for (auto piece: pieces) co_await write(piece);
  }
  kj::Promise<void> whenWriteDisconnected() override { return inner->whenWriteDisconnected(); }
  kj::Promise<void> whenPeerClosedWrite() override { return inner->whenPeerClosedWrite(); }
  void shutdownWrite() override { inner->shutdownWrite(); }

private:
  State& state;
  kj::Own<kj::AsyncIoStream> inner;
};

class Service final: public kj::HttpService {
public:
  explicit Service(State& state): state(state) {}
  ~Service() noexcept(false) { ++state.servicesReleased; }

  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    ++state.requests;
    KJ_DEFER(++state.returned);
    kj::HttpHeaderTable table;
    kj::HttpHeaders reply(table);
    if (url == "/first") {
      auto writer = response.send(204, "No Content", reply, uint64_t(0));
      co_return;
    }
    if (state.mode == Mode::REJECT || state.mode == Mode::BODY) {
      if (state.mode == Mode::BODY) {
        KJ_REQUIRE(response.tryDetachWebSocket(reply) == kj::none);
        auto data = co_await body.readAllText();
        KJ_REQUIRE(data == "abc");
      }
      reply.setPtr(kj::HttpHeaderId::CONNECTION, "close");
      auto writer = response.send(403, "Forbidden", reply, uint64_t(0));
      co_return;
    }
    if (state.mode == Mode::ORIGINAL || state.mode == Mode::BORROWED ||
        state.mode == Mode::COMPRESSION || state.mode == Mode::ERROR_HANDLER) {
      if (state.mode != Mode::ORIGINAL) {
        KJ_REQUIRE(response.tryDetachWebSocket(reply) == kj::none);
      }
      auto borrowed = response.acceptWebSocket(reply);
      co_await borrowed->send("OK"_kj);
      co_return;
    }
    reply.addPtrPtr("X-Worker", "test");
    auto handoff = KJ_REQUIRE_NONNULL(response.tryDetachWebSocket(reply));
    if (state.mode == Mode::DROP_REQUEST) {
      state.abandoned = kj::mv(handoff);
      co_await state.stalled.promise;
      co_return;
    }
    try {
      state.socket = co_await handoff;
    } catch (const kj::Exception&) {
      state.writeFailed = true;
      throw;
    }
    KJ_REQUIRE(state.written.ends_with("\r\n\r\n"));
    if (state.mode == Mode::DROP_SOCKET) {
      state.socket = nullptr;
      co_await kj::evalLater([] {});
      KJ_REQUIRE(state.streamsReleased == 0);
    } else {
      co_await state.socket->send("OK"_kj);
    }
    // The service can still refer to the HTTP inputs until request() returns.
    KJ_REQUIRE(url == "/socket");
    KJ_REQUIRE(headers.get(kj::HttpHeaderId::HOST).orDefault(nullptr) == "localhost");
  }
private:
  State& state;
};

struct Wake final: kj::ReadReadyEvent {
  unsigned count = 0;
  kj::Own<kj::PromiseFulfiller<void>> next;
  void readable() override {
    ++count;
    if (next.get()) {
      auto signal = kj::mv(next);
      signal->fulfill();
    }
  }
};

void testQueuedReadCancellation(kj::WaitScope& wait) {
  Wake wake;
  {
    kj::ReadReadyEvent::Slot slot;
    KJ_REQUIRE(slot.trySubscribe(wake));
    slot.notify();
    wake.cancel();
    KJ_REQUIRE(!slot.waiting());
    KJ_REQUIRE(slot.trySubscribe(wake));
    slot.notify();
    // Dropping the source must withdraw an already queued callback too.
  }
  wait.poll();
  KJ_REQUIRE(wake.count == 0);
  kj::ReadReadyEvent::Slot live;
  KJ_REQUIRE(live.trySubscribe(wake));
  live.notify();
  live.notify();
  wait.poll();
  KJ_REQUIRE(wake.count == 1 && !live.waiting());
}

void test(kj::AsyncIoContext& io, Mode mode, size_t split = 0, unsigned buffered = 0,
    ReadMode readMode = ReadMode::WRAPPER) {
  State state(mode);
  state.readMode = readMode;
  auto& wait = io.waitScope;
  auto& network = io.provider->getNetwork();
  auto listener = network.parseAddress("127.0.0.1", 0).wait(wait)->listen();
  auto address = network.parseAddress("127.0.0.1", listener->getPort()).wait(wait);
  auto client = address->connect().wait(wait);
  auto stream = kj::heap<Stream>(state, listener->accept().wait(wait));
  std::string input;
  if (mode == Mode::KEEP_ALIVE) input += "GET /first HTTP/1.1\r\nHost: localhost\r\n\r\n";
  input += "GET /socket HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n";
  if (mode != Mode::NO_KEY) input += "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
  if (mode == Mode::BODY) input += "Content-Length: 3\r\n";
  input += mode == Mode::BAD_VERSION
      ? "Sec-WebSocket-Version: 12\r\n\r\n" : "Sec-WebSocket-Version: 13\r\n\r\n";
  if (mode == Mode::BODY) input += "abc";
  const std::string hi("\x81\x82\x01\x02\x03\x04\x69\x6b", 8);
  for (unsigned i = 0; i < buffered; ++i) input += hi;
  input += hi.substr(0, split);
  state.initial = input.size();
  client->write(kj::arrayPtr(input.data(), input.size()).asBytes()).wait(wait);

  {
    kj::HttpHeaderTable table;
    kj::WebSocketErrorHandler handler;
    kj::HttpServerSettings settings;
    settings.cancelHttpOnClientDisconnect = true;
    settings.pipelineTimeout = 10 * kj::MILLISECONDS;
    if (mode == Mode::ERROR_HANDLER) settings.webSocketErrorHandler = handler;
    if (mode == Mode::COMPRESSION) {
      settings.webSocketCompressionMode = kj::HttpServerSettings::MANUAL_COMPRESSION;
    }
    kj::HttpServer server(io.provider->getTimer(), table,
        [&](kj::AsyncIoStream&) -> kj::Own<kj::HttpService> { return kj::heap<Service>(state); }, settings);
    if (mode == Mode::BORROWED) {
      KJ_REQUIRE(!server.listenHttpCleanDrain(*stream).wait(wait));
      KJ_REQUIRE(state.streamsReleased == 0);
      stream = nullptr;
    } else {
      auto listening = server.listenHttp(kj::mv(stream));
      if (mode == Mode::STALL) {
        state.stalled.promise.wait(wait);
        KJ_REQUIRE(!listening.poll(wait) && state.socket.get() == nullptr);
        KJ_REQUIRE(!server.drain().poll(wait));
        // Cancel while only part of the 101 has been written.
      } else {
        try {
          listening.wait(wait);
        } catch (const kj::Exception& ex) {
          if (mode != Mode::PARTIAL || ex.getType() != kj::Exception::Type::DISCONNECTED) throw;
        }
        server.drain().wait(wait);
        KJ_REQUIRE(state.servicesReleased == 1);
      }
    }
  }
  KJ_REQUIRE(state.servicesReleased == 1 && state.returned == state.requests);
  KJ_REQUIRE(state.requests == (mode == Mode::KEEP_ALIVE ? 2u : 1u));
  const bool detached = mode == Mode::DETACH || mode == Mode::KEEP_ALIVE;
  KJ_REQUIRE((state.socket.get() != nullptr) == detached);
  KJ_REQUIRE(state.streamsReleased == (detached ? 0u : 1u));
  auto verify = [&](const std::string& expected) {
    std::string data(expected.size(), '\0');
    client->read(kj::arrayPtr(data.data(), data.size()).asBytes()).wait(wait);
    KJ_REQUIRE(data == expected);
  };
  verify(state.written);
  if (mode == Mode::PARTIAL || mode == Mode::STALL || mode == Mode::DROP_REQUEST) {
    KJ_REQUIRE(state.written.starts_with("HTTP/1.1 101 ") && state.written.size() == 17);
    if (mode == Mode::PARTIAL) {
      KJ_REQUIRE(state.writeFailed);
    }
    KJ_IF_SOME(abandoned, state.abandoned) {
      KJ_REQUIRE(kj::runCatchingExceptions([&] { abandoned.wait(wait); }) != kj::none);
    }
  } else if (mode == Mode::NO_KEY || mode == Mode::BAD_VERSION) {
    KJ_REQUIRE(state.written.starts_with("HTTP/1.1 400 "));
  } else if (mode == Mode::REJECT || mode == Mode::BODY) {
    KJ_REQUIRE(state.written.starts_with("HTTP/1.1 403 "));
  } else {
    if (mode == Mode::KEEP_ALIVE) {
      KJ_REQUIRE(state.written.starts_with("HTTP/1.1 204 "));
    }
    KJ_REQUIRE(state.written.find("HTTP/1.1 101 ") != std::string::npos);
    KJ_REQUIRE(state.written.find("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != std::string::npos);
    if (mode != Mode::DROP_SOCKET) {
      KJ_REQUIRE(state.written.ends_with("\r\n\r\n\x81\x02OK"));
    }
  }
  if (detached) {
    KJ_REQUIRE(state.written.find("X-Worker: test") != std::string::npos);
    size_t largest = 0;
    bool decline = false;
    KJ_REQUIRE(state.socket->setReceiveAllocator([&](size_t size) -> kj::Maybe<kj::Array<kj::byte>> {
      largest = kj::max(largest, size);
      if (decline) return kj::none;
      return kj::heapArray<kj::byte>(size);
    }));
    auto rest = hi.substr(split) + hi;
    client->write(kj::arrayPtr(rest.data(), rest.size()).asBytes()).wait(wait);
    for (unsigned i = 0; i < buffered + 2; ++i) {
      auto msg = state.socket->receive().wait(wait);
      KJ_REQUIRE(msg.get<kj::String>() == "hi");
    }
    if (readMode == ReadMode::WRAPPER) {
      KJ_REQUIRE(state.refill <= 256 && state.refill > 0);
    } else {
      KJ_REQUIRE(state.refill == 0 && !state.spurious);
      // Drop an idle receive, then re-arm. An edge for the next write must reach the new reader.
      auto canceled = state.socket->receive();
      KJ_REQUIRE(!canceled.poll(wait) && state.waits > 0);
    }
    // Verify the normal receive budget still sees the entire 512-byte masked binary
    // payload. The staging buffer bounds a read, not the message.
    std::string frame("\x82\xfe\x02\x00\x01\x02\x03\x04", 8);
    for (unsigned i = 0; i < 512; ++i) frame += char(i ^ (1 + i % 4));
    client->write(kj::arrayPtr(frame.data(), frame.size()).asBytes()).wait(wait);
    auto message = state.socket->receive().wait(wait);
    auto& bytes = message.get<kj::Array<kj::byte>>();
    KJ_REQUIRE(largest == 512 && bytes.size() == 512);
    for (unsigned i = 0; i < 512; ++i) {
      KJ_REQUIRE(bytes[i] == kj::byte(i));
    }
    state.socket->send("done"_kj).wait(wait);
    verify("\x81\x04" "done");
    if (readMode != ReadMode::WRAPPER) {
      auto write = [&](const std::string& bytes) {
        client->write(kj::arrayPtr(bytes.data(), bytes.size()).asBytes()).wait(wait);
      };
#if KJ_USE_EPOLL
      if (readMode == ReadMode::DIRECT) {
        Wake wake;
        auto park = [&] {
          auto parked = state.socket->receiveOrPark(512, wake);
          KJ_REQUIRE(parked.poll(wait));
          KJ_REQUIRE(parked.wait(wait) == nullptr);
        };
        auto resume = [&](const std::string& data) {
          auto signal = kj::newPromiseAndFulfiller<void>();
          wake.next = kj::mv(signal.fulfiller);
          write(data);
          io.provider->getTimer().timeoutAfter(kj::SECONDS, kj::mv(signal.promise)).wait(wait);
        };
        park();
        wake.cancel();
        park();
        // Ping is handled internally, with no application message, then parks again.
        resume(std::string("\x89\x81\x01\x02\x03\x04\x71", 7));
        park();
        verify("\x8a\x01p");
        // A busy consumer still receives control frames at the front of
        // the stream. The next data header and all following frames stay put.
        kj::WebSocket::ReadGate gate;
        gate.hold();
        auto ping = std::string("\x89\x81\x01\x02\x03\x04\x71", 7);
        resume(ping + hi + ping);
        auto paused = state.socket->receiveOrPark(512, wake, &gate);
        KJ_REQUIRE(paused.wait(wait) == nullptr);
        verify("\x8a\x01p");
        auto resumed = kj::newPromiseAndFulfiller<void>();
        wake.next = kj::mv(resumed.fulfiller);
        KJ_REQUIRE(!resumed.promise.poll(wait));
        gate.release();
        io.provider->getTimer().timeoutAfter(kj::SECONDS, kj::mv(resumed.promise)).wait(wait);
        auto held = state.socket->receiveOrPark(512, wake, &gate).wait(wait);
        KJ_REQUIRE(held.get<kj::String>() == "hi");
        park();
        verify("\x8a\x01p");
        // Cancel even a queued wake without consuming the held frame.
        gate.hold();
        resume(hi);
        KJ_REQUIRE(state.socket->receiveOrPark(512, wake, &gate).wait(wait) == nullptr);
        auto before = wake.count;
        gate.release();
        wake.cancel();
        auto again = state.socket->receiveOrPark(512, wake, &gate).wait(wait);
        KJ_REQUIRE(again.get<kj::String>() == "hi" && wake.count == before);
        park();
        // Preserve a partial mask across EAGAIN and coalesced input across receives.
        resume(hi.substr(0, 4));
        park();
        resume(hi.substr(4) + std::string("\x81\x80\x01\x02\x03\x04", 6));
        auto text = state.socket->receiveOrPark(512, wake).wait(wait);
        KJ_REQUIRE(text.get<kj::String>() == "hi");
        auto empty = state.socket->receiveOrPark(512, wake).wait(wait);
        KJ_REQUIRE(empty.get<kj::String>().size() == 0);
      }
#endif
      auto start = state.socket->receivedByteCount();
      auto pending = state.socket->receive();
      KJ_REQUIRE(!pending.poll(wait));
      if (readMode == ReadMode::DIRECT) {
        // Fragmented text, interleaved ping and a coalesced close. Force a real EAGAIN in the
        // mask bytes of the first fragment and again after consuming the control frame.
        auto writeThenPark = [&](const std::string& bytes) {
          auto parked = kj::newPromiseAndFulfiller<void>();
          state.parkAt = state.socket->receivedByteCount() + bytes.size();
          state.onWait = *parked.fulfiller;
          write(bytes);
          parked.promise.wait(wait);
        };
        std::string frames("\x01\x81\x01\x02\x03\x04\x69" "\x89\x81\x01\x02\x03\x04\x71", 14);
        writeThenPark(frames.substr(0, 4));
        KJ_REQUIRE(state.socket->receivedByteCount() == start + 4);
        writeThenPark(frames.substr(4));
        verify("\x8a\x01p");
        KJ_REQUIRE(!pending.poll(wait));
        write(std::string("\x80\x81\x01\x02\x03\x04\x68" "\x88\x82\x01\x02\x03\x04\x02\xea", 15));
        auto text = pending.wait(wait);
        KJ_REQUIRE(text.get<kj::String>() == "hi");
        auto close = state.socket->receive().wait(wait);
        KJ_REQUIRE(close.get<kj::WebSocket::Close>().code == 1000);
        KJ_REQUIRE(state.socket->receivedByteCount() == start + 29);
      } else {
        decline = readMode == ReadMode::DECLINE;
        write(decline ? hi : hi.substr(0, readMode == ReadMode::BODY_EOF ? 7 : 3));
        client->shutdownWrite();
        auto error = KJ_REQUIRE_NONNULL(kj::runCatchingExceptions([&] { pending.wait(wait); }));
        if (decline) {
          KJ_REQUIRE(error.getType() == kj::Exception::Type::OVERLOADED);
        } else {
          KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
          KJ_REQUIRE(error.getDescription().contains(
              readMode == ReadMode::BODY_EOF ? "EOF in message" : "EOF in frame header"));
        }
      }
    }
    state.socket = nullptr;
    KJ_REQUIRE(state.streamsReleased == 1);
  }
  kj::byte last;
  KJ_REQUIRE(client->tryRead(&last, 1, 1).wait(wait) == 0);
}
#if defined(__linux__)
// The last HTTP listener may disappear long before the stream. Use real
// descriptors so a lost edge cannot be hidden by the in-memory pipe.
void testDisconnectSubscribers(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  {
    auto pipe = io.provider->newTwoWayPipe();
    // Dispatch the edge *before* the first subscriber exists.
    pipe.ends[1] = nullptr;
    kj::byte byte;
    KJ_REQUIRE(pipe.ends[0]->tryRead(&byte, 1, 1).wait(wait) == 0);
    timer.afterDelay(kj::MILLISECONDS).wait(wait);
    timer.timeoutAfter(kj::SECONDS, pipe.ends[0]->whenWriteDisconnected()).wait(wait);
  }
  {
    auto pipe = io.provider->newTwoWayPipe();
    auto first = pipe.ends[0]->whenWriteDisconnected();
    auto second = pipe.ends[0]->whenWriteDisconnected();
    pipe.ends[0] = nullptr;
    for (auto* waiter: {&first, &second}) {
      auto error = kj::runCatchingExceptions([&] {
        timer.timeoutAfter(kj::SECONDS, kj::mv(*waiter)).wait(wait);
      });
      KJ_REQUIRE(KJ_REQUIRE_NONNULL(error).getType() == kj::Exception::Type::FAILED);
    }
  }
  for (bool gap: {false, true}) {
    auto pipe = io.provider->newTwoWayPipe();
    auto& stream = *pipe.ends[0];
    auto first = stream.whenWriteDisconnected();
    auto canceled = stream.whenWriteDisconnected();
    KJ_REQUIRE(!first.poll(wait) && !canceled.poll(wait));
    canceled = nullptr;
    if (gap) first = nullptr;
    pipe.ends[1]->shutdownWrite();
    kj::byte byte;
    KJ_REQUIRE(stream.tryRead(&byte, 1, 1).wait(wait) == 0);
    // A read half-close still permits a reply.
    auto again = stream.whenWriteDisconnected();
    KJ_REQUIRE(!again.poll(wait));
    if (gap) again = nullptr;
    auto ended = stream.tryRead(&byte, 1, 1);
    pipe.ends[1] = nullptr;
    KJ_REQUIRE(ended.wait(wait) == 0);
    if (gap) {
      // Force an event loop turn with no registered write subscriber.
      timer.afterDelay(kj::MILLISECONDS).wait(wait);
    } else {
      first.wait(wait);
      again.wait(wait);
    }
    timer.timeoutAfter(kj::SECONDS, stream.whenWriteDisconnected()).wait(wait);
  }
}
#endif

}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  testQueuedReadCancellation(io.waitScope);
#if defined(__linux__)
  testDisconnectSubscribers(io);
#endif
  for (size_t n = 0; n <= 8; ++n) test(io, Mode::DETACH, n);
  test(io, Mode::KEEP_ALIVE, 3, 48);
#ifndef _WIN32
  test(io, Mode::KEEP_ALIVE, 3, 48, ReadMode::DIRECT);
  for (auto mode: {ReadMode::DIRECT, ReadMode::HEADER_EOF, ReadMode::BODY_EOF, ReadMode::DECLINE}) {
    test(io, Mode::DETACH, 0, 0, mode);
  }
#endif
  for (auto mode: {Mode::REJECT, Mode::NO_KEY, Mode::BAD_VERSION, Mode::ORIGINAL, Mode::BORROWED,
                   Mode::COMPRESSION, Mode::ERROR_HANDLER, Mode::BODY, Mode::PARTIAL, Mode::STALL,
                   Mode::DROP_SOCKET, Mode::DROP_REQUEST}) test(io, mode);
}
