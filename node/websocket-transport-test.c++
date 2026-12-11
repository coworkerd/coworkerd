#include "websocket-transport.h"

#include <kj/async-io.h>
#include <kj/debug.h>
#include <string>
#include <vector>

namespace {
using namespace coworkerd;

// Retains only borrowed buffers, as a real asynchronous socket may. The writer
// must retain its owned frame/reason until the corresponding operation settles.
class GatedSocket final: public kj::WebSocket {
public:
  kj::Promise<void> send(kj::ArrayPtr<const kj::byte> bytes) override {
    return record("binary", bytes.asChars());
  }
  kj::Promise<void> send(kj::ArrayPtr<const char> text) override { return record("text", text); }
  kj::Promise<void> close(uint16_t code, kj::StringPtr reason) override {
    codes.push_back(code); return record("close", reason);
  }
  kj::Promise<Message> receive(size_t) override { return kj::NEVER_DONE; }
  void disconnect() override {}
  void abort() override {}
  kj::Promise<void> whenAborted() override { return kj::NEVER_DONE; }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext) override { return kj::none; }
  uint64_t sentByteCount() override { return 0; }
  uint64_t receivedByteCount() override { return 0; }
  void release() { auto next = kj::mv(gate); next->fulfill(); }
  void reject() { auto next = kj::mv(gate); next->reject(KJ_EXCEPTION(DISCONNECTED, "fixture write failed")); }
  std::vector<std::string> started, finished;
  std::vector<uint16_t> codes;
private:
  kj::Promise<void> record(const char* kind, kj::ArrayPtr<const char> borrowed) {
    KJ_REQUIRE(gate.get() == nullptr, "overlapping writes on one socket");
    started.emplace_back(kind);
    auto pair = kj::newPromiseAndFulfiller<void>();
    gate = kj::mv(pair.fulfiller);
    return pair.promise.then([this, borrowed] { finished.emplace_back(borrowed.begin(), borrowed.size()); });
  }
  kj::Own<kj::PromiseFulfiller<void>> gate;
};

void writer(kj::WaitScope& wait) {
  GatedSocket socket;
  WebSocketWriter writer;
  auto text = writer.send(socket, kj::str("first"));
  auto binary = kj::heapArray<kj::byte>(3);
  binary[0] = 0; binary[1] = 127; binary[2] = 255;
  auto bytes = writer.send(socket, kj::mv(binary));
  auto close = writer.close(socket, 1001, "rotation");
  writer.close(socket, 1011, "duplicate").wait(wait);
  writer.send(socket, kj::str("after close")).wait(wait);
  KJ_REQUIRE(writer.hasClosed() && writer.sentCode() == 1001 && writer.sentReason() == "rotation");
  KJ_REQUIRE(!close.poll(wait) && socket.started.size() == 1 && socket.started[0] == "text");
  socket.release(); text.wait(wait);
  KJ_REQUIRE(!close.poll(wait) && socket.started.size() == 2 && socket.finished[0] == "first");
  socket.release(); bytes.wait(wait);
  KJ_REQUIRE(!close.poll(wait) && socket.started.size() == 3 && socket.codes.size() == 1);
  socket.release(); close.wait(wait);
  KJ_REQUIRE(socket.finished.size() == 3 && socket.finished[1] == std::string("\0\x7f\xff", 3) &&
      socket.finished[2] == "rotation", "queued owned frames must survive backpressure through close");

  GatedSocket subscribed;
  WebSocketWriter retained;
  {
    auto canceledSubscriber = retained.send(subscribed, kj::str("retained frame"));
    KJ_REQUIRE(!canceledSubscriber.poll(wait));
  }
  auto finalClose = retained.close(subscribed, 1000, "retained close");
  subscribed.release();
  KJ_REQUIRE(!finalClose.poll(wait) && subscribed.finished.size() == 1 &&
      subscribed.finished[0] == "retained frame", "canceling a waiter must not discard its queued frame");
  subscribed.release(); finalClose.wait(wait);
  KJ_REQUIRE(subscribed.finished.size() == 2 && subscribed.codes.size() == 1);

  GatedSocket broken;
  WebSocketWriter failed;
  auto a = failed.send(broken, kj::str("lost"));
  auto b = failed.close(broken, 1000, "done");
  KJ_REQUIRE(!a.poll(wait)); broken.reject();
  auto errorA = kj::runCatchingExceptions([&] { a.wait(wait); });
  auto errorB = kj::runCatchingExceptions([&] { b.wait(wait); });
  KJ_REQUIRE(errorA != kj::none && errorB != kj::none && broken.started.size() == 1 && broken.codes.empty(),
      "failed writes must not start a queued close on the broken transport");
}

void handoffRead(kj::WaitScope& wait) {
  auto pipe = kj::newWebSocketPipe();
  WebSocketReadSlot slot;
  { auto canceledSubscriber = slot.wait(*pipe.ends[0]); KJ_REQUIRE(!canceledSubscriber.poll(wait)); }
  auto text = kj::str("already in flight");
  auto writing = pipe.ends[1]->send(text).eagerlyEvaluate(nullptr);
  slot.wait(*pipe.ends[0]).wait(wait);
  auto message = slot.take(); writing.wait(wait);
  KJ_REQUIRE(message.is<kj::String>() && message.get<kj::String>() == "already in flight");
  { auto canceledSubscriber = slot.wait(*pipe.ends[0]); KJ_REQUIRE(!canceledSubscriber.poll(wait)); }
  auto closing = pipe.ends[1]->close(1000, "normal close").eagerlyEvaluate(nullptr);
  slot.wait(*pipe.ends[0]).wait(wait);
  auto close = slot.take(); closing.wait(wait);
  KJ_REQUIRE(close.is<kj::WebSocket::Close>() && close.get<kj::WebSocket::Close>().code == 1000 &&
      close.get<kj::WebSocket::Close>().reason == "normal close", "handoff cannot lose a pending close frame");

  auto failed = kj::newWebSocketPipe();
  WebSocketReadSlot failedSlot;
  auto waiting = failedSlot.wait(*failed.ends[0]);
  KJ_REQUIRE(!waiting.poll(wait)); failed.ends[1]->abort();
  waiting.wait(wait);
  auto error = kj::runCatchingExceptions([&] { failedSlot.take(); });
  KJ_REQUIRE(error != kj::none, "handoff preserves the failed receive, not a fabricated close frame");
}

void detach(kj::WaitScope& wait) {
  auto pipe = kj::newWebSocketPipe();
  DetachableWebSocket socket(kj::mv(pipe.ends[0]));
  auto reading = socket.receive(1024);
  auto sending = socket.send(kj::StringPtr("pending"));
  KJ_REQUIRE(!reading.poll(wait) && !sending.poll(wait));
  socket.detach(); socket.detach();
  auto readError = kj::runCatchingExceptions([&] { reading.wait(wait); });
  auto writeError = kj::runCatchingExceptions([&] { sending.wait(wait); });
  auto newError = kj::runCatchingExceptions([&] { socket.close(1000, "late").wait(wait); });
  KJ_REQUIRE(readError != kj::none && writeError != kj::none && newError != kj::none);
  KJ_REQUIRE(KJ_ASSERT_NONNULL(readError).getType() == kj::Exception::Type::DISCONNECTED &&
      KJ_ASSERT_NONNULL(writeError).getType() == kj::Exception::Type::DISCONNECTED);
  socket.whenAborted().wait(wait);
  KJ_REQUIRE(socket.sentByteCount() == 0 && socket.receivedByteCount() == 0);
}
}

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  auto io = kj::setupAsyncIo();
  const std::string mode = argv[1];
  if (mode == "writer") writer(io.waitScope);
  else if (mode == "handoff-read") handoffRead(io.waitScope);
  else if (mode == "detach") detach(io.waitScope);
  else KJ_FAIL_REQUIRE("unknown case", mode.c_str());
}
