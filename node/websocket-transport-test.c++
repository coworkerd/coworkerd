#include "websocket-transport.h"
#include "ordinary-websocket-transport.h"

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

void relayDuplex(kj::WaitScope& wait) {
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
  unsigned messages = 0;
  auto observedAt = timer.now();
  OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false,
      {.message = [&](WebSocketFrameObservation frame) -> kj::Maybe<kj::Promise<void>> {
        ++messages;
        KJ_REQUIRE(frame.sequence == messages);
        observedAt = frame.observedAt;
        return kj::none;
      }, .propagateAbruptClose = true});
  auto running = transport.run();
  KJ_REQUIRE(!running.poll(wait));
  auto first = client.ends[0]->send(kj::StringPtr("first")); first.wait(wait);
  auto second = client.ends[0]->send(kj::StringPtr("second"));
  KJ_REQUIRE(!second.poll(wait) && messages == 1,
      "a blocked destination must stop the next receive, not queue another frame");
  KJ_REQUIRE(observedAt == timer.now());
  timer.advanceTo(timer.now() + 2 * kj::MILLISECONDS);
  auto one = worker.ends[1]->receive().wait(wait);
  KJ_REQUIRE(one.get<kj::String>() == "first");
  second.wait(wait);
  auto two = worker.ends[1]->receive().wait(wait);
  KJ_REQUIRE(two.get<kj::String>() == "second" && messages == 2 && observedAt == timer.now());
  const kj::byte payload[] = {0, 127, 255};
  auto reply = worker.ends[1]->send(kj::arrayPtr(payload, 3));
  auto received = client.ends[0]->receive().wait(wait); reply.wait(wait);
  auto& binary = received.get<kj::Array<kj::byte>>();
  KJ_REQUIRE(binary.size() == 3 && binary[0] == 0 && binary[2] == 255);
  auto close = client.ends[0]->close(1000, "finished");
  auto workerClose = worker.ends[1]->receive().wait(wait); close.wait(wait);
  KJ_REQUIRE(workerClose.get<kj::WebSocket::Close>().code == 1000);
  auto answer = worker.ends[1]->close(1000, "finished");
  auto clientClose = client.ends[0]->receive().wait(wait); answer.wait(wait);
  running.wait(wait);
  KJ_REQUIRE(clientClose.get<kj::WebSocket::Close>().reason == "finished" &&
      transport.closeCode() == 1000 && transport.closeReason() == "finished" &&
      transport.state().toWorker == 2 && transport.state().toClient == 1 &&
      !transport.state().closeGraceExpired);
}

void relayClose(kj::WaitScope& wait) {
  for (bool drain: {false, true}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false, {});
    auto running = transport.run(); KJ_REQUIRE(!running.poll(wait));
    if (drain) {
      auto buffered = client.ends[0]->send(kj::StringPtr("before drain")); buffered.wait(wait);
      KJ_REQUIRE(!running.poll(wait) && transport.state().toWorker == 1);
      transport.goAway("drain"); transport.goAway("rotation");
      auto a = client.ends[0]->receive().wait(wait);
      auto queued = worker.ends[1]->receive().wait(wait);
      KJ_REQUIRE(queued.get<kj::String>() == "before drain", "drain close must follow the blocked data write");
      auto b = worker.ends[1]->receive().wait(wait);
      KJ_REQUIRE(a.get<kj::WebSocket::Close>().code == 1001 && b.get<kj::WebSocket::Close>().code == 1001 &&
          a.get<kj::WebSocket::Close>().reason == "the node is draining");
      auto ca = client.ends[0]->close(1001, "draining");
      auto cb = worker.ends[1]->close(1001, "draining");
      ca.wait(wait); cb.wait(wait); running.wait(wait);
      KJ_REQUIRE(transport.closeCode() == 1001 && transport.state().cause == "drain" &&
          transport.state().direction == "node" && !transport.state().closeGraceExpired);
    } else {
      auto first = client.ends[0]->close(1000, "client close");
      worker.ends[1]->receive().wait(wait); first.wait(wait);
      KJ_REQUIRE(!running.poll(wait));
      timer.advanceTo(kj::origin<kj::TimePoint>() + 1999 * kj::MILLISECONDS);
      KJ_REQUIRE(!running.poll(wait), "close grace must not expire early");
      timer.advanceTo(kj::origin<kj::TimePoint>() + 2000 * kj::MILLISECONDS);
      auto answer = client.ends[0]->receive().wait(wait); running.wait(wait);
      KJ_REQUIRE(answer.get<kj::WebSocket::Close>().code == 1000 && transport.state().closeGraceExpired &&
          transport.state().cause == "grace" && transport.closeReason() == "client close");
    }
  }
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
  OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], false, true, {});
  auto running = transport.run(); KJ_REQUIRE(!running.poll(wait));
  auto close = client.ends[0]->close(1000, "unanswered");
  worker.ends[1]->receive().wait(wait); close.wait(wait);
  // The worker never replies and the client never receives the synthesized
  // reply. Its blocked close write must not defeat the bounded grace period.
  timer.advanceTo(kj::origin<kj::TimePoint>() + 2000 * kj::MILLISECONDS);
  KJ_REQUIRE(!running.poll(wait));
  timer.advanceTo(kj::origin<kj::TimePoint>() + 2200 * kj::MILLISECONDS);
  running.wait(wait);
  KJ_REQUIRE(transport.state().closeGraceExpired && transport.state().cause == "grace");
}

void relayObservationBackpressure(kj::WaitScope& wait) {
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
  using Reports = WebSocketPolicyReports;
  KJ_REQUIRE(Reports::reserve(std::make_shared<NativeExecutionByteBudget>(0)) == nullptr);
  auto budget = std::make_shared<NativeExecutionByteBudget>(4096);
  auto reports = Reports::reserve(budget);
  KJ_REQUIRE(reports != nullptr);
  auto room = kj::newPromiseAndFulfiller<void>();
  uint64_t lastObservation = 0;
  OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false,
      {.message = [&](WebSocketFrameObservation frame) -> kj::Maybe<kj::Promise<void>> {
        lastObservation = frame.sequence;
        const auto published = reports->publish(frame);
        if (published == Reports::Publish::FULL) {
          return room.promise.then([reports, frame] { KJ_REQUIRE(reports->publish(frame) == Reports::Publish::ACCEPTED); });
        }
        KJ_REQUIRE(published == Reports::Publish::ACCEPTED);
        return kj::none;
      }});
  auto running = transport.run();
  for (size_t i = 0; i < Reports::FRAME_CAPACITY; ++i) {
    client.ends[0]->send("queued"_kj).wait(wait);
    KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::String>() == "queued");
  }
  client.ends[0]->send("held"_kj).wait(wait);
  auto towardWorker = worker.ends[1]->receive();
  auto nextMessage = client.ends[0]->send("after"_kj);
  KJ_REQUIRE(!towardWorker.poll(wait) && !nextMessage.poll(wait) && lastObservation == Reports::FRAME_CAPACITY + 1);

  auto reply = worker.ends[1]->send("independent"_kj);
  auto towardClient = client.ends[0]->receive().wait(wait);
  reply.wait(wait);
  KJ_REQUIRE(towardClient.get<kj::String>() == "independent" && lastObservation == Reports::FRAME_CAPACITY + 1,
      "policy backpressure must only hold the inbound frame");

  const auto drained = reports->take();
  KJ_REQUIRE(drained.size == Reports::FRAME_CAPACITY && !drained.terminal);
  for (size_t i = 0; i < drained.size; ++i) KJ_REQUIRE(drained.frames[i].sequence == i + 1);
  room.fulfiller->fulfill();
  KJ_REQUIRE(towardWorker.wait(wait).get<kj::String>() == "held");
  nextMessage.wait(wait);
  KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::String>() == "after" &&
      lastObservation == Reports::FRAME_CAPACITY + 2);
  auto closing = client.ends[0]->close(1000, "done");
  KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::WebSocket::Close>().code == 1000);
  closing.wait(wait);
  auto acknowledged = worker.ends[1]->close(1000, "done");
  KJ_REQUIRE(client.ends[0]->receive().wait(wait).get<kj::WebSocket::Close>().code == 1000);
  acknowledged.wait(wait);
  running.wait(wait);
  const auto remaining = reports->take();
  KJ_REQUIRE(remaining.size == 2 && remaining.frames[0].sequence == Reports::FRAME_CAPACITY + 1 &&
      remaining.frames[1].sequence == Reports::FRAME_CAPACITY + 2);

  for (size_t i = 0; i < Reports::FRAME_CAPACITY; ++i) {
    KJ_REQUIRE(reports->publish({lastObservation + i + 1, timer.now()}) == Reports::Publish::ACCEPTED);
  }
  KJ_REQUIRE(reports->close({timer.now(), false}) && !reports->close({timer.now(), true}));
  KJ_REQUIRE(reports->publish({lastObservation + Reports::FRAME_CAPACITY + 1, timer.now()}) == Reports::Publish::CLOSED);
  const auto closed = reports->take();
  KJ_REQUIRE(closed.size == Reports::FRAME_CAPACITY && closed.terminal && !closed.terminal->abandoned);
  const auto empty = reports->take();
  KJ_REQUIRE(empty.size == 0 && !empty.terminal);
  reports.reset();
  KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
}

void relayFailure(kj::WaitScope& wait) {
  for (bool limit: {false, true}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    std::string code;
    OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false,
        {.limitCode = [&] { return code; }, .propagateAbruptClose = true});
    auto running = transport.run(); KJ_REQUIRE(!running.poll(wait));
    kj::Maybe<kj::Promise<void>> close;
    if (limit) close = worker.ends[1]->close(1013, OrdinaryWebSocketTransport::OVERLOAD_REASON);
    else worker.ends[1]->abort();
    auto result = client.ends[0]->receive();
    KJ_REQUIRE(!result.poll(wait), "worker settlement must be observed before classifying a transport failure");
    if (limit) code = "CPU_LIMIT_EXCEEDED";
    transport.innerSettled(true);
    auto failed = result.wait(wait);
    KJ_REQUIRE(failed.get<kj::WebSocket::Close>().code == 1011 &&
        failed.get<kj::WebSocket::Close>().reason == (limit ? "CPU_LIMIT_EXCEEDED" : "RESULT_UNCERTAIN"));
    KJ_IF_SOME(promise, close) { promise.wait(wait); }
    auto answer = client.ends[0]->close(1011, "acknowledged"); answer.wait(wait);
    if (limit) worker.ends[1]->receive().wait(wait);
    running.wait(wait);
    KJ_REQUIRE(transport.state().cause == (limit ? "limit" : "worker-lost"));
  }
  // An abrupt client loss remains an abort on the worker leg, including the
  // ordinary relay that sits in front of a managed Durable Object socket.
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
  OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false,
      {.propagateAbruptClose = true});
  auto running = transport.run(); auto reading = worker.ends[1]->receive();
  KJ_REQUIRE(!running.poll(wait)); client.ends[0]->abort();
  running.wait(wait);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { reading.wait(wait); }) != kj::none &&
      transport.state().cause == "ingress-lost" && transport.closeCode() == 1006);
}

void relayRemoteLimit(kj::WaitScope& wait) {
  for (const bool reply: {true, false}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    auto policy = kj::newPromiseAndFulfiller<std::string>();
    unsigned queries = 0;
    OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false,
        {.lookupLimit = [&] {
          ++queries;
          return kj::mv(policy.promise);
        }});
    auto running = transport.run();
    KJ_REQUIRE(!running.poll(wait));
    worker.ends[1]->abort();
    auto closed = client.ends[0]->receive();
    KJ_REQUIRE(!closed.poll(wait) && queries == 1);
    if (reply) policy.fulfiller->fulfill(std::string("MEMORY_LIMIT_EXCEEDED"));
    else timer.advanceTo(timer.now() + kj::SECONDS);
    auto closedMessage = closed.wait(wait);
    auto& close = closedMessage.get<kj::WebSocket::Close>();
    KJ_REQUIRE(close.code == 1011 && close.reason == (reply ? "MEMORY_LIMIT_EXCEEDED" : "RESULT_UNCERTAIN"));
    client.ends[0]->close(1011, "acknowledged").wait(wait);
    running.wait(wait);
    KJ_REQUIRE(queries == 1 && transport.state().cause == (reply ? "limit" : "worker-lost"));
  }
}

}

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  auto io = kj::setupAsyncIo();
  const std::string mode = argv[1];
  if (mode == "writer") writer(io.waitScope);
  else if (mode == "handoff-read") handoffRead(io.waitScope);
  else if (mode == "detach") detach(io.waitScope);
  else if (mode == "relay-duplex") relayDuplex(io.waitScope);
  else if (mode == "relay-close") relayClose(io.waitScope);
  else if (mode == "relay-observation-backpressure") relayObservationBackpressure(io.waitScope);
  else if (mode == "relay-failure") relayFailure(io.waitScope);
  else if (mode == "relay-remote-limit") relayRemoteLimit(io.waitScope);
  else KJ_FAIL_REQUIRE("unknown case", mode.c_str());
}
