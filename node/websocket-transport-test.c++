#include "websocket-transport.h"
#include "ordinary-websocket-transport.h"

#include <kj/async-io.h>
#include <kj/debug.h>
#include <cstring>
#include <future>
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
  bool reading = false;
  kj::Promise<Message> receive(size_t) override {
    KJ_REQUIRE(!reading, "overlapping reads on one socket");
    reading = true;
    return kj::Promise<Message>(kj::NEVER_DONE).attach(kj::defer([this] { reading = false; }));
  }
  void disconnect() override {}
  void abort() override { ++aborts; }
  unsigned aborts = 0;
  bool writing() { return gate.get() != nullptr && gate->isWaiting(); }
  kj::Promise<void> whenAborted() override { return kj::NEVER_DONE; }
  kj::Maybe<kj::String> getPreferredExtensions(ExtensionsContext) override { return kj::none; }
  uint64_t sentByteCount() override { return 0; }
  uint64_t receivedByteCount() override { return 0; }
  kj::Promise<void> waitForWrite() {
    if (gate.get()) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    startedWrite = kj::mv(pair.fulfiller);
    return kj::mv(pair.promise);
  }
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
    if (startedWrite.get()) { auto wake = kj::mv(startedWrite); wake->fulfill(); }
    return pair.promise.then([this, borrowed] { finished.emplace_back(borrowed.begin(), borrowed.size()); });
  }
  kj::Own<kj::PromiseFulfiller<void>> gate, startedWrite;
};

void peerSplice(kj::AsyncIoContext& io) {
  using End = WebSocketPeerSplice::End;
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  constexpr auto guard = 3 * kj::SECONDS;
  WebSocketPeerSplice splice;
  auto client = kj::newWebSocketPipe();
  WebSocketReadSlot pending;
  WebSocketWriter writer;
  auto before = pending.wait(*client.ends[0]);
  client.ends[1]->send("held"_kj).wait(wait);
  before.wait(wait);
  auto run = splice.run(End::CLIENT, timer, guard, *client.ends[0], pending, writer).eagerlyEvaluate(nullptr);
  auto second = client.ends[1]->send("next"_kj);
  std::promise<void> release;
  auto peer = std::async(std::launch::async, [&, ready = release.get_future()] {
    auto local = kj::setupAsyncIo();
    auto& clock = local.provider->getTimer();
    auto& loop = local.waitScope;
    auto home = kj::newWebSocketPipe();
    WebSocketWriter out;
    WebSocketReadSlot retained;
    auto before = retained.wait(*home.ends[0]);
    home.ends[1]->send("reverse"_kj).wait(loop);
    before.wait(loop);
    auto running = splice.run(End::HOME, clock, guard, *home.ends[0], retained, out).eagerlyEvaluate(nullptr);
    // Drive the loop without reading the first client message.
    auto barrier = home.ends[1]->send("barrier"_kj);
    clock.timeoutAfter(guard, kj::mv(barrier)).wait(loop);
    KJ_REQUIRE((ready.wait_for(std::chrono::seconds(3)) == std::future_status::ready));
    for (auto expected: {"held", "next"}) {
      auto frame = clock.timeoutAfter(guard, home.ends[1]->receive()).wait(loop);
      KJ_REQUIRE(frame.get<kj::String>() == expected);
    }
    auto close = clock.timeoutAfter(guard, home.ends[1]->receive()).wait(loop);
    KJ_REQUIRE(close.get<kj::WebSocket::Close>().code == 1000);
    clock.timeoutAfter(guard, home.ends[1]->close(1000, "ack")).wait(loop);
    clock.timeoutAfter(guard, kj::mv(running)).wait(loop);
  });
  auto reverse = timer.timeoutAfter(guard, client.ends[1]->receive()).wait(wait);
  KJ_REQUIRE(reverse.get<kj::String>() == "reverse");
  KJ_REQUIRE(!second.poll(wait), "reverse traffic must not release the blocked client write");
  release.set_value();
  auto barrier = timer.timeoutAfter(guard, client.ends[1]->receive()).wait(wait);
  KJ_REQUIRE(barrier.get<kj::String>() == "barrier");
  timer.timeoutAfter(guard, kj::mv(second)).wait(wait);
  timer.timeoutAfter(guard, client.ends[1]->close(1000, "done")).wait(wait);
  auto ack = timer.timeoutAfter(guard, client.ends[1]->receive()).wait(wait);
  KJ_REQUIRE(ack.get<kj::WebSocket::Close>().reason == "ack");
  timer.timeoutAfter(guard, kj::mv(run)).wait(wait);
  peer.get();
  auto first = splice.firstClose();
  KJ_REQUIRE(first.has_value() && first->source == End::CLIENT && first->code == 1000 && first->reason == "done");
  KJ_REQUIRE(splice.toHomeCount() == 2 && splice.toClientCount() == 2);

  // A retained close cannot hang if the destination never starts its read.
  kj::TimerImpl fake(kj::origin<kj::TimePoint>());
  WebSocketPeerSplice stalled;
  auto socket = kj::newWebSocketPipe();
  WebSocketReadSlot slot;
  WebSocketWriter output;
  auto held = stalled.run(End::HOME, fake, guard, *socket.ends[0], slot, output);
  socket.ends[1]->close(1001, "going away").wait(wait);
  KJ_REQUIRE(!held.poll(wait));
  fake.advanceTo(fake.now() + guard);
  KJ_REQUIRE(held.poll(wait));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { held.wait(wait); }) != kj::none);
  auto lost = stalled.firstClose();
  KJ_REQUIRE(lost.has_value() && lost->source == End::HOME && lost->code == 1001 && lost->reason == "going away");
}

void peerTransfer(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  WebSocketFrameTransfer transfer;
  auto channel = kj::newWebSocketPipe();
  WebSocketReadSlot pending;
  auto first = pending.wait(*channel.ends[0]);
  channel.ends[1]->send(kj::StringPtr("first")).wait(wait);
  first.wait(wait);
  auto read = transfer.from(*channel.ends[0], pending).eagerlyEvaluate(nullptr);
  auto second = channel.ends[1]->send(kj::StringPtr("second"));
  KJ_REQUIRE(!second.poll(wait), "the retained read must wait for its write");

  auto held = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> release;
  auto peer = std::async(std::launch::async, [&, ready = release.get_future()] {
    auto local = kj::setupAsyncIo();
    auto& loop = local.waitScope;
    auto& clock = local.provider->getTimer();
    GatedSocket target;
    WebSocketWriter writer;
    auto run = transfer.to(target, writer).eagerlyEvaluate(nullptr);
    for (unsigned i = 0; i < 3; ++i) {
      clock.timeoutAfter(3 * kj::SECONDS, target.waitForWrite()).wait(loop);
      if (i == 0) {
        held.fulfiller->fulfill();
        KJ_REQUIRE((ready.wait_for(std::chrono::seconds(3)) == std::future_status::ready));
      }
      target.release();
    }
    clock.timeoutAfter(3 * kj::SECONDS, kj::mv(run)).wait(loop);
    KJ_REQUIRE(target.finished == std::vector<std::string>({"first", "second", "end"}));
    KJ_REQUIRE(target.codes.size() == 1 && target.codes[0] == 1000);
  });
  timer.timeoutAfter(3 * kj::SECONDS, kj::mv(held.promise)).wait(wait);
  KJ_REQUIRE(!second.poll(wait), "a held peer write permitted another read");
  release.set_value();
  timer.timeoutAfter(3 * kj::SECONDS, kj::mv(second)).wait(wait);
  channel.ends[1]->close(1000, "end").wait(wait);
  timer.timeoutAfter(3 * kj::SECONDS, kj::mv(read)).wait(wait);
  peer.get();

  // Losing the destination must wake an idle source, even without a message.
  WebSocketFrameTransfer canceled;
  auto idle = kj::newWebSocketPipe();
  WebSocketReadSlot slot;
  auto reading = canceled.from(*idle.ends[0], slot);
  GatedSocket target;
  WebSocketWriter writer;
  {
    auto writing = canceled.to(target, writer);
    KJ_REQUIRE(!writing.poll(wait));
  }
  KJ_REQUIRE(reading.poll(wait));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { reading.wait(wait); }) != kj::none);
}

void writer(kj::WaitScope& wait) {
  GatedSocket socket;
  WebSocketWriter writer;
  auto text = writer.send(socket, kj::str("first"));
  auto binary = kj::heapArray<kj::byte>(3);
  binary[0] = 0; binary[1] = 127; binary[2] = 255;
  auto bytes = writer.send(socket, kj::mv(binary));
  auto close = writer.close(socket, 1001, "recovery");
  writer.close(socket, 1011, "duplicate").wait(wait);
  writer.send(socket, kj::str("after close")).wait(wait);
  KJ_REQUIRE(writer.hasClosed() && writer.sentCode() == 1001 && writer.sentReason() == "recovery");
  KJ_REQUIRE(!close.poll(wait) && socket.started.size() == 1 && socket.started[0] == "text");
  socket.release(); text.wait(wait);
  KJ_REQUIRE(!close.poll(wait) && socket.started.size() == 2 && socket.finished[0] == "first");
  socket.release(); bytes.wait(wait);
  KJ_REQUIRE(!close.poll(wait) && socket.started.size() == 3 && socket.codes.size() == 1);
  socket.release(); close.wait(wait);
  KJ_REQUIRE(socket.finished.size() == 3 && socket.finished[1] == std::string("\0\x7f\xff", 3) &&
      socket.finished[2] == "recovery", "queued owned frames must survive backpressure through close");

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

  // Two abandoned RPCs may leave one active write and another in the queue.
  // Neither parking nor a socket switch can pass the resulting watermark.
  GatedSocket held;
  WebSocketHandoffProgress progress;
  WebSocketWriter queue;
  for (auto value : {"one", "two"}) {
    progress.beganWrite();
    auto rpc = queue.send(held, kj::str(value), kj::defer([&] { progress.finishedWrite(); }));
    KJ_REQUIRE(!rpc.poll(wait));
  }
  KJ_REQUIRE(!progress.atBoundary({0, 2}), "canceled RPC exposed a pending WebSocket write");
  auto first = progress.wait();
  held.release();
  first.wait(wait);
  KJ_REQUIRE(!progress.atBoundary({0, 2}), "a queued write still owns the socket");
  auto second = progress.wait();
  KJ_REQUIRE(!second.poll(wait) && held.started.size() == 2);
  held.release();
  second.wait(wait);
  KJ_REQUIRE(progress.atBoundary({0, 2}).has_value() && held.finished.size() == 2 &&
      held.finished[0] == "one" && held.finished[1] == "two");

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

void managedHandoffRead(kj::WaitScope& wait) {
  auto binding = kj::newWebSocketPipe(), client = kj::newWebSocketPipe();
  ManagedWebSocketReader reader;
  auto old = reader.receive(*binding.ends[0]);
  KJ_REQUIRE(!old.poll(wait));
  auto retained = std::make_unique<WebSocketReadSlot>();
  auto ready = retained->wait(*client.ends[0]);
  client.ends[1]->send("already decoded"_kj).wait(wait);
  ready.wait(wait);
  reader.adopt(std::move(retained));
  KJ_REQUIRE(old.poll(wait) && kj::runCatchingExceptions([&] { old.wait(wait); }) != kj::none);
  reader.abortOriginal();
  KJ_REQUIRE(reader.committed() && !reader.aborted(), "retiring the Binding canceled the new client");
  auto first = reader.receive(*client.ends[0]);
  KJ_REQUIRE(first.poll(wait), "the managed owner lost its retained frame");
  KJ_REQUIRE(first.wait(wait).get<kj::String>() == "already decoded");
  auto next = reader.receive(*client.ends[0]);
  KJ_REQUIRE(!next.poll(wait), "the retained frame was delivered twice");
  auto close = client.ends[1]->close(1000, "after handoff");
  KJ_REQUIRE(next.wait(wait).get<kj::WebSocket::Close>().reason == "after handoff");
  close.wait(wait);

  auto pending = kj::newWebSocketPipe();
  ManagedWebSocketReader detached;
  auto slot = std::make_unique<WebSocketReadSlot>();
  { auto paused = slot->wait(*pending.ends[0]); KJ_REQUIRE(!paused.poll(wait)); }
  detached.adopt(std::move(slot));
  auto receiving = detached.receive(*pending.ends[0]);
  detached.abortOriginal();
  KJ_REQUIRE(!receiving.poll(wait));
  detached.stop();
  KJ_REQUIRE(receiving.poll(wait) && kj::runCatchingExceptions([&] { receiving.wait(wait); }) != kj::none);
  KJ_REQUIRE(detached.aborted());
  ManagedWebSocketReader canceled;
  canceled.abortOriginal();
  KJ_REQUIRE(kj::runCatchingExceptions([&] { canceled.adopt(nullptr); }) != kj::none);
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
  for (bool keep: {true, false}) {
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    auto ready = kj::newPromiseAndFulfiller<bool>();
    auto gate = kj::mv(ready.promise).fork();
    bool switching = true;
    OrdinaryWebSocketTransport relay(clock, *client.ends[1], *worker.ends[0], true, false,
        {.beforeFrame = [&]() -> kj::Maybe<kj::Promise<bool>> {
      if (switching) return gate.addBranch();
      return kj::none;
    }});
    auto running = relay.run();
    auto request = client.ends[0]->send(kj::StringPtr("request"));
    auto reply = worker.ends[1]->send(kj::StringPtr("reply"));
    auto in = worker.ends[1]->receive(), out = client.ends[0]->receive();
    KJ_REQUIRE(!running.poll(wait) && !in.poll(wait) && !out.poll(wait) &&
        !relay.state().toWorker && !relay.state().toClient, "relayed a frame before verification");
    switching = false;
    ready.fulfiller->fulfill(bool(keep));
    if (keep) {
      KJ_REQUIRE(in.wait(wait).get<kj::String>() == "request" && out.wait(wait).get<kj::String>() == "reply");
    } else {
      KJ_REQUIRE(in.wait(wait).get<kj::WebSocket::Close>().code == 1001 &&
          out.wait(wait).get<kj::WebSocket::Close>().code == 1001, "lost home sent stale data");
    }
    request.wait(wait);
    reply.wait(wait);
  }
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
  {
    // Canceling the caller after drain must not free a borrowed payload or let the
    // close overtake it. The transport continues to own both writes until destruction.
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe();
    GatedSocket worker;
    OrdinaryWebSocketTransport relay(timer, *client.ends[1], worker, false, true, {});
    {
      auto running = relay.run();
      client.ends[0]->send("borrowed payload"_kj).wait(wait);
      worker.waitForWrite().wait(wait);
      relay.goAway("drain");
      auto close = client.ends[0]->receive().wait(wait);
      KJ_REQUIRE(close.get<kj::WebSocket::Close>().code == 1001 && !running.poll(wait));
    }
    KJ_REQUIRE(worker.started.size() == 1 && worker.finished.empty());
    worker.release();
    worker.waitForWrite().wait(wait);
    KJ_REQUIRE(worker.finished.size() == 1 && worker.finished[0] == "borrowed payload");
    KJ_REQUIRE(worker.codes.size() == 1 && worker.codes[0] == 1001);
    worker.release();
    kj::evalLater([] {}).wait(wait);
    KJ_REQUIRE(worker.finished.size() == 2 && worker.finished[1] == "the node is draining");
  }
  for (bool owned: {false, true}) for (bool drain: {false, true}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false, {});
    auto running = owned ? transport.runOwned() : transport.run();
    KJ_REQUIRE(!running.poll(wait));
    if (drain) {
      auto buffered = client.ends[0]->send(kj::StringPtr("before drain")); buffered.wait(wait);
      KJ_REQUIRE(!running.poll(wait) && transport.state().toWorker == 1);
      transport.goAway("drain"); transport.goAway("recovery");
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

void relayHandoffTerminal(kj::WaitScope& wait) {
  enum class Terminal { CLIENT_CLOSE, PROCESS_END, NODE_DRAIN };
  for (auto terminal: {Terminal::CLIENT_CLOSE, Terminal::PROCESS_END, Terminal::NODE_DRAIN}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false, {});
    auto running = transport.run();
    const WebSocketHandoffWatermark empty{}, delivered{1, 0};
    KJ_REQUIRE(!running.poll(wait) && transport.handoffWatermark() == empty);
    client.ends[0]->send("in-flight"_kj).wait(wait);
    KJ_REQUIRE(!running.poll(wait) && transport.state().toWorker == 1 &&
        !matchingWebSocketHandoff(transport.handoffWatermark(), delivered),
        "matching counts must not hand off while a write is in flight");

    kj::Promise<void> clientClose = nullptr;
    switch (terminal) {
      case Terminal::CLIENT_CLOSE:
        clientClose = client.ends[0]->close(1000, "client close").eagerlyEvaluate(nullptr);
        KJ_REQUIRE(!clientClose.poll(wait), "the close follows the pending write");
        break;
      case Terminal::PROCESS_END:
        transport.innerSettled(true);
        break;
      case Terminal::NODE_DRAIN: {
        transport.goAway("drain");
        auto closed = client.ends[0]->receive().wait(wait);
        KJ_REQUIRE(closed.get<kj::WebSocket::Close>().code == 1001);
        break;
      }
    }

    KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::String>() == "in-flight");
    KJ_REQUIRE(!running.poll(wait) && !transport.handoffWatermark().has_value(),
        "settling the last write must not reopen a terminal handoff");

    switch (terminal) {
      case Terminal::CLIENT_CLOSE: {
        auto closed = worker.ends[1]->receive().wait(wait);
        KJ_REQUIRE(closed.get<kj::WebSocket::Close>().code == 1000);
        clientClose.wait(wait);
        auto answered = worker.ends[1]->close(1000, "client close");
        KJ_REQUIRE(client.ends[0]->receive().wait(wait).get<kj::WebSocket::Close>().code == 1000);
        answered.wait(wait);
        break;
      }
      case Terminal::PROCESS_END: {
        worker.ends[1]->abort();
        auto closed = client.ends[0]->receive().wait(wait);
        KJ_REQUIRE(closed.get<kj::WebSocket::Close>().code == 1011);
        client.ends[0]->close(1011, "worker ended").wait(wait);
        break;
      }
      case Terminal::NODE_DRAIN: {
        KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::WebSocket::Close>().code == 1001);
        auto answeredClient = client.ends[0]->close(1001, "drain");
        auto answeredWorker = worker.ends[1]->close(1001, "drain");
        answeredClient.wait(wait);
        answeredWorker.wait(wait);
        break;
      }
    }
    running.wait(wait);
    KJ_REQUIRE(!transport.handoffWatermark().has_value() && transport.state().toWorker == 1);
  }
}

void relayHandoffPause(kj::WaitScope& wait) {
  {
    // The recipient can drop a transferred slot before the old run() promise unwinds.
    // No subscription in the old transport may retain a callback into that slot.
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    GatedSocket client, worker;
    OrdinaryWebSocketTransport relay(timer, client, worker, true, false,
        {.preserveHandoffReads = true});
    auto running = relay.run();
    KJ_REQUIRE(!running.poll(wait));
    auto paused = relay.prepareHandoff(1);
    KJ_REQUIRE(paused.has_value() && paused->wait(wait) == WebSocketHandoffWatermark{});
    auto reads = relay.commitHandoff(1, {});
    KJ_REQUIRE(reads.has_value() && client.reading && worker.reading);
    reads.reset();
    KJ_REQUIRE(!client.reading && !worker.reading);
    running.wait(wait);
  }
  {
    // Replace a canceled offer in the same turn while a frame is held.
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport relay(timer, *client.ends[1], *worker.ends[0], true, false,
        {.preserveHandoffReads = true});
    auto running = relay.run();
    auto paused = relay.prepareHandoff(1);
    KJ_REQUIRE(paused.has_value() && paused->wait(wait) == WebSocketHandoffWatermark{});
    client.ends[0]->send("held"_kj).wait(wait);
    auto downstream = worker.ends[1]->receive();
    KJ_REQUIRE(!downstream.poll(wait));
    KJ_REQUIRE(relay.cancelHandoff(1));
    auto again = relay.prepareHandoff(2);
    KJ_REQUIRE(again.has_value() && again->wait(wait) == WebSocketHandoffWatermark{});
    KJ_REQUIRE(!downstream.poll(wait));
    KJ_REQUIRE(relay.cancelHandoff(2));
    KJ_REQUIRE(downstream.wait(wait).get<kj::String>() == "held");
    KJ_REQUIRE(!running.poll(wait) && relay.state().toWorker == 1);
  }
  {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), home = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport relay(timer, *client.ends[1], *home.ends[0], false, true,
        {.preserveHandoffReads = true});
    auto running = relay.run();
    KJ_REQUIRE(!running.poll(wait));
    auto paused = relay.prepareHandoff(1);
    KJ_REQUIRE(paused.has_value() && paused->wait(wait) == WebSocketHandoffWatermark{});
    client.ends[0]->send("last Binding write"_kj).wait(wait);
    KJ_REQUIRE(!running.poll(wait));
    KJ_REQUIRE(!relay.commitHandoff(1, {}, OrdinaryWebSocketTransport::Retire::CLIENT));
    KJ_REQUIRE(relay.cancelHandoff(1));
    KJ_REQUIRE(home.ends[1]->receive().wait(wait).get<kj::String>() == "last Binding write");
    const WebSocketHandoffWatermark position{1, 0};
    auto second = relay.prepareHandoff(2);
    KJ_REQUIRE(second.has_value() && second->wait(wait) == position);
    home.ends[1]->send("first direct reply"_kj).wait(wait);
    KJ_REQUIRE(!running.poll(wait));
    auto reads = relay.commitHandoff(2, position, OrdinaryWebSocketTransport::Retire::CLIENT);
    KJ_REQUIRE(reads.has_value());
    running.wait(wait);
    reads->fromWorker->wait(*home.ends[0]).wait(wait);
    KJ_REQUIRE(reads->fromWorker->take().get<kj::String>() == "first direct reply");
  }
  {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport relay(timer, *client.ends[1], *worker.ends[0], true, false,
        {.preserveHandoffReads = true});
    auto running = relay.run();
    KJ_REQUIRE(!running.poll(wait));
    auto paused = relay.prepareHandoff(17);
    KJ_REQUIRE(paused.has_value() && paused->wait(wait) == WebSocketHandoffWatermark{});
    worker.ends[1]->send("late reply"_kj).wait(wait);
    KJ_REQUIRE(!running.poll(wait));
    KJ_REQUIRE(!relay.commitHandoff(17, {}, coworkerd::OrdinaryWebSocketTransport::Retire::WORKER).has_value(),
        "retiring the Worker would discard a reply received after preparation");
    KJ_REQUIRE(relay.cancelHandoff(17));
    KJ_REQUIRE(client.ends[0]->receive().wait(wait).get<kj::String>() == "late reply");
    KJ_REQUIRE(!running.poll(wait) && relay.state().toClient == 1);
  }
  {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport relay(timer, *client.ends[1], *worker.ends[0], true, false,
        {.preserveHandoffReads = true});
    auto running = relay.run();
    KJ_REQUIRE(!running.poll(wait));
    client.ends[0]->send("before pause"_kj).wait(wait);
    auto paused = relay.prepareHandoff(1);
    KJ_REQUIRE(paused.has_value() && !paused->poll(wait), "the prior write must drain before the offer is ready");
    KJ_REQUIRE(!relay.prepareHandoff(1).has_value() && !relay.prepareHandoff(2).has_value());
    KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::String>() == "before pause");
    const WebSocketHandoffWatermark first{1, 0};
    KJ_REQUIRE(paused->wait(wait) == first);

    auto waitingWrite = client.ends[0]->send("client after pause"_kj);
    auto heldWorkerRead = worker.ends[1]->receive();
    worker.ends[1]->send("worker after pause"_kj).wait(wait);
    auto heldClientRead = client.ends[0]->receive();
    KJ_REQUIRE(!heldWorkerRead.poll(wait) && !heldClientRead.poll(wait));
    KJ_REQUIRE(!relay.cancelHandoff(2) && relay.cancelHandoff(1));
    KJ_REQUIRE(heldWorkerRead.wait(wait).get<kj::String>() == "client after pause");
    waitingWrite.wait(wait);
    KJ_REQUIRE(heldClientRead.wait(wait).get<kj::String>() == "worker after pause");
    KJ_REQUIRE(!relay.prepareHandoff(1).has_value());

    const WebSocketHandoffWatermark second{2, 1};
    KJ_REQUIRE(relay.awaitHandoffChange(first).poll(wait), "a delayed subscription sees the completed write");
    auto changed = relay.awaitHandoffChange(second);
    KJ_REQUIRE(!changed.poll(wait), "an idle transport cannot trigger a retry");
    auto timed = relay.prepareHandoff(2);
    KJ_REQUIRE(timed.has_value() && timed->wait(wait) == second);
    auto afterTimeout = worker.ends[1]->send("expired offer"_kj);
    auto receiving = client.ends[0]->receive();
    timer.advanceTo(timer.now() + WEBSOCKET_HANDOFF_OFFER_LIFETIME - kj::MILLISECONDS);
    KJ_REQUIRE(!receiving.poll(wait));
    timer.advanceTo(timer.now() + kj::MILLISECONDS);
    KJ_REQUIRE(receiving.wait(wait).get<kj::String>() == "expired offer");
    afterTimeout.wait(wait);
    KJ_REQUIRE(changed.poll(wait), "resumed output wakes the waiting peer");
    const WebSocketHandoffWatermark idle{2, 2};
    auto expired = relay.prepareHandoff(3);
    KJ_REQUIRE(expired.has_value() && expired->wait(wait) == idle);
    timer.advanceTo(timer.now() + WEBSOCKET_HANDOFF_OFFER_LIFETIME);
    KJ_REQUIRE(!running.poll(wait) && !relay.commitHandoff(3, idle, coworkerd::OrdinaryWebSocketTransport::Retire::WORKER));
    KJ_REQUIRE(!relay.awaitHandoffChange(idle).poll(wait), "an expired offer does not advance the stream");
    auto retry = relay.prepareHandoff(4);
    KJ_REQUIRE(retry.has_value() && retry->wait(wait) == idle, "retry does not need another client frame");
    KJ_REQUIRE(relay.cancelHandoff(4));
    auto closing = relay.awaitHandoffChange(relay.handoffWatermark());
    KJ_REQUIRE(!closing.poll(wait));
    relay.goAway("drain");
    KJ_REQUIRE(closing.poll(wait) && !relay.canRetryHandoff(), "drain must end the wait");
    KJ_REQUIRE(!relay.cancelHandoff(2));
  }
  {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport relay(timer, *client.ends[1], *worker.ends[0], true, false,
        {.preserveHandoffReads = true});
    auto running = relay.run();
    KJ_REQUIRE(!running.poll(wait));
    auto prior = client.ends[0]->send("before switch"_kj);
    KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::String>() == "before switch");
    prior.wait(wait);
    auto prepared = relay.prepareHandoff(9);
    const WebSocketHandoffWatermark initial{1, 0}, stale{2, 0};
    KJ_REQUIRE(prepared.has_value() && prepared->wait(wait) == initial);
    // Both pending reads keep their distinct messages while the old pumps
    // stand still. A stale registry reply must leave those messages there.
    client.ends[0]->send("client retained"_kj).wait(wait);
    worker.ends[1]->send("worker retained"_kj).wait(wait);
    auto oldClientRead = client.ends[0]->receive();
    auto oldWorkerRead = worker.ends[1]->receive();
    KJ_REQUIRE(!oldClientRead.poll(wait) && !oldWorkerRead.poll(wait));
    KJ_REQUIRE(!relay.commitHandoff(8, initial).has_value() && !relay.commitHandoff(9, stale).has_value());
    auto transferred = relay.commitHandoff(9, initial);
    KJ_REQUIRE(transferred.has_value() && !relay.commitHandoff(9, initial).has_value());
    // A drain command already in transit can reach the old owner before
    // run() unwinds. Both pending reads now belong to the replacement.
    relay.goAway("drain");
    KJ_REQUIRE(!relay.state().closing, "a drain must not close transferred sockets");
    KJ_REQUIRE(!relay.handoffWatermark(), "a committed transport must retire its watermark immediately");
    running.wait(wait);
    KJ_REQUIRE(!relay.prepareHandoff(10).has_value());
    KJ_REQUIRE(!oldClientRead.poll(wait) && !oldWorkerRead.poll(wait));
    OrdinaryWebSocketTransport replacement(timer, *client.ends[1], *worker.ends[0], true, false, {});
    replacement.resumeFromHandoff(initial, std::move(*transferred));
    auto replacing = replacement.run();
    KJ_REQUIRE(!replacing.poll(wait));
    KJ_REQUIRE(oldWorkerRead.poll(wait) && oldWorkerRead.wait(wait).get<kj::String>() == "client retained");
    KJ_REQUIRE(oldClientRead.poll(wait) && oldClientRead.wait(wait).get<kj::String>() == "worker retained");
    const WebSocketHandoffWatermark resumed{2, 1};
    KJ_REQUIRE(!replacing.poll(wait) && replacement.handoffWatermark() == resumed,
        "the replacement must keep the original frame counts");
    auto nextWorkerRead = worker.ends[1]->receive();
    auto nextClientRead = client.ends[0]->receive();
    KJ_REQUIRE(!nextWorkerRead.poll(wait) && !nextClientRead.poll(wait), "a retained frame must only be forwarded once");
    auto closing = worker.ends[1]->close(1000, "replacement close");
    KJ_REQUIRE(nextClientRead.wait(wait).get<kj::WebSocket::Close>().reason == "replacement close");
    closing.wait(wait);
    auto acknowledged = client.ends[0]->close(1000, "replacement close");
    KJ_REQUIRE(nextWorkerRead.wait(wait).get<kj::WebSocket::Close>().code == 1000);
    acknowledged.wait(wait);
    replacing.wait(wait);
  }
  for (bool writeInFlight : {false, true}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport relay(timer, *client.ends[1], *worker.ends[0], true, false,
        {.preserveHandoffReads = true});
    auto running = relay.run();
    KJ_REQUIRE(!running.poll(wait));
    if (writeInFlight) client.ends[0]->send("drain this write"_kj).wait(wait);
    auto prepared = relay.prepareHandoff(4);
    KJ_REQUIRE(prepared.has_value());
    if (writeInFlight) {
      KJ_REQUIRE(!prepared->poll(wait));
      KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::String>() == "drain this write");
    }
    const WebSocketHandoffWatermark boundary{writeInFlight ? 1u : 0u, 0};
    KJ_REQUIRE(prepared->wait(wait) == boundary);
    auto closing = client.ends[0]->close(1000, "close during pause");
    KJ_REQUIRE(closing.poll(wait), "a paused pump must read the next frame after draining its previous write");
    closing.wait(wait);
    auto receiving = worker.ends[1]->receive();
    KJ_REQUIRE(receiving.poll(wait), "close must resume the old transport without waiting for registry acknowledgment");
    const auto observed = receiving.wait(wait);
    KJ_REQUIRE(observed.get<kj::WebSocket::Close>().reason == "close during pause");
    KJ_REQUIRE(!relay.commitHandoff(4, boundary).has_value(), "a pending terminal frame must fence the offer");
    auto acknowledged = worker.ends[1]->close(1000, "close during pause");
    KJ_REQUIRE(client.ends[0]->receive().wait(wait).get<kj::WebSocket::Close>().code == 1000);
    acknowledged.wait(wait);
    running.wait(wait);
  }
}

void concurrentPolicyReports() {
  auto budget = std::make_shared<NativeExecutionByteBudget>(4096);
  auto reports = WebSocketPolicyReports::reserve(budget);
  KJ_REQUIRE(reports != nullptr);
  const auto reserved = budget->snapshot()[size_t(NativeExecutionBytes::INGRESS)];
  KJ_REQUIRE(reserved >= sizeof(WebSocketPolicyReports) + sizeof(WebSocketPolicyReports::Terminal));
  NativeExecutionByteCredit rest(budget, NativeExecutionBytes::INGRESS, budget->limit - reserved);
  KJ_REQUIRE(rest.isAcquired(), "close must work even with no remaining admission space");
  constexpr uint64_t count = 4096;
  const auto origin = kj::origin<kj::TimePoint>();
  std::promise<void> ready;
  auto reader = std::async(std::launch::async, [&] {
    ready.set_value();
    uint64_t last = 0;
    for (uint64_t i = 0; i < count; ++i) {
      auto frame = reports->publishedFrame();
      KJ_REQUIRE(frame.sequence >= last && frame.observedAt == origin + frame.sequence * kj::NANOSECONDS);
      last = frame.sequence;
      if (auto end = reports->publishedEnd()) {
        KJ_REQUIRE(end->toWorker == count && reports->publishedThrough() == count);
        break;
      }
    }
  });
  ready.get_future().wait();
  for (uint64_t i = 1; i <= count; ++i) {
    KJ_REQUIRE(reports->publish({i, origin + i * kj::NANOSECONDS}));
  }
  WebSocketPolicyReports::Terminal final{origin + count * kj::NANOSECONDS, false, 1000, count};
  final.reason.fill('z');
  final.reason.back() = 0;
  KJ_REQUIRE(reports->close(final));
  reader.get();
  const auto* snapshot = reports->publishedEnd();
  KJ_REQUIRE(snapshot != nullptr && snapshot->reason == final.reason);
  auto terminal = reports->takeTerminal();
  KJ_REQUIRE(terminal.has_value() && terminal->toWorker == count);
  KJ_REQUIRE(!reports->close({origin, true}) && !reports->takeTerminal());
  KJ_REQUIRE(reports->publishedEnd() == snapshot && snapshot->code == 1000 && snapshot->reason == final.reason);
}

void relayCoalescedObservation(kj::WaitScope& wait) {
  concurrentPolicyReports();
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
  using Reports = WebSocketPolicyReports;
  KJ_REQUIRE(Reports::reserve(std::make_shared<NativeExecutionByteBudget>(0)) == nullptr);
  auto budget = std::make_shared<NativeExecutionByteBudget>(4096);
  auto reports = Reports::reserve(budget);
  KJ_REQUIRE(reports != nullptr);
  OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false,
      {.message = [&](WebSocketFrameObservation frame) { KJ_REQUIRE(reports->publish(frame)); }});
  auto running = transport.run();
  const auto reserved = budget->snapshot();
  const auto start = timer.now();
  for (uint64_t frame = 1; frame <= 128; ++frame) {
    timer.advanceTo(start + frame * kj::MILLISECONDS);
    client.ends[0]->send("inbound"_kj).wait(wait);
    KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::String>() == "inbound");
    auto reply = worker.ends[1]->send("outbound"_kj);
    KJ_REQUIRE(client.ends[0]->receive().wait(wait).get<kj::String>() == "outbound");
    reply.wait(wait);
  }
  auto latest = reports->acceptingSnapshot();
  KJ_REQUIRE(latest.latest.sequence == 128 && latest.latest.observedAt == timer.now() && !latest.closed);
  KJ_REQUIRE(budget->snapshot() == reserved && reports->publishedThrough() == 128);
  const auto debit = reports->publishedFrame();
  KJ_REQUIRE(debit.sequence == latest.latest.sequence && debit.observedAt == latest.latest.observedAt);
  KJ_REQUIRE(reports->publishedEnd() == nullptr);
  auto closing = client.ends[0]->close(1000, "done");
  KJ_REQUIRE(worker.ends[1]->receive().wait(wait).get<kj::WebSocket::Close>().code == 1000);
  closing.wait(wait);
  auto acknowledged = worker.ends[1]->close(1000, "done");
  KJ_REQUIRE(client.ends[0]->receive().wait(wait).get<kj::WebSocket::Close>().code == 1000);
  acknowledged.wait(wait);
  running.wait(wait);

  KJ_REQUIRE(reports->close({timer.now(), false}) && !reports->close({timer.now(), true}));
  KJ_REQUIRE(!reports->publish({129, timer.now()}));
  auto closed = reports->acceptingSnapshot();
  KJ_REQUIRE(closed.closed && closed.latest.sequence == latest.latest.sequence);
  const auto terminal = reports->takeTerminal();
  KJ_REQUIRE(terminal.has_value() && !terminal->abandoned && !reports->takeTerminal());
  reports.reset();
  KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
}

void relayReceiveBudget(kj::AsyncIoContext& io) {
  struct Entropy final: kj::EntropySource {
    void generate(kj::ArrayPtr<kj::byte> bytes) override { memset(bytes.begin(), 0x65, bytes.size()); }
  } entropy;
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  auto budget = std::make_shared<NativeExecutionByteBudget>(64 * 1024);
  auto first = io.provider->newTwoWayPipe(), second = io.provider->newTwoWayPipe();
  auto firstClient = kj::newWebSocket(kj::mv(first.ends[0]), entropy);
  auto firstNode = kj::newWebSocket(kj::mv(first.ends[1]), kj::none);
  auto secondClient = kj::newWebSocket(kj::mv(second.ends[0]), entropy);
  auto secondNode = kj::newWebSocket(kj::mv(second.ends[1]), kj::none);
  GatedSocket firstWorker, secondWorker;
  uint64_t delivered = 0;
  auto observed = [&](WebSocketFrameObservation) { ++delivered; };
  OrdinaryWebSocketTransport relayA(timer, *firstNode, firstWorker, true, false,
      {.message = observed, .receiveBudget = budget});
  KJ_REQUIRE(secondNode->setReceiveAllocator(webSocketReceiveAllocator(budget)));
  OrdinaryWebSocketTransport relayB(timer, *secondNode, secondWorker, true, false,
      {.message = observed, .clientReceiveBudgeted = true});
  auto runA = relayA.run(), runB = relayB.run();
  const auto ingress = static_cast<size_t>(NativeExecutionBytes::INGRESS);
  KJ_REQUIRE(!runA.poll(wait) && !runB.poll(wait) && budget->snapshot()[ingress] == 0);

  auto payload = kj::heapArray<kj::byte>(24 * 1024);
  memset(payload.begin(), 0x25, payload.size());
  firstClient->send(payload.asPtr()).wait(wait);
  KJ_REQUIRE(!runA.poll(wait) && firstWorker.started.size() == 1 && delivered == 1);
  const auto held = budget->snapshot()[ingress];
  KJ_REQUIRE(held >= payload.size() * 2 && held <= budget->limit);

  auto close = secondClient->receive();
  auto sending = secondClient->send(payload.asPtr());
  auto closing = close.wait(wait);
  KJ_REQUIRE(closing.is<kj::WebSocket::Close>() && closing.get<kj::WebSocket::Close>().code == 1013 &&
      closing.get<kj::WebSocket::Close>().reason == "WebSocket frame capacity");
  KJ_REQUIRE(delivered == 1 && secondWorker.started.size() == 1 && secondWorker.started[0] == "close" &&
      relayB.state().cause == "frame-capacity" && budget->snapshot()[ingress] == held);
  secondWorker.release();
  firstWorker.release();
  KJ_REQUIRE(!runA.poll(wait) && budget->snapshot() == NativeExecutionByteBudget::Totals{});
  KJ_REQUIRE(firstWorker.finished.size() == 1 &&
      firstWorker.finished[0] == std::string(payload.size(), '%'));
}

// Finish the real 101 and destroy the HTTP server before blocking the Worker.
kj::Own<kj::WebSocket> detachClient(kj::AsyncIoContext& io, kj::TwoWayPipe& wire) {
  struct Service final: kj::HttpService {
    kj::Own<kj::WebSocket> socket;
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      kj::HttpHeaderTable table;
      auto handoff = KJ_REQUIRE_NONNULL(response.tryDetachWebSocket(kj::HttpHeaders(table)));
      socket = co_await handoff;
    }
  } service;
  kj::HttpHeaderTable table;
  kj::HttpServerSettings settings;
  settings.cancelHttpOnClientDisconnect = true;
  kj::HttpServer server(io.provider->getTimer(), table, service, settings);
  auto listening = server.listenHttp(kj::mv(wire.ends[1]));
  auto request = "GET /socket HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
      "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"_kj;
  auto& peer = *wire.ends[0];
  peer.write(request.asBytes()).wait(io.waitScope);
  std::string reply;
  while (!reply.ends_with("\r\n\r\n")) {
    kj::byte data[512];
    auto size = peer.tryRead(data, 1, sizeof(data)).wait(io.waitScope);
    KJ_REQUIRE(size > 0 && reply.size() + size <= sizeof(data));
    reply.append(reinterpret_cast<const char*>(data), size);
  }
  listening.wait(io.waitScope);
  KJ_REQUIRE(reply.starts_with("HTTP/1.1 101 ") && service.socket.get() != nullptr);
  return kj::mv(service.socket);
}

void relayDetachedDisconnect(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  for (bool native: {false, true}) {
    for (bool full: {false, true}) {
      auto wire = native ? io.provider->newTwoWayPipe() : kj::newTwoWayPipe();
      auto client = detachClient(io, wire);
      GatedSocket worker;
      auto budget = std::make_shared<NativeExecutionByteBudget>(4096);
      unsigned observed = 0, ended = 0;
      {
        OrdinaryWebSocketTransport relay(timer, *client, worker, true, false,
            {.message = [&](WebSocketFrameObservation) { ++observed; },
              .propagateAbruptClose = true, .receiveBudget = budget});
        auto running = relay.runOwned().then([&] { ++ended; });
        // A has reached the Worker. On full abort B is queued behind A in
        // the same input buffer and has never been offered to the Worker.
        const kj::byte frames[] = {0x81, 0x81, 1, 2, 3, 4, 'A' ^ 1, 0x81, 0x81, 5, 6, 7, 8, 'B' ^ 5};
        wire.ends[0]->write(kj::arrayPtr(frames, full ? sizeof(frames) : sizeof(frames) / 2)).wait(wait);
        timer.timeoutAfter(kj::SECONDS, worker.waitForWrite()).wait(wait);
        KJ_REQUIRE(worker.writing() && observed == 1 && !running.poll(wait));
        KJ_REQUIRE(budget->snapshot()[size_t(NativeExecutionBytes::INGRESS)] > 0);
        if (full) {
          wire.ends[0] = nullptr;
          timer.timeoutAfter(kj::SECONDS, client->whenAborted()).wait(wait);
        } else {
          wire.ends[0]->shutdownWrite();
          KJ_REQUIRE(!running.poll(wait) && worker.writing() && !relay.state().outerBroken,
              "read EOF overtook the final Worker delivery");
          worker.release();
        }
        timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
        KJ_REQUIRE(relay.state().toWorker == 1 && relay.state().outerBroken && relay.closeCode() == 1006);
        KJ_REQUIRE(relay.state().cause == "ingress-lost" && !relay.state().innerBroken);
      }
      KJ_REQUIRE(!worker.writing() && !worker.reading);
      if (full) {
        worker.release();  // A late acknowledgement must not admit B.
        kj::evalLater([] {}).wait(wait);
        KJ_REQUIRE(worker.finished.empty());
      } else {
        KJ_REQUIRE(worker.finished.size() == 1 && worker.finished[0] == "A");
      }
      KJ_REQUIRE(worker.aborts == 1 && ended == 1 && observed == 1 && worker.started.size() == 1);
      KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
    }
  }
}

void relayFragmentBudget(kj::AsyncIoContext& io) {
  auto wire = io.provider->newTwoWayPipe();
  auto connection = kj::newWebSocket(kj::mv(wire.ends[1]), kj::none);
  GatedSocket worker;
  auto budget = std::make_shared<NativeExecutionByteBudget>(1024);
  OrdinaryWebSocketTransport relay(io.provider->getTimer(), *connection, worker, true, false,
      {.receiveBudget = budget});
  auto running = relay.run();
  auto& wait = io.waitScope;
  KJ_REQUIRE(!running.poll(wait));
  // A masked binary fragment and its final continuation on the local pipe.
  const kj::byte first[] = {0x02, 0x84, 0x11, 0x22, 0x33, 0x44,
      'a' ^ 0x11, 'b' ^ 0x22, 'c' ^ 0x33, 'd' ^ 0x44};
  const kj::byte last[] = {0x80, 0x84, 0x55, 0x66, 0x77, 0x88,
      'e' ^ 0x55, 'f' ^ 0x66, 'g' ^ 0x77, 'h' ^ 0x88};
  const auto ingress = static_cast<size_t>(NativeExecutionBytes::INGRESS);
  wire.ends[0]->write(kj::arrayPtr(first, sizeof(first))).wait(wait);
  KJ_REQUIRE(!running.poll(wait) && worker.started.empty());
  const auto fragment = budget->snapshot()[ingress];
  KJ_REQUIRE(fragment > 0, "a pending fragment must already be charged");
  wire.ends[0]->write(kj::arrayPtr(last, sizeof(last))).wait(wait);
  KJ_REQUIRE(!running.poll(wait) && worker.started.size() == 1 && worker.started[0] == "binary");
  const auto message = budget->snapshot()[ingress];
  KJ_REQUIRE(message > fragment && budget->peak()[ingress] >= fragment + message,
      "the assembly buffer must be charged while the previous fragment is still owned");
  worker.release();
  KJ_REQUIRE(!running.poll(wait) && worker.finished.size() == 1 && worker.finished[0] == "abcdefgh");
  KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
}

void relayNativePipeBudget(kj::WaitScope& wait) {
  constexpr auto ingress = static_cast<size_t>(NativeExecutionBytes::INGRESS);
  constexpr auto frameCapacity = OrdinaryWebSocketTransport::FRAME_CAPACITY_REASON;
  constexpr auto payload = "data"_kj;
  for (bool senderFirst: {false, true}) {
    for (bool text: {false, true}) {
      for (bool refused: {false, true}) {
        auto pipe = kj::newWebSocketPipe();
        auto budget = std::make_shared<NativeExecutionByteBudget>(refused ? 1 : 16);
        auto allocator = [budget](size_t bytes) -> kj::Maybe<kj::Array<kj::byte>> {
          auto credit = kj::heap<NativeExecutionByteCredit>(budget, NativeExecutionBytes::INGRESS, bytes);
          if (!credit->isAcquired()) return kj::none;
          return kj::heapArray<kj::byte>(bytes).attach(kj::mv(credit));
        };
        auto send = [&] {
          return text ? pipe.ends[0]->send(payload.asArray()) : pipe.ends[0]->send(payload.asBytes());
        };
        kj::Promise<void> writing = nullptr;
        kj::Promise<kj::WebSocket::Message> reading = nullptr;
        if (senderFirst) {
          writing = send();
          KJ_REQUIRE(!writing.poll(wait));
          // Native readiness can already be queued when the receiver starts.
          KJ_REQUIRE(pipe.ends[1]->setReceiveAllocator(kj::mv(allocator)));
          reading = pipe.ends[1]->receive();
        } else {
          KJ_REQUIRE(pipe.ends[1]->setReceiveAllocator(kj::mv(allocator)));
          reading = pipe.ends[1]->receive();
          KJ_REQUIRE(!reading.poll(wait));
          writing = send();
        }
        if (refused) {
          auto readFailure = kj::runCatchingExceptions([&] { reading.wait(wait); });
          auto writeFailure = kj::runCatchingExceptions([&] { writing.wait(wait); });
          KJ_REQUIRE(readFailure != kj::none && writeFailure != kj::none);
          for (auto* error: {&KJ_ASSERT_NONNULL(readFailure), &KJ_ASSERT_NONNULL(writeFailure)}) {
            KJ_REQUIRE(error->getType() == kj::Exception::Type::OVERLOADED &&
                error->getDescription() == frameCapacity);
          }
        } else {
          auto message = reading.wait(wait);
          writing.wait(wait);
          KJ_REQUIRE(budget->snapshot()[ingress] == payload.size() + size_t(text));
          if (text) {
            KJ_REQUIRE(message.get<kj::String>() == payload);
          } else {
            const auto received = message.get<kj::Array<kj::byte>>().asChars();
            KJ_REQUIRE(std::string_view(received.begin(), received.size()) == "data");
          }
        }
        KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
      }
    }
  }
}

// Use the real native framing on both sides. A locally resolved offer
// must bypass the extra pair of complete-message RPCs, exactly once.
IngressWorkerSocket::Call::Endpoint localPair(kj::HttpHeaderTable& table, capnp::WebSocket::Client worker,
    bool paired) {
  if (!paired) return KJ_ASSERT_NONNULL(IngressWorkerSocket::bind(kj::HttpHeaders(table), kj::mv(worker)));
  auto transport = std::make_shared<native::BulkTransport>(kj::none,
      [](size_t size, bool) -> kj::Own<void> { return kj::heap<size_t>(size); });
  native::WireSocket::Client up = kj::heap<native::SocketReceiver>(kj::mv(worker), transport);
  auto sender = kj::refcounted<native::SocketSender>(kj::mv(up), transport);
  auto offer = sender->offer();
  auto endpoint = KJ_ASSERT_NONNULL(IngressWorkerSocket::bind(kj::HttpHeaders(table), kj::cp(offer)));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { native::SocketSender::claim(offer); }) != kj::none);
  auto down = sender->finish(kj::mv(endpoint.receiver)).castAs<native::WireSocket>();
  endpoint.receiver = kj::refcounted<native::SocketSender>(kj::mv(down), transport);
  return endpoint;
}

void nativeIngressEvents(kj::WaitScope& wait, bool paired) {
  using namespace coworkerd;
  struct Up final: capnp::WebSocket::Server {
    kj::Promise<void> close(CloseContext) override { return kj::READY_NOW; }
  };
  kj::HttpHeaderTable table;
  kj::HttpHeaders managed(table);
  managed.addPtrPtr("X-Coworkerd-Managed-Socket", "handoff:1");
  KJ_REQUIRE(IngressWorkerSocket::bind(managed, kj::heap<Up>()) == kj::none);
  enum Case { TEXT, BINARY, CANCELED, EARLY_CANCEL, LOST, REFUSED, WRITER_LOST, EARLY_CLOSE };
  for (auto scenario: {TEXT, BINARY, CANCELED, EARLY_CANCEL, LOST, REFUSED, WRITER_LOST, EARLY_CLOSE}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe();
    auto budget = std::make_shared<NativeExecutionByteBudget>(scenario == REFUSED ? 1 : 4096);
    auto endpoint = localPair(table, kj::heap<Up>(), paired);
    auto& down = endpoint.receiver;
    auto frame = [&]() -> kj::Promise<void> {
      if (scenario == EARLY_CLOSE) {
        auto req = down.closeRequest();
        req.setCode(1000);
        req.setReason("bye");
        return req.sendIgnoringResult();
      }
      if (scenario == BINARY) {
        auto req = down.sendDataRequest();
        req.setData("test"_kj.asBytes());
        return req.send();
      }
      auto req = down.sendTextRequest();
      req.setText("test");
      return req.send();
    };
    kj::Promise<void> writing = nullptr;
    if (scenario == LOST) {
      down = nullptr;
    } else {
      writing = frame();
      KJ_REQUIRE(!writing.poll(wait), "an early frame must wait for the 101");
    }
    if (scenario == EARLY_CANCEL) {
      endpoint.socket = nullptr;
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writing.wait(wait); }) != kj::none);
      continue;
    }
    {
      OrdinaryWebSocketTransport relay(timer, *client.ends[1], *endpoint.socket, true, false,
          {.propagateAbruptClose = true, .receiveBudget = budget, .budgetWorkerReceive = true});
      if (scenario == LOST) relay.innerSettled(true);
      auto running = relay.run();
      if (scenario == TEXT || scenario == BINARY || scenario == CANCELED || scenario == WRITER_LOST) {
        KJ_REQUIRE(!writing.poll(wait) && relay.state().toClient == 1,
            "a slow public writer must withhold the worker's acknowledgement");
        KJ_REQUIRE(budget->snapshot()[size_t(NativeExecutionBytes::INGRESS)] >= 8);
        if (scenario == CANCELED) {
          running = nullptr;
          KJ_REQUIRE(kj::runCatchingExceptions([&] { writing.wait(wait); }) != kj::none);
        } else if (scenario == WRITER_LOST) {
          client.ends[0]->abort();
          KJ_REQUIRE(kj::runCatchingExceptions([&] { writing.wait(wait); }) != kj::none);
          running.wait(wait);
          KJ_REQUIRE(relay.state().outerBroken);
        } else {
          {
            auto data = client.ends[0]->receive().wait(wait);
            if (scenario == TEXT) { KJ_REQUIRE(data.get<kj::String>() == "test"); }
            else { KJ_REQUIRE(data.get<kj::Array<kj::byte>>().asPtr() == "test"_kj.asBytes()); }
          }
          writing.wait(wait);
          KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
          auto req = down.closeRequest();
          req.setCode(1000);
          req.setReason("bye");
          req.sendIgnoringResult().wait(wait);
        }
      } else if (scenario == REFUSED) {
        auto failure = KJ_REQUIRE_NONNULL(kj::runCatchingExceptions([&] { writing.wait(wait); }));
        KJ_REQUIRE(webSocketFrameCapacityExceeded(failure));
      } else if (scenario == EARLY_CLOSE) {
        writing.wait(wait);
      }
      if (scenario != CANCELED && scenario != WRITER_LOST) {
        auto message = client.ends[0]->receive().wait(wait);
        auto& close = message.get<kj::WebSocket::Close>();
        if (scenario == LOST) { KJ_REQUIRE(close.code == 1011 && close.reason == "RESULT_UNCERTAIN"); }
        else if (scenario == REFUSED) { KJ_REQUIRE(close.code == 1013 && close.reason == WEBSOCKET_FRAME_CAPACITY_REASON); }
        else { KJ_REQUIRE(close.code == 1000 && close.reason == "bye"); }
        client.ends[0]->close(close.code, close.reason).wait(wait);
        running.wait(wait);
        KJ_REQUIRE(relay.state().outerClosed);
      }
    }
    KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
  }
}

void ownedRegistrations(kj::WaitScope& wait) {
  AcceptingWebSocketReports registrations;
  auto budget = std::make_shared<NativeExecutionByteBudget>(64u << 10);
  for (auto id: {"one", "two", "other"}) {
    registrations.open(id, WebSocketPolicyReports::reserve(budget));
  }
  unsigned released = 0;
  auto owner = [&]() { return kj::heap(kj::defer([&] { ++released; })); };
  auto& one = registrations.adopt("one", owner());
  registrations.adopt("two", owner());
  KJ_REQUIRE(kj::runCatchingExceptions([&] { registrations.adopt("one", kj::heap<int>(0)); }) != kj::none);
  auto drained = registrations.whenDrained();
  KJ_REQUIRE(!drained.poll(wait));
  registrations.close(one);
  registrations.close("one");
  KJ_REQUIRE(!registrations.capture("one") && registrations.capture("two"));
  KJ_REQUIRE(released == 1 && !drained.poll(wait));
  registrations.stopOwned();
  drained.wait(wait);
  KJ_REQUIRE(released == 2 && !registrations.capture("two") && registrations.capture("other"));
  registrations.close("other");
  KJ_REQUIRE(registrations.empty() && registrations.whenDrained().poll(wait));
}

void nativeIngressReads(kj::WaitScope& wait, bool owned, bool paired) {
  struct LocalEnd final: OrdinaryWebSocketTransport::Completion {
    kj::PromiseFulfillerPair<void> signal = kj::newPromiseAndFulfiller<void>();
    unsigned calls = 0;
    void transportEnded() override {
      ++calls;
      KJ_REQUIRE(calls == 1);
      signal.fulfiller->fulfill();
    }
  };
  struct Up final: capnp::WebSocket::Server {
    Up(std::vector<std::string>& frames, kj::Promise<void> gate, kj::Promise<void> receipt)
        : frames(frames), gate(kj::mv(gate)), receipt(kj::mv(receipt)) {}
    kj::Promise<void> sendText(SendTextContext context) override {
      auto text = context.getParams().getText();
      frames.emplace_back(text.begin(), text.size());
      if (frames.size() == 1) return kj::mv(gate);
      return kj::READY_NOW;
    }
    kj::Promise<void> sendData(SendDataContext context) override {
      auto bytes = context.getParams().getData().asChars();
      frames.emplace_back(bytes.begin(), bytes.size());
      return kj::READY_NOW;
    }
    kj::Promise<void> close(CloseContext context) override {
      frames.push_back("close:" + std::to_string(context.getParams().getCode()));
      return kj::mv(receipt);
    }
    std::vector<std::string>& frames;
    kj::Promise<void> gate, receipt;
  };
  enum Case { DUPLEX, HELD_CLIENT_FIRST, HELD_WORKER_FIRST, DRAIN, CANCEL_READ, CANCEL_WRITE, READ_FAILED, WRITE_FAILED, POLICY_FAILED, CAPACITY };
  kj::HttpHeaderTable table;
  if (owned) for (bool fullDisconnect: {false, true}) {
    // Use the real decoder. A WebSocket pipe parks the next read on the gate
    // and cannot expose a transport EOF while a delivery is still pending.
    auto wire = kj::newTwoWayPipe();
    auto client = kj::newWebSocket(kj::mv(wire.ends[1]), kj::none);
    auto budget = std::make_shared<NativeExecutionByteBudget>(4096);
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto gate = kj::newPromiseAndFulfiller<void>();
    std::vector<std::string> frames;
    auto endpoint = localPair(table, kj::heap<Up>(frames, kj::mv(gate.promise), kj::READY_NOW), paired);
    auto& worker = KJ_ASSERT_NONNULL(kj::dynamicDowncastIfAvailable<IngressWorkerSocket>(*endpoint.socket));
    LocalEnd end;
    OrdinaryWebSocketTransport relay(timer, *client, worker, true, false,
        {.propagateAbruptClose = true, .receiveBudget = budget, .budgetWorkerReceive = true});
    relay.startOwned(worker, end);
    auto stop = kj::defer([&] { relay.stopOwned(); });
    const kj::byte framesOnWire[] = {0x81, 0x81, 1, 2, 3, 4, 'A' ^ 1, 0x81, 0x81, 5, 6, 7, 8, 'B' ^ 5};
    // With a full disconnect the decoder is parked on B, waiting for A's receipt.
    wire.ends[0]->write(kj::arrayPtr(framesOnWire, fullDisconnect ? sizeof(framesOnWire)
        : sizeof(framesOnWire) / 2)).wait(wait);
    KJ_REQUIRE(!end.signal.promise.poll(wait) && frames.size() == 1 && frames[0] == "A");
    KJ_REQUIRE(budget->snapshot()[size_t(NativeExecutionBytes::INGRESS)] > 0);
    if (fullDisconnect) {
      wire.ends[0] = nullptr;
      KJ_REQUIRE(end.signal.promise.poll(wait), "a blocked delivery hid the full disconnect");
    } else {
      wire.ends[0]->shutdownWrite();  // No WebSocket Close.
      KJ_REQUIRE(!end.signal.promise.poll(wait) && !relay.state().outerBroken && gate.fulfiller->isWaiting(),
          "transport EOF overtook a pending Worker delivery");
      gate.fulfiller->fulfill();
      KJ_REQUIRE(end.signal.promise.poll(wait), "deferred EOF lost after successful delivery");
    }
    end.signal.promise.wait(wait);
    relay.drainOwned().wait(wait);
    if (fullDisconnect) {
      relay.stopOwned();
      gate.fulfiller->fulfill();
      kj::evalLater([] {}).wait(wait);
    }
    KJ_REQUIRE(end.calls == 1 && frames.size() == 1 && relay.state().toWorker == 1);
    KJ_REQUIRE(relay.state().outerBroken && !relay.state().innerBroken && relay.state().cause == "ingress-lost");
    KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
  }
  for (auto scenario: {DUPLEX, HELD_CLIENT_FIRST, HELD_WORKER_FIRST, DRAIN, CANCEL_READ, CANCEL_WRITE, READ_FAILED, WRITE_FAILED, POLICY_FAILED, CAPACITY}) {
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe();
    auto budget = std::make_shared<NativeExecutionByteBudget>(scenario == CAPACITY ? 1 : 4096);
    auto gate = kj::newPromiseAndFulfiller<void>();
    std::vector<std::string> frames;
    auto receipt = kj::newPromiseAndFulfiller<void>();
    const bool held = scenario == HELD_CLIENT_FIRST || scenario == HELD_WORKER_FIRST;
    if (!held) receipt.fulfiller->fulfill();
    auto endpoint = localPair(table, kj::heap<Up>(frames, kj::mv(gate.promise), kj::mv(receipt.promise)), paired);
    uint64_t observed = 0;
    auto observe = [&](WebSocketFrameObservation frame) {
      ++observed;
      KJ_REQUIRE(frame.sequence == observed);
      if (scenario == POLICY_FAILED) KJ_FAIL_REQUIRE("injected ingress observation error");
    };
    auto workerClose = [&] {
      auto req = endpoint.receiver.closeRequest();
      req.setCode(1000);
      req.setReason("ack");
      req.sendIgnoringResult().wait(wait);
    };
    {
      // The public decoder can already hold a frame when the 101 commits.
      auto first = client.ends[0]->send("first"_kj);
      OrdinaryWebSocketTransport relay(timer, *client.ends[1], *endpoint.socket, true, false,
          {.message = observe, .propagateAbruptClose = true, .receiveBudget = budget, .budgetWorkerReceive = true});
      LocalEnd end;
      auto run = [&]() -> kj::Promise<void> {
        if (!owned) return relay.run();
        auto& wire = KJ_ASSERT_NONNULL(kj::dynamicDowncastIfAvailable<IngressWorkerSocket>(*endpoint.socket));
        relay.startOwned(wire, end);
        return end.signal.promise.then([&] { return relay.drainOwned(); })
            .attach(kj::defer([&] { relay.stopOwned(); }));
      };
      auto running = run();
      if (scenario == CAPACITY) {
        auto failure = KJ_REQUIRE_NONNULL(kj::runCatchingExceptions([&] { first.wait(wait); }));
        KJ_REQUIRE(webSocketFrameCapacityExceeded(failure));
        auto close = client.ends[0]->receive().wait(wait);
        KJ_REQUIRE(close.get<kj::WebSocket::Close>().code == 1013 && observed == 0);
        workerClose();
        running.wait(wait);
        KJ_REQUIRE(relay.state().cause == "frame-capacity");
      } else if (scenario == POLICY_FAILED) {
        first.wait(wait);
        KJ_REQUIRE(!running.poll(wait) && observed == 1 && frames.empty());
        workerClose();
        client.ends[0]->receive().wait(wait);
        auto failure = KJ_REQUIRE_NONNULL(kj::runCatchingExceptions([&] { running.wait(wait); }));
        KJ_REQUIRE(failure.getDescription().contains("injected ingress observation error"));
      } else {
        first.wait(wait);
        KJ_REQUIRE(!running.poll(wait) && frames.size() == 1 && frames[0] == "first" && observed == 1);
        KJ_REQUIRE(budget->snapshot()[size_t(NativeExecutionBytes::INGRESS)] > 0);
        if (held) {
          gate.fulfiller->fulfill();
          const bool workerFirst = scenario == HELD_WORKER_FIRST;
          if (!workerFirst) client.ends[0]->close(1000, "done").wait(wait);
          workerClose();
          auto close = client.ends[0]->receive().wait(wait);
          KJ_REQUIRE(close.get<kj::WebSocket::Close>().reason == "ack");
          auto eof = client.ends[0]->receive();
          if (workerFirst) {
            KJ_REQUIRE(!eof.poll(wait), "FIN before the client's Close");
            client.ends[0]->close(1000, "done").wait(wait);
          }
          KJ_REQUIRE(!running.poll(wait) && frames.back() == "close:1000");
          KJ_REQUIRE(eof.poll(wait) == owned, "only an owned client's handshake is independent of the receipt");
          if (owned) {
            auto error = KJ_REQUIRE_NONNULL(kj::runCatchingExceptions([&] { eof.wait(wait); }));
            KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
          }
          receipt.fulfiller->fulfill();
          running.wait(wait);
        } else if (scenario == WRITE_FAILED) {
          relay.innerSettled(true);
          gate.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "worker write failed"));
          auto close = client.ends[0]->receive().wait(wait);
          KJ_REQUIRE(close.get<kj::WebSocket::Close>().code == 1011 && relay.state().innerBroken);
          endpoint.receiver = nullptr;
          running.wait(wait);
        } else if (scenario == DRAIN) {
          relay.goAway("drain");
          auto close = client.ends[0]->receive().wait(wait);
          KJ_REQUIRE(close.get<kj::WebSocket::Close>().code == 1001 && frames.size() == 1);
          gate.fulfiller->fulfill();
          KJ_REQUIRE(!running.poll(wait) && frames.size() == 2 && frames[1] == "close:1001");
          client.ends[0]->close(1001, "ack").wait(wait);
          workerClose();
          running.wait(wait);
          KJ_REQUIRE(relay.state().cause == "drain" && frames.size() == 2);
          KJ_REQUIRE(!relay.state().publicCloseWritten, "a repeated close did not write another frame");
        } else if (scenario == READ_FAILED) {
          gate.fulfiller->fulfill();
          KJ_REQUIRE(!running.poll(wait));
          client.ends[0]->disconnect();
          running.wait(wait);
          KJ_REQUIRE(relay.state().outerBroken && relay.state().cause == "ingress-lost");
        } else if (scenario == CANCEL_READ || scenario == CANCEL_WRITE) {
          if (scenario == CANCEL_READ) {
            gate.fulfiller->fulfill();
            KJ_REQUIRE(!running.poll(wait));
          }
          running = nullptr;
          if (scenario == CANCEL_WRITE) gate.fulfiller->fulfill();
          auto after = client.ends[0]->send("after"_kj);
          KJ_REQUIRE(!after.poll(wait) && observed == 1, "a canceled reader was rearmed");
        } else {
          auto second = client.ends[0]->send("second"_kj.asBytes());
          KJ_REQUIRE(!second.poll(wait) && observed == 1, "read past a blocked worker write");
          auto reply = endpoint.receiver.sendTextRequest();
          reply.setText("reverse");
          auto writing = reply.send();
          auto message = client.ends[0]->receive().wait(wait);
          KJ_REQUIRE(message.get<kj::String>() == "reverse" && !second.poll(wait));
          writing.wait(wait);
          gate.fulfiller->fulfill();
          second.wait(wait);
          for (unsigned i = 0; i < 64; ++i) client.ends[0]->send("next"_kj).wait(wait);
          client.ends[0]->close(1000, "done").wait(wait);
          workerClose();
          KJ_REQUIRE(!running.poll(wait) && !relay.state().publicCloseWritten,
              "the public close is still blocked on its reader");
          auto close = client.ends[0]->receive().wait(wait);
          KJ_REQUIRE(close.get<kj::WebSocket::Close>().reason == "ack");
          running.wait(wait);
          KJ_REQUIRE(relay.state().publicCloseWritten == owned);
          KJ_REQUIRE(observed == 66 && relay.state().toWorker == 66 && relay.state().toClient == 1);
          KJ_REQUIRE(frames.size() == 67 && frames[1] == "second" && frames.back() == "close:1000");
        }
      }
    }
    KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
  }
}

void relayFailure(kj::WaitScope& wait) {
  {
    // The worker can finish before the transport starts. No settlement waiter exists yet.
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false, {});
    transport.innerSettled(true);
    auto running = transport.run();
    worker.ends[1]->abort();
    auto result = client.ends[0]->receive();
    KJ_REQUIRE(result.poll(wait), "an earlier worker settlement should not wait for a deadline");
    auto frame = result.wait(wait);
    KJ_REQUIRE(frame.get<kj::WebSocket::Close>().reason == "RESULT_UNCERTAIN");
    client.ends[0]->close(1011, "acknowledged").wait(wait);
    running.wait(wait);
  }
  {
    // A failing policy hook must reach run() once the other direction completes.
    kj::TimerImpl timer(kj::origin<kj::TimePoint>());
    auto client = kj::newWebSocketPipe(), worker = kj::newWebSocketPipe();
    OrdinaryWebSocketTransport transport(timer, *client.ends[1], *worker.ends[0], true, false,
        {.message = [](WebSocketFrameObservation) { KJ_FAIL_REQUIRE("injected policy error"); }});
    auto running = transport.run();
    client.ends[0]->send("fail"_kj).wait(wait);
    KJ_REQUIRE(!running.poll(wait));
    auto close = worker.ends[1]->close(1000, "finish");
    client.ends[0]->receive().wait(wait);
    close.wait(wait);
    auto error = KJ_REQUIRE_NONNULL(kj::runCatchingExceptions([&] { running.wait(wait); }));
    KJ_REQUIRE(error.getDescription().contains("injected policy error"));
  }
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
  if (mode == "peer-transfer") { peerTransfer(io); peerSplice(io); }
  else if (mode == "writer") writer(io.waitScope);
  else if (mode == "managed-handoff-read") managedHandoffRead(io.waitScope);
  else if (mode == "handoff-read") handoffRead(io.waitScope);
  else if (mode == "detach") detach(io.waitScope);
  else if (mode == "relay-duplex") relayDuplex(io.waitScope);
  else if (mode == "relay-close") relayClose(io.waitScope);
  else if (mode == "relay-handoff-terminal") relayHandoffTerminal(io.waitScope);
  else if (mode == "relay-handoff-pause") relayHandoffPause(io.waitScope);
  else if (mode == "relay-coalesced-observation") relayCoalescedObservation(io.waitScope);
  else if (mode == "relay-receive-budget") {
    relayReceiveBudget(io);
    relayFragmentBudget(io);
    relayDetachedDisconnect(io);
  }
  else if (mode == "relay-native-pipe-budget") {
    relayNativePipeBudget(io.waitScope);
    ownedRegistrations(io.waitScope);
    for (bool paired: {false, true}) {
      nativeIngressEvents(io.waitScope, paired);
      nativeIngressReads(io.waitScope, false, paired);
      nativeIngressReads(io.waitScope, true, paired);
    }
  }
  else if (mode == "relay-failure") relayFailure(io.waitScope);
  else if (mode == "relay-remote-limit") relayRemoteLimit(io.waitScope);
  else KJ_FAIL_REQUIRE("unknown case", mode.c_str());
}
