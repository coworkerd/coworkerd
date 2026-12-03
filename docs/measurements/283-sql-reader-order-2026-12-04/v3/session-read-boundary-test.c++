// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#include "session-read-boundary.h"

#include <workerd/threaded/session-read-boundary-test.capnp.h>

#include <capnp/message.h>
#include <capnp/rpc-twoparty.h>
#include <capnp/rpc.capnp.h>
#include <capnp/rpc.h>
#include <kj/async-io.h>
#include <kj/test.h>

namespace workerd::threaded {
namespace {
class FakeStream final: public capnp::MessageStream {
 public:
  unsigned reads = 0;
  unsigned writes = 0;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> completion;
  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(
      kj::ArrayPtr<kj::OwnFd>, capnp::ReaderOptions, kj::ArrayPtr<capnp::word>) override {
    ++reads;
    return kj::Maybe<capnp::MessageReaderAndFds>(kj::none);
  }
  kj::Promise<void> writeMessage(
      kj::ArrayPtr<const int>, kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>) override {
    ++writes;
    auto gate = kj::newPromiseAndFulfiller<void>();
    completion = kj::mv(gate.fulfiller);
    return kj::mv(gate.promise);
  }
  kj::Promise<void> writeMessages(
      kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>>) override {
    return writeMessage(nullptr, nullptr);
  }
  kj::Maybe<int> getSendBufferSize() override {
    return 4096;
  }
  kj::Promise<void> end() override {
    return kj::READY_NOW;
  }
};

KJ_TEST("session read yields to an idle-queue write and waits for socket completion") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  bool queued = true;
  SessionReadBoundary boundary(stream, [&] { return queued; });
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  auto flush = kj::evalLast([&] {
    queued = false;
    return boundary.writeMessage(nullptr, nullptr);
  }).eagerlyEvaluate(nullptr);
  KJ_EXPECT(!read.poll(wait));
  KJ_EXPECT(stream.writes == 1 && stream.reads == 0);
  KJ_ASSERT_NONNULL(stream.completion)->fulfill();
  flush.wait(wait);
  KJ_EXPECT(read.wait(wait) == kj::none);
  KJ_EXPECT(stream.reads == 1);
  KJ_EXPECT(boundary.getSendBufferSize() == 4096);
}

KJ_TEST("continuous queued output holds each read for only one slow write") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  SessionReadBoundary boundary(stream, [] { return true; });
  // Each message stands for a new incoming call or Finish. The producer never
  // empties its queue; completion is controlled to simulate a slow peer.
  for (unsigned message = 0; message < 8; ++message) {
    auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
    auto write = kj::evalLast([&] {
      return boundary.writeMessage(nullptr, nullptr);
    }).eagerlyEvaluate(nullptr);
    KJ_EXPECT(!read.poll(wait));
    KJ_EXPECT(stream.writes == message + 1 && stream.reads == message);
    KJ_ASSERT_NONNULL(stream.completion)->fulfill();
    write.wait(wait);
    KJ_EXPECT(read.wait(wait) == kj::none);
    KJ_EXPECT(stream.reads == message + 1);
  }
}

KJ_TEST("session write failure rejects blocked and future reads") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  SessionReadBoundary boundary(stream, [] { return false; });
  auto write = boundary.writeMessage(nullptr, nullptr).eagerlyEvaluate(nullptr);
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  KJ_EXPECT(!read.poll(wait));
  KJ_ASSERT_NONNULL(stream.completion)->reject(KJ_EXCEPTION(DISCONNECTED, "broken socket"));
  KJ_EXPECT_THROW_MESSAGE("broken socket", write.wait(wait));
  KJ_EXPECT_THROW_MESSAGE("broken socket", read.wait(wait));
  KJ_EXPECT_THROW_MESSAGE(
      "broken socket", boundary.tryReadMessage(nullptr, {}, nullptr).wait(wait));
  KJ_EXPECT(stream.reads == 0);
}

KJ_TEST("canceling a blocked session read does not consume the next message") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  bool queued = true;
  SessionReadBoundary boundary(stream, [&] { return queued; });
  {
    auto canceled = boundary.tryReadMessage(nullptr, {}, nullptr);
    KJ_EXPECT(!canceled.poll(wait));
  }
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  queued = false;
  auto write = boundary.writeMessage(nullptr, nullptr).eagerlyEvaluate(nullptr);
  KJ_ASSERT_NONNULL(stream.completion)->fulfill();
  write.wait(wait);
  KJ_EXPECT(read.wait(wait) == kj::none && stream.reads == 1);
}
KJ_TEST("dropping an unsettled write rejects a surviving held read") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  SessionReadBoundary boundary(stream, [] { return false; });
  kj::Maybe<kj::Promise<void>> write =
      boundary.writeMessage(nullptr, nullptr).eagerlyEvaluate(nullptr);
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  KJ_EXPECT(!read.poll(wait));
  write = kj::none;
  KJ_EXPECT_THROW_MESSAGE("session write canceled", read.wait(wait));
  KJ_EXPECT_THROW_MESSAGE(
      "session write canceled", boundary.tryReadMessage(nullptr, {}, nullptr).wait(wait));
}

KJ_TEST("two sessions start both idle-queue flushes before either slow write settles") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream a, b;
  SessionReadBoundary first(a, [] { return true; }), second(b, [] { return true; });
  auto readA = first.tryReadMessage(nullptr, {}, nullptr);
  auto readB = second.tryReadMessage(nullptr, {}, nullptr);
  auto writeA =
      kj::evalLast([&] { return first.writeMessage(nullptr, nullptr); }).eagerlyEvaluate(nullptr);
  auto writeB =
      kj::evalLast([&] { return second.writeMessage(nullptr, nullptr); }).eagerlyEvaluate(nullptr);
  KJ_EXPECT(!readA.poll(wait) && !readB.poll(wait));
  KJ_EXPECT(a.writes == 1 && b.writes == 1);
  KJ_ASSERT_NONNULL(b.completion)->fulfill();
  writeB.wait(wait);
  KJ_EXPECT(readB.wait(wait) == kj::none);
  KJ_EXPECT(!readA.poll(wait));
  KJ_ASSERT_NONNULL(a.completion)->fulfill();
  writeA.wait(wait);
  KJ_EXPECT(readA.wait(wait) == kj::none);
}

KJ_TEST("independent peer reads drain a four MiB reply while its four MiB call is blocked") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  auto pipe = kj::newTwoWayPipe();
  capnp::BufferedMessageStream child(
      *pipe.ends[0], capnp::IncomingRpcMessage::getShortLivedCallback());
  capnp::AsyncIoMessageStream peer(*pipe.ends[1]);
  SessionReadBoundary boundary(child, [] { return true; });
  capnp::MallocMessageBuilder reply, call;
  reply.initRoot<capnp::AnyPointer>().initAs<capnp::Data>(4 * 1024 * 1024);
  auto callRoot = call.initRoot<capnp::rpc::Message>().initCall();
  callRoot.setQuestionId(42);
  callRoot.initParams().getContent().initAs<capnp::Data>(4 * 1024 * 1024);
  auto replyWrite =
      boundary.writeMessage(nullptr, reply.getSegmentsForOutput()).eagerlyEvaluate(nullptr);
  auto callWrite = peer.writeMessage(nullptr, call.getSegmentsForOutput()).eagerlyEvaluate(nullptr);
  auto callRead = boundary.tryReadMessage(nullptr, {}, nullptr);
  KJ_EXPECT(!replyWrite.poll(wait) && !callWrite.poll(wait) && !callRead.poll(wait));
  auto replyRead = peer.tryReadMessage(nullptr, {}, nullptr).wait(wait);
  KJ_EXPECT(KJ_ASSERT_NONNULL(replyRead).reader->getRoot<capnp::Data>().size() == 4 * 1024 * 1024);
  replyWrite.wait(wait);
  auto got = callRead.wait(wait);
  KJ_EXPECT(
      KJ_ASSERT_NONNULL(got).reader->getRoot<capnp::rpc::Message>().getCall().getQuestionId() ==
      42);
  callWrite.wait(wait);
  capnp::MallocMessageBuilder finish;
  finish.initRoot<capnp::rpc::Message>().initFinish().setQuestionId(42);
  auto finishWrite =
      peer.writeMessage(nullptr, finish.getSegmentsForOutput()).eagerlyEvaluate(nullptr);
  auto heldFinish = boundary.tryReadMessage(nullptr, {}, nullptr);
  KJ_EXPECT(!heldFinish.poll(wait));
  // The producer queues a reply again. Even with a permanently nonempty queue,
  // the second completed write must let Finish through.
  auto secondWrite =
      boundary.writeMessage(nullptr, reply.getSegmentsForOutput()).eagerlyEvaluate(nullptr);
  auto secondReply = peer.tryReadMessage(nullptr, {}, nullptr).wait(wait);
  KJ_EXPECT(
      KJ_ASSERT_NONNULL(secondReply).reader->getRoot<capnp::Data>().size() == 4 * 1024 * 1024);
  secondWrite.wait(wait);
  auto finishRead = heldFinish.wait(wait);
  KJ_EXPECT(KJ_ASSERT_NONNULL(finishRead)
                .reader->getRoot<capnp::rpc::Message>()
                .getFinish()
                .getQuestionId() == 42);
  finishWrite.wait(wait);
}

KJ_TEST("peer close in the middle of a large reply ends the held read with an error") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  auto pipe = kj::newTwoWayPipe();
  capnp::BufferedMessageStream child(
      *pipe.ends[0], capnp::IncomingRpcMessage::getShortLivedCallback());
  SessionReadBoundary boundary(child, [] { return false; });
  capnp::MallocMessageBuilder reply;
  reply.initRoot<capnp::AnyPointer>().initAs<capnp::Data>(4 * 1024 * 1024);
  auto write =
      boundary.writeMessage(nullptr, reply.getSegmentsForOutput()).eagerlyEvaluate(nullptr);
  auto read = boundary.tryReadMessage(nullptr, {}, nullptr);
  kj::byte prefix[1024];
  KJ_EXPECT(
      pipe.ends[1]->tryRead(prefix, sizeof(prefix), sizeof(prefix)).wait(wait) == sizeof(prefix));
  KJ_EXPECT(!write.poll(wait) && !read.poll(wait));
  pipe.ends[1] = nullptr;
  KJ_EXPECT_THROW(DISCONNECTED, write.wait(wait));
  KJ_EXPECT_THROW(DISCONNECTED, read.wait(wait));
}

KJ_TEST("two actual RPC networks flush both sessions at the idle boundary") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream a, b;
  capnp::TwoPartyVatNetwork* pointerA = nullptr;
  capnp::TwoPartyVatNetwork* pointerB = nullptr;
  SessionReadBoundary first(a, [&] { return pointerA->getCurrentQueueCount() != 0; });
  SessionReadBoundary second(b, [&] { return pointerB->getCurrentQueueCount() != 0; });
  capnp::TwoPartyVatNetwork netA(first, capnp::rpc::twoparty::Side::SERVER);
  capnp::TwoPartyVatNetwork netB(second, capnp::rpc::twoparty::Side::SERVER);
  pointerA = &netA;
  pointerB = &netB;
  auto connectionA = netA.accept().wait(wait);
  auto connectionB = netB.accept().wait(wait);
  connectionA->setIdle(false);
  connectionB->setIdle(false);
  auto messageA = connectionA->newOutgoingMessage(16);
  auto messageB = connectionB->newOutgoingMessage(16);
  messageA->getBody().initAs<capnp::rpc::Message>().initReturn();
  messageB->getBody().initAs<capnp::rpc::Message>().initReturn();
  // evalLast is LIFO. This marker is registered before the sends, so both
  // flushes must start before the loop finishes this idle-queue pass.
  auto idleBoundary =
      kj::evalLast([&] { KJ_EXPECT(a.writes == 1 && b.writes == 1); }).eagerlyEvaluate(nullptr);
  messageA->send();
  messageB->send();
  auto readA = first.tryReadMessage(nullptr, {}, nullptr);
  auto readB = second.tryReadMessage(nullptr, {}, nullptr);
  idleBoundary.wait(wait);
  KJ_EXPECT(!readA.poll(wait) && !readB.poll(wait));
  KJ_EXPECT(a.writes == 1 && b.writes == 1);
  KJ_ASSERT_NONNULL(b.completion)->fulfill();
  KJ_EXPECT(readB.wait(wait) == kj::none);
  KJ_EXPECT(!readA.poll(wait));
  KJ_ASSERT_NONNULL(a.completion)->fulfill();
  KJ_EXPECT(readA.wait(wait) == kj::none);
}

KJ_TEST("RPC network teardown cancels its write and rejects a surviving adapter read") {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  FakeStream stream;
  SessionReadBoundary boundary(stream, [] { return true; });
  kj::Maybe<kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>>> read;
  {
    capnp::TwoPartyVatNetwork network(boundary, capnp::rpc::twoparty::Side::SERVER);
    auto connection = network.accept().wait(wait);
    connection->setIdle(false);
    auto message = connection->newOutgoingMessage(16);
    message->getBody().initAs<capnp::rpc::Message>().initReturn();
    message->send();
    read = boundary.tryReadMessage(nullptr, {}, nullptr);
    KJ_EXPECT(!KJ_ASSERT_NONNULL(read).poll(wait));
    KJ_EXPECT(stream.writes == 1);
  }
  KJ_EXPECT_THROW_MESSAGE("session write canceled", KJ_ASSERT_NONNULL(read).wait(wait));
}

struct OrderWitness {
  bool observing = false;
  bool haveFirstQuestion = false;
  uint32_t firstQuestion = 0;
  unsigned maximumCallsInWrite = 0;
  bool firstReplyOnWire = false;
  bool secondDispatched = false;
  bool replyPrecededSecond = false;
};

class OrderStream final: public capnp::MessageStream {
 public:
  OrderStream(capnp::MessageStream& inner, OrderWitness& witness, bool client)
      : inner(inner),
        witness(witness),
        client(client) {}
  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(kj::ArrayPtr<kj::OwnFd> fds,
      capnp::ReaderOptions options,
      kj::ArrayPtr<capnp::word> scratch) override {
    return inner.tryReadMessage(fds, options, scratch);
  }
  kj::Promise<void> writeMessage(kj::ArrayPtr<const int> fds,
      kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments) override {
    unsigned calls = 0;
    bool first = inspect(segments, calls);
    witness.maximumCallsInWrite = kj::max(witness.maximumCallsInWrite, calls);
    return complete(inner.writeMessage(fds, segments), first);
  }
  kj::Promise<void> writeMessages(
      kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>> messages) override {
    unsigned calls = 0;
    bool first = false;
    for (auto segments: messages) first = inspect(segments, calls) || first;
    witness.maximumCallsInWrite = kj::max(witness.maximumCallsInWrite, calls);
    return complete(inner.writeMessages(messages), first);
  }
  kj::Maybe<int> getSendBufferSize() override {
    return inner.getSendBufferSize();
  }
  kj::Promise<void> end() override {
    return inner.end();
  }

 private:
  capnp::MessageStream& inner;
  OrderWitness& witness;
  bool client;
  bool inspect(kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments, unsigned& calls) {
    if (!witness.observing) return false;
    capnp::SegmentArrayMessageReader reader(segments);
    auto message = reader.getRoot<capnp::rpc::Message>();
    if (client && message.isCall()) {
      ++calls;
      if (!witness.haveFirstQuestion) {
        witness.haveFirstQuestion = true;
        witness.firstQuestion = message.getCall().getQuestionId();
      }
    }
    return !client && witness.haveFirstQuestion && message.isReturn() &&
        message.getReturn().getAnswerId() == witness.firstQuestion;
  }
  kj::Promise<void> complete(kj::Promise<void> write, bool first) {
    return write.then([this, first] {
      // Completion of the unbuffered pipe write means the peer consumed the bytes.
      if (first) witness.firstReplyOnWire = true;
    });
  }
};

class OrderedEcho final: public test::BoundaryEcho::Server {
 public:
  explicit OrderedEcho(OrderWitness& witness): witness(witness) {}
  kj::Promise<void> echo(EchoContext context) override {
    auto sequence = context.getParams().getSequence();
    if (sequence == 2) {
      witness.secondDispatched = true;
      witness.replyPrecededSecond = witness.firstReplyOnWire;
    }
    context.getResults().setSequence(sequence);
    return kj::READY_NOW;
  }

 private:
  OrderWitness& witness;
};

bool observeRealRpcOrder(bool bounded) {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  auto pipe = kj::newTwoWayPipe();
  OrderWitness witness;
  capnp::BufferedMessageStream serverInner(
      *pipe.ends[0], capnp::IncomingRpcMessage::getShortLivedCallback());
  capnp::BufferedMessageStream clientInner(
      *pipe.ends[1], capnp::IncomingRpcMessage::getShortLivedCallback());
  OrderStream serverWire(serverInner, witness, false), clientWire(clientInner, witness, true);
  capnp::TwoPartyVatNetwork* pointer = nullptr;
  SessionReadBoundary boundary(serverWire, [&] { return pointer->getCurrentQueueCount() != 0; });
  capnp::MessageStream& serverStream =
      bounded ? static_cast<capnp::MessageStream&>(boundary) : serverWire;
  capnp::TwoPartyVatNetwork serverNetwork(serverStream, capnp::rpc::twoparty::Side::SERVER);
  pointer = &serverNetwork;
  auto server = capnp::makeRpcServer(
      serverNetwork, test::BoundaryEcho::Client(kj::heap<OrderedEcho>(witness)));
  capnp::TwoPartyVatNetwork clientNetwork(clientWire, capnp::rpc::twoparty::Side::CLIENT);
  auto client = capnp::makeRpcClient(clientNetwork);
  capnp::MallocMessageBuilder address;
  auto vat = address.initRoot<capnp::rpc::twoparty::VatId>();
  vat.setSide(capnp::rpc::twoparty::Side::SERVER);
  auto echo = client.bootstrap(vat).castAs<test::BoundaryEcho>();
  auto warm = echo.echoRequest();
  warm.setSequence(0);
  KJ_REQUIRE(warm.send().wait(wait).getSequence() == 0);
  witness.observing = true;
  auto one = echo.echoRequest();
  one.setSequence(1);
  auto first = one.send();
  auto two = echo.echoRequest();
  two.setSequence(2);
  auto second = two.send();
  KJ_REQUIRE(first.wait(wait).getSequence() == 1);
  KJ_REQUIRE(second.wait(wait).getSequence() == 2);
  KJ_REQUIRE(witness.maximumCallsInWrite == 2 && witness.secondDispatched);
  return witness.replyPrecededSecond;
}

KJ_TEST("real RPC returns the first batched call on the wire before dispatching the second") {
  KJ_EXPECT(!observeRealRpcOrder(false));
  KJ_EXPECT(observeRealRpcOrder(true));
}

}  // namespace
}  // namespace workerd::threaded
