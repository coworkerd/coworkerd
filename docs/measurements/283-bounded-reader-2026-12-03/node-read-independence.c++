#include "rpc-clock.h"
#include "session-read-boundary.h"
#include <capnp/message.h>
#include <kj/debug.h>

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  auto pipe = kj::newTwoWayPipe();
  capnp::BufferedMessageStream inner(*pipe.ends[0], capnp::IncomingRpcMessage::getShortLivedCallback());
  workerd::threaded::SessionReadBoundary child(inner, [] { return false; });
  coworkerd::RpcMessageCounts counts;
  coworkerd::RpcWriteObservation writes;
  coworkerd::CountedRpcStream node(*pipe.ends[1], &counts, &writes);
  capnp::MallocMessageBuilder request, reply;
  request.initRoot<capnp::AnyPointer>().initAs<capnp::Data>(4 * 1024 * 1024);
  reply.initRoot<capnp::AnyPointer>().initAs<capnp::Data>(4 * 1024 * 1024);
  auto sending = node.writeMessage(nullptr, request.getSegmentsForOutput()).eagerlyEvaluate(nullptr);
  auto answering = child.writeMessage(nullptr, reply.getSegmentsForOutput()).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!sending.poll(wait) && !answering.poll(wait));
  KJ_REQUIRE(writes.activeBytes > 4 * 1024 * 1024);
  auto gotReply = node.tryReadMessage(nullptr, {}, nullptr).wait(wait);
  KJ_REQUIRE(KJ_ASSERT_NONNULL(gotReply).reader->getRoot<capnp::Data>().size() == 4 * 1024 * 1024);
  // A complete incoming reply is available while the node write is still blocked.
  KJ_REQUIRE(writes.activeBytes > 0 && !sending.poll(wait));
  answering.wait(wait);
  auto gotRequest = child.tryReadMessage(nullptr, {}, nullptr).wait(wait);
  KJ_REQUIRE(KJ_ASSERT_NONNULL(gotRequest).reader->getRoot<capnp::Data>().size() == 4 * 1024 * 1024);
  sending.wait(wait);
  KJ_REQUIRE(counts.sent == 1 && counts.received == 1 && writes.activeBytes == 0);
  return 0;
}
