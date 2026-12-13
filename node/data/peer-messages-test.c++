#include "peer-messages.capnp.h"
#include "keys.h"

#include <capnp/message.h>
#include <capnp/serialize.h>
#include <kj/debug.h>

#include <type_traits>

namespace {
namespace rpc = coworkerd::data::rpc;

static_assert(std::is_base_of_v<coworkerd::v1::rpc::PeerServer::Server, rpc::DataPeer::Server>);

template <class Message, class Build, class Check>
void roundTrip(Build build, Check check) {
  capnp::MallocMessageBuilder message;
  build(message.initRoot<Message>());
  auto wire = capnp::messageToFlatArray(message);
  capnp::FlatArrayMessageReader reader(wire);
  check(reader.getRoot<Message>());
}

void identify(rpc::Sender::Builder sender) {
  sender.setNodeId("node-a");
  sender.setInstance("instance");
  sender.setNodeEpoch(9);
  sender.setDestinationEpoch(11);
  sender.setClusterId("cluster");
}
void checkSender(rpc::Sender::Reader sender) {
  KJ_REQUIRE(sender.getNodeId() == "node-a" && sender.getInstance() == "instance");
  KJ_REQUIRE(sender.getNodeEpoch() == 9 && sender.getDestinationEpoch() == 11 && sender.getClusterId() == "cluster");
}
void setTerm(rpc::ShardTerm::Builder shard, uint64_t number) {
  shard.setNamespaceId("namespace");
  shard.setShard(7);
  shard.setGeneration(coworkerd::data::WRITE_GENERATION);
  shard.setTerm(number);
}
void checkTerm(rpc::ShardTerm::Reader shard, uint64_t number) {
  KJ_REQUIRE(shard.getNamespaceId() == "namespace" && shard.getShard() == 7);
  KJ_REQUIRE(shard.getGeneration() == 1 && shard.getTerm() == number);
}
void setPosition(rpc::Position::Builder position) {
  setTerm(position.initShard(), UINT64_MAX);
  auto db = position.initDatabase();
  db.setObjectId("object");
  db.setNumber(UINT32_MAX);
  position.setCommit(UINT64_MAX - 1);
}
void checkPosition(rpc::Position::Reader position) {
  checkTerm(position.getShard(), UINT64_MAX);
  KJ_REQUIRE(position.getDatabase().getObjectId() == "object" && position.getDatabase().getNumber() == UINT32_MAX);
  KJ_REQUIRE(position.getCommit() == UINT64_MAX - 1);
}
}  // namespace

int main() {
  // Write just the original position pointer, with no data words at all.
  // A newer reader supplies wire defaults for fields outside that struct.
  {
    capnp::MallocMessageBuilder message;
    auto old = message.initRoot<capnp::AnyPointer>().initAsAnyStruct(0, 1);
    setPosition(old.getPointerSection()[0].initAs<rpc::Position>());
    auto wire = capnp::messageToFlatArray(message);
    capnp::FlatArrayMessageReader reader(wire);
    auto part = reader.getRoot<rpc::Append>();
    checkPosition(part.getPosition());
    KJ_REQUIRE(!part.getPrefixInBucket());
    KJ_REQUIRE(part.getOffset() == 0 && part.getTotalBytes() == 0 && !part.hasFrames());
  }
  // A wire round trip can exercise sizes beyond today's admission limit.
  roundTrip<rpc::Append>([](auto part) {
    part.setOffset(uint64_t{1} << 32);
    part.setTotalBytes((uint64_t{1} << 32) + 1);
  }, [](auto part) {
    KJ_REQUIRE(part.getOffset() == (uint64_t{1} << 32) && part.getTotalBytes() == (uint64_t{1} << 32) + 1);
  });

  roundTrip<rpc::DataPeer::OpenDataLogParams>(
      [](auto call) { identify(call.initOwner()); }, [](auto call) { checkSender(call.getOwner()); });

  roundTrip<rpc::DataLogSink::AppendParams>([](auto call) {
    auto part = call.initPart();
    setPosition(part.initPosition());
    part.setUnixMs(1'000'000'000'000);
    part.setPreChecksum(UINT64_MAX);
    part.setPostChecksum(UINT64_MAX - 1);
    part.setPageSize(4096);
    part.setPrefixInBucket(true);
    part.setOffset(4 << 20);
    part.setTotalBytes((4 << 20) + 3);
    auto bytes = part.initFrames(3);
    bytes[0] = 1;
    bytes[1] = 0;
    bytes[2] = 255;
  }, [](auto call) {
    auto part = call.getPart();
    checkPosition(part.getPosition());
    KJ_REQUIRE(part.getPrefixInBucket());
    KJ_REQUIRE(part.getUnixMs() == 1'000'000'000'000 && part.getPageSize() == 4096);
    KJ_REQUIRE(part.getPreChecksum() == UINT64_MAX && part.getPostChecksum() == UINT64_MAX - 1);
    KJ_REQUIRE(part.getOffset() == (4 << 20) && part.getTotalBytes() == (4 << 20) + 3);
    auto bytes = part.getFrames();
    KJ_REQUIRE(bytes.size() == 3 && bytes[0] == 1 && bytes[1] == 0 && bytes[2] == 255);
  });
  roundTrip<rpc::DataLogSink::AppendResults>([](auto reply) {
    auto result = reply.initResult();
    KJ_REQUIRE(result.isPending());
    setPosition(result.initConfirmed());
  }, [](auto reply) { checkPosition(reply.getResult().getConfirmed()); });
  roundTrip<rpc::AppendResult>([](auto result) { result.setRefused("full"); },
      [](auto result) { KJ_REQUIRE(result.isRefused() && result.getRefused() == "full"); });
  roundTrip<rpc::AppendResult>([](auto result) { setPosition(result.initResumeFrom()); },
      [](auto result) {
        KJ_REQUIRE(result.isResumeFrom() && !result.isConfirmed());
        checkPosition(result.getResumeFrom());
      });
  roundTrip<rpc::DataLogSink::UploadedParams>(
      [](auto call) { setPosition(call.initThrough()); }, [](auto call) { checkPosition(call.getThrough()); });

  roundTrip<rpc::DataPeer::FinishTermParams>([](auto call) {
    identify(call.initSender());
    auto request = call.initRequest();
    setTerm(request.initPrevious(), 17);
    setTerm(request.initSuccessor(), 20);
    request.initCursor(1)[0] = 42;
  }, [](auto call) {
    checkSender(call.getSender());
    auto request = call.getRequest();
    checkTerm(request.getPrevious(), 17);
    checkTerm(request.getSuccessor(), 20);
    KJ_REQUIRE(request.getCursor()[0] == 42);
  });
  roundTrip<rpc::DataPeer::FinishTermResults>([](auto reply) {
    auto result = reply.initResult();
    KJ_REQUIRE(result.isRefused());
    auto done = result.initFinished();
    setTerm(done.initPrevious(), 17);
    auto list = done.initDatabases(2);
    list[0].setObjectId("first");
    list[1].setObjectId("second");
    list[1].setNumber(4);
    done.initNext(1)[0] = 43;
  }, [](auto reply) {
    auto done = reply.getResult().getFinished();
    checkTerm(done.getPrevious(), 17);
    auto list = done.getDatabases();
    KJ_REQUIRE(list.size() == 2 && list[0].getObjectId() == "first" && list[0].getNumber() == 0);
    KJ_REQUIRE(list[1].getObjectId() == "second" && list[1].getNumber() == 4 && done.getNext()[0] == 43);
  });
  roundTrip<rpc::DataPeer::PartnerStoppingParams>([](auto call) {
    identify(call.initPartner());
    call.initNotice().setRestarting(1'000'000'300'000);
  }, [](auto call) {
    checkSender(call.getPartner());
    KJ_REQUIRE(call.getNotice().getRestarting() == 1'000'000'300'000);
  });
  roundTrip<rpc::Stopping>([](auto notice) { notice.setLeaving(); },
      [](auto notice) { KJ_REQUIRE(notice.isLeaving()); });
}
