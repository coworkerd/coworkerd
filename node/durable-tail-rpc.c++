#include "durable-tail-rpc.h"

#include "durable-log.h"
#include "durable-transaction.h"

namespace coworkerd {

namespace {
DurableTailReply refuse(std::string reason) {
  DurableTailReply reply;
  reply.refusal = std::move(reason);
  return reply;
}
}  // namespace

kj::Promise<DurableTailReply> answerDurableTail(DurableLog& log, DurableTailAsk ask, std::string destination) {
  std::string refusal;
  const auto holdsDestination = [&] {
    return destination.empty() || log.holdsEpoch(destination) ||
        log.canAnswerRestoredTail(ask, destination, &refusal);
  };
  const auto notHeld = [&] {
    return refuse(refusal.empty() ? "this node does not hold the epoch the request is for" : refusal);
  };
  if (!holdsDestination()) co_return notHeld();
  // A request of a newer epoch of the shard than this node knows raises its peer floor first (checked against
  // the object store); the answer is computed after the raise, so it has every append taken before it.
  co_await log.raisePeerFence(ask);
  auto answer = co_await log.readRemoteTail(ask);
  if (!answer.refusal.empty()) co_return refuse(std::move(answer.refusal));
  if (!holdsDestination()) co_return notHeld();
  DurableTailReply reply;
  if (answer.holderStaging != nullptr) {
    reply.outbound = log.tryReservePeerTailReply();
    if (reply.outbound.get() == nullptr)
      co_return refuse("full: a disk-backed peer tail reply is still in the transport");
    reply.staging = std::move(answer.holderStaging);
  }
  {
    std::vector<std::string> encoded;
    encoded.reserve(answer.records.size());
    for (const auto& entry : answer.records) {
      encoded.push_back(entry.part ? encodeTransactionPart(entry.record, *entry.part)
                                   : encodeLogRecord(entry.record));
    }
    // Release each representation before constructing the next copy of
    // the page. The holder reservation survives through RPC serialization.
    answer.records.clear();
    reply.records = frameRecords(encoded);
  }
  reply.firstSeq = answer.firstSeq;
  reply.lastSeq = answer.lastSeq;
  reply.droppedTo = answer.droppedTo;
  reply.count = answer.count;
  reply.more = answer.more;
  co_return kj::mv(reply);
}

kj::Promise<void> serveDurableTail(kj::Function<kj::Promise<DurableTailReply>(DurableTailAsk, std::string)> askLog,
    DurableTailRpcContext context) {
  auto parameters = context.getParams().getRequest();
  DurableTailAsk ask;
  ask.namespaceId = parameters.getNamespaceId().cStr();
  ask.shard = parameters.getShard();
  ask.shardEpoch = parameters.getShardEpoch();
  ask.ownerNodeId = parameters.getOwnerNodeId().cStr();
  ask.ownerNodeEpoch = parameters.getOwnerNodeEpoch();
  ask.afterSeq = parameters.getAfterSeq();
  ask.objectId = parameters.getObjectId().cStr();
  auto reply = co_await askLog(std::move(ask), std::string(parameters.getDestinationEpoch().cStr()));
  auto result = context.getResults().initResult();
  if (!reply.refusal.empty()) {
    result.setRefused(reply.refusal.c_str());
    co_return;
  }
  if (reply.outbound.get() != nullptr && !context.tryAttachResultLifetime(kj::mv(reply.outbound))) {
    result.setRefused("the transport cannot retain the disk-backed tail reply");
    co_return;
  }
  result.setRecords(kj::arrayPtr(reinterpret_cast<const kj::byte*>(reply.records.data()), reply.records.size()));
  result.setFirstSeq(reply.firstSeq);
  result.setLastSeq(reply.lastSeq);
  result.setDroppedTo(reply.droppedTo);
  result.setCount(reply.count);
  result.setMore(reply.more);
}

}  // namespace coworkerd
