#include "durable-tail-rpc.h"

#include "durable-log.h"
#include "durable-transaction.h"

namespace coworkerd {

kj::Promise<void> serveDurableTail(DurableLog& log, DurableTailRpcContext context,
    kj::Function<bool(const std::string&)> holdsEpoch) {
  auto parameters = context.getParams().getRequest();
  const auto destination = std::string(parameters.getDestinationEpoch().cStr());
  DurableTailAsk ask;
  ask.namespaceId = parameters.getNamespaceId().cStr();
  ask.shard = parameters.getShard();
  ask.shardEpoch = parameters.getShardEpoch();
  ask.ownerNodeId = parameters.getOwnerNodeId().cStr();
  ask.ownerNodeEpoch = parameters.getOwnerNodeEpoch();
  ask.afterSeq = parameters.getAfterSeq();
  ask.objectId = parameters.getObjectId().cStr();
  std::string refusal;
  const auto holdsDestination = [&] {
    return destination.empty() || holdsEpoch(destination) ||
        log.canAnswerRestoredTail(ask, destination, &refusal);
  };
  if (!holdsDestination()) {
    context.getResults().initResult().setRefused(
        refusal.empty() ? "this node does not hold the epoch the request is for" : refusal.c_str());
    co_return;
  }
  // A request of a newer epoch of the shard than this node knows raises its peer floor first (checked against
  // the object store); the answer is computed after the raise, so it has every append taken before it.
  co_await log.raisePeerFence(ask);
  auto answer = co_await log.readRemoteTail(ask);
  auto result = context.getResults().initResult();
  if (!answer.refusal.empty()) {
    result.setRefused(answer.refusal.c_str());
    co_return;
  }
  if (!holdsDestination()) {
    result.setRefused(refusal.empty() ? "this node does not hold the epoch the request is for" : refusal.c_str());
    co_return;
  }
  if (answer.holderStaging != nullptr) {
    auto outbound = log.tryReservePeerTailReply();
    if (outbound.get() == nullptr) {
      result.setRefused("full: a disk-backed peer tail reply is still in the transport");
      co_return;
    }
    if (!context.tryAttachResultLifetime(kj::mv(outbound))) {
      result.setRefused("the transport cannot retain the disk-backed tail reply");
      co_return;
    }
  }
  const auto bytes = [&] {
    std::vector<std::string> encoded;
    encoded.reserve(answer.records.size());
    for (const auto& entry : answer.records) {
      encoded.push_back(entry.part ? encodeTransactionPart(entry.record, *entry.part)
                                   : encodeLogRecord(entry.record));
    }
    // Release each representation before constructing the next copy of
    // the page. The holder reservation survives through RPC serialization.
    answer.records.clear();
    return frameRecords(encoded);
  }();
  result.setRecords(kj::arrayPtr(reinterpret_cast<const kj::byte*>(bytes.data()), bytes.size()));
  result.setFirstSeq(answer.firstSeq);
  result.setLastSeq(answer.lastSeq);
  result.setDroppedTo(answer.droppedTo);
  result.setCount(answer.count);
  result.setMore(answer.more);
}

}  // namespace coworkerd
