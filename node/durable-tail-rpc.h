#pragma once

#include "coworkerd.capnp.h"

#include <kj/function.h>
#include <cstdint>
#include <memory>
#include <string>

namespace coworkerd {

class DurableLog;
struct DurableTailAsk;

using DurableTailRpcContext = capnp::CallContext<v1::rpc::PeerServer::FetchDurableTailParams,
    v1::rpc::PeerServer::FetchDurableTailResults>;

// What a node holds of another node's log, as the answer to a peer carries it.
struct DurableTailRecords {
  std::string refusal;
  std::string records;  // encoded, each behind its length
  uint64_t firstSeq = 0, lastSeq = 0, droppedTo = 0;
  uint32_t count = 0;
  bool more = false;
};
struct DurableTailReply: DurableTailRecords {
  // Both are reservations for a page that was read from the disk: one is held until the records are in the message, the
  // other until the message has left.
  std::shared_ptr<void> staging;
  kj::Own<void> outbound;
};

// The log's part of the answer. `destinationEpoch` is the epoch of this node that the peer addressed.
kj::Promise<DurableTailReply> answerDurableTail(DurableLog& log, DurableTailAsk ask, std::string destinationEpoch);

// The session's part: it asks the log through `ask`.
kj::Promise<void> serveDurableTail(kj::Function<kj::Promise<DurableTailReply>(DurableTailAsk, std::string)> ask,
    DurableTailRpcContext context);

}  // namespace coworkerd
