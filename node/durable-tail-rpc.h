#pragma once

#include "coworkerd.capnp.h"

#include <kj/function.h>
#include <string>

namespace coworkerd {

class DurableLog;

using DurableTailRpcContext = capnp::CallContext<v1::rpc::PeerServer::FetchDurableTailParams,
    v1::rpc::PeerServer::FetchDurableTailResults>;

kj::Promise<void> serveDurableTail(DurableLog& log, DurableTailRpcContext context,
    kj::Function<bool(const std::string&)> holdsEpoch);

}  // namespace coworkerd
