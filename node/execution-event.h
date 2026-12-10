#pragma once

#include "coworkerd.capnp.h"
#include "invocation-contract.h"
#include <kj/async.h>

namespace coworkerd {

struct OpenEvent {
  v1::rpc::EventDispatcher::Client dispatcher;
  kj::Promise<void> ready;
  // The threaded durable child can confirm a refusal before issuing the event dispatcher.
  kj::Promise<PreExecutionRefusal> preExecutionRefusal = PreExecutionRefusal::NONE;
};

}  // namespace coworkerd
